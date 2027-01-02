//! The login to a server through the system's `ssh`, which carries the protocol
//! there: the settings that say where and as whom, what `ssh` is told, and how
//! it gets its secrets.
//!
//! `ssh` opens its files by a path and closes what it inherits. A secret is
//! neither an argument nor a variable, which others on the machine can read,
//! and a file in a folder stays there when the runtime is killed. So what the
//! login needs is in memory, and a process that only waits has it open
//! ([`Held`]): `ssh` finds it under `/proc/<its id>/fd`. What the runtime itself
//! has open cannot be found there, as it lets nobody look into it
//! (`not_dumpable` in main.rs).

use std::fs::{File, Permissions};
use std::io::{self, PipeReader, Read, Write};
use std::net::Ipv6Addr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use base64::Engine;
use vejas_connector::settings::{setting, text, Kind, Setting, DAY_MS};

use super::session::{Login, Pace, Program};
use super::wire::shown_end;
use super::{Opens, Sftp};
use crate::connectors::folder::{as_written, path_of};
use crate::connectors::manifest::Rule;
use crate::connectors::process::{in_memory, output_within, Group, KEPT};
use crate::connectors::Config;

/// What the URL of a folder on a server begins with.
pub(in crate::connectors) const SCHEME: &str = "sftp://";
const PORT: u16 = 22;
/// `TIMEOUT_MS` when it is not written, which its row says too.
const TIMEOUT_MS: u64 = 30_000;
/// The most bytes of a line that `ssh` takes as a password.
const PASSWORD_MAX: usize = 1023;
const NOT_INSTALLED: &str = "ssh is not installed on this machine: it comes with the package openssh-client";
/// How long a login is kept ready, whatever `TIMEOUT_MS` says.
const LOGIN_MOST: Duration = Duration::from_secs(600);

/// The settings of a folder on a server: with one of this machine nothing
/// reads them.
pub(in crate::connectors) const SETTINGS: &[Setting] = &[
    text("USERNAME", "with sftp://, the user that logs in"),
    text("PASSWORD", "with sftp://, their password, given with secret(); or else KEY"),
    text("KEY", "with sftp://, their private key, its text given with secret(); or else PASSWORD"),
    text("KEY_PASSWORD", "the passphrase of KEY when it has one, given with secret()"),
    text("HOST_KEY", "with sftp://, the server's public key, as \"ssh-ed25519 AAAA…\"; several with commas between them. The connector test without it says which keys the server shows"),
    setting("TIMEOUT_MS", Kind::Whole { least: 1, most: DAY_MS, default: None }, "with sftp://, how long the server may take to answer (30000 when unset)"),
];

/// Why a folder of this machine has one of them.
pub(in crate::connectors) fn refused(config: &Config) -> Result<(), String> {
    match SETTINGS.iter().find(|setting| config.value(setting.name).is_some()) {
        Some(Setting { name, .. }) => Err(format!("{name} goes with {SCHEME}: over file:// nothing would read it")),
        None => Ok(()),
    }
}

/// A server and the folder on it, as a URL says them.
#[derive(Debug, PartialEq)]
pub(super) struct Place {
    /// In lower case, and an IPv6 address without its brackets.
    host: String,
    port: u16,
    path: String,
}

/// What `url` says. No refusal quotes it: it may come from `secret()`.
pub(super) fn place(url: &str) -> Result<Place, String> {
    const NO_HOST: &str = "URL names no server: it is sftp://host/folder or sftp://host:port/folder, where host is a name or an address of letters, digits, dots, - and _, or an IPv6 address in brackets";
    let rest = url.strip_prefix(SCHEME).ok_or(NO_HOST)?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if authority.contains('@') {
        return Err("URL holds a user or a password: write them as USERNAME and PASSWORD = secret(\"…\")".into());
    }
    let (host, port) = match authority.strip_prefix('[') {
        Some(address) => {
            let (address, port) = address.split_once(']').ok_or(NO_HOST)?;
            (address.parse::<Ipv6Addr>().map_err(|_| NO_HOST)?.to_string(), port)
        }
        None => {
            let (host, port) = authority.split_at(authority.find(':').unwrap_or(authority.len()));
            let letter = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
            if host.is_empty() || host.starts_with('-') || !host.chars().all(letter) {
                return Err(NO_HOST.into());
            }
            (host.to_ascii_lowercase(), port)
        }
    };
    let port = match port.strip_prefix(':') {
        Some(port) => port.parse().ok().filter(|port| *port > 0),
        None => port.is_empty().then_some(PORT),
    };
    let port = port.ok_or("URL's port is a number from 1 to 65535, as in sftp://host:22/folder")?;
    if path.is_empty() {
        return Err("URL names no folder of the server: sftp://host/folder, or sftp://host/~/folder in the one of the login".into());
    }
    as_written(path)?;
    Ok(Place { host, port, path: path.into() })
}

impl Place {
    /// The server as a file of known hosts has it.
    fn known_as(&self) -> String {
        match self.port {
            PORT => self.host.clone(),
            port => format!("[{}]:{port}", self.host),
        }
    }

    /// What the folder's name begins with, the port in every case.
    fn server(&self) -> String {
        let host = if self.host.contains(':') { format!("[{}]", self.host) } else { self.host.clone() };
        format!("{SCHEME}{host}:{}", self.port)
    }
}

/// The texts that a key is made of, each after its length. None when it is cut,
/// or is none.
fn parts(mut key: &[u8]) -> Option<Vec<&[u8]>> {
    let mut parts = Vec::new();
    while !key.is_empty() {
        let (length, rest) = key.split_first_chunk::<4>()?;
        let (part, rest) = rest.split_at_checked(u32::from_be_bytes(*length) as usize)?;
        parts.push(part);
        key = rest;
    }
    Some(parts)
}

/// Whether it is a whole public key of that type.
fn is_a_key(kind: &str, key: &[u8]) -> bool {
    parts(key).is_some_and(|parts| parts.len() > 1 && parts[0] == kind.as_bytes())
}

/// The lines of a file of known hosts for the keys of `HOST_KEY`. What stands
/// after a key is its comment, as in a `.pub` file.
fn known_hosts(server: &str, keys: &str) -> Result<String, String> {
    let mut known = String::new();
    for key in keys.split(',') {
        let mut words = key.split_ascii_whitespace();
        let (Some(kind), Some(text)) = (words.next(), words.next()) else {
            return Err("HOST_KEY is the server's public key, its type and its text, as \"ssh-ed25519 AAAA…\", several with commas between them. A fingerprint (SHA256:…) is not enough".into());
        };
        let blob = STANDARD.decode(text).or_else(|_| STANDARD_NO_PAD.decode(text)).unwrap_or_default();
        if !is_a_key(kind, &blob) {
            return Err("HOST_KEY holds a key that is cut, or that does not begin with its type: a line of known_hosts is given without the name of its host".into());
        }
        known += &format!("{server} {kind} {}\n", STANDARD.encode(blob));
    }
    Ok(known)
}

/// Whether a private key has a passphrase: OpenSSH's own form says it in its
/// first part, and the others in a line.
fn has_a_passphrase(key: &str) -> bool {
    const OWN: &str = "OPENSSH PRIVATE KEY-----";
    if !key.contains(OWN) {
        return key.contains("ENCRYPTED");
    }
    let text: String = key.split(OWN).nth(1).unwrap_or_default().split("-----").next().unwrap_or_default().split_whitespace().collect();
    let blob = STANDARD.decode(text).unwrap_or_default();
    let cipher = blob.strip_prefix(b"openssh-key-v1\0").and_then(|blob| {
        let (length, rest) = blob.split_first_chunk::<4>()?;
        rest.get(..u32::from_be_bytes(*length) as usize)
    });
    cipher.is_some_and(|cipher| cipher != b"none")
}

/// A password as `ssh` reads one: a line.
fn is_a_line(name: &str, password: &str) -> Result<(), String> {
    if password.is_empty() {
        return Err(format!("{name} is empty"));
    }
    if password.len() > PASSWORD_MAX || password.contains(['\n', '\r', '\0']) {
        return Err(format!("{name} is more than {PASSWORD_MAX} bytes long, or holds a line end or a zero byte: ssh reads none that does"));
    }
    Ok(())
}

enum Secret {
    Password(String),
    Key { text: String, password: Option<String> },
}

fn secret(config: &Config) -> Result<Secret, String> {
    let password = config.str("KEY_PASSWORD");
    match (config.str("PASSWORD"), config.str("KEY")) {
        (Some(_), Some(_)) => Err("PASSWORD and KEY are two ways to log in: write one of the two".into()),
        (None, None) => Err("PASSWORD or KEY is needed: the user's password, or their private key, given with secret()".into()),
        (Some(_), None) if password.is_some() => Err("KEY_PASSWORD goes with KEY: without it nothing would read it".into()),
        (Some(password), None) => is_a_line("PASSWORD", &password).map(|()| Secret::Password(password)),
        // nothing of the key's text goes into a message
        (None, Some(key)) if !key.contains("PRIVATE KEY-----") => {
            Err("KEY is the private key's text, which begins with -----BEGIN, given with secret(): it is no path, and ssh does not read a .ppk file, which puttygen saves as an OpenSSH key".into())
        }
        (None, Some(key)) if password.is_none() && has_a_passphrase(&key) => {
            Err("KEY has a passphrase: give it as KEY_PASSWORD, with secret()".into())
        }
        (None, Some(key)) => {
            password.iter().try_for_each(|password| is_a_line("KEY_PASSWORD", password))?;
            // ssh wants the end of each line, and no carriage return
            let text = key.trim().lines().map(|line| format!("{}\n", line.trim_end())).collect();
            Ok(Secret::Key { text, password })
        }
    }
}

fn user_of(config: &Config) -> Result<String, String> {
    let user = config.str("USERNAME").ok_or("USERNAME is needed: the user that logs in to the server")?;
    // what ssh refuses in a name, and what its version 10 puts something else for
    let odd = |c: char| c.is_control() || "'`\";&<>|(){}%".contains(c);
    if user.is_empty() || user.starts_with('-') || user.contains(odd) {
        return Err("USERNAME is empty, begins with -, or holds what ssh takes in no name: a control character or one of ' ` \" ; & < > | ( ) { } %".into());
    }
    Ok(user)
}

/// What `HOST_KEY` holds, when it is given.
fn keys_of(config: &Config) -> Option<String> {
    config.str("HOST_KEY").filter(|keys| !keys.trim().is_empty())
}

/// The lines of known hosts for `HOST_KEY`, which a server is not called
/// without.
fn known_of(config: &Config, place: &Place) -> Result<String, String> {
    let keys = keys_of(config).ok_or("HOST_KEY is needed, the server's public key: the connector test without it says which keys the server shows")?;
    known_hosts(&place.known_as(), &keys)
}

/// The server of `URL`; None when it names a folder of this machine.
fn server_of(config: &Config) -> Result<Option<Place>, String> {
    let url = config.need("URL")?;
    #[cfg(test)]
    if super::server_tests::is_one(&url) {
        return Ok(None);
    }
    url.starts_with(SCHEME).then(|| place(&url)).transpose()
}

/// What the folder that `URL` names is refused for, of this machine or of a
/// server.
pub(in crate::connectors) const RULES: &[Rule] = &[
    Rule {
        reads: &["URL"],
        of: |config| {
            let url = config.need("URL")?;
            #[cfg(test)]
            if super::server_tests::is_one(&url) {
                return Ok(());
            }
            if url.starts_with(SCHEME) { place(&url).map(drop) } else { path_of(&url).map(drop) }
        },
    },
    Rule {
        reads: &["URL", "USERNAME", "PASSWORD", "KEY", "KEY_PASSWORD", "HOST_KEY", "TIMEOUT_MS"],
        of: |config| match config.need("URL")?.starts_with("file://") {
            true => refused(config),
            false => Ok(()),
        },
    },
    Rule { reads: &["URL", "USERNAME"], of: |config| server_of(config)?.map_or(Ok(()), |_| user_of(config).map(drop)) },
    Rule {
        reads: &["URL", "PASSWORD", "KEY", "KEY_PASSWORD"],
        of: |config| server_of(config)?.map_or(Ok(()), |_| secret(config).map(drop)),
    },
    // One that is not given is refused by the run alone: such a file is written
    // and tested first, as its test shows the server's keys ([`compared`]).
    Rule {
        reads: &["URL", "HOST_KEY"],
        of: |config| match server_of(config)?.zip(keys_of(config)) {
            Some((place, keys)) => known_hosts(&place.known_as(), &keys).map(drop),
            None => Ok(()),
        },
    },
];

/// A login to a server.
pub(super) struct Ssh {
    place: Place,
    user: String,
    secret: Secret,
    /// The server's keys, as a file of known hosts has them.
    known: String,
    limit: Duration,
    /// The program that logs in, and the one that it asks for a password.
    pub(super) program: PathBuf,
    pub(super) asks: PathBuf,
}

impl Ssh {
    pub(super) fn of(config: &Config) -> Result<Ssh, String> {
        let place = place(&config.need("URL")?)?;
        let user = user_of(config)?;
        let secret = secret(config)?;
        let known = known_of(config, &place)?;
        let limit = Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS));
        let asks = OURS.clone().ok_or("the path of the runtime's own program is not known, and ssh asks it for the password")?;
        Ok(Ssh { place, user, secret, known, limit, program: "ssh".into(), asks })
    }

    /// The password that `ssh` asks for, if it may ask for one.
    fn asked(&self) -> Option<&str> {
        match &self.secret {
            Secret::Password(password) => Some(password),
            Secret::Key { password, .. } => password.as_deref(),
        }
    }

    /// What `ssh` is told. The files are those of a [`Held`].
    pub(super) fn arguments(&self, [known, key]: [&str; 2]) -> Vec<String> {
        let (key, ways) = match self.secret {
            Secret::Password(_) => ("none", "password,keyboard-interactive"),
            Secret::Key { .. } => (key, "publickey"),
        };
        let options = [
            // no key but the one that is given is ever taken
            "StrictHostKeyChecking=yes".to_string(),
            format!("UserKnownHostsFile={known}"),
            "GlobalKnownHostsFile=none".into(),
            "UpdateHostKeys=no".into(),
            "IdentitiesOnly=yes".into(),
            "IdentityAgent=none".into(),
            format!("IdentityFile={key}"),
            format!("PreferredAuthentications={ways}"),
            "NumberOfPasswordPrompts=1".into(),
            // with nothing to give, it is not to ask on a terminal
            format!("BatchMode={}", if self.asked().is_some() { "no" } else { "yes" }),
            // its own words on a server that it cannot reach say more than ours
            format!("ConnectTimeout={}", (self.limit.as_secs() / 3).max(1)),
            "ServerAliveInterval=15".into(),
            "ServerAliveCountMax=2".into(),
            "LogLevel=ERROR".into(),
        ];
        // none of the configuration of the machine or of its user
        let mut arguments: Vec<String> = ["-F", "none", "-T"].map(String::from).into();
        arguments.extend(options.into_iter().flat_map(|option| ["-o".into(), option]));
        arguments.extend(["-p".into(), self.place.port.to_string(), "-l".into(), self.user.clone()]);
        arguments.extend(["-s", "--", &self.place.host, "sftp"].map(String::from));
        arguments
    }

    pub(super) fn start(&self) -> io::Result<(Program, Box<dyn Login>)> {
        let mut held = Held::new(self)?;
        let paths = [0, 1, 2].map(|nth| held.path(nth));
        let mut ssh = bare(&self.program);
        ssh.args(self.arguments([&paths[0], &paths[1]]));
        if self.asked().is_some() {
            ssh.env("SSH_ASKPASS", &self.asks).env("SSH_ASKPASS_REQUIRE", "force").env(ASKED, &paths[2]);
        }
        let program = Program::start(&mut ssh).map_err(|e| match e.kind() {
            io::ErrorKind::NotFound => io::Error::new(e.kind(), NOT_INSTALLED),
            _ => e,
        })?;
        Ok((program, Box::new(held)))
    }
}

/// A program with an environment that says where programs are and where the
/// user's folder is, and nothing else.
fn bare(program: &PathBuf) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    for name in ["PATH", "HOME"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
}

/// What `ssh` reads until the login is over, in the hands of a process that
/// only waits: the server's keys are its input, the private key its output, the
/// password its errors. That process is killed when this is dropped, and ends
/// by itself when the runtime is no longer there to do it: the last one that
/// has them open takes them with it.
struct Held {
    waits: Group,
    /// The passphrase of a key, as long as `ssh` has not asked for it.
    passphrase: Option<PipeReader>,
}

impl Held {
    fn new(login: &Ssh) -> io::Result<Held> {
        // ssh refuses a private key that others may read
        let private = |text: &str| {
            let file = in_memory(text.as_bytes())?;
            file.set_permissions(Permissions::from_mode(0o600)).map(|()| file)
        };
        let key = if let Secret::Key { text, .. } = &login.secret { text } else { "" };
        // read once: a second question of ssh finds its end, and no password
        let (password, mut says) = io::pipe()?;
        if let Some(asked) = login.asked() {
            says.write_all(format!("{asked}\n").as_bytes())?;
        }
        drop(says);
        let passphrase = match &login.secret {
            Secret::Key { password: Some(_), .. } => Some(password.try_clone()?),
            _ => None,
        };
        let most = (login.limit + Duration::from_secs(5)).min(LOGIN_MOST);
        let mut waits = bare(&"sleep".into());
        waits.arg(most.as_secs().to_string()).process_group(0);
        waits.stdin(private(&login.known)?).stdout(private(key)?).stderr(password);
        let waits = Group::spawn(&mut waits).map_err(|e| io::Error::other(format!("\"sleep\" cannot be started: {e}")))?;
        let mut held = Held { waits, passphrase };
        held.can_be_read()?;
        Ok(held)
    }

    fn path(&mut self, nth: u8) -> String {
        format!("/proc/{}/fd/{nth}", self.waits.child().id())
    }

    /// Waits until the system lets its user look at what the process has open,
    /// which it does as the program begins.
    fn can_be_read(&mut self) -> io::Result<()> {
        let (path, until) = (self.path(0), Instant::now() + Duration::from_secs(2));
        loop {
            match File::open(&path) {
                Ok(_) => return Ok(()),
                Err(e) if Instant::now() > until => {
                    return Err(io::Error::other(format!("what ssh needs for the login cannot be read under /proc: {e}")));
                }
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    }
}

impl Login for Held {
    fn why(&self, said: &[u8]) -> String {
        let text = String::from_utf8_lossy(said);
        let words = crate::record::shown().error(&shown_end(said));
        if text.contains("Host key verification failed") {
            return another_key(&text).unwrap_or(words);
        }
        if !text.contains(": Permission denied (") && !text.contains(AGAIN) {
            return words;
        }
        // the password or the key may have been changed where it is kept
        crate::secrets::soon();
        // ssh does not say that a passphrase opens no key
        let asked = self.passphrase.as_ref().is_some_and(|mut pipe| matches!(pipe.read(&mut [0]), Ok(0)));
        let too = if asked { " Check KEY_PASSWORD too: it was asked for, and ssh does not say when it opens no key" } else { "" };
        format!("the server refuses the login: {words}{too}")
    }

    fn is_refused(&self, said: &[u8]) -> bool {
        let text = String::from_utf8_lossy(said);
        text.split_once(AGAIN).is_some_and(|(_, asks)| asks.contains('\n'))
    }
}

/// What the ten lines of `ssh` on a key that is not that of `HOST_KEY` come
/// to. They name a file to correct, which is none of the user's.
fn another_key(said: &str) -> Option<String> {
    if let Some(shown) = said.split_whitespace().find(|word| word.starts_with("SHA256:")) {
        let shown = shown.trim_end_matches('.');
        return Some(format!("the server's key is not that of HOST_KEY: it shows {shown}. The login was not tried"));
    }
    let kind = said.split_once("No ")?.1.split_once(" host key is known")?.0;
    Some(format!("the server's key is not that of HOST_KEY: it shows one of type {kind}, and HOST_KEY has none of that type. The login was not tried"))
}

/// For the connector test: what it says in place of a test when `HOST_KEY` is
/// not given. No key that a server shows is taken as it comes: a person
/// compares it.
pub(in crate::connectors) fn compared(config: &Config) -> Result<(), String> {
    let url = config.need("URL")?;
    if !url.starts_with(SCHEME) || keys_of(config).is_some() {
        return Ok(());
    }
    Err(keys_shown(&place(&url)?, &"ssh-keyscan".into())?)
}

/// The keys that a server shows, each with what it is compared by.
pub(super) fn keys_shown(place: &Place, program: &PathBuf) -> Result<String, String> {
    let mut scan = bare(program);
    scan.args(["-T", "10", "-p", &place.port.to_string(), "--", &place.host]);
    let (output, _) = output_within(&mut scan, Duration::from_secs(30), KEPT).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound => NOT_INSTALLED.into(),
        _ => format!("ssh-keyscan cannot be started: {e}"),
    })?;
    let text = String::from_utf8_lossy(&output.stdout);
    let mut keys: Vec<(u8, String)> = text
        .lines()
        .filter_map(|line| {
            let mut words = line.split_ascii_whitespace().skip(1);
            let (kind, key) = (words.next()?, words.next()?);
            let blob = STANDARD.decode(key).ok().filter(|blob| is_a_key(kind, blob))?;
            let hash = ring::digest::digest(&ring::digest::SHA256, &blob);
            let first = match kind {
                "ssh-ed25519" => 0,
                "ssh-rsa" => 2,
                _ => 1,
            };
            Some((first, format!("{kind} {key} is SHA256:{}", STANDARD_NO_PAD.encode(hash))))
        })
        .collect();
    let server = place.known_as();
    if keys.is_empty() {
        // it says the same of each type of key, and a # begins what is no error
        let said = String::from_utf8_lossy(&output.stderr);
        let why = said.lines().find(|line| !line.starts_with('#') && !line.trim().is_empty());
        let why = why.map_or("nothing answers there as an SSH server".into(), |why| shown_end(why.as_bytes()));
        return Err(format!("HOST_KEY is needed, and {server} shows no key: {why}"));
    }
    keys.sort();
    let keys: Vec<String> = keys.into_iter().map(|(_, key)| key).collect();
    Ok(format!(
        "HOST_KEY is needed. {server} shows the keys below. Ask the server's owner for the SHA256 of theirs: where one is the same, write that key as HOST_KEY · {}",
        keys.join(" · ")
    ))
}

/// The variable that makes this program the one that `ssh` asks for a password:
/// the path of what holds it.
const ASKED: &str = "VEJAS_ASKPASS";

/// This program, as it was called at its start: a new version may have its
/// place since, which answers `ssh` as this one does.
pub(crate) static OURS: LazyLock<Option<PathBuf>> = LazyLock::new(|| std::env::current_exe().ok());

/// What this program says when `ssh` asks it again: the server did not take
/// the password, or wants more than that.
const AGAIN: &str = "Permission denied (the password was given, and something is asked again: ";
/// How long it waits then, for the runtime to end the login.
const TO_BE_ENDED: Duration = Duration::from_secs(10);

/// Writes the password that `ssh` asks this program for, when it does: its
/// variable says where the password is. The exit status of the process then.
///
/// `ssh` takes the end of this program without an answer for an empty
/// password, and the server counts one more that is wrong. So a second
/// question has no end.
pub(crate) fn answer_ssh(to: &mut impl Write) -> Option<i32> {
    let path = std::env::var_os(ASKED)?;
    let asks = std::env::args_os().nth(1).unwrap_or_default();
    let Err(why) = password_at(&PathBuf::from(path), &asks.to_string_lossy(), to) else {
        return Some(0);
    };
    // on the errors of `ssh`, which the runtime reads
    eprintln!("{why}");
    if why.kind() == io::ErrorKind::UnexpectedEof {
        std::thread::sleep(TO_BE_ENDED);
    }
    Some(1)
}

/// Writes the password that `path` holds, which is read once. `asks` is the
/// question, which the error of a second one says.
pub(super) fn password_at(path: &PathBuf, asks: &str, to: &mut impl Write) -> io::Result<()> {
    let mut line = Vec::new();
    let read = File::open(path).and_then(|held| held.take(PASSWORD_MAX as u64 + 1).read_to_end(&mut line));
    read.map_err(|e| io::Error::new(e.kind(), format!("the password cannot be given: {e}")))?;
    if line.is_empty() {
        let asks: String = asks.trim().chars().take(200).collect();
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, format!("{AGAIN}{asks:?})")));
    }
    to.write_all(&line)?;
    to.flush()
}

/// The folder that the settings name on a server, and its name as it is said
/// and kept.
pub(in crate::connectors) fn folder(config: &Config, running: &Arc<AtomicBool>) -> Result<(Sftp, String), String> {
    if !cfg!(target_os = "linux") {
        return Err("a folder on a server needs Linux: what ssh reads at a login is under /proc".into());
    }
    let login = Ssh::of(config)?;
    let (server, path, user) = (login.place.server(), login.place.path.clone(), login.user.clone());
    let pace = Pace { limit: login.limit, running: running.clone() };
    let opens: Box<Opens> = Box::new(move || login.start());
    let folder = Sftp::new(opens, server, path, pace).of(&user);
    let name = folder.name();
    Ok((folder, name))
}
