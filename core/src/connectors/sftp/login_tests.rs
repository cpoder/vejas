//! The settings of a login, what `ssh` is given and where, and what the user
//! reads when there is no session. A script stands for `ssh`.

use std::fs;
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::{json, Value};

use super::login::{keys_shown, password_at, place, Ssh, SETTINGS};
use super::session::{Pace, Session};
use crate::connectors::folder::tests::Temp;
use crate::connectors::folder::{self, At};
use crate::connectors::Config;
use crate::secrets::default_store;

const PASSWORD: &str = "correct horse 42!";
const PASSPHRASE: &str = "battery staple 43!";
const SECRETS: [&str; 3] = [PASSWORD, PASSPHRASE, "not-a-key"];

/// The text of a public key of that type: each part after its length.
fn public(kind: &str) -> String {
    let parts = [kind.as_bytes(), &[7; 32]];
    let blob: Vec<u8> = parts.iter().flat_map(|part| [&(part.len() as u32).to_be_bytes()[..], part].concat()).collect();
    format!("{kind} {}", STANDARD.encode(blob))
}

/// What a private key looks like in OpenSSH's own form.
fn private(cipher: &str) -> String {
    let blob = [&b"openssh-key-v1\0"[..], &(cipher.len() as u32).to_be_bytes(), cipher.as_bytes(), b"not-a-key"].concat();
    format!("-----BEGIN OPENSSH PRIVATE KEY-----\n{}\n-----END OPENSSH PRIVATE KEY-----\n", STANDARD.encode(blob))
}

/// The settings of a login that is right, then `changes`: null takes one away.
fn config(changes: Value) -> Config {
    let mut all = json!({"URL": "sftp://files.example.com/in", "USERNAME": "partner", "PASSWORD": PASSWORD, "HOST_KEY": public("ssh-ed25519")});
    for (name, value) in changes.as_object().unwrap() {
        all[name] = value.clone();
    }
    Config(all.as_object().unwrap().iter().filter(|(_, value)| !value.is_null()).map(|(name, value)| (name.clone(), value.clone())).collect())
}

fn running() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(true))
}

/// The name of the folder that the settings say, or why they say none.
fn named(changes: Value) -> Result<String, String> {
    folder::of(&config(changes), &running(), "connector:login").map(|(_, name)| name)
}

#[test]
fn a_url_says_a_server_and_a_folder_as_it_is_written() {
    for (url, name) in [
        ("sftp://files.example.com/in", "sftp://files.example.com:22/in as partner"),
        ("sftp://Files.Example.com:22/in", "sftp://files.example.com:22/in as partner"),
        ("sftp://files-1_b:2222/~/in", "sftp://files-1_b:2222/~/in as partner"),
        ("sftp://10.0.0.7/", "sftp://10.0.0.7:22/ as partner"),
        ("sftp://[2001:DB8:0::7]:2222/in@home/50% é", "sftp://[2001:db8::7]:2222/in@home/50% é as partner"),
        ("sftp://[::1]/in", "sftp://[::1]:22/in as partner"),
    ] {
        assert_eq!(named(json!({"URL": url})).as_deref(), Ok(name), "{url}");
    }
    for (url, says) in [
        ("sftp://partner:hidden@files.example.com/in", "write them as USERNAME and PASSWORD"),
        ("sftp://partner@files.example.com/in", "write them as USERNAME and PASSWORD"),
        ("sftp:///in", "names no server"),
        ("sftp://-oProxyCommand=hidden/in", "names no server"),
        ("sftp://-files/in", "names no server"),
        ("sftp://files;hidden/in", "names no server"),
        ("sftp://files hidden/in", "names no server"),
        ("sftp://fîles/in", "names no server"),
        ("sftp://::1/in", "names no server"),
        ("sftp://[::1/in", "names no server"),
        ("sftp://[fe80::1%eth0]/in", "names no server"),
        ("sftp://[files]/in", "names no server"),
        ("sftp://files:/in", "a number from 1 to 65535"),
        ("sftp://files:0/in", "a number from 1 to 65535"),
        ("sftp://files:65536/in", "a number from 1 to 65535"),
        ("sftp://files:hidden/in", "a number from 1 to 65535"),
        ("sftp://[::1]2222/in", "a number from 1 to 65535"),
        ("sftp://files", "names no folder of the server"),
        ("sftp://files:22", "names no folder of the server"),
        ("sftp://files/in?hidden", "no query"),
        ("sftp://files/in#hidden", "no fragment"),
        ("sftp://files/my%20in", "write the character itself"),
    ] {
        let why = named(json!({"URL": url})).unwrap_err();
        assert!(why.contains(says) && !why.contains("hidden"), "{url}: {why}");
    }
}

#[test]
fn a_folder_is_that_of_its_server_user_and_path_whatever_the_login() {
    let of = |changes: Value| named(changes).unwrap();
    let first = of(json!({}));
    for same in [
        json!({"PASSWORD": "another"}),
        json!({"PASSWORD": null, "KEY": private("none")}),
        json!({"HOST_KEY": public("ssh-rsa")}),
        json!({"URL": "sftp://files.example.com:22/in", "TIMEOUT_MS": 1000}),
    ] {
        assert_eq!(of(same.clone()), first, "{same}");
    }
    let here = folder::of(&config(json!({})), &running(), "connector:login").unwrap().0;
    assert!(here.is_at(&first).unwrap());
    for other in [
        json!({"USERNAME": "other"}),
        json!({"URL": "sftp://files.example.org/in"}),
        json!({"URL": "sftp://files.example.com:2222/in"}),
    ] {
        assert_ne!(of(other.clone()), first, "{other}");
        // told with no session, which would fail here
        assert!(!here.is_at(&of(other.clone())).unwrap(), "{other}");
    }
    assert_ne!(of(json!({"URL": "sftp://files.example.com/~/in"})), first);
}

#[test]
fn the_name_of_a_folder_is_said_whole_where_all_is_masked() {
    let name = named(json!({})).unwrap();
    assert_eq!(crate::record::shown().error(&name), name);
}

#[test]
fn each_setting_of_a_login_is_refused_with_its_reason() {
    let cut = &public("ssh-ed25519")[..40];
    let fits = "a".repeat(1023);
    for (changes, says) in [
        (json!({"USERNAME": null}), "USERNAME is needed"),
        (json!({"USERNAME": ""}), "USERNAME is empty"),
        (json!({"USERNAME": "-oProxyCommand=hidden"}), "USERNAME is empty, begins with -"),
        (json!({"USERNAME": "a%hhidden"}), "what ssh takes in no name"),
        (json!({"USERNAME": "a\nhidden"}), "what ssh takes in no name"),
        (json!({"PASSWORD": null}), "PASSWORD or KEY is needed"),
        (json!({"KEY": private("none")}), "write one of the two"),
        (json!({"KEY_PASSWORD": "hidden"}), "KEY_PASSWORD goes with KEY"),
        (json!({"PASSWORD": ""}), "PASSWORD is empty"),
        (json!({"PASSWORD": "hidden\n"}), "PASSWORD is more than 1023 bytes long, or holds a line end"),
        (json!({"PASSWORD": "hid\rden"}), "holds a line end"),
        (json!({"PASSWORD": "hid\0den"}), "a zero byte"),
        (json!({"PASSWORD": format!("{fits}a")}), "more than 1023 bytes"),
        (json!({"PASSWORD": null, "KEY": "/etc/hidden"}), "KEY is the private key's text"),
        (json!({"PASSWORD": null, "KEY": public("ssh-ed25519")}), "KEY is the private key's text"),
        (json!({"PASSWORD": null, "KEY": "PuTTY-User-Key-File-3: ssh-ed25519\nhidden"}), "puttygen"),
        (json!({"PASSWORD": null, "KEY": private("aes256-ctr")}), "KEY has a passphrase: give it as KEY_PASSWORD"),
        (json!({"PASSWORD": null, "KEY": "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n"}), "KEY has a passphrase"),
        (json!({"PASSWORD": null, "KEY": "-----BEGIN ENCRYPTED PRIVATE KEY-----\n"}), "KEY has a passphrase"),
        (json!({"PASSWORD": null, "KEY": private("aes256-ctr"), "KEY_PASSWORD": "hidden\n"}), "KEY_PASSWORD is more than"),
        (json!({"HOST_KEY": null}), "the connector test without it says which keys the server shows"),
        (json!({"HOST_KEY": " "}), "HOST_KEY is needed"),
        (json!({"HOST_KEY": "SHA256:hidden"}), "A fingerprint (SHA256:…) is not enough"),
        (json!({"HOST_KEY": cut}), "a key that is cut"),
        (json!({"HOST_KEY": format!("files.example.com {}", public("ssh-rsa"))}), "without the name of its host"),
        (json!({"HOST_KEY": public("ssh-rsa").replace("ssh-rsa", "ssh-ed25519")}), "does not begin with its type"),
        (json!({"HOST_KEY": format!("{},", public("ssh-rsa"))}), "several with commas"),
    ] {
        let why = named(changes.clone()).unwrap_err();
        assert!(why.contains(says) && !why.contains("hidden") && !why.contains("not-a-key"), "{changes}: {why}");
    }
    for right in [
        json!({"PASSWORD": fits}),
        json!({"USERNAME": "DOMAIN\\files user@example.com"}),
        json!({"PASSWORD": null, "KEY": private("none")}),
        json!({"PASSWORD": null, "KEY": private("none"), "KEY_PASSWORD": "of a former key"}),
        json!({"PASSWORD": null, "KEY": private("aes256-ctr"), "KEY_PASSWORD": PASSPHRASE}),
        json!({"HOST_KEY": format!("{} root@files, {}", public("ssh-ed25519"), public("ssh-rsa"))}),
    ] {
        assert_eq!(named(right.clone()).map(drop), Ok(()), "{right}");
    }
}

#[test]
fn a_folder_of_this_machine_takes_no_setting_of_a_server() {
    for setting in SETTINGS {
        let config = Config(json!({"URL": "file:///in", setting.name: 7}).as_object().unwrap().clone());
        let why = folder::of(&config, &running(), "connector:login").map(drop).unwrap_err();
        assert_eq!(why, format!("{} goes with sftp://: over file:// nothing would read it", setting.name));
    }
}

/// A folder with a script that stands for `ssh`, and another that stands for
/// this program. The first writes down what it was given, and what the process
/// that waits shows of itself, then does `then`.
fn stand_in(then: &str) -> Temp {
    let folder = Temp::new();
    let ssh = format!(
        r#"#!/bin/sh
d=${{0%/*}}
printf '%s\n' "$@" > $d/arguments
tr '\0' '\n' < /proc/$$/environ > $d/variables
for a; do case $a in
  UserKnownHostsFile=*) f=${{a#*=}}; held=${{f%/fd/*}}; cat $f > $d/known; stat -L -c '%a %F' $f >> $d/modes;;
  IdentityFile=/*) f=${{a#*=}}; cat $f > $d/key; stat -L -c '%a %F' $f >> $d/modes;;
esac; done
echo $held > $d/held
cat $held/cmdline $held/environ | tr '\0' '\n' > $d/waits
if [ -n "$SSH_ASKPASS" ]; then "$SSH_ASKPASS" one > $d/first; "$SSH_ASKPASS" two > $d/second; fi
{then}
"#
    );
    script(&folder.0.join("ssh"), &ssh);
    script(&folder.0.join("asks"), "#!/bin/sh\ncat \"$VEJAS_ASKPASS\"\n");
    folder
}

/// A program at `at`, written by a shell: a child that another test starts
/// while this process writes a file holds it open for a moment, and the system
/// starts no program that is open to be written.
fn script(at: &Path, text: &str) {
    let mut shell = Command::new("/bin/sh");
    shell.args(["-c", "cat > \"$0\" && chmod 700 \"$0\""]).arg(at).stdin(Stdio::piped());
    let mut shell = shell.spawn().unwrap();
    shell.stdin.take().unwrap().write_all(text.as_bytes()).unwrap();
    assert!(shell.wait().unwrap().success(), "{} is written", at.display());
}

/// The first answer of a server of the protocol, then nothing until its input
/// ends.
const ANSWERS: &str = r"printf '\000\000\000\005\002\000\000\000\003'; cat > /dev/null";

fn login(folder: &Temp, changes: Value) -> Ssh {
    let mut login = Ssh::of(&config(changes)).unwrap();
    (login.program, login.asks) = (folder.0.join("ssh"), folder.0.join("asks"));
    login
}

fn session(folder: &Temp, changes: Value, limit: Duration) -> std::io::Result<Session> {
    let (program, held) = login(folder, changes).start()?;
    Session::start(program, held, Pace { limit, running: running() }, false)
}

const ENOUGH: Duration = Duration::from_secs(20);

fn wrote(folder: &Temp, name: &str) -> String {
    fs::read_to_string(folder.0.join(name)).unwrap_or_default()
}

/// Whether the process that had the secrets open is gone.
fn is_gone(folder: &Temp) -> bool {
    let held = wrote(folder, "held");
    assert!(held.starts_with("/proc/"), "{held:?}");
    !PathBuf::from(held.trim()).exists()
}

#[test]
fn ssh_gets_the_keys_and_the_password_and_nobody_else() {
    for (login, known, key, asked) in [
        (json!({}), "files.example.com", "", PASSWORD),
        (json!({"URL": "sftp://files.example.com:2222/in"}), "[files.example.com]:2222", "", PASSWORD),
        (json!({"URL": "sftp://[::1]/in"}), "::1", "", PASSWORD),
        (json!({"URL": "sftp://[::1]:2222/in"}), "[::1]:2222", "", PASSWORD),
        (
            json!({"PASSWORD": null, "KEY": private("aes256-ctr").replace('\n', "\r\n"), "KEY_PASSWORD": PASSPHRASE}),
            "files.example.com",
            "aes256-ctr",
            PASSPHRASE,
        ),
        (json!({"PASSWORD": null, "KEY": format!("\n{}", private("none").trim_end())}), "files.example.com", "none", ""),
    ] {
        let folder = stand_in(ANSWERS);
        let session = session(&folder, login.clone(), ENOUGH);
        assert!(session.is_ok(), "{login}: {:?}", session.err());
        assert_eq!(wrote(&folder, "known"), format!("{known} {}\n", public("ssh-ed25519")), "{login}");
        let key = if key.is_empty() { String::new() } else { private(key) };
        assert_eq!(wrote(&folder, "key"), key, "{login}");
        let files = if key.is_empty() { 1 } else { 2 };
        assert_eq!(wrote(&folder, "modes"), "600 regular file\n".repeat(files), "{login}");
        // once: a second question gets nothing
        let line = if asked.is_empty() { String::new() } else { format!("{asked}\n") };
        assert_eq!((wrote(&folder, "first"), wrote(&folder, "second")), (line, String::new()), "{login}");
        for place in ["arguments", "variables", "waits"] {
            let text = wrote(&folder, place);
            let secret = SECRETS.iter().any(|secret| text.contains(secret)) || text.contains("PRIVATE");
            assert!(!text.is_empty() && !secret, "{login}: {place}: {text}");
        }
        let variables = wrote(&folder, "variables");
        let mut names: Vec<&str> = variables.lines().filter_map(|line| line.split_once('=')).map(|(name, _)| name).collect();
        names.sort_unstable();
        let asks: &[&str] = if asked.is_empty() { &[] } else { &["SSH_ASKPASS", "SSH_ASKPASS_REQUIRE", "VEJAS_ASKPASS"] };
        assert_eq!(names, [&["HOME", "PATH"], asks].concat(), "{login}");
        assert!(is_gone(&folder), "{login}: the server answered");
    }
}

#[test]
fn ssh_is_told_to_take_no_other_key_and_nothing_of_the_machine() {
    let of = |changes: Value| Ssh::of(&config(changes)).unwrap().arguments(["/known", "/key"]).join(" ");
    let every = "-F none -T -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/known -o GlobalKnownHostsFile=none -o UpdateHostKeys=no \
                 -o IdentitiesOnly=yes -o IdentityAgent=none";
    let once = "-o NumberOfPasswordPrompts=1";
    let rest = "-o ServerAliveInterval=15 -o ServerAliveCountMax=2 -o LogLevel=ERROR -p";
    assert_eq!(
        of(json!({})),
        format!("{every} -o IdentityFile=none -o PreferredAuthentications=password,keyboard-interactive {once} -o BatchMode=no -o ConnectTimeout=10 {rest} 22 -l partner -s -- files.example.com sftp")
    );
    assert_eq!(
        of(json!({"URL": "sftp://[::1]:2222/in", "TIMEOUT_MS": 1000, "PASSWORD": null, "KEY": private("none")})),
        format!("{every} -o IdentityFile=/key -o PreferredAuthentications=publickey {once} -o BatchMode=yes -o ConnectTimeout=1 {rest} 2222 -l partner -s -- ::1 sftp")
    );
    let asked = of(json!({"PASSWORD": null, "KEY": private("aes256-ctr"), "KEY_PASSWORD": PASSPHRASE}));
    assert!(asked.contains("BatchMode=no") && asked.contains("PreferredAuthentications=publickey "), "{asked}");
}

/// What `ssh` 9.6 wrote for a server whose key is another one.
const ANOTHER_KEY: &str = "@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@\r\n\
@    WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!     @\r\n\
@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@\r\n\
IT IS POSSIBLE THAT SOMEONE IS DOING SOMETHING NASTY!\r\n\
Someone could be eavesdropping on you right now (man-in-the-middle attack)!\r\n\
It is also possible that a host key has just been changed.\r\n\
The fingerprint for the ED25519 key sent by the remote host is\n\
SHA256:m3dtb7Cm9tnr5+Rg/Dfer5L9eSET00FMAsfxquafxIQ.\r\n\
Please contact your system administrator.\r\n\
Add correct host key in /proc/846496/fd/0 to get rid of this message.\r\n\
Offending ED25519 key in /proc/846496/fd/0:1\r\n  remove with:\r\n  ssh-keygen -f '/proc/846496/fd/0' -R '[127.0.0.1]:32732'\r\n\
Host key for [127.0.0.1]:32732 has changed and you have requested strict checking.\r\n\
Host key verification failed.\r\n";

#[test]
fn why_there_is_no_session_is_said_with_what_ssh_wrote() {
    let key = json!({"PASSWORD": null, "KEY": private("aes256-ctr"), "KEY_PASSWORD": PASSPHRASE});
    let as_it_is = [
        "ssh: Could not resolve hostname files.example.com: Name or service not known",
        "ssh: connect to host files.example.com port 22: Connection refused",
        "ssh: connect to host files.example.com port 22: Connection timed out",
        "subsystem request failed on channel 0",
        "No user exists for uid 10001",
    ];
    let mut cases: Vec<(Value, String, String)> = as_it_is.iter().map(|line| (json!({}), format!("{line}\r\n"), line.to_string())).collect();
    for (login, wrote, says) in [
        (json!({}), ANOTHER_KEY, "the server's key is not that of HOST_KEY: it shows SHA256:m3dtb7Cm9tnr5+Rg/Dfer5L9eSET00FMAsfxquafxIQ. The login was not tried"),
        (
            json!({}),
            "No ED25519 host key is known for [127.0.0.1]:32731 and you have requested strict checking.\r\nHost key verification failed.\r\n",
            "the server's key is not that of HOST_KEY: it shows one of type ED25519, and HOST_KEY has none of that type. The login was not tried",
        ),
        (
            json!({}),
            "partner@files.example.com: Permission denied (publickey,password).\r\n",
            "the server refuses the login: partner@files.example.com: Permission denied (publickey,password).",
        ),
        (
            key.clone(),
            "partner@files.example.com: Permission denied (publickey).\r\n",
            "the server refuses the login: partner@files.example.com: Permission denied (publickey). Check KEY_PASSWORD too: it was asked for, and ssh does not say when it opens no key",
        ),
        // what a server says before the login is its own, and is masked as all is
        (json!({}), "see https://partner:walrus-walrus@files.example.com\r\n", "see https://partner:<masked>@files.example.com"),
    ] {
        cases.push((login, wrote.into(), says.into()));
    }
    for (login, words, says) in cases {
        let folder = stand_in("cat $d/says >&2; exit 255");
        fs::write(folder.0.join("says"), words).unwrap();
        let why = session(&folder, login, ENOUGH).map(drop).unwrap_err();
        assert_eq!((why.kind(), why.to_string()), (ErrorKind::NotConnected, says.clone()));
        assert!(is_gone(&folder), "{says}");
    }
    // a key that the server does not know: nobody asked for its passphrase
    let folder = stand_in("echo 'partner@files: Permission denied (publickey).' >&2; exit 255");
    script(&folder.0.join("asks"), "#!/bin/sh\n");
    let why = session(&folder, key, ENOUGH).map(drop).unwrap_err().to_string();
    assert_eq!(why, "the server refuses the login: partner@files: Permission denied (publickey).");
}

#[test]
fn a_refused_login_has_the_secret_store_read_again() {
    const KEPT: &str = "VEJAS_SECRET_SFTP_LOGIN_PASSWORD";
    let read = || default_store().get("sftp/login/password").unwrap();
    std::env::set_var(KEPT, "the-first-one-Kd93vQ");
    assert_eq!(read(), "the-first-one-Kd93vQ");
    std::env::set_var(KEPT, "the-next-one-Wm4tHc");
    let folder = stand_in("echo 'partner@files: Permission denied (password).' >&2; exit 255");
    // half of the time after which the store is read in any case
    let until = Instant::now() + Duration::from_secs(15);
    while read() != "the-next-one-Wm4tHc" {
        assert!(Instant::now() < until, "the store is not read again");
        session(&folder, json!({}), ENOUGH).map(drop).unwrap_err();
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn nothing_of_a_login_outlives_it() {
    let silent = stand_in("echo $$ > $d/pid; exec sleep 60");
    let why = session(&silent, json!({}), Duration::from_millis(1500)).map(drop).unwrap_err();
    assert_eq!(why.to_string(), "the server gives no answer within 1.5s");
    assert!(is_gone(&silent), "the server is silent");
    let pid = wrote(&silent, "pid");
    assert!(!pid.is_empty() && !PathBuf::from(format!("/proc/{}", pid.trim())).exists(), "{pid:?}");
    // no ssh on the machine
    let none = Temp::new();
    let why = session(&none, json!({}), ENOUGH).map(drop).unwrap_err();
    assert_eq!(why.to_string(), "ssh is not installed on this machine: it comes with the package openssh-client");
}

#[test]
fn a_login_that_fails_is_a_folder_that_is_away() {
    // nothing listens there, whether ssh is installed or not
    let config = config(json!({"URL": "sftp://127.0.0.1:1/in"}));
    let (folder, name) = folder::of(&config, &running(), "connector:login").unwrap();
    assert_eq!(name, "sftp://127.0.0.1:1/in as partner");
    let why = folder.look(At::top("a")).unwrap_err();
    assert!(folder::is_away(&why) && !why.to_string().contains(PASSWORD), "{why}");
}

#[test]
fn the_keys_that_a_server_shows_are_said_to_be_compared() {
    let folder = Temp::new();
    let (scan, place) = (folder.0.join("ssh-keyscan"), place("sftp://files.example.com:2222/in").unwrap());
    let (ed25519, rsa) = (public("ssh-ed25519"), public("ssh-rsa"));
    let lines = [
        "# files.example.com:2222 SSH-2.0-OpenSSH_9.2",
        &format!("[files.example.com]:2222 {rsa}"),
        &format!("[files.example.com]:2222 {}", ed25519.replace("ssh-ed25519", "ssh-other")),
        &format!("[files.example.com]:2222 {ed25519}"),
    ];
    script(&scan, &format!("#!/bin/sh\necho \"$*\" > ${{0%/*}}/arguments\ncat << 'END'\n{}\nEND\n", lines.join("\n")));
    // as `ssh-keygen -l` says the same keys
    let says = format!(
        "HOST_KEY is needed. [files.example.com]:2222 shows the keys below. Ask the server's owner for the SHA256 of theirs: \
         where one is the same, write that key as HOST_KEY · {ed25519} is SHA256:gNSIRW+2Iyiuvsdp/bgjy38bvWHw6wQm3tuoXrl3WjQ · {rsa} is SHA256:xgg3gJf7z6s52OKmI+eMFq3nlrZVs/ENVWg+0jFZb9w"
    );
    assert_eq!(keys_shown(&place, &scan).unwrap(), says);
    assert_eq!(wrote(&folder, "arguments"), "-T 10 -p 2222 -- files.example.com\n");

    for (script_, says) in [
        ("for n in 1 2; do echo '# files'; echo 'getaddrinfo files.example.com: Name or service not known'; done >&2", "shows no key: getaddrinfo files.example.com: Name or service not known"),
        ("exit 1", "shows no key: nothing answers there as an SSH server"),
    ] {
        script(&scan, &format!("#!/bin/sh\n{script_}\n"));
        let why = keys_shown(&place, &scan).unwrap_err();
        assert!(why.starts_with("HOST_KEY is needed, and [files.example.com]:2222") && why.ends_with(says), "{why}");
    }
    let why = keys_shown(&place, &folder.0.join("none")).unwrap_err();
    assert_eq!(why, "ssh is not installed on this machine: it comes with the package openssh-client");
}

#[test]
fn the_program_that_ssh_asks_answers_with_the_line_or_not_at_all() {
    let folder = Temp::new();
    let answers = |holds: Option<&str>| {
        let (path, mut said) = (folder.0.join("line"), Vec::new());
        holds.map_or_else(|| std::fs::remove_file(&path), |text| std::fs::write(&path, text)).unwrap();
        let answered = password_at(&path, "(partner@files) Code:\n ", &mut said);
        let said = String::from_utf8(said).unwrap();
        answered.map(|()| said.clone()).map_err(|e| (said, e.kind(), e.to_string()))
    };
    assert_eq!(answers(Some("o'k %h $HOME \\ é\n")).unwrap(), "o'k %h $HOME \\ é\n");
    // what was read already is gone: an empty answer would be tried as a password
    let again = "Permission denied (the password was given, and something is asked again: \"(partner@files) Code:\")";
    assert_eq!(answers(Some("")).unwrap_err(), (String::new(), ErrorKind::UnexpectedEof, again.into()));
    let gone = "the password cannot be given: No such file or directory (os error 2)";
    assert_eq!(answers(None).unwrap_err(), (String::new(), ErrorKind::NotFound, gone.into()));
}

/// Each refusal counts where a server closes its door after some of them.
#[test]
fn a_second_question_ends_the_login() {
    let folder = stand_in("echo > $d/tried");
    let asks = "#!/bin/sh\nif [ \"$1\" = one ]; then cat \"$VEJAS_ASKPASS\"; else printf '%s' \"$AGAIN\" >&2; sleep 1; echo >&2; exec sleep 60; fi\n";
    let again = "Permission denied (the password was given, and something is asked again: \"Code:\")";
    script(&folder.0.join("asks"), &asks.replace("\"$AGAIN\"", &format!("'{again}'")));
    let begun = Instant::now();
    let why = session(&folder, json!({}), ENOUGH).map(drop).unwrap_err();
    assert_eq!((why.kind(), why.to_string()), (ErrorKind::NotConnected, format!("the server refuses the login: {again}")));
    assert!(begun.elapsed() < Duration::from_secs(10), "{:?}", begun.elapsed());
    assert!(is_gone(&folder));
    assert_eq!(wrote(&folder, "first"), format!("{PASSWORD}\n"));
    assert!(!folder.0.join("tried").exists(), "nothing is tried after it");
}
