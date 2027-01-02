//! The commands of `vejas-runtime cluster`: what their arguments ask for, what
//! each does, and what it says. [`TABLE`] is what [`asked`] reads and what
//! [`usage`] prints.

use std::collections::HashMap;
use std::ffi::OsString;
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;

use super::asking;
use super::folder::{is_a_name, Cluster, Machine, Passwords, Ports, EMPTY, SETTINGS_FILE, SMALLEST_STORE, TOP};
use super::forgetting::Forget;
use super::here::{self, New};
use super::invitation::HEAD;
use super::inviting::Invite;
use super::joining::Join;
use crate::command_line::meant;
use crate::room::size;

/// What the arguments after `cluster` ask for.
#[derive(Debug, PartialEq)]
pub(crate) enum Asked {
    Init(Init),
    /// An invitation for a new machine.
    Invite(Invite),
    /// The folder of a new machine.
    Join(Join),
    /// How the cluster of a machine's folder is.
    Status(PathBuf),
    /// A machine that will not come back.
    Forget(Forget),
    Help,
}

/// The first machine of a cluster that is not there yet.
#[derive(Debug, PartialEq)]
pub(crate) struct Init {
    address: IpAddr,
    name: String,
    dir: PathBuf,
    ports: Ports,
    /// What each server keeps at most, in bytes, when it is given.
    store: Option<u64>,
    /// The address may be one that anyone reaches.
    public: bool,
}

/// A command of the table.
struct Row {
    name: &'static str,
    /// Its argument as the usage writes it; without one, it takes none.
    argument: Option<&'static str>,
    does: &'static str,
    options: &'static [Choice],
    of: fn(&Given) -> Result<Asked, String>,
}

/// An option of a command.
struct Choice {
    name: &'static str,
    /// Its value as the usage writes it, and the one it has when it is not
    /// given: empty, it has none. A switch takes no value.
    value: Option<(&'static str, &'static str)>,
    does: &'static str,
}

const PUBLIC: &str = "--clear-on-a-public-network";
const ONLY_COPIES: &str = "--with-its-only-copies";
const ITS_NAME: &str = "--with-its-name";
/// The argument of `join`: what is given to it is never quoted.
const INVITATION: &str = "<invitation>";

const TABLE: &[Row] = &[Row {
    name: "init",
    argument: Some("<address>"),
    does: "writes the folder of the first machine, at its private address",
    options: &[
        Choice { name: "--name", value: Some(("<name>", "vejas")), does: "the name of the cluster" },
        Choice { name: "--dir", value: Some(("<dir>", ".")), does: "the folder" },
        Choice { name: "--bus-port", value: Some(("<port>", "4222")), does: "the port of the bus" },
        Choice { name: "--route-port", value: Some(("<port>", "6222")), does: "the port between the bus's servers" },
        Choice { name: "--http-port", value: Some(("<port>", "8686")), does: "the port of the runtime" },
        Choice { name: "--store", value: Some(("<size>", "")), does: "what each server keeps, as 40GB: half the free disk" },
        Choice { name: PUBLIC, value: None, does: "takes an address that is not of a private network" },
    ],
    of: |given| {
        Ok(Asked::Init(Init {
            address: given.address()?,
            name: given.text("--name"),
            dir: given.dir(),
            ports: Ports {
                bus: given.port("--bus-port")?,
                routes: given.port("--route-port")?,
                http: given.port("--http-port")?,
            },
            store: given.store()?,
            public: given.options.contains_key(PUBLIC),
        }))
    },
}, Row {
    name: "invite",
    argument: None,
    does: "invites a new machine, and waits until it is in the cluster",
    options: &[
        Choice { name: "--in-place-of", value: Some(("<name>", "")), does: "the lost machine whose place it takes" },
        Choice { name: ITS_NAME, value: None, does: "its name too, when too few machines are left to forget it" },
        Choice { name: ONLY_COPIES, value: None, does: "then, what it alone may have is lost" },
        Choice { name: "--for", value: Some(("<time>", "15m")), does: "how long the invitation serves, 1m to 24h" },
        Choice { name: "--dir", value: Some(("<dir>", ".")), does: "the folder of this machine" },
    ],
    of: |given| {
        let instead = Some(given.text("--in-place-of")).filter(|name| !name.is_empty());
        let again = given.options.contains_key(ITS_NAME);
        if again && instead.is_none() {
            return Err(format!("`{ITS_NAME}` is the name of a lost machine: say which one with `--in-place-of <name>`"));
        }
        let only_copies = given.options.contains_key(ONLY_COPIES);
        if only_copies && !again {
            return Err(format!("`{ONLY_COPIES}` goes with `{ITS_NAME}`: without it, the invitation says what would be lost"));
        }
        Ok(Asked::Invite(Invite { dir: given.dir(), instead, again, only_copies, within: given.time("--for")? }))
    },
}, Row {
    name: "join",
    argument: Some(INVITATION),
    does: "writes the folder of a new machine, on that machine",
    options: &[
        Choice { name: "--address", value: Some(("<address>", "")), does: "where the others reach it, if not where it calls from" },
        Choice { name: "--dir", value: Some(("<dir>", ".")), does: "the folder" },
    ],
    of: |given| {
        let address = Some(given.text("--address")).filter(|address| !address.is_empty());
        Ok(Asked::Join(Join {
            invitation: given.argument.to_string_lossy().into_owned(),
            address: address.map(|address| address_of(&address)).transpose()?,
            dir: given.dir(),
        }))
    },
}, Row {
    name: "status",
    argument: None,
    does: "says how the cluster is, from the folder of one of its machines",
    options: &[Choice { name: "--dir", value: Some(("<dir>", ".")), does: "the folder" }],
    of: |given| Ok(Asked::Status(given.dir())),
}, Row {
    name: "forget",
    argument: Some("<name>"),
    does: "has the servers forget a machine that will not come back",
    options: &[
        Choice { name: ONLY_COPIES, value: None, does: "what it alone has a copy of begins again with nothing" },
        Choice { name: "--dir", value: Some(("<dir>", ".")), does: "the folder of another machine" },
    ],
    of: |given| {
        let name = given.argument.to_string_lossy().into_owned();
        Ok(Asked::Forget(Forget { name, dir: given.dir(), only_copies: given.options.contains_key(ONLY_COPIES) }))
    },
}];

/// What a command was given: its argument, and the value of each option, the
/// one that the table gives included.
struct Given {
    argument: OsString,
    options: HashMap<&'static str, OsString>,
}

impl Given {
    fn text(&self, option: &str) -> String {
        self.options[option].to_string_lossy().into_owned()
    }

    fn dir(&self) -> PathBuf {
        PathBuf::from(&self.options["--dir"])
    }

    fn port(&self, option: &str) -> Result<u16, String> {
        let given = self.text(option);
        given.parse().ok().filter(|port| *port > 0).ok_or_else(|| format!("`{option} {given}`: a port is a number from 1 to 65535"))
    }

    fn address(&self) -> Result<IpAddr, String> {
        address_of(&self.argument.to_string_lossy())
    }

    /// What `--store` gives: none when it is not there.
    fn store(&self) -> Result<Option<u64>, String> {
        let given = self.text("--store");
        if !self.options.contains_key("--store") || given.is_empty() {
            return Ok(None);
        }
        let upper = given.to_ascii_uppercase();
        let units = [("MB", 1_000_000), ("GB", 1_000_000_000), ("TB", 1_000_000_000_000_u64)];
        let read = units.into_iter().find_map(|(unit, bytes)| {
            let count = upper.strip_suffix(unit)?;
            let digits = !count.is_empty() && count.chars().all(|c| c.is_ascii_digit());
            count.parse::<u64>().ok().filter(|_| digits)?.checked_mul(bytes).filter(|bytes| *bytes <= i64::MAX as u64)
        });
        let store = read.ok_or_else(|| {
            format!("`--store {given}`: a size is a whole number of MB, GB or TB, in powers of ten, as 40GB")
        })?;
        if store < SMALLEST_STORE {
            return Err(format!("`--store {given}`: a server of a cluster keeps 2 GB at least: give `--store 2GB` or more"));
        }
        Ok(Some(store))
    }

    /// A time of minutes, `15m`, or of hours, `2h`.
    fn time(&self, option: &str) -> Result<Duration, String> {
        let given = self.text(option);
        let count = |unit: char, minutes: u64| given.strip_suffix(unit)?.parse::<u64>().ok()?.checked_mul(minutes);
        let minutes = count('m', 1).or_else(|| count('h', 60)).filter(|minutes| (1..=24 * 60).contains(minutes));
        let minutes = minutes.ok_or_else(|| format!("`{option} {given}`: a time is written 15m or 2h, from 1m to 24h"))?;
        Ok(Duration::from_secs(minutes * 60))
    }
}

fn address_of(given: &str) -> Result<IpAddr, String> {
    given.parse().map_err(|_| format!("{} is not an IP address: give the one that the other machines reach this one at", quoted(given)))
}

/// What a person wrote, as a line shows it: an invitation is a secret.
pub(crate) fn quoted(given: &str) -> String {
    if given.starts_with(HEAD) { "an invitation".into() } else { format!("`{given}`") }
}

/// What the arguments after `cluster` ask for, or a line on what was not
/// understood. `--option value` and `--option=value` are the same.
pub(crate) fn asked(arguments: &[OsString]) -> Result<Asked, String> {
    if arguments.iter().any(|a| a == "--help" || a == "-h") || arguments.first().is_some_and(|a| a == "help") {
        return Ok(Asked::Help);
    }
    let Some((name, given)) = arguments.split_first() else {
        return Err("a command is missing after `vejas-runtime cluster`".into());
    };
    let name = name.to_string_lossy();
    let Some(row) = TABLE.iter().find(|row| row.name == name) else {
        let kind = if name.starts_with('-') { "option" } else { "command" };
        if name.starts_with(HEAD) {
            return Err("an invitation is for `vejas-runtime cluster join <invitation>`".into());
        }
        return Err(format!("`{name}` is no {kind} of `vejas-runtime cluster`{}", meant(&name, TABLE.iter().map(|row| row.name))));
    };
    let command = format!("vejas-runtime cluster {}", row.written());
    let mut argument = None;
    let mut options: HashMap<&'static str, OsString> = HashMap::new();
    let mut given = given.iter();
    while let Some(a) = given.next() {
        let text = a.to_string_lossy();
        if !text.starts_with('-') {
            if row.argument.is_none() || argument.is_some() {
                // what a copy cut in two lines gives has the end of an invitation
                let more = if row.argument == Some(INVITATION) { "an invitation is one word, and there".into() } else { quoted(&text) };
                return Err(format!("{more} is one argument too many: the command is `{command}`"));
            }
            argument = Some(a.clone());
            continue;
        }
        let (option, value) = match a.to_str().and_then(|a| a.split_once('=')) {
            Some((option, value)) => (option.to_string(), Some(OsString::from(value))),
            None => (text.into_owned(), None),
        };
        let Some(choice) = row.options.iter().find(|choice| choice.name == option) else {
            let meant = meant(&option, row.options.iter().map(|choice| choice.name));
            // the end of an invitation can begin with a `-`
            let shown = row.argument != Some(INVITATION) || !meant.is_empty() || !option.contains(|c: char| c != '-' && !c.is_ascii_lowercase());
            let option = if shown { format!("`{option}`") } else { "what begins with a `-`".into() };
            return Err(format!("{option} is no option of `cluster {}`{meant}", row.name));
        };
        let value = match (choice.value, value) {
            (Some(_), Some(value)) => value,
            (Some((written, _)), None) => given
                .next()
                .cloned()
                .ok_or_else(|| format!("`{option}` has no value: it is written `{option} {written}`"))?,
            (None, None) => OsString::new(),
            (None, Some(_)) => return Err(format!("`{option}` takes no value")),
        };
        if options.insert(choice.name, value).is_some() {
            return Err(format!("`{option}` is given twice"));
        }
    }
    if row.argument.is_some() && argument.is_none() {
        return Err(format!("an argument is missing: the command is `{command}`"));
    }
    for choice in row.options {
        if let Some((_, value)) = choice.value {
            options.entry(choice.name).or_insert_with(|| value.into());
        }
    }
    (row.of)(&Given { argument: argument.unwrap_or_default(), options })
}

impl Row {
    fn written(&self) -> String {
        [self.name].into_iter().chain(self.argument).collect::<Vec<_>>().join(" ")
    }
}

impl Choice {
    fn written(&self) -> String {
        [self.name].into_iter().chain(self.value.map(|(value, _)| value)).collect::<Vec<_>>().join(" ")
    }
}

/// The usage of the commands of a cluster, with each option and the value it
/// has when it is not given.
pub(crate) fn usage() -> String {
    let mut lines: Vec<(String, String)> = Vec::new();
    for row in TABLE {
        lines.push((format!("  {}", row.written()), row.does.into()));
        lines.extend(row.options.iter().map(|choice| {
            let value = choice.value.map(|(_, value)| value).filter(|value| !value.is_empty());
            let otherwise = value.map(|value| format!(" ({value})")).unwrap_or_default();
            (format!("      {}", choice.written()), format!("{}{otherwise}", choice.does))
        }));
    }
    let width = lines.iter().map(|(written, _)| written.len()).max().unwrap_or(0);
    let lines: String = lines.iter().map(|(written, does)| format!("{written:width$}  {does}\n")).collect();
    format!(
        "usage: vejas-runtime cluster <command>\n\n\
         Three machines that hold the same streams go on when one of them is lost. Each\n\
         has a folder, which starts it: `init` writes the first, then `invite` and `join`\n\
         one more at a time. Start each machine before you invite the next.\n\n{lines}"
    )
}

/// `Ctrl+C` ends the command, which says so, unless it had done what it was run
/// for. By itself it would not end one that is the first process of a container,
/// or that a script started aside.
fn ends_when_asked(says: impl Fn() -> String + Send + 'static) {
    let _ = ctrlc::set_handler(move || {
        if !here::stopped() {
            eprintln!("{}", says());
        }
        std::process::exit(130)
    });
}

impl Asked {
    /// Run the command. Gives the status the process ends with.
    pub(crate) fn run(self) -> i32 {
        let ran = match self {
            Asked::Init(init) => init.run(),
            Asked::Invite(invite) => {
                ends_when_asked(super::inviting::stopped);
                invite.run()
            }
            Asked::Join(join) => {
                ends_when_asked(|| "stopped: to run `join` again, make another invitation".into());
                join.run()
            }
            Asked::Status(dir) => asking::status(&dir),
            Asked::Forget(forget) => forget.run(),
            Asked::Help => {
                print!("{}", usage());
                Ok(0)
            }
        };
        ran.unwrap_or_else(|why| {
            eprintln!("{why}");
            1
        })
    }
}

impl Init {
    fn run(&self) -> Result<i32, String> {
        self.may_be()?;
        let new = New::begin(&self.dir, &TOP)?;
        let Ports { bus, routes, http } = self.ports;
        here::can_listen(
            self.address,
            &[
                (bus, ": stop it, or give another port with --bus-port"),
                (routes, ": stop it, or give another port with --route-port"),
                (http, ": stop it, or give another port with --http-port"),
            ],
        )?;
        let store = match self.store {
            Some(store) => store,
            None => half_of_free(here::free(&self.dir)?, &here::shown(&self.dir))?,
        };
        let cluster = Cluster {
            store,
            name: self.name.clone(),
            ports: self.ports,
            passwords: Passwords { vejas: secret::<32>()?, sys: secret::<32>()?, route: secret::<32>()?, join: secret::<16>()? },
            public: self.public,
        };
        let first = Machine { name: "m1".into(), address: self.address };
        let (write, read) = (secret::<32>()?, secret::<32>()?);
        for file in cluster.files(&write, &read).iter().chain(&cluster.files_of(&first, &[], 1, new.owner()?)) {
            new.write(file.path, file.mode, file.text.as_bytes())?;
        }
        for folder in EMPTY {
            new.make(folder)?;
        }
        let kept = new.in_place()?;
        print!("{}", self.said(kept, store));
        Ok(0)
    }

    /// Whether the machine may be a cluster's: its address, the name, the ports.
    fn may_be(&self) -> Result<(), String> {
        let Init { address, name, ports, .. } = self;
        if !is_a_name(name) {
            return Err(format!("`{name}` cannot name a cluster: a name has letters, digits, `-`, `_` and `.`, 64 at most"));
        }
        if ports.bus == ports.routes || ports.bus == ports.http || ports.routes == ports.http {
            return Err(format!("the bus, its servers and the runtime each have a port of their own, not {}, {} and {}", ports.bus, ports.routes, ports.http));
        }
        here::of_one_machine(*address)?;
        if !self.public && !here::private(*address) {
            return Err(format!(
                "{address} is not an address of a private network, and the machines of a cluster speak to each other in clear. \
                 Give a private one, that of a VPN for instance, or add {PUBLIC}"
            ));
        }
        Ok(())
    }

    /// What is said once the folder is there. `kept`: its workspace was there.
    fn said(&self, kept: bool, store: u64) -> String {
        let workspace = if kept { "yours, as it was" } else { "your flows, connectors, services, packages and detects" };
        let trial = if self.address.is_loopback() {
            format!("\n{} is reached from this machine alone: this is a trial.\n", self.address)
        } else {
            String::new()
        };
        format!(
            "m1, the first machine of the cluster {name}, is in {dir}:\n\n  \
               compose.yml    its two containers, the bus and the runtime\n  \
               .env           their images, and whose files these are\n  \
               vejas.env      the settings of the runtime: add yours\n  \
               cluster.json   the cluster's name, ports and passwords: keep it to yourself\n  \
               machine/       the server's configuration, this machine's address, its data\n  \
               workspace/     {workspace}\n\
             {trial}\n\
             The panel: http://{panel}/, with the token VEJAS_TOKEN of {SETTINGS_FILE}\n\
             Nothing runs before the three machines are there: each stream has a copy on each.\n\
             Each server of the bus keeps {store} at most (--store): the other machines need as much disk free.\n\n\
             Next, in that folder:\n\n  \
               docker compose up -d\n",
            name = self.name,
            dir = here::shown(&self.dir),
            panel = std::net::SocketAddr::new(self.address, self.ports.http),
            store = size(store),
        )
    }
}

/// What a server keeps when `--store` does not say: half of what is free on
/// the disk of the folder, in whole GB.
fn half_of_free(free: u64, dir: &str) -> Result<u64, String> {
    let half = free / 2 / 1_000_000_000 * 1_000_000_000;
    if half < SMALLEST_STORE {
        return Err(format!(
            "the disk of {dir} has {} free, and a server of the cluster keeps half of that, 2 GB at least: \
             make room on it, choose another folder with --dir, or give --store 2GB",
            size(free)
        ));
    }
    Ok(half)
}

/// `N` random bytes, as a text that a URL, a shell and the server's
/// configuration all take as it is.
fn secret<const N: usize>() -> Result<String, String> {
    Ok(URL_SAFE_NO_PAD.encode(here::random::<N>()?))
}

#[cfg(test)]
#[path = "../tests/machines/command.rs"]
mod tests;
