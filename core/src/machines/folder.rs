//! The files of a machine's folder, as texts. Those of the cluster are the same
//! on every machine; `.env` and what is in `machine/` are the machine's own.
//! Nothing here reads or writes the disk.
//!
//! A machine knows the addresses of those that were there before it, and dials
//! them: nothing is written on the others when one comes. The first one's list
//! alone is completed, once it invites ([`Cluster::completed`]).

use std::net::{IpAddr, SocketAddr};

use serde_json::{json, Value};

/// What the cluster shares, its passwords among it. A folder that has it is a
/// machine's.
pub(crate) const CLUSTER_FILE: &str = "cluster.json";
/// The folder of what is the machine's own.
pub(crate) const MACHINE_FOLDER: &str = "machine";
/// Its server's configuration.
pub(crate) const SERVER_FILE: &str = "machine/nats.conf";
/// What its runtime alone is told.
pub(crate) const MACHINE_FILE: &str = "machine/machine.env";
/// The containers: the file, and what `docker compose` reads beside it.
const COMPOSE_FILE: &str = "compose.yml";
pub(crate) const CONTAINERS_FILE: &str = ".env";
pub(crate) const SETTINGS_FILE: &str = "vejas.env";
/// The other files at the top of the folder.
pub(crate) const TOP: [&str; 3] = [COMPOSE_FILE, SETTINGS_FILE, CONTAINERS_FILE];
/// The files that every machine has from the first one: what an invitation
/// sends, with the workspace.
pub(crate) const SHARED: [&str; 4] = [COMPOSE_FILE, CLUSTER_FILE, SETTINGS_FILE, CONTAINERS_FILE];
/// What the runtime runs, a person's own: the folder that is `VEJAS_ROOT`.
pub(crate) const WORKSPACE_FOLDER: &str = "workspace";
/// The folders that are made empty: the workspace's, and what the server keeps.
pub(crate) const EMPTY: [&str; 6] = [
    "workspace/flows",
    "workspace/connectors",
    "workspace/services",
    "workspace/packages",
    "workspace/detects",
    "machine/data",
];

/// How many machines a cluster has at least.
pub(crate) const MACHINES: usize = 3;

/// The least that a server of a cluster keeps, in bytes (`max_file_store`).
pub(crate) const SMALLEST_STORE: u64 = 2_000_000_000;
/// The least of it that is left beside the runtime's stream: the streams that
/// have a limit of their own keep 403 MB of it (256 MiB of traces, 128 MiB of
/// proposals), and the others, the dead letters and the audit trail among them,
/// have what is left.
const BESIDE_THE_STREAM: u64 = 1_000_000_000;

/// How much the runtime's stream holds at most where each server keeps
/// `store` bytes: what its servers keep, less a quarter for the other streams.
pub(crate) fn stream_room(store: u64) -> u64 {
    store.saturating_sub((store / 4).max(BESIDE_THE_STREAM))
}

/// The bus's image, on the version that `scripts/nats-server.sh` installs.
const NATS_IMAGE: &str = "nats:2.14.11-alpine";
/// The runtime's image, of this program's own version.
const VEJAS_IMAGE: &str = concat!("ghcr.io/cpoder/vejas-runtime:v", env!("CARGO_PKG_VERSION"));

/// The three ports that every machine of the cluster listens on.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Ports {
    /// The bus, for its clients.
    pub(crate) bus: u16,
    /// The bus's servers, for each other.
    pub(crate) routes: u16,
    /// The runtime: the panel, the API and `/readyz`.
    pub(crate) http: u16,
}

/// The passwords of the bus's users. No `Debug`: none of them is printed.
#[derive(Clone, PartialEq)]
pub(crate) struct Passwords {
    /// The runtimes.
    pub(crate) vejas: String,
    /// Who asks the servers how they are.
    pub(crate) sys: String,
    /// The servers, between themselves.
    pub(crate) route: String,
    /// A machine that joins: it reaches the subjects `vejas.join.>`, and
    /// nothing else of the bus.
    pub(crate) join: String,
}

/// What the machines of a cluster share: [`CLUSTER_FILE`].
#[derive(Clone, PartialEq)]
pub(crate) struct Cluster {
    pub(crate) name: String,
    pub(crate) ports: Ports,
    pub(crate) passwords: Passwords,
    /// How many bytes each of its servers keeps at most.
    pub(crate) store: u64,
    /// Its machines may have addresses that the internet reaches.
    pub(crate) public: bool,
}

/// A machine: the name of its server and of its instance, and the address that
/// the others reach it by.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Machine {
    pub(crate) name: String,
    pub(crate) address: IpAddr,
}

/// A file of the folder: its path from there, its mode, its text.
pub(crate) struct File {
    pub(crate) path: &'static str,
    pub(crate) mode: u32,
    pub(crate) text: String,
}

/// The containers. The file names no machine: what differs is in `.env` and in
/// `machine/`.
const COMPOSE: &str = include_str!("compose.yml");

/// Who may read a file that holds a password or a token.
pub(crate) const SECRET: u32 = 0o600;
const PLAIN: u32 = 0o644;

/// In [`CLUSTER_FILE`], whether the option of `cluster init` was given.
const PUBLIC: &str = "clear-on-a-public-network";

/// Whether a cluster or a machine can have this name: it goes as it is in the
/// configuration of the server and in a shell.
pub(crate) fn is_a_name(name: &str) -> bool {
    (1..=64).contains(&name.len()) && name.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

impl Cluster {
    /// What [`CLUSTER_FILE`] says, or what is wrong with it: a value is never
    /// quoted, since it may be a password.
    pub(crate) fn read(text: &str) -> Result<Cluster, String> {
        let all: Value =
            serde_json::from_str(text).map_err(|e| format!("it is not JSON, line {} column {}", e.line(), e.column()))?;
        let text_of = |value: &Value, name: &str| match value.as_str() {
            Some(text) if !text.is_empty() => Ok(text.to_string()),
            _ => Err(format!("it has no `{name}`")),
        };
        let port = |name: &str| {
            let port = all["ports"][name].as_u64().and_then(|port| u16::try_from(port).ok()).filter(|port| *port > 0);
            port.ok_or_else(|| format!("its `ports.{name}` is not a port"))
        };
        let password = |name: &str| text_of(&all["passwords"][name], &format!("passwords.{name}"));
        Ok(Cluster {
            name: text_of(&all["name"], "name")?,
            ports: Ports { bus: port("bus")?, routes: port("routes")?, http: port("http")? },
            passwords: Passwords {
                vejas: password("vejas")?,
                sys: password("sys")?,
                route: password("route")?,
                join: password("join")?,
            },
            store: all["store"]
                .as_u64()
                .filter(|store| *store >= SMALLEST_STORE)
                .ok_or("its `store` is not a number of bytes, 2000000000 at least")?,
            public: all[PUBLIC] == true,
        })
    }

    /// The files that are the same on every machine: `write` and `read` are the
    /// two tokens of the runtime.
    pub(crate) fn files(&self, write: &str, read: &str) -> Vec<File> {
        vec![
            File { path: COMPOSE_FILE, mode: PLAIN, text: COMPOSE.into() },
            File { path: CLUSTER_FILE, mode: SECRET, text: self.json() },
            File { path: SETTINGS_FILE, mode: SECRET, text: settings(write, read, stream_room(self.store)) },
        ]
    }

    fn json(&self) -> String {
        let Cluster { name, ports, passwords, store, public } = self;
        let all = json!({
            "//": [
                "What the machines of this cluster share. Whoever has its passwords is in: keep the file to yourself.",
                "Written by `vejas-runtime cluster`. The same file on every machine."
            ],
            "name": name,
            "passwords": {
                "join": passwords.join,
                "route": passwords.route,
                "sys": passwords.sys,
                "vejas": passwords.vejas
            },
            "ports": {"bus": ports.bus, "http": ports.http, "routes": ports.routes},
            (PUBLIC): public,
            "store": store
        });
        format!("{all:#}\n")
    }

    /// The files of `machine` alone, which come beside [`Cluster::files`].
    /// `before` are the machines that are there already, and `servers` how many
    /// its server counts ([`Cluster::routes`]).
    pub(crate) fn files_of(&self, machine: &Machine, before: &[Machine], servers: usize, owner: (u32, u32)) -> Vec<File> {
        vec![
            File { path: CONTAINERS_FILE, mode: PLAIN, text: containers(owner) },
            File { path: SERVER_FILE, mode: SECRET, text: self.server(machine, before, servers) },
            File { path: MACHINE_FILE, mode: SECRET, text: self.runtime(machine) },
        ]
    }

    /// The list of what the server of `machine` dials: those that were there
    /// `before` it, then itself. A server that starts with nothing takes the
    /// number of these lines for the size of the cluster, so there are `servers`
    /// of them: what lacks is the machine's own address again. A path makes it
    /// another text, since the server drops a line that it has already; it
    /// closes at once a route to itself.
    fn routes(&self, machine: &Machine, before: &[Machine], servers: usize) -> String {
        let line = |to: &Machine, path: &str| {
            let at = SocketAddr::new(to.address, self.ports.routes);
            format!("    \"nats://route:{}@{at}{path}\"  # {}\n", self.passwords.route, to.name)
        };
        let dialled = before.iter().chain([machine]).map(|to| line(to, ""));
        let again = (before.len() + 2..=servers).map(|number| line(machine, &format!("/{number}")));
        let lines: String = dialled.chain(again).collect();
        format!("  routes: [\n{lines}  ]\n")
    }

    /// The text of the [`SERVER_FILE`] of the first machine with [`MACHINES`]
    /// lines in its list, or None when that list is not the one that `cluster
    /// init` writes. It writes a single one, so that two machines have a leader
    /// and can invite the third.
    pub(crate) fn completed(&self, first: &Machine, text: &str) -> Option<String> {
        let list = |servers| self.routes(first, &[], servers);
        let (head, tail) = text.split_once(&list(1))?;
        Some([head, &list(MACHINES), tail].concat())
    }

    /// The configuration of the machine's NATS server. Every text is quoted: a
    /// password that begins as a number would be read as one.
    fn server(&self, machine: &Machine, before: &[Machine], servers: usize) -> String {
        let Passwords { vejas, sys, route, join } = &self.passwords;
        let bus = SocketAddr::new(machine.address, self.ports.bus);
        let routes = SocketAddr::new(machine.address, self.ports.routes);
        format!(
            r#"# The bus of {me}, one server of the cluster "{cluster}". It is started in this folder: nats-server -c nats.conf
# Written by `vejas-runtime cluster`.
server_name: "{me}"
listen: "{bus}"
client_advertise: "{bus}"

# what it keeps: the streams, their messages, the state of the units
jetstream {{
  store_dir: "data"
  # What this server keeps at most, in bytes, the same on every machine. It can be raised
  # while the server runs, not lowered: docker compose kill -s HUP nats
  max_file_store: {store}
}}

cluster {{
  name: "{cluster}"
  listen: "{routes}"
  advertise: "{routes}"
  authorization {{
    user: "route"
    password: "{route}"
  }}
  # The servers that this one dials, itself among them. A server that starts
  # with nothing counts these lines for the size of the cluster, and waits for
  # as many before it chooses a leader: remove none. An address with a path, /3,
  # is this machine's again, in the place of one that is not known yet.
{dials}}}

# SYS asks the servers how they are. VEJAS has the streams. JOIN is a machine
# that joins: it reaches one door of VEJAS, and hears nothing of the rest.
accounts {{
  SYS {{
    users: [{{user: "sys", password: "{sys}"}}]
  }}
  VEJAS {{
    jetstream: enabled
    users: [{{user: "vejas", password: "{vejas}"}}]
    exports: [{{service: "vejas.join.>", accounts: [JOIN]}}]
  }}
  JOIN {{
    users: [{{user: "join", password: "{join}"}}]
    imports: [{{service: {{account: VEJAS, subject: "vejas.join.>"}}}}]
  }}
}}
system_account: SYS
"#,
            me = machine.name,
            cluster = self.name,
            store = self.store,
            dials = self.routes(machine, before, servers),
        )
    }

    /// What the runtime of this machine alone is told.
    fn runtime(&self, machine: &Machine) -> String {
        let bus = SocketAddr::new(machine.address, self.ports.bus);
        let http = SocketAddr::new(machine.address, self.ports.http);
        format!(
            r#"# What the runtime of {me} alone is told. {settings} has the rest.
# Written by `vejas-runtime cluster`.
# the server of this machine: the runtime learns the others from it, and goes over to them when it stops
NATS_URL=nats://vejas:{password}@{bus}
VEJAS_INSTANCE={me}
VEJAS_HTTP_ADDR={http}
"#,
            me = machine.name,
            settings = SETTINGS_FILE,
            password = self.passwords.vejas,
        )
    }
}

impl Machine {
    /// The machine that [`MACHINE_FILE`] is about. The error quotes nothing of
    /// it: a password is there.
    pub(crate) fn read(text: &str) -> Result<Machine, String> {
        let name = setting(text, "VEJAS_INSTANCE").ok_or("it has no `VEJAS_INSTANCE`")?;
        let address = setting(text, "NATS_URL").and_then(|servers| address_in(servers.split(',').next()?));
        Ok(Machine { name: name.into(), address: address.ok_or("its `NATS_URL` has no address of a server")? })
    }
}

/// How many copies of a stream [`SETTINGS_FILE`] asks for: one, as the runtime
/// does, when it does not say.
pub(crate) fn copies_asked(text: &str) -> u64 {
    setting(text, "VEJAS_REPLICAS").and_then(|copies| copies.parse().ok()).unwrap_or(1)
}

/// The text of [`CONTAINERS_FILE`] for a machine whose files are `owner`'s: the
/// rest is as it came.
pub(crate) fn owned(text: &str, (user, group): (u32, u32)) -> String {
    let others = text.lines().filter(|line| !line.trim_start().starts_with("OWNER="));
    others.chain([format!("OWNER={user}:{group}").as_str()]).flat_map(|line| [line, "\n"]).collect()
}

/// The image of the runtime, from [`CONTAINERS_FILE`]: this program's own when
/// it names none.
pub(crate) fn image(text: &str) -> &str {
    setting(text, "VEJAS_IMAGE").unwrap_or(VEJAS_IMAGE)
}

/// The addresses that a server dials, from [`SERVER_FILE`], each once.
pub(crate) fn dialled(text: &str) -> Vec<IpAddr> {
    let url = |line: &str| address_in(line.trim().strip_prefix("\"nats://")?.split('"').next()?);
    let mut addresses = Vec::new();
    for address in text.lines().filter_map(url) {
        if !addresses.contains(&address) {
            addresses.push(address);
        }
    }
    addresses
}

/// The names of the machines that a server dials, from [`SERVER_FILE`]: each is
/// said beside its address.
pub(crate) fn dialled_names(text: &str) -> Vec<String> {
    let name = |line: &str| line.trim().strip_prefix("\"nats://")?.rsplit_once('#').map(|(_, name)| name.trim().to_string());
    let mut names = Vec::new();
    for name in text.lines().filter_map(name).filter(|name| is_a_name(name)) {
        if !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

/// What `name` is set to: the last line that sets it, as a shell reads them.
fn setting<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let set = |line: &'a str| line.trim().strip_prefix(name)?.strip_prefix('=');
    text.lines().filter_map(set).next_back().map(|value| value.trim_matches(['"', '\''])).filter(|value| !value.is_empty())
}

/// The address in a URL of the bus that has a user and a port, and a path or
/// none.
fn address_in(url: &str) -> Option<IpAddr> {
    url.rsplit_once('@')?.1.split('/').next()?.parse::<SocketAddr>().ok().map(|at| at.ip())
}

/// The settings of the runtimes. A shell reads the file too, for a machine
/// without containers: no value has a character that means something there.
fn settings(write: &str, read: &str, stream: u64) -> String {
    format!(
        r#"# The settings of the runtime, the same on every machine. Add yours: docs/book/src/reference/env-vars.md lists them.
# Written by `vejas-runtime cluster`. A change goes to each machine, then: docker compose up -d
VEJAS_CLUSTER=1
VEJAS_REPLICAS=3
VEJAS_ROOT=workspace
# the most the stream of the messages holds, in bytes, below what each server keeps
# (max_file_store in machine/nats.conf). Full, it refuses what comes and loses nothing
VEJAS_STREAM_MAX_BYTES={stream}

# the panel and the API: the first token opens everything, the second the reads
VEJAS_TOKEN={write}
VEJAS_READ_TOKEN={read}

# a stop is seen by a balancer (/readyz) this long before it begins
VEJAS_DRAIN_SECS=3
# 0, no limit: behind a balancer every connection comes from its address
VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0

# the public name, once a balancer stands in front
#VEJAS_HOSTS=vejas.example
# agents propose and a person approves: the three go together
#VEJAS_REQUIRE_APPROVAL=1
#VEJAS_AGENT_TOKEN=
#VEJAS_APPROVAL_TOKEN=
# the secrets of the flows, from one store for the three machines
#VAULT_ADDR=
#VAULT_TOKEN=
"#
    )
}

/// What `docker compose` reads beside `compose.yml`.
fn containers((user, group): (u32, u32)) -> String {
    format!(
        r#"# What the containers of this machine run, and as whom: compose.yml reads it.
# Written by `vejas-runtime cluster`.
VEJAS_IMAGE={VEJAS_IMAGE}
NATS_IMAGE={NATS_IMAGE}
# the user and the group whose folder this is
OWNER={user}:{group}
"#
    )
}

#[cfg(test)]
#[path = "../tests/machines/folder.rs"]
mod tests;
