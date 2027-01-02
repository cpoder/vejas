//! `cluster join`: the folder of a new machine, from an invitation. Everything
//! is kept in memory until it is all here and this machine is known to be able
//! to serve: what is stopped before leaves nothing.

use std::fmt;
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use vejas_connector::bus::{self, Bus};

use super::exchange::{Door, Heard, Joiner, AGAIN};
use super::files::Files;
use super::folder::{Cluster, Machine, Ports, CLUSTER_FILE, CONTAINERS_FILE, SHARED, WORKSPACE_FOLDER};
use super::here::{self, shown, New};
use super::invitation::Invitation;
use crate::room::size;

/// How long an answer is waited for before the question is sent again.
const EACH: Duration = Duration::from_secs(5);
/// How long a port of another machine is given to take a connection.
const REACHED_WITHIN: Duration = Duration::from_secs(5);
/// How far apart two clocks can be without a word, in milliseconds.
const APART: u64 = 2000;
/// What a person can do of a port that is taken. The program that has it may
/// be the bus of the cluster, when this is not the new machine.
const TAKEN: &str = ". If it is the bus of a machine of the cluster, this is not the new machine; otherwise stop it. \
                     Each port is the same on every machine";
/// What is said on the machine whose address is in the invitation.
const INVITER: &str = "this is the machine that invites: run `join` on the new machine, or give its own address with --address";
/// The folder is there, and the other machine has not answered since.
const UNHEARD: &str = "The machine that invites has not heard that the files are here: `cluster invite` may have been stopped there. \
                       This folder is whole.";

/// What `cluster join` is given. No error and no `Debug` shows the invitation.
#[derive(PartialEq)]
pub(crate) struct Join {
    pub(crate) invitation: String,
    /// That of this machine, when it is not the one it reaches the other from.
    pub(crate) address: Option<IpAddr>,
    pub(crate) dir: PathBuf,
}

impl fmt::Debug for Join {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Join").field("address", &self.address).field("dir", &self.dir).finish_non_exhaustive()
    }
}

impl Join {
    pub(crate) fn run(&self) -> Result<i32, String> {
        let invitation = Invitation::read(&self.invitation)?;
        // an invitation serves once: what can be known here is known before it does
        let given = [&SHARED[..], &[WORKSPACE_FOLDER]].concat();
        drop(New::begin(&self.dir, &given)?);
        let at = invitation.at;
        let reached_from = reached(at)?;
        let address = self.address.unwrap_or(reached_from);
        here::of_one_machine(address)?;
        // its ports are taken by the cluster: that is said before they are tried
        if address == at.ip() {
            return Err(INVITER.into());
        }
        here::can_listen(address, &[(at.port(), TAKEN)])?;
        let mut way = Way { bus: connect(&invitation)?, subject: invitation.subject() };
        let mut joiner = Joiner::new(&mut way, &invitation, here::random()?);

        let asked = now();
        let first = joiner.place(address)?;
        let me = Machine { name: first.place.name.clone(), address };
        println!("{} answers: this machine is {}", at.ip(), me.name);
        if let Some(apart) = apart(asked, first.now, now()) {
            println!("{}", clocks(at.ip(), apart));
        }
        // from here on the invitation serves no other run
        let cut = |why: String| format!("{why}. Nothing is written here. {AGAIN}");
        let files = Files::of(&joiner.files(&first).map_err(cut)?).map_err(cut)?;
        let cluster = files.text(CLUSTER_FILE).and_then(|text| {
            Cluster::read(text).map_err(|why| format!("the `{CLUSTER_FILE}` that came cannot be used: {why}"))
        });
        let cluster = cluster.map_err(cut)?;
        let Ports { bus, routes, http } = cluster.ports;
        here::can_listen(address, &[(bus, TAKEN), (routes, TAKEN), (http, TAKEN)]).map_err(cut)?;
        reaches(&first.place.others, cluster.ports).map_err(cut)?;

        let new = New::begin(&self.dir, &given)?;
        let write = || {
            files.write(&new)?;
            for file in cluster.files_of(&me, &first.place.others, first.place.servers, new.owner()?) {
                // that one came, with the images of the others
                if file.path != CONTAINERS_FILE {
                    new.write(file.path, file.mode, file.text.as_bytes())?;
                    new.allow(file.path, file.mode)?;
                }
            }
            new.make("machine/data")
        };
        write().map_err(|why| format!("{why}. {AGAIN}"))?;
        new.in_place().map_err(|why| format!("{why}. {AGAIN}"))?;
        print!("{}", self.said(&me, &files.counted()));
        if let Some(line) = here::free(&self.dir).ok().and_then(|free| short_of(free, cluster.store)) {
            println!("\n{line}");
        }
        if !joiner.written(&first) {
            println!("\n{UNHEARD}");
        }
        Ok(0)
    }

    /// What is said once the folder is there.
    fn said(&self, me: &Machine, files: &str) -> String {
        let trial = match me.address.is_loopback() {
            true => format!("{} is reached from this machine alone: this is a trial.\n", me.address),
            false => String::new(),
        };
        format!(
            "{} is in {}, with {files}.\n{trial}\nNext, in that folder:\n\n  docker compose up -d\n",
            me.name,
            shown(&self.dir)
        )
    }
}

/// What is said of a disk that has less free than a server may keep.
fn short_of(free: u64, store: u64) -> Option<String> {
    (free < store).then(|| {
        format!(
            "The disk of this machine has {} free, less than the {} that a server keeps at most: this one keeps what it \
             can, and once its disk is full the cluster counts on the others.",
            size(free),
            size(store)
        )
    })
}

/// The way to the machine that invites: a request on its bus.
struct Way {
    bus: Bus,
    subject: String,
}

impl Door for Way {
    fn ask(&mut self, request: &[u8]) -> Heard {
        let since = Instant::now();
        match self.bus.request(&self.subject, request.to_vec(), EACH) {
            Ok(answer) => Heard::Answer(answer.data.to_vec()),
            Err(why) if why.contains("no responders") => {
                thread::sleep(Duration::from_secs(1));
                Heard::Nobody
            }
            Err(_) => {
                thread::sleep(EACH.saturating_sub(since.elapsed()));
                Heard::Nothing
            }
        }
    }

    fn say(&mut self, line: &str) {
        println!("{line}");
    }
}

/// The address of this machine that reaches the bus `at`.
fn reached(at: SocketAddr) -> Result<IpAddr, String> {
    let way = TcpStream::connect_timeout(&at, REACHED_WITHIN).and_then(|way| way.local_addr());
    way.map(|here| here.ip()).map_err(|e| {
        format!("{at}, the bus of the machine that invites, cannot be reached ({e}): its port {} must be open to this machine", at.port())
    })
}

fn connect(invitation: &Invitation) -> Result<Bus, String> {
    let (at, password) = (invitation.at, invitation.password());
    bus::connect_own(&format!("nats://join:{password}@{at}")).map_err(|why| no_bus(at, &why, &password))
}

/// Why there is no connection to the bus `at`. The line never has the password.
fn no_bus(at: SocketAddr, why: &str, password: &str) -> String {
    match why.to_ascii_lowercase().contains("authorization") {
        true => format!("{at} does not take this invitation: it is of another cluster, or this one was made again since. {AGAIN}"),
        false => format!("{at} does not answer as a bus: {}", why.replace(password, "***")),
    }
}

/// This machine reaches each of the others, whose servers and its own speak to
/// each other.
fn reaches(others: &[Machine], ports: Ports) -> Result<(), String> {
    let closed: Vec<String> = thread::scope(|scope| {
        let mut tried = Vec::new();
        for machine in others {
            for port in [ports.bus, ports.routes] {
                let at = SocketAddr::new(machine.address, port);
                let look = move || TcpStream::connect_timeout(&at, REACHED_WITHIN).err().map(|e| format!("{at} of {} ({e})", machine.name));
                tried.push(scope.spawn(look));
            }
        }
        tried.into_iter().filter_map(|look| look.join().ok().flatten()).collect()
    });
    match closed.is_empty() {
        true => Ok(()),
        false => Err(format!(
            "this machine cannot reach {}: the ports {} and {} of every machine must be open to the others",
            closed.join(", "),
            ports.bus,
            ports.routes
        )),
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// How far the other machine's clock is from this one's, when that is worth a
/// word: it read `there` at some time between `asked` and `heard` here. Above
/// zero when it is ahead.
fn apart(asked: u64, there: u64, heard: u64) -> Option<i64> {
    let ahead = there.saturating_sub(heard) as i64;
    let behind = asked.saturating_sub(there) as i64;
    Some(if ahead > 0 { ahead } else { -behind }).filter(|apart| apart.unsigned_abs() > APART)
}

fn clocks(other: IpAddr, apart: i64) -> String {
    let way = if apart > 0 { "behind" } else { "ahead of" };
    format!("the clock of this machine is {} s {way} that of {other}: keep the time of every machine by NTP", apart.unsigned_abs() / 1000)
}

#[cfg(test)]
#[path = "../tests/machines/joining.rs"]
mod tests;
