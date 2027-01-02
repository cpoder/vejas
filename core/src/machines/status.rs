//! How a cluster is. [`Seen`] is what its servers and its runtimes answered,
//! [`Seen::said`] what a person reads of it: one sentence, a line a machine,
//! what to do. Nothing here asks: that is `asking.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use serde_json::{json, Value};

use crate::ready::VERSIONS_UNREAD;

use super::exchange::Place;
use super::folder::{Machine, MACHINES};
use crate::room::size;

/// What the servers answered, one document each.
#[derive(Default)]
pub(crate) struct Answers {
    /// `$SYS.REQ.SERVER.PING.VARZ`: who each one is.
    pub(crate) servers: Vec<Value>,
    /// `$SYS.REQ.SERVER.PING.JSZ`: what each one keeps, and what it knows of
    /// the copies that the others have.
    pub(crate) kept: Vec<Value>,
    /// The names of every stream, those that no server above keeps among them.
    /// None when the bus did not say.
    pub(crate) streams: Option<Vec<String>>,
    /// The consumers of these streams, each after its stream, wherever they are.
    pub(crate) consumers: Vec<(String, String)>,
    /// `$SYS.REQ.SERVER.PING.RAFTZ`, for each of [`GROUPS`]: the servers that
    /// each one counts in them, and what it has of them on its disk.
    pub(crate) groups: Vec<Value>,
    /// The names of the machines that this one's server dials, from its file:
    /// servers that began empty know no other.
    pub(crate) dialled: Vec<String>,
}

/// A cluster, as it is now.
#[derive(Debug, PartialEq)]
pub(crate) struct Seen {
    /// Its machines, in the order they came.
    pub(crate) machines: Vec<There>,
    /// What each server holds and what it may, as it says.
    room: BTreeMap<String, Room>,
    /// The one whose folder is looked at.
    here: Machine,
    /// How many servers the bus counts: more than half must be up.
    counted: usize,
    /// Those that their leader counts, itself among them.
    members: Vec<Member>,
    /// They have a leader. Without one, the bus makes nothing and takes nothing.
    pub(crate) led: bool,
    /// The machines that are up and began empty, while a group has no leader
    /// because of it: that group waits for every one of its machines.
    empty: BTreeSet<String>,
    /// Those of them that have nothing of any stream.
    bare: BTreeSet<String>,
    /// No machine that is up knows anything of what the cluster held.
    blank: bool,
    /// The streams, and the consumers that a unit comes back to.
    pub(crate) kept: Vec<Kept>,
    /// The streams and the consumers that no machine that is up has a copy of;
    /// None when the bus did not give the list.
    pub(crate) hidden: Option<Vec<String>>,
    /// A stream, and a machine that its copies or those of one of its
    /// consumers name.
    named: BTreeSet<(String, String)>,
    /// Every server that is up has said what it keeps.
    complete: bool,
    /// How many copies `VEJAS_REPLICAS` asks for.
    asked: u64,
}

/// A machine of the cluster.
#[derive(Debug, PartialEq)]
pub(crate) struct There {
    pub(crate) name: String,
    /// Where it is reached. The others do not say it of one that is gone.
    pub(crate) address: Option<IpAddr>,
    pub(crate) server: Server,
    pub(crate) runtime: Runtime,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Server {
    Up,
    /// It answers, and keeps no streams: it could not open its folder, or the
    /// disk is full.
    WithoutStreams,
    /// It does not answer, and how long ago another one last heard from it.
    Gone(Option<Duration>),
}

/// What a server holds on its disk and what it may (`max_file_store`), in
/// bytes. Past it, it takes nothing more of any stream, not even a purge.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Room {
    held: u64,
    most: u64,
}

/// From this share of what a server may keep on, it is said, in percent.
const NEARLY_FULL: u64 = 80;

fn room_of(kept: &[Value]) -> BTreeMap<String, Room> {
    let room = |answer: &Value| {
        let name = answer["server"]["name"].as_str()?;
        let held = answer["data"]["storage"].as_u64()?;
        let most = answer["data"]["config"]["max_storage"].as_u64().filter(|most| *most > 0)?;
        Some((name.to_string(), Room { held, most }))
    };
    kept.iter().filter_map(room).collect()
}

/// A server, as the leader of the servers counts it.
#[derive(Debug, PartialEq)]
struct Member {
    name: String,
    /// What the bus knows it by. A leader that was started after this one was
    /// gone has never heard its name.
    id: String,
    /// It has all that the leader decided.
    current: bool,
    /// How long ago the leader heard it, if it did since it leads.
    heard: Option<Duration>,
}

/// What can be done now to have a machine forgotten.
#[derive(Debug, PartialEq)]
pub(crate) enum Leaving {
    /// The servers can be asked to forget the one that they know by this id.
    Can(String),
    /// The servers do not count it, and these streams still name it: each can
    /// be asked to take it from its copies.
    Named(Vec<String>),
    /// It has no copy of anything, and some streams or consumers still count
    /// it: each can be asked to count those that have one ([`Kept::recount`]).
    Counted(Vec<(String, String)>),
    /// It cannot be now: why, and what to do.
    Not(String),
    /// It answers.
    Up,
    /// Nobody knows it, or not any more.
    Unknown,
}

/// What `GET /readyz` of a runtime gave.
#[derive(Debug, PartialEq)]
pub(crate) enum Runtime {
    Ready,
    /// It answers that it takes no request, and why.
    NotReady(String),
    Silent,
    /// The machine is gone, and nobody says where it was.
    NotAsked,
    /// The runtimes ask for a client certificate, which this command does not
    /// have.
    AsksCertificate,
}

/// A stream, or a consumer of one: its copies, as the one that leads them sees
/// them.
#[derive(Debug, PartialEq)]
pub(crate) struct Kept {
    pub(crate) stream: String,
    pub(crate) consumer: Option<String>,
    /// How many it should have.
    copies: u64,
    /// The machines that are up and have a copy, and whether it has everything.
    /// Empty when no copy leads: nobody can say then.
    on: Vec<(String, bool)>,
    /// The machines that have a copy, up or gone, as the servers that keep one
    /// name them.
    have: BTreeSet<String>,
    /// What the servers call those that keep it, together.
    group: String,
    /// No copy leads it, and the machines that are up have nothing of it.
    nothing: bool,
    /// The machines that this group counts, and that have no copy. A server
    /// before 2.15 counts again one that was replaced and is started with what
    /// it had. For a copy to lead, more than half of all that are counted must
    /// be up.
    also: BTreeSet<String>,
    /// What has the servers count those that have a copy, and no other: the
    /// subject of the request, and its body.
    recount: (String, String),
}

impl Kept {
    /// No copy leads it, and no machine that has one is missing: it is one that
    /// it only counts that it lacks.
    fn stands(&self, seen: &Seen) -> bool {
        self.on.is_empty() && !self.also.is_empty() && seen.lost(self).is_empty()
    }

    /// As a person reads it.
    fn name(&self) -> String {
        match &self.consumer {
            Some(consumer) => consumer_named(consumer, &self.stream),
            None => self.stream.clone(),
        }
    }
}

/// Streams and consumers that wait for machines that are gone: no copy leads
/// them, and too few of their copies are on machines that are up.
struct Waiting {
    /// A consumer is not among them beside its own stream.
    names: Vec<String>,
    /// The machines that are gone and have a copy.
    lost: Vec<String>,
    /// How many copies each should have.
    copies: u64,
    /// How many of those that are gone must be back for one to lead.
    back: u64,
}

/// Why no server said anything.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Quiet {
    /// No connection, and what the machine says of it.
    Unreached(String),
    /// The server does not take the password.
    Refused,
    /// It took the connection, and gave no answer to the user `sys`.
    Mute,
}

impl Seen {
    /// What the servers' answers say, seen from the machine `me`: the runtimes
    /// are not asked yet.
    pub(crate) fn of(answers: &Answers, me: &Machine, asked: u64) -> Seen {
        let mut machines: Vec<There> = Vec::new();
        for server in &answers.servers {
            let data = &server["data"];
            let Some(name) = data["server_name"].as_str() else { continue };
            // where the others reach it, whatever it listens on
            let address = [&data["host"], &data["cluster"]["addr"]].into_iter().find_map(|address| {
                address.as_str()?.parse::<IpAddr>().ok().filter(|address| !address.is_unspecified())
            });
            let without = answers.kept.iter().any(|kept| kept["server"]["name"] == name && kept["data"]["disabled"] == true);
            let server = if without { Server::WithoutStreams } else { Server::Up };
            machines.push(There { name: name.into(), address, server, runtime: Runtime::NotAsked });
        }
        let up: Vec<String> = machines.iter().filter(|m| m.server == Server::Up).map(|m| m.name.clone()).collect();
        let disks = Disks::of(&answers.groups);
        let mut kept = kept_of(&answers.kept, &up);
        for one in &mut kept {
            one.also = disks.also(one);
            one.nothing = disks.have_nothing_of(one, &up);
        }
        let blank = !up.is_empty() && up.iter().all(|name| disks.blank.contains(name.as_str()));

        // a machine that is gone is known by what the others keep with it
        let mut gone: Vec<(String, Duration)> = Vec::new();
        let named = answers.kept.iter().flat_map(|kept| peers_of(&kept["data"])).map(|peer| {
            let (name, heard) = (name_of(peer), Duration::from_nanos(peer["active"].as_u64().unwrap_or(0)));
            (name, heard)
        });
        // one that is alone and was started again names them on its disk only
        let on_disk = disks.members().into_iter().chain(answers.dialled.iter().filter(|_| blank).cloned());
        for (name, heard) in named.chain(on_disk.map(|name| (name, Duration::ZERO))) {
            if machines.iter().any(|m| m.name == name) {
                continue;
            }
            match gone.iter_mut().find(|(known, _)| *known == name) {
                Some((_, ago)) => *ago = heard.max(*ago),
                None => gone.push((name, heard)),
            }
        }
        machines.extend(gone.into_iter().map(|(name, ago)| There {
            address: None,
            server: Server::Gone(Some(ago).filter(|ago| !ago.is_zero())),
            runtime: Runtime::NotAsked,
            name,
        }));
        match machines.iter_mut().find(|m| m.name == me.name) {
            Some(here) => here.address = here.address.or(Some(me.address)),
            None => machines.push(There {
                name: me.name.clone(),
                address: Some(me.address),
                server: Server::Gone(None),
                runtime: Runtime::NotAsked,
            }),
        }
        machines.sort_by(|a, b| (a.name.len(), &a.name).cmp(&(b.name.len(), &b.name)));

        let meta = || answers.kept.iter().map(|kept| (&kept["server"]["name"], &kept["data"]["meta_cluster"]));
        // a machine whose word is missing may have what the others do not
        let all_said = up.iter().all(|name| answers.kept.iter().any(|kept| kept["server"]["name"] == name.as_str()));
        let hidden = answers.streams.as_ref().filter(|_| all_said).map(|names| {
            let there = |name: &str| kept.iter().any(|kept| kept.stream == name);
            let read = consumers_of(&answers.kept);
            let alone = answers.consumers.iter().filter(|(stream, name)| {
                there(stream) && !of_the_moment(name) && !read.iter().any(|(of, is)| of == stream && is == name)
            });
            let streams = names.iter().filter(|name| !there(name)).cloned();
            streams.chain(alone.map(|(stream, name)| consumer_named(name, stream))).collect()
        });
        // once every machine is up, a group waits for nobody
        let away = machines.iter().any(|machine| machine.server != Server::Up);
        Seen {
            machines,
            room: room_of(&answers.kept),
            here: me.clone(),
            counted: meta().filter_map(|(_, meta)| meta["cluster_size"].as_u64()).max().unwrap_or(0) as usize,
            members: members_of(&answers.kept),
            led: led(&answers.kept),
            empty: if away { disks.empty(&up) } else { BTreeSet::new() },
            bare: up.iter().filter(|name| disks.bare(name)).cloned().collect(),
            blank,
            kept,
            hidden,
            named: named_of(&answers.kept),
            complete: all_said,
            asked,
        }
    }
}

/// Whether the servers have a leader, from what each says it keeps
/// ([`Answers::kept`]).
pub(crate) fn led(kept: &[Value]) -> bool {
    kept.iter().any(|kept| kept["server"]["name"].is_string() && kept["server"]["name"] == kept["data"]["meta_cluster"]["leader"])
}

/// How long the leader of the servers has not heard a machine that is gone: it
/// hears each one every second, and one that is slow to answer is not gone.
const GONE_AFTER: Duration = Duration::from_secs(5);

impl Seen {
    /// The place of a new machine, or why it cannot come now and what to do.
    /// `instead` is the machine that it replaces.
    ///
    /// It dials every other machine, so each must be up. The one that it
    /// replaces is forgotten once it is there: what the others keep must be led
    /// and current for that ([`Seen::leaving`]), so it is looked at before.
    ///
    /// `again`: it takes the name of the one that it replaces too, which the
    /// servers count already. That is for when they can forget none, and then
    /// the others that are gone keep nobody from coming.
    pub(crate) fn place(&self, instead: Option<&str>, again: bool) -> Result<Place, String> {
        let replaced = |machine: &There| Some(machine.name.as_str()) == instead;
        if self.twins().is_some() {
            return Err(self.sentence());
        }
        if let Some(name) = instead {
            match self.machines.iter().find(|machine| replaced(machine)) {
                // those that have nothing, and know no other, take whoever comes
                None if again && self.blank && !self.built() => {}
                None if !(self.led && self.complete) => return Err(self.unsaid()),
                None => {
                    let known: Vec<String> = self.machines.iter().map(|m| m.name.clone()).collect();
                    return Err(format!(
                        "the bus knows no machine {name}, only {}. A new machine that replaces none is invited without --in-place-of",
                        named(&known)
                    ));
                }
                Some(machine) if !matches!(machine.server, Server::Gone(_)) => {
                    return Err(format!("{name} is up. If it is to be replaced, there first: `docker compose down`"));
                }
                Some(_) if again && !self.waits() => {
                    return Err(match self.led && self.complete {
                        true => format!("{name} can be forgotten, and the new machine gets a name of its own: leave --with-its-name out"),
                        false => self.unsaid(),
                    });
                }
                Some(_) => {}
            }
        }
        let way_back = self.way_back().map(|way| format!(" {way}"));
        let stops = |machine: &&There| match machine.server {
            Server::Up => false,
            Server::Gone(_) if again => machine.name == self.here.name,
            _ => !replaced(machine),
        };
        if let Some(away) = self.machines.iter().find(stops) {
            let name = &away.name;
            return Err(match away.server {
                Server::WithoutStreams => {
                    format!("{name} is up and keeps no streams, and a new machine needs every other. There: `docker compose logs nats`")
                }
                _ if *name == self.here.name => "the server of this machine does not answer. Here: `docker compose up -d`, then invite".into(),
                // without a leader, nothing can be forgotten either
                _ if instead.is_some() && self.led && !self.waits() => format!(
                    "{name} is gone too, and a new machine needs every other. There first: `docker compose up -d`. \
                     If it is lost: `vejas-runtime cluster forget {name}`"
                ),
                _ if instead.is_some() || self.waits() => format!(
                    "{name} is gone{}, and a new machine needs every other. There first: `docker compose up -d`.{}",
                    if instead.is_some() { " too" } else { "" },
                    way_back.unwrap_or_default()
                ),
                _ => format!(
                    "{name} is gone, and a new machine needs every other. There first: `docker compose up -d`. \
                     If {name} is lost, the new machine takes its place: `vejas-runtime cluster invite --in-place-of {name}`"
                ),
            });
        }
        if self.counted == 0 || (!again && (self.waits() || (self.built() && !self.led))) {
            return Err(self.stuck());
        }
        if let Some(first) = instead.filter(|_| !again).and_then(|_| self.unsettled()) {
            return Err(format!("{first}, and the new machine begins empty: ask again in a few seconds"));
        }
        let mut others = Vec::new();
        for machine in self.machines.iter().filter(|m| m.server == Server::Up) {
            let address = machine.address.ok_or_else(|| {
                format!("nobody says where {} is reached: `listen` in its machine/nats.conf has no address", machine.name)
            })?;
            others.push(Machine { name: machine.name.clone(), address });
        }
        Ok(match instead.filter(|_| again) {
            // the servers that are left count them all, and so does this one
            Some(name) => Place { name: name.into(), others, servers: self.total() },
            None => Place { name: self.next(), servers: (others.len() + 1).max(MACHINES), others },
        })
    }

    /// Nothing goes on by itself: fewer than a majority of the machines are up,
    /// or one of them began empty and its group waits for every other.
    fn waits(&self) -> bool {
        self.built() && (self.up().len() < self.majority() || !self.empty.is_empty())
    }

    /// How many machines must be up for the servers to have a leader.
    fn majority(&self) -> usize {
        self.total() / 2 + 1
    }

    /// The machines that are gone, but this one: while the cluster waits for
    /// them, each can come again with its name.
    pub(crate) fn awaited(&self) -> Vec<String> {
        let gone = self.gone().into_iter().filter(|name| *name != self.here.name).map(String::from);
        if self.waits() { gone.collect() } else { Vec::new() }
    }

    /// The machines that have what is left: those that are up and did not begin
    /// empty. Where each lacks something, those that have something; nobody,
    /// where no stream has anything left.
    pub(crate) fn holders(&self) -> Vec<String> {
        if self.blank || (self.streams().next().is_some() && self.streams().all(|kept| kept.nothing)) {
            return Vec::new();
        }
        let but = |those: &BTreeSet<String>| -> Vec<String> {
            self.up().into_iter().filter(|name| !those.contains(*name)).map(String::from).collect()
        };
        Some(but(&self.empty)).filter(|all| !all.is_empty()).unwrap_or_else(|| but(&self.bare))
    }

    /// What no machine that is up has anything of, and the machine `name`, which
    /// is gone, may have: it is lost with that one.
    pub(crate) fn lost_with(&self, name: &str) -> Option<String> {
        let at_stake = |kept: &&Kept| kept.nothing && kept.have.contains(name);
        if self.blank || (self.streams().next().is_some() && self.streams().all(|kept| at_stake(&kept))) {
            return Some("what the cluster held".into());
        }
        let those = self.those(|kept| at_stake(&kept));
        (!those.is_empty()).then(|| format!("what {} held", counted(&those)))
    }

    /// Why the name of the machine `name` is not given again before a person
    /// accepts what goes with it.
    pub(crate) fn only_there(&self, name: &str) -> Option<String> {
        let what = self.lost_with(name)?;
        Some(format!(
            "no machine that is up has {what}, and {name} may have the only copy. If its disk can be read, start {name} again: \
             everything goes on. If {name} is lost for good, so is {what}: {}",
            again(name, true)
        ))
    }

    /// What is left to do when too few machines are up for one to be forgotten,
    /// and the others are lost. None while a machine that is there, this one or
    /// one that keeps no streams, is to be started first.
    fn way_back(&self) -> Option<String> {
        let first = |machine: &There| match machine.server {
            Server::Up => false,
            Server::WithoutStreams => true,
            Server::Gone(_) => machine.name == self.here.name,
        };
        let lost = self.awaited();
        let [next, rest @ ..] = &lost[..] else { return None };
        if self.machines.iter().any(first) {
            return None;
        }
        let are = if rest.is_empty() { "is" } else { "are" };
        let then = if rest.is_empty() { String::new() } else { format!(", then the same for {}", named(rest)) };
        let with = lost.iter().find_map(|name| self.lost_with(name));
        let so = with.as_ref().map(|what| format!(", so is {what}")).unwrap_or_default();
        Some(format!("If {} {are} lost for good{so}: {}{then}.", named(&lost), again(next, with.is_some())))
    }

    /// The sentence, and the way back when there is one.
    fn stuck(&self) -> String {
        [Some(self.sentence()), self.way_back()].into_iter().flatten().collect::<Vec<_>>().join(" ")
    }

    /// Whether no known machine has a number as high as `name`: once it is
    /// forgotten, the name is given again.
    pub(crate) fn highest(&self, name: &str) -> bool {
        let number = |name: &str| name.strip_prefix('m')?.parse::<u32>().ok();
        number(name).is_some_and(|own| self.machines.iter().all(|machine| number(&machine.name).is_none_or(|other| other <= own)))
    }

    /// The name of a new machine: its number is above that of every machine
    /// that is known, up or gone. One that is started again is alone to have
    /// its own.
    fn next(&self) -> String {
        let number = |machine: &There| machine.name.strip_prefix('m')?.parse::<u32>().ok();
        format!("m{}", self.machines.iter().filter_map(number).max().unwrap_or(0).saturating_add(1))
    }

    /// What is not settled of the copies that the machines that are up have,
    /// and passes by itself: the one that is gone may have what they lack.
    fn unsettled(&self) -> Option<String> {
        let behind = self.behind();
        if !self.complete {
            Some("a machine has not said what it keeps".into())
        } else if let Some(name) = self.electing().first().map(|kept| kept.name()) {
            Some(format!("no copy leads {name}"))
        } else if !behind.is_empty() {
            Some(format!("{} still {} what the others have", named(&behind), if behind.len() == 1 { "takes" } else { "take" }))
        } else if self.hidden.is_none() {
            Some("the bus did not give the list of its streams".into())
        } else {
            None
        }
    }

    /// Whether the servers can be asked to forget the machine `name`: its copies
    /// are made again on the others. `successor`, if there is one, is to be
    /// among them first. `accepted` tells whether a stream or a consumer may
    /// lose what the machine alone may have: all of one whose only copy is
    /// there, and of one that waits for it what the copies that are left lack.
    pub(crate) fn leaving(&self, name: &str, successor: Option<&str>, accepted: &dyn Fn(&str) -> bool) -> Leaving {
        let not = |why: String| Leaving::Not(why);
        let Some(machine) = self.machines.iter().find(|machine| machine.name == name) else {
            let counted: Vec<_> = self.kept.iter().filter(|kept| kept.also.contains(name)).map(|kept| kept.recount.clone()).collect();
            // without a leader, or a word of every machine, one that has no
            // copy is named by nobody, and may well be counted
            return match self.led && self.complete {
                true if counted.is_empty() => Leaving::Unknown,
                true => Leaving::Counted(counted),
                false => Leaving::Not(self.unsaid()),
            };
        };
        if !matches!(machine.server, Server::Gone(_)) {
            return Leaving::Up;
        }
        // the last machine says for some seconds that it still leads the others:
        // what it is asked then is done once they are back
        if self.twins().is_some() || self.counted == 0 || self.waits() || !self.led {
            return not(self.stuck());
        }
        let member = self.members.iter().find(|member| member.name == name);
        if let Some(ago) = member.and_then(|member| member.heard).filter(|ago| *ago < GONE_AFTER) {
            return not(format!(
                "{name} was heard {} ago: ask again in a few seconds. If it is to go, there first: `docker compose down`",
                long(ago)
            ));
        }
        let there = |name: &str| self.members.iter().any(|member| member.name == name && member.current);
        if let Some(successor) = successor.filter(|successor| !there(successor)) {
            return not(format!("the servers do not count {successor} yet"));
        }
        let (up, enough) = (self.up().len(), self.enough());
        // with another one gone too, no new machine can come before this one is
        // forgotten
        if up < enough && self.gone().len() == 1 {
            return not(format!(
                "{} are to be up without {name}, one for each copy of a stream, and {up} {}: a new machine first, \
                 `vejas-runtime cluster invite --in-place-of {name}`",
                word(enough),
                if up == 1 { "is" } else { "are" }
            ));
        }
        // the streams that are to be asked one by one are looked at one by one
        if let Some(first) = self.unsettled().filter(|_| member.is_some()) {
            return not(format!("{first}, and {name} may have it: ask again in a few seconds"));
        }
        let only: Vec<String> = self.hidden.iter().flatten().filter(|kept| !accepted(kept)).cloned().collect();
        let mut at_stake = Vec::new();
        if !only.is_empty() {
            let (has, it) = if only.len() == 1 { ("has", "it begins") } else { ("have", "they begin") };
            at_stake.push(begun(format!(
                "{} {has} no copy on a machine that is up, and {name} may have the only one: if its disk can be read, start {name} again. \
                 If not, {it} again with nothing: `vejas-runtime cluster forget {name} --with-its-only-copies`",
                named(&only)
            )));
        }
        for waiting in self.waiting().iter().filter(|waiting| waiting.lost.iter().any(|lost| lost == name)) {
            let names: Vec<String> = waiting.names.iter().filter(|kept| !accepted(kept)).cloned().collect();
            if names.is_empty() {
                continue;
            }
            let (wait, its, it) = match names.len() {
                1 => ("waits", "its", "it goes"),
                _ => ("wait", "their", "they go"),
            };
            let (have, again, lost) = match waiting.lost.len() {
                1 => ("has", "it again".to_string(), "it is"),
                gone => ("have", format!("{} of them again", word(waiting.back as usize)), if gone == 2 { "both are" } else { "all are" }),
            };
            at_stake.push(begun(format!(
                "{} {wait} for {}, which {have} {} of {its} {} copies: start {again}. If {lost} lost, {it} on from the copies \
                 that are left, and what those lack is lost: `vejas-runtime cluster forget {name} --with-its-only-copies`",
                counted(&names),
                listed(&waiting.lost, "or"),
                word(waiting.lost.len()),
                word(waiting.copies as usize)
            )));
        }
        if !at_stake.is_empty() {
            return not(at_stake.join("\n"));
        }
        match member {
            Some(member) => Leaving::Can(member.id.clone()),
            None => self.still_named(name),
        }
    }

    /// The servers forget a machine, then take it from every stream and
    /// consumer. One that leads them and dies in between leaves them naming it,
    /// and no other does the rest: each stream is asked. One that is late or
    /// is choosing a leader is waited for, one that waits for lost copies is
    /// asked too, once it is accepted ([`Seen::leaving`]), and a stream whose
    /// only copy was on the machine has none.
    fn still_named(&self, name: &str) -> Leaving {
        let settled = |stream: &str| {
            let current = |kept: &Kept| !kept.on.is_empty() && kept.on.iter().all(|(_, current)| *current);
            self.streams().any(|kept| kept.stream == stream && (current(kept) || !self.lost(kept).is_empty()))
        };
        let named = self.named.iter().filter(|(_, machine)| machine == name).map(|(stream, _)| stream);
        let ready: Vec<String> = named.clone().filter(|stream| settled(stream)).cloned().collect();
        match named.into_iter().next() {
            Some(_) if !ready.is_empty() => Leaving::Named(ready),
            Some(first) => Leaving::Not(format!(
                "{first} still names {name}, and no copy leads it or one of its copies is late: ask again in a few seconds"
            )),
            None => Leaving::Not(format!("the servers do not count {name} any more, and still name it: ask again in a few seconds")),
        }
    }

    /// The names of all its machines, as a person reads them.
    pub(crate) fn names(&self) -> String {
        named(&self.machines.iter().map(|machine| machine.name.clone()).collect::<Vec<_>>())
    }

    /// Why the machine `lost` is not forgotten yet once `new` is there: with it,
    /// fewer machines are up than a stream has copies.
    pub(crate) fn short_of(&self, lost: &str, new: &str) -> Option<String> {
        let (up, enough) = (self.up().len() + 1, self.enough());
        (up < enough).then(|| {
            format!(
                "{lost} is forgotten once {} machines are up, one for each copy of a stream, and with {new} there are {}: \
                 invite the next one in the same way.",
                word(enough),
                word(up)
            )
        })
    }

    /// How many machines are to be up when one is forgotten: as many as there
    /// are copies of a stream.
    fn enough(&self) -> usize {
        self.kept.iter().map(|kept| kept.copies).max().unwrap_or(0).max(self.asked).max(MACHINES as u64) as usize
    }

    /// The machines that are up and whose server is past what it may keep.
    fn full(&self) -> Vec<(&str, Room)> {
        let past = |name: &str| self.room.get(name).copied().filter(|room| room.held > room.most);
        self.up().into_iter().filter_map(|name| Some((name, past(name)?))).collect()
    }

    /// So many servers have no room left that no stream can take anything.
    fn stopped(&self) -> bool {
        !self.full().is_empty() && self.total() - self.away().len() - self.full().len() < self.majority()
    }

    /// The sentence of a cluster where a server has no room left: such a
    /// machine is as good as lost.
    fn no_room(&self) -> Option<String> {
        let full = self.full();
        if full.is_empty() {
            return None;
        }
        let of = |room: Room| format!("{} of the {} that it may", size(room.held), size(room.most));
        let away = self.away();
        let gone = if away.is_empty() {
            String::new()
        } else {
            format!("{} {} not up, and ", named(&away), if away.len() == 1 { "is" } else { "are" })
        };
        let what = match full.as_slice() {
            [(name, room)] => format!("{name} has no room left: its bus holds {}", of(*room)),
            full => {
                let names: Vec<String> = full.iter().map(|(name, _)| name.to_string()).collect();
                let holds: Vec<String> = full.iter().map(|(name, room)| format!("that of {name} holds {}", of(*room))).collect();
                format!("{} have no room left: {}", named(&names), listed(&holds, "and"))
            }
        };
        let left = self.total() - away.len() - full.len();
        let then = match left.checked_sub(self.majority()) {
            None => "Nothing is taken and nothing goes out, and a purge is refused.".to_string(),
            Some(0) => "It takes nothing more: none of the others may stop.".to_string(),
            Some(spare) => format!("It takes nothing more: only {} of the others may stop.", word(spare)),
        };
        Some(format!("{}. {then}", begun(format!("{gone}{what}"))))
    }

    /// A line for each server that is near what it may keep.
    fn room_lines(&self) -> Vec<String> {
        let near = |name: &str| {
            let room = self.room.get(name)?;
            let part = room.held.saturating_mul(100) / room.most;
            (room.held <= room.most && part >= NEARLY_FULL).then(|| {
                format!(
                    "The bus of {name} holds {} of the {} that it may: past that it takes nothing more.",
                    size(room.held),
                    size(room.most)
                )
            })
        };
        self.up().into_iter().filter_map(near).collect()
    }

    /// The sentence, a line a machine, the streams, and what there is to do.
    pub(crate) fn said(&self) -> String {
        let mut lines = vec![self.sentence()];
        lines.extend(self.machine_lines());
        lines.extend(self.room_lines());
        // with nothing going, what waits for whom says nothing more
        if !self.stopped() {
            lines.extend(self.stream_lines());
        }
        lines.extend(self.to_do());
        lines.into_iter().map(|line| line + "\n").collect()
    }

    /// Every machine is up and ready, and every copy is current.
    pub(crate) fn well(&self) -> bool {
        self.built()
            && self.twins().is_none()
            && self.full().is_empty()
            && self.up().len() == self.total()
            && self.led
            && self.machines.iter().all(|machine| machine.runtime == Runtime::Ready)
            && self.complete
            && self.hidden.as_ref().is_some_and(Vec::is_empty)
            && self.leaderless().is_empty()
            && self.behind().is_empty()
            && !self.short()
            && self.also().is_empty()
    }

    /// A machine is missing: what the bus keeps may have to wait for it.
    pub(crate) fn lacks(&self) -> bool {
        self.up().len() < self.total()
    }

    /// Something is not well, and there is only to wait.
    pub(crate) fn settles(&self) -> bool {
        // a server that has no room left stays so until somebody gives it more
        if !self.full().is_empty() {
            return false;
        }
        let told = self.machines.iter().all(|machine| machine.runtime != Runtime::AsksCertificate);
        let wait = told && self.also().is_empty() && !self.lacks();
        self.said().contains("ask again in a few seconds") || wait && !self.well()
    }

    /// Why a look that finds no machine of a name does not say that there is
    /// none.
    fn unsaid(&self) -> String {
        match self.led {
            true => "a machine has not said what it keeps: ask again in a few seconds".into(),
            false => self.stuck(),
        }
    }

    /// The machines whose server does not answer.
    fn gone(&self) -> Vec<&str> {
        self.machines.iter().filter(|m| matches!(m.server, Server::Gone(_))).map(|m| m.name.as_str()).collect()
    }

    /// How many copies of `kept` are on machines that are up.
    fn copies_up(&self, kept: &Kept) -> u64 {
        self.up().into_iter().filter(|name| kept.have.contains(*name)).count() as u64
    }

    /// The machines that `kept` waits for: none unless no copy leads it and
    /// fewer than a majority of its copies are on machines that are up.
    fn lost(&self, kept: &Kept) -> Vec<String> {
        if !kept.on.is_empty() || self.copies_up(kept) >= majority(kept.copies) {
            return Vec::new();
        }
        self.gone().into_iter().filter(|name| kept.have.contains(*name)).map(String::from).collect()
    }

    /// What waits for machines that are gone, those that wait for the same ones
    /// together.
    fn waiting(&self) -> Vec<Waiting> {
        let mut all: Vec<Waiting> = Vec::new();
        for kept in &self.kept {
            let lost = self.lost(kept);
            if lost.is_empty() {
                continue;
            }
            let back = majority(kept.copies) - self.copies_up(kept);
            let same = |one: &&mut Waiting| one.lost == lost && one.copies == kept.copies && one.back == back;
            match all.iter_mut().find(same) {
                // its stream is before it
                Some(one) if kept.consumer.is_some() && one.names.contains(&kept.stream) => {}
                Some(one) => one.names.push(kept.name()),
                None => all.push(Waiting { names: vec![kept.name()], lost, copies: kept.copies, back }),
            }
        }
        all
    }

    /// What waits for the machine `name`, which is gone.
    pub(crate) fn waits_for(&self, name: &str) -> Vec<String> {
        let waiting = self.waiting().into_iter().filter(|one| one.lost.iter().any(|lost| lost == name));
        waiting.flat_map(|one| one.names).collect()
    }

    /// What no copy leads though a majority of its copies is up: it is choosing
    /// one.
    fn electing(&self) -> Vec<&Kept> {
        self.kept.iter().filter(|kept| kept.on.is_empty() && self.lost(kept).is_empty() && !kept.stands(self)).collect()
    }

    /// The machines that something counts among its copies, and that have none.
    fn also(&self) -> BTreeSet<String> {
        self.kept.iter().flat_map(|kept| kept.also.clone()).collect()
    }

    /// The names of what `is` of the streams and consumers, one that is a
    /// consumer not beside its own stream.
    fn those(&self, is: impl Fn(&Kept) -> bool) -> Vec<String> {
        let with = |kept: &Kept| self.streams().any(|stream| stream.stream == kept.stream && is(stream));
        self.kept.iter().filter(|kept| is(kept) && (kept.consumer.is_none() || !with(kept))).map(Kept::name).collect()
    }

    /// What is said of another machine that stops, while one is gone and the
    /// servers can spare one.
    fn spare(&self) -> String {
        // those of several copies that have just a majority of them up, and
        // those that count a machine too many, whose copies may not be one
        let just = |kept: &&Kept| {
            let (up, needed) = (self.copies_up(kept), majority(kept.copies + kept.also.len() as u64));
            kept.copies > 1 && (up == needed || up < needed && !kept.also.is_empty())
        };
        let short: Vec<&Kept> = self.kept.iter().filter(just).collect();
        if short.is_empty() {
            return "Another one can stop.".into();
        }
        let holds = |name: &str| short.iter().any(|kept| kept.have.contains(name));
        let away = self.machines.iter().filter(|m| m.server != Server::Up && holds(&m.name));
        let away: Vec<String> = away.map(|m| m.name.clone()).collect();
        match away.len() {
            0 => "Some streams wait if another one stops.".into(),
            one => format!(
                "Until {} {} back or forgotten, some streams wait if another one stops.",
                named(&away),
                if one == 1 { "is" } else { "are" }
            ),
        }
    }

    fn sentence(&self) -> String {
        if let Some((name, at)) = self.twins() {
            return format!(
                "{} machines are named {name}, {}, and the bus counts them as one. \
                 On the one that was replaced, or is not needed: `docker compose down`.",
                at.len(),
                named(&at)
            );
        }
        if self.counted == 0 {
            return "The servers say nothing of their streams yet: ask again in a few seconds.".into();
        }
        let (up, total) = (self.up().len(), self.total());
        let count = match up {
            1 => format!("1 machine of {total} is up."),
            up => format!("{up} machines of {total} are up."),
        };
        if !self.built() && up < total {
            return format!("{count} Nothing runs before {} are: each stream has {} copies.", word(total), word(self.first()));
        }
        if let Some(sentence) = self.no_room() {
            return sentence;
        }
        let (needed, away) = (self.majority(), self.away());
        if !away.is_empty() && !self.empty.is_empty() {
            let empty: Vec<String> = self.empty.iter().cloned().collect();
            return format!(
                "{}, but {} began empty: what has no leader waits for {}.",
                count.trim_end_matches('.'),
                named(&empty),
                named(&away)
            );
        }
        if up < needed {
            // a stream that has enough of its copies there has its own leader
            let goes_on = match self.taking() {
                0 => return format!("{count} Everything waits until {} are.", word(needed)),
                some if some == self.streams().count() => "What runs goes on",
                _ => "Some streams go on",
            };
            return format!("{count} {goes_on}, and nothing starts or changes until {} are.", word(needed));
        }
        if !self.led {
            // the words that a person, or a script, looks for when there is only
            // to wait
            let choosing = "They are choosing a leader: ask again in a few seconds.";
            return if away.is_empty() { choosing.into() } else { format!("{count} {choosing}") };
        }
        let hidden = self.hidden.as_deref().unwrap_or_default();
        let mut stopped: Vec<String> = self.waiting().into_iter().flat_map(|one| one.names).collect();
        let beside = |name: &str| {
            let of = |stream: &String| name.starts_with("the consumer ") && name.ends_with(&format!(" of {stream}"));
            stopped.iter().any(of)
        };
        let alone: Vec<String> = hidden.iter().filter(|name| !beside(name)).cloned().collect();
        stopped.extend(alone);
        let waits = match &stopped[..] {
            [] => String::new(),
            [one] => format!("{one} waits for one that is not. "),
            several => format!("{} wait for one that is not. ", counted(several)),
        };
        let still = self.those(|kept| kept.stands(self));
        let stand = match &still[..] {
            [] => String::new(),
            [one] => format!("{one} stands still. "),
            several => format!("{} stand still. ", counted(several)),
        };
        if up < total {
            let spare = if up == needed { "If another one stops, everything waits.".into() } else { self.spare() };
            let runtimes = self.runtimes().map(|(who, state)| format!(" The {who} {state}.")).unwrap_or_default();
            return format!("{count} {}{}{spare}{runtimes}", begun(waits), begun(stand));
        }
        if !hidden.is_empty() {
            return format!("{total} machines are up, but {}.", waits.trim_end_matches([' ', '.']));
        }
        if !still.is_empty() {
            return format!("{total} machines are up, but {}.", stand.trim_end_matches([' ', '.']));
        }
        if let Some((who, state)) = self.runtimes() {
            let none = self.machines.iter().all(|m| matches!(m.runtime, Runtime::Silent | Runtime::NotReady(_)));
            return match none {
                true => format!("{total} machines are up, but no runtime is ready: no flow runs."),
                false => format!("{total} machines are up, but the {who} {state}."),
            };
        }
        let behind = self.behind();
        if !behind.is_empty() {
            let takes = if behind.len() == 1 { "takes" } else { "take" };
            return format!("Wait before another one stops: {} still {takes} what the others have.", named(&behind));
        }
        if !self.leaderless().is_empty() || self.short() || !self.complete {
            return "Wait before another one stops: not every copy is known to be current.".into();
        }
        if !self.also().is_empty() {
            return format!("{total} machines are up, but some streams wait if one stops.");
        }
        match self.streams().count() {
            _ if self.hidden.is_none() => format!("{total} machines, all up."),
            0 => format!("{total} machines, all up. No stream yet."),
            _ if self.streams().all(|kept| kept.copies >= self.asked) => {
                format!("{total} machines, all up. {}, all current.", self.with_copies())
            }
            _ => format!("{total} machines, all up."),
        }
    }

    /// The cluster has its machines. Those that have nothing, and know no other
    /// that is gone, wait for as many as they count, whoever comes.
    fn built(&self) -> bool {
        self.counted >= self.first() && !(self.blank && self.away().is_empty())
    }

    fn total(&self) -> usize {
        self.machines.len().max(self.counted).max(self.first())
    }

    /// How many machines are to be there before anything runs: as many as each
    /// stream is to have copies, while there is none.
    fn first(&self) -> usize {
        if self.kept.is_empty() { MACHINES.max(self.asked as usize) } else { MACHINES }
    }

    /// The name that several machines have, and where each is: one that was
    /// replaced is back, or one that was invited came after its name was given
    /// again. The others let both in, and take what one says for what the other
    /// says.
    fn twins(&self) -> Option<(&str, Vec<String>)> {
        let of = |name: &str| self.machines.iter().filter(|m| m.name == name).collect::<Vec<_>>();
        let twins = self.machines.iter().map(|m| of(&m.name)).find(|same| same.len() > 1)?;
        let at = |m: &&There| m.address.map_or("an address that is not known".into(), |at| at.to_string());
        Some((twins[0].name.as_str(), twins.iter().map(at).collect()))
    }

    fn is_here(&self, machine: &There) -> bool {
        machine.name == self.here.name && (self.twins().is_none() || machine.address == Some(self.here.address))
    }

    /// The machines whose server is up and keeps streams.
    fn up(&self) -> Vec<&str> {
        self.machines.iter().filter(|m| m.server == Server::Up).map(|m| m.name.as_str()).collect()
    }

    /// The machines that are not up: the others may have to wait for them.
    fn away(&self) -> Vec<String> {
        self.machines.iter().filter(|m| m.server != Server::Up).map(|m| m.name.clone()).collect()
    }

    fn streams(&self) -> impl Iterator<Item = &Kept> {
        self.kept.iter().filter(|kept| kept.consumer.is_none())
    }

    /// How many streams take a message: a copy leads, and enough of the others
    /// are up.
    fn taking(&self) -> usize {
        let leads = |kept: &&Kept| !kept.on.is_empty() && self.copies_up(kept) >= majority(kept.copies + kept.also.len() as u64);
        self.streams().filter(leads).count()
    }

    /// "14 streams with three copies", of those that have what is asked.
    fn with_copies(&self) -> String {
        let count = self.streams().filter(|kept| kept.copies >= self.asked).count();
        let streams = if count == 1 { "stream" } else { "streams" };
        format!("{count} {streams} with {} {}", word(self.asked as usize), if self.asked == 1 { "copy" } else { "copies" })
    }

    /// What no copy leads.
    fn leaderless(&self) -> Vec<String> {
        self.kept.iter().filter(|kept| kept.on.is_empty()).map(Kept::name).collect()
    }

    /// The machines that are up and have a copy that is late.
    fn behind(&self) -> Vec<String> {
        let late = |name: &str| self.kept.iter().any(|kept| kept.on.iter().any(|(on, current)| on == name && !current));
        self.up().into_iter().filter(|name| late(name)).map(String::from).collect()
    }

    /// Every machine is up, and a stream or a consumer has a copy less than it
    /// should.
    fn short(&self) -> bool {
        self.up().len() == self.total()
            && self.kept.iter().any(|kept| !kept.on.is_empty() && (kept.on.len() as u64) < kept.copies)
    }

    /// The runtimes of the machines that are up, when some take no request:
    /// whose they are, and what is wrong.
    fn runtimes(&self) -> Option<(String, &'static str)> {
        let not: Vec<&There> = self
            .machines
            .iter()
            .filter(|m| m.server == Server::Up && matches!(m.runtime, Runtime::Silent | Runtime::NotReady(_)))
            .collect();
        let names: Vec<String> = not.iter().map(|m| m.name.clone()).collect();
        let silent = not.iter().all(|m| m.runtime == Runtime::Silent);
        let (who, state) = match (names.len(), silent) {
            (0, _) => return None,
            (1, true) => ("runtime", "does not answer"),
            (1, false) => ("runtime", "is not ready"),
            (_, true) => ("runtimes", "do not answer"),
            (_, false) => ("runtimes", "are not ready"),
        };
        Some((format!("{who} of {}", named(&names)), state))
    }

    fn machine_lines(&self) -> Vec<String> {
        let name = self.machines.iter().map(|m| m.name.len()).max().unwrap_or(0);
        let addresses: Vec<String> =
            self.machines.iter().map(|m| m.address.map(|a| a.to_string()).unwrap_or_default()).collect();
        let address = addresses.iter().map(String::len).max().unwrap_or(0);
        let line = |(machine, at): (&There, &String)| {
            let server = match &machine.server {
                Server::Up => "up",
                Server::WithoutStreams => "up, keeps no streams",
                Server::Gone(_) => "gone",
            };
            let runtime = match (&machine.runtime, &machine.server) {
                (Runtime::Ready, _) => "ready".to_string(),
                (Runtime::NotReady(why), _) => format!("not ready: {why}"),
                (Runtime::Silent, _) => "runtime does not answer".into(),
                (Runtime::AsksCertificate, _) => "runtime not asked (client certificates)".into(),
                (Runtime::NotAsked, Server::Gone(Some(ago))) => format!("last heard {} ago", long(*ago)),
                (Runtime::NotAsked, _) => String::new(),
            };
            let here = if self.is_here(machine) { "   (this machine)" } else { "" };
            let line = format!("  {:name$}  {at:address$}  {server:4}    {runtime}{here}", machine.name);
            line.trim_end().to_string()
        };
        self.machines.iter().zip(&addresses).map(line).collect()
    }

    fn stream_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        let full = self.streams().filter(|kept| kept.copies >= self.asked).count();
        let total = self.total();
        if !self.led || self.up().len() < self.majority() {
            // without a leader of the whole, a stream may still have its own
            if self.taking() > 0 {
                lines.extend(self.waiting_lines());
            } else if full > 0 && (self.up().len() < self.majority() || !self.empty.is_empty()) {
                lines.push(format!("{}: none takes a message now.", self.with_copies()));
            }
            return lines;
        }
        let behind = self.behind();
        let has_one = |name: &str| self.kept.iter().any(|kept| kept.have.contains(name));
        let current: Vec<String> =
            self.up().into_iter().filter(|name| has_one(name)).map(String::from).filter(|name| !behind.contains(name)).collect();
        let all = self.up().len() == total && behind.is_empty() && !self.short() && self.leaderless().is_empty();
        // the sentence of a cluster that is well has said it already, and what
        // no copy leads is named below
        let said = self.well() && self.streams().count() == full;
        if full > 0 && !said && self.leaderless().is_empty() {
            lines.push(match all {
                true => format!("{}, all current.", self.with_copies()),
                false if current.is_empty() => format!("{}.", self.with_copies()),
                false => {
                    let not = match behind.is_empty() {
                        true => String::new(),
                        false => format!(", those on {} not yet", named(&behind)),
                    };
                    format!("{}: those on {} are current{not}.", self.with_copies(), named(&current))
                }
            });
        }
        for kept in self.streams().filter(|kept| kept.copies < self.asked) {
            let copies = if kept.copies == 1 { "copy" } else { "copies" };
            lines.push(format!(
                "{} has {} {copies}, not {}: losing a machine can stop it.",
                kept.stream,
                word(kept.copies as usize),
                word(self.asked as usize)
            ));
        }
        let electing = self.electing();
        if self.empty.is_empty() {
            lines.extend(electing.iter().map(|kept| format!("No copy leads {}: ask again in a few seconds.", kept.name())));
        } else if !electing.is_empty() {
            // a consumer goes with its own stream
            let with = |kept: &Kept| kept.consumer.is_some() && electing.iter().any(|one| one.consumer.is_none() && one.stream == kept.stream);
            let names: Vec<String> = electing.iter().filter(|kept| !with(kept)).map(|kept| kept.name()).collect();
            let (wait, them) = if names.len() == 1 { ("waits", "it") } else { ("wait", "them") };
            lines.push(begun(format!("{} {wait} for {}: no copy leads {them}.", counted(&names), named(&self.away()))));
        }
        for name in self.also() {
            let those = self.those(|kept| kept.also.contains(&name));
            let (count, them) = if those.len() == 1 { ("counts", "it") } else { ("count", "them") };
            lines.push(begun(format!("{} {count} {name} too, which has no copy of {them}.", counted(&those))));
        }
        lines.extend(self.waiting_lines());
        match &self.hidden {
            Some(hidden) => {
                for name in hidden {
                    lines.push(begun(format!("{name} has no copy on a machine that is up: it waits.")));
                }
            }
            None => lines.push("The bus did not give the list of its streams: ask again.".into()),
        }
        lines
    }

    fn waiting_lines(&self) -> impl Iterator<Item = String> {
        self.waiting().into_iter().map(|Waiting { names, lost, copies, .. }| {
            let its = if names.len() == 1 { "its" } else { "their" };
            let are = if lost.len() == 1 { "is" } else { "are" };
            begun(format!(
                "{}: {} of {its} {} copies {are} on {}, which {are} gone.",
                counted(&names),
                word(lost.len()),
                word(copies as usize),
                named(&lost)
            ))
        })
    }

    fn to_do(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if self.twins().is_some() {
            // the sentence says it, and nothing is to be started before
            return lines;
        }
        // one that is counted without a copy, and has none of anything, is to go,
        // unless too few are up: then each helps
        let mut also = self.also();
        also.retain(|name| !self.waits() && !self.kept.iter().any(|kept| kept.have.contains(name)));
        for machine in self.machines.iter().filter(|machine| !also.contains(&machine.name)) {
            let on = if self.is_here(machine) { "Here".to_string() } else { format!("On {}", machine.name) };
            let (start, log) = match (&machine.server, &machine.runtime) {
                (Server::Gone(_), _) => ("up -d", "nats"),
                // its streams begin with the server, which runs
                (Server::WithoutStreams, _) => ("restart nats", "nats"),
                // it waits, as the bus does, for the machine that is missing
                (_, runtime) if unread(runtime) && self.lacks() => continue,
                (_, Runtime::Silent | Runtime::NotReady(_)) => ("up -d", "vejas"),
                _ => continue,
            };
            lines.push(format!("{on}: `docker compose {start}`, then `docker compose logs {log}`."));
        }
        let missing = self.away().iter().any(|name| !also.contains(name));
        for name in &also {
            let forget = format!("`vejas-runtime cluster forget {name}`");
            let up = self.machines.iter().find(|machine| machine.name == *name && !matches!(machine.server, Server::Gone(_)));
            lines.push(match up {
                // it is one more while another is gone, and takes the copies of
                // that one once it is forgotten
                Some(_) if missing => continue,
                Some(here) if self.is_here(here) => format!("Here: `docker compose down`, then {forget} on another one."),
                Some(_) => format!("On {name}: `docker compose down`, then {forget} here."),
                None => format!("Forget {name}: {forget}."),
            });
        }
        // too few are up to forget one
        lines.extend(self.way_back());
        for (name, room) in self.full() {
            let here = self.machines.iter().any(|machine| machine.name == name && self.is_here(machine));
            let on = if here { "Here".to_string() } else { format!("On {name}") };
            lines.push(format!(
                "{on}: raise `max_file_store` in machine/nats.conf above {}, then `docker compose kill -s HUP nats`.",
                room.held
            ));
        }
        let away: Vec<&There> = self.machines.iter().filter(|machine| machine.server != Server::Up).collect();
        // its copies can go to the others, or need a new machine, which needs every other
        let enough = self.up().len() >= self.enough();
        // one that is not alone to be gone is forgotten before a new one comes
        let several = self.led && self.gone().len() > 1;
        for There { name, server, .. } in &away {
            if !self.built() || self.waits() || !matches!(server, Server::Gone(_)) || *name == self.here.name || also.contains(name) {
                continue;
            }
            if enough || several {
                lines.push(format!("Forget {name}, if it is lost: `vejas-runtime cluster forget {name}`."));
            } else if away.len() == 1 {
                lines.push(format!("Replace {name}, if it is lost: `vejas-runtime cluster invite --in-place-of {name}`."));
            }
        }
        if self.machines.iter().any(|machine| machine.runtime == Runtime::AsksCertificate) {
            lines.push("The runtimes ask for a client certificate, which this command does not have: ask each `/readyz` yourself.".into());
        }
        lines
    }
}

impl Quiet {
    /// What a person reads when no server said anything.
    pub(crate) fn said(&self) -> String {
        match self {
            Quiet::Unreached(why) => format!(
                "No server that this folder knows can be reached ({why}): how the cluster is cannot be said from here.\n\
                 Here: `docker compose up -d`, then `docker compose logs nats`. Or ask from another machine.\n"
            ),
            Quiet::Refused => "A server refuses the password of cluster.json: how the cluster is cannot be said.\n\
                 Is it the cluster.json of this cluster? Every machine has the same one.\n"
                .into(),
            Quiet::Mute => "A server takes the connection and tells `sys` nothing: how the cluster is cannot be said.\n\
                 Ask again in a few seconds; then look at `docker compose logs nats`.\n"
                .into(),
        }
    }
}

/// The command that gives the name of a lost machine again. `only`: what it
/// alone may have is lost by it.
pub(crate) fn again(name: &str, only: bool) -> String {
    format!("`vejas-runtime cluster invite --in-place-of {name} --with-its-name{}`", if only { " --with-its-only-copies" } else { "" })
}

fn word(number: usize) -> String {
    match number {
        1 => "one".into(),
        2 => "two".into(),
        3 => "three".into(),
        4 => "four".into(),
        5 => "five".into(),
        number => number.to_string(),
    }
}

/// "m1", "m1 and m3", "m1, m2 and m3".
pub(crate) fn named(names: &[String]) -> String {
    listed(names, "and")
}

fn listed(names: &[String], last_word: &str) -> String {
    match names {
        [] => String::new(),
        [one] => one.clone(),
        [first @ .., last] => format!("{} {last_word} {last}", first.join(", ")),
    }
}

/// Streams and consumers by name, and past four by their number.
fn counted(names: &[String]) -> String {
    match names.len() {
        0..=4 => named(names),
        many => format!("{many} streams"),
    }
}

/// This runtime has not read the published versions.
fn unread(runtime: &Runtime) -> bool {
    matches!(runtime, Runtime::NotReady(why) if why == VERSIONS_UNREAD)
}

/// How many copies of a group are to be there for one to lead it.
fn majority(copies: u64) -> u64 {
    copies / 2 + 1
}

fn long(time: Duration) -> String {
    match time.as_secs() {
        seconds @ 0..120 => format!("{seconds} s"),
        seconds @ 120..7200 => format!("{} min", seconds / 60),
        seconds => format!("{} h", seconds / 3600),
    }
}

/// The streams of the account and the durable consumers, each with its copies
/// on the machines that are `up`. The one that leads knows them; the others see
/// each other as late.
fn kept_of(answers: &[Value], up: &[String]) -> Vec<Kept> {
    let mut all: Vec<Kept> = Vec::new();
    let mut add = |stream: &Value, consumer: Option<(&str, &Value)>, copies: u64, on: Option<Vec<(String, bool)>>, have: Vec<String>| {
        let kept = consumer.map_or(stream, |(_, kept)| kept);
        let (stream, consumer) = (stream["name"].as_str().unwrap_or_default(), consumer.map(|(name, _)| name));
        let at = all.iter().position(|kept| kept.stream == stream && kept.consumer.as_deref() == consumer);
        let at = at.unwrap_or_else(|| {
            let group = kept["cluster"]["raft_group"].as_str().unwrap_or_default().into();
            let recount = recount(stream, consumer, &kept["config"]);
            let consumer = consumer.map(String::from);
            let (on, have, also) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
            all.push(Kept { stream: stream.into(), consumer, copies, on, have, group, nothing: false, also, recount });
            all.len() - 1
        });
        if let Some(on) = on {
            all[at].on = on;
        }
        all[at].have.extend(have);
    };
    for answer in answers {
        let me = answer["server"]["name"].as_str().unwrap_or_default();
        let seen_by_the_leader = |group: &Value, copies: u64| {
            let others = list(&group["replicas"]);
            // a server that has just started, and finds no other, says that it
            // leads what it keeps: a true leader names the others
            if group["leader"] != me || (copies > 1 && others.is_empty()) {
                return None;
            }
            let others = others.iter().map(|peer| (name_of(peer), peer["current"] == true));
            Some([(me.to_string(), true)].into_iter().chain(others.filter(|(name, _)| up.contains(name))).collect())
        };
        // this server, and those that it names
        let holders = |group: &Value| [me.to_string()].into_iter().chain(list(&group["replicas"]).iter().map(name_of)).collect();
        let streams = list(&answer["data"]["account_details"]).iter().filter(|account| account["name"] == ACCOUNT);
        for stream in streams.flat_map(|account| list(&account["stream_detail"])) {
            let copies = stream["config"]["num_replicas"].as_u64().unwrap_or(1);
            let group = &stream["cluster"];
            add(stream, None, copies, seen_by_the_leader(group, copies), holders(group));
            for consumer in list(&stream["consumer_detail"]) {
                // a reader of the moment has none, and is made again elsewhere
                let Some(name) = consumer["config"]["durable_name"].as_str() else { continue };
                // 0: as many as its stream
                let own = consumer["config"]["num_replicas"].as_u64().filter(|own| *own > 0).unwrap_or(copies);
                let group = &consumer["cluster"];
                add(stream, Some((name, consumer)), own, seen_by_the_leader(group, own), holders(group));
            }
        }
    }
    all.sort_by(|a, b| (&a.stream, &a.consumer).cmp(&(&b.stream, &b.consumer)));
    all
}

/// The request that has the servers count the machines that have a copy of a
/// stream, or of one of its consumers, and no other: any change does, and so
/// does one that changes nothing. A stream is asked for as it is, which is
/// refused when somebody has changed it since (a sealed one cannot be asked for,
/// nor changed). A consumer is asked to go on as it does, which says nothing of
/// its configuration; one that somebody paused stays so.
fn recount(stream: &str, consumer: Option<&str>, config: &Value) -> (String, String) {
    match consumer {
        None if config["sealed"] == true => (format!("$JS.API.STREAM.UPDATE.{stream}"), config.to_string()),
        None => (format!("$JS.API.STREAM.CREATE.{stream}"), config.to_string()),
        Some(consumer) => {
            let paused = Some(&config["pause_until"]).filter(|until| !until.is_null());
            let body = paused.map_or_else(|| json!({}), |until| json!({"pause_until": until}));
            (format!("$JS.API.CONSUMER.PAUSE.{stream}.{consumer}"), body.to_string())
        }
    }
}

/// The account of the bus that has the streams.
const ACCOUNT: &str = "VEJAS";

/// The servers that their leader counts, as it says it.
fn members_of(answers: &[Value]) -> Vec<Member> {
    let leads = |answer: &&Value| answer["server"]["name"].is_string() && answer["server"]["name"] == answer["data"]["meta_cluster"]["leader"];
    let Some(leader) = answers.iter().find(leads) else { return Vec::new() };
    let name = leader["server"]["name"].as_str().unwrap_or_default();
    let others = list(&leader["data"]["meta_cluster"]["replicas"]).iter().map(|peer| {
        let (name, heard) = (name_of(peer), Duration::from_nanos(peer["active"].as_u64().unwrap_or(0)));
        Member {
            id: peer["peer"].as_str().map_or_else(|| peer_id(&name), String::from),
            current: peer["current"] == true,
            heard: Some(heard).filter(|heard| !heard.is_zero()),
            name,
        }
    });
    [Member { name: name.into(), id: peer_id(name), current: true, heard: None }].into_iter().chain(others).collect()
}

/// Every consumer that a machine that is up has, after its stream.
fn consumers_of(answers: &[Value]) -> Vec<(&str, &str)> {
    let accounts = answers.iter().flat_map(|answer| list(&answer["data"]["account_details"]));
    let streams = accounts.filter(|account| account["name"] == ACCOUNT).flat_map(|account| list(&account["stream_detail"]));
    let consumers = streams.flat_map(|stream| list(&stream["consumer_detail"]).iter().map(move |consumer| (stream, consumer)));
    consumers
        .filter_map(|(stream, consumer)| {
            Some((stream["name"].as_str()?, consumer["name"].as_str().or(consumer["config"]["durable_name"].as_str())?))
        })
        .collect()
}

fn consumer_named(consumer: &str, stream: &str) -> String {
    format!("the consumer {consumer} of {stream}")
}

/// A sentence that begins with a consumer has its capital. One that begins with
/// a stream has the name as it is.
pub(crate) fn begun(sentence: String) -> String {
    match sentence.strip_prefix("the consumer ") {
        Some(rest) => format!("The consumer {rest}"),
        None => sentence,
    }
}

/// Whether a consumer has a name of the server's making, eight letters and
/// digits: a reader of the moment, which is made again elsewhere. Its client
/// makes it again under the same name with a number, `_1`, then `_2`. The bus
/// gives the names of the consumers of a machine that is gone, and nothing else
/// of them.
fn of_the_moment(consumer: &str) -> bool {
    let numbered = consumer.split_once('_').filter(|(_, n)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    let made = numbered.map_or(consumer, |(made, _)| made);
    made.len() == 8 && made.chars().all(|c| c.is_ascii_alphanumeric()) && made.chars().skip(1).any(|c| !c.is_ascii_lowercase())
}

/// Each stream with each machine that its copies, or those of one of its
/// consumers, name.
fn named_of(answers: &[Value]) -> BTreeSet<(String, String)> {
    let accounts = answers.iter().flat_map(|answer| list(&answer["data"]["account_details"]));
    let streams = accounts.filter(|account| account["name"] == ACCOUNT).flat_map(|account| list(&account["stream_detail"]));
    let mut named = BTreeSet::new();
    for stream in streams {
        let groups = [stream].into_iter().chain(list(&stream["consumer_detail"]));
        for peer in groups.flat_map(|kept| list(&kept["cluster"]["replicas"])) {
            named.insert((stream["name"].as_str().unwrap_or_default().to_string(), name_of(peer)));
        }
    }
    named
}

/// The other servers that one names: those of its own group, and those that
/// have a copy of what it keeps.
fn peers_of(data: &Value) -> Vec<&Value> {
    let streams = || list(&data["account_details"]).iter().flat_map(|account| list(&account["stream_detail"]));
    let consumers = streams().flat_map(|stream| list(&stream["consumer_detail"]));
    let groups = [&data["meta_cluster"]].into_iter().chain(streams().chain(consumers).map(|kept| &kept["cluster"]));
    groups.flat_map(|group| list(&group["replicas"])).collect()
}

fn list(value: &Value) -> &[Value] {
    value.as_array().map(Vec::as_slice).unwrap_or_default()
}

/// The groups that the servers are asked about: their own, and those of the
/// streams and their consumers.
pub(crate) const GROUPS: [&str; 2] = [r#"{"group": "_meta_"}"#, r#"{"account": "VEJAS"}"#];

/// The groups of each server that said them ([`Answers::groups`]): the server,
/// the name of the group, which is the same on each of its servers, and what
/// this one has of it.
fn groups_of(answers: &[Value]) -> impl Iterator<Item = (&str, &str, &Value)> {
    let accounts = answers.iter().flat_map(|answer| {
        let server = answer["server"]["name"].as_str().unwrap_or_default();
        answer["data"].as_object().into_iter().flat_map(|accounts| accounts.values()).map(move |groups| (server, groups))
    });
    accounts.flat_map(|(server, groups)| groups.as_object().into_iter().flatten().map(move |(name, is)| (server, name.as_str(), is)))
}

/// The other servers of a group, as one of them has them.
fn others_of(group: &Value) -> impl Iterator<Item = String> + '_ {
    let peers = group["peers"].as_object().into_iter().flatten();
    peers.map(|(id, peer)| named_by(peer["name"].as_str().unwrap_or_default(), id))
}

/// The group of the servers themselves.
const OWN: &str = "_meta_";

/// What the servers say of their groups ([`Answers::groups`]).
struct Disks<'a> {
    /// Each group by its name: the servers that say it, and what each has of it.
    groups: BTreeMap<&'a str, Vec<(&'a str, &'a Value)>>,
    /// The servers that have nothing of their own group: they began empty, and
    /// know nothing yet of what the cluster keeps.
    blank: BTreeSet<&'a str>,
}

/// Whether a server has anything of a group on its disk.
fn has(group: &Value) -> bool {
    group["pindex"].as_u64() > Some(0)
}

/// Whether a server leads a group, as it says itself: the others name for some
/// seconds one that is gone.
fn leads(group: &Value) -> bool {
    group["state"] == "LEADER"
}

impl<'a> Disks<'a> {
    fn of(answers: &'a [Value]) -> Disks<'a> {
        let mut groups: BTreeMap<&str, Vec<(&str, &Value)>> = BTreeMap::new();
        for (server, name, group) in groups_of(answers) {
            groups.entry(name).or_default().push((server, group));
        }
        let own = groups.get(OWN).into_iter().flatten();
        let blank = own.filter(|(_, group)| !has(group)).map(|(server, _)| *server).collect();
        Disks { groups, blank }
    }

    fn of_group(&self, name: &str) -> &[(&'a str, &'a Value)] {
        self.groups.get(name).map(Vec::as_slice).unwrap_or_default()
    }

    /// The servers that each one counts.
    fn members(&self) -> BTreeSet<String> {
        self.of_group(OWN).iter().flat_map(|(_, group)| others_of(group)).collect()
    }

    /// Whether the server `name` has something of a group that `said` say. None
    /// when it has not said: one that has just started says its groups one after
    /// the other.
    fn has(&self, name: &str, said: &[(&str, &Value)]) -> Option<bool> {
        match said.iter().find(|(server, _)| *server == name) {
            Some((_, group)) => Some(has(group)),
            None => self.blank.contains(name).then_some(false),
        }
    }

    /// The machine `name` has nothing of any stream.
    fn bare(&self, name: &str) -> bool {
        let of_streams = self.groups.iter().filter(|(group, _)| **group != OWN);
        self.blank.contains(name) || of_streams.map(|(_, said)| self.has(name, said)).all(|has| has == Some(false))
    }

    /// The machines that are `up` and have nothing of a group that has no
    /// leader, where those that have something are fewer than a majority, and a
    /// server of the group is missing. Once every one is there, the one that has
    /// the most leads it.
    fn empty(&self, up: &[String]) -> BTreeSet<String> {
        let mut empty = BTreeSet::new();
        for said in self.groups.values().filter(|said| !said.iter().any(|(_, group)| leads(group))) {
            let most = |what: &str| said.iter().filter_map(|(_, group)| group[what].as_u64()).max();
            let needed = most("quorum_needed").unwrap_or(0);
            let size = most("size").unwrap_or((2 * needed).saturating_sub(1));
            let members = said.iter().flat_map(|(server, group)| [server.to_string()].into_iter().chain(others_of(group)));
            let there: BTreeSet<String> = members.filter(|name| up.contains(name)).collect();
            let (mut some, mut none, mut unsaid) = (0, Vec::new(), false);
            for name in there {
                match self.has(&name, said) {
                    Some(true) => some += 1,
                    Some(false) => none.push(name),
                    None => unsaid = true,
                }
            }
            if !unsaid && some < needed && some + (none.len() as u64) < size {
                empty.extend(none);
            }
        }
        empty
    }

    /// No copy leads `kept`, and each machine that is `up` and has one says that
    /// there is nothing in it. What has a single copy is no group.
    fn have_nothing_of(&self, kept: &Kept, up: &[String]) -> bool {
        let said = self.of_group(&kept.group);
        let there = kept.have.iter().filter(|name| up.contains(name));
        !said.is_empty() && !said.iter().any(|(_, group)| leads(group)) && there.map(|name| self.has(name, said)).all(|has| has == Some(false))
    }

    /// The machines that the group of `kept` counts beside those that have a
    /// copy, once all of these are known: a server that has just started, and
    /// finds no other, names none. The one that leads the group knows; without
    /// one, each says what it has.
    fn also(&self, kept: &Kept) -> BTreeSet<String> {
        if (kept.have.len() as u64) < kept.copies {
            return BTreeSet::new();
        }
        let said = self.of_group(&kept.group);
        let said = said.iter().position(|(_, group)| leads(group)).map_or(said, |at| &said[at..=at]);
        // the one that says it is a member too
        let many = said.iter().filter(|(_, group)| others_of(group).count() + 1 > kept.have.len());
        many.flat_map(|(_, group)| others_of(group)).filter(|name| !kept.have.contains(name)).collect()
    }
}

/// The name of a server of a group.
fn name_of(peer: &Value) -> String {
    named_by(peer["name"].as_str().unwrap_or_default(), peer["peer"].as_str().unwrap_or_default())
}

/// The `name` that a server gives to another. One that it has not seen since it
/// started has its `id` alone, which the bus makes from the name: the names of a
/// cluster's machines are tried.
fn named_by(name: &str, id: &str) -> String {
    if !name.is_empty() && !name.starts_with("Server name unknown") {
        return name.into();
    }
    (1..1000).map(|n| format!("m{n}")).find(|name| peer_id(name) == id).unwrap_or_else(|| id.into())
}

/// The id that a NATS server has in a group (`getHash`).
fn peer_id(name: &str) -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let hash = ring::digest::digest(&ring::digest::SHA256, name.as_bytes());
    hash.as_ref()[..8].iter().map(|byte| DIGITS[*byte as usize % 62] as char).collect()
}

#[cfg(test)]
#[path = "../tests/machines/status.rs"]
mod tests;
