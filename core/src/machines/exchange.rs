//! What a machine that invites and a new one say to each other. The new one
//! asks, each time under a number of its own: 0 for its place in the cluster, 1
//! to n for a part of the files, n + 1 to say that they are written. Each text
//! is sealed (`invitation.rs`). Both sides are here and neither knows the bus: a
//! [`Door`] carries what they say.
//!
//! A message can be lost, come twice, or late. So the new machine sends the same
//! bytes until it is answered, and what answers a number never changes: the
//! place and the files are settled at the first request, for the run of `join`
//! that made it, and for no other.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

use serde_json::{json, Value};

use super::files::Sent;
use super::folder::{is_a_name, Machine};
use super::here;
use super::invitation::{Invitation, Keys, Run};

/// The number of what is said here. Two programs that have not the same one do
/// not understand each other.
const EXCHANGE: u64 = 1;
/// What an answer brings of the files: a message of the bus is 1 MiB at most.
const PART: usize = 512 * 1024;
/// The most parts that a machine takes: 64 MiB of files are 171, and a great
/// many small ones make more.
const PARTS: u32 = 512;
/// The most machines that one is told of.
const SERVERS: usize = 1000;
/// How long the text of the files can be.
pub(crate) const LONGEST: usize = PARTS as usize * PART;
/// How many times a request is sent. A [`Door`] waits 5 s: a minute in all.
const TIMES: usize = 12;
/// How many times the bus says that nobody listens before it is believed.
const NOBODY: usize = 5;
/// How many runs that get nothing are told apart.
const STRANGERS: usize = 32;
const TWO_VERSIONS: &str = "the two programs differ: use the same version of vejas-runtime on both machines";
/// What a new machine does once its invitation serves no more.
pub(crate) const AGAIN: &str = "Make a new invitation there with `vejas-runtime cluster invite`, and run `join` with it";

/// Where a new machine goes in its cluster.
#[derive(Debug, PartialEq)]
pub(crate) struct Place {
    pub(crate) name: String,
    /// The machines that are up. It dials each of them.
    pub(crate) others: Vec<Machine>,
    /// How many machines its server counts, when it starts with nothing.
    pub(crate) servers: usize,
}

/// What a request brought, when it is something that a person is told.
#[derive(Debug, PartialEq)]
pub(crate) enum Happened {
    /// A machine asks, from this address: the place is its.
    Asks(IpAddr),
    /// One was refused, and why. The invitation waits for another.
    Refused(String),
    /// The files cannot be read, and why. The invitation serves no one.
    Unsent(String),
    /// Another run of `join` came with the invitation. It got no answer.
    Another,
    /// Every part of the files has been given.
    Given,
    /// The new machine has them all in place.
    Written,
}

/// The side of the machine that invites: what [`Inviter::heard`] answers.
pub(crate) struct Inviter<'a> {
    invitation: &'a Invitation,
    place: &'a Place,
    /// It takes an address that the internet reaches.
    public: bool,
    /// Reads the files, when a machine asks for them.
    files: &'a dyn Fn() -> Result<Sent, String>,
    part: usize,
    guest: Option<Guest>,
    /// What each run that was refused was answered.
    refused: HashMap<Run, Vec<u8>>,
    /// The runs that came after the guest's.
    others: HashSet<Run>,
}

/// The run of `join` that the invitation serves.
struct Guest {
    run: Run,
    keys: Keys,
    /// The answer to its first request, as a text.
    place: Vec<u8>,
    files: Vec<u8>,
    part: usize,
    given: HashSet<u32>,
    written: bool,
}

impl<'a> Inviter<'a> {
    pub(crate) fn new(
        invitation: &'a Invitation,
        place: &'a Place,
        public: bool,
        files: &'a dyn Fn() -> Result<Sent, String>,
    ) -> Inviter<'a> {
        let (refused, others) = (HashMap::new(), HashSet::new());
        Inviter { invitation, place, public, files, part: PART, guest: None, refused, others }
    }

    /// What a request is answered, and what a person is told of it. `now` is
    /// this machine's clock, in milliseconds since 1970. What the invitation's
    /// key did not seal has no answer.
    pub(crate) fn heard(&mut self, request: &[u8], now: u64) -> (Option<Vec<u8>>, Option<Happened>) {
        let read = || {
            let (run, rest) = request.split_first_chunk::<16>()?;
            let (counter, sealed) = rest.split_first_chunk::<4>()?;
            Some((*run, u32::from_be_bytes(*counter), sealed))
        };
        let Some((run, counter, sealed)) = read() else { return (None, None) };
        if let Some(guest) = self.guest.as_mut().filter(|guest| guest.run == run) {
            return guest.heard(counter, sealed);
        }
        let mut keys = self.invitation.keys(&run);
        let Some(asked) = keys.ask.open(counter, sealed).filter(|_| counter == 0) else { return (None, None) };
        if let Some(answer) = self.refused.get(&run) {
            return (Some(answer.clone()), None);
        }
        if self.guest.is_some() {
            let new = self.others.len() < STRANGERS && self.others.insert(run);
            return (None, new.then_some(Happened::Another));
        }
        let (told, happened) = match self.takes(&asked) {
            Ok(address) => match (self.files)() {
                Ok(sent) => {
                    let place = self.first_answer(&sent, now);
                    let answer = keys.give.seal(0, &place);
                    let (files, part) = (sent.text, self.part);
                    self.guest = Some(Guest { run, keys, place, files, part, given: HashSet::new(), written: false });
                    return (answer, Some(Happened::Asks(address)));
                }
                Err(why) => ("its files cannot be sent, and `cluster invite` says why there".into(), Happened::Unsent(why)),
            },
            Err(why) => (why.clone(), Happened::Refused(why)),
        };
        if self.refused.len() == STRANGERS {
            return (None, None);
        }
        let answer = keys.give.seal(0, json!({"refused": told}).to_string().as_bytes());
        self.refused.extend(answer.clone().map(|answer| (run, answer)));
        (answer, Some(happened))
    }

    /// The address of the machine that asks, if the cluster takes it.
    fn takes(&self, asked: &[u8]) -> Result<IpAddr, String> {
        let asked: Value = serde_json::from_slice(asked).unwrap_or_default();
        let address = asked["address"].as_str().and_then(|address| address.parse::<IpAddr>().ok());
        let Some(address) = address.filter(|_| asked["exchange"] == EXCHANGE) else { return Err(TWO_VERSIONS.into()) };
        if let Some(other) = self.place.others.iter().find(|other| other.address == address) {
            return Err(format!("{address} is the address of {}: run `join` on the new machine, or give its own with --address", other.name));
        }
        here::of_one_machine(address)?;
        if !self.public && !here::private(address) {
            return Err(format!(
                "{address} is not an address of a private network, and this cluster was made for one: give another with --address"
            ));
        }
        Ok(address)
    }

    fn first_answer(&self, sent: &Sent, now: u64) -> Vec<u8> {
        let machine = |of: &Machine| json!({"name": of.name, "address": of.address});
        let others: Vec<Value> = self.place.others.iter().map(machine).collect();
        let parts = sent.text.len().div_ceil(self.part);
        let bytes = sent.text.len();
        let (name, servers) = (&self.place.name, self.place.servers);
        json!({"name": name, "machines": others, "servers": servers, "parts": parts, "bytes": bytes, "now": now}).to_string().into()
    }
}

impl Guest {
    fn heard(&mut self, counter: u32, sealed: &[u8]) -> (Option<Vec<u8>>, Option<Happened>) {
        if self.keys.ask.open(counter, sealed).is_none() {
            return (None, None);
        }
        let parts = self.files.len().div_ceil(self.part) as u32;
        let (text, happened) = match counter {
            0 => (&self.place[..], None),
            // the files are given until they are written, and no more
            n if n <= parts && !self.written => {
                let from = (n as usize - 1) * self.part;
                let last = self.given.insert(n) && self.given.len() == parts as usize;
                (&self.files[from..self.files.len().min(from + self.part)], last.then_some(Happened::Given))
            }
            n if n == parts + 1 => {
                let first = !std::mem::replace(&mut self.written, true);
                (&b"{}"[..], first.then_some(Happened::Written))
            }
            _ => return (None, None),
        };
        (self.keys.give.seal(counter, text), happened)
    }
}

/// What carries what the new machine says, and tells a person what it waits for.
pub(crate) trait Door {
    /// Send `request`, and wait some seconds for its answer.
    fn ask(&mut self, request: &[u8]) -> Heard;
    fn say(&mut self, line: &str);
}

pub(crate) enum Heard {
    Answer(Vec<u8>),
    Nothing,
    /// The bus says that nobody listens there.
    Nobody,
}

/// The side of the new machine.
pub(crate) struct Joiner<'a> {
    door: &'a mut dyn Door,
    /// The machine that invites.
    at: IpAddr,
    run: Run,
    keys: Keys,
}

/// What the new machine is told first.
#[derive(Debug, PartialEq)]
pub(crate) struct Given {
    pub(crate) place: Place,
    parts: u32,
    bytes: usize,
    /// The other machine's clock when it answered, in milliseconds since 1970.
    pub(crate) now: u64,
}

/// Why a request was not answered.
enum Lost {
    Nobody,
    Silent,
}

impl<'a> Joiner<'a> {
    /// `run` is random: the keys of the seals come from it.
    pub(crate) fn new(door: &'a mut dyn Door, invitation: &Invitation, run: Run) -> Joiner<'a> {
        Joiner { door, at: invitation.at.ip(), run, keys: invitation.keys(&run) }
    }

    /// Ask for the place of the machine at `address`.
    pub(crate) fn place(&mut self, address: IpAddr) -> Result<Given, String> {
        let at = self.at;
        let asked = json!({"address": address, "exchange": EXCHANGE}).to_string();
        let waits = format!("{at} does not answer yet: asking again for a minute. An invitation answers one run of `join`, the first.");
        let answer = self.ask(0, asked.as_bytes(), &waits).map_err(|lost| match lost {
            Lost::Nobody => format!("nobody waits for this invitation at {at}: it was used, it was withdrawn, or its time is over. {AGAIN}"),
            Lost::Silent => {
                format!("{at} has not answered in a minute. An invitation answers one run of `join`, the first: was there another? {AGAIN}")
            }
        })?;
        let answer: Value = serde_json::from_slice(&answer).unwrap_or_default();
        if let Some(why) = answer["refused"].as_str() {
            let why: String = why.chars().filter(|c| !c.is_control()).take(400).collect();
            return Err(format!("{at} refuses: {why}"));
        }
        Given::read(&answer).ok_or_else(|| format!("what {at} answers is not understood: {TWO_VERSIONS}"))
    }

    /// The text of the files, whole.
    pub(crate) fn files(&mut self, given: &Given) -> Result<Vec<u8>, String> {
        let at = self.at;
        let mut text = Vec::new();
        for part in 1..=given.parts {
            let waits = format!("{at} does not answer: asking again for a minute");
            let came = self.ask(part, b"", &waits).map_err(|lost| match lost {
                Lost::Nobody => format!("`cluster invite` has ended at {at} before all the files were here"),
                Lost::Silent => format!("{at} has stopped answering before all the files were here"),
            })?;
            text.extend(came);
        }
        if text.len() != given.bytes {
            return Err(format!("what {at} sent is not what it said: {TWO_VERSIONS}"));
        }
        Ok(text)
    }

    /// Say that the files are in place. False when the other machine has not
    /// heard it.
    pub(crate) fn written(&mut self, given: &Given) -> bool {
        let waits = format!("{} does not answer: telling it again that the files are here, for a minute", self.at);
        self.ask(given.parts + 1, b"", &waits).is_ok()
    }

    /// The answer to `text`, asked under `counter`: the same bytes each time.
    fn ask(&mut self, counter: u32, text: &[u8], waits: &str) -> Result<Vec<u8>, Lost> {
        let sealed = self.keys.ask.seal(counter, text).ok_or(Lost::Silent)?;
        let request = [&self.run[..], &counter.to_be_bytes(), &sealed].concat();
        let mut nobody = 0;
        for time in 0..TIMES {
            match self.door.ask(&request) {
                Heard::Answer(answer) => {
                    // what does not open is not from there, or not for this
                    if let Some(text) = self.keys.give.open(counter, &answer) {
                        return Ok(text);
                    }
                }
                Heard::Nothing => {}
                Heard::Nobody => nobody += 1,
            }
            if nobody == NOBODY {
                return Err(Lost::Nobody);
            }
            if time == 0 {
                self.door.say(waits);
            }
        }
        Err(Lost::Silent)
    }
}

impl Given {
    fn read(answer: &Value) -> Option<Given> {
        let machine = |of: &Value| {
            let name = of["name"].as_str().filter(|name| is_a_name(name))?;
            Some(Machine { name: name.into(), address: of["address"].as_str()?.parse().ok()? })
        };
        let name = answer["name"].as_str().filter(|name| is_a_name(name))?;
        let others: Option<Vec<Machine>> = answer["machines"].as_array()?.iter().map(machine).collect();
        let others = others.filter(|others| !others.is_empty())?;
        // the others and itself, at least
        let servers = answer["servers"].as_u64().and_then(|servers| usize::try_from(servers).ok());
        let servers = servers.filter(|servers| (others.len() + 1..=SERVERS).contains(servers))?;
        let parts = answer["parts"].as_u64().and_then(|parts| u32::try_from(parts).ok()).filter(|parts| (1..=PARTS).contains(parts))?;
        Some(Given {
            place: Place { name: name.into(), others, servers },
            parts,
            bytes: usize::try_from(answer["bytes"].as_u64()?).ok()?,
            now: answer["now"].as_u64()?,
        })
    }
}

#[cfg(test)]
#[path = "../tests/machines/exchange.rs"]
mod tests;
