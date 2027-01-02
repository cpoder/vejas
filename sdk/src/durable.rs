//! Which durable consumers a unit that shares them reads (ADR-0020): a flow,
//! a sink, a rule without state.
//!
//! An instance never changes what a durable reads. It reads its subjects
//! through the unit's durables that read them already, and makes one more for
//! a subject that none reads. So two versions of a unit, which a rolling
//! deploy runs side by side, each read their own subjects. A durable of
//! several subjects that another of the unit's consumers passed, and that no
//! instance reads, is read no more: a version put back reads on.
//!
//! A unit's durable is named by the unit (`flow_orders`) and reads what the
//! unit read when it was made. One more for a subject is named after both:
//! `flow-orders-<12 hex>`, the hex from the subject ([`of_subject`]).

#[cfg(test)]
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::bus::{self, JetStream};
use crate::subject;

/// The ack wait and the pending limit a server gives a consumer that asks for
/// none.
const SERVER_ACK_WAIT: Duration = Duration::from_secs(30);
const SERVER_MAX_ACK_PENDING: i64 = 1000;

/// A durable made less than this ago may be one that another instance is about
/// to pull on.
const MADE_LATELY: Duration = Duration::from_secs(30);

/// Nothing delivered nor acked for this long, and no pull waiting: no instance
/// is taken to read the durable.
const QUIET: Duration = Duration::from_secs(60);

// a test cannot wait a minute
#[cfg(test)]
thread_local!(static QUIET_HERE: Cell<Duration> = const { Cell::new(QUIET) });

/// The durable that reads `subject` alone for the unit whose own durable is
/// `durable`: `flow_orders` gives `flow-orders-` and the low 48 bits of the
/// FNV-1a of the subject. No unit's own durable begins so.
pub fn of_subject(durable: &str, subject: &str) -> String {
    format!("{}{:012x}", stem(durable), fnv1a(subject.bytes()) & 0xffff_ffff_ffff)
}

fn fnv1a(bytes: impl Iterator<Item = u8>) -> u64 {
    bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3))
}

/// When a unit was loaded, and the text of its file as a renamed one is known
/// by.
#[derive(Clone)]
pub struct Load {
    pub at: Instant,
    /// A digest of the file without its comment lines and blank lines; empty
    /// for a program that has no file.
    pub text: String,
}

impl Load {
    /// Of a program that starts now and has no file.
    pub fn now() -> Load {
        Load { at: Instant::now(), text: String::new() }
    }

    /// Of a unit loaded `at` from a file that holds `source`.
    pub fn of(at: Instant, source: &str) -> Load {
        let written = source.lines().map(str::trim_end).filter(|line| {
            let line = line.trim_start();
            !line.is_empty() && !line.starts_with('#') && !line.starts_with("//")
        });
        let digest = fnv1a(written.flat_map(|line| line.bytes().chain([b'\n'])));
        Load { at, text: format!("{digest:016x}") }
    }

    /// The `vejas_text` of the consumers of `unit`: the digest, a space, the
    /// unit.
    fn mark(&self, unit: &str) -> Option<String> {
        (!self.text.is_empty()).then(|| format!("{} {unit}", self.text))
    }
}

/// The units that the files of this instance give; None where nothing says it.
static GIVEN: Mutex<Option<BTreeSet<String>>> = Mutex::new(None);

pub fn units_given(units: BTreeSet<String>) {
    // a file that comes back gives a unit of its own: what it was is on the bus
    placed().retain(|(unit, _), _| units.contains(unit));
    made().retain(|unit, _| units.contains(unit));
    was().retain(|unit, _| units.contains(unit));
    *GIVEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(units);
}

/// The names that a unit had before, and until when each: seconds of the bus's
/// clock, None while an instance may still run that name.
type Former = BTreeMap<String, Option<u64>>;

/// The former names of each unit of this process, as its consumers say them
/// (`vejas_was`).
static WAS: Mutex<BTreeMap<String, Former>> = Mutex::new(BTreeMap::new());

fn was() -> std::sync::MutexGuard<'static, BTreeMap<String, Former>> {
    WAS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Whether `unit` goes on for `name`.
pub(crate) fn went_by(unit: &str, name: &str) -> bool {
    was().get(unit).is_some_and(|names| names.contains_key(name))
}

#[cfg(test)]
pub(crate) fn say_former(unit: &str, name: &str) {
    was().entry(unit.to_string()).or_default().insert(name.to_string(), None);
}

/// The second of the bus's clock since when each unit of this process has its
/// consumers ([`since`]).
static MADE: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

fn made() -> std::sync::MutexGuard<'static, BTreeMap<String, u64>> {
    MADE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The former names that the consumer of this config says for its unit.
fn former(config: &Value) -> Former {
    config["metadata"]["vejas_was"].as_str().and_then(|said| serde_json::from_str(said).ok()).unwrap_or_default()
}

/// Read the former names that the consumers of `stream` say: another instance
/// may have seen since that one is over.
pub fn learn_names(js: &JetStream, stream: &str) -> Result<(), String> {
    let ours = |name: &str| ["flow", "detect", "connector"].iter().any(|kind| of_kind(name, kind));
    for info in js.consumers_if_allowed(stream, &ours, &|| true)?.unwrap_or_default() {
        let config = &info["config"];
        if let Some(unit) = named(config) {
            add_former(was().entry(unit.to_string()).or_default(), unit, former(config));
        }
    }
    Ok(())
}

/// The unit that a consumer of this config names: that of its `vejas_text`,
/// else its `vejas_unit`, which is all that a rule with state says.
fn named(config: &Value) -> Option<&str> {
    let metadata = &config["metadata"];
    let mark = metadata["vejas_text"].as_str().and_then(|mark| mark.split_once(' '));
    mark.map(|(_, unit)| unit).or_else(|| metadata["vejas_unit"].as_str())
}

/// What the consumer of `unit`, a rule with state, says of its names beside
/// its place: those it had (`vejas_was`) and since when it has its own
/// (`vejas_since`). `there` are the consumers at its place, as the bus
/// describes them: a unit that one of them names had it until now. This
/// process knows both from here on ([`now_called`]).
pub fn names_at(js: &JetStream, stream: &str, unit: &str, there: &[&Value]) -> Vec<(&'static str, String)> {
    // at a place where nothing is, this process has no name of it to keep
    let had = if there.is_empty() { Former::new() } else { was().get(unit).cloned().unwrap_or_default() };
    let mut now = None;
    let (names, own_since) = names_of(unit, had, there, &mut || *now.get_or_insert_with(|| this_second(js, stream)));
    let mut says: Vec<(&str, String)> = listed(&names).map(|names| ("vejas_was", names)).into_iter().collect();
    says.push(("vejas_since", own_since.to_string()));
    made().insert(unit.to_string(), own_since);
    was().insert(unit.to_string(), names);
    says
}

/// The names that `unit` had, with those that the consumers `there` say or
/// name, and the second since which it has its own: that of its oldest one
/// there, else the present one. `now` gives the second that ends the present
/// one.
fn names_of(unit: &str, mut names: Former, there: &[&Value], now: &mut dyn FnMut() -> u64) -> (Former, u64) {
    let (mut before, mut own_since) = (BTreeSet::new(), None);
    for info in there {
        add_former(&mut names, unit, former(&info["config"]));
        match named(&info["config"]) {
            Some(of) if of != unit => {
                before.insert(of);
            }
            _ => own_since = since(info).into_iter().chain(own_since).min(),
        }
    }
    // a second that is said already stands: a former consumer can stay a while
    for name in before {
        names.entry(name.to_string()).or_default().get_or_insert_with(&mut *now);
    }
    let own_since = own_since.unwrap_or_else(|| now().saturating_sub(1));
    (names, own_since)
}

/// Add to the former names of `unit` those of `more`, each until the later of
/// the times said.
fn add_former(names: &mut Former, unit: &str, more: Former) {
    for (name, until) in more.into_iter().filter(|(name, _)| name != unit) {
        let had = names.entry(name).or_default();
        *had = (*had).max(until);
    }
}

/// The `vejas_was` of a consumer: a JSON object, None where there is no name.
fn listed(names: &Former) -> Option<String> {
    (!names.is_empty()).then(|| serde_json::json!(names).to_string())
}

/// The second that ends the present one by the bus's clock, by this machine's
/// where the bus says no time.
fn this_second(js: &JetStream, stream: &str) -> u64 {
    let now = js.stream_clock(stream).ok().flatten().unwrap_or_else(std::time::SystemTime::now);
    now.duration_since(std::time::UNIX_EPOCH).map_or(0, |since| since.as_secs() + 1)
}

fn is_given(unit: &str) -> bool {
    GIVEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().is_some_and(|given| given.contains(unit))
}

/// Nanoseconds after 1970, in seconds.
fn seconds(nanos: i64) -> u64 {
    u64::try_from(nanos / 1_000_000_000).unwrap_or(0)
}

/// Whether the unit `name` of this process read the bus already when something
/// was `stored`, nanoseconds after 1970.
pub fn was_there(name: &str, stored: Option<i64>) -> bool {
    made().get(name).is_some_and(|&made| stored.is_none_or(|nanos| made <= seconds(nanos)))
}

/// The unit that was `name` when something was stored under that name, `stored`
/// nanoseconds after 1970: of those that had it, the first to leave it since.
/// None where it is the unit that has it now, or no unit at all: a file can
/// give it to a new unit while something still waits for the one before.
pub fn now_called(name: &str, stored: Option<i64>) -> Option<String> {
    if is_given(name) && (stored.is_none() || was_there(name, stored)) {
        return None;
    }
    let at = stored.map_or(0, seconds);
    let was = was();
    let had = |(unit, names): (&String, &Former)| {
        let until = names.get(name)?.unwrap_or(u64::MAX);
        (at <= until && is_given(unit)).then(|| (until, unit.clone()))
    };
    was.iter().filter_map(had).min().map(|(_, unit)| unit)
}

/// What the names [`of_subject`] gives for `durable` begin with.
fn stem(durable: &str) -> String {
    match durable.split_once('_') {
        Some((kind, name)) => format!("{kind}-{name}-"),
        None => format!("{durable}-"),
    }
}

/// Whether `name` is one that [`of_subject`] gives for `durable`.
pub fn is_of_subject(durable: &str, name: &str) -> bool {
    name.strip_prefix(&stem(durable)).is_some_and(|hex| hex.len() == 12 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

/// One of the unit's consumers, as the bus describes it.
#[derive(Clone)]
struct There {
    filters: Vec<String>,
    floor: u64,
    /// How many deliveries it made.
    given: u64,
    /// The messages it has still to give out, and those it gave and has no
    /// ack of.
    left: u64,
    in_hand: u64,
    /// Whether a pull waits.
    pulled: bool,
    /// Whether no instance is taken to read it: no pull waits, and it is
    /// [`quiet`].
    quiet: bool,
    /// Whether a message was ever asked of it, or it was made long enough ago
    /// for one to have been: one that an instance has just made has nothing
    /// left of a quiet subject, and has read none of it.
    asked: bool,
    /// The second since when its unit has it ([`since`]).
    made: Option<u64>,
    /// [`set_back`].
    set_back: Option<(u64, u64)>,
    config: Value,
}

/// The second at which the consumer that `info` describes was made for its
/// unit the first time: what it says itself when it was made again since.
fn since(info: &Value) -> Option<u64> {
    let made = || Some(bus::consumer_created(info)?.duration_since(std::time::UNIX_EPOCH).ok()?.as_secs());
    info["config"]["metadata"]["vejas_since"].as_str().and_then(|says| says.parse().ok()).or_else(made)
}

/// The seconds by which the bus's clock was set back, and the messages in
/// hand, when the server dates the last delivery of the consumer that `info`
/// describes ahead of its clock by more than the ack wait: its ack timer
/// gives them again only once the clock is past that date and the wait.
fn set_back(info: &Value) -> Option<(u64, u64)> {
    let in_hand = info["num_ack_pending"].as_u64().filter(|&count| count > 0)?;
    let ahead = bus::ahead(info, &info["delivered"]["last_active"])?;
    let ack_wait = Duration::from_nanos(info["config"]["ack_wait"].as_u64()?);
    (ahead > ack_wait).then_some((ahead.as_secs(), in_hand))
}

impl There {
    fn of(info: &Value) -> There {
        let count = |field: &str| info[field].as_u64().unwrap_or(0);
        // a replicated consumer says it delivered nothing, not even the
        // messages before the one it was made at
        let made_at = info["config"]["opt_start_seq"].as_u64().unwrap_or(0).saturating_sub(1);
        let floor = bus::consumer_floor(info).max(made_at);
        let delivered = |field: &str| info["delivered"][field].as_u64().unwrap_or(0);
        let pulled = count("num_waiting") > 0;
        There {
            filters: bus::filters_of(&info["config"]),
            floor,
            given: delivered("consumer_seq"),
            left: count("num_pending") + count("num_ack_pending"),
            in_hand: count("num_ack_pending"),
            pulled,
            quiet: !pulled && quiet(info),
            // an empty pull moves what it delivered to the stream's end, on
            // one server; on a replicated consumer only its age tells
            asked: pulled
                || delivered("consumer_seq") > 0
                || delivered("stream_seq") > floor
                || bus::age(info, &info["created"]).is_some_and(|age| age >= MADE_LATELY),
            made: since(info),
            set_back: set_back(info),
            config: info["config"].clone(),
        }
    }

    /// How far it read.
    fn read(&self) -> ReadTo {
        if self.asked && self.left == 0 {
            ReadTo::End
        } else {
            ReadTo::Seq(self.floor)
        }
    }

    /// The unit that went on from it and left it to an instance that may still
    /// have read it (`vejas_now`), and whether it gave something out since.
    fn left_by(&self) -> Option<(&str, bool)> {
        let (given, unit) = self.config["metadata"]["vejas_now"].as_str()?.split_once(' ')?;
        Some((unit, given.parse().is_ok_and(|given: u64| self.given > given)))
    }

    /// Whether it gave something out since a unit went on from it, or none did.
    fn gave_since(&self) -> bool {
        self.left_by().is_none_or(|(_, gave)| gave)
    }

    /// Whether it is `unit` that went on from it, under this name or one of
    /// its former ones `names`.
    fn left_to(&self, unit: &str, names: &Former) -> bool {
        self.left_by().is_some_and(|(by, _)| by == unit || names.contains_key(by))
    }

    /// Make it again, `from` the first sequence that it has not read under any
    /// name, for a unit that is there `since`.
    fn make_again(&self, js: &JetStream, stream: &str, name: &str, from: u64, since: Option<&str>) -> Result<(), String> {
        let says = |key: &'static str| Some((key, self.config["metadata"][key].as_str()?));
        let kept = ["vejas_text", "vejas_unit", "vejas_was"].into_iter().filter_map(says);
        let kept: Vec<(&str, &str)> = kept.chain(since.map(|since| ("vejas_since", since))).collect();
        let ack_wait = Duration::from_nanos(self.config["ack_wait"].as_u64().unwrap_or(0));
        js.create_new_consumer(stream, name, &self.filters, ack_wait, Some(from), self.config["max_ack_pending"].as_i64(), &kept)
    }

    /// Whether its unit may have read on under another name: one that went on
    /// from it, or a former one that another instance still ran.
    fn has_other_names(&self) -> bool {
        self.left_by().is_some() || former(&self.config).values().any(Option::is_none)
    }
}

/// Whether nothing was delivered nor acked by the consumer `info` describes
/// for [`QUIET`].
fn quiet(info: &Value) -> bool {
    #[cfg(test)]
    let after = QUIET_HERE.get();
    #[cfg(not(test))]
    let after = QUIET;
    ["delivered", "ack_floor"].iter().all(|of| bus::age(info, &info[of]["last_active"]).is_none_or(|age| age >= after))
}

/// How far a consumer read what it reads: all of it, or up to a sequence.
/// All of it is further than any sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReadTo {
    Seq(u64),
    End,
}

/// How far the subject `wanted` is read by `consumers`, each its filters and
/// how far it read; None when none reads anything of it.
///
/// Part by part, a part being what `wanted` and a filter both match: it is
/// read as far as the furthest of the consumers that read all of it, and
/// `wanted` as far as the least of its parts.
pub fn read_to<'a>(wanted: &str, consumers: impl Iterator<Item = (&'a [String], ReadTo)> + Clone) -> Option<ReadTo> {
    let parts = consumers.clone().flat_map(|(filters, _)| filters.iter().filter_map(|filter| subject::meet(filter, wanted)));
    let of_part = |part: String| {
        let readers = consumers.clone().filter(|(filters, _)| filters.iter().any(|f| subject::covers(f, &part)));
        readers.map(|(_, read)| read).max()
    };
    parts.filter_map(of_part).min()
}

/// A consumer to make.
#[derive(Debug, PartialEq, Eq)]
struct Make {
    name: String,
    /// One, but for a unit that has nothing on the bus: all it reads.
    subjects: Vec<String>,
    /// The first sequence it is given; None, the stream's first message.
    from: Option<u64>,
}

/// What a unit reads, and what it has to make of it first.
#[derive(Debug, Default, PartialEq, Eq)]
struct Choice {
    read: Vec<String>,
    make: Vec<Make>,
}

/// Which consumers read the subjects `wanted`, given those of the unit that
/// are `there`: its own durable and those of a subject.
///
/// A new one starts after where the unit stands on its subject ([`read_to`]),
/// or by all of its consumers when none reads anything of it: the furthest of
/// them. One that was asked for messages and has nothing left read to
/// `last_seq`, the stream's end as the unit was loaded, or to its ack floor on
/// that subject if that is later, another to its ack floor. And no earlier than
/// `start`. A unit that has none gets one, its own durable, which reads all of
/// `wanted` from `start`.
///
/// Its own durable is read for the subjects it has when the version wants them
/// all, unless both hold: another consumer of the unit read one of them further,
/// and no instance reads it. Then each of them has a consumer of its own.
fn choose(durable: &str, wanted: &[String], there: &BTreeMap<String, There>, last_seq: u64, start: Option<u64>) -> Choice {
    let read = There::read;
    let passed = |own: &There| {
        let further = |subject: &String| {
            let others = there.iter().filter(|(name, _)| *name != durable).map(|(_, c)| c);
            // a consumer of a part of a wildcard cannot take its place
            others.filter(|c| c.filters.iter().any(|f| subject::covers(f, subject))).any(|c| read(c) > read(own))
        };
        own.quiet && own.filters.len() > 1 && own.filters.iter().any(further)
    };
    let own = there.get(durable).filter(|own| !own.filters.is_empty() && own.filters.iter().all(|f| wanted.contains(f)) && !passed(own));
    let from = |subject: &String| {
        let of_subject = read_to(subject, there.values().map(|c| (c.filters.as_slice(), read(c))));
        // nothing it acked of this subject is given again
        let acked = there.values().filter(|c| c.filters.iter().any(|f| subject::meet(f, subject).is_some())).map(|c| c.floor).max();
        let stands = of_subject.or_else(|| there.values().map(read).max()).map(|read| match read {
            ReadTo::End => last_seq.max(acked.unwrap_or(0)),
            ReadTo::Seq(seq) => seq,
        });
        stands.map(|seq| seq + 1).max(start)
    };
    let mut choice = Choice::default();
    if there.is_empty() && !wanted.is_empty() {
        choice.read.push(durable.to_string());
        choice.make.push(Make { name: durable.to_string(), subjects: wanted.to_vec(), from: start });
        return choice;
    }
    for subject in wanted {
        let name = if own.is_some_and(|own| own.filters.contains(subject)) {
            durable.to_string()
        } else {
            let name = of_subject(durable, subject);
            if there.contains_key(&name) {
                name
            } else {
                choice.make.push(Make { name: name.clone(), subjects: vec![subject.clone()], from: from(subject) });
                name
            }
        };
        if !choice.read.contains(&name) {
            choice.read.push(name);
        }
    }
    choice
}

/// How many older messages each unit that was new on the bus left unread.
static OLDER: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

fn older() -> std::sync::MutexGuard<'static, BTreeMap<String, u64>> {
    OLDER.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The older messages that `unit` does not read, when it was new on the bus
/// in this process.
pub fn older_left(unit: &str) -> Option<u64> {
    older().get(unit).copied()
}

/// `unit` was given its past: nothing is left of it to show.
pub fn forget_older(unit: &str) {
    older().remove(unit);
}

/// The first sequence of `stream` that a unit which is new on the bus reads:
/// after the last message stored when it was loaded, `at`, by the bus's clock.
/// A server that says no time: after the last one stored now.
pub fn starts_at(js: &JetStream, stream: &str, at: Instant) -> Result<u64, String> {
    let clock = js.stream_clock(stream)?;
    let loaded = clock.and_then(|now| now.checked_sub(at.elapsed())?.duration_since(std::time::UNIX_EPOCH).ok());
    let after = match loaded {
        Some(loaded) => js
            .last_stored_by(stream, i64::try_from(loaded.as_nanos()).unwrap_or(i64::MAX))
            .map_err(|e| {
                format!(
                    "where the bus stream {stream} stood as the unit was loaded cannot be told: {e} (give the permission \
                     to publish to $JS.API.CONSUMER.CREATE.{stream})"
                )
            })?,
        None => js.stream_state(stream)?.last_seq,
    };
    Ok(after + 1)
}

/// A consumer of a unit that no file gives any more: its name, the digest of
/// that unit's text where it says one, and where it stands.
struct Left {
    name: String,
    text: String,
    there: There,
}

/// Whether the consumer `name` is one of the units of a kind: `flow_orders`
/// and `flow-orders-…` are flows'.
fn of_kind(name: &str, kind: &str) -> bool {
    name.strip_prefix(kind).is_some_and(|rest| rest.starts_with(['_', '-']))
}

/// The consumers of `stream` of the same kind as `durable` that are another
/// unit's, by unit. None where the files are not known, or where this user may
/// not list the consumers.
fn others(js: &JetStream, stream: &str, unit: &str, durable: &str) -> Result<Option<BTreeMap<String, Vec<Left>>>, String> {
    if GIVEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_none() {
        return Ok(None);
    }
    let kind = durable.split('_').next().unwrap_or(durable);
    let Some(consumers) = js.consumers_if_allowed(stream, &|name| of_kind(name, kind), &|| true)? else {
        say_refused(unit, stream, "LIST", "it goes on from no unit that was renamed");
        return Ok(None);
    };
    let mut all: BTreeMap<String, Vec<Left>> = BTreeMap::new();
    for info in &consumers {
        let Some(name) = info["name"].as_str() else { continue };
        if !of_kind(name, kind) {
            continue;
        }
        let metadata = &info["config"]["metadata"];
        // a rule with state names its unit and not its text
        let (text, of) = match metadata["vejas_text"].as_str().and_then(|mark| mark.split_once(' ')) {
            Some((text, of)) => (text, of),
            None => match metadata["vejas_unit"].as_str() {
                Some(of) => ("", of),
                None => continue,
            },
        };
        if of != unit {
            let left = Left { name: name.to_string(), text: text.to_string(), there: There::of(info) };
            all.entry(of.to_string()).or_default().push(left);
        }
    }
    Ok(Some(all))
}

/// Those of [`others`] whose unit no file gives any more.
fn no_longer_given(js: &JetStream, stream: &str, unit: &str, durable: &str) -> Result<Option<BTreeMap<String, Vec<Left>>>, String> {
    let mut all = others(js, stream, unit, durable)?;
    if let Some(all) = &mut all {
        all.retain(|of, _| !is_given(of));
    }
    Ok(all)
}

/// Whether the unit `unit` with the consumers `theirs` is the one that went on
/// from the consumer `there` of the unit `of`, or that one under its next name.
fn went_on(unit: &str, theirs: &[Left], of: &str, there: &There) -> bool {
    there.left_by().is_some_and(|(by, _)| {
        theirs.iter().map(|c| former(&c.there.config)).any(|was| was.contains_key(of) && (unit == by || was.contains_key(by)))
    })
}

/// Whether a unit of `all` that a file gives went on from the consumer `there`
/// of the unit `of`: it is that one's place, not one of `of`.
fn taken(all: &BTreeMap<String, Vec<Left>>, of: &str, there: &There) -> bool {
    all.iter().any(|(unit, theirs)| is_given(unit) && went_on(unit, theirs, of, there))
}

/// Whether nobody is taken to read consumers that stood still (`quiet`) with
/// `in_hand` messages unacked. In a cluster, an instance that holds or is in one
/// long run asks for nothing and may be there all the same.
fn nobody_reads(quiet: bool, in_hand: u64, clustered: bool) -> bool {
    quiet && (in_hand == 0 || !clustered)
}

/// Where a renamed unit goes on.
struct GoesOn {
    /// The first sequence of the subject that stands the least far.
    from: u64,
    /// The first sequence of each subject.
    each: Vec<(String, u64)>,
    /// The unit it goes on from, and that unit's consumers.
    of: String,
    consumers: BTreeMap<String, There>,
    /// What says that they are one unit.
    why: &'static str,
    /// The former names of the unit that goes on: those of `of`, and `of`.
    was: Former,
    /// Those of them that stay, where another instance may still read some.
    stays: BTreeSet<String>,
}

impl GoesOn {
    /// Whether all the subjects stand at one place.
    fn together(&self) -> bool {
        self.each.iter().all(|(_, from)| *from == self.from)
    }

    /// The first sequence of a consumer of `subjects`.
    fn first_of(&self, subjects: &[String]) -> u64 {
        self.each.iter().filter(|(subject, _)| subjects.contains(subject)).map(|(_, from)| *from).min().unwrap_or(self.from)
    }
}

/// Consumers as the last of the looks at them found them.
struct Looked {
    /// The stream's end before that look: what is stored after it is read by
    /// the unit that goes on, whatever the look says.
    last_seq: u64,
    there: BTreeMap<String, There>,
    /// How many looks in a row found each as the one before, no pull waiting.
    quiet: BTreeMap<String, u32>,
}

impl Looked {
    /// Whether `names` are there and stood still.
    fn still(&self, names: &[String]) -> bool {
        names.iter().all(|name| self.quiet.get(name).is_some_and(|&looks| looks > 0))
    }

    /// Whether nobody was seen reading `names` ([`nobody_reads`]).
    fn unread(&self, names: &[String]) -> bool {
        let in_hand = names.iter().filter_map(|name| self.there.get(name)).map(|there| there.in_hand).sum();
        nobody_reads(self.still(names), in_hand, crate::lease::clustered())
    }
}

/// Those of `left` that another instance may still read, where `unread` says
/// whether nobody reads the consumers of one text: an instance reads them all.
fn still_read(left: &[&Left], unread: impl Fn(&[String]) -> bool) -> BTreeSet<String> {
    let mut texts: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    left.iter().for_each(|c| texts.entry(&c.text).or_default().push(c.name.clone()));
    texts.into_values().filter(|names| !unread(names)).flatten().collect()
}

/// Look every 300 ms, 3 s at most, at `consumers`, until they stand still and
/// nothing is in hand there: an old run ends meanwhile.
fn look(js: &JetStream, stream: &str, consumers: &[String]) -> Result<Looked, String> {
    let mut before = BTreeMap::new();
    let mut quiet: BTreeMap<String, u32> = BTreeMap::new();
    let mut look = 0;
    loop {
        let last_seq = js.stream_state(stream)?.last_seq;
        let mut there = BTreeMap::new();
        let mut seen = BTreeMap::new();
        for name in consumers {
            let Some(info) = js.consumer_info_if_any(stream, name)? else {
                quiet.remove(name);
                continue;
            };
            let stands = (info["created"].clone(), info["delivered"]["consumer_seq"].as_u64(), info["ack_floor"]["stream_seq"].as_u64());
            let as_before = before.get(name) == Some(&stands);
            let of = There::of(&info);
            let looks = quiet.entry(name.clone()).or_default();
            *looks = if as_before && !of.pulled { *looks + 1 } else { 0 };
            seen.insert(name.clone(), stands);
            there.insert(name.clone(), of);
        }
        before = seen;
        look += 1;
        let settled = quiet.values().all(|&looks| looks >= 2) && there.values().all(|c| c.in_hand == 0);
        if settled || look > 10 {
            return Ok(Looked { last_seq, there, quiet });
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// Let go of what `unit` went on from under its former names `names`, once
/// nobody reads it. What has the unit's text is deleted: a deploy taken back
/// would find it and run again what came since. What is in hand there was given
/// to the unit too, and an instance in a long run finds its consumer gone and
/// goes on from the unit's. What has another text stays for a deploy taken back,
/// and says that all it gave out is the unit's past. A name under which nothing
/// is read any more, or left, was the unit's until now. Not in the load that
/// left them to another instance, which may hold for as long and asks for
/// nothing then. A unit that had one of these names since left what is its own.
fn drop_left(js: &JetStream, stream: &str, unit: &str, durable: &str, names: &mut Former, load: &Load) {
    if names.is_empty() || load.text.is_empty() || left_to_another().get(unit) == Some(&load.at) {
        return;
    }
    let all = match no_longer_given(js, stream, unit, durable) {
        Ok(Some(all)) => all,
        Ok(None) => return,
        Err(e) => return eprintln!("[vejas] {unit}: what its former names left stays as it is: {e}"),
    };
    let mut over: BTreeSet<String> = names.iter().filter(|(_, until)| until.is_none()).map(|(name, _)| name.clone()).collect();
    for (of, mut left) in all.into_iter().filter(|(of, _)| names.contains_key(of)) {
        let its_text = |c: &Left| c.text == load.text;
        left.retain(|c| c.there.left_to(unit, names) || its_text(c) && former(&c.there.config).contains_key(unit));
        // what says already that it is behind says it still
        if left.is_empty() || !over.contains(&of) && !left.iter().any(|c| its_text(c) || c.there.gave_since()) {
            continue;
        }
        let consumers: Vec<String> = left.iter().map(|c| c.name.clone()).collect();
        let Ok(looked) = look(js, stream, &consumers) else {
            over.remove(&of);
            continue;
        };
        let read = still_read(&left.iter().collect::<Vec<_>>(), |names| looked.still(names));
        if read.is_empty() {
            over.insert(of.clone());
        } else {
            over.remove(&of);
        }
        for c in left.iter().filter(|c| !read.contains(&c.name)) {
            let name = &c.name;
            let done = if its_text(c) {
                js.delete_consumer(stream, name).map(|()| eprintln!("[vejas] {unit}: {name} of {of} goes, nobody reads it any more"))
            } else {
                is_behind(js, stream, unit, name, &looked.there[name])
            };
            if let Err(e) = done {
                eprintln!("[vejas] {unit}: the consumer {name} of {of} stays as it is: {e}");
            }
        }
    }
    if !over.is_empty() {
        let now = this_second(js, stream);
        add_former(names, unit, over.into_iter().map(|name| (name, Some(now))).collect());
    }
}

/// Let the consumer `name`, as `there` found it, say that it is behind from now
/// on, and that `unit` went on from it, whoever finds it next.
fn is_behind(js: &JetStream, stream: &str, unit: &str, name: &str, there: &There) -> Result<(), String> {
    let now = format!("{} {unit}", there.given);
    change(js, stream, name, &|config| config["metadata"]["vejas_now"] = Value::from(now.as_str()))
}

/// Where files give `unit` and one of its other names, they are two units: what
/// one of them left to the other says it no more once both have their place,
/// `unit` in its consumers `own`. The two can be loaded at the same moment.
/// Each has its place before it looks for the other, so one of them finds both.
fn two_units(js: &JetStream, stream: &str, unit: &str, durable: &str, own: &BTreeSet<String>, names: &Former) {
    let placed: BTreeSet<String> = placed().keys().map(|(unit, _)| unit.clone()).collect();
    let all = match others(js, stream, unit, durable) {
        Ok(Some(all)) => all,
        Ok(None) => return,
        Err(e) => return eprintln!("[vejas] {unit}: which units went on from which stays as it is said: {e}"),
    };
    let mut over: Vec<(String, There)> = Vec::new();
    for name in own {
        let Ok(Some(info)) = js.consumer_info_if_any(stream, name) else { continue };
        over.push((name.clone(), There::of(&info)));
    }
    over.retain(|(_, there)| taken(&all, unit, there));
    for (of, left) in all.into_iter().filter(|(of, _)| is_given(of) && names.contains_key(of)) {
        let has_its_place = |c: &There| placed.contains(&of) || c.pulled || c.gave_since();
        over.extend(left.into_iter().map(|c| (c.name, c.there)).filter(|(_, there)| there.left_to(unit, names) && has_its_place(there)));
    }
    for (name, _) in over {
        if let Err(e) = change(js, stream, &name, &|config| config["metadata"]["vejas_now"] = Value::from("")) {
            eprintln!("[vejas] {unit}: {name} still says which unit went on from it: {e}");
        }
    }
}

/// Where `unit` goes on from the consumers of a unit that no file gives
/// ([`stands`]): one that left some with the text of `unit`, on the subjects of
/// `unit`. What it left with another text says how far it read too. None where
/// there is no such unit, or where another instance took it over meanwhile.
fn goes_on(js: &JetStream, stream: &str, unit: &str, durable: &str, wanted: &[String], load: &Load) -> Result<Option<GoesOn>, String> {
    if load.text.is_empty() {
        return Ok(None);
    }
    let Some(all) = others(js, stream, unit, durable)? else { return Ok(None) };
    let found = all.iter().filter(|(of, _)| !is_given(of)).filter_map(|(of, left)| {
        let left: Vec<&Left> = left.iter().filter(|c| c.text == load.text && !taken(&all, of, &c.there)).collect();
        let subjects: BTreeSet<&String> = left.iter().flat_map(|c| &c.there.filters).collect();
        (!left.is_empty() && subjects == wanted.iter().collect()).then(|| (of.clone(), left))
    });
    let Some((of, _)) = furthest(found) else { return Ok(None) };
    let left: Vec<&Left> = all[&of].iter().filter(|c| !taken(&all, &of, &c.there)).collect();
    Ok(stands(js, stream, unit, wanted, of, &left, &BTreeMap::new(), load)?.map(|(on, _)| GoesOn { why: "whose text it has", ..on }))
}

/// Of several units, the one that read furthest.
fn furthest<'a>(units: impl Iterator<Item = (String, Vec<&'a Left>)>) -> Option<(String, Vec<&'a Left>)> {
    units.max_by_key(|(_, left)| left.iter().map(|c| c.there.floor).min())
}

/// Where `unit` goes on from the consumers `left` of `of`, and from its `own`
/// where they stand further, once both were looked at ([`look`]): the old run
/// ends meanwhile. What came since the load on a subject that none of them
/// reads whole is still to be read. Also whether `own` stand behind there, and
/// nobody was seen reading them. None when one of all these went or was made
/// again meanwhile.
#[allow(clippy::too_many_arguments)]
fn stands(
    js: &JetStream,
    stream: &str,
    unit: &str,
    wanted: &[String],
    of: String,
    left: &[&Left],
    own: &BTreeMap<String, There>,
    load: &Load,
) -> Result<Option<(GoesOn, bool)>, String> {
    let theirs: Vec<String> = left.iter().map(|c| c.name.clone()).collect();
    let ours: Vec<String> = own.keys().cloned().collect();
    let looked = look(js, stream, &[theirs.clone(), ours.clone()].concat())?;
    // under a name that is still run, an older text says where its subjects are
    let read = still_read(left, |names| looked.unread(names));
    let stay = left.iter().filter(|c| !read.is_empty() && (read.contains(&c.name) || c.text != load.text));
    let stays: BTreeSet<String> = stay.map(|c| c.name.clone()).collect();
    let mut was = Former::new();
    left.iter().for_each(|c| add_former(&mut was, unit, former(&c.there.config)));
    add_former(&mut was, unit, Former::from([(of.clone(), read.is_empty().then(|| this_second(js, stream)))]));
    let still = looked.still(&ours);
    let Looked { last_seq, there: mut consumers, .. } = looked;
    let same = |(name, was): (&String, &There)| consumers.get(name).is_some_and(|is| is.config == was.config);
    if consumers.len() < theirs.len() + ours.len() || !own.iter().all(same) {
        return Ok(None);
    }
    let next = |subject: &String, readers: &[&There]| {
        read_to(subject, readers.iter().map(|c| (c.filters.as_slice(), c.read()))).map(|read| match read {
            ReadTo::End => last_seq + 1,
            ReadTo::Seq(seq) => seq + 1,
        })
    };
    let (every, ours): (Vec<&There>, Vec<&There>) = (consumers.values().collect(), ours.iter().map(|name| &consumers[name]).collect());
    let subjects: BTreeSet<&String> = own.values().flat_map(|c| &c.filters).chain(wanted).collect();
    let behind = subjects.iter().any(|s| next(s, &every).is_some_and(|from| next(s, &ours).is_none_or(|own| own < from)));
    let whole = |s: &String| every.iter().any(|c| c.filters.iter().any(|filter| subject::covers(filter, s)));
    let loaded = if wanted.iter().all(whole) { None } else { Some(starts_at(js, stream, load.at)?) };
    let from = |s: &String| next(s, &every).into_iter().chain(loaded.filter(|_| !whole(s))).min();
    let each: Vec<(String, u64)> = subjects.into_iter().filter_map(|s| Some((s.clone(), from(s)?))).collect();
    let Some(from) = each.iter().map(|(_, from)| *from).min() else { return Ok(None) };
    consumers.retain(|name, _| theirs.contains(name));
    Ok(Some((GoesOn { from, each, of, consumers, why: "another of its names", was, stays }, behind && still)))
}

/// What the consumers `own` through which a unit reads are to it, by what is
/// left of its other names.
enum Own {
    /// Its place, with the names it goes on for: units that no file gives any
    /// more. Whether no unit went on from them that it may be one with.
    Its(Former, bool),
    /// The place of a unit that a file gives beside this one.
    Anothers,
    /// It read further under another name.
    Behind(GoesOn),
    /// They were made again meanwhile.
    Changed,
}

/// What `own`, all that `unit` has, are to it when it may have read on under
/// another name ([`There::has_other_names`]), whatever its text was then: that
/// of a unit that went on from `own`, or a former one under which another
/// instance read on after `unit` went on from it.
fn other_names(
    js: &JetStream,
    stream: &str,
    unit: &str,
    durable: &str,
    wanted: &[String],
    own: &BTreeMap<String, There>,
    load: &Load,
) -> Result<Own, String> {
    let Some(all) = others(js, stream, unit, durable)? else { return Ok(Own::Its(Former::new(), false)) };
    let read = own.values().any(|c| c.pulled);
    if own.values().any(|c| taken(&all, unit, c)) {
        // read since, it is the place of a unit of its own, whatever is left
        // of the others
        if read || own.values().any(There::gave_since) {
            return Ok(Own::Its(Former::new(), true));
        }
        let names: Vec<String> = own.keys().cloned().collect();
        return Ok(if look(js, stream, &names)?.still(&names) { Own::Anothers } else { Own::Changed });
    }
    let mut was = Former::new();
    own.values().for_each(|c| add_former(&mut was, unit, former(&c.config)));
    let after = |of: &str, left: &[Left]| own.values().any(|c| went_on(of, left, unit, c));
    let read_on = |of: &str, c: &Left| {
        was.get(of) == Some(&None) && c.there.left_to(unit, &was) && c.there.gave_since()
    };
    let alone = !all.iter().any(|(of, left)| after(of, left));
    let mut goes_for = Former::new();
    let mut names = Vec::new();
    // a name that a unit of the files took over is that one's
    let is_anothers = |of: &str, left: &[Left]| is_given(of) || left.iter().any(|c| taken(&all, of, &c.there));
    for (of, left) in all.iter().filter(|(of, left)| !is_anothers(of, left)) {
        if after(of, left) || left.iter().any(|c| read_on(of, c)) {
            left.iter().for_each(|c| add_former(&mut goes_for, unit, former(&c.there.config)));
            add_former(&mut goes_for, unit, Former::from([(of.clone(), None)]));
            names.push((of.clone(), left.iter().collect()));
        }
    }
    let Some((of, left)) = furthest(names.into_iter()).filter(|_| !read) else { return Ok(Own::Its(goes_for, alone)) };
    Ok(match stands(js, stream, unit, wanted, of, &left, own, load)? {
        Some((on, true)) => Own::Behind(on),
        Some(_) => Own::Its(goes_for, alone),
        None => Own::Changed,
    })
}

/// Say that `unit` goes on, and delete the consumers it goes on from but those
/// that stay for another instance: a file renamed back finds no old place. What
/// stays says it again: an instance that loaded the former files since may have
/// found no unit yet that went on from it.
fn took_over(js: &JetStream, stream: &str, unit: &str, GoesOn { from, of, consumers, why, stays, .. }: GoesOn) {
    let mut kept = Vec::new();
    for (name, there) in consumers {
        if stays.contains(&name) {
            kept.push(format!("nats consumer rm {stream} {name}"));
        } else {
            let Err(e) = js.delete_consumer(stream, &name) else { continue };
            eprintln!("[vejas] {unit}: the consumer {name} of {of} stays: {e}");
        }
        if let Err(e) = is_behind(js, stream, unit, &name, &there) {
            eprintln!("[vejas] {unit}: the consumer {name} of {of} cannot say that {unit} went on from it: {e}");
        }
    }
    let also = if kept.is_empty() {
        String::new()
    } else {
        format!(
            ". {of} stays, another instance may still read it: both read what comes until that instance runs the new files. \
             The next instance that loads {unit} deletes its consumers once nobody reads them, and {} does it at once",
            kept.join(", ")
        )
    };
    eprintln!("[vejas] {unit} goes on where {of} stopped, {why}: from stream seq {from}{also}");
}

/// Say that `unit`, new on the bus, reads `subjects` from `from` through
/// `consumer`, when something older is there.
pub fn say_new(js: &JetStream, stream: &str, unit: &str, consumer: &str, subjects: &[String], from: u64) {
    let own = js.consumer_info(stream, consumer).ok().and_then(|info| info["num_pending"].as_u64());
    let older = js.pending_from_first(stream, subjects).ok().zip(own).map(|(all, own)| all.saturating_sub(own));
    // what is published between the two counts is in the first alone: no
    // more are older than the stream holds below `from`
    let older = older.zip(js.stream_state(stream).ok()).map(|(older, state)| older.min(from.saturating_sub(state.first_seq)));
    let Some(older) = older.filter(|&older| older > 0) else { return };
    self::older().insert(unit.to_string(), older);
    // a file renamed and edited at once: where the former one stopped
    let also: String = no_longer_given(js, stream, unit, consumer)
        .ok()
        .flatten()
        .iter()
        .flatten()
        .filter(|(_, left)| left.iter().any(|c| c.there.filters.iter().any(|f| subjects.iter().any(|s| subject::meet(f, s).is_some()))))
        .filter_map(|(of, left)| Some((of, left.iter().map(|c| c.there.floor).max()?)))
        .map(|(of, seq)| format!(". {of}, which no file gives any more, stopped at seq {seq}"))
        .collect();
    let (there, them) = if older == 1 { ("message is", "it") } else { ("messages are", "them") };
    eprintln!(
        "[vejas] {unit} is new on the bus: it reads {} from stream seq {from} on. {older} older {there} there, \
         which it does not read: POST /units/start {{\"unit\": \"{unit}\", \"from\": \"first\"}} gives {them}{also}",
        subjects.join(", ")
    );
}

/// Give the unit whose own durable is `durable` what its subjects hold from
/// `from` on (None: from the first message): its consumers `theirs`, as the bus
/// describes them, are deleted, and its own is made there with all their
/// subjects. What runs finds its consumer gone and binds that one. How many
/// messages wait for it.
pub fn start_again(js: &JetStream, stream: &str, unit: &str, durable: &str, theirs: &[Value], from: Option<u64>) -> Result<u64, String> {
    let names = || theirs.iter().filter_map(|info| info["name"].as_str());
    let own = theirs.iter().find(|info| info["name"] == durable).or(theirs.first()).map(|info| &info["config"]);
    let own = own.ok_or("no consumer")?;
    let subjects: BTreeSet<String> = theirs.iter().flat_map(|info| bus::filters_of(&info["config"])).collect();
    let subjects: Vec<String> = subjects.into_iter().collect();
    let mark = theirs.iter().find_map(|info| info["config"]["metadata"]["vejas_text"].as_str());
    let mut was = Former::new();
    theirs.iter().for_each(|info| add_former(&mut was, unit, former(&info["config"])));
    // its place is the one asked for, wherever another instance reads on under
    // a former name: that one ends too, a day from now for its letters
    let end = this_second(js, stream) + 86_400;
    let was = listed(&was.into_iter().map(|(name, until)| (name, until.or(Some(end)))).collect());
    let mut metadata: Vec<(&str, &str)> = mark.map(|mark| ("vejas_text", mark)).into_iter().collect();
    metadata.extend(was.as_deref().map(|was| ("vejas_was", was)));
    // the unit that went on from it stays the one that it is next
    let by = theirs.iter().find_map(|info| info["config"]["metadata"]["vejas_now"].as_str()?.split_once(' '));
    let now = by.map(|(_, unit)| format!("0 {unit}"));
    metadata.extend(now.as_deref().map(|now| ("vejas_now", now)));
    let since = theirs.iter().filter_map(since).min().map(|since| since.to_string());
    metadata.extend(since.as_deref().map(|since| ("vejas_since", since)));
    let ack_wait = Duration::from_nanos(own["ack_wait"].as_u64().unwrap_or(0));
    let pending = own["max_ack_pending"].as_i64();
    // what runs can make its consumer again between the deletion and the making
    let mut made = Ok(());
    for _ in 0..3 {
        for name in names().chain([durable]) {
            let _ = js.delete_consumer(stream, name);
        }
        made = js.create_new_consumer(stream, durable, &subjects, ack_wait, from, pending, &metadata);
        if made.is_ok() {
            break;
        }
    }
    made?;
    forget_older(unit);
    Ok(js.consumer_info(stream, durable)?["num_pending"].as_u64().unwrap_or(0))
}

/// The load after which each unit of this process, by its name and the subjects
/// it reads, found where it reads them.
static PLACED: Mutex<BTreeMap<(String, Vec<String>), Instant>> = Mutex::new(BTreeMap::new());

fn placed() -> std::sync::MutexGuard<'static, BTreeMap<(String, Vec<String>), Instant>> {
    PLACED.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The load in which each unit of this process went on from consumers that
/// another instance may still read.
static LEFT_TO_ANOTHER: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());

fn left_to_another() -> std::sync::MutexGuard<'static, BTreeMap<String, Instant>> {
    LEFT_TO_ANOTHER.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What a unit was told once: the permission it lacks.
static SAID: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// The consumers of `stream` through which `unit`, whose own durable is
/// `durable`, reads the subjects `wanted`, in their order, each name once.
/// Those that are not there are made, with `ack_wait` (zero: the server's)
/// and `max_ack_pending` (None: the server's). `start` is asked only when one
/// is to be made: the first sequence that the unit has not read by another
/// account, a rule's snapshots. What is to be made goes on where a renamed unit
/// stopped ([`goes_on`]), if there is one that did not stop before that; a unit
/// that has nothing on the bus and neither of the two starts with what was
/// stored after it was loaded (`load`).
///
/// A bus that does not answer is an error: nothing is made of a consumer
/// that was not heard of.
#[allow(clippy::too_many_arguments)]
pub fn shared(
    js: &JetStream,
    stream: &str,
    unit: &str,
    durable: &str,
    wanted: &[String],
    ack_wait: Duration,
    max_ack_pending: Option<i64>,
    start: &dyn Fn() -> Result<Option<u64>, String>,
    load: &Load,
) -> Result<Vec<String>, String> {
    let mark = load.mark(unit);
    let mark = mark.as_deref();
    let ask = |there: &mut BTreeMap<String, There>, name: &str| -> Result<(), String> {
        match js.consumer_info_if_any(stream, name)? {
            Some(info) => there.insert(name.to_string(), There::of(&info)),
            None => there.remove(name),
        };
        Ok(())
    };
    // the unit's own durable and those of a subject, as far as they can be listed
    let names = || -> Result<BTreeSet<String>, String> {
        Ok(match js.consumer_names(stream)? {
            Some(all) => all.into_iter().filter(|name| name == durable || is_of_subject(durable, name)).collect(),
            None => {
                say_refused(unit, stream, "NAMES", "it reads as if it had none of a subject beside its own durable");
                wanted.iter().map(|subject| of_subject(durable, subject)).chain([durable.to_string()]).collect()
            }
        })
    };
    let theirs = || -> Result<BTreeMap<String, There>, String> {
        let mut there = BTreeMap::new();
        for name in &names()? {
            ask(&mut there, name)?;
        }
        Ok(there)
    };
    // the first time since the load that the unit asks where it reads
    let first = placed().get(&(unit.to_string(), wanted.to_vec())) != Some(&load.at);
    let mut asks_names = first;
    // another instance can make a consumer between the question and the answer
    let made_meanwhile = || format!("the consumers of {unit} are being made by another instance");
    let mut refused = String::new();
    'turns: for _ in 0..3 {
        let mut there = BTreeMap::new();
        ask(&mut there, durable)?;
        // whether a durable of several subjects is read depends on the others
        let several = there.get(durable).is_some_and(|own| own.filters.len() > 1);
        if several {
            for name in names()?.iter().filter(|name| *name != durable) {
                ask(&mut there, name)?;
            }
        }
        // where the unit starts when it is new on the bus
        let (mut new, mut renamed) = (None, None);
        let mut choice = choose(durable, wanted, &there, 0, None);
        if !several && !choice.make.is_empty() {
            for subject in choice.make.iter().flat_map(|make| &make.subjects) {
                ask(&mut there, &of_subject(durable, subject))?;
            }
            choice = choose(durable, wanted, &there, 0, None);
        }
        // the names the unit had before, which every consumer made for it says
        let mut names_before = was().get(unit).cloned().unwrap_or_default();
        // its place is what all its consumers say, also those of a subject
        // that it reads no more
        if asks_names && !several && (!choice.make.is_empty() || there.values().any(There::has_other_names)) {
            there = theirs()?;
            choice = choose(durable, wanted, &there, 0, None);
        }
        let own = there.clone();
        // since when it has its name, where all it has is made again
        let mut born = None;
        let mut alone = false;
        if asks_names && own.values().any(There::has_other_names) {
            match other_names(js, stream, unit, durable, wanted, &own, load)? {
                Own::Its(goes_for, none_left) => {
                    alone = none_left;
                    add_former(&mut names_before, unit, goes_for);
                }
                Own::Changed => {
                    refused = made_meanwhile();
                    continue;
                }
                not_its => {
                    // the server cannot move a consumer: it is made again
                    for (name, seen) in &own {
                        let Some(info) = js.consumer_info_if_any(stream, name)? else { continue };
                        if info["config"] != seen.config {
                            refused = made_meanwhile();
                            continue 'turns;
                        }
                        if let Err(e) = js.delete_consumer(stream, name) {
                            if js.consumer_info_if_any(stream, name)?.is_some() {
                                eprintln!("[vejas] {unit}: {name} stays, and {unit} reads again what it read under another name: {e}");
                                (refused, asks_names) = (e, false);
                                continue 'turns;
                            }
                        }
                    }
                    there.clear();
                    match not_its {
                        Own::Behind(on) => {
                            own.values().for_each(|own| add_former(&mut names_before, unit, former(&own.config)));
                            born = own.values().filter_map(|c| c.made).min().map(|since| since.to_string());
                            // the place of a subject that is not read moves too
                            for (name, seen) in own.iter().filter(|(_, c)| c.filters.iter().any(|filter| !wanted.contains(filter))) {
                                seen.make_again(js, stream, name, on.first_of(&seen.filters), born.as_deref())?;
                                ask(&mut there, name)?;
                            }
                            renamed = Some(on);
                        }
                        // what had this name before is another unit
                        _ => names_before.clear(),
                    }
                    choice = choose(durable, wanted, &there, 0, None);
                }
            }
        }
        if !choice.make.is_empty() {
            // the stream first: what comes after it is still to be read
            let last_seq = js.stream_state(stream)?.last_seq;
            there = theirs()?;
            let mut from = None;
            if renamed.is_none() {
                // the further of what a version with state read and of what this
                // text read under another name, which it did since
                from = start()?;
                renamed = goes_on(js, stream, unit, durable, wanted, load)?.filter(|on| from.is_none_or(|from| from <= on.from));
                if there.is_empty() && renamed.is_none() && from.is_none() {
                    // another instance that took the former unit over made the
                    // consumers before it deleted that unit's
                    if !theirs()?.is_empty() {
                        refused = made_meanwhile();
                        continue;
                    }
                    new = Some(starts_at(js, stream, load.at)?);
                    from = new;
                }
            }
            // what came since the load is still to be read on a new subject,
            // until the unit has read it: a consumer that goes later was removed
            let since_load = !there.is_empty() && first;
            let end = if since_load { last_seq.min(starts_at(js, stream, load.at)?.saturating_sub(1)) } else { last_seq };
            choice = choose(durable, wanted, &there, end, from);
            if let Some(on) = &renamed {
                // a durable for all would read again what one subject had read further
                if there.is_empty() && !on.together() {
                    choice.read = wanted.iter().map(|subject| of_subject(durable, subject)).collect();
                    let own = |(name, subject): (&String, &String)| Make { name: name.clone(), subjects: vec![subject.clone()], from: None };
                    choice.make = choice.read.iter().zip(wanted).map(own).collect();
                }
                for make in &mut choice.make {
                    make.from = Some(on.first_of(&make.subjects));
                }
            }
        }
        there.values().for_each(|there| add_former(&mut names_before, unit, former(&there.config)));
        match &renamed {
            Some(on) => add_former(&mut names_before, unit, on.was.clone()),
            None => drop_left(js, stream, unit, durable, &mut names_before, load),
        }
        // the former ones say it before the new ones are there: a stop between
        // the two leaves none that a file which takes that name back would read
        // on from. What the bus refuses here is said below, where they stay.
        for (name, there) in renamed.iter().flat_map(|on| &on.consumers) {
            let _ = is_behind(js, stream, unit, name, there);
        }
        let before = listed(&names_before);
        let mut taken = false;
        for make in &choice.make {
            let mut metadata: Vec<(&str, &str)> = mark.map(|mark| ("vejas_text", mark)).into_iter().collect();
            if make.name != durable {
                metadata.push(("vejas_unit", unit));
            }
            metadata.extend(before.as_deref().map(|before| ("vejas_was", before)));
            metadata.extend(born.as_deref().map(|since| ("vejas_since", since)));
            if let Err(e) = js.create_new_consumer(stream, &make.name, &make.subjects, ack_wait, make.from, max_ack_pending, &metadata) {
                // a server that refuses one that is there has it; the next
                // turn finds it
                if js.consumer_info_if_any(stream, &make.name)?.is_none() {
                    return Err(e);
                }
                (refused, taken) = (e, true);
                break;
            }
            if make.name != durable {
                let from = make.from.unwrap_or(1);
                let subjects = make.subjects.join(", ");
                eprintln!("[vejas] {unit}: reads {subjects} through {}, a consumer of its own, from stream seq {from}", make.name);
            }
        }
        if taken {
            continue;
        }
        if let Some(on) = renamed {
            if !on.stays.is_empty() {
                left_to_another().insert(unit.to_string(), load.at);
            }
            took_over(js, stream, unit, on);
        }
        if let Some(from) = new {
            say_new(js, stream, unit, durable, wanted, from);
        }
        for name in &choice.read {
            let Some(there) = there.get(name) else { continue };
            // it is read for what it reads all the same
            if let Some(e) = filters_differ(durable, name, &there.filters, wanted) {
                return Err(e);
            }
            let says = [("vejas_text", mark), ("vejas_was", before.as_deref()), ("vejas_now", alone.then_some(""))];
            let says: Vec<(&str, &str)> = says.into_iter().filter_map(|(key, says)| Some((key, says?))).collect();
            if let Err(e) = tune(js, stream, name, &there.config, ack_wait, max_ack_pending, &says) {
                eprintln!("[vejas] {unit}: {name} keeps its ack wait and its pending limit: {e}");
            }
        }
        // the word goes from what the unit does not read any more too
        let kept = |(name, there): &(&String, &There)| alone && !choice.read.contains(name) && there.left_by().is_some();
        for (name, _) in there.iter().filter(kept) {
            if let Err(e) = change(js, stream, name, &|config| config["metadata"]["vejas_now"] = Value::from("")) {
                eprintln!("[vejas] {unit}: {name} still says which unit went on from it: {e}");
            }
        }
        if choice.read != [durable] {
            say_left(js, stream, unit, durable, wanted, &choice.read);
        }
        if first {
            for there in choice.read.iter().filter_map(|name| there.get(name)) {
                let Some((secs, count)) = there.set_back else { continue };
                eprintln!(
                    "[vejas] {unit}: the bus's clock was set back by {secs} s; the {count} message(s) it had in hand come again in about {} s. POST /units/start {{\"unit\": \"{unit}\", \"from\": {{\"seq\": {}}}}} runs them now",
                    secs + ack_wait.as_secs(),
                    there.floor + 1
                );
            }
        }
        placed().insert((unit.to_string(), wanted.to_vec()), load.at);
        let tied = !alone && own.values().any(|c| c.left_by().is_some());
        if first && (tied || names_before.keys().any(|name| is_given(name))) {
            two_units(js, stream, unit, durable, &choice.read.iter().chain(there.keys()).cloned().collect(), &names_before);
        }
        if first {
            let theirs = there.values().filter_map(|c| c.made).chain(born.and_then(|since| since.parse().ok())).min();
            let at = theirs.unwrap_or_else(|| this_second(js, stream).saturating_sub(1));
            made().insert(unit.to_string(), at);
        }
        was().insert(unit.to_string(), names_before);
        return Ok(choice.read);
    }
    Err(refused)
}

/// Why the consumer of a subject cannot be read: it reads something else.
fn filters_differ(durable: &str, name: &str, filters: &[String], wanted: &[String]) -> Option<String> {
    if name == durable {
        return None;
    }
    let its_own = matches!(filters, [one] if wanted.contains(one) && of_subject(durable, one) == name);
    (!its_own).then(|| format!("consumer {name} reads {filters:?}, not the subject its name gives: remove it, and it is made again"))
}

/// Change the config of the consumer `name`; a word of its metadata that says
/// "" goes. The server takes whole configs, so what another unit of this
/// process writes on it at the same moment would be lost: it is read and
/// written in one turn.
fn change(js: &JetStream, stream: &str, name: &str, with: &dyn Fn(&mut Value)) -> Result<(), String> {
    static TURN: Mutex<()> = Mutex::new(());
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut config = js.consumer_info(stream, name)?["config"].take();
    with(&mut config);
    if let Some(metadata) = config["metadata"].as_object_mut() {
        metadata.retain(|_, says| says != "");
    }
    js.update_consumer(stream, name, &config)
}

/// Give the consumer `name`, whose config was `config`, the ack wait, the
/// pending limit and what its metadata `says` ("": nothing), when it has
/// others. Its subjects stay.
fn tune(
    js: &JetStream,
    stream: &str,
    name: &str,
    config: &Value,
    ack_wait: Duration,
    max_ack_pending: Option<i64>,
    says: &[(&str, &str)],
) -> Result<(), String> {
    let wait = if ack_wait.is_zero() { SERVER_ACK_WAIT } else { ack_wait }.as_nanos() as u64;
    let pending = max_ack_pending.unwrap_or(SERVER_MAX_ACK_PENDING);
    let said = says.iter().all(|(key, says)| config["metadata"][*key].as_str().unwrap_or_default() == *says);
    if said && config["ack_wait"].as_u64() == Some(wait) && config["max_ack_pending"].as_i64() == Some(pending) {
        return Ok(());
    }
    change(js, stream, name, &|config| {
        config["ack_wait"] = Value::from(wait);
        for (key, says) in says {
            config["metadata"][*key] = Value::from(*says);
        }
        match max_ack_pending {
            Some(max) => config["max_ack_pending"] = Value::from(max),
            None => {
                if let Some(config) = config.as_object_mut() {
                    config.remove("max_ack_pending");
                }
            }
        }
    })
}

/// One message at a time across instances on the consumer `name`
/// (ADR-0040): its subjects stay.
pub fn one_at_a_time(js: &JetStream, stream: &str, name: &str, ack_wait: Duration) -> Result<(), String> {
    let info = js.consumer_info(stream, name)?;
    tune(js, stream, name, &info["config"], ack_wait, Some(1), &[])
}

/// Say once what `unit` does without the permission to ask for the `verb` of
/// the consumers.
fn say_refused(unit: &str, stream: &str, verb: &str, so: &str) {
    let mut said = SAID.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if said.insert(format!("{verb} {unit}")) {
        eprintln!(
            "[vejas] {unit}: the consumers of {stream} cannot be listed: {so} \
             (give the permission to publish to $JS.API.CONSUMER.{verb}.{stream})"
        );
    }
}

/// Say each place that is kept for a subject which this version does not
/// read, and that no instance reads (no pull waits on it and it is [`quiet`]):
/// the version that read it goes on from there.
fn say_left(js: &JetStream, stream: &str, unit: &str, durable: &str, wanted: &[String], read: &[String]) {
    // what cannot be listed is not said: nothing depends on it
    let Ok(Some(all)) = js.consumer_names(stream) else { return };
    for name in all.iter().filter(|name| (*name == durable || is_of_subject(durable, name)) && !read.contains(name)) {
        let Ok(Some(info)) = js.consumer_info_if_any(stream, name) else { continue };
        let there = There::of(&info);
        // the unit's own durable, when it is left, is left for all its subjects
        let not_read: Vec<&str> = there.filters.iter().filter(|f| name == durable || !wanted.contains(f)).map(String::as_str).collect();
        if not_read.is_empty() || !there.quiet {
            continue;
        }
        let left = match there.left {
            1 => "1 message".to_string(),
            count => format!("{count} messages"),
        };
        eprintln!(
            "[vejas] {unit}: its place on {} is kept ({left} after it): the version that read it goes on from there; \
             nats consumer rm {stream} {name} forgets it, once no instance runs that version",
            not_read.join(", ")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use serde_json::json;

    /// As `left`: nothing left, and no message was ever asked of it.
    const NEVER_ASKED: u64 = u64::MAX;

    fn there(of: &[(&str, &[&str], u64, u64)]) -> BTreeMap<String, There> {
        of.iter()
            .map(|(name, filters, floor, left)| {
                let filters = filters.iter().map(|f| f.to_string()).collect();
                let asked = *left != NEVER_ASKED;
                let left = if asked { *left } else { 0 };
                let of = There { filters, floor: *floor, given: 0, left, in_hand: 0, pulled: false, quiet: true, asked, made: None, set_back: None, config: Value::Null };
                (name.to_string(), of)
            })
            .collect()
    }

    fn texts(all: &[&str]) -> Vec<String> {
        all.iter().map(|s| s.to_string()).collect()
    }

    fn make(name: &str, subject: &str, from: Option<u64>) -> Make {
        Make { name: name.into(), subjects: subject.split(' ').map(str::to_string).collect(), from }
    }

    #[test]
    fn a_subjects_durable_is_named_after_the_unit_and_the_subject() {
        // pinned: another name is another place in the stream
        assert_eq!(of_subject("flow_orders", "vx.a"), "flow-orders-b3011a2e0b62");
        assert_eq!(of_subject("connector_http_out", "vx.a"), "connector-http_out-b3011a2e0b62");
        assert!(is_of_subject("flow_orders", &of_subject("flow_orders", "vx.b")));
        for other in ["flow_orders", "flow-orders-x-b3011a2e0b62", "flow-orders-41-9f3a2c1b0e7d6a54", "flow-orders-B3011A2E0B62"] {
            assert!(!is_of_subject("flow_orders", other), "{other}");
        }
    }

    #[test]
    fn a_consumer_was_asked_once_it_has_delivered_or_has_a_pull() {
        // as nats-server 2.10.24 describes them
        let info = |start: u64, delivered: (u64, u64), waiting: u64| {
            let policy = if start == 0 { "all" } else { "by_start_sequence" };
            json!({"config": {"deliver_policy": policy, "opt_start_seq": start}, "num_waiting": waiting,
                   "delivered": {"consumer_seq": delivered.0, "stream_seq": delivered.1}, "ack_floor": {"stream_seq": 0}})
        };
        for (what, info, asked) in [
            ("just made, from the beginning", info(0, (0, 0), 0), false),
            ("just made, from a sequence", info(3, (0, 2), 0), false),
            ("after an empty pull", info(0, (0, 3), 0), true),
            ("after an empty pull, from a sequence", info(3, (0, 3), 0), true),
            ("a pull waits", info(0, (0, 0), 1), true),
            ("it delivered", info(0, (1, 1), 0), true),
        ] {
            assert_eq!(There::of(&info).asked, asked, "{what}");
        }
    }

    /// What nats-server 2.10.24 answered for a durable of a quiet subject,
    /// made seconds before and pulled on once: on one server, and on three.
    const ONE_SERVER: &str = r#"{"created": "2026-12-25T01:26:25.332200442Z", "ts": "2026-12-25T01:26:29.52555969Z",
        "config": {"deliver_policy": "all"}, "delivered": {"consumer_seq": 0, "stream_seq": 3},
        "ack_floor": {"consumer_seq": 0, "stream_seq": 0}, "num_waiting": 0, "num_pending": 0}"#;
    const THREE_SERVERS: &str = r#"{"created": "2026-12-25T01:26:32.386872825Z", "ts": "2026-12-25T01:26:37.523687065Z",
        "config": {"deliver_policy": "all"}, "delivered": {"consumer_seq": 0, "stream_seq": 0},
        "ack_floor": {"consumer_seq": 0, "stream_seq": 0}, "num_waiting": 0, "num_pending": 0}"#;

    #[test]
    fn a_consumer_made_a_while_ago_was_asked_and_stands_where_it_was_made() {
        let answer = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        assert!(There::of(&answer(ONE_SERVER)).asked);
        let mut three = answer(THREE_SERVERS);
        assert!(!There::of(&three).asked, "made 5 s before the answer");
        three["ts"] = json!("2026-12-25T01:27:02.4Z");
        assert!(There::of(&three).asked, "30 s after it was made");
        three["config"] = json!({"deliver_policy": "by_start_sequence", "opt_start_seq": 3});
        assert_eq!(There::of(&three).floor, 2, "made at 3, nothing delivered");
    }

    #[test]
    fn a_message_in_hand_dated_ahead_of_the_bus_by_more_than_the_ack_wait_is_said() {
        let info = |last_active: &str, in_hand: u64| {
            json!({"ts": "2026-12-25T01:30:00Z", "num_ack_pending": in_hand, "config": {"ack_wait": 30_000_000_000u64},
                   "delivered": {"last_active": last_active}})
        };
        assert_eq!(set_back(&info("2026-12-25T01:30:50Z", 2)), Some((50, 2)));
        assert_eq!(set_back(&info("2026-12-25T01:30:50Z", 0)), None, "nothing in hand");
        assert_eq!(set_back(&info("2026-12-25T01:30:30Z", 2)), None, "within the ack wait");
        assert_eq!(set_back(&info("2026-12-25T01:29:00Z", 2)), None, "not ahead");
        let nothing = json!({"ts": "2026-12-25T01:30:00Z", "num_ack_pending": 1, "config": {"ack_wait": 1}, "delivered": {}});
        assert_eq!(set_back(&nothing), None, "no date");
    }

    #[test]
    fn a_consumer_is_quiet_a_minute_after_its_last_delivery_and_ack() {
        let info = |delivered: &str, acked: &str| {
            json!({"ts": "2026-12-25T01:30:00Z", "delivered": {"last_active": delivered}, "ack_floor": {"last_active": acked}})
        };
        let (long_ago, lately) = ("2026-12-25T01:29:00Z", "2026-12-25T01:29:30.5Z");
        assert!(quiet(&info(long_ago, long_ago)));
        assert!(!quiet(&info(lately, long_ago)));
        assert!(!quiet(&info(long_ago, lately)));
        assert!(quiet(&json!({"ts": "2026-12-25T01:30:00Z", "delivered": {}, "ack_floor": {}})), "it never delivered");
    }

    #[test]
    fn a_unit_reads_what_is_there_and_makes_what_is_not() {
        let (d, a, b) = ("flow_u", of_subject("flow_u", "vx.a"), of_subject("flow_u", "vx.b"));
        let (a, b) = (a.as_str(), b.as_str());
        let c = of_subject(d, "vx.c");
        let c = c.as_str();
        let z = of_subject(d, "vx.z");
        let z = z.as_str();
        let (w, x) = (of_subject(d, "vx.in.*"), of_subject(d, "vx.in.a"));
        let (w, x) = (w.as_str(), x.as_str());
        let (e, g) = (of_subject(d, "vx.b.*"), of_subject(d, "vx.>"));
        let (e, g) = (e.as_str(), g.as_str());
        // (there, wanted, start) -> (read, made); the stream ends at 90
        type Row<'a> = (&'a str, Vec<(&'a str, &'a [&'a str], u64, u64)>, &'a [&'a str], Option<u64>, Vec<&'a str>, Vec<Make>);
        let rows: Vec<Row> = vec![
            ("a new unit reads from the beginning", vec![], &["vx.a"], None, vec![d], vec![make(d, "vx.a", None)]),
            ("a new unit of two subjects reads them through one", vec![], &["vx.a", "vx.b"], None, vec![d], vec![make(d, "vx.a vx.b", None)]),
            ("the same after a version with state", vec![], &["vx.a", "vx.b"], Some(40), vec![d], vec![make(d, "vx.a vx.b", Some(40))]),
            ("a unit that reads nothing makes none", vec![], &[], None, vec![], vec![]),
            ("after what a version with state read", vec![], &["vx.a"], Some(40), vec![d], vec![make(d, "vx.a", Some(40))]),
            ("its durable, as it is", vec![(d, &["vx.a"], 3, 9)], &["vx.a"], None, vec![d], vec![]),
            ("its durable of several subjects", vec![(d, &["vx.a", "vx.b"], 3, 9)], &["vx.a", "vx.b"], None, vec![d], vec![]),
            (
                "one subject more",
                vec![(d, &["vx.a"], 30, 9)],
                &["vx.a", "vx.b"],
                None,
                vec![d, b],
                vec![make(b, "vx.b", Some(31))],
            ),
            ("another subject, the old one caught up", vec![(d, &["vx.a"], 3, 0)], &["vx.b"], None, vec![b], vec![make(b, "vx.b", Some(91))]),
            (
                "the furthest floor when all have some left",
                vec![(d, &["vx.a"], 30, 9), (a, &["vx.a"], 50, 1)],
                &["vx.b"],
                None,
                vec![b],
                vec![make(b, "vx.b", Some(51))],
            ),
            ("no earlier than a rule's snapshot", vec![(d, &["vx.a"], 3, 9)], &["vx.b"], Some(60), vec![b], vec![make(b, "vx.b", Some(60))]),
            ("a durable that reads more is left", vec![(d, &["vx.a", "vx.b"], 3, 9)], &["vx.a"], None, vec![a], vec![make(a, "vx.a", Some(4))]),
            (
                "a neighbour that is caught up says nothing of a subject another consumer reads",
                vec![(d, &["vx.a", "vx.b"], 3, 9), (c, &["vx.c"], 80, 0)],
                &["vx.a"],
                None,
                vec![a],
                vec![make(a, "vx.a", Some(4))],
            ),
            (
                "a neighbour with some left says nothing of it either",
                vec![(d, &["vx.a", "vx.b"], 3, 9), (c, &["vx.c"], 80, 1)],
                &["vx.a"],
                None,
                vec![a],
                vec![make(a, "vx.a", Some(4))],
            ),
            (
                "a subject that none reads goes by all of them",
                vec![(d, &["vx.a", "vx.b"], 3, 9), (c, &["vx.c"], 80, 0)],
                &["vx.z"],
                None,
                vec![z],
                vec![make(z, "vx.z", Some(91))],
            ),
            (
                "a durable just made says nothing of where the unit stands",
                vec![(d, &["vx.a"], 0, NEVER_ASKED)],
                &["vx.a", "vx.b"],
                None,
                vec![d, b],
                vec![make(b, "vx.b", Some(1))],
            ),
            (
                "once asked, nothing left is the stream's end",
                vec![(d, &["vx.a"], 0, 0)],
                &["vx.a", "vx.b"],
                None,
                vec![d, b],
                vec![make(b, "vx.b", Some(91))],
            ),
            ("the subject's durable is there", vec![(d, &["vx.a"], 3, 9), (b, &["vx.b"], 7, 9)], &["vx.b"], None, vec![b], vec![]),
            ("back to the first subject", vec![(d, &["vx.a"], 3, 9), (b, &["vx.b"], 7, 9)], &["vx.a"], None, vec![d], vec![]),
            ("its durable removed by hand", vec![(b, &["vx.b"], 7, 9)], &["vx.a", "vx.b"], None, vec![a, b], vec![make(a, "vx.a", Some(8))]),
            (
                "widened: from where the narrower one stands",
                vec![(d, &["vx.in.a"], 3, 9)],
                &["vx.in.*"],
                None,
                vec![w],
                vec![make(w, "vx.in.*", Some(4))],
            ),
            (
                "widened, with an idle one beside",
                vec![(d, &["vx.old"], 80, 0), (x, &["vx.in.a"], 3, 9)],
                &["vx.in.*"],
                None,
                vec![w],
                vec![make(w, "vx.in.*", Some(4))],
            ),
            (
                "narrowed, with an idle one beside",
                vec![(d, &["vx.old"], 80, 0), (w, &["vx.in.*"], 3, 9)],
                &["vx.in.a"],
                None,
                vec![x],
                vec![make(x, "vx.in.a", Some(4))],
            ),
            (
                "widened over two: the lowest part",
                vec![(d, &["vx.in.a"], 30, 9), (b, &["vx.in.b"], 70, 9)],
                &["vx.in.*"],
                None,
                vec![w],
                vec![make(w, "vx.in.*", Some(31))],
            ),
            (
                "widened over two, one read to the end",
                vec![(d, &["vx.in.a"], 30, 9), (b, &["vx.in.b"], 70, 0)],
                &["vx.in.*"],
                None,
                vec![w],
                vec![make(w, "vx.in.*", Some(31))],
            ),
            (
                "two wildcards that cross",
                vec![(d, &["vx.old"], 80, 0), (a, &["vx.*.a"], 30, 9)],
                &["vx.b.*"],
                None,
                vec![e],
                vec![make(e, "vx.b.*", Some(31))],
            ),
            (
                "all of the root",
                vec![(d, &["vx.a"], 30, 9), (b, &["vx.b"], 70, 0)],
                &["vx.>"],
                None,
                vec![g],
                vec![make(g, "vx.>", Some(31))],
            ),
            (
                "read directly and by a wildcard: the furthest",
                vec![(d, &["vx.in.a", "vx.z"], 30, 9), (w, &["vx.in.*"], 70, 9)],
                &["vx.in.a"],
                None,
                vec![x],
                vec![make(x, "vx.in.a", Some(71))],
            ),
        ];
        for (what, on_the_bus, wanted, start, read, made) in rows {
            let choice = choose(d, &texts(wanted), &there(&on_the_bus), 90, start);
            assert_eq!(choice, Choice { read: texts(&read), make: made }, "{what}");
        }
    }

    #[test]
    fn a_durable_of_several_subjects_that_was_passed_and_is_not_read_is_read_no_more() {
        let d = "flow_u";
        let (a, b) = (of_subject(d, "vx.a"), of_subject(d, "vx.b"));
        let (a, b) = (a.as_str(), b.as_str());
        let both: &[&str] = &["vx.a", "vx.b"];
        let own = (d, both, 100, 9);
        let ahead = (a, &both[..1], 500, 9);
        let switched = || (vec![a, b], vec![make(b, "vx.b", Some(101))]);
        let kept = || (vec![d], vec![]);
        type Row<'a> = (&'a str, Vec<(&'a str, &'a [&'a str], u64, u64)>, bool, (Vec<&'a str>, Vec<Make>));
        let rows: Vec<Row> = vec![
            ("another read a subject further", vec![own, ahead], true, switched()),
            ("an instance reads it", vec![own, ahead], false, kept()),
            ("as far is not further", vec![own, (a, &both[..1], 100, 9)], true, kept()),
            ("nor is less far", vec![own, (a, &both[..1], 50, 9)], true, kept()),
            ("both at the end", vec![(d, both, 100, 0), (a, &both[..1], 500, 0)], true, kept()),
            ("it is at the end", vec![(d, both, 100, 0), ahead], true, kept()),
            ("another at the end, it is not", vec![own, (a, &both[..1], 100, 0)], true, switched()),
            ("a consumer just made read nothing", vec![own, (a, &both[..1], 0, NEVER_ASKED)], true, kept()),
            ("once it was left", vec![own, ahead, (b, &both[1..], 100, 9)], true, (vec![a, b], vec![])),
        ];
        for (what, on_the_bus, quiet, (read, made)) in rows {
            let mut there = there(&on_the_bus);
            there.get_mut(d).unwrap().quiet = quiet;
            let choice = choose(d, &texts(both), &there, 600, None);
            assert_eq!(choice, Choice { read: texts(&read), make: made }, "{what}");
        }
        let one = there(&[(d, &both[..1], 100, 9), (a, &both[..1], 500, 9)]);
        let as_one = Choice { read: texts(&[d, b]), make: vec![make(b, "vx.b", Some(501))] };
        assert_eq!(choose(d, &texts(both), &one, 600, None), as_one, "a durable of one subject");
        let wide = there(&[(d, &["vx.*", "vy"], 100, 9), (a, &["vx.a"], 500, 9)]);
        let as_wide = Choice { read: texts(&[d]), make: vec![] };
        assert_eq!(choose(d, &texts(&["vx.*", "vy"]), &wide, 600, None), as_wide, "a part of a wildcard was read further");
    }

    #[test]
    fn a_unit_is_known_by_its_text_without_comments_and_blank_lines() {
        let text = |source: &str| Load::of(Instant::now(), source).text;
        let flow = "source \"vx.a\"\nemit(\"vx.b\", event)\n";
        assert_eq!(text(flow), text("# renamed\n\nsource \"vx.a\"  \n  # why\nemit(\"vx.b\", event)"));
        assert_ne!(text(flow), text("source \"vx.a\"\nemit(\"vx.c\", event)\n"));
        assert_eq!(Load::of(Instant::now(), flow).mark("flow:a"), Some(format!("{} flow:a", text(flow))));
        assert_eq!(Load::now().mark("flow:a"), None);
    }

    /// The live tests that say which units are given, one at a time.
    static ONE_INSTANCE: Mutex<()> = Mutex::new(());

    /// A consumer as the bus describes it, of this metadata alone.
    fn says(metadata: Value) -> Value {
        json!({"config": {"metadata": metadata}})
    }

    #[test]
    fn a_rule_has_the_names_that_the_consumers_at_its_place_say_and_name() {
        let of = |names: &[(&str, u64)]| names.iter().map(|(name, until)| (name.to_string(), Some(*until))).collect::<Former>();
        let former = says(json!({"vejas_unit": "detect:a", "vejas_since": "10", "vejas_was": r#"{"detect:z":20}"#}));
        let own = says(json!({"vejas_unit": "detect:b", "vejas_since": "40", "vejas_was": r#"{"detect:a":30,"detect:b":5}"#}));
        let stateless = says(json!({"vejas_text": "0123 detect:c", "vejas_since": "35"}));
        let found = |had: Former, there: &[&Value]| names_of("detect:b", had, there, &mut || 100);
        // it took over now: the former unit had the name until then
        assert_eq!(found(Former::new(), &[&former]), (of(&[("detect:a", 100), ("detect:z", 20)]), 99));
        // a second that is said stays, and since when the rule has its own
        assert_eq!(found(Former::new(), &[&former, &own]), (of(&[("detect:a", 30), ("detect:z", 20)]), 40));
        assert_eq!(found(of(&[("detect:a", 50)]), &[&former]).0, of(&[("detect:a", 50), ("detect:z", 20)]));
        assert_eq!(found(Former::new(), &[&stateless]), (of(&[("detect:c", 100)]), 99));
        // what 0.8.0 made says nothing: it is the rule's own
        let bare = says(json!({}));
        assert_eq!(found(Former::new(), &[&bare]), (Former::new(), 99));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_rule_says_the_names_that_its_unit_had() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let [a, b] = ["detect:ruled_a", "detect:ruled_b"];
        let given = |units: &[&str]| units_given(units.iter().map(|unit| unit.to_string()).collect());
        let before = Some((this_second(&js, "T") - 100) as i64 * 1_000_000_000);
        given(&[b]);
        let there = says(json!({"vejas_unit": a}));
        let said = names_at(&js, "T", b, &[&there]);
        assert_eq!(now_called(a, before).as_deref(), Some(b));
        // a new rule under the former name: there since now, and no other was
        given(&[a, b]);
        assert_eq!(now_called(a, before).as_deref(), Some(b), "it did not start yet");
        names_at(&js, "T", a, &[]);
        let later = Some((this_second(&js, "T") + 1) as i64 * 1_000_000_000);
        assert_eq!((now_called(a, before).as_deref(), now_called(a, later)), (Some(b), None));
        // also where the renamed one took over some seconds after the new one came
        given(&["detect:ruled_c", "detect:ruled_d"]);
        names_at(&js, "T", "detect:ruled_c", &[]);
        let between = Some(this_second(&js, "T") as i64 * 1_000_000_000);
        std::thread::sleep(Duration::from_millis(2100));
        names_at(&js, "T", "detect:ruled_d", &[&says(json!({"vejas_unit": "detect:ruled_c"}))]);
        assert_eq!(now_called("detect:ruled_c", between), None);
        // the consumer of the renamed rule says it all to another process
        let mut metadata = vec![("vejas_unit", b)];
        metadata.extend(said.iter().map(|(key, says)| (*key, says.as_str())));
        js.create_new_consumer("T", "detect_ruled", &texts(&["t.a"]), Duration::ZERO, None, None, &metadata).unwrap();
        given(&[]);
        given(&[b]);
        assert_eq!(now_called(a, before), None);
        learn_names(&js, "T").unwrap();
        assert_eq!(now_called(a, before).as_deref(), Some(b));
        // and at its next start, when the former consumer is gone
        std::thread::sleep(Duration::from_millis(1100));
        let own = js.consumer_info("T", "detect_ruled").unwrap();
        assert_eq!(names_at(&js, "T", b, &[&own]), said);
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_is_found_by_those_that_carry_its_text() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let start = Load::of(Instant::now(), "source t.a");
        let older = Load::of(Instant::now(), "source t.old");
        let of_old = of_subject("flow_was", "t.old");
        let make = |name: &str, subject: &str, metadata: &[(&str, &str)]| {
            js.create_new_consumer("T", name, &texts(&[subject]), Duration::ZERO, None, None, metadata).unwrap();
        };
        // what a unit left whose subject was changed, and one that had a state
        make("flow_was", "t.old", &[("vejas_text", &older.mark("flow:was").unwrap())]);
        make(&of_old, "t.gone", &[("vejas_unit", "flow:was")]);
        make(&of_subject("flow_was", "t.a"), "t.a", &[("vejas_text", &start.mark("flow:was").unwrap()), ("vejas_unit", "flow:was")]);
        (0..3).for_each(|_| js.publish("t.a", "x".to_string()).map(|_| ()).unwrap());
        units_given(BTreeSet::from(["flow:is".to_string()]));
        let is = shared(&js, "T", "flow:is", "flow_is", &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(None), &start).unwrap();
        assert_eq!(js.consumer_info("T", &is[0]).unwrap()["num_pending"], json!(3));
        let left = |name: &str| js.consumer_info_if_any("T", name).unwrap().is_some();
        // the whole past of the former unit goes: nothing says it is a place
        assert!(!left(&of_subject("flow_was", "t.a")) && !left("flow_was") && !left(&of_old));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_new_subject_reads_what_came_since_the_load() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |subject: &str| js.publish(subject, "x".to_string()).map(|_| ()).unwrap();
        let reads = |unit: &str, subjects: &[&str], load: &Load| {
            units_given(BTreeSet::from([unit.to_string()]));
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(subjects), Duration::ZERO, None, &|| Ok(None), load).unwrap()
        };
        let waits = |name: &str| js.consumer_info("T", name).unwrap()["num_pending"].as_u64().unwrap();
        let take = |name: &str| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(10, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        reads("flow:n", &["t.a"], &Load::now());
        publish("t.a");
        take("flow_n");
        publish("t.b");
        std::thread::sleep(Duration::from_millis(100));
        let loaded = Load::of(Instant::now(), "source t.a\nsource t.b");
        std::thread::sleep(Duration::from_millis(100));
        publish("t.b");
        let both = reads("flow:n", &["t.a", "t.b"], &loaded);
        assert_eq!(waits(&both[1]), 1, "what came since the load, and nothing older");
        // removed by hand, it is made again at the stream's end
        js.delete_consumer("T", &both[1]).unwrap();
        assert_eq!(reads("flow:n", &["t.a", "t.b"], &loaded), both);
        assert_eq!(waits(&both[1]), 0);
        publish("t.b");
        // subjects that stand apart are taken over each at its own place
        (0..3).for_each(|_| publish("t.a"));
        take("flow_n");
        publish("t.a");
        let renamed = reads("flow:m", &["t.a", "t.b"], &Load::of(Instant::now(), "source t.a\nsource t.b"));
        assert_eq!(renamed, [of_subject("flow_m", "t.a"), of_subject("flow_m", "t.b")]);
        assert_eq!((waits(&renamed[0]), waits(&renamed[1])), (1, 1));
    }

    struct Untraced;
    impl bus::TraceContext for Untraced {
        fn traceparent(&self) -> String {
            String::new()
        }
        fn tracestate(&self) -> Option<&str> {
            None
        }
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_says_its_former_names() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let reads = |unit: &str, subjects: &[&str], source: &str| {
            units_given(BTreeSet::from([unit.to_string()]));
            let load = Load::of(Instant::now(), source);
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(subjects), Duration::ZERO, None, &|| Ok(None), &load).unwrap()
        };
        let says = |name: &str| former(&js.consumer_info("T", name).unwrap()["config"]).into_keys().collect::<Vec<_>>();
        reads("flow:v1", &["t.a"], "source t.a");
        reads("flow:v2", &["t.a"], "source t.a");
        reads("flow:v3", &["t.a"], "source t.a");
        assert_eq!(says("flow_v3"), texts(&["flow:v1", "flow:v2"]));
        // an edit that adds a subject, and a start from the first message
        let both = reads("flow:v3", &["t.a", "t.b"], "source t.a\nsource t.b");
        assert_eq!(says(&both[1]), texts(&["flow:v1", "flow:v2"]));
        let theirs: Vec<Value> = both.iter().map(|name| js.consumer_info("T", name).unwrap()).collect();
        start_again(&js, "T", "flow:v3", "flow_v3", &theirs, None).unwrap();
        assert_eq!(says("flow_v3"), texts(&["flow:v1", "flow:v2"]));
        // the replay of a letter of a former name is its own
        js.publish_replay("t.a", "event", &Untraced, "flow:v1", Some(1)).unwrap();
        let replay = js.pull_durable("T", "flow_v3", None).unwrap().round_within(1, Duration::from_secs(1)).unwrap().next().unwrap();
        assert!(!replay.replay_elsewhere("flow:v3") && replay.replay_elsewhere("flow:other"));
        assert_eq!(now_called("flow:v1", None).as_deref(), Some("flow:v3"));
        // given back its first name
        reads("flow:v1", &["t.a", "t.b"], "source t.a\nsource t.b");
        assert_eq!(says("flow_v1"), texts(&["flow:v2", "flow:v3"]));
        // a new unit under a former name has what is stored since it is there
        std::thread::sleep(Duration::from_millis(1100));
        units_given(BTreeSet::from(["flow:v1".to_string(), "flow:v3".to_string()]));
        let load = Load::of(Instant::now(), "source t.a\nanother");
        shared(&js, "T", "flow:v3", "flow_v3", &["t.a".into()], Duration::ZERO, None, &|| Ok(None), &load).unwrap();
        js.publish_replay("t.a", "event", &Untraced, "flow:v3", Some(1)).unwrap();
        let since = js.pull_durable("T", "flow_v3", None).unwrap().round_within(1, Duration::from_secs(1)).unwrap().next().unwrap();
        // also once it is started again, with another subject since
        std::thread::sleep(Duration::from_millis(1100));
        for _ in 0..2 {
            let load = Load { at: Instant::now(), text: load.text.clone() };
            shared(&js, "T", "flow:v3", "flow_v3", &["t.a".into(), "t.b".into()], Duration::ZERO, None, &|| Ok(None), &load).unwrap();
        }
        for (replay, its) in [(&replay, "flow:v1"), (&since, "flow:v3")] {
            let elsewhere = ["flow:v1", "flow:v3"].map(|unit| replay.replay_elsewhere(unit));
            assert_eq!(elsewhere, ["flow:v1", "flow:v3"].map(|unit| unit != its), "{its}");
        }
    }

    #[test]
    fn a_former_name_is_of_the_unit_that_had_it_then() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        units_given(BTreeSet::from(["flow:n1", "flow:n2"].map(String::from)));
        let had = |unit: &str, until| was().insert(unit.into(), Former::from([("flow:n".to_string(), until)]));
        let of = |secs: i64| now_called("flow:n", Some(secs * 1_000_000_000));
        had("flow:n1", Some(100));
        had("flow:n2", Some(200));
        assert_eq!((of(90).as_deref(), of(150).as_deref()), (Some("flow:n1"), Some("flow:n2")));
        assert_eq!(of(250), None, "it was another unit's since");
        had("flow:n2", None);
        assert_eq!(of(250).as_deref(), Some("flow:n2"), "an instance may still run that name");
        // a file gives that name again: its unit has what is stored since its
        // consumers were made
        let all = || BTreeSet::from(["flow:n", "flow:n1", "flow:n2"].map(String::from));
        units_given(all());
        assert_eq!((of(90).as_deref(), of(170).as_deref()), (Some("flow:n1"), Some("flow:n2")), "it did not start yet");
        made().insert("flow:n".to_string(), 160);
        assert_eq!((of(90).as_deref(), of(150).as_deref(), of(160)), (Some("flow:n1"), Some("flow:n2"), None));
        assert_eq!(now_called("flow:n", None), None);
        // what a unit was goes with its file
        units_given(BTreeSet::from(["flow:n1".to_string()]));
        assert_eq!(of(150), None);
        units_given(all());
        assert_eq!((of(90).as_deref(), of(170)), (Some("flow:n1"), None));
        had("flow:n2", None);
        assert_eq!(of(170).as_deref(), Some("flow:n2"), "another unit under that name did not start yet");
    }

    #[test]
    #[ignore]
    fn consumer_of_a_unit_renamed_back_goes_on_where_the_other_name_stopped() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |subject: &str, count: usize| (0..count).for_each(|_| js.publish(subject, "x".to_string()).map(|_| ()).unwrap());
        let reads = |unit: &str, subject: &str| {
            units_given(BTreeSet::from([unit.to_string()]));
            let load = Load::of(Instant::now(), subject);
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(&[subject]), Duration::ZERO, None, &|| Ok(None), &load).unwrap().remove(0)
        };
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        // whether something comes on the subject that the unit read first
        for (unit, other, busy) in [("flow:a", "flow:b", false), ("flow:c", "flow:d", true)] {
            let (first, second) = (format!("t.{unit}.1"), format!("t.{unit}.2"));
            let own = reads(unit, &first);
            publish(&first, 1);
            take(&own, 1);
            let of_second = reads(unit, &second);
            publish(&second, 3);
            take(&of_second, 3);
            publish(&first, usize::from(busy));
            // renamed, and back with messages that nobody read
            let renamed = reads(other, &second);
            publish(&second, 5);
            take(&renamed, 3);
            std::thread::sleep(Duration::from_millis(100));
            let there = |name: &str| js.consumer_info_if_any("T", name).unwrap().is_some();
            assert!(!there(&own) && !there(&of_second), "nothing is left under the first name");
            let back = reads(unit, &second);
            assert_eq!(js.consumer_info("T", &back).unwrap()["num_pending"], json!(2), "busy: {busy}");
            assert!(!there(&renamed));
        }
    }

    #[test]
    #[ignore]
    fn consumer_of_each_subject_says_whose_place_it_is() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |subject: &str, count: usize| (0..count).for_each(|_| js.publish(subject, "x".to_string()).map(|_| ()).unwrap());
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        let place = |unit: &str, subject: &str, load: &Load| -> String {
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(&[subject]), Duration::ZERO, None, &|| Ok(None), load).unwrap().remove(0)
        };
        let reads = |unit: &str, subject: &str, text: &str| place(unit, subject, &Load::of(Instant::now(), text));
        let given = |units: &[String]| units_given(units.iter().cloned().collect());
        let waits = |name: &str| js.consumer_info("T", name).unwrap()["num_pending"].as_u64().unwrap();
        let there = |name: &str| js.consumer_info_if_any("T", name).unwrap().is_some();
        let made = |name: &str| There::of(&js.consumer_info("T", name).unwrap()).made;
        let left_by = |name: &str| There::of(&js.consumer_info("T", name).unwrap()).left_by().map(|(unit, _)| unit.to_string());
        // each unit read another subject first, and is renamed while another
        // instance reads its first name
        let rows = ["tied", "past", "part", "since", "over", "text"];
        let (first, next) = (rows.map(|row| format!("flow:{row}")), rows.map(|row| format!("flow:{row}_next")));
        let (older, last) = (rows.map(|row| format!("t.{row}.older")), rows.map(|row| format!("t.{row}.last")));
        given(&first);
        let read_first = |(unit, subject): (&String, &String)| {
            let name = reads(unit, subject, "older");
            publish(subject, 1);
            take(&name, 1);
            name
        };
        let older = first.iter().zip(&older).map(read_first).collect::<Vec<_>>();
        let last_of = first.iter().zip(&last).map(|(unit, subject)| reads(unit, subject, unit)).collect::<Vec<_>>();
        let born = made(&older[3]);
        std::thread::sleep(Duration::from_millis(1100));
        // a third one runs the older text of two of them, of the last it alone
        let until = |row: usize| was()[&next[row]][&first[row]];
        while_another_reads(&js, &last_of[..5].iter().chain(&older[4..]).map(String::as_str).collect::<Vec<_>>(), || {
            given(&next);
            next.iter().zip(&first).zip(&last).for_each(|((next, first), subject)| assert_eq!(reads(next, subject, first), next.replace(':', "_")));
        });
        for (row, name) in older.iter().enumerate().chain(last_of[..5].iter().enumerate()) {
            assert_eq!(left_by(name).as_ref(), Some(&next[row]), "{name} says who went on");
        }
        assert!(!there(&last_of[5]), "nobody read it");
        // then it runs the older text of the other alone too
        while_another_reads(&js, &[&older[4]], || drop(reads(&next[4], &last[4], &first[4])));
        assert!(!there(&last_of[4]) && there(&older[4]));
        assert_eq!([until(4), until(5)], [None, None], "the first names are still run");
        // files give both names, and the first one was read since
        publish(&last[0], 1);
        take(&last_of[0], 1);
        given(&[first[0].clone(), next[0].clone()]);
        let own = reads(&first[0], "t.tied.own", "another");
        assert_eq!([&older[0], &last_of[0], &own].map(|name| left_by(name)), [None, None, None], "two units");
        publish("t.tied.own", 2);
        publish("t.tied.later", 1);
        take(&next[0].replace(':', "_"), 1);
        given(&[first[0].clone()]);
        assert_eq!(waits(&reads(&first[0], "t.tied.own", "another")), 2, "its own place");
        // or nobody read it: all that is there is the other unit's past
        publish("t.past.older", 3);
        std::thread::sleep(Duration::from_millis(200));
        given(&[first[1].clone(), next[1].clone()]);
        assert_eq!(reads(&first[1], "t.past.own", "another"), older[1], "made for the new file");
        assert!(waits(&older[1]) == 0 && !there(&last_of[1]));
        assert_eq!(waits(&reads(&first[1], "t.past.older", "another")), 0, "it is new");
        // the first name again, for more: what comes from the load on is read
        publish(&last[2], 3);
        take(&next[2].replace(':', "_"), 3);
        given(&[first[2].clone()]);
        let load = Load::of(Instant::now(), "edited");
        std::thread::sleep(Duration::from_millis(50));
        publish("t.part.more", 2);
        assert_eq!(waits(&place(&first[2], "t.part.*", &load)), 2);
        // all the instances run the new files: a new file under the first
        // name is new, whatever was read under it until then
        publish("t.over.older", 1);
        take(&older[4], 1);
        reads(&next[4], &last[4], &first[4]);
        assert!(until(4).is_some() && left_by(&older[4]).as_ref() == Some(&next[4]));
        publish("t.over.older", 2);
        std::thread::sleep(Duration::from_millis(200));
        given(&[first[4].clone(), next[4].clone()]);
        assert_eq!(waits(&reads(&first[4], "t.over.older", "another")), 0);
        // a place that is made again is as old as the unit
        publish(&last[3], 1);
        take(&next[3].replace(':', "_"), 1);
        given(&[first[3].clone()]);
        reads(&first[3], &last[3], "edited");
        assert!(born.is_some() && [&older[3], &last_of[3]].iter().all(|name| made(name) == born));
        let info = js.consumer_info("T", &last_of[3]).unwrap();
        start_again(&js, "T", &first[3], &first[3].replace(':', "_"), &[info], None).unwrap();
        assert_eq!(made(&first[3].replace(':', "_")), born);
    }

    /// Do `what` while another instance reads the consumers of `units`: two
    /// readers each, so that a request waits on the bus at any moment.
    fn while_another_reads(js: &JetStream, units: &[&str], what: impl FnOnce()) {
        let over = &std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            for (unit, late) in units.iter().flat_map(|unit| [(unit, 0), (unit, 250)]) {
                scope.spawn(move || {
                    let puller = js.pull_durable("T", &unit.replace(':', "_"), None).unwrap();
                    std::thread::sleep(Duration::from_millis(late));
                    while !over.load(std::sync::atomic::Ordering::SeqCst) {
                        puller.round().unwrap().for_each(|message| message.ack().unwrap());
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(500));
            what();
            over.store(true, std::sync::atomic::Ordering::SeqCst);
        });
    }

    #[test]
    #[ignore]
    fn consumer_left_to_another_instance_is_followed_by_who_has_its_name_next() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let rows = ["back", "reused", "canary", "runs", "reverted", "copied", "asked", "kept"];
        let publish = |count: usize| rows.iter().for_each(|row| (0..count).for_each(|_| js.publish(&format!("t.{row}"), "x".to_string()).map(|_| ()).unwrap()));
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        // each unit loaded with a text of its row, all at once: what waits for each
        let reads = |units: &[(&str, &str)]| -> Vec<u64> {
            let one = |unit: String, row: String, more: &str| {
                let load = Load::of(Instant::now(), &format!("source t.{row}{more}"));
                let read = shared(&js, "T", &unit, &unit.replace(':', "_"), &[format!("t.{row}")], Duration::ZERO, None, &|| Ok(None), &load);
                js.consumer_info("T", &read.unwrap()[0]).unwrap()["num_pending"].as_u64().unwrap()
            };
            let row = |unit: &str| unit.trim_start_matches("flow:").split('_').next().unwrap().to_string();
            std::thread::scope(|scope| {
                let started: Vec<_> = units.iter().map(|(unit, more)| scope.spawn(|| one(unit.to_string(), row(unit), more))).collect();
                started.into_iter().map(|unit| unit.join().unwrap()).collect()
            })
        };
        let of_rows = |after: &str| rows.map(|row| format!("flow:{row}{after}"));
        let there = |name: &str| js.consumer_info_if_any("T", name).unwrap().is_some();
        let (first, second) = (of_rows("_was"), of_rows(""));
        units_given(BTreeSet::from(first.clone()));
        reads(&first.each_ref().map(|unit| (unit.as_str(), "")));
        publish(3);
        // renamed while another instance reads the first names
        while_another_reads(&js, &first.each_ref().map(String::as_str), || {
            units_given(BTreeSet::from(second.clone()));
            assert_eq!(reads(&second.each_ref().map(|unit| (unit.as_str(), ""))), [0; 8]);
        });
        assert!(first.iter().all(|unit| there(&unit.replace(':', "_"))), "left to the other instance");
        publish(4);
        ["flow_back", "flow_reused", "flow_copied"].iter().for_each(|name| take(name, 3));
        reads(&[("flow:reverted", "\nedited")]);
        take("flow_reverted", 3);
        start_again(&js, "T", "flow:asked", "flow_asked", &[js.consumer_info("T", "flow_asked").unwrap()], None).unwrap();
        take("flow_asked", 2);
        // the other instance read on under the first name
        [("flow_canary_was", 3), ("flow_asked_was", 3), ("flow_runs_was", 1)].iter().for_each(|(name, count)| take(name, *count));
        // a unit that had a first name earlier, and another that has one since
        let no_wait = Duration::ZERO;
        js.create_new_consumer("T", "flow_elder", &["t.none".into()], no_wait, None, None, &[("vejas_text", "0 flow:elder"), ("vejas_was", "{\"flow:back_was\":1}")]).unwrap();
        js.delete_consumer("T", "flow_kept_was").unwrap();
        let end = js.stream_state("T").unwrap().last_seq + 1;
        js.create_new_consumer("T", "flow_kept_was", &["t.kept".into()], no_wait, Some(end), None, &[("vejas_text", "0 flow:kept_was")]).unwrap();
        js.publish("t.kept", "x".to_string()).map(|_| ()).unwrap();
        take("flow_kept_was", 1);
        std::thread::sleep(Duration::from_millis(200));
        let loaded = [
            ("flow:back_was", "\nedited", 1, "goes on where the second name stopped"),
            ("flow:reused_was", "\nanother", 0, "new: the second name is there, and goes on"),
            ("flow:canary", "", 1, "goes on where the first name stopped since"),
            ("flow:runs_was", "", 3, "read since: it is its place"),
            ("flow:reverted_was", "", 1, "goes on where the second name stopped, edited since"),
            ("flow:copied_copy", "", 0, "new: what the first name left is the second one's"),
            ("flow:asked", "", 5, "its place was asked for since"),
            ("flow:kept", "", 5, "what has the first name since is another unit"),
        ];
        let beside = ["flow:reused", "flow:runs", "flow:copied", "flow:elder"];
        units_given(loaded.iter().map(|row| row.0).chain(beside).map(String::from).collect());
        was().insert("flow:reused_was".into(), Former::from([("flow:before".to_string(), Some(1))]));
        let waits = reads(&loaded.map(|(unit, more, ..)| (unit, more)));
        assert_eq!(was().get("flow:reused_was"), Some(&Former::new()), "a new unit had no other name");
        for ((unit, _, left, what), waits) in loaded.iter().zip(waits) {
            assert_eq!(waits, *left, "{unit}: {what}");
        }
        let gone = ["flow_back", "flow_canary_was", "flow_reverted", "flow_asked_was"];
        assert_eq!(gone.map(there), [false; 4], "nobody reads them");
        assert!(there("flow_reused") && there("flow_runs") && there("flow_copied"));
    }

    #[test]
    #[ignore]
    fn consumer_left_to_another_instance_is_followed_with_other_subjects_too() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |subject: &str, count: usize| (0..count).for_each(|_| js.publish(subject, "x".to_string()).map(|_| ()).unwrap());
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        let reads = |unit: &str, subjects: &[&str], text: &str| -> String {
            let load = Load::of(Instant::now(), text);
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(subjects), Duration::ZERO, None, &|| Ok(None), &load).unwrap().remove(0)
        };
        let waits = |name: &str| js.consumer_info("T", name).unwrap()["num_pending"].as_u64().unwrap();
        let there = |name: &str| js.consumer_info_if_any("T", name).unwrap().is_some();
        let rows: [(&str, &str, &[&str]); 4] = [
            ("flow:less", "flow:less_next", &["t.less.a", "t.less.b"]),
            ("flow:more", "flow:more_next", &["t.more.a"]),
            ("flow:other", "flow:other_next", &["t.other.a", "t.other.b"]),
            ("flow:asked", "flow:asked_next", &["t.asked.a"]),
        ];
        units_given(rows.iter().map(|row| row.0.to_string()).collect());
        rows.iter().for_each(|(first, _, subjects)| assert_eq!(reads(first, subjects, first), first.replace(':', "_")));
        // renamed while another instance reads the first names
        while_another_reads(&js, &rows.map(|row| row.0), || {
            units_given(rows.iter().map(|row| row.1.to_string()).collect());
            rows.iter().for_each(|(first, next, subjects)| assert_eq!(reads(next, subjects, first), next.replace(':', "_")));
        });
        assert!(rows.iter().all(|(first, ..)| there(&first.replace(':', "_"))), "left to the other instance");
        for row in ["less", "more", "other"] {
            publish(&format!("t.{row}.a"), 4);
            publish(&format!("t.{row}.b"), 2);
            publish(&format!("t.{row}.a"), 1);
            take(&format!("flow_{row}_next"), 4);
        }
        // one that has a consumer for each subject, which stand apart
        let says = js.consumer_info("T", "flow_less_next").unwrap()["config"]["metadata"].take();
        js.delete_consumer("T", "flow_less_next").unwrap();
        let says = ["vejas_text", "vejas_was"].map(|key| (key, says[key].as_str().unwrap()));
        for (subject, from) in [("t.less.a", 7), ("t.less.b", 6)] {
            let name = of_subject("flow_less_next", subject);
            js.create_new_consumer("T", &name, &[subject.into()], Duration::ZERO, Some(from), None, &says).unwrap();
        }
        // a rename taken back, with fewer subjects or with more: the unit goes
        // on where the other name stopped
        units_given(["flow:less", "flow:more", "flow:other", "flow:other_next", "flow:asked_next"].map(String::from).into());
        let (less, more) = (reads("flow:less", &["t.less.a"], "edited"), reads("flow:more", &["t.more.*"], "edited"));
        assert_eq!((waits(&less), waits(&more)), (1, 3));
        assert_eq!((waits("flow_less"), waits("flow_more")), (2, 1), "its places on the subjects that it had are there too");
        assert_eq!(former(&js.consumer_info("T", &less).unwrap()["config"]).into_keys().collect::<Vec<_>>(), ["flow:less_next"]);
        // a unit of its own under the first name, on a part of the subjects
        assert_eq!(waits(&reads("flow:other", &["t.other.a"], "another")), 0, "it is new");
        // its past asked for under the first name while that instance runs it
        start_again(&js, "T", "flow:asked", "flow_asked", &[js.consumer_info("T", "flow_asked").unwrap()], None).unwrap();
        reads("flow:asked_next", &["t.asked.a"], "flow:asked");
        assert!(!there("flow_asked"), "it goes once nobody runs the first name");
    }

    #[test]
    #[ignore]
    fn consumer_of_a_unit_beside_the_one_that_took_its_name_over_is_its_own() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let rows = ["alone", "renamed", "running", "same"];
        let publish = |count: usize| rows.iter().for_each(|row| (0..count).for_each(|_| js.publish(&format!("t.{row}"), "x".to_string()).map(|_| ()).unwrap()));
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        // one unit after the other: what waits for each
        let loaded = |units: &[(&str, &str)]| -> Vec<u64> {
            let one = |(unit, more): &(&str, &str)| {
                let row = unit.trim_start_matches("flow:").split('_').next().unwrap();
                let load = Load::of(Instant::now(), &format!("source t.{row}{more}"));
                let read = shared(&js, "T", unit, &unit.replace(':', "_"), &[format!("t.{row}")], Duration::ZERO, None, &|| Ok(None), &load);
                js.consumer_info("T", &read.unwrap()[0]).unwrap()["num_pending"].as_u64().unwrap()
            };
            units.iter().map(one).collect()
        };
        let given = |units: &[&str]| units_given(units.iter().map(|unit| unit.to_string()).collect());
        let (first, second) = (rows.map(|row| format!("flow:{row}_was")), rows.map(|row| format!("flow:{row}")));
        let (first, second) = (first.each_ref().map(String::as_str), second.each_ref().map(String::as_str));
        given(&first);
        loaded(&first.map(|unit| (unit, "")));
        // renamed on one instance, while another one reads on under the first name
        while_another_reads(&js, &first, || {
            given(&second);
            let loaded = &loaded;
            std::thread::scope(|scope| second.iter().for_each(|unit| drop(scope.spawn(move || loaded(&[(unit, "")])))));
        });
        publish(2);
        first.iter().chain(&second).for_each(|unit| take(&unit.replace(':', "_"), 2));
        // a file gives each name now: the load of either tells them apart
        given(&[first, second].concat());
        loaded(&[("flow:alone_was", ""), ("flow:running", "\nedited"), ("flow:renamed", "\nedited"), ("flow:renamed_was", ""), ("flow:same_was", "")]);
        // what comes waits for one of the two alone
        publish(4);
        second.iter().for_each(|unit| take(&unit.replace(':', "_"), 4));
        std::thread::sleep(Duration::from_millis(200));
        let after = [
            ("flow:alone_was", "the other one is retired"),
            ("flow:renamed_next", "the other one stays, and this one is renamed"),
            ("flow:running_was", "the same, told apart by the load of the other one"),
            ("flow:same", "read all"),
            ("flow:same_next", "the other one has its text, and leaves its place alone"),
        ];
        given(&after.map(|(unit, _)| unit).into_iter().chain(["flow:renamed"]).collect::<Vec<_>>());
        let waits = loaded(&after.map(|(unit, _)| (unit, "")));
        for ((unit, what), waits) in after.iter().zip(waits) {
            assert_eq!(waits, if *unit == "flow:same" { 0 } else { 4 }, "{unit}: {what}");
        }
    }

    #[test]
    #[ignore]
    fn consumer_keeps_what_two_units_say_on_it_at_the_same_moment() {
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        js.create_new_consumer("T", "flow_one", &["t.x".into()], Duration::ZERO, Some(1), None, &[("vejas_text", "0 flow:one")]).unwrap();
        // what it was when a load began
        let config = js.consumer_info("T", "flow_one").unwrap()["config"].clone();
        let says = |key: &str| js.consumer_info("T", "flow_one").unwrap()["config"]["metadata"][key].as_str().map(str::to_string);
        std::thread::scope(|all| {
            all.spawn(|| {
                for now in 1..=100 {
                    let now = now.to_string();
                    change(&js, "T", "flow_one", &|config| config["metadata"]["vejas_now"] = Value::from(now.as_str())).unwrap();
                    assert_eq!(says("vejas_now"), Some(now));
                }
            });
            all.spawn(|| {
                for text in 1..=100 {
                    let text = format!("{text} flow:one");
                    tune(&js, "T", "flow_one", &config, Duration::ZERO, None, &[("vejas_text", &text)]).unwrap();
                    assert_eq!(says("vejas_text"), Some(text));
                }
            });
        });
        // and what was written since a load began
        tune(&js, "T", "flow_one", &config, Duration::ZERO, None, &[("vejas_text", "last flow:one")]).unwrap();
        assert_eq!((says("vejas_text").as_deref(), says("vejas_now").as_deref()), (Some("last flow:one"), Some("100")));
        change(&js, "T", "flow_one", &|config| config["metadata"]["vejas_now"] = Value::from("")).unwrap();
        assert_eq!((says("vejas_text").as_deref(), says("vejas_now")), (Some("last flow:one"), None));
    }

    #[test]
    #[ignore]
    fn consumer_left_by_a_unit_loaded_at_the_same_moment_is_its_own() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        js.publish("t.x", "x".to_string()).map(|_| ()).unwrap();
        let load = |unit: &str, more: &str| {
            let load = Load::of(Instant::now(), &format!("source t.x{more}"));
            shared(&js, "T", unit, &unit.replace(':', "_"), &["t.x".into()], Duration::ZERO, None, &|| Ok(None), &load).unwrap()
        };
        let make = |name: &str, says: &[(&str, &str)]| js.create_new_consumer("T", name, &["t.x".into()], Duration::ZERO, Some(1), None, says).unwrap();
        let marked = |name: &str| js.consumer_info("T", name).unwrap()["config"]["metadata"]["vejas_now"].is_string();
        // a second name went on from the first, and a third from the second;
        // files give the first and the third: the first one is placed when
        // nothing says yet that the third is there
        let text = Load::of(Instant::now(), "source t.x").text;
        let left = |unit: &str, by: &str, was: &str| {
            make(&unit.replace(':', "_"), &[("vejas_text", &format!("{text} {unit}")), ("vejas_now", &format!("0 {by}")), ("vejas_was", was)]);
        };
        let given = |units: &[&str]| units_given(units.iter().map(|unit| unit.to_string()).collect());
        left("flow:one", "flow:two", "{}");
        make("flow_two", &[("vejas_text", &format!("{text} flow:two")), ("vejas_was", "{\"flow:one\":null}")]);
        given(&["flow:one", "flow:three"]);
        load("flow:one", "\nedited");
        assert!(marked("flow_one"), "the second name may be its own");
        // the load of the third finds the first in its place
        load("flow:three", "");
        assert!(!marked("flow_one"));
        // and the first finds the third, whose load came as it was placed
        js.delete_consumer("T", "flow_one").unwrap();
        left("flow:one", "flow:two", "{}");
        two_units(&js, "T", "flow:one", "flow_one", &BTreeSet::from(["flow_one".to_string()]), &Former::new());
        assert!(!marked("flow_one"));
        // one that has no place yet finds out by itself
        js.delete_consumer("T", "flow_one").unwrap();
        left("flow:one", "flow:two", "{}");
        given(&["flow:three"]);
        given(&["flow:one", "flow:three"]);
        load("flow:three", "\nedited");
        assert!(marked("flow_one"), "it has no place in these files yet");
        load("flow:one", "");
        let waits = || js.consumer_info("T", "flow_one").unwrap()["num_pending"].as_u64().unwrap();
        assert_eq!(waits(), 0, "it is new");
        // both went on from the second name, which another instance reads on:
        // it is the third one's
        js.delete_consumer("T", "flow_one").unwrap();
        make("flow_one", &[("vejas_text", &format!("{text} flow:one")), ("vejas_was", "{\"flow:two\":null}")]);
        left("flow:two", "flow:one", "{\"flow:one\":null}");
        let take = |name: &str, count: usize| {
            js.pull_durable("T", name, None).unwrap().round_of(count).unwrap().for_each(|message| message.ack().unwrap());
            std::thread::sleep(Duration::from_millis(200));
        };
        take("flow_two", 1);
        load("flow:one", "\nedited again");
        assert_eq!(waits(), 1, "its own place");
        // files give the first two, and the third, further, is gone
        js.delete_consumer("T", "flow_one").unwrap();
        js.delete_consumer("T", "flow_two").unwrap();
        js.publish("t.x", "x".to_string()).map(|_| ()).unwrap();
        take("flow_three", 2);
        left("flow:one", "flow:two", "{}");
        make("flow_two", &[("vejas_text", &format!("{text} flow:two")), ("vejas_was", "{\"flow:one\":null}")]);
        take("flow_one", 1);
        given(&["flow:one", "flow:two"]);
        load("flow:one", "\nedited");
        assert_eq!(waits(), 1, "its own place, which was read since");
    }

    #[test]
    fn consumers_in_hand_are_taken_to_be_read_in_a_cluster_only() {
        assert!(nobody_reads(true, 0, true) && nobody_reads(true, 0, false));
        assert!(nobody_reads(true, 2, false), "a hold leaves them in hand after a clean stop");
        assert!(!nobody_reads(true, 2, true));
        assert!(!nobody_reads(false, 0, false) && !nobody_reads(false, 0, true));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_goes_on_where_the_other_one_stopped() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |count: usize| (0..count).for_each(|_| js.publish("t.a", "x".to_string()).map(|_| ()).unwrap());
        let start = Load::of(Instant::now(), "source t.a");
        let reads = |unit: &str, load: &Load| {
            let durable = unit.replace(':', "_");
            shared(&js, "T", unit, &durable, &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(None), load).unwrap().remove(0)
        };
        let next = |name: &str| js.consumer_info("T", name).unwrap();
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        units_given(BTreeSet::from(["flow:was".to_string()]));
        reads("flow:was", &start);
        publish(5);
        take("flow_was", 2);
        // a file still gives it: another unit of the same text is new
        let copy = reads("flow:copy", &Load::of(Instant::now(), "source t.a"));
        assert_eq!(next(&copy)["num_pending"], json!(0));
        js.delete_consumer("T", &copy).unwrap();
        // renamed: the old place is taken, and deleted
        units_given(BTreeSet::from(["flow:is".to_string()]));
        let is = reads("flow:is", &Load::of(Instant::now(), "# renamed\nsource t.a"));
        assert_eq!(next(&is)["num_pending"], json!(3));
        assert!(js.consumer_info_if_any("T", "flow_was").unwrap().is_none());
        assert_eq!(next(&is)["config"]["metadata"]["vejas_text"], json!(start.mark("flow:is")));
        assert!(next(&is)["config"]["metadata"]["vejas_unit"].is_null());
        // renamed while somebody reads it: it stays
        units_given(BTreeSet::from(["flow:third".to_string()]));
        let puller = js.pull_durable("T", &is, None).unwrap();
        let held: Vec<_> = puller.round_within(10, Duration::from_secs(1)).unwrap().collect();
        held.iter().for_each(|message| message.ack().unwrap());
        let waiting = std::thread::spawn({
            let url = server.url();
            move || {
                let js = bus::connect(&url).unwrap().jetstream();
                let puller = js.pull_durable("T", "flow_is", None).unwrap();
                let until = Instant::now() + Duration::from_secs(5);
                while Instant::now() < until {
                    puller.round_within(1, Duration::from_secs(1)).unwrap().for_each(drop);
                }
            }
        });
        std::thread::sleep(Duration::from_millis(500));
        let third = reads("flow:third", &start);
        assert_eq!(next(&third)["num_pending"], json!(0));
        assert!(js.consumer_info_if_any("T", "flow_is").unwrap().is_some(), "read by another: it stays");
        let until = || former(&next(&third)["config"])["flow:is"];
        assert_eq!(until(), None, "another instance may still run that name");
        waiting.join().unwrap();
        // an instance that holds asks for nothing either: this load leaves it
        reads("flow:third", &start);
        assert!(js.consumer_info_if_any("T", "flow_is").unwrap().is_some(), "left by this load");
        // the last instance has the new files: nobody reads it any more
        reads("flow:third", &Load::of(Instant::now(), "source t.a"));
        assert!(js.consumer_info_if_any("T", "flow_is").unwrap().is_none());
        assert!(until().is_some());
        // renamed and edited: new, with its own mark
        units_given(BTreeSet::from(["flow:edited".to_string()]));
        let edited = reads("flow:edited", &Load::of(Instant::now(), "source t.a\nmore"));
        assert_eq!(next(&edited)["num_pending"], json!(0));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_rule_stands_where_its_text_or_the_version_with_state_read_further() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        // `kept`: the first sequence that a version with state did not read
        let waits = |unit: &str, source: &str, kept: Option<u64>| {
            units_given(BTreeSet::from([unit.to_string()]));
            let (load, durable) = (Load::of(Instant::now(), source), unit.replace(':', "_"));
            let read = shared(&js, "T", unit, &durable, &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(kept), &load).unwrap();
            js.consumer_info("T", &read[0]).unwrap()["num_pending"].as_u64()
        };
        let publish = |count: usize| (0..count).for_each(|_| js.publish("t.a", "x".to_string()).map(|_| ()).unwrap());
        let take = |name: &str, count: usize| {
            let puller = js.pull_durable("T", name, None).unwrap();
            puller.round_within(count, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        };
        // the version with state read two of them, the one without the others
        publish(6);
        assert_eq!(waits("detect:was", "stream A", Some(3)), Some(4));
        take("detect_was", 3);
        assert_eq!(waits("detect:is", "stream A", Some(3)), Some(1), "it goes on where its text stopped");
        assert!(js.consumer_info_if_any("T", "detect_was").unwrap().is_none());
        // the version with state ran after the one without
        assert_eq!(waits("detect:next", "stream A", Some(7)), Some(0), "it goes on where the version with state stopped");
        assert!(js.consumer_info_if_any("T", "detect_is").unwrap().is_some());
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_is_made_once_by_instances_that_start_together() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let wanted = texts(&["t.a", "t.b"]);
        let load = Load::of(Instant::now(), "source t.a\nsource t.b");
        let reads = |unit: &str, wanted: &[String]| {
            shared(&js, "T", unit, &unit.replace(':', "_"), wanted, Duration::ZERO, None, &|| Ok(None), &load).unwrap()
        };
        units_given(BTreeSet::from(["flow:was".to_string()]));
        reads("flow:was", &wanted[..1]);
        reads("flow:was", &wanted);
        let publish = |subject: &str| js.publish(subject, "x".to_string()).map(|_| ()).unwrap();
        // the two subjects do not stand at one place
        publish("t.a");
        js.pull_durable("T", "flow_was", None).unwrap().round_within(1, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        ["t.a", "t.b", "t.b"].into_iter().for_each(publish);
        units_given(BTreeSet::from(["flow:is".to_string()]));
        // each while the one before it looks at what the former name left
        let all: Vec<Vec<String>> = std::thread::scope(|scope| {
            let instance = |at: u32| {
                let (reads, wanted) = (&reads, &wanted);
                scope.spawn(move || {
                    std::thread::sleep(at * Duration::from_millis(250));
                    reads("flow:is", wanted)
                })
            };
            (0..4).map(instance).collect::<Vec<_>>().into_iter().map(|started| started.join().unwrap()).collect()
        });
        let of_each = [of_subject("flow_is", "t.a"), of_subject("flow_is", "t.b")];
        assert!(all.iter().all(|read| *read == of_each), "{all:?}");
        let waits = of_each.map(|name| js.consumer_info("T", &name).unwrap()["num_pending"].as_u64());
        assert_eq!(waits, [Some(1), Some(2)]);
        assert!(js.consumer_info_if_any("T", "flow_is").unwrap().is_none());
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_says_who_goes_on_before_the_new_one_is_there() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // a bus with no room for the new one stops the rename where a kill would
        let conf = std::env::temp_dir().join(format!("vejas-durable-one-{}.conf", std::process::id()));
        let account = "accounts { A { jetstream { max_streams: 1, max_consumers: 1 }, users: [{ user: rt, password: rt }] } }\n";
        std::fs::write(&conf, account).unwrap();
        let server = bus::live::Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let js = bus::connect(&format!("nats://rt:rt@127.0.0.1:{}", server.port())).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let reads = |unit: &str| {
            units_given(BTreeSet::from([unit.to_string()]));
            let load = Load::of(Instant::now(), "source t.a");
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(None), &load)
        };
        let says = || js.consumer_info("T", "flow_was").unwrap()["config"]["metadata"]["vejas_now"].clone();
        assert_eq!(reads("flow:was").unwrap(), ["flow_was"]);
        assert_eq!(says(), Value::Null);
        for _ in 0..2 {
            let no_room = reads("flow:is").unwrap_err();
            assert!(no_room.contains("maximum consumers"), "{no_room}");
            assert_eq!(says(), "0 flow:is");
        }
        // the file has its first name again: nobody went on from it
        assert_eq!(reads("flow:was").unwrap(), ["flow_was"]);
        assert_eq!(says(), Value::Null);
        // what goes between the question and the word is not made again
        let config = js.consumer_info("T", "flow_was").unwrap()["config"].take();
        js.delete_consumer("T", "flow_was").unwrap();
        js.update_consumer("T", "flow_was", &config).unwrap_err();
        assert!(js.consumer_info_if_any("T", "flow_was").unwrap().is_none());
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_goes_on_once_the_list_is_whole() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // the list of the consumers is answered by the test
        let conf = std::env::temp_dir().join(format!("vejas-durable-lacks-{}.conf", std::process::id()));
        std::fs::write(&conf, "mappings = { \"$JS.API.CONSUMER.LIST.T\": \"played.list.T\" }\n").unwrap();
        let server = bus::live::Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let (url, lacks) = (server.url(), Arc::new(AtomicU64::new(2)));
        let lacking = lacks.clone();
        let nc = bus::connect_own(&url).unwrap();
        let mut asks = nc.subscribe("played.list.T").unwrap();
        std::thread::spawn(move || {
            let js = bus::connect(&url).unwrap().jetstream();
            while let Ok(ask) = asks.next_timeout(Duration::from_secs(60)) {
                let names = js.consumer_names("T").unwrap().unwrap();
                let missing = lacking.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
                let mut said = json!({"total": names.len(), "offset": 0, "limit": 256, "consumers": []});
                match missing {
                    true => said["missing"] = json!(names),
                    false => said["consumers"] = names.iter().map(|name| js.consumer_info("T", name).unwrap()).collect(),
                }
                ask.respond(said.to_string()).unwrap();
            }
        });
        let reads = |unit: &str| {
            units_given(BTreeSet::from([unit.to_string()]));
            let load = Load::of(Instant::now(), "source t.a");
            shared(&js, "T", unit, &unit.replace(':', "_"), &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(None), &load).unwrap().remove(0)
        };
        lacks.store(0, Ordering::SeqCst);
        reads("flow:was");
        (0..5).for_each(|_| js.publish("t.a", "x".to_string()).map(|_| ()).unwrap());
        let puller = js.pull_durable("T", "flow_was", None).unwrap();
        puller.round_within(2, Duration::from_secs(1)).unwrap().for_each(|message| message.ack().unwrap());
        std::thread::sleep(Duration::from_millis(100));
        lacks.store(2, Ordering::SeqCst);
        let is = reads("flow:is");
        assert_eq!(js.consumer_info("T", &is).unwrap()["num_pending"], json!(3));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_is_new_where_the_list_is_refused() {
        let _one = ONE_INSTANCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let conf = std::env::temp_dir().join(format!("vejas-durable-nolist-{}.conf", std::process::id()));
        let users = "authorization {\n  users = [\n    { user: \"rt\", password: \"rt\", permissions: { publish: { deny: [\"$JS.API.CONSUMER.LIST.>\"] } } }\n  ]\n}\n";
        std::fs::write(&conf, users).unwrap();
        let server = bus::live::Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let js = bus::connect(&format!("nats://rt:rt@127.0.0.1:{}", server.port())).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let wanted = texts(&["t.a"]);
        let reads = |unit: &str| {
            units_given(BTreeSet::from([unit.to_string()]));
            js.publish("t.a", "x".to_string()).map(|_| ()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            let load = Load::of(Instant::now(), "source t.a");
            let durable = unit.replace(':', "_");
            assert_eq!(shared(&js, "T", unit, &durable, &wanted, Duration::ZERO, None, &|| Ok(None), &load).unwrap(), [durable.clone()]);
            js.consumer_info("T", &durable).unwrap()["num_pending"].as_u64()
        };
        let start = Instant::now();
        assert_eq!((reads("flow:was"), reads("flow:is")), (Some(0), Some(0)));
        assert!(start.elapsed() < Duration::from_secs(8), "the refusal ends the wait");
        assert!(js.consumer_info_if_any("T", "flow_was").unwrap().is_some());
    }

    #[test]
    #[ignore]
    fn consumer_of_a_new_unit_reads_what_is_stored_after_its_load() {
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let publish = |subject: &str| js.publish(subject, "x".to_string()).unwrap();
        // nothing stored: nothing older
        assert_eq!(starts_at(&js, "T", Instant::now()).unwrap(), 1);
        publish("t.a");
        publish("t.other");
        publish("t.a");
        std::thread::sleep(Duration::from_millis(100));
        let loaded = Instant::now();
        std::thread::sleep(Duration::from_millis(100));
        publish("t.a");
        assert_eq!(starts_at(&js, "T", loaded).unwrap(), 4, "the last one before the load, and the first after");
        let reads = || shared(&js, "T", "flow:new_t", "flow_new_t", &texts(&["t.a"]), Duration::ZERO, None, &|| Ok(None), &Load { at: loaded, text: String::new() }).unwrap();
        let given = || js.consumer_info("T", "flow_new_t").unwrap()["num_pending"].as_u64();
        assert_eq!((reads(), given(), older_left("flow:new_t")), (texts(&["flow_new_t"]), Some(1), Some(2)));
        // what a consumer has had since it was made is not older than where it began
        js.create_new_consumer("T", "flow_early", &texts(&["t.a"]), Duration::ZERO, Some(1), None, &[]).unwrap();
        js.pull_durable("T", "flow_early", None).unwrap().round_within(1, Duration::from_secs(1)).unwrap().for_each(|m| m.ack().unwrap());
        say_new(&js, "T", "flow:early", "flow_early", &texts(&["t.a"]), 1);
        assert_eq!(older_left("flow:early"), None);
        // removed by hand: made again by the same rule
        js.delete_consumer("T", "flow_new_t").unwrap();
        assert_eq!((reads(), given()), (texts(&["flow_new_t"]), Some(1)));
    }

    #[test]
    #[ignore]
    fn consumer_of_a_version_put_back_reads_on_where_the_other_one_stopped() {
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.add_stream(&bus::StreamConfig { name: "T".into(), subjects: vec!["t.>".into()], ..Default::default() }).unwrap();
        let (d, ab, a) = ("flow_u", texts(&["t.a", "t.b"]), texts(&["t.a"]));
        let loaded = Load::now();
        let reads = |wanted: &[String]| shared(&js, "T", "u", d, wanted, Duration::ZERO, None, &|| Ok(None), &loaded).unwrap();
        let publish = |n: &str| {
            for subject in ["t.a", "t.b"] {
                js.publish(subject, format!("{subject} {n}")).unwrap();
            }
        };
        let take = |names: &[String]| {
            let mut taken = Vec::new();
            for name in names {
                let puller = js.pull_durable("T", name, None).unwrap();
                loop {
                    let round: Vec<_> = puller.round_within(10, Duration::from_millis(300)).unwrap().collect();
                    if round.is_empty() {
                        break;
                    }
                    for message in round {
                        message.ack().unwrap();
                        taken.push(String::from_utf8_lossy(&message.data).into_owned());
                    }
                }
            }
            taken
        };
        publish("1");
        assert_eq!(take(&reads(&ab)), ["t.a 1", "t.b 1"]);
        let alone = reads(&a);
        publish("2");
        assert_eq!(take(&alone), ["t.a 2"]);
        assert_eq!(reads(&ab), [d], "as long as an instance may read it");
        QUIET_HERE.set(Duration::from_secs(1));
        std::thread::sleep(Duration::from_millis(1500));
        let back = reads(&ab);
        assert_eq!(back, [of_subject(d, "t.a"), of_subject(d, "t.b")]);
        assert_eq!(take(&back), ["t.b 2"]);
        publish("3");
        assert_eq!(reads(&ab), back);
        assert_eq!(take(&back), ["t.a 3", "t.b 3"]);
    }
}
