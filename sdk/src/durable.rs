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

/// The former names that the consumer of this config says for its unit.
fn former(config: &Value) -> Former {
    config["metadata"]["vejas_was"].as_str().and_then(|said| serde_json::from_str(said).ok()).unwrap_or_default()
}

/// Read the former names that the consumers of `stream` say: another instance
/// may have seen since that one is over.
pub fn learn_names(js: &JetStream, stream: &str) -> Result<(), String> {
    for info in js.consumers_if_allowed(stream)?.unwrap_or_default() {
        let config = &info["config"];
        let mark = config["metadata"]["vejas_text"].as_str().and_then(|mark| mark.split_once(' '));
        if let Some((_, unit)) = mark {
            add_former(was().entry(unit.to_string()).or_default(), unit, former(config));
        }
    }
    Ok(())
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

/// The unit that was `name` when something was stored under that name, `stored`
/// nanoseconds after 1970: of those that had it, the first to leave it since.
/// None where a file gives `name`.
pub fn now_called(name: &str, stored: Option<i64>) -> Option<String> {
    if is_given(name) {
        return None;
    }
    let stored = stored.map_or(0, |nanos| u64::try_from(nanos / 1_000_000_000).unwrap_or(0));
    let was = was();
    let had = |(unit, names): (&String, &Former)| {
        let until = names.get(name)?.unwrap_or(u64::MAX);
        (stored <= until && is_given(unit)).then(|| (until, unit.clone()))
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
struct There {
    filters: Vec<String>,
    floor: u64,
    /// The messages it has still to give out, and those it gave and has no
    /// ack of.
    left: u64,
    /// Whether no instance is taken to read it: no pull waits, and it is
    /// [`quiet`].
    quiet: bool,
    /// Whether a message was ever asked of it, or it was made long enough ago
    /// for one to have been: one that an instance has just made has nothing
    /// left of a quiet subject, and has read none of it.
    asked: bool,
    config: Value,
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
            left: count("num_pending") + count("num_ack_pending"),
            quiet: !pulled && quiet(info),
            // an empty pull moves what it delivered to the stream's end, on
            // one server; on a replicated consumer only its age tells
            asked: pulled
                || delivered("consumer_seq") > 0
                || delivered("stream_seq") > floor
                || bus::age(info, &info["created"]).is_some_and(|age| age >= MADE_LATELY),
            config: info["config"].clone(),
        }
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
    let read = |c: &There| if c.asked && c.left == 0 { ReadTo::End } else { ReadTo::Seq(c.floor) };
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

/// The consumers of `stream` of the same kind as `durable` whose unit no file
/// gives any more, by unit. None where the files are not known, or where this
/// user may not list the consumers.
fn no_longer_given(js: &JetStream, stream: &str, unit: &str, durable: &str) -> Result<Option<BTreeMap<String, Vec<Left>>>, String> {
    let Some(given) = GIVEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone() else { return Ok(None) };
    let Some(consumers) = js.consumers_if_allowed(stream)? else {
        say_refused(unit, stream, "LIST", "it goes on from no unit that was renamed");
        return Ok(None);
    };
    let mut all: BTreeMap<String, Vec<Left>> = BTreeMap::new();
    let kind = durable.split('_').next().unwrap_or(durable);
    for info in &consumers {
        let Some(name) = info["name"].as_str() else { continue };
        if !name.strip_prefix(kind).is_some_and(|rest| rest.starts_with(['_', '-'])) {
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
        if of != unit && !given.contains(of) {
            let left = Left { name: name.to_string(), text: text.to_string(), there: There::of(info) };
            all.entry(of.to_string()).or_default().push(left);
        }
    }
    Ok(Some(all))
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
    /// The unit whose text it has, and that unit's consumers.
    of: String,
    consumers: Vec<String>,
    /// The former names of the unit that goes on: those of `of`, and `of`.
    was: Former,
    /// Whether nobody was seen reading them.
    unread: bool,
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
    there: Vec<There>,
    /// Whether they stood still, no pull waiting.
    still: bool,
    /// Whether nobody was seen reading them ([`nobody_reads`]).
    unread: bool,
}

/// Look every 300 ms, 3 s at most, at `consumers`, until they stand still and
/// nothing is in hand there: an old run ends meanwhile.
fn look(js: &JetStream, stream: &str, consumers: &[String]) -> Result<Looked, String> {
    let (mut before, mut quiet) = (Vec::new(), 0);
    let mut look = 0;
    loop {
        let last_seq = js.stream_state(stream)?.last_seq;
        let mut there = Vec::new();
        let mut seen = Vec::new();
        let (mut waits, mut in_hand) = (0, 0);
        for name in consumers {
            let Some(info) = js.consumer_info_if_any(stream, name)? else { continue };
            let count = |field: &str| info[field].as_u64().unwrap_or(0);
            waits += count("num_waiting");
            in_hand += count("num_ack_pending");
            seen.push((info["delivered"]["consumer_seq"].as_u64(), info["ack_floor"]["stream_seq"].as_u64()));
            there.push(There::of(&info));
        }
        quiet = if waits == 0 && seen == before { quiet + 1 } else { 0 };
        before = seen;
        look += 1;
        if (quiet < 2 || in_hand > 0) && look <= 10 {
            std::thread::sleep(Duration::from_millis(300));
            continue;
        }
        let still = quiet > 0;
        let unread = nobody_reads(still, in_hand, crate::lease::clustered());
        return Ok(Looked { last_seq, there, still, unread });
    }
}

/// Delete what the former names `names` of `unit` left with its text `text` and
/// nobody asks for messages any more: the unit read on from there, and a deploy
/// taken back would find it and run again what came since. What is in hand
/// there was given to the unit too, and an instance in a long run finds its
/// consumer gone and goes on from the unit's. A name of which nothing is left
/// was the unit's until now. Not in the load that left them to another
/// instance, which may hold for as long and asks for nothing then.
fn drop_left(js: &JetStream, stream: &str, unit: &str, durable: &str, names: &mut Former, load: &Load) {
    if names.is_empty() || load.text.is_empty() || left_to_another().get(unit) == Some(&load.at) {
        return;
    }
    let Ok(Some(all)) = no_longer_given(js, stream, unit, durable) else { return };
    let mut over: BTreeSet<String> = names.iter().filter(|(_, until)| until.is_none()).map(|(name, _)| name.clone()).collect();
    for (of, left) in all {
        let consumers: Vec<String> = left.into_iter().filter(|c| c.text == load.text).map(|c| c.name).collect();
        if consumers.is_empty() || !names.contains_key(&of) {
            continue;
        }
        if !look(js, stream, &consumers).is_ok_and(|looked| looked.still) {
            over.remove(&of);
            continue;
        }
        over.insert(of.clone());
        for name in consumers {
            match js.delete_consumer(stream, &name) {
                Ok(()) => eprintln!("[vejas] {unit}: {name} of {of} goes, nobody reads it any more"),
                Err(e) => eprintln!("[vejas] {unit}: the consumer {name} of {of} stays: {e}"),
            }
        }
    }
    if !over.is_empty() {
        let now = this_second(js, stream);
        add_former(names, unit, over.into_iter().map(|name| (name, Some(now))).collect());
    }
}

/// Look every 300 ms, 3 s at most, at the consumers that carry the text of
/// `unit`, left by a unit that no file gives and whose subjects `unit` has,
/// until nothing is in hand there: the old run ends meanwhile. None where
/// there is no such unit, or where another instance took it over meanwhile.
/// What that unit left without the text stays.
fn goes_on(js: &JetStream, stream: &str, unit: &str, durable: &str, wanted: &[String], text: &str) -> Result<Option<GoesOn>, String> {
    if text.is_empty() {
        return Ok(None);
    }
    let same = |(of, mut left): (String, Vec<Left>)| {
        left.retain(|c| c.text == text);
        let subjects: BTreeSet<&String> = left.iter().flat_map(|c| &c.there.filters).collect();
        (!left.is_empty() && subjects == wanted.iter().collect()).then_some((of, left))
    };
    let Some(all) = no_longer_given(js, stream, unit, durable)? else { return Ok(None) };
    // of several, the one that read furthest
    let found = all.into_iter().filter_map(same);
    let Some((of, left)) = found.max_by_key(|(_, left)| left.iter().map(|c| c.there.floor).min()) else { return Ok(None) };
    let mut was = Former::new();
    left.iter().for_each(|c| add_former(&mut was, unit, former(&c.there.config)));
    let consumers: Vec<String> = left.into_iter().map(|c| c.name).collect();
    let Looked { last_seq, there, unread, .. } = look(js, stream, &consumers)?;
    add_former(&mut was, unit, Former::from([(of.clone(), unread.then(|| this_second(js, stream)))]));
    let read = |c: &There| if c.asked && c.left == 0 { ReadTo::End } else { ReadTo::Seq(c.floor) };
    let readers = || there.iter().map(|c| (c.filters.as_slice(), read(c)));
    let next = |read| match read {
        ReadTo::End => last_seq + 1,
        ReadTo::Seq(seq) => seq + 1,
    };
    let each: Vec<(String, u64)> = wanted.iter().filter_map(|s| Some((s.clone(), next(read_to(s, readers())?)))).collect();
    let Some(from) = each.iter().map(|(_, from)| *from).min().filter(|_| each.len() == wanted.len()) else { return Ok(None) };
    Ok(Some(GoesOn { from, each, of, consumers, was, unread }))
}

/// Say that `unit` goes on, and delete the consumers it goes on from when
/// nobody reads them: a file renamed back finds no old place.
fn took_over(js: &JetStream, stream: &str, unit: &str, GoesOn { from, of, consumers, unread, .. }: GoesOn) {
    let mut kept = Vec::new();
    for name in consumers {
        if !unread {
            kept.push(format!("nats consumer rm {stream} {name}"));
        } else if let Err(e) = js.delete_consumer(stream, &name) {
            eprintln!("[vejas] {unit}: the consumer {name} of {of} stays: {e}");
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
    eprintln!("[vejas] {unit} goes on where {of} stopped, whose text it has: from stream seq {from}{also}");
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
    let was = listed(&was);
    let mut metadata: Vec<(&str, &str)> = mark.map(|mark| ("vejas_text", mark)).into_iter().collect();
    metadata.extend(was.as_deref().map(|was| ("vejas_was", was)));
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
/// account, a rule's snapshots. Where there is no such account, what is to be
/// made goes on where a renamed unit stopped ([`goes_on`]), if there is one; a
/// unit that has nothing on the bus starts else with what was stored after it
/// was loaded (`load`).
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
    // another instance can make a consumer between the question and the answer
    let mut refused = String::new();
    for _ in 0..3 {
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
        if !choice.make.is_empty() {
            // the stream first: what comes after it is still to be read
            let last_seq = js.stream_state(stream)?.last_seq;
            there = theirs()?;
            let mut start = start()?;
            if start.is_none() {
                renamed = goes_on(js, stream, unit, durable, wanted, &load.text)?;
                if there.is_empty() && renamed.is_none() {
                    // another instance that took the former unit over made the
                    // consumers before it deleted that unit's
                    if !theirs()?.is_empty() {
                        refused = format!("the consumers of {unit} are being made by another instance");
                        continue;
                    }
                    new = Some(starts_at(js, stream, load.at)?);
                    start = new;
                }
            }
            // what came since the load is still to be read on a new subject,
            // until the unit has read it: a consumer that goes later was removed
            let since_load = !there.is_empty() && placed().get(&(unit.to_string(), wanted.to_vec())) != Some(&load.at);
            let end = if since_load { last_seq.min(starts_at(js, stream, load.at)?.saturating_sub(1)) } else { last_seq };
            choice = choose(durable, wanted, &there, end, start);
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
        // the names the unit had before, which every consumer made for it says
        let mut names_before = was().get(unit).cloned().unwrap_or_default();
        there.values().for_each(|there| add_former(&mut names_before, unit, former(&there.config)));
        match &renamed {
            Some(on) => add_former(&mut names_before, unit, on.was.clone()),
            None => drop_left(js, stream, unit, durable, &mut names_before, load),
        }
        let before = listed(&names_before);
        let mut taken = false;
        for make in &choice.make {
            let mut metadata: Vec<(&str, &str)> = mark.map(|mark| ("vejas_text", mark)).into_iter().collect();
            if make.name != durable {
                metadata.push(("vejas_unit", unit));
            }
            metadata.extend(before.as_deref().map(|before| ("vejas_was", before)));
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
            if !on.unread {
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
            let says: Vec<(&str, &str)> = [("vejas_text", mark), ("vejas_was", before.as_deref())].into_iter().filter_map(|(key, says)| Some((key, says?))).collect();
            if let Err(e) = tune(js, stream, name, &there.config, ack_wait, max_ack_pending, &says) {
                eprintln!("[vejas] {unit}: {name} keeps its ack wait and its pending limit: {e}");
            }
        }
        if choice.read != [durable] {
            say_left(js, stream, unit, durable, wanted, &choice.read);
        }
        if before.is_some() {
            was().insert(unit.to_string(), names_before);
        }
        placed().insert((unit.to_string(), wanted.to_vec()), load.at);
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

/// Give the consumer `name`, whose config is `config`, the ack wait, the
/// pending limit and what its metadata `says`, when it has others. Its subjects
/// stay.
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
    let said = says.iter().all(|(key, says)| config["metadata"][*key] == *says);
    if said && config["ack_wait"].as_u64() == Some(wait) && config["max_ack_pending"].as_i64() == Some(pending) {
        return Ok(());
    }
    let mut config = config.clone();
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
    js.update_consumer(stream, name, &config)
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
    use serde_json::json;

    /// As `left`: nothing left, and no message was ever asked of it.
    const NEVER_ASKED: u64 = u64::MAX;

    fn there(of: &[(&str, &[&str], u64, u64)]) -> BTreeMap<String, There> {
        of.iter()
            .map(|(name, filters, floor, left)| {
                let filters = filters.iter().map(|f| f.to_string()).collect();
                let asked = *left != NEVER_ASKED;
                let left = if asked { *left } else { 0 };
                (name.to_string(), There { filters, floor: *floor, left, quiet: true, asked, config: Value::Null })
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
        assert!(!left(&of_subject("flow_was", "t.a")));
        assert!(left("flow_was") && left(&of_old));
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
        // unless a file gives that name again: a new unit under it has its own
        units_given(BTreeSet::from(["flow:v1".to_string(), "flow:v3".to_string()]));
        assert!(replay.replay_elsewhere("flow:v3"));
        assert_eq!(now_called("flow:v1", None), None);
        // given back its first name
        reads("flow:v1", &["t.a", "t.b"], "source t.a\nsource t.b");
        assert_eq!(says("flow_v1"), texts(&["flow:v2", "flow:v3"]));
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
        units_given(BTreeSet::from(["flow:n1".to_string()]));
        assert_eq!(of(150), None);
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
            assert_eq!(reads(unit, &second), of_second);
            assert_eq!(js.consumer_info("T", &of_second).unwrap()["num_pending"], json!(2), "busy: {busy}");
            assert!(js.consumer_info_if_any("T", &renamed).unwrap().is_none() && js.consumer_info_if_any("T", &own).unwrap().is_some());
        }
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
