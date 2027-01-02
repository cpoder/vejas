//! What waits for each unit, and, when the stream has a limit, what waits near
//! it and what the stream let go of before a unit was given it: one thread looks
//! at the units' durable consumers. What came and went while the bus was not
//! reached is said of the stream. What it sees is on the log, on
//! `<root>.dlq.events`, in `/metrics` and in the topology.
//!
//! The same thread says a folder of this machine that does not answer
//! ([`connectors::silent`]), before it asks the bus anything.

use super::*;
use std::collections::BTreeMap;
use std::sync::MutexGuard;
use vejas_connector::clock::iso8601_utc;
use vejas_connector::copies;
use vejas_connector::durable::is_of_subject;
use vejas_connector::environment;
use vejas_connector::names;

pub(crate) const STREAM_LOOK_EVERY: Duration = Duration::from_secs(30);
/// How often at most a unit's loss is said while it goes on.
const SAY_EVERY: Duration = Duration::from_secs(600);
/// How long no look sees a loss before it is over.
const OVER_AFTER: Duration = Duration::from_secs(30);
/// How long the stream goes unanswered, at least, before what came and went
/// meanwhile is said.
const MISSED: Duration = Duration::from_secs(5);

/// What the looks keep. None until the first one.
static SEEN: Mutex<Option<Looks>> = Mutex::new(None);
/// The runtime stops and its units have ended: the last look is due.
static LAST_LOOK: AtomicBool = AtomicBool::new(false);
/// What the last look had to say is said.
static LAST_SAID: AtomicBool = AtomicBool::new(false);

fn seen() -> MutexGuard<'static, Option<Looks>> {
    SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A durable consumer of the stream, as one look read it. Times are when the
/// stream stored a message, in nanoseconds since 1970.
struct Consumer {
    name: String,
    unit: String,
    /// The last sequence it was given, or starts after.
    given: u64,
    /// The oldest message that waits for it.
    since: Option<i64>,
    /// The first it was not given yet, where the looks say what goes.
    undelivered: Option<(u64, i64)>,
    /// When it was made, and what it takes: another one counts its
    /// deliveries from 1, or passes over other messages.
    made: String,
    /// The first message it was given anew since the last look, if heard.
    first_given: Option<(u64, i64)>,
    /// How many wait for it, not delivered yet.
    pending: u64,
    /// The number of its last delivery, from 1.
    number: u64,
    /// The subjects it takes: none for all.
    filters: Vec<String>,
    /// The delivery numbers of the copies that this process took, up to
    /// `number`.
    copies: Vec<u64>,
    /// How many of its subjects came after all that waited at the last look,
    /// asked before the consumer was read.
    came_after: Option<u64>,
    /// The stream's last sequence, read just after the consumer, where it was
    /// asked so.
    last: Option<u64>,
    /// How many wait for it: not delivered yet, or not acked.
    waiting: u64,
    /// Its unit holds a message for a system that is down.
    held: bool,
    /// The server that leads it, where it has more than one copy.
    leader: Option<String>,
    /// What the stream has for it after what it was given, where it was asked.
    ahead: Ahead,
}

/// The first message of a consumer's subjects after all that it was given, as
/// the stream says it: a consumer can say that it has nothing to give, from a
/// copy of the stream that does not move.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Ahead {
    #[default]
    NotAsked,
    /// Asked and not answered: what was known stands.
    Unknown,
    Nothing,
    Holds { seq: u64, stored: i64 },
}

/// A consumer that has nothing to give while the stream has a message for it.
struct Unfed {
    unit: String,
    made: String,
    given: u64,
    /// When the first message that waits was stored.
    stored: i64,
    leader: String,
    /// Seen at one look: a second one says that it is not given.
    starved: bool,
    /// When another leader was last asked for.
    asked: Option<Instant>,
}

/// How long after another leader was asked for it is asked for again.
const ASK_AGAIN_AFTER: Duration = Duration::from_secs(300);
/// The time to the next look while a consumer may be starved, or has just been
/// found so.
pub(crate) const STREAM_LOOK_AGAIN: Duration = Duration::from_secs(5);
/// For how long after it was asked for a leader the looks stay that close.
const CLOSE_LOOKS: Duration = Duration::from_secs(60);

/// What a look keeps of a consumer that messages wait for.
struct Waited {
    made: String,
    /// The first that waited: its sequence, and when it was stored.
    seq: u64,
    stored: i64,
    pending: u64,
    number: u64,
    given: u64,
    /// The stream's last sequence once the consumer was read: none that
    /// waited is past it. What came in between passes for what waited.
    last: u64,
    filters: Vec<String>,
}

/// Of the messages that waited at a look, how many at least were never given,
/// by the count: each was given since, or waits still, or neither. `now` is
/// the same consumer at the next look, `first_seq` the stream's first message
/// before it was read. What is not known only lowers this: a copy that another
/// instance took counts as a message given.
fn never_given(was: &Waited, now: &Consumer, first_seq: u64) -> u64 {
    // nothing left the stream past what it had been given
    if first_seq <= was.given + 1 {
        return 0;
    }
    let Some(delivered) = now.number.checked_sub(was.number) else { return 0 };
    let copies = now.copies.iter().filter(|&&copy| copy > was.number).count() as u64;
    // one that is past what waited was given of what came after it, at least
    // what of that no longer waits: those deliveries are not of what waited
    let later = match now.came_after {
        Some(came) if now.given > was.last => came.saturating_sub(now.pending),
        _ => 0,
    };
    let delivered = delivered.saturating_sub(copies).saturating_sub(later);
    // none once it was given the last of them
    let room = was.last.saturating_sub(now.given.max(first_seq - 1));
    let still = now.pending.saturating_sub(now.came_after.unwrap_or(0)).min(room);
    was.pending.saturating_sub(delivered).saturating_sub(still)
}

/// What was seen of a loss: the first and last time it is certain of, and how
/// many messages at least went.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Loss {
    from: i64,
    to: i64,
    messages: u64,
}

impl Loss {
    /// One loss that covers both: `messages` adds up.
    fn and(self, other: Loss) -> Loss {
        let messages = self.messages.saturating_add(other.messages);
        Loss { from: self.from.min(other.from), to: self.to.max(other.to), messages }
    }
}

#[derive(Default)]
struct Unit {
    since: Option<i64>,
    /// How many messages wait for it.
    messages: u64,
    /// How long its oldest had waited at the last look.
    age: Option<i64>,
    /// Said to be behind, and it has not caught up.
    behind: bool,
    /// Said to have waited long, and something still does.
    long: bool,
    /// The last loss seen.
    let_go: Option<Loss>,
    looks_that_saw: u64,
    /// Of the loss that goes on, what no line said yet, when a line last
    /// spoke of it, and when a look last saw it.
    unsaid: Option<Loss>,
    said: Option<Instant>,
    saw: Option<Instant>,
}

/// When the stream last answered, and the last sequence it had then.
struct Reached {
    at: Instant,
    time: i64,
    last_seq: u64,
    created: Option<i64>,
}

#[derive(Default)]
struct Looks {
    /// The stream has a limit: what it lets go of is looked for.
    limited: bool,
    /// How long, in nanoseconds, the oldest message of a unit that is behind
    /// has waited, at least. 0: none is said.
    behind_after: i64,
    reached: Option<Reached>,
    /// Messages that came and went while the stream was not reached.
    unseen: u64,
    created: Option<i64>,
    /// The consumers that messages waited for, as the last look read them.
    undelivered: BTreeMap<String, Waited>,
    /// The stream's last sequence at the last look.
    last_seq: Option<u64>,
    /// By consumer, what it was when the stream had nothing for it, and up to
    /// which sequence: the next look asks from there.
    nothing_to: BTreeMap<String, (String, u64)>,
    /// By consumer, those that are not given what the stream has for them.
    unfed: BTreeMap<String, Unfed>,
    units: BTreeMap<String, Unit>,
    /// The consumers that the list of this look lacks, as those that elect a
    /// leader: what was kept of them is kept.
    missing: HashSet<String>,
    /// The unit of each consumer, as it was last read.
    unit_of: BTreeMap<String, String>,
}

#[derive(Debug, PartialEq)]
enum Event {
    Waiting { unit: String, since: i64 },
    Behind { unit: String, since: i64, messages: u64 },
    LetGo { unit: String, loss: Loss },
    Unseen { from: i64, to: i64, messages: u64 },
    Starved { unit: String, consumer: String, leader: String, since: i64 },
    /// What `leader` leads beside a consumer that it starves.
    LedToo { leader: String, consumers: Vec<String> },
    Fed { unit: String, consumer: String },
    /// `since` in seconds since 1970.
    Silent { unit: String, folder: String, since: u64 },
}

impl Looks {
    /// What each consumer has after what it was given says whether the bus
    /// gives it its messages. A message that the stream held at the look before
    /// and that a consumer with nothing to give was not given, at this look and
    /// at the one before, on the same sequence: it is starved. Judged by
    /// sequences, whatever the time between two looks.
    fn feeds(&mut self, last_seq: u64, read: &[Consumer], at: Instant) -> Vec<Event> {
        let before = self.last_seq.replace(last_seq);
        let mut was = std::mem::take(&mut self.unfed);
        let mut events = Vec::new();
        for consumer in read {
            let mut known = was.remove(&consumer.name);
            // one made again under the name is another consumer
            if let Some(former) = known.take_if(|known| known.made != consumer.made).filter(|former| former.starved) {
                events.push(Event::Fed { unit: former.unit, consumer: consumer.name.clone() });
            }
            match consumer.ahead {
                Ahead::Nothing => {
                    self.nothing_to.insert(consumer.name.clone(), (consumer.made.clone(), last_seq.max(consumer.given)));
                }
                Ahead::Holds { .. } => {
                    self.nothing_to.remove(&consumer.name);
                }
                _ => {}
            }
            let fed = |known: &Unfed| consumer.given > known.given || consumer.ahead == Ahead::Nothing;
            let now = match known {
                Some(known) if known.starved && fed(&known) => {
                    events.push(Event::Fed { unit: known.unit, consumer: consumer.name.clone() });
                    None
                }
                Some(mut known) if known.starved => {
                    known.leader = consumer.leader.clone().unwrap_or(known.leader);
                    Some(known)
                }
                known if consumer.ahead == Ahead::Unknown => known,
                known => match (consumer.ahead, &consumer.leader) {
                    (Ahead::Holds { seq, stored }, Some(leader))
                        if consumer.pending == 0 && before.is_some_and(|before| seq <= before) =>
                    {
                        let starved = known.is_some_and(|known| known.given == consumer.given);
                        let (unit, made, given) = (consumer.unit.clone(), consumer.made.clone(), consumer.given);
                        Some(Unfed { unit, made, given, stored, leader: leader.clone(), starved, asked: None })
                    }
                    _ => None,
                },
            };
            if let Some(mut unfed) = now {
                if unfed.starved && unfed.asked.is_none_or(|asked| at.saturating_duration_since(asked) >= ASK_AGAIN_AFTER) {
                    unfed.asked = Some(at);
                    let (unit, consumer) = (unfed.unit.clone(), consumer.name.clone());
                    events.push(Event::Starved { unit, consumer, leader: unfed.leader.clone(), since: unfed.stored });
                }
                self.unfed.insert(consumer.name.clone(), unfed);
            }
        }
        // a consumer that is gone is no longer waited for
        for (consumer, gone) in was {
            if self.missing.contains(&consumer) {
                self.unfed.insert(consumer, gone);
            } else if gone.starved {
                events.push(Event::Fed { unit: gone.unit, consumer });
            }
        }
        let missing = &self.missing;
        self.nothing_to.retain(|name, _| missing.contains(name) || read.iter().any(|consumer| &consumer.name == name));
        let led = self.led_too(&events, read);
        events.extend(led);
        events
    }

    /// The consumers that the leaders of those found starved at this look lead
    /// too: what starves one is its leader's copy of the stream, which all of
    /// them read. Each is led elsewhere from here on, and a doubt about it
    /// begins again.
    fn led_too(&mut self, events: &[Event], read: &[Consumer]) -> Vec<Event> {
        let leaders: std::collections::BTreeSet<&String> = events
            .iter()
            .filter_map(|event| match event {
                Event::Starved { leader, .. } => Some(leader),
                _ => None,
            })
            .collect();
        let mut led_too = Vec::new();
        for leader in leaders {
            let led = read.iter().filter(|consumer| consumer.leader.as_ref() == Some(leader));
            let fed = led.filter(|consumer| self.unfed.get(&consumer.name).is_none_or(|unfed| !unfed.starved));
            let consumers: Vec<String> = fed.map(|consumer| consumer.name.clone()).collect();
            self.unfed.retain(|name, _| !consumers.contains(name));
            if !consumers.is_empty() {
                led_too.push(Event::LedToo { leader: leader.clone(), consumers });
            }
        }
        led_too
    }

    /// What the next look asks of the stream for its consumers.
    fn to_ask(&self) -> ToAsk {
        let starved = self.unfed.iter().filter(|(_, unfed)| unfed.starved).map(|(name, _)| name.clone());
        ToAsk { before: self.last_seq, starved: starved.collect(), nothing_to: self.nothing_to.clone() }
    }

    /// Whether the next look comes [`STREAM_LOOK_AGAIN`] after this one.
    fn looks_closely(&self, at: Instant) -> bool {
        self.unfed.values().any(|unfed| {
            !unfed.starved || unfed.asked.is_none_or(|asked| at.saturating_duration_since(asked) < CLOSE_LOOKS)
        })
    }

    /// The stream answers, `pause` being the time planned since it last did.
    /// What came and went in a longer silence was seen by no look, and whose it
    /// was cannot be known: the stream forgets a subject with its messages.
    fn reached(&mut self, stream: &bus::StreamState, pause: Duration, now: i64, at: Instant) -> Option<Event> {
        let (last_seq, created) = (stream.last_seq, stream.created);
        let was = self.reached.replace(Reached { at, time: now, last_seq, created })?;
        let silent = at.saturating_duration_since(was.at) > (pause * 2).max(MISSED);
        // the servers of a cluster can each say another time for one stream
        let same = match (was.created, created) {
            (Some(was), Some(is)) => was.abs_diff(is) <= 5_000_000_000,
            (was, is) => was == is,
        };
        let messages = stream.first_seq.saturating_sub(was.last_seq.saturating_add(1));
        (silent && same && messages > 0).then(|| {
            self.unseen += messages;
            Event::Unseen { from: was.time, to: now, messages }
        })
    }

    /// The consumers of which the next look asks what came after what waited:
    /// those that the stream, `now`, let go of something past.
    fn gone_past(&self, now: &bus::StreamState) -> Due {
        let past = self.undelivered.iter().filter(|(_, was)| now.first_seq > was.given + 1);
        past.map(|(name, was)| (name.clone(), (was.filters.clone(), was.last + 1))).collect()
    }

    /// Take in what the stream and its consumers are now, and give what there
    /// is to say.
    fn look(
        &mut self,
        stream: &bus::StreamState,
        after: &bus::StreamState,
        read: &[Consumer],
        now: i64,
        at: Instant,
    ) -> Vec<Event> {
        // the sequences of a stream made again say nothing of this one
        if self.created != stream.created {
            self.undelivered.clear();
            (self.last_seq, self.nothing_to) = (None, BTreeMap::new());
            self.created = stream.created;
        }
        let mut before = std::mem::take(&mut self.undelivered);
        // a unit that has a consumer missing is not judged by the others alone
        let blind: std::collections::BTreeSet<String> = self.missing.iter().filter_map(|name| self.unit_of.get(name)).cloned().collect();
        let missing = &self.missing;
        self.unit_of.retain(|name, _| missing.contains(name));
        self.unit_of.extend(read.iter().map(|consumer| (consumer.name.clone(), consumer.unit.clone())));
        let judged = self.units.iter_mut().filter(|(name, _)| !blind.contains(*name));
        judged.for_each(|(_, unit)| (unit.since, unit.messages) = (None, 0));
        let mut held: HashSet<&str> = HashSet::new();
        // one loss a look for a unit, whatever says it
        let mut lost: BTreeMap<&str, Loss> = BTreeMap::new();
        for consumer in read {
            let unit = self.units.entry(consumer.unit.clone()).or_default();
            if !blind.contains(&consumer.unit) {
                unit.since = unit.since.into_iter().chain(consumer.since).min();
                unit.messages = unit.messages.saturating_add(consumer.waiting);
            }
            if consumer.held {
                held.insert(&consumer.unit);
            }
            if let Some(was) = before.get(&consumer.name).filter(|was| was.made == consumer.made) {
                // Deliveries come in the stream's order: a first new one past
                // `seq` says that `seq` was never given
                let first = match was.seq > consumer.given {
                    true => Some(stream.first_stored.unwrap_or(was.stored)),
                    false => consumer.first_given.filter(|&(first, _)| first > was.seq).map(|(_, at)| at),
                };
                let first = first.filter(|_| was.seq < stream.first_seq);
                // and the count says it of those behind `seq`
                let counted = never_given(was, consumer, stream.first_seq);
                let behind = (counted > 0).then(|| after.first_stored.unwrap_or(was.stored));
                if let Some(to) = first.into_iter().chain(behind).max() {
                    // the first delivery alone says that one went
                    let loss = Loss { from: was.stored, to: to.max(was.stored), messages: counted.max(1) };
                    lost.entry(&consumer.unit).and_modify(|seen| *seen = seen.and(loss)).or_insert(loss);
                }
            }
            if let Some((seq, stored)) = consumer.undelivered {
                let (made, pending, number, given) = (consumer.made.clone(), consumer.pending, consumer.number, consumer.given);
                let filters = consumer.filters.clone();
                let last = consumer.last.unwrap_or(after.last_seq);
                let waited = Waited { made, seq, stored, pending, number, given, last, filters };
                self.undelivered.insert(consumer.name.clone(), waited);
            }
        }
        for name in &self.missing {
            if let Some(was) = before.remove(name) {
                self.undelivered.insert(name.clone(), was);
            }
        }
        for (name, loss) in lost {
            let Some(unit) = self.units.get_mut(name) else { continue };
            unit.let_go = Some(loss);
            unit.looks_that_saw += 1;
            unit.unsaid = Some(unit.unsaid.map_or(loss, |unsaid| unsaid.and(loss)));
            unit.saw = Some(at);
        }
        self.units.retain(|name, unit| unit.looks_that_saw > 0 || blind.contains(name) || read.iter().any(|c| &c.unit == name));
        let fed = self.feeds(stream.last_seq, read, at);
        let half = i64::try_from(stream.max_age.as_nanos() / 2).unwrap_or(i64::MAX);
        let mut events = Vec::new();
        for (name, unit) in &mut self.units {
            // at once, every ten minutes while it goes on, and once it is over
            let over = unit.saw.is_none_or(|saw| at.saturating_duration_since(saw) >= OVER_AFTER);
            if over || unit.said.is_none_or(|said| at.saturating_duration_since(said) >= SAY_EVERY) {
                if let Some(loss) = unit.unsaid.take() {
                    events.push(Event::LetGo { unit: name.clone(), loss });
                    unit.said = Some(at);
                }
            }
            if over {
                unit.said = None;
            }
            if blind.contains(name) {
                continue;
            }
            let long = unit.since.filter(|&since| half > 0 && now.saturating_sub(since) > half);
            if let Some(since) = long.filter(|_| !unit.long) {
                events.push(Event::Waiting { unit: name.clone(), since });
            }
            unit.long = long.is_some();
            let age = unit.since.map(|since| now.saturating_sub(since));
            let before = std::mem::replace(&mut unit.age, age);
            let late = self.behind_after > 0 && age.is_some_and(|age| age > self.behind_after);
            // caught up well under the mark: one that hovers around it is said once
            unit.behind &= age.is_some_and(|age| age > self.behind_after / 10);
            // one that catches up is not said, nor one that says it holds
            let grows = before.is_some() && age > before;
            if let Some(since) = unit.since.filter(|_| late && grows && !unit.behind && !held.contains(name.as_str())) {
                events.push(Event::Behind { unit: name.clone(), since, messages: unit.messages });
                unit.behind = true;
            }
        }
        // after what is said of a unit that is behind: a starved one is said of
        // itself, and its oldest message waits all the same
        for unfed in self.unfed.values().filter(|unfed| unfed.starved) {
            if let Some(unit) = self.units.get_mut(&unfed.unit) {
                unit.since = unit.since.into_iter().chain([unfed.stored]).min();
            }
        }
        events.extend(fed);
        events
    }

    /// What no line said yet, taken as the runtime stops.
    fn unsaid(&mut self) -> Vec<Event> {
        let units = self.units.iter_mut();
        units.filter_map(|(name, unit)| Some(Event::LetGo { unit: name.clone(), loss: unit.unsaid.take()? })).collect()
    }
}

/// The log's line of what a unit lost.
fn let_go_line(unit: &str, Loss { from, to, messages }: Loss) {
    eprintln!(
        "[vejas] {unit}: the stream let go of messages that waited for it, stored from {} to {}: they are lost to it, {messages} of them at least",
        iso(from),
        iso(to)
    );
}

fn iso(nanos: i64) -> String {
    iso8601_utc(u64::try_from(nanos / 1_000_000_000).unwrap_or(0))
}

/// A unit that the files give, as [`units_of`] needs it.
struct Declared {
    unit: String,
    place: String,
    durable: String,
    /// The consumers through which it reads now, where it says them.
    reads: Vec<String>,
}

/// The unit of each consumer in `all`: None for the consumer of a holding that
/// nobody reads, as another one replaced it or the rule has no state any more,
/// and for one that a renamed unit left behind: it reads what comes itself. One
/// that a unit keeps for a subject it reads no more is not in it, as that of a
/// unit that was removed.
fn units_of(all: &[Value], declared: &[Declared]) -> HashMap<String, Option<String>> {
    let left_behind = all.iter().filter(|c| c["config"]["metadata"]["vejas_now"].is_string());
    let mut of: HashMap<String, Option<String>> = left_behind.filter_map(|c| Some((c["name"].as_str()?.to_string(), None))).collect();
    for Declared { unit, place, durable, reads } in declared {
        let mine = unit_consumers(all, unit, place, durable);
        let newest = mine.iter().find(|c| c.holding.is_some()).map(|c| c.name.clone());
        // only a version without state says its text on a consumer
        let says_text = |name: &str| {
            all.iter().any(|c| c["name"] == name && c["config"]["metadata"]["vejas_text"].is_string())
        };
        let stateless = mine.iter().any(|c| says_text(&c.name));
        let kept = |c: &UnitConsumer| c.holding.is_none() && !reads.is_empty() && !reads.contains(&c.name);
        for consumer in mine.into_iter().filter(|c| !kept(c)) {
            let read = consumer.holding.is_none() || (!stateless && Some(&consumer.name) == newest.as_ref());
            of.insert(consumer.name, read.then(|| unit.clone()));
        }
    }
    of
}

/// What a look asks the bus to tell the next one, by consumer: the ack of the
/// first new delivery after it.
type Asked = BTreeMap<String, bus::Subscription>;

/// By consumer, its subjects and the first sequence past all that waited for
/// it at the last look.
type Due = BTreeMap<String, (Vec<String>, u64)>;

/// What a look asks of a consumer of [`Looks::gone_past`].
trait Beside {
    type Info;
    /// How many messages of its subjects came after all that waited.
    fn came_after(&mut self) -> Option<u64>;
    fn consumer(&mut self) -> Option<Self::Info>;
    fn last_seq(&mut self) -> Option<u64>;
}

/// Ask the three beside each other, in this order: what comes between two of
/// them only makes a loss smaller, by what comes in some milliseconds. What
/// came after says nothing without the consumer read after it.
fn beside<B: Beside>(ask: &mut B) -> (Option<u64>, Option<B::Info>, Option<u64>) {
    let came_after = ask.came_after();
    let consumer = ask.consumer();
    (came_after.filter(|_| consumer.is_some()), consumer, ask.last_seq())
}

struct Asking<'a> {
    js: &'a bus::JetStream,
    stream: &'a str,
    name: &'a str,
    filters: &'a [String],
    start: u64,
}

impl Beside for Asking<'_> {
    type Info = Value;

    fn came_after(&mut self) -> Option<u64> {
        self.js.pending_from(self.stream, self.filters, self.start).ok()
    }

    fn consumer(&mut self) -> Option<Value> {
        self.js.consumer_info(self.stream, self.name).ok()
    }

    fn last_seq(&mut self) -> Option<u64> {
        self.js.stream_fill(self.stream).ok().flatten().map(|fill| fill.state.last_seq)
    }
}

/// What a look is to ask of the stream for the consumers, from the look before.
#[derive(Default)]
struct ToAsk {
    /// The stream's last sequence then.
    before: Option<u64>,
    starved: HashSet<String>,
    nothing_to: BTreeMap<String, (String, u64)>,
}

/// The durable consumers of `stream`, with what waits for each, what came
/// after for those that are `due`, and what the last look heard of what it
/// `asked`.
fn read(
    js: &bus::JetStream,
    stream: &str,
    registry: &Registry,
    asked: &mut Asked,
    due: &Due,
    to_ask: &ToAsk,
    limited: bool,
) -> Result<(Vec<Consumer>, Asked, Vec<String>), String> {
    let bus::ConsumerList { consumers: all, missing } = js.consumers(stream)?;
    let units: Vec<(String, String)> = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .filter(|handle| !handle.removed.load(Ordering::SeqCst))
        .map(|handle| (handle.spec.name.clone(), reads(&handle.spec)))
        .collect();
    // after the registry is let go of
    let declared = units.into_iter().map(|(unit, durable)| {
        let (place, reads) = (connectors::places::FILES.known(&unit), vejas_connector::left::read_through(&unit));
        Declared { unit, place, durable, reads }
    });
    let declared: Vec<Declared> = declared.collect();
    let of = units_of(&all, &declared);
    let mut read = Vec::new();
    let mut asks = Asked::new();
    for listed in all.iter().filter(|info| info["config"]["durable_name"].is_string()) {
        let Some(name) = listed["name"].as_str() else { continue };
        let unit = match of.get(name) {
            Some(Some(unit)) => unit.clone(),
            Some(None) => continue,
            // without a limit, only the units are looked at
            None if limited => name.to_string(),
            None => continue,
        };
        // one that is due is read again, beside what is asked of it
        let asked_beside = due.get(name).map(|(filters, start)| beside(&mut Asking { js, stream, name, filters, start: *start }));
        let (came_after, fresh, last) = asked_beside.unwrap_or_default();
        let info = fresh.as_ref().unwrap_or(listed);
        let count = |value: &Value| value.as_u64().unwrap_or(0);
        let floor = bus::consumer_floor(info);
        // a replicated consumer may not say what is below its start
        let given = count(&info["delivered"]["stream_seq"])
            .max(floor)
            .max(count(&info["config"]["opt_start_seq"]).saturating_sub(1));
        let pending = count(&info["num_pending"]);
        let own = bus::filters_of(&info["config"]);
        let filters = if own.is_empty() { vec![">".to_string()] } else { own.clone() };
        let first_after = |seq: u64| -> Result<Option<(u64, i64)>, String> {
            let mut first: Option<(u64, i64)> = None;
            for filter in &filters {
                if let Some(message) = js.next_message(stream, filter, seq.saturating_add(1))? {
                    let found = message.stored.map(|stored| (message.sequence, stored));
                    first = first.into_iter().chain(found).min();
                }
            }
            Ok(first)
        };
        let waiting = pending.saturating_add(count(&info["num_ack_pending"]));
        let waits = waiting > 0;
        let since = if waits { first_after(floor)?.map(|(_, stored)| stored) } else { None };
        // A detect unit with state names itself on its consumers, which are not
        // those of a subject: its reader says what it lost
        let own_words = unit.starts_with("detect:")
            && info["config"]["metadata"]["vejas_unit"].is_string()
            && !is_of_subject(&durable_of(&Kind::Detect, &unit), name);
        // what goes undelivered is looked for under a limit alone
        let undelivered = if limited && pending > 0 && !own_words { first_after(given)? } else { None };
        let made = format!("{} {filters:?}", info["created"]);
        // asked after `undelivered` was read: what is delivered first is it, or
        // it was let go of
        if undelivered.is_some() {
            if let Ok(ask) = js.first_new_ack(stream, name, count(&info["delivered"]["consumer_seq"])) {
                asks.insert(name.to_string(), ask);
            }
        }
        let first_given = asked.get_mut(name).and_then(bus::Subscription::acked);
        let number = count(&info["delivered"]["consumer_seq"]);
        let copies = copies::taken(name, &made, number);
        // a consumer with one copy is on the server that has its stream's
        let copied = info["cluster"]["replicas"].as_array().is_some_and(|others| !others.is_empty());
        let leader = info["cluster"]["leader"].as_str().filter(|_| copied).map(str::to_string);
        let idle = pending == 0 && to_ask.before.is_some_and(|before| given < before);
        let mut ahead = Ahead::NotAsked;
        if leader.is_some() && (idle || to_ask.starved.contains(name)) {
            // nothing was there up to where the last looks asked
            let clear = to_ask.nothing_to.get(name).filter(|(was, _)| *was == made).map_or(0, |&(_, to)| to);
            ahead = match first_after(given.max(clear)) {
                Ok(Some((seq, stored))) => Ahead::Holds { seq, stored },
                Ok(None) => Ahead::Nothing,
                Err(_) => Ahead::Unknown,
            };
        }
        let name = name.to_string();
        let held = health::held(&unit);
        read.push(Consumer { name, unit, given, since, undelivered, made, first_given, pending, number, filters: own, copies, came_after, last, waiting, held, leader, ahead });
    }
    Ok((read, asks, missing))
}

/// The key of a starved consumer's trouble, in its unit's health.
fn starved_key(consumer: &str) -> String {
    format!("starved:{consumer}")
}

/// The server that is asked to lead a consumer in the place of `led`: the
/// stream's leader, which holds all that is stored, or, when that one leads the
/// consumer already, the first of the stream's copies that are up to date.
fn preferred(led: &str, stream_leader: Option<String>, current: Vec<String>) -> Option<String> {
    stream_leader.into_iter().chain(current).find(|server| server != led)
}

/// Ask for another leader of `consumer`, which `led` leads: what was asked, in
/// the words of the line. Several instances that ask prefer the same server.
fn ask_another_leader(js: &bus::JetStream, stream: &str, consumer: &str, led: &str) -> String {
    let by_hand = format!("ask for another leader with: nats consumer cluster step-down {stream} {consumer}");
    // one that has another leader by now is looked at again first
    match js.consumer_info(stream, consumer) {
        Ok(info) if info["cluster"]["leader"].as_str() != Some(led) => return "another server leads it by now".into(),
        _ => {}
    }
    let copies = match js.stream_copies(stream) {
        Ok(copies) => copies,
        Err(why) => return format!("the stream's copies cannot be asked ({why}); {by_hand}"),
    };
    let Some(other) = preferred(led, copies.0, copies.1) else {
        return format!("no other copy of the stream is up to date; {by_hand}");
    };
    match js.consumer_step_down(stream, consumer, &other) {
        Ok(()) => format!("{other} is asked to lead it"),
        Err((true, why)) => format!("the bus refuses that {other} leads it ({why}); {by_hand}"),
        Err((false, why)) => format!("no answer to the request for {other} to lead it ({why}); {by_hand}"),
    }
}

/// Ask for another leader of `consumers`, which `led` led at this look beside
/// one that it starves: the line that says so, when it leads one of them still.
fn ask_another_leader_too(js: &bus::JetStream, stream: &str, led: &str, consumers: &[String]) -> Option<String> {
    // another instance may have asked already
    let now = js.consumers(stream).ok()?.consumers;
    let still = |name: &String| now.iter().any(|info| info["name"] == name.as_str() && info["cluster"]["leader"] == led);
    let consumers: Vec<&String> = consumers.iter().filter(|name| still(name)).collect();
    if consumers.is_empty() {
        return None;
    }
    let too = |what: String| Some(format!("{led} leads other consumers of {stream} too: {what}"));
    let (leader, current) = match js.stream_copies(stream) {
        Ok(copies) => copies,
        Err(why) => return too(format!("the stream's copies cannot be asked ({why})")),
    };
    let Some(other) = preferred(led, leader, current) else {
        return too("no other copy of the stream is up to date".into());
    };
    let (mut asked, mut failed) = (Vec::new(), Vec::new());
    for consumer in consumers {
        match js.consumer_step_down(stream, consumer, &other) {
            Ok(()) => asked.push(consumer.as_str()),
            Err((answered, why)) => {
                failed.push(format!("the request for {other} to lead {consumer} fails ({why})"));
                // the next one would wait as long
                if !answered {
                    break;
                }
            }
        }
    }
    let asked = (!asked.is_empty()).then(|| format!("{other} is asked to lead {}", asked.join(", ")));
    too(asked.into_iter().chain(failed).collect::<Vec<_>>().join("; "))
}

/// Say an event: a line, and the event on `<root>.dlq.events`.
fn say(js: &bus::JetStream, stream: &str, state: &bus::StreamState, event: Event) {
    let age = state.max_age.as_secs();
    let mut said = json!({"ts": now_secs()});
    let (transition, unit, first) = match event {
        Event::Unseen { from, to, messages } => {
            let elsewhere = if cluster::clustered() { ", unless another instance ran them" } else { "" };
            eprintln!(
                "[vejas] the bus was not reached from {} to {}: up to {messages} messages came to the stream {stream} and were let go of meanwhile: the units that read them may not have been given them{elsewhere}",
                iso(from),
                iso(to)
            );
            said["from"] = iso(from).into();
            said["to"] = iso(to).into();
            said["messages"] = messages.into();
            ("unseen", None, from)
        }
        Event::Waiting { unit, since } => {
            let goes = iso(since.saturating_add(i64::try_from(state.max_age.as_nanos()).unwrap_or(i64::MAX)));
            eprintln!(
                "[vejas] {unit}: its oldest message waits since {}; the stream, which keeps a message for {age} s, lets go of it at {goes}",
                iso(since)
            );
            said["since"] = iso(since).into();
            said["gone_at"] = goes.into();
            ("waiting", Some(unit), since)
        }
        Event::Behind { unit, since, messages } => {
            eprintln!("[vejas] {unit}: its oldest message waits since {}, {messages} wait", iso(since));
            said["since"] = iso(since).into();
            said["messages"] = messages.into();
            ("behind", Some(unit), since)
        }
        Event::LetGo { unit, loss } => {
            let_go_line(&unit, loss);
            let Loss { from, to, messages } = loss;
            said["from"] = iso(from).into();
            said["to"] = iso(to).into();
            said["messages"] = messages.into();
            ("let_go", Some(unit), from)
        }
        Event::Starved { unit, consumer, leader, since } => {
            let asked = ask_another_leader(js, stream, &consumer, &leader);
            eprintln!(
                "[vejas] {unit}: the bus gives its consumer {consumer}, which {leader} leads, nothing, though a message has waited for it since {}: {asked}",
                iso(since)
            );
            said["consumer"] = consumer.into();
            said["server"] = leader.into();
            said["since"] = iso(since).into();
            ("starved", Some(unit), since)
        }
        Event::LedToo { leader, consumers } => {
            if let Some(line) = ask_another_leader_too(js, stream, &leader, &consumers) {
                eprintln!("[vejas] {line}");
            }
            return;
        }
        Event::Silent { unit, folder, since } => {
            // its line was written when the folder was found silent
            said["since"] = iso8601_utc(since).into();
            said["folder"] = folder.into();
            ("silent", Some(unit), i64::try_from(since).unwrap_or(i64::MAX))
        }
        Event::Fed { unit, consumer } => {
            health::trouble(&unit, &starved_key(&consumer), None);
            eprintln!("[vejas] {unit}: its consumer {consumer} no longer waits for the bus to give it its messages");
            return;
        }
    };
    let of = unit.as_deref().unwrap_or_default();
    let id = format!("{stream}:{}:{transition}:{of}:{first}", state.created.unwrap_or(0));
    said["transition"] = transition.into();
    if let Some(unit) = unit {
        said["unit"] = unit.into();
    }
    let envelope = vejas_connector::Envelope { id: Some(id), ..Default::default() };
    let subject = format!("{}.dlq.events", names::here().root);
    if let Err(refused) = js.publish_carrying(&subject, serde_json::to_vec(&said).unwrap_or_default(), &envelope) {
        eprintln!("[vejas] the {transition} event not published: {}", refused.error);
    }
}

/// Keep that the stream answers, and say what went by if it was silent long.
fn reach(js: &bus::JetStream, stream: &str, state: &bus::StreamState, pause: Duration) {
    let now = i64::try_from(vejas_connector::span::now_nanos()).unwrap_or(i64::MAX);
    let unseen = seen().get_or_insert_with(Looks::default).reached(state, pause, now, Instant::now());
    if let Some(event) = unseen {
        say(js, stream, state, event);
    }
}

/// The time between two looks: a tenth of what the stream keeps when that is
/// less than [`STREAM_LOOK_EVERY`], one second at least. It keeps the age limit, and,
/// with a limit in messages or bytes, what came since its first message was
/// stored, `held`.
fn every(max_age: Duration, held: Option<Duration>) -> Duration {
    let kept = Some(max_age).filter(|age| !age.is_zero()).into_iter().chain(held).min();
    kept.map_or(STREAM_LOOK_EVERY, |kept| (kept / 10).clamp(Duration::from_secs(1), STREAM_LOOK_EVERY))
}

/// Whether a tenth of what the stream holds came since the last look: with a
/// limit in messages or bytes, what came may have taken the place of what
/// waited.
fn burst(looked: u64, now: &bus::StreamState) -> bool {
    now.last_seq.saturating_sub(looked) >= (now.messages / 10).max(1)
}

/// What the thread keeps between two looks.
struct Watch {
    js: Option<bus::JetStream>,
    asked: Asked,
    /// The stream as the last look that told read it.
    state: Option<bus::StreamState>,
    /// The stream's last sequence at the last look, where a burst calls for one.
    looked: Option<u64>,
    pause: Duration,
    behind_after: i64,
    /// The folders that did not answer at the last look, by unit and path,
    /// with since when.
    silent: BTreeMap<(String, String), u64>,
    /// The events of those that no look with a bus has published yet.
    owed: Vec<Event>,
}

impl Watch {
    /// Say the folders that an operation has waited on for `behind_after`:
    /// asked of nobody, so that a bus that is away hides none.
    fn folders(&mut self) {
        let after = Duration::from_nanos(u64::try_from(self.behind_after).unwrap_or(0));
        let silent = connectors::silent::silent(after);
        // before those that are silent are said: a unit has one such trouble
        for (unit, folder) in self.silent.keys().filter(|of| !silent.contains_key(of)) {
            health::trouble(unit, "folder", None);
            eprintln!("[vejas] {unit}: the folder {folder} answers again");
        }
        for (of, since) in &silent {
            let (unit, folder) = of;
            let text = format!("the folder {folder} has not answered since {}", iso8601_utc(*since));
            if !self.silent.contains_key(of) {
                eprintln!("[vejas] {unit}: {text}");
                self.owed.push(Event::Silent { unit: unit.clone(), folder: folder.clone(), since: *since });
            }
            // said again at each look: a run of the unit that starts clears it
            health::trouble(unit, "folder", Some(&text));
        }
        self.silent = silent;
    }

    fn look(&mut self, registry: &Registry) {
        self.folders();
        let stream = &names::here().stream;
        if self.js.is_none() {
            self.js = bus::connect(&vejas_connector::bus_url!()).ok().map(|bus| bus.jetstream());
        }
        // a bus that does not answer leaves what was seen last
        let Some(js) = &self.js else { return };
        let Ok(Some(fill)) = js.stream_fill(stream) else { return };
        let next_for_room = room::look(js, stream, &fill);
        let state = fill.state;
        for event in std::mem::take(&mut self.owed) {
            say(js, stream, &state, event);
        }
        let now = i64::try_from(vejas_connector::span::now_nanos()).unwrap_or(i64::MAX);
        // a stream that refuses at its limit in messages or bytes lets go of
        // nothing by it
        let counted = (fill.max_msgs.is_some() || fill.max_bytes.is_some()) && !fill.refuses_new;
        let held = state.first_stored.filter(|_| counted);
        let limited = counted || !state.max_age.is_zero();
        let planned = self.pause;
        if limited {
            reach(js, stream, &state, planned);
        }
        self.pause = every(state.max_age, held.map(|first| Duration::from_nanos(now.saturating_sub(first).max(0) as u64)));
        if let Some(next) = next_for_room {
            self.pause = self.pause.min(next);
        }
        self.looked = None;
        copies::note_while(limited);
        // what was seen under a limit says nothing without one
        if seen().as_ref().is_some_and(|looks| looks.limited != limited) {
            for (consumer, unfed) in seen().take().map(|looks| looks.unfed).unwrap_or_default() {
                health::trouble(&unfed.unit, &starved_key(&consumer), None);
            }
            self.asked.clear();
        }
        // not under the lock while the bus answers
        let due = seen().as_ref().filter(|_| limited).map(|looks| looks.gone_past(&state)).unwrap_or_default();
        let to_ask = seen().as_ref().map(Looks::to_ask).unwrap_or_default();
        let Ok((consumers, mut asks, missing)) = read(js, stream, registry, &mut self.asked, &due, &to_ask, limited) else { return };
        // read again: past all that waited for what was read
        let after = if limited { js.stream_fill(stream).ok().flatten().map(|fill| fill.state) } else { None };
        if let Some(after) = &after {
            reach(js, stream, after, planned);
        }
        // kept with what this look read, or not at all
        if after.is_none() && limited {
            return;
        }
        asks.extend(missing.iter().filter_map(|name| self.asked.remove_entry(name)));
        self.asked = asks;
        let after = after.as_ref().unwrap_or(&state);
        self.looked = counted.then_some(after.last_seq);
        let mut seen = seen();
        let looks = seen.get_or_insert_with(Looks::default);
        (looks.limited, looks.behind_after) = (limited, self.behind_after);
        looks.missing = missing.into_iter().collect();
        let events = looks.look(&state, after, &consumers, now, Instant::now());
        // said again at each look: a run of the unit that starts clears it
        for (consumer, unfed) in looks.unfed.iter().filter(|(_, unfed)| unfed.starved) {
            let since = iso(unfed.stored);
            let text = format!("the bus gives its consumer {consumer}, led by {}, nothing: a message waits since {since}", unfed.leader);
            health::trouble(&unfed.unit, &starved_key(consumer), Some(&text));
        }
        if looks.looks_closely(Instant::now()) {
            self.pause = self.pause.min(STREAM_LOOK_AGAIN);
        }
        drop(seen);
        for event in events {
            say(js, stream, &state, event);
        }
        self.state = Some(state);
    }

    /// The last look, as the runtime stops, where the stream has a limit, and
    /// what no line said yet.
    fn end(&mut self, registry: &Registry) {
        if !seen().as_ref().is_some_and(|looks| looks.limited) {
            return;
        }
        self.look(registry);
        let unsaid = seen().as_mut().map(Looks::unsaid).unwrap_or_default();
        if let (Some(js), Some(state)) = (&self.js, &self.state) {
            for event in unsaid {
                say(js, &names::here().stream, state, event);
            }
        }
    }
}

/// The thread: a look at once, then every [`every`] ([`STREAM_LOOK_EVERY`] with no
/// limit), and, with a limit in
/// messages or bytes, after a [`burst`]. A last one as the runtime stops.
pub(crate) fn watch_what_waits(registry: &Registry) {
    let behind_after = environment::number("VEJAS_BEHIND_SECS").saturating_mul(1_000_000_000);
    let behind_after = i64::try_from(behind_after).unwrap_or(i64::MAX);
    // the units make the stream as they start: until it is seen, look again soon
    let pause = Duration::from_secs(1);
    let (silent, owed) = Default::default();
    let mut watch = Watch { js: None, asked: Asked::new(), state: None, looked: None, pause, behind_after, silent, owed };
    while RUNNING.load(Ordering::SeqCst) {
        watch.look(registry);
        let next = Instant::now() + watch.pause;
        let mut ask = Instant::now() + Duration::from_secs(1);
        while Instant::now() < next && RUNNING.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(200));
            if let (Some(js), Some(looked)) = (&watch.js, watch.looked.filter(|_| Instant::now() >= ask)) {
                ask = Instant::now() + Duration::from_secs(1);
                if matches!(js.stream_fill(&names::here().stream), Ok(Some(fill)) if burst(looked, &fill.state)) {
                    break;
                }
            }
        }
    }
    let stopping = Instant::now();
    while !LAST_LOOK.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(20));
    }
    // the wait for the units is no silence of the stream
    watch.pause = watch.pause.saturating_add(stopping.elapsed());
    watch.end(registry);
    LAST_SAID.store(true, Ordering::SeqCst);
}

/// As the runtime stops, before the bus is left: have the last look made and
/// said, and wait for it `within` that long, no longer.
pub(crate) fn say_what_is_unsaid(within: Duration) {
    LAST_LOOK.store(true, Ordering::SeqCst);
    let until = Instant::now() + within;
    while !LAST_SAID.load(Ordering::SeqCst) && Instant::now() < until {
        thread::sleep(Duration::from_millis(10));
    }
    // a bus that did not answer in time: the lines at least
    for event in seen().as_mut().map(Looks::unsaid).unwrap_or_default() {
        if let Event::LetGo { unit, loss } = event {
            let_go_line(&unit, loss);
        }
    }
}

/// What the topology says on a unit that reads the bus, and on every unit
/// while the stream has a limit.
pub(crate) fn say_what_waits(entry: &mut Value, name: &str) {
    if let Some(looks) = &*seen() {
        let unit = looks.units.get(name);
        if unit.is_some() || looks.limited {
            entry["waits_since"] = json!(unit.and_then(|u| u.since).map(iso));
            entry["waiting_messages"] = json!(unit.map_or(0, |u| u.messages));
        }
        if looks.limited {
            let let_go = unit.and_then(|u| u.let_go);
            entry["let_go"] = json!(let_go.map(|Loss { from, to, messages }| json!({"from": iso(from), "to": iso(to), "messages": messages})));
        }
    }
}

/// The units' lines of `/metrics`.
pub(crate) fn waiting_metrics(out: &mut String, esc: impl Fn(&str) -> String) {
    let Some(looks) = &*seen() else { return };
    if looks.limited {
        out.push_str("# HELP vejas_stream_unseen_total Messages that came to the stream and were let go of while the bus was not reached: at most that many were not given to the units that read them.\n");
        out.push_str("# TYPE vejas_stream_unseen_total counter\n");
        out.push_str(&format!("vejas_stream_unseen_total {}\n", looks.unseen));
    }
    let now = i64::try_from(vejas_connector::span::now_nanos()).unwrap_or(i64::MAX);
    out.push_str("# HELP vejas_unit_oldest_waiting_seconds How long the oldest message that waits for a unit has been in the stream.\n");
    out.push_str("# TYPE vejas_unit_oldest_waiting_seconds gauge\n");
    for (name, unit) in &looks.units {
        let waited = unit.since.map_or(0, |since| now.saturating_sub(since).max(0) / 1_000_000_000);
        out.push_str(&format!("vejas_unit_oldest_waiting_seconds{{unit=\"{}\"}} {waited}\n", esc(name)));
    }
    out.push_str("# HELP vejas_unit_waiting_messages How many messages wait for a unit, not delivered or not acked.\n");
    out.push_str("# TYPE vejas_unit_waiting_messages gauge\n");
    for (name, unit) in &looks.units {
        out.push_str(&format!("vejas_unit_waiting_messages{{unit=\"{}\"}} {}\n", esc(name), unit.messages));
    }
    if looks.limited {
        out.push_str("# HELP vejas_unit_unread_let_go_total Looks that saw the stream let go of messages that a unit was not given: at least one loss each.\n");
        out.push_str("# TYPE vejas_unit_unread_let_go_total counter\n");
        for (name, unit) in &looks.units {
            out.push_str(&format!("vejas_unit_unread_let_go_total{{unit=\"{}\"}} {}\n", esc(name), unit.looks_that_saw));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    fn stream(first_seq: u64, first_stored: Option<i64>, age: u64) -> bus::StreamState {
        bus::StreamState {
            first_seq,
            last_seq: 100,
            messages: 0,
            consumers: 1,
            max_age: Duration::from_secs(age),
            created: Some(1),
            first_stored,
        }
    }

    /// A consumer that was given up to `given`, with the message `next`, stored
    /// at that many seconds, waiting undelivered.
    fn consumer(given: u64, next: Option<(u64, i64)>) -> [Consumer; 1] {
        let undelivered = next.map(|(seq, at)| (seq, at * S));
        let since = undelivered.map(|(_, at)| at);
        let (made, first_given) = (String::new(), None);
        let (pending, number) = (0, 0);
        let (filters, copies, came_after, last) = (Vec::new(), Vec::new(), None, None);
        let (waiting, held) = (0, false);
        let (leader, ahead) = (None, Ahead::NotAsked);
        [Consumer { name: "flow_a".into(), unit: "flow:a".into(), given, since, undelivered, made, first_given, pending, number, filters, copies, came_after, last, waiting, held, leader, ahead }]
    }

    /// The event of a loss, its times in seconds.
    fn lost(from: i64, to: i64, messages: u64) -> Event {
        Event::LetGo { unit: "flow:a".into(), loss: Loss { from: from * S, to: to * S, messages } }
    }

    /// A look at a stream that does not move while it is read.
    fn look(looks: &mut Looks, state: &bus::StreamState, read: &[Consumer], now: i64, at: Instant) -> Vec<Event> {
        looks.look(state, state, read, now, at)
    }

    #[test]
    fn what_waits_more_than_half_the_age_limit_is_said_once() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let state = stream(1, Some(0), 100);
        assert_eq!(look(&mut looks, &state, &consumer(0, None), 60 * S, at), []);
        assert_eq!(look(&mut looks, &state, &consumer(0, Some((1, 20))), 60 * S, at), []);
        let waits = [Event::Waiting { unit: "flow:a".into(), since: 20 * S }];
        assert_eq!(look(&mut looks, &state, &consumer(0, Some((1, 20))), 71 * S, at), waits);
        assert_eq!(look(&mut looks, &state, &consumer(0, Some((2, 20))), 72 * S, at), []);
        // nothing waits that long any more, then something does again
        assert_eq!(look(&mut looks, &state, &consumer(2, None), 73 * S, at), []);
        assert_eq!(look(&mut looks, &state, &consumer(0, Some((3, 20))), 74 * S, at).len(), 1);
    }

    #[test]
    fn a_unit_behind_is_said_once_until_it_has_caught_up() {
        let (mut looks, at) = (Looks { behind_after: 600 * S, ..Looks::default() }, Instant::now());
        // no limit on the stream
        let state = stream(1, Some(0), 0);
        let mut at_look = |since: Option<i64>, now: i64, waiting: u64, held: bool| {
            let mut read = consumer(0, None);
            (read[0].since, read[0].waiting, read[0].held) = (since.map(|at| at * S), waiting, held);
            look(&mut looks, &state, &read, now * S, at)
        };
        let behind = |since: i64, messages| vec![Event::Behind { unit: "flow:a".into(), since: since * S, messages }];
        assert_eq!(at_look(Some(0), 700, 9, false), [], "the first look: nothing to compare with");
        assert_eq!(at_look(Some(200), 730, 9, false), [], "it catches up");
        assert_eq!(at_look(Some(200), 760, 8, true), [], "it says that it holds");
        assert_eq!(at_look(Some(200), 900, 170_000, false), behind(200, 170_000));
        assert_eq!(at_look(Some(200), 930, 170_001, false), [], "once");
        assert_eq!(at_look(Some(420), 960, 9, false), [], "nine minutes");
        assert_eq!(at_look(Some(200), 990, 170_002, false), [], "not caught up in between");
        assert_eq!(at_look(Some(990), 1020, 3, false), [], "caught up: less than a minute");
        assert_eq!(at_look(Some(900), 1500, 3, false), [], "ten minutes, not more");
        assert_eq!(at_look(Some(900), 1530, 4, false), behind(900, 4));
        assert_eq!(at_look(None, 1560, 0, false), []);
        assert_eq!(looks.units["flow:a"].messages, 0);
    }

    #[test]
    fn what_goes_undelivered_is_said_at_once_and_every_ten_minutes_at_most() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        // a limit in messages, with no age
        look(&mut looks, &stream(1, Some(10 * S), 0), &consumer(0, Some((1, 10))), 0, at);
        assert_eq!(look(&mut looks, &stream(5, Some(14 * S), 0), &consumer(0, Some((5, 14))), 0, at), [lost(10, 14, 1)]);
        assert_eq!(look(&mut looks, &stream(7, Some(16 * S), 0), &consumer(0, Some((7, 16))), 0, at), []);
        // nothing left in the stream: certain of the one seen alone
        assert_eq!(look(&mut looks, &stream(101, None, 0), &consumer(0, None), 0, at), []);
        // no look has seen a loss for 30 s: it is over, and the rest is said
        assert_eq!(look(&mut looks, &stream(101, None, 0), &consumer(0, None), 0, at + OVER_AFTER - Duration::from_millis(1)), []);
        assert_eq!(look(&mut looks, &stream(101, None, 0), &consumer(0, None), 0, at + OVER_AFTER), [lost(14, 16, 2)]);
        let unit = &looks.units["flow:a"];
        assert_eq!((unit.looks_that_saw, unit.let_go), (3, Some(Loss { from: 16 * S, to: 16 * S, messages: 1 })));
    }

    #[test]
    fn a_loss_that_goes_on_is_said_every_ten_minutes_and_the_rest_as_the_runtime_stops() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        look(&mut looks, &stream(1, Some(0), 0), &consumer(0, Some((1, 1))), 0, at);
        // a loss every 20 s: the message that waited is gone at the next look
        let mut said = Vec::new();
        for n in 1..=32u64 {
            let next = consumer(0, Some((n + 1, n as i64 + 1)));
            let events = look(&mut looks, &stream(n + 1, Some(0), 0), &next, 0, at + Duration::from_secs(20 * n));
            said.extend(events.into_iter().map(|event| (n, event)));
        }
        assert_eq!(said, [(1, lost(1, 1, 1)), (31, lost(2, 31, 30))]);
        assert_eq!(looks.unsaid(), [lost(32, 32, 1)]);
        assert_eq!(looks.unsaid(), [], "once");
    }

    #[test]
    fn a_message_given_between_two_looks_or_a_stream_made_again_is_no_loss() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        look(&mut looks, &stream(1, Some(0), 100), &consumer(0, Some((3, 1))), 0, at);
        // given, then gone: the unit has it
        assert_eq!(look(&mut looks, &stream(4, None, 100), &consumer(3, Some((4, 2))), 0, at), []);
        let again = bus::StreamState { created: Some(2), ..stream(9, None, 100) };
        assert_eq!(look(&mut looks, &again, &consumer(0, None), 0, at), []);
        assert_eq!(looks.units["flow:a"].looks_that_saw, 0);
    }

    #[test]
    fn a_first_new_delivery_past_what_waited_says_it_went() {
        // message 3, stored at 10 s, waited; the look after reads `first_seq`,
        // the consumer's place and the first message it was given since
        let look = |first_seq, given, first: Option<(u64, i64)>, made: &str| {
            let (mut looks, at) = (Looks::default(), Instant::now());
            look(&mut looks, &stream(1, Some(0), 100), &consumer(2, Some((3, 10))), 0, at);
            let mut now = consumer(given, None);
            now[0].first_given = first.map(|(seq, stored)| (seq, stored * S));
            now[0].made = made.into();
            look(&mut looks, &stream(first_seq, Some(20 * S), 100), &now, 0, at)
        };
        let lost = |to| vec![lost(10, to, 1)];
        assert_eq!(look(5, 9, Some((7, 30)), ""), lost(30), "given a later one, and 3 is gone");
        assert_eq!(look(5, 9, Some((3, 10)), ""), [], "given it");
        assert_eq!(look(3, 9, Some((7, 30)), ""), [], "3 is in the stream still");
        assert_eq!(look(5, 9, Some((7, 30)), "again"), [], "a consumer made again");
        assert_eq!(look(5, 9, None, ""), [], "nothing heard");
        assert_eq!(look(5, 2, None, ""), lost(20), "given nothing since");
    }

    /// What [`never_given`] says: at the first look the messages that wait,
    /// the last delivery, the message given last and the stream's last; at the
    /// next the stream's first, what waits, the last delivery, the message
    /// given last, the copies and what came after the first look's last.
    type Then<'a> = (u64, u64, u64, u64, &'a [u64], Option<u64>);
    fn never((pending, number, given, last): (u64, u64, u64, u64), then: Then) -> u64 {
        let was = Waited { made: String::new(), seq: given + 1, stored: 0, pending, number, given, last, filters: Vec::new() };
        let (first_seq, then_pending, then_number, then_given, copies, came_after) = then;
        let [mut now] = consumer(then_given, None);
        (now.pending, now.number, now.copies, now.came_after) = (then_pending, then_number, copies.to_vec(), came_after);
        never_given(&was, &now, first_seq)
    }

    #[test]
    fn what_the_count_says_was_never_given() {
        // a burst takes the place of all that waited
        assert_eq!(never((6000, 2000, 2000, 8000), (20_001, 8000, 2100, 2100, &[], None)), 5900, "a burst");
        // all that waited was given, and what was given left
        assert_eq!(never((10, 90, 90, 100), (100, 5, 100, 100, &[], None)), 0, "caught up at the edge");
        assert_eq!(never((10, 90, 90, 100), (100, 0, 130, 101, &[], None)), 0, "redeliveries, none noted");
        assert_eq!(never((10, 90, 90, 100), (91, 10, 90, 90, &[], None)), 0, "nothing left past what it had");
        // what came after is not known: only what cannot wait or have been given
        assert_eq!(never((50, 0, 0, 1000), (901, 50, 0, 0, &[], None)), 0, "they may all wait still");
        assert_eq!(never((50, 0, 0, 1000), (981, 50, 0, 0, &[], None)), 30, "20 sequences are left");
        assert_eq!(never((10, 90, 90, 100), (101, 0, 90, 90, &[], None)), 10, "a purge");
        assert_eq!(never((10, 90, 90, 100), (101, 0, 4, 94, &[], None)), 0, "deliveries counted from before");
    }

    /// A stream that keeps `keeps` messages, and one consumer of it that takes
    /// its own subjects: some of the messages are others'.
    struct Model {
        random: u64,
        keeps: u64,
        /// Of each message, by sequence from 1: whether the consumer takes it,
        /// and whether the stream let go of it before the consumer was given it.
        messages: Vec<(bool, bool)>,
        given: u64,
        number: u64,
        /// The delivery numbers of the copies noted, and how many were not.
        copies: Vec<u64>,
        unnoted: u64,
    }

    impl Model {
        /// xorshift: the same draws on every run.
        fn draw(&mut self, under: u64) -> u64 {
            self.random ^= self.random << 13;
            self.random ^= self.random >> 7;
            self.random ^= self.random << 17;
            self.random % under.max(1)
        }

        fn last(&self) -> u64 {
            self.messages.len() as u64
        }

        fn first(&self) -> u64 {
            self.last().saturating_sub(self.keeps) + 1
        }

        fn held_after(&self, seq: u64) -> u64 {
            (seq.saturating_add(1).max(self.first())..=self.last()).filter(|&s| self.messages[s as usize - 1].0).count() as u64
        }

        fn read(&self) -> Read {
            (self.given, self.number, self.held_after(self.given), self.last(), self.unnoted)
        }

        /// Messages come, some are given, some again.
        fn goes_on(&mut self) {
            for _ in 0..self.draw(4) {
                match self.draw(4) {
                    0 => {
                        for _ in 0..self.draw(self.keeps * 2) {
                            let first = self.first();
                            let mine = self.draw(3) > 0;
                            self.messages.push((mine, false));
                            if self.first() > first {
                                let gone = first as usize - 1;
                                self.messages[gone].1 = self.messages[gone].0 && first > self.given;
                            }
                        }
                    }
                    1 | 2 => {
                        for _ in 0..self.draw(self.keeps * 2) {
                            let next = (self.given + 1).max(self.first())..=self.last();
                            let Some(next) = next.into_iter().find(|&s| self.messages[s as usize - 1].0) else { break };
                            (self.given, self.number) = (next, self.number + 1);
                        }
                    }
                    _ => {
                        self.number += 1;
                        match self.draw(3) {
                            0 => self.unnoted += 1,
                            _ => self.copies.push(self.number),
                        }
                    }
                }
            }
        }
    }

    /// What a look asks of the consumer of a [`Model`], which goes on between
    /// two questions when `goes` says so.
    struct Asked<'a> {
        model: &'a mut Model,
        after: u64,
        goes: bool,
    }

    impl Asked<'_> {
        fn then(&mut self) -> &mut Model {
            if self.goes {
                self.model.goes_on();
            }
            self.model
        }
    }

    impl Beside for Asked<'_> {
        type Info = Read;

        fn came_after(&mut self) -> Option<u64> {
            let after = self.after;
            Some(self.then().held_after(after))
        }

        fn consumer(&mut self) -> Option<Read> {
            Some(self.then().read())
        }

        fn last_seq(&mut self) -> Option<u64> {
            Some(self.then().last())
        }
    }

    /// A consumer as a model has it: the message given last, the last
    /// delivery, what waits, the stream's last and the copies not noted.
    type Read = (u64, u64, u64, u64, u64);

    /// Looks at a [`Model`], asking as [`read`] does, and what [`never_given`]
    /// says between two of them against what the model knows. The model always
    /// goes on around the questions of a consumer; with `between`, also between
    /// them.
    fn against_the_model(seed: u64, between: bool) {
        let keeps = 1 + seed % 40;
        let mut model = Model { random: seed * 2_654_435_761 + 1, keeps, messages: Vec::new(), given: 0, number: 0, copies: Vec::new(), unnoted: 0 };
        // the last look: what it kept, the first and last of what the stream
        // held as the consumer was read, and the copies not noted till then
        let mut was: Option<(Waited, (u64, u64), u64)> = None;
        for nth in 0..8 {
            model.goes_on();
            let first_seq = model.first();
            model.goes_on();
            let due = was.as_ref().filter(|(was, ..)| first_seq > was.given + 1).map(|(was, ..)| was.last);
            let (came_after, read, last) = match due {
                Some(after) => beside(&mut Asked { model: &mut model, after, goes: between }),
                None => (None, Some(model.read()), None),
            };
            let (given, number, pending, read_at, unnoted) = read.expect("a model answers");
            // the stream's last, read once all consumers were
            model.goes_on();
            let last = last.unwrap_or(model.last());
            let first_at = read_at.saturating_sub(keeps) + 1;
            if let Some((was, (then_first_at, then_read_at), then_unnoted)) = was.take() {
                let [mut now] = consumer(given, None);
                (now.pending, now.number, now.came_after) = (pending, number, came_after);
                now.copies = model.copies.iter().copied().filter(|&copy| copy <= number).collect();
                let said = never_given(&was, &now, first_seq);
                let mine = |from: u64, to: u64| (from..=to).filter(|&s| model.messages[s as usize - 1].0);
                // let go of before the consumer was read
                let lost = |from: u64, to: u64| mine(from, to.min(first_at - 1)).filter(|&s| model.messages[s as usize - 1].1).count() as u64;
                let waited = lost((was.given + 1).max(then_first_at), then_read_at);
                let came = lost(then_read_at + 1, read_at);
                let what = format!("seed {seed}, look {nth}: {said} said, {waited} of what waited and {came} of what came after");
                assert!(said <= waited + came, "never above: {what}");
                if !between && first_seq > was.given + 1 {
                    // what nobody can know: given and gone before it was
                    // counted, and copies that were not noted; and what came
                    // before the stream's last was read for a consumer that
                    // was not asked beside
                    let gone_given = mine(then_read_at + 1, given.min(model.first() - 1)).count();
                    let unknown = gone_given as u64 + (unnoted - then_unnoted) + mine(then_read_at + 1, was.last).count() as u64;
                    assert!(said + unknown >= waited, "all that can be known: {what}");
                }
            }
            // what waits, as the look keeps it
            was = (pending > 0).then(|| {
                let waited = Waited { made: String::new(), seq: given + 1, stored: 0, pending, number, given, last, filters: Vec::new() };
                (waited, (first_at, read_at), unnoted)
            });
        }
    }

    #[test]
    fn the_count_is_never_above_what_a_stream_with_a_limit_let_go_of() {
        for between in [false, true] {
            (1..=20_000).for_each(|seed| against_the_model(seed, between));
        }
    }

    #[test]
    fn what_came_after_and_the_copies_are_not_what_waited() {
        // 100 waited at sequences up to 1000, others' messages among them; 40
        // went, and 500 of the unit came since
        let was = (100, 10, 100, 1000);
        assert_eq!(never(was, (601, 560, 10, 100, &[], None)), 0, "not asked: they pass for what waits");
        assert_eq!(never(was, (601, 560, 10, 100, &[], Some(500))), 40);
        // 7 of the deliveries since were copies, one of them taken before
        assert_eq!(never(was, (601, 560, 20, 620, &[9, 11, 12, 13, 14, 15, 16, 17], Some(500))), 37);
        assert_eq!(never(was, (601, 560, 17, 620, &[], Some(500))), 33, "copies not noted count as given");
        // given `last` or later, what waits is none of those
        assert_eq!(never(was, (601, 30, 70, 1000, &[], Some(30))), 40, "given the last of them");
        assert_eq!(never(was, (1101, 450, 120, 1200, &[], Some(500))), 40, "50 of the 110 were of what came");
        assert_eq!(never(was, (1101, 500, 120, 1200, &[], Some(500))), 0, "110 deliveries");
        // a unit that waited for 40, was given 1,500 new ones and lost the 40
        assert_eq!(never((40, 100, 100, 140), (141, 0, 1600, 1640, &[], Some(1500))), 40);
        // what came between the question and the listing is in what waits
        assert_eq!(never(was, (601, 570, 10, 100, &[], Some(500))), 30);
        assert_eq!(never(was, (601, 700, 10, 100, &[], Some(500))), 0, "never made up");
        assert_eq!(never(was, (601, 599, 10, 100, &[], Some(500))), 1, "a loss of one");
    }

    #[test]
    fn a_look_asks_what_came_after_only_of_what_the_stream_let_go_past() {
        let mut looks = Looks::default();
        look(&mut looks, &stream(1, Some(0), 100), &consumer(4, Some((5, 1))), 0, Instant::now());
        assert_eq!(looks.gone_past(&stream(5, None, 100)), Due::new());
        assert_eq!(looks.gone_past(&stream(6, None, 100)), Due::from([("flow_a".to_string(), (Vec::new(), 101))]));
        // past the last read beside the consumer, where it was
        let mut read = consumer(4, Some((5, 1)));
        read[0].last = Some(50);
        look(&mut looks, &stream(1, Some(0), 100), &read, 0, Instant::now());
        assert_eq!(looks.gone_past(&stream(6, None, 100))["flow_a"].1, 51);
    }

    #[test]
    fn what_is_counted_is_one_loss_a_look_and_none_for_a_consumer_made_again() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let two = |made: &str, pending| {
            let [mut first] = consumer(2, (pending > 0).then_some((3, 10)));
            let [mut second] = consumer(2, (pending > 0).then_some((4, 11)));
            second.name = "flow_a_more".into();
            for one in [&mut first, &mut second] {
                (one.pending, one.made) = (pending, made.into());
            }
            [first, second]
        };
        look(&mut looks, &stream(1, Some(0), 0), &two("", 5), 0, at);
        // both first ones were given meanwhile, by what the bus was heard to say
        let mut now = two("", 0);
        now.iter_mut().for_each(|one| (one.given, one.number) = (4, 2));
        let events = looks.look(&stream(101, None, 0), &stream(101, Some(30 * S), 0), &now, 0, at);
        // five waited for each and two were delivered
        assert_eq!(events, [lost(10, 30, 6)]);
        assert_eq!(looks.units["flow:a"].looks_that_saw, 1);
        look(&mut looks, &stream(101, None, 0), &two("", 5), 0, at);
        assert_eq!(look(&mut looks, &stream(901, None, 0), &two("again", 0), 0, at), []);
        assert_eq!(looks.units["flow:a"].looks_that_saw, 1);
    }

    #[test]
    fn what_came_and_went_while_the_stream_was_not_reached_is_said() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let secs = Duration::from_secs;
        let mut reached = |first_seq, last_seq, created: i64, pause: u64, after: u64| {
            let state = bus::StreamState { last_seq, created: Some(created * S), ..stream(first_seq, None, 3) };
            looks.reached(&state, secs(pause), after as i64 * S, at + secs(after))
        };
        let unseen = |from: i64, to: i64, messages| Some(Event::Unseen { from: from * S, to: to * S, messages });
        assert_eq!(reached(1, 100, 10, 1, 0), None, "nothing to compare with");
        assert_eq!(reached(201, 300, 14, 1, 6), unseen(0, 6, 100), "101 to 200 went by");
        assert_eq!(reached(301, 400, 10, 1, 12), None, "all that had come was seen");
        assert_eq!(reached(501, 600, 10, 1, 17), None, "answered in time");
        assert_eq!(reached(701, 800, 99, 1, 27), None, "another stream");
        assert_eq!(reached(901, 900, 99, 30, 87), None, "the pause was long");
        assert_eq!(reached(951, 950, 99, 30, 148), unseen(87, 148, 50), "an empty stream");
        assert_eq!(looks.unseen, 150);
    }

    /// A consumer of three copies, led by m2, with nothing to give, that was
    /// given up to `given`, and what the stream has for it after that.
    fn idle(given: u64, ahead: Ahead) -> [Consumer; 1] {
        let mut read = consumer(given, None);
        (read[0].leader, read[0].ahead) = (Some("m2".into()), ahead);
        read
    }

    /// The first message after what was given, stored at `seq` seconds.
    fn holds(seq: u64) -> Ahead {
        Ahead::Holds { seq, stored: seq as i64 * S }
    }

    /// A look, `secs` after `at`, at a stream whose last sequence is `last_seq`:
    /// what it says of a consumer that is not given its messages.
    fn fed_at(looks: &mut Looks, last_seq: u64, read: &[Consumer], at: Instant, secs: u64) -> Vec<Event> {
        let state = bus::StreamState { last_seq, ..stream(1, Some(0), 0) };
        let said = look(looks, &state, read, 1000 * S, at + Duration::from_secs(secs));
        said.into_iter().filter(|event| matches!(event, Event::Starved { .. } | Event::Fed { .. })).collect()
    }

    fn starved(since: i64) -> Event {
        Event::Starved { unit: "flow:a".into(), consumer: "flow_a".into(), leader: "m2".into(), since: since * S }
    }

    fn fed() -> Event {
        Event::Fed { unit: "flow:a".into(), consumer: "flow_a".into() }
    }

    #[test]
    fn what_was_kept_of_a_consumer_that_the_list_lacks_is_kept() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let mut waits = idle(8, holds(9));
        (waits[0].since, waits[0].waiting, waits[0].undelivered) = (Some(9 * S), 4, Some((9, 9 * S)));
        fed_at(&mut looks, 10, &waits, at, 0);
        fed_at(&mut looks, 12, &waits, at, 30);
        assert_eq!(fed_at(&mut looks, 14, &waits, at, 35), [starved(9)]);
        looks.missing = HashSet::from(["flow_a".to_string()]);
        assert_eq!(fed_at(&mut looks, 14, &[], at, 40), [], "it is not gone");
        assert_eq!((looks.units["flow:a"].since, looks.units["flow:a"].messages), (Some(9 * S), 4));
        assert!(looks.to_ask().starved.contains("flow_a"));
        assert_eq!(looks.undelivered["flow_a"].seq, 9);
        looks.missing.clear();
        assert_eq!(fed_at(&mut looks, 14, &waits, at, 45), [], "starved as before, and not asked again");
        assert_eq!(fed_at(&mut looks, 14, &[], at, 50), [fed()], "one that is gone");
        assert!(looks.undelivered.is_empty() && !looks.units.contains_key("flow:a"));
    }

    #[test]
    fn a_consumer_that_is_not_given_what_the_look_before_saw_is_starved() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 0), [], "the first look: nothing before");
        assert!(!looks.looks_closely(at));
        assert_eq!(fed_at(&mut looks, 12, &idle(8, holds(9)), at, 30), [], "suspect");
        assert!(looks.looks_closely(at));
        assert_eq!(looks.units["flow:a"].since, None, "not said at one look");
        assert_eq!(fed_at(&mut looks, 14, &idle(8, holds(9)), at, 35), [starved(9)]);
        assert_eq!(looks.units["flow:a"].since, Some(9 * S), "its oldest waits");
        assert!(looks.to_ask().starved.contains("flow_a"));
        assert!(looks.looks_closely(at + Duration::from_secs(60)) && !looks.looks_closely(at + Duration::from_secs(96)));
        assert_eq!(fed_at(&mut looks, 14, &idle(8, holds(9)), at, 40), [], "not asked at every look");
        assert_eq!(fed_at(&mut looks, 14, &idle(8, holds(9)), at, 334), []);
        assert_eq!(fed_at(&mut looks, 14, &idle(8, holds(9)), at, 335), [starved(9)], "again after five minutes");
        // it can say that it has something to give and give nothing
        let mut pending = idle(8, holds(9));
        pending[0].pending = 3;
        assert_eq!(fed_at(&mut looks, 14, &pending, at, 340), []);
        assert_eq!(fed_at(&mut looks, 14, &idle(9, holds(10)), at, 345), [fed()], "given a message: over");
        assert_eq!(looks.units["flow:a"].since, None);
    }

    /// `idle`, for a unit and a consumer of their own, led by `leader`.
    fn led(name: &str, leader: &str, given: u64, ahead: Ahead) -> Consumer {
        let [mut read] = idle(given, ahead);
        (read.unit, read.name, read.leader) = (format!("flow:{name}"), format!("flow_{name}"), Some(leader.into()));
        read
    }

    #[test]
    fn what_a_server_leads_beside_a_consumer_that_it_starves_is_led_elsewhere_too() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let at_secs = |looks: &mut Looks, last_seq: u64, read: &[Consumer], secs: u64| {
            let state = bus::StreamState { last_seq, ..stream(1, Some(0), 0) };
            let said = look(looks, &state, read, 1000 * S, at + Duration::from_secs(secs));
            let too = said.into_iter().filter_map(|event| match event {
                Event::LedToo { leader, consumers } => Some((leader, consumers)),
                _ => None,
            });
            too.collect::<Vec<_>>()
        };
        let all = |b: u64| {
            [
                led("a", "m2", 8, holds(9)),
                led("b", "m2", b, holds(b + 1)),
                led("c", "m2", 20, Ahead::Nothing),
                led("d", "m1", 20, Ahead::Nothing),
            ]
        };
        assert_eq!(at_secs(&mut looks, 10, &all(18), 0), []);
        assert_eq!(at_secs(&mut looks, 20, &all(18), 30), [], "one is suspect, and nothing is asked");
        // b has a doubt of its own by now
        let both = [("m2".to_string(), vec!["flow_b".to_string(), "flow_c".to_string()])];
        assert_eq!(at_secs(&mut looks, 20, &all(19), 35), both);
        assert!(!looks.unfed.contains_key("flow_b"), "it is led elsewhere from here on");
        assert_eq!(at_secs(&mut looks, 20, &all(19), 40), [], "once for a consumer that is starved");
        assert!(!looks.unfed["flow_b"].starved, "its doubt begins again");
        // two at one look are one question for what is left
        let (mut looks, both) = (Looks::default(), |given| [led("a", "m2", given, holds(9)), led("b", "m2", given, holds(9)), led("c", "m2", 20, Ahead::Nothing)]);
        for (secs, last_seq) in [(0, 10), (30, 10)] {
            assert_eq!(at_secs(&mut looks, last_seq, &both(8), secs), []);
        }
        assert_eq!(at_secs(&mut looks, 10, &both(8), 35), [("m2".to_string(), vec!["flow_c".to_string()])]);
        // and none is asked for when it led nothing else
        let (mut looks, alone) = (Looks::default(), [led("a", "m2", 8, holds(9)), led("d", "m1", 20, Ahead::Nothing)]);
        for secs in [0, 30, 35] {
            assert_eq!(at_secs(&mut looks, 10, &alone, secs), [], "{secs}");
        }
        assert!(looks.unfed["flow_a"].starved);
    }

    #[test]
    fn what_came_after_the_look_before_starves_nobody() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        // each look finds the message that came since the one before
        for (secs, last_seq) in [(0, 10), (30, 20), (60, 30), (90, 40)] {
            assert_eq!(fed_at(&mut looks, last_seq, &idle(last_seq - 10, holds(last_seq - 2)), at, secs), []);
            assert!(!looks.looks_closely(at), "{last_seq}");
        }
        // what a limit let go of is not there to be given
        let (mut looks, at) = (Looks::default(), Instant::now());
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 0), []);
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 30), []);
        assert_eq!(fed_at(&mut looks, 10, &idle(8, Ahead::Nothing), at, 35), []);
        assert_eq!(looks.to_ask().nothing_to["flow_a"].1, 10, "the next look asks from there");
        assert_eq!(fed_at(&mut looks, 11, &idle(8, holds(11)), at, 65), []);
        assert!(!looks.to_ask().nothing_to.contains_key("flow_a"));
    }

    #[test]
    fn an_error_changes_nothing_and_a_message_given_ends_the_doubt() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 0), []);
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 30), [], "suspect");
        assert_eq!(fed_at(&mut looks, 10, &idle(8, Ahead::Unknown), at, 35), []);
        assert_eq!(fed_at(&mut looks, 10, &idle(8, holds(9)), at, 40), [starved(9)], "as before the error");
        assert_eq!(fed_at(&mut looks, 10, &idle(8, Ahead::Unknown), at, 45), []);
        assert_eq!(fed_at(&mut looks, 10, &idle(8, Ahead::Nothing), at, 50), [fed()], "the stream has none for it");
        // given something between the two looks: a doubt again, not starved
        assert_eq!(fed_at(&mut looks, 20, &idle(8, holds(9)), at, 60), [], "suspect");
        assert_eq!(fed_at(&mut looks, 20, &idle(11, holds(12)), at, 65), []);
        assert_eq!(fed_at(&mut looks, 20, &idle(11, holds(12)), at, 70), [starved(12)]);
        // gone, or made again under its name: over
        let mut again = idle(11, holds(12));
        again[0].made = "again".into();
        assert_eq!(fed_at(&mut looks, 20, &again, at, 75), [fed()]);
        assert_eq!(fed_at(&mut looks, 20, &again, at, 80), [starved(12)]);
        assert_eq!(fed_at(&mut looks, 20, &[], at, 85), [fed()]);
    }

    #[test]
    fn a_consumer_with_one_copy_is_not_starved() {
        let (mut looks, at) = (Looks::default(), Instant::now());
        let mut alone = idle(8, holds(9));
        alone[0].leader = None;
        for secs in [0, 30, 35, 40] {
            assert_eq!(fed_at(&mut looks, 20, &alone, at, secs), []);
        }
        assert!(looks.unfed.is_empty());
    }

    #[test]
    fn another_leader_is_the_streams_or_a_copy_that_is_up_to_date() {
        let copies = || vec!["m1".to_string(), "m3".to_string()];
        assert_eq!(preferred("m2", Some("m3".into()), copies()).as_deref(), Some("m3"));
        assert_eq!(preferred("m3", Some("m3".into()), vec!["m1".into(), "m2".into()]).as_deref(), Some("m1"));
        assert_eq!(preferred("m3", Some("m3".into()), Vec::new()), None);
    }

    #[test]
    fn a_burst_is_a_tenth_of_what_the_stream_holds() {
        let holds = |messages, last_seq| bus::StreamState { messages, last_seq, ..stream(1, None, 0) };
        assert!(burst(100, &holds(1000, 200)));
        assert!(!burst(100, &holds(1000, 199)));
        assert!(!burst(100, &holds(0, 100)), "nothing came");
    }

    /// A unit that says that it `reads` through these consumers.
    fn declared(unit: &str, place: &str, reads: &[&str]) -> Declared {
        let reads = reads.iter().map(|name| name.to_string()).collect();
        Declared { unit: unit.to_string(), place: place.to_string(), durable: unit.replace(':', "_"), reads }
    }

    #[test]
    fn a_holding_is_read_only_while_no_consumer_of_the_rule_says_a_text() {
        let holding = serde_json::json!({"name": "detect-r-1-x", "config": {"metadata": {"vejas_unit": "detect:r", "vejas_term": "1"}}});
        let text = serde_json::json!({"name": "detect_r", "config": {"metadata": {"vejas_text": "0 detect:r"}}});
        let declared = [declared("detect:r", "detect:r", &[])];
        let read = |all: &[Value]| units_of(all, &declared)["detect-r-1-x"].clone();
        assert_eq!(read(std::slice::from_ref(&holding)).as_deref(), Some("detect:r"));
        assert_eq!(read(&[holding, text]), None);
    }

    #[test]
    fn what_a_renamed_rule_read_is_its_own_and_not_the_new_one_of_its_former_name() {
        let held = serde_json::json!({"name": "detect-a-1-x", "config": {"metadata": {"vejas_unit": "detect:a", "vejas_place": "detect:a", "vejas_term": "1"}}});
        let of = units_of(std::slice::from_ref(&held), &[declared("detect:a", "detect:a-2", &[]), declared("detect:b", "detect:a", &[])]);
        assert_eq!(of["detect-a-1-x"].as_deref(), Some("detect:b"));
    }

    #[test]
    fn a_consumer_that_a_renamed_unit_left_behind_waits_only_where_a_unit_has_its_name() {
        let behind = serde_json::json!({"name": "flow_old", "config": {"metadata": {"vejas_text": "0 flow:old", "vejas_now": "12 flow:new"}}});
        let read = |unit: &str, durable: &str| units_of(std::slice::from_ref(&behind), &[declared(unit, unit, &[durable])])["flow_old"].clone();
        assert_eq!(read("flow:new", "flow_new"), None);
        assert_eq!(read("flow:old", "flow_old").as_deref(), Some("flow:old"));
    }

    #[test]
    fn what_a_unit_keeps_for_a_subject_that_it_reads_no_more_is_not_its_own_wait() {
        let of_subject = vejas_connector::durable::of_subject("flow_a", "vx.b");
        let consumer = |name: &str| serde_json::json!({"name": name, "config": {"metadata": {"vejas_text": "0 flow:a", "vejas_unit": "flow:a"}}});
        let all = [consumer("flow_a"), consumer(&of_subject)];
        let of = |reads: &[&str]| {
            let of = units_of(&all, &[declared("flow:a", "flow:a", reads)]);
            [of.get("flow_a").cloned(), of.get(&of_subject).cloned()]
        };
        let its = || Some(Some("flow:a".to_string()));
        assert_eq!(of(&[&of_subject]), [None, its()]);
        assert_eq!(of(&["flow_a"]), [its(), None], "put back");
        assert_eq!(of(&[]), [its(), its()], "it does not read yet");
    }

    #[test]
    fn the_time_between_looks_follows_a_short_age_limit() {
        let secs = Duration::from_secs;
        for (age, seconds) in [(0, 30), (6, 1), (100, 10), (604_800, 30)] {
            assert_eq!(every(secs(age), None), secs(seconds), "age {age}");
        }
        // bounded in messages or bytes: by the time since its first message
        for (age, held, seconds) in [(0, 2, 1), (0, 150, 15), (0, 900, 30), (100, 900, 10), (604_800, 60, 6)] {
            assert_eq!(every(secs(age), Some(secs(held))), secs(seconds), "age {age}, held {held}");
        }
    }

    /// A watch that has seen nothing, and says a folder after `behind_after` seconds.
    fn watch(behind_after: i64) -> Watch {
        let (asked, silent, owed) = Default::default();
        Watch { js: None, asked, state: None, looked: None, pause: Duration::from_secs(1), behind_after: behind_after * S, silent, owed }
    }

    fn health_of(unit: &str) -> (&'static str, Option<String>) {
        let view = health::view_at(unit, "running", &health::Supervision::default(), None, Instant::now());
        (view.health, view.last_error)
    }

    // the tests run with no bus
    #[test]
    fn a_folder_that_does_not_answer_is_said_once_without_a_bus_and_over_once_it_answers() {
        use crate::connectors::silent::tests::Share;
        let unit = "connector:waiting-silent";
        let share = Share::new(unit, "/mnt/in");
        let registry = Registry::default();
        // a second, which no operation of another test's folder takes
        let mut watch = watch(1);
        let owed = |watch: &Watch| watch.owed.iter().filter(|e| matches!(e, Event::Silent { unit: of, .. } if of == unit)).count();

        watch.look(&registry);
        assert_eq!(health_of(unit), ("ok", None));
        let asked = share.asked();
        std::thread::sleep(Duration::from_millis(1100));
        watch.look(&registry);
        let (health, why) = health_of(unit);
        let why = why.expect("said");
        assert_eq!(health, "failing");
        assert!(why.starts_with("the folder /mnt/in has not answered since 2") && why.ends_with('Z'), "{why}");
        assert_eq!(owed(&watch), 1);

        // a run of the unit that starts clears its troubles
        health::run_starts(unit);
        assert_eq!(health_of(unit), ("ok", None));
        watch.look(&registry);
        assert_eq!(health_of(unit), ("failing", Some(why)));
        assert_eq!(owed(&watch), 1, "said once");

        share.answers(asked, Ok(()));
        watch.look(&registry);
        assert_eq!(health_of(unit), ("ok", None));
        assert_eq!(owed(&watch), 1, "no event of its end");
        assert!(watch.silent.keys().all(|(of, _)| of != unit));
    }

    #[test]
    fn a_folder_is_not_said_before_it_is_old_enough() {
        use crate::connectors::silent::tests::Share;
        let unit = "connector:waiting-young";
        let share = Share::new(unit, "/mnt/young");
        let asked = share.asked();
        let mut watch = watch(3600);
        watch.look(&Registry::default());
        assert_eq!(health_of(unit), ("ok", None));
        share.answers(asked, Ok(()));
    }
}
