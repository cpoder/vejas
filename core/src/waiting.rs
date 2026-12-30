//! What waits for each unit, and, when the stream has a limit, what waits near
//! it and what the stream let go of before a unit was given it: one thread looks
//! at the units' durable consumers. What came and went while the bus was not
//! reached is said of the stream. What it sees is on the log, on
//! `<root>.dlq.events`, in `/metrics` and in the topology.

use super::*;
use std::sync::MutexGuard;
use vejas_connector::clock::iso8601_utc;
use vejas_connector::copies;
use vejas_connector::durable::is_of_subject;
use vejas_connector::environment;
use vejas_connector::names;

const LOOK_EVERY: Duration = Duration::from_secs(30);
/// How often at most a unit's loss is said while it goes on.
const SAY_EVERY: Duration = Duration::from_secs(600);
/// How long the stream goes unanswered, at least, before what came and went
/// meanwhile is said.
const MISSED: Duration = Duration::from_secs(5);

/// What the looks keep. None until the first one.
static SEEN: Mutex<Option<Looks>> = Mutex::new(None);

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
    /// How many wait for it: not delivered yet, or not acked.
    waiting: u64,
    /// Its unit holds a message for a system that is down.
    held: bool,
}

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
    /// waited is past it.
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
    // none once it was given the last of them
    let room = was.last.saturating_sub(now.given.max(first_seq - 1));
    let still = now.pending.saturating_sub(now.came_after.unwrap_or(0)).min(room);
    was.pending.saturating_sub(delivered.saturating_sub(copies)).saturating_sub(still)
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
    unsaid: Option<Loss>,
    said: Option<Instant>,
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
    units: BTreeMap<String, Unit>,
}

#[derive(Debug, PartialEq)]
enum Event {
    Waiting { unit: String, since: i64 },
    Behind { unit: String, since: i64, messages: u64 },
    LetGo { unit: String, loss: Loss },
    Unseen { from: i64, to: i64, messages: u64 },
}

impl Looks {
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
    fn gone_past(&self, now: &bus::StreamState) -> Vec<(String, Vec<String>, u64)> {
        let past = self.undelivered.iter().filter(|(_, was)| now.first_seq > was.given + 1);
        past.map(|(name, was)| (name.clone(), was.filters.clone(), was.last + 1)).collect()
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
            self.created = stream.created;
        }
        let before = std::mem::take(&mut self.undelivered);
        self.units.values_mut().for_each(|unit| (unit.since, unit.messages) = (None, 0));
        let mut held: HashSet<&str> = HashSet::new();
        // one loss a look for a unit, whatever says it
        let mut lost: BTreeMap<&str, Loss> = BTreeMap::new();
        for consumer in read {
            let unit = self.units.entry(consumer.unit.clone()).or_default();
            unit.since = unit.since.into_iter().chain(consumer.since).min();
            unit.messages = unit.messages.saturating_add(consumer.waiting);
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
                let waited = Waited { made, seq, stored, pending, number, given, last: after.last_seq, filters };
                self.undelivered.insert(consumer.name.clone(), waited);
            }
        }
        for (name, loss) in lost {
            let Some(unit) = self.units.get_mut(name) else { continue };
            unit.let_go = Some(loss);
            unit.looks_that_saw += 1;
            unit.unsaid = Some(unit.unsaid.map_or(loss, |unsaid| unsaid.and(loss)));
        }
        self.units.retain(|name, unit| unit.looks_that_saw > 0 || read.iter().any(|c| &c.unit == name));
        let half = i64::try_from(stream.max_age.as_nanos() / 2).unwrap_or(i64::MAX);
        let mut events = Vec::new();
        for (name, unit) in &mut self.units {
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
            if unit.said.is_none_or(|said| at.saturating_duration_since(said) >= SAY_EVERY) {
                if let Some(loss) = unit.unsaid.take() {
                    events.push(Event::LetGo { unit: name.clone(), loss });
                    unit.said = Some(at);
                }
            }
        }
        events
    }
}

fn iso(nanos: i64) -> String {
    iso8601_utc(u64::try_from(nanos / 1_000_000_000).unwrap_or(0))
}

/// The unit of each consumer in `all`: None for the consumer of a holding that
/// nobody reads, as another one replaced it or the rule has no state any more,
/// and for one that a renamed unit left behind: it reads what comes itself.
fn units_of(all: &[Value], declared: &[(String, String)]) -> HashMap<String, Option<String>> {
    let left_behind = all.iter().filter(|c| c["config"]["metadata"]["vejas_now"].is_string());
    let mut of: HashMap<String, Option<String>> = left_behind.filter_map(|c| Some((c["name"].as_str()?.to_string(), None))).collect();
    for (unit, durable) in declared {
        let mine = unit_consumers(all, unit, durable);
        let newest = mine.iter().find(|c| c.holding.is_some()).map(|c| c.name.clone());
        // only a version without state says its text on a consumer
        let says_text = |name: &str| {
            all.iter().any(|c| c["name"] == name && c["config"]["metadata"]["vejas_text"].is_string())
        };
        let stateless = mine.iter().any(|c| says_text(&c.name));
        for consumer in mine {
            let read = consumer.holding.is_none() || (!stateless && Some(&consumer.name) == newest.as_ref());
            of.insert(consumer.name, read.then(|| unit.clone()));
        }
    }
    of
}

/// What a look asks the bus to tell the next one, by consumer: the ack of the
/// first new delivery after it.
type Asked = BTreeMap<String, bus::Subscription>;

/// Of the consumers of [`Looks::gone_past`], how many messages of their
/// subjects came after what waited. Asked before the consumers are read: what
/// comes between the two makes a loss smaller, never made up.
fn came_after(js: &bus::JetStream, stream: &str, state: &bus::StreamState) -> BTreeMap<String, u64> {
    // not under the lock while the bus answers
    let due = seen().as_ref().map(|looks| looks.gone_past(state)).unwrap_or_default();
    due.into_iter().filter_map(|(name, filters, start)| Some((name, js.pending_from(stream, &filters, start).ok()?))).collect()
}

/// The durable consumers of `stream`, with what waits for each, what came
/// after, and what the last look heard of what it `asked`.
fn read(
    js: &bus::JetStream,
    stream: &str,
    registry: &Registry,
    asked: &mut Asked,
    came_after: &BTreeMap<String, u64>,
    limited: bool,
) -> Result<(Vec<Consumer>, Asked), String> {
    let all = js.consumers(stream)?;
    let declared: Vec<(String, String)> = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .filter(|handle| !handle.removed.load(Ordering::SeqCst))
        .map(|handle| (handle.spec.name.clone(), reads(&handle.spec)))
        .collect();
    let of = units_of(&all, &declared);
    let mut read = Vec::new();
    let mut asks = Asked::new();
    for info in all.iter().filter(|info| info["config"]["durable_name"].is_string()) {
        let Some(name) = info["name"].as_str() else { continue };
        let unit = match of.get(name) {
            Some(Some(unit)) => unit.clone(),
            Some(None) => continue,
            // without a limit, only the units are looked at
            None if limited => name.to_string(),
            None => continue,
        };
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
        let came_after = came_after.get(name).copied();
        let name = name.to_string();
        let held = health::held(&unit);
        read.push(Consumer { name, unit, given, since, undelivered, made, first_given, pending, number, filters: own, copies, came_after, waiting, held });
    }
    Ok((read, asks))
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
        Event::LetGo { unit, loss: Loss { from, to, messages } } => {
            eprintln!(
                "[vejas] {unit}: the stream let go of messages that waited for it, stored from {} to {}: they are lost to it, {messages} of them at least",
                iso(from),
                iso(to)
            );
            said["from"] = iso(from).into();
            said["to"] = iso(to).into();
            said["messages"] = messages.into();
            ("let_go", Some(unit), from)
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
/// less than [`LOOK_EVERY`], one second at least. It keeps the age limit, and,
/// with a limit in messages or bytes, what came since its first message was
/// stored, `held`.
fn every(max_age: Duration, held: Option<Duration>) -> Duration {
    let kept = Some(max_age).filter(|age| !age.is_zero()).into_iter().chain(held).min();
    kept.map_or(LOOK_EVERY, |kept| (kept / 10).clamp(Duration::from_secs(1), LOOK_EVERY))
}

/// Whether a tenth of what the stream holds came since the last look: with a
/// limit in messages or bytes, what came may have taken the place of what
/// waited.
fn burst(looked: u64, now: &bus::StreamState) -> bool {
    now.last_seq.saturating_sub(looked) >= (now.messages / 10).max(1)
}

/// The thread: a look at once, then every [`every`] ([`LOOK_EVERY`] with no
/// limit), and, with a limit in
/// messages or bytes, after a [`burst`].
pub(crate) fn watch_what_waits(registry: &Registry) {
    let url = vejas_connector::bus_url!();
    let stream = &names::here().stream;
    let mut js = None;
    let mut asked = Asked::new();
    // the stream's last sequence at the last look, where a burst calls for one
    let mut looked = None;
    // the units make the stream as they start: until it is seen, look again soon
    let mut pause = Duration::from_secs(1);
    let behind_after = environment::number("VEJAS_BEHIND_SECS").saturating_mul(1_000_000_000);
    let behind_after = i64::try_from(behind_after).unwrap_or(i64::MAX);
    while RUNNING.load(Ordering::SeqCst) {
        if js.is_none() {
            js = bus::connect(&url).ok().map(|bus| bus.jetstream());
        }
        // a bus that does not answer leaves what was seen last
        if let Some(js) = &js {
            if let Ok(Some(fill)) = js.stream_fill(stream) {
                let state = fill.state;
                let now = i64::try_from(vejas_connector::span::now_nanos()).unwrap_or(i64::MAX);
                let counted = fill.max_msgs.is_some() || fill.max_bytes.is_some();
                let held = state.first_stored.filter(|_| counted);
                let limited = counted || !state.max_age.is_zero();
                let planned = pause;
                if limited {
                    reach(js, stream, &state, planned);
                }
                pause = every(state.max_age, held.map(|first| Duration::from_nanos(now.saturating_sub(first).max(0) as u64)));
                looked = None;
                copies::note_while(limited);
                // what was seen under a limit says nothing without one
                if seen().as_ref().is_some_and(|looks| looks.limited != limited) {
                    *seen() = None;
                    asked.clear();
                }
                let due = if limited { came_after(js, stream, &state) } else { BTreeMap::new() };
                if let Ok((consumers, asks)) = read(js, stream, registry, &mut asked, &due, limited) {
                    // read again: past all that waited for what was read
                    let after = if limited { js.stream_fill(stream).ok().flatten().map(|fill| fill.state) } else { None };
                    if let Some(after) = &after {
                        reach(js, stream, after, planned);
                    }
                    if after.is_some() || !limited {
                        // kept with what this look read, or not at all
                        asked = asks;
                        let after = after.as_ref().unwrap_or(&state);
                        looked = counted.then_some(after.last_seq);
                        let mut seen = seen();
                        let looks = seen.get_or_insert_with(Looks::default);
                        (looks.limited, looks.behind_after) = (limited, behind_after);
                        let events = looks.look(&state, after, &consumers, now, Instant::now());
                        drop(seen);
                        for event in events {
                            say(js, stream, &state, event);
                        }
                    }
                }
            }
        }
        let next = Instant::now() + pause;
        let mut ask = Instant::now() + Duration::from_secs(1);
        while Instant::now() < next && RUNNING.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(200));
            if let (Some(js), Some(looked)) = (&js, looked.filter(|_| Instant::now() >= ask)) {
                ask = Instant::now() + Duration::from_secs(1);
                if matches!(js.stream_fill(stream), Ok(Some(fill)) if burst(looked, &fill.state)) {
                    break;
                }
            }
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
        let (filters, copies, came_after) = (Vec::new(), Vec::new(), None);
        let (waiting, held) = (0, false);
        [Consumer { name: "flow_a".into(), unit: "flow:a".into(), given, since, undelivered, made, first_given, pending, number, filters, copies, came_after, waiting, held }]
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
        assert_eq!(look(&mut looks, &stream(101, None, 0), &consumer(0, None), 0, at + SAY_EVERY), [lost(14, 16, 2)]);
        let unit = &looks.units["flow:a"];
        assert_eq!((unit.looks_that_saw, unit.let_go), (3, Some(Loss { from: 16 * S, to: 16 * S, messages: 1 })));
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
        assert_eq!(never(was, (1101, 200, 120, 1200, &[], Some(500))), 0, "110 deliveries");
        // what came between the question and the listing is in what waits
        assert_eq!(never(was, (601, 570, 10, 100, &[], Some(500))), 30);
        assert_eq!(never(was, (601, 700, 10, 100, &[], Some(500))), 0, "never made up");
        assert_eq!(never(was, (601, 599, 10, 100, &[], Some(500))), 1, "a loss of one");
    }

    #[test]
    fn a_look_asks_what_came_after_only_of_what_the_stream_let_go_past() {
        let mut looks = Looks::default();
        look(&mut looks, &stream(1, Some(0), 100), &consumer(4, Some((5, 1))), 0, Instant::now());
        assert_eq!(looks.gone_past(&stream(5, None, 100)), []);
        assert_eq!(looks.gone_past(&stream(6, None, 100)), [("flow_a".to_string(), Vec::new(), 101)]);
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

    #[test]
    fn a_burst_is_a_tenth_of_what_the_stream_holds() {
        let holds = |messages, last_seq| bus::StreamState { messages, last_seq, ..stream(1, None, 0) };
        assert!(burst(100, &holds(1000, 200)));
        assert!(!burst(100, &holds(1000, 199)));
        assert!(!burst(100, &holds(0, 100)), "nothing came");
    }

    #[test]
    fn a_holding_is_read_only_while_no_consumer_of_the_rule_says_a_text() {
        let holding = serde_json::json!({"name": "detect-r-1-x", "config": {"metadata": {"vejas_unit": "detect:r", "vejas_term": "1"}}});
        let text = serde_json::json!({"name": "detect_r", "config": {"metadata": {"vejas_text": "0 detect:r"}}});
        let declared = [("detect:r".to_string(), "detect_r".to_string())];
        let read = |all: &[Value]| units_of(all, &declared)["detect-r-1-x"].clone();
        assert_eq!(read(std::slice::from_ref(&holding)).as_deref(), Some("detect:r"));
        assert_eq!(read(&[holding, text]), None);
    }

    #[test]
    fn a_consumer_that_a_renamed_unit_left_behind_waits_only_where_a_unit_has_its_name() {
        let behind = serde_json::json!({"name": "flow_old", "config": {"metadata": {"vejas_text": "0 flow:old", "vejas_now": "12 flow:new"}}});
        let read = |unit: &str, durable: &str| {
            units_of(std::slice::from_ref(&behind), &[(unit.to_string(), durable.to_string())])["flow_old"].clone()
        };
        assert_eq!(read("flow:new", "flow_new"), None);
        assert_eq!(read("flow:old", "flow_old").as_deref(), Some("flow:old"));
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
}
