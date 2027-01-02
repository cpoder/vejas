//! What a unit was given and did not ack is kept in memory until the bus gives
//! it again. If the stream lets go of it first, it is a dead letter.
//!
//! A unit's puller ([`bus::Puller::kept_for`]) hands its messages a [`Left`],
//! and a message that is dropped unacked goes to it, whatever dropped it. It
//! is taken out when it comes again or is acked. Meanwhile one thread of the
//! process asks the bus, every [`EVERY`], what became of those that are left.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use async_nats::HeaderMap;

use crate::bus::{self, Fill, JetStream, Message};
use crate::dlq::{letter_id, to_dlq_once, Died};
use crate::pull::{subject_matches, MessageMark};
use crate::trace;

/// Who left a message, which names its letter as the unit's own letters are.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Sink,
    /// Its letters are named by the consumer that gave the message.
    Flow,
    /// A rule without state: one with state reads the stream again from its
    /// own place, and says its own losses.
    Rule,
}

/// The bytes of payloads and headers a process keeps at most. Past it an entry
/// keeps neither, and its loss is a line of the log in place of a letter.
const MOST_BYTES: usize = 16 << 20;
const EVERY: Duration = Duration::from_secs(5);
/// What a removed unit left goes at the first look that the bus answers this
/// long after its end.
const GONE_AFTER: Duration = Duration::from_secs(60);
/// The messages whose letters were written last, for the copies on their way:
/// as many as a unit can have unacked, and more.
const WRITTEN: usize = 4096;
/// Two times a stream was made, or a message stored before it was, further
/// apart than this are of two stores: two servers of a cluster can each say
/// another time for one stream.
const BEFORE_MADE: i64 = 5_000_000_000;

/// The payload and headers of one message, counted against [`MOST_BYTES`]
/// until dropped.
struct Copied {
    payload: Vec<u8>,
    headers: Option<HeaderMap>,
    bytes: usize,
}

static HELD: AtomicUsize = AtomicUsize::new(0);

impl Copied {
    /// A copy: the client's `Bytes` can hold its whole read buffer.
    fn of(data: &[u8], headers: Option<&HeaderMap>) -> Option<Copied> {
        let values = |(name, values): (&async_nats::HeaderName, &Vec<async_nats::HeaderValue>)| {
            let name: &str = name.as_ref();
            values.iter().map(|value| name.len() + value.as_str().len()).sum::<usize>()
        };
        let bytes = data.len() + headers.map_or(0, |headers| headers.iter().map(values).sum());
        let fits = |held: usize| Some(held + bytes).filter(|&held| held <= MOST_BYTES);
        HELD.fetch_update(Ordering::SeqCst, Ordering::SeqCst, fits).ok()?;
        Some(Copied { payload: data.to_vec(), headers: headers.cloned(), bytes })
    }
}

impl Drop for Copied {
    fn drop(&mut self) {
        HELD.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

struct Entry {
    subject: String,
    /// None when the process held too much to keep it.
    copied: Option<Copied>,
    consumer: String,
    version: String,
    delivered: i64,
    replay_of: Option<u64>,
    /// When the stream that gave it was made, where the server says.
    made: Option<i64>,
    why: Option<String>,
    /// The consumer's floor was past it at the last look, the stream holding it.
    passed: bool,
    /// The log has said that its letter is refused.
    refused: bool,
}

#[derive(Default)]
struct State {
    entries: HashMap<MessageMark, Entry>,
    written: VecDeque<MessageMark>,
    /// What the unit reads: each subject, and the consumer that reads it.
    subjects: Vec<(String, String)>,
    version: String,
    /// Of the last puller that was given this.
    js: Option<JetStream>,
    /// Since when the unit is removed, its last run over.
    ended: Option<Instant>,
}

impl State {
    /// The consumer that reads `subject` now.
    fn consumer_of(&self, subject: &str) -> Option<&str> {
        self.subjects.iter().find(|(one, _)| subject_matches(one, subject)).map(|(_, consumer)| consumer.as_str())
    }

    fn note_written(&mut self, mark: MessageMark) {
        self.written.push_back(mark);
        if self.written.len() > WRITTEN {
            self.written.pop_front();
        }
    }
}

/// What one unit left, for the life of the process ([`of`]).
pub struct Left {
    url: String,
    stream: String,
    unit: String,
    kind: Kind,
    state: Mutex<State>,
    /// There are entries, and there are written marks: what the path of a
    /// message reads, without the lock.
    some: AtomicBool,
    wrote: AtomicBool,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

static UNITS: Mutex<Vec<Arc<Left>>> = Mutex::new(Vec::new());

/// The one [`Left`] of `unit`, which now runs `version`.
pub fn of(url: &str, stream: &str, unit: &str, version: &str, kind: Kind) -> Arc<Left> {
    let mut units = locked(&UNITS);
    let found = units.iter().find(|left| left.unit == unit && left.stream == stream && left.url == url).cloned();
    let left = found.unwrap_or_else(|| {
        let (url, stream, unit) = (url.to_string(), stream.to_string(), unit.to_string());
        let left = Arc::new(Left { url, stream, unit, kind, state: Mutex::default(), some: AtomicBool::new(false), wrote: AtomicBool::new(false) });
        units.push(left.clone());
        left
    });
    let mut state = locked(&left.state);
    state.version = version.to_string();
    // the unit is back
    state.ended = None;
    drop(state);
    left
}

/// The consumers through which `unit` reads, as its run that last began to read
/// says ([`Left::reads`]); none before that, and for a rule with state.
pub fn read_through(unit: &str) -> Vec<String> {
    let of_unit = units().into_iter().filter(|left| left.unit == unit);
    of_unit.flat_map(|left| locked(&left.state).subjects.iter().map(|(_, consumer)| consumer.clone()).collect::<Vec<_>>()).collect()
}

/// Forget what `unit` left: it says its losses itself.
pub fn forget(unit: &str) {
    locked(&UNITS).retain(|left| {
        if left.unit != unit {
            return true;
        }
        left.close();
        false
    });
}

/// A run of `unit` has ended while the runtime runs. One look before the run
/// that takes its place reads: what the stream has let go of has its letter.
/// Then, for a removed unit, [`removed`].
pub fn run_ended(unit: &str, gone: bool) {
    for left in units().iter().filter(|left| left.unit == unit) {
        left.look(true);
    }
    if gone {
        removed(unit);
    }
}

/// The file of `unit` is gone and its last run is over. What it left stays for
/// a minute ([`GONE_AFTER`]), or until it comes back. It asks the bus nothing.
pub fn removed(unit: &str) {
    for left in units().iter().filter(|left| left.unit == unit) {
        locked(&left.state).ended.get_or_insert_with(Instant::now);
    }
    // a unit that goes on from it may have its consumers already
    hand_over();
    // at once where there is nothing
    drop_ended(|state, _| state.entries.is_empty());
}

/// Give each unit that goes on from a removed one what that one left. It is
/// called as a unit says what it reads and as one ends, whichever comes last:
/// it asks the bus nothing, and finds nothing the second time.
fn hand_over() {
    let units = units();
    for from in units.iter().filter(|from| locked(&from.state).ended.is_some()) {
        let goes_on = |to: &&Arc<Left>| {
            !Arc::ptr_eq(to, from)
                && (&to.url, &to.stream) == (&from.url, &from.stream)
                && locked(&to.state).ended.is_none()
                && crate::durable::went_by(&to.unit, &from.unit)
        };
        for to in units.iter().filter(goes_on) {
            from.give(to);
        }
    }
}

/// Take out each ended unit that `over` says has had its time.
fn drop_ended(over: impl Fn(&State, &Left) -> bool) {
    locked(&UNITS).retain(|left| {
        let gone = {
            let state = locked(&left.state);
            state.ended.is_some() && over(&state, left)
        };
        if gone {
            left.close();
        }
        !gone
    });
}

/// The pullers of units that live: what a unit has in hand is kept here once
/// it has let go of it, which it has when its puller goes.
static PULLERS: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn puller_made() {
    PULLERS.fetch_add(1, Ordering::SeqCst);
}

pub(crate) fn puller_gone() {
    PULLERS.fetch_sub(1, Ordering::SeqCst);
}

static ON_LETTER: OnceLock<fn(&str)> = OnceLock::new();

/// What a process does beside, for each letter written here: its counter.
pub fn on_letter(count: fn(&str)) {
    let _ = ON_LETTER.set(count);
}

impl Left {
    /// The unit reads `subjects`, each through its consumer: what it left of
    /// others is forgotten, and what a unit that it goes on from left of
    /// these is its own.
    pub fn reads(&self, subjects: &[(String, String)]) {
        {
            let mut state = locked(&self.state);
            state.subjects = subjects.to_vec();
            let mut entries = std::mem::take(&mut state.entries);
            entries.retain(|_, entry| state.consumer_of(&entry.subject).is_some());
            state.entries = entries;
            self.some.store(!state.entries.is_empty(), Ordering::SeqCst);
        }
        hand_over();
    }

    /// Give `to` what this unit left on the subjects that `to` reads.
    fn give(&self, to: &Left) {
        // one lock at a time
        let subjects = State { subjects: locked(&to.state).subjects.clone(), ..State::default() };
        let (moved, js) = {
            let mut state = locked(&self.state);
            let marks: Vec<(MessageMark, String)> = (state.entries.iter())
                .filter_map(|(mark, entry)| Some((*mark, subjects.consumer_of(&entry.subject)?.to_string())))
                .collect();
            let moved: Vec<(MessageMark, Entry)> = marks
                .into_iter()
                .filter_map(|(mark, consumer)| {
                    let entry = state.entries.remove(&mark)?;
                    Some((mark, Entry { consumer, passed: false, ..entry }))
                })
                .collect();
            self.some.store(!state.entries.is_empty(), Ordering::SeqCst);
            (moved, state.js.clone())
        };
        if moved.is_empty() {
            return;
        }
        {
            let mut state = locked(&to.state);
            // it has no puller yet as it says what it reads for the first time
            state.js = state.js.take().or(js);
            for (mark, entry) in moved {
                if !state.written.contains(&mark) {
                    state.entries.entry(mark).or_insert(entry);
                }
            }
            to.some.store(!state.entries.is_empty(), Ordering::SeqCst);
        }
        watch();
    }

    #[cfg(test)]
    pub(crate) fn has_entries(&self) -> bool {
        self.some.load(Ordering::SeqCst)
    }

    /// A puller of the unit asks through `js`.
    pub(crate) fn asks(&self, js: &JetStream) {
        locked(&self.state).js = Some(js.clone());
    }

    /// `msg` was dropped unacked. This runs in a `Drop`, during a panic and
    /// with the bus away too: it copies, and asks nothing.
    pub(crate) fn keep(&self, msg: &Message) {
        let Some(delivery) = msg.delivery() else { return };
        // another unit's replay is not this one's to keep
        if msg.replay_elsewhere(&self.unit) {
            return;
        }
        let mark = MessageMark::in_delivery(Some(&delivery));
        {
            let mut state = locked(&self.state);
            let read = state.subjects.is_empty() || state.consumer_of(&msg.subject).is_some();
            if !read || state.written.contains(&mark) {
                return;
            }
            // the entry it replaces gives its bytes back first
            state.entries.remove(&mark);
            let entry = Entry {
                subject: msg.subject.clone(),
                copied: Copied::of(&msg.data, msg.headers()),
                consumer: msg.consumer().unwrap_or_default().to_string(),
                version: state.version.clone(),
                delivered: delivery.delivered,
                replay_of: delivery.replay_of,
                made: msg.made,
                why: msg.why().map(str::to_string),
                passed: false,
                refused: false,
            };
            state.entries.insert(mark, entry);
            self.some.store(true, Ordering::SeqCst);
        }
        watch();
    }

    fn take_out(&self, mark: MessageMark) {
        let mut state = locked(&self.state);
        state.entries.remove(&mark);
        self.some.store(!state.entries.is_empty(), Ordering::SeqCst);
    }

    /// `msg` was acked: a copy of it that was dropped is no longer left.
    pub(crate) fn acked(&self, msg: &Message) {
        if self.some.load(Ordering::SeqCst) {
            self.take_out(MessageMark::of(msg));
        }
    }

    /// `msg` came from the bus. False for a copy of one whose letter is
    /// written: it is not to be run.
    pub(crate) fn arrived(&self, msg: &Message) -> bool {
        if !self.some.load(Ordering::SeqCst) && !self.wrote.load(Ordering::SeqCst) {
            return true;
        }
        let Some(delivery) = msg.delivery() else { return true };
        self.came(MessageMark::in_delivery(Some(&delivery)), delivery.delivered)
    }

    /// A consumer made again gives a message for the first time: whatever the
    /// delivery, it takes the entry away.
    fn came(&self, mark: MessageMark, delivered: i64) -> bool {
        if delivered > 1 && locked(&self.state).written.contains(&mark) {
            return false;
        }
        self.take_out(mark);
        true
    }

    /// A puller or a message may hold it yet: it takes nothing more.
    fn close(&self) {
        let mut state = locked(&self.state);
        state.entries.clear();
        state.subjects = vec![(String::new(), String::new())];
        self.some.store(false, Ordering::SeqCst);
    }

    /// Ask the bus what became of what is left, and write the letters. False
    /// when the bus does not answer. With `ending`, letters only: two looks a
    /// moment apart would say nothing of a server that lags behind another, so
    /// what was acked is left to the looks of the thread.
    fn look(&self, ending: bool) -> bool {
        let (js, consumers) = {
            let state = locked(&self.state);
            let mut consumers: Vec<String> = state.entries.values().map(|entry| entry.consumer.clone()).collect();
            consumers.sort();
            consumers.dedup();
            match &state.js {
                Some(js) if !consumers.is_empty() => (js.clone(), consumers),
                _ => return true,
            }
        };
        for consumer in consumers {
            if !js.connected() {
                return false;
            }
            // the floor first: it passes over what the stream let go of too
            // a request with no answer ends the look, so that a run which waits
            // for it waits for one at most; the next look tries again
            let Ok(info) = js.consumer_info_if_any(&self.stream, &consumer) else { return false };
            let Ok(Some(fill)) = js.stream_fill(&self.stream) else { return false };
            let seen = Seen::of(info.as_ref().map_or(0, bus::consumer_floor), &fill);
            let mut due = Vec::new();
            {
                let mut state = locked(&self.state);
                state.entries.retain(|mark, entry| {
                    if entry.consumer != consumer {
                        return true;
                    }
                    match seen.fate(*mark, entry.made, entry.passed) {
                        Fate::Letter => due.push(*mark),
                        _ if ending => {}
                        Fate::Forget => return false,
                        Fate::Stay { passed } => entry.passed = passed,
                    }
                    true
                });
                self.some.store(!state.entries.is_empty(), Ordering::SeqCst);
            }
            due.sort_by_key(|mark| mark.seq);
            for mark in due {
                if !self.letter(&js, mark, seen.made) {
                    break;
                }
            }
        }
        true
    }

    /// Write the letter of the entry at `mark`, if it is there still. False
    /// when the queue does not take it: the entry stays.
    fn letter(&self, js: &JetStream, mark: MessageMark, made: Option<i64>) -> bool {
        let mut entry = {
            let mut state = locked(&self.state);
            let Some(entry) = state.entries.remove(&mark) else { return true };
            self.some.store(!state.entries.is_empty(), Ordering::SeqCst);
            if entry.copied.is_none() {
                LOST.fetch_add(1, Ordering::SeqCst);
                *locked(&LOST_LAST) = self.unit.clone();
                return true;
            }
            // from here a copy that comes is not run
            state.note_written(mark);
            self.wrote.store(true, Ordering::SeqCst);
            entry
        };
        let error = error_of(self.kind, entry.why.as_deref(), crate::lease::clustered());
        let Some(copied) = entry.copied.as_ref() else { return true };
        let header = |name| copied.headers.as_ref().and_then(|headers| bus::header(headers, name));
        let traced = header(trace::TRACEPARENT)
            .and_then(|parent| trace::Context::parse(parent, header(trace::TRACESTATE)))
            .unwrap_or_else(|| trace::Context::of_place(&self.stream, entry.made.or(made).unwrap_or(0), mark.seq));
        let named = if self.kind == Kind::Flow { &entry.consumer } else { &self.unit };
        let id = letter_id(named, &entry.version, &self.stream, mark);
        let died = Died {
            unit: &self.unit,
            subject: &entry.subject,
            attempts: entry.delivered,
            error: &error,
            payload: &copied.payload,
            version: &entry.version,
            trace: Some(&traced),
            message: Some(entry.replay_of.unwrap_or(mark.seq)),
            consumer: &entry.consumer,
            stored: mark.stored,
            received: bus::replay_stored(copied.headers.as_ref()),
            carried: &bus::envelope_of(copied.headers.as_ref()),
        };
        let says = match self.kind {
            Kind::Sink => format!("[{}]", self.unit),
            _ => format!("[vejas] {}:", self.unit),
        };
        match to_dlq_once(js, &died, &id) {
            Ok(stored) => {
                eprintln!("{says} stream seq {}: {error} -> DLQ", mark.seq);
                if let Some(count) = ON_LETTER.get().filter(|_| stored) {
                    count(&self.unit);
                }
                true
            }
            Err(e) => {
                if !std::mem::replace(&mut entry.refused, true) {
                    eprintln!("{says} stream seq {}: {error}; its dead letter cannot be written: {e} (tried again)", mark.seq);
                }
                let mut state = locked(&self.state);
                state.written.retain(|one| *one != mark);
                state.entries.insert(mark, entry);
                self.some.store(true, Ordering::SeqCst);
                false
            }
        }
    }
}

/// The error a letter keeps.
fn error_of(kind: Kind, why: Option<&str>, clustered: bool) -> String {
    let next = if kind == Kind::Sink { "delivery" } else { "run" };
    let mut error = match why {
        Some(why) => format!("{why}: the stream let go of it before its next {next}"),
        None if kind == Kind::Sink => "the stream let go of it before it was sent".into(),
        None => "the stream let go of it before it was run".into(),
    };
    if clustered {
        error.push_str(", another instance may have run it");
    }
    error
}

/// What a look learns of a consumer and its stream.
struct Seen {
    /// What the consumer acked everything up to.
    floor: u64,
    /// The first sequence the stream holds.
    first: u64,
    made: Option<i64>,
    /// The stream has a limit at which it lets go of what it holds.
    lets_go: bool,
}

#[derive(Debug, PartialEq)]
enum Fate {
    Forget,
    Letter,
    Stay { passed: bool },
}

impl Seen {
    fn of(floor: u64, fill: &Fill) -> Seen {
        let counted = !fill.refuses_new && (fill.max_msgs.is_some() || fill.max_bytes.is_some());
        let lets_go = !fill.state.max_age.is_zero() || counted;
        Seen { floor, first: fill.state.first_seq, made: fill.state.created, lets_go }
    }

    /// What becomes of the entry at `mark`, whose stream was made at `gave`,
    /// and which the floor had `passed` at the look before, or not.
    fn fate(&self, mark: MessageMark, gave: Option<i64>, passed: bool) -> Fate {
        if !self.lets_go {
            return Fate::Forget;
        }
        let another_store = self.made.is_some_and(|made| match gave {
            // A message stored since this stream was made is of it, whatever
            // older time was still held for the name as it came.
            Some(gave) => {
                gave.abs_diff(made) > BEFORE_MADE as u64 && (gave > made || mark.stored.is_none_or(|at| at < made))
            }
            None => mark.stored.is_some_and(|at| at.saturating_add(BEFORE_MADE) < made),
        });
        if mark.seq < self.first || another_store {
            return Fate::Letter;
        }
        // acked by another: at two looks in a row, as in a cluster the server
        // that answers for the consumer can let go of a message a moment
        // before the one that answers for the stream
        match (mark.seq <= self.floor, passed) {
            (true, true) => Fate::Forget,
            (true, false) => Fate::Stay { passed: true },
            (false, _) => Fate::Stay { passed: false },
        }
    }
}

/// The losses with no payload kept that are not said yet, and the last unit.
static LOST: AtomicU64 = AtomicU64::new(0);
static LOST_LAST: Mutex<String> = Mutex::new(String::new());

fn say_lost(now: bool) {
    static SAID: Mutex<Option<Instant>> = Mutex::new(None);
    let mut said = locked(&SAID);
    if LOST.load(Ordering::SeqCst) == 0 || !(now || said.is_none_or(|at| at.elapsed() >= Duration::from_secs(60))) {
        return;
    }
    *said = Some(Instant::now());
    eprintln!(
        "[vejas] the stream let go of messages before the bus gave them again, and their payloads were not kept, \
         16 MiB of them being held already: no dead letter (messages: {}, the last of {})",
        LOST.swap(0, Ordering::SeqCst),
        locked(&LOST_LAST),
    );
}

fn units() -> Vec<Arc<Left>> {
    locked(&UNITS).clone()
}

/// False when the bus did not answer for one of them.
fn look_at_all() -> bool {
    // one look at a time: the thread's and the last one
    static LOOKING: Mutex<()> = Mutex::new(());
    let _one = locked(&LOOKING);
    units().iter().fold(true, |answered, left| {
        let now = Instant::now();
        let one = left.look(false);
        if one {
            drop_ended(|state, each| std::ptr::eq(each, &**left) && had_its_time(state, now));
        }
        one && answered
    })
}

/// Whether an ended unit goes at a look, answered, that was begun at `now`.
fn had_its_time(state: &State, now: Instant) -> bool {
    state.entries.is_empty() || state.ended.is_some_and(|at| now.saturating_duration_since(at) >= GONE_AFTER)
}

fn none_left() -> bool {
    LOST.load(Ordering::SeqCst) == 0 && units().iter().all(|left| !left.some.load(Ordering::SeqCst))
}

static LOOKS: AtomicBool = AtomicBool::new(false);

/// Start the thread that looks, if none runs: it ends once nothing is left.
fn watch() {
    if LOOKS.swap(true, Ordering::SeqCst) {
        return;
    }
    let looks = || loop {
        thread::sleep(EVERY);
        look_at_all();
        say_lost(false);
        if none_left() {
            LOOKS.store(false, Ordering::SeqCst);
            // one may have been kept meanwhile
            if none_left() || LOOKS.swap(true, Ordering::SeqCst) {
                return;
            }
        }
    };
    if thread::Builder::new().name("left".into()).spawn(looks).is_err() {
        LOOKS.store(false, Ordering::SeqCst);
    }
}

/// One last look, for `within` at most and a second at least: at a stop, once
/// the units have ended and before the letters are announced. A sink with a
/// request under way is waited for first, a second at most: a stop waits for no
/// system.
pub fn last_look(within: Duration) {
    let until = Instant::now() + within.max(Duration::from_secs(1));
    let patience = Instant::now() + Duration::from_secs(1);
    while PULLERS.load(Ordering::SeqCst) > 0 && Instant::now() < patience {
        thread::sleep(Duration::from_millis(20));
    }
    if none_left() {
        return;
    }
    let (done, told) = std::sync::mpsc::channel();
    let looks = thread::Builder::new().name("left-end".into()).spawn(move || {
        look_at_all();
        say_lost(true);
        let _ = done.send(());
    });
    if looks.is_ok() {
        let _ = told.recv_timeout(until.saturating_duration_since(Instant::now()));
    }
    // held by the stream, past the stop's time, or the bus did not answer
    let kept: usize = units().iter().map(|left| locked(&left.state).entries.len()).sum();
    if kept > 0 {
        eprintln!(
            "[vejas] the units did not finish messages that they were given: the bus gives them again at the next \
             start if its stream still holds them, else they are lost (messages: {kept})"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    fn mark(seq: u64) -> MessageMark {
        MessageMark { seq, stored: Some(100 * S) }
    }

    fn seen(floor: u64, first: u64) -> Seen {
        Seen { floor, first, made: Some(0), lets_go: true }
    }

    #[test]
    fn what_is_left_is_a_letter_once_the_stream_let_go_of_it() {
        let unlimited = Seen { lets_go: false, ..seen(0, 20) };
        assert_eq!(unlimited.fate(mark(10), None, false), Fate::Forget);
        // below the first sequence, whatever the floor passed over
        for (floor, passed) in [(0, false), (15, false), (15, true)] {
            assert_eq!(seen(floor, 11).fate(mark(10), None, passed), Fate::Letter);
        }
        // on the stream: it comes again, or another acked it
        assert_eq!(seen(9, 10).fate(mark(10), None, true), Fate::Stay { passed: false });
        assert_eq!(seen(10, 10).fate(mark(10), None, false), Fate::Stay { passed: true });
        assert_eq!(seen(10, 10).fate(mark(10), None, true), Fate::Forget);
        // an older time still held for the name: the stream stored the message
        // after it was made, and it is of this one
        let next = Seen { made: Some(99 * S), ..seen(9, 1) };
        assert_eq!(next.fate(mark(10), Some(0), false), Fate::Stay { passed: false });
        // another store came back: more than 5 s before the stream was made
        let made = |at| Seen { made: Some(at), ..seen(50, 1) };
        assert_eq!(made(105 * S).fate(mark(10), None, false), Fate::Stay { passed: true });
        assert_eq!(made(105 * S + 1).fate(mark(10), None, true), Fate::Letter);
    }

    #[test]
    fn a_stream_made_at_another_time_is_another_store() {
        // on the stream, under the floor: only the store tells
        let fate = |gave: i64, made: i64| Seen { made: Some(made), ..seen(50, 1) }.fate(mark(10), Some(gave), true);
        assert_eq!(fate(0, 5 * S), Fate::Forget);
        assert_eq!(fate(5 * S, 0), Fate::Forget);
        // made again just after the message was stored
        assert_eq!(fate(0, 100 * S + 1), Fate::Letter);
        assert_eq!(fate(95 * S, 101 * S), Fate::Letter);
        // an older store came back
        assert_eq!(fate(90 * S, 0), Fate::Letter);
        // stored since the stream that answers was made: it is of that one
        assert_eq!(fate(0, 99 * S), Fate::Forget);
    }

    #[test]
    fn the_copies_of_a_thousand_letters_are_not_run() {
        let left = of("copies", "T", "copies", "", Kind::Flow);
        (1..=1000).for_each(|seq| locked(&left.state).note_written(mark(seq)));
        left.wrote.store(true, Ordering::SeqCst);
        assert!((1..=1000).all(|seq| !left.came(mark(seq), 2)));
        assert!(left.came(mark(1), 1), "the marks are for copies");
    }

    fn entry(subject: &str) -> Entry {
        Entry {
            subject: subject.into(),
            copied: None,
            consumer: "former".into(),
            version: String::new(),
            delivered: 1,
            replay_of: None,
            made: None,
            why: None,
            passed: false,
            refused: false,
        }
    }

    /// The Left of `unit`, with an entry on `subject`.
    fn with_an_entry(unit: &str, subject: &str) -> Arc<Left> {
        let left = of(unit, "T", unit, "", Kind::Sink);
        locked(&left.state).entries.insert(mark(1), entry(subject));
        left.some.store(true, Ordering::SeqCst);
        left
    }

    fn there(left: &Arc<Left>) -> bool {
        units().iter().any(|one| Arc::ptr_eq(one, left))
    }

    #[test]
    fn a_first_delivery_takes_an_entry_away() {
        let left = with_an_entry("first", "t.in");
        assert!(left.came(mark(1), 1) && !left.has_entries());
    }

    // No server: the entries have no connection, so no look asks anything.
    #[test]
    fn an_ended_unit_comes_back_or_goes_a_minute_later() {
        // with nothing left it goes at once
        let empty = of("empty", "T", "empty", "", Kind::Flow);
        removed("empty");
        assert!(!there(&empty));
        // with something left it stays, and is back under its name
        let back = with_an_entry("back", "t.in");
        removed("back");
        assert!(there(&back) && locked(&back.state).ended.is_some());
        assert!(Arc::ptr_eq(&of("back", "T", "back", "", Kind::Sink), &back));
        assert!(locked(&back.state).ended.is_none() && back.has_entries());
        // one that does not come back
        let gone = with_an_entry("gone-unit", "t.in");
        removed("gone-unit");
        let now = Instant::now();
        assert!(!had_its_time(&locked(&gone.state), now + GONE_AFTER / 2));
        assert!(had_its_time(&locked(&gone.state), now + GONE_AFTER));
    }

    #[test]
    fn a_unit_that_goes_on_takes_what_the_removed_one_left() {
        let reads = |subject: &str| [(subject.to_string(), "now".to_string())];
        let former = with_an_entry("former", "t.moved");
        locked(&former.state).entries.insert(mark(2), entry("t.other"));
        let next = of("former", "T", "next", "", Kind::Sink);
        let beside = of("former", "T", "beside", "", Kind::Sink);
        crate::durable::say_former("next", "former");
        // not before the former one is removed
        next.reads(&reads("t.moved"));
        assert!(!next.has_entries());
        removed("former");
        let state = locked(&next.state);
        assert_eq!(state.entries.keys().collect::<Vec<_>>(), [&mark(1)]);
        assert_eq!(state.entries[&mark(1)].consumer, "now");
        drop(state);
        // what nobody took stays, and one that never had the name takes nothing
        beside.reads(&reads("t.other"));
        assert!(!beside.has_entries() && former.has_entries());
        // and the other order: removed first, then the unit says what it reads
        crate::durable::say_former("beside", "former");
        beside.reads(&reads("t.other"));
        assert!(beside.has_entries() && !former.has_entries());
    }

    // A unit is removed with a message left, and the one that goes on from it
    // has its consumers: it is given the message, or the letter is its own.
    #[test]
    #[ignore]
    fn consumer_of_a_renamed_unit_takes_what_the_former_one_left() {
        let server = bus::live::Server::start();
        let url = server.url();
        let js = bus::connect(&url).unwrap().jetstream();
        let stream = bus::StreamConfig { max_msgs: 5, discard: bus::Discard::Old, ..bus::StreamConfig::bus("T", "t") };
        js.add_stream(&stream).unwrap();
        for (old, new, gone) in [("was_a", "now_a", false), ("was_b", "now_b", true)] {
            let subject = format!("t.{old}");
            let filters = std::slice::from_ref(&subject);
            let consumer = |name: &str, from| {
                js.create_new_consumer("T", name, filters, Duration::from_secs(1), from, None, &[]).unwrap();
                let left = of(&url, "T", name, "", Kind::Flow);
                let puller = js.pull_durable("T", name, None).unwrap().kept_for(&left);
                (puller, left)
            };
            let (puller, former) = consumer(old, None);
            former.reads(&[(subject.clone(), old.to_string())]);
            js.publish(&subject, "one").unwrap();
            let seq = js.stream_state("T").unwrap().last_seq;
            drop(one(&puller).expect("the message"));
            drop(puller);
            js.delete_consumer("T", old).unwrap();
            let (puller, next) = consumer(new, Some(seq));
            crate::durable::say_former(new, old);
            next.reads(&[(subject.clone(), new.to_string())]);
            run_ended(old, true);
            assert!(next.has_entries() && !former.has_entries(), "{new}");
            if gone {
                (0..5).for_each(|_| {
                    js.publish("t.filler", "x").unwrap();
                });
                next.look(false);
                assert_eq!(letters(&js, new).len(), 1);
            } else {
                one(&puller).expect("given to the one that goes on").ack().unwrap();
                next.look(false);
            }
            assert!(!next.has_entries(), "{new}");
            assert!(letters(&js, old).is_empty() && letters(&js, new).len() == usize::from(gone), "{new}");
        }
    }

    // What the stream let go of has its letter as the run ends. What it holds
    // is left to the looks that come, also what another acked meanwhile.
    #[test]
    #[ignore]
    fn consumer_of_an_ending_run_has_its_letters_at_once() {
        let server = bus::live::Server::start();
        let url = server.url();
        let js = bus::connect(&url).unwrap().jetstream();
        let stream = bus::StreamConfig { max_msgs: 2, discard: bus::Discard::Old, ..bus::StreamConfig::bus("T", "t") };
        js.add_stream(&stream).unwrap();
        js.create_pull_consumer("T", "c", &["t.in".into()], Duration::from_secs(30), None).unwrap();
        let left = of(&url, "T", "ending", "", Kind::Flow);
        left.reads(&[("t.in".into(), "c".into())]);
        let puller = js.pull_durable("T", "c", None).unwrap().kept_for(&left);
        js.publish("t.in", "one").unwrap();
        js.publish("t.in", "two").unwrap();
        let first = one(&puller).expect("the message");
        let second = one(&puller).expect("the message");
        second.keeper().nak().unwrap();
        drop((first, second));
        js.publish("t.filler", "x").unwrap();
        // another instance acks the second
        one(&js.pull_durable("T", "c", None).unwrap()).expect("a copy").ack().unwrap();
        thread::sleep(Duration::from_millis(200));
        let has = || locked(&left.state).entries.len();
        run_ended("ending", false);
        run_ended("ending", false);
        assert_eq!((letters(&js, "ending").len(), has()), (1, 1));
        left.look(false);
        left.look(false);
        assert_eq!(has(), 0);
    }

    #[test]
    fn a_stream_lets_go_at_a_limit_that_does_not_refuse() {
        let fill = |max_age, max_msgs, max_bytes, refuses_new| {
            let state = bus::StreamState {
                first_seq: 1,
                last_seq: 1,
                messages: 1,
                consumers: 0,
                max_age: Duration::from_secs(max_age),
                created: Some(0),
                first_stored: None,
            };
            Seen::of(0, &Fill { state, bytes: 0, max_msgs, max_bytes, max_msg_size: None, refuses_new }).lets_go
        };
        assert!(!fill(0, None, None, false));
        assert!(fill(60, None, None, true));
        assert!(fill(0, Some(10), None, false) && fill(0, None, Some(10), false));
        assert!(!fill(0, Some(10), Some(10), true));
    }

    #[test]
    fn a_letter_says_why_and_what_it_missed() {
        assert_eq!(error_of(Kind::Flow, Some("boom"), false), "boom: the stream let go of it before its next run");
        assert_eq!(error_of(Kind::Sink, Some("503"), false), "503: the stream let go of it before its next delivery");
        assert_eq!(error_of(Kind::Rule, None, false), "the stream let go of it before it was run");
        // what a message is given whose run is done, and whose emits waited
        let waited = "its run is done, and its emits waited for the bus";
        assert_eq!(
            error_of(Kind::Flow, Some(waited), false),
            "its run is done, and its emits waited for the bus: the stream let go of it before its next run"
        );
        assert_eq!(error_of(Kind::Sink, None, true), "the stream let go of it before it was sent, another instance may have run it");
    }

    #[test]
    fn a_process_keeps_16_mib_of_payloads_at_most() {
        let half = vec![0; MOST_BYTES / 2];
        let copy = |data: &[u8]| Copied::of(data, None);
        let (one, two) = (copy(&half), copy(&half));
        assert!(one.is_some() && two.is_some() && copy(b"x").is_none());
        drop(one);
        assert!(copy(b"x").is_some());
        // the headers count too
        let mut headers = HeaderMap::new();
        headers.insert("h", "v".repeat(MOST_BYTES / 2).as_str());
        assert!(Copied::of(b"", Some(&headers)).is_none());
        drop(two);
        assert!(Copied::of(b"", Some(&headers)).is_some());
        assert_eq!(HELD.load(Ordering::SeqCst), 0);
    }

    /// The letters of `unit` on the queue: their payloads and errors.
    fn letters(js: &JetStream, unit: &str) -> Vec<(String, String)> {
        let queue = crate::names::stream_of(js, crate::names::Record::Letters).unwrap();
        let last = js.stream_state(queue).map_or(0, |state| state.last_seq);
        (1..=last)
            .filter_map(|seq| js.get_message(queue, seq).ok())
            .filter_map(|message| serde_json::from_slice::<serde_json::Value>(&message.data).ok())
            .filter(|letter| letter["unit"] == unit)
            .map(|letter| {
                let text = |field: &str| letter[field].as_str().unwrap_or_default().to_string();
                let headers = letter["carried"].to_string();
                (format!("{} {headers}", text("payload")), text("last_error"))
            })
            .collect()
    }

    fn one(puller: &bus::Puller) -> Option<Message> {
        puller.round_within(1, Duration::from_secs(1)).unwrap().next()
    }

    // One server for the four lives: what a unit leaves comes again, or the
    // stream lets go of it, or it was acked, and a panic drops it too.
    #[test]
    #[ignore]
    fn consumer_that_left_a_message_is_given_it_again_or_has_its_letter() {
        let server = bus::live::Server::start();
        let url = server.url();
        let js = bus::connect(&url).unwrap().jetstream();
        let stream = |max_msgs| bus::StreamConfig { max_msgs, discard: bus::Discard::Old, ..bus::StreamConfig::bus("T", "t") };
        js.add_stream(&stream(5)).unwrap();
        // the puller of a unit on a subject of its own, and what it left
        let unit = |name: &str| {
            let subject = format!("t.{name}");
            let filters = std::slice::from_ref(&subject);
            js.create_pull_consumer("T", name, filters, Duration::from_secs(1), None).unwrap();
            let left = of(&url, "T", name, "", Kind::Flow);
            left.reads(&[(subject.clone(), name.to_string())]);
            (js.pull_durable("T", name, None).unwrap().kept_for(&left), left, subject)
        };
        let publish = |subject: &str, body: &str| {
            let mut carried = crate::envelope::Envelope::default();
            carried.headers = vec![("tenant".into(), "a".into())];
            js.publish_carrying(subject, body.as_bytes(), &carried).unwrap();
        };
        let fill = |n: usize| (0..n).for_each(|_| publish("t.filler", "x"));
        let has = |left: &Left| left.some.load(Ordering::SeqCst);

        // it comes again: nothing is left of it, and no letter
        let (puller, left, subject) = unit("again");
        publish(&subject, "one");
        drop(one(&puller).expect("the message"));
        assert!(has(&left));
        thread::sleep(Duration::from_millis(1200));
        let second = one(&puller).expect("given again");
        assert_eq!((second.delivery().unwrap().delivered, has(&left)), (2, false));
        second.ack().unwrap();
        left.look(false);
        assert!(!has(&left) && letters(&js, "again").is_empty());

        // acked: a copy that was dropped is not left
        let (puller, left, subject) = unit("acked");
        publish(&subject, "one");
        let first = one(&puller).expect("the message");
        let keeper = first.keeper();
        keeper.nak().unwrap();
        let copy = one(&puller).expect("a copy");
        drop(copy);
        assert!(has(&left));
        first.ack().unwrap();
        assert!(!has(&left));

        // the stream lets go of it: one letter, with its payload and headers,
        // and a copy that comes after it is not run
        let (puller, left, subject) = unit("gone");
        publish(&subject, "lost");
        let message = one(&puller).expect("the message");
        message.keeper().nak().unwrap();
        // taken before the first is dropped: as if it were on its way when the
        // look is made
        let copy = one(&puller).expect("a copy");
        message.because("boom");
        drop(message);
        fill(5);
        left.look(false);
        left.look(false);
        assert!(!has(&left));
        let letter = letters(&js, "gone");
        assert_eq!(letter.len(), 1, "{letter:?}");
        assert!(letter[0].0.starts_with("lost ") && letter[0].0.contains("tenant"), "{letter:?}");
        assert_eq!(letter[0].1, "boom: the stream let go of it before its next run");
        assert!(!left.arrived(&copy), "a copy after its letter");

        // a panic with a message in hand
        let (puller, left, subject) = unit("panic");
        publish(&subject, "held");
        let message = one(&puller).expect("the message");
        let panics = thread::spawn(move || {
            let _in_hand = message;
            panic!("with a message in hand");
        });
        assert!(panics.join().is_err() && has(&left));
        fill(5);
        left.look(false);
        assert_eq!(letters(&js, "panic").len(), 1);

        // a request with no answer ends the look: nothing answers for a
        // consumer of that name, and the one behind it is not asked
        let (puller, left, subject) = unit("unasked");
        publish(&subject, "one");
        drop(one(&puller).expect("the message"));
        fill(5);
        let other = MessageMark { seq: u64::MAX, stored: None };
        let nobody = Entry { consumer: "no.one".into(), ..entry(&subject) };
        locked(&left.state).entries.insert(other, nobody);
        assert!(!left.look(false) && letters(&js, "unasked").is_empty());
        forget("unasked");

        // what the puller's inbox still holds as it goes
        let (puller, left, subject) = unit("inbox");
        publish(&subject, "unread");
        let round = puller.round_of(1).unwrap();
        thread::sleep(Duration::from_millis(500));
        drop(round);
        drop(puller);
        assert!(has(&left));
        forget("inbox");
        assert!(!has(&left));
    }

    // Another instance acked it: the floor is past it while the stream holds
    // it, at two looks. And a stream with no limit keeps everything.
    #[test]
    #[ignore]
    fn consumer_floor_past_a_message_for_two_looks_forgets_it() {
        let server = bus::live::Server::start();
        let url = format!("{},{}", server.url(), server.url());
        let js = bus::connect(&url).unwrap().jetstream();
        let bounded = bus::StreamConfig { max_msgs: 100, discard: bus::Discard::Old, ..bus::StreamConfig::bus("T", "t") };
        js.add_stream(&bounded).unwrap();
        js.create_pull_consumer("T", "c", &["t.in".into()], Duration::from_secs(30), None).unwrap();
        let left = of(&url, "T", "floor", "", Kind::Sink);
        let puller = js.pull_durable("T", "c", None).unwrap().kept_for(&left);
        js.publish("t.in", "one").unwrap();
        let message = one(&puller).expect("the message");
        message.keeper().nak().unwrap();
        drop(message);
        let has = || left.some.load(Ordering::SeqCst);
        left.look(false);
        assert!(has(), "not acked");
        // another instance acks it
        one(&js.pull_durable("T", "c", None).unwrap()).expect("a copy").ack().unwrap();
        thread::sleep(Duration::from_millis(200));
        left.look(false);
        assert!(has(), "one look");
        left.look(false);
        assert!(!has() && letters(&js, "floor").is_empty(), "two looks");
    }
}
