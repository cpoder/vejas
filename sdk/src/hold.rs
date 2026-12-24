//! The hold (ADR-0040): while a system is down, a unit keeps what it has in
//! hand, says that it holds, and tries again, less and less often, until the
//! system answers. One piece of code for a flow, which runs its message
//! again, and for a sink, which delivers it again: [`hold`] over [`Again`].
//! A sink that holds in a loop of its own (kafka-out) says it with [`Hold`].

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::bus;
use crate::clock::epoch_secs;
use crate::hop::Host;
use crate::pull::ack_wait;
use crate::span::Span;
use crate::trace;
use crate::{Config, RUNNING};

// ───────────────────────── the settings ─────────────────────────

/// The longest wait between two tries, whatever a setting or a system says.
pub const LONGEST: Duration = Duration::from_secs(3600);

/// The values `WHEN_DOWN` takes, the default first.
pub const WHEN_DOWN: &[&str] = &["hold", "dead-letter"];

/// Whether a unit with this configuration holds while its system is down
/// (`WHEN_DOWN`), which it does unless it says `"dead-letter"`. An error for
/// any other value.
pub fn holds(config: &Config) -> Result<bool, String> {
    match config.0.get("WHEN_DOWN") {
        None => Ok(true),
        Some(value) => match value.as_str() {
            Some("hold") => Ok(true),
            Some("dead-letter") => Ok(false),
            _ => Err(format!("WHEN_DOWN is \"hold\" or \"dead-letter\", not {value}")),
        },
    }
}

/// Asks a system whether it is up (`HEALTH_URL`), or says why it is not.
pub type Health = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

/// How a unit tries again while a system is down: a service's settings for
/// the flows that call it, a sink's own for itself.
#[derive(Clone)]
pub struct Pace {
    /// `ATTEMPTS`: the tries in hand, the first one included, before the unit
    /// says that it holds.
    pub attempts: i64,
    /// `DELAY_MS`: the wait between two of them, and before the first probe.
    pub delay: Duration,
    /// `PROBE_MAX_MS`: the longest wait between two probes.
    pub max: Duration,
    /// What a probe asks first. None: the probe is the try itself.
    pub health: Option<Health>,
}

impl std::fmt::Debug for Pace {
    // the check of a HEALTH_URL holds the credentials it sends: never printed
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pace")
            .field("attempts", &self.attempts)
            .field("delay", &self.delay)
            .field("max", &self.max)
            .field("health", &self.health.is_some())
            .finish()
    }
}

impl Pace {
    pub fn of(config: &Config, health: Option<Health>) -> Pace {
        Pace {
            attempts: config.0.get("ATTEMPTS").and_then(Value::as_i64).unwrap_or(3).max(1),
            delay: Duration::from_millis(config.u64_or("DELAY_MS", 1000).max(1)).min(LONGEST),
            max: Duration::from_millis(config.u64_or("PROBE_MAX_MS", 60_000).max(1)).min(LONGEST),
            health,
        }
    }
}

// ───────────────────────── a person's acts ─────────────────────────

/// A person's act on a hold (ADR-0040, point 5). What is asked is one word:
/// the generation of the hold it targets, then a number of the act's own.
/// Only that hold takes it, and the act that asked is confirmed only by the
/// hold taking that very word: a hold that ended, a new one, or a second act
/// asked at the same time confirm nothing.
#[derive(Default)]
pub struct Ask {
    asked: AtomicU64,
    taken: AtomicU64,
}

impl Ask {
    /// Ask it of the hold of generation `generation`: the word that hold
    /// takes, or None when an act is asked already and not taken yet.
    pub fn of(&self, generation: u64) -> Option<u64> {
        static ACTS: AtomicU64 = AtomicU64::new(0);
        let word = (generation << 32) | ((ACTS.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff);
        self.asked.compare_exchange(0, word, Ordering::SeqCst, Ordering::SeqCst).is_ok().then_some(word)
    }

    /// Whether the hold took `word`.
    pub fn took(&self, word: u64) -> bool {
        self.taken.load(Ordering::SeqCst) == word
    }

    /// Ask it no longer: false when the hold took it meanwhile.
    pub fn withdraw(&self, word: u64) -> bool {
        self.asked.compare_exchange(word, 0, Ordering::SeqCst, Ordering::SeqCst).is_ok()
    }

    /// The hold of generation `generation` takes what was asked of it.
    fn take(&self, generation: u64) -> bool {
        let asked = self.asked.load(Ordering::SeqCst);
        if asked == 0 || asked >> 32 != generation || !self.withdraw(asked) {
            return false;
        }
        self.taken.store(asked, Ordering::SeqCst);
        true
    }
}

/// What a person asks of a unit that holds: to let go of its message, or to
/// probe now. The unit's loop takes them.
#[derive(Default)]
pub struct Acts {
    pub release: Ask,
    pub probe_now: Ask,
    /// The holds this unit went into: each has its number, its generation.
    holds: AtomicU64,
}

impl Acts {
    fn next_generation(&self) -> u64 {
        (self.holds.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff
    }
}

// ───────────────────────── a hold that is seen ─────────────────────────

/// The message a unit holds on.
#[derive(Clone, Debug)]
pub struct On {
    /// The subject it came on.
    pub subject: String,
    pub stream_seq: Option<u64>,
    /// Its trace, which the hold's events continue.
    pub trace: trace::Context,
}

/// A hold as people and agents see it (ADR-0040, point 4): what `/topology`
/// shows of it ([`Held::doc`]), and what its events say ([`Held::event`]).
#[derive(Clone, Debug)]
pub struct Held {
    /// The system the unit waits for. None: a hold after dead letters in a
    /// row, which waits for a person (ADR-0015, Amendment E).
    pub service: Option<String>,
    pub since: u64,
    pub last_error: String,
    /// The status the system answered last, when it answered one.
    pub status: Option<u16>,
    pub tries: i64,
    pub probes: u64,
    pub next_probe_at: u64,
    /// The messages behind the one it holds on, when the bus says.
    pub behind: Option<u64>,
    pub on: On,
    /// The dead letters in a row it stopped after.
    pub in_a_row: Option<u32>,
    pub generation: u64,
    /// The unit holds no longer: the last thing said of a hold.
    pub over: bool,
}

impl Held {
    pub fn doc(&self) -> Value {
        let mut doc = json!({
            "service": self.service, "since": self.since, "last_error": self.last_error,
            "behind": self.behind, "subject": self.on.subject, "stream_seq": self.on.stream_seq,
            "generation": self.generation,
        });
        match self.in_a_row {
            Some(n) => doc["in_a_row"] = n.into(),
            None => {
                doc["status"] = self.status.into();
                doc["tries"] = self.tries.into();
                doc["probes"] = self.probes.into();
                doc["next_probe_at"] = self.next_probe_at.into();
            }
        }
        doc
    }

    /// What `transition` of this hold says on `<root>.flow.events`: what the
    /// runtime wrote itself, never the payload.
    pub fn event(&self, unit: &str, transition: &str) -> Value {
        let now = epoch_secs();
        let mut event = json!({
            "transition": transition, "ts": now, "unit": unit, "service": self.service,
            "subject": self.on.subject, "stream_seq": self.on.stream_seq, "since": self.since,
            "held_secs": now.saturating_sub(self.since), "probes": self.probes, "status": self.status,
            "trace_id": format!("{:032x}", self.on.trace.trace_id),
        });
        if let Some(n) = self.in_a_row {
            event["in_a_row"] = n.into();
        }
        event
    }

    /// Announce a transition of this hold on `<root>.flow.events`, as dead
    /// letters are on `<root>.dlq.events`: an ordinary subject a flow or a
    /// sink can page someone from.
    pub fn announce(&self, js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str) {
        let subject = format!("{subj_root}.flow.events");
        let body = serde_json::to_vec(&self.event(unit, transition)).unwrap_or_default();
        if let Err(e) = js.publish_traced(&subject, body, &self.on.trace) {
            eprintln!("[vejas] {unit}: {transition} event not published: {e}");
        }
    }
}

/// Where a unit reads: what the events of its hold and the count of the
/// messages behind it need.
#[derive(Clone, Copy)]
pub struct Place<'a> {
    pub js: &'a bus::JetStream,
    pub stream: &'a str,
    pub durable: &'a str,
    pub subj_root: &'a str,
}

/// The unit that holds.
#[derive(Clone, Copy)]
pub struct Holder<'a> {
    pub name: &'a str,
    /// What its log lines begin with.
    pub says: &'a str,
    /// Who shows its state ([`Host::hold`]).
    pub host: &'a dyn Host,
    pub acts: &'a Acts,
    /// Whether it runs: a stop ends every wait.
    pub alive: &'a dyn Fn() -> bool,
    /// None in a test without a bus: nothing is announced.
    pub place: Option<Place<'a>>,
}

impl Holder<'_> {
    fn wait(&self, pause: Duration, generation: u64, woken: &mut dyn FnMut() -> bool) -> Woken {
        let until = Instant::now() + pause;
        loop {
            if !(self.alive)() {
                return Woken::Stop;
            }
            if generation != 0 && self.acts.release.take(generation) {
                return Woken::Release;
            }
            if generation != 0 && self.acts.probe_now.take(generation) {
                return Woken::ProbeNow;
            }
            let now = Instant::now();
            if now >= until || woken() {
                return Woken::Due;
            }
            std::thread::sleep((until - now).min(Duration::from_millis(100)));
        }
    }
}

/// Why a unit's wait ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Woken {
    Due,
    Stop,
    Release,
    ProbeNow,
}

/// A hold: quiet at first, while the unit tries again in hand, then said
/// ([`Hold::say`]) until it is over ([`Hold::over`]). One dropped without a
/// word, by a panic, shows no longer.
pub struct Hold<'a> {
    holder: &'a Holder<'a>,
    began: Instant,
    pub state: Held,
}

impl<'a> Hold<'a> {
    /// The hold of the message `on` while `service` is down, not said yet.
    pub fn of(holder: &'a Holder<'a>, service: Option<&str>, why: &str, status: Option<u16>, on: On) -> Hold<'a> {
        let state = Held {
            service: service.map(str::to_string),
            since: epoch_secs(),
            last_error: why.to_string(),
            status,
            tries: 1,
            probes: 0,
            next_probe_at: 0,
            behind: None,
            on,
            in_a_row: None,
            generation: 0,
            over: false,
        };
        Hold { holder, began: Instant::now(), state }
    }

    /// Whether it is said, and a person can act on it.
    pub fn said(&self) -> bool {
        self.state.generation != 0
    }

    /// The unit is held from now on: said in the log, on the bus and in its
    /// state, with a number of its own for a person's acts.
    pub fn say(&mut self) {
        self.state.generation = self.holder.acts.next_generation();
        match &self.state.service {
            Some(service) => eprintln!("{} held while {service} is down: {}", self.holder.says, self.state.last_error),
            None => eprintln!("{} {}", self.holder.says, self.state.last_error),
        }
        self.announce("held");
    }

    /// Show it as it is, before a wait of `next`: the unit has `in_hand`
    /// messages behind the one it holds on, and the bus has the others.
    pub fn show(&mut self, next: Duration, in_hand: u64) {
        self.state.next_probe_at = epoch_secs() + next.as_secs();
        self.state.behind = self.holder.place.and_then(|at| {
            let info = at.js.consumer_info(at.stream, at.durable).ok()?;
            Some(info["num_pending"].as_u64()? + in_hand)
        });
        self.holder.host.hold(self.holder.name, &self.state);
    }

    /// Wait `pause`. A stop ends the wait at once; so does `woken`, and, once
    /// the hold is said, a release or a probe a person asked for.
    pub fn wait(&self, pause: Duration, woken: &mut dyn FnMut() -> bool) -> Woken {
        self.holder.wait(pause, self.state.generation, woken)
    }

    /// The hold ends with `transition`: `resumed`, `failed`, `released` or
    /// `stopped`.
    pub fn over(&mut self, transition: &str) {
        if !self.said() || self.state.over {
            return;
        }
        self.announce(transition);
        self.state.over = true;
        self.holder.host.hold(self.holder.name, &self.state);
        if let Some(service) = &self.state.service {
            let says = self.holder.says;
            match transition {
                "resumed" | "failed" => eprintln!("{says} {service} answers again, {transition}"),
                other => eprintln!("{says} held for {} s, {other}", self.began.elapsed().as_secs()),
            }
        }
    }

    fn announce(&self, transition: &str) {
        if let Some(at) = self.holder.place {
            self.state.announce(at.js, at.subj_root, self.holder.name, transition);
        }
    }

    fn note(&self) -> HoldNote {
        HoldNote {
            service: self.state.service.clone().unwrap_or_default(),
            millis: self.began.elapsed().as_millis() as u64,
            tries: self.state.tries,
            probes: self.state.probes,
        }
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        if self.said() && !self.state.over {
            self.state.over = true;
            self.holder.host.hold(self.holder.name, &self.state);
        }
    }
}

/// What the trace record says of a hold: the service, how long the message
/// was in hand, its tries and the probes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldNote {
    pub service: String,
    pub millis: u64,
    pub tries: i64,
    pub probes: u64,
}

impl HoldNote {
    pub fn on(&self, span: Span) -> Span {
        span.attr("vejas.hold.service", self.service.clone())
            .attr("vejas.hold.ms", self.millis)
            .attr("vejas.hold.tries", self.tries)
            .attr("vejas.hold.probes", self.probes)
    }
}

// ───────────────────────── holding ─────────────────────────

/// Why a try did not pass: a system is down, as far as the unit can tell.
pub struct Down {
    /// The system, as the state and the events name it.
    pub service: String,
    pub why: String,
    pub status: Option<u16>,
    /// How long the system asked to be left alone (`Retry-After`).
    pub after: Option<Duration>,
    pub pace: Pace,
}

/// Which try [`Again::again`] makes.
#[derive(Clone, Copy, Debug)]
pub struct Try {
    /// None in hand is left after it: the unit is held next, or is already.
    pub last: bool,
    /// The probes made, this one included.
    pub probes: u64,
}

/// How a hold ended.
pub struct Over<E> {
    pub end: E,
    /// `resumed`, or `failed` when what it held on is a dead letter that no
    /// later try would change.
    pub transition: &'static str,
    pub status: Option<u16>,
}

/// What a unit holds, and how it tries it again: a flow runs its message, a
/// sink delivers those it has in hand.
pub trait Again {
    /// What a hold ends with.
    type End;
    /// Try again: how it ended, or why the system is still down.
    fn again(&mut self, at: Try) -> Result<Over<Self::End>, Down>;
    /// A person lets go of the message, which `last` kept from passing.
    fn release(&mut self, last: &Down) -> Self::End;
    /// The message it holds on.
    fn on(&self) -> On;
    /// The hold is said: what the unit has to record of it.
    fn held(&mut self, _hold: &Held) {}
    /// Whether what came meanwhile is worth a probe at once.
    fn woken(&mut self) -> bool {
        false
    }
    /// The messages it has in hand behind the one it holds on.
    fn behind(&self) -> u64 {
        0
    }
}

/// What became of what a unit held.
pub enum Ended<E> {
    Over(E, HoldNote),
    /// The unit stops: what it has in hand goes back to the bus now.
    Stopped,
}

/// Hold what `first` kept from passing (ADR-0040, point 2). It is tried again
/// in hand, `DELAY_MS` apart, up to `ATTEMPTS` tries, with nothing announced:
/// a blip costs a delay and nothing else. Then the unit is held: it says so,
/// and probes, after `DELAY_MS` and twice as long each time up to
/// `PROBE_MAX_MS`: the `HEALTH_URL` of the system that failed last when it
/// has one, the try itself otherwise. A system that says when to come back
/// (`Retry-After`) is not asked before; one that says more than
/// `PROBE_MAX_MS` is not waited for in silence. Probes are not deliveries.
/// The hold ends with the try that passes, a failure no later try changes, a
/// release, or a stop.
pub fn hold<A: Again>(holder: &Holder, first: Down, what: &mut A) -> Ended<A::End> {
    let mut hold = Hold::of(holder, Some(&first.service), &first.why, first.status, what.on());
    let (attempts, delay) = (first.pace.attempts, first.pace.delay);
    let mut down = first;
    // 1. In hand.
    while hold.state.tries < attempts && down.after.is_none_or(|after| after <= down.pace.max) {
        if hold.wait(down.after.unwrap_or_default().max(delay), &mut || false) == Woken::Stop {
            return Ended::Stopped;
        }
        hold.state.tries += 1;
        match what.again(Try { last: hold.state.tries >= attempts, probes: 0 }) {
            Ok(over) => return Ended::Over(over.end, hold.note()),
            Err(next) => {
                down = next;
                failed(&mut hold, &down, what.on());
            }
        }
    }
    if !(holder.alive)() {
        return Ended::Stopped;
    }
    // 2. Held: said, and probed until the system answers.
    hold.say();
    what.held(&hold.state);
    let mut pause = delay.min(down.pace.max);
    loop {
        let next = pause.max(down.after.unwrap_or_default()).min(LONGEST);
        hold.show(next, what.behind());
        match hold.wait(next, &mut || what.woken()) {
            Woken::Stop => {
                hold.over("stopped");
                return Ended::Stopped;
            }
            Woken::Release => {
                let end = what.release(&down);
                hold.over("released");
                return Ended::Over(end, hold.note());
            }
            Woken::Due | Woken::ProbeNow => {}
        }
        hold.state.probes += 1;
        if let Some(Err(e)) = down.pace.health.as_ref().map(|health| health()) {
            down.why = format!("{}: {e}", down.service);
            down.after = None;
            hold.state.last_error = down.why.clone();
            pause = (pause * 2).min(down.pace.max);
            continue;
        }
        hold.state.tries += 1;
        match what.again(Try { last: true, probes: hold.state.probes }) {
            Ok(over) => {
                hold.state.status = over.status;
                hold.over(over.transition);
                return Ended::Over(over.end, hold.note());
            }
            Err(next) => {
                // another system is down now: its probes start from its delay
                pause = if next.service == down.service { pause * 2 } else { next.pace.delay }.min(next.pace.max);
                down = next;
                failed(&mut hold, &down, what.on());
            }
        }
    }
}

fn failed(hold: &mut Hold, down: &Down, on: On) {
    hold.state.service = Some(down.service.clone());
    hold.state.last_error = down.why.clone();
    hold.state.status = down.status;
    hold.state.on = on;
}

// ───────────────────────── in hand ─────────────────────────

/// How long after the runtime was told to stop the messages in hand go back
/// to the bus although a call of theirs is under way: the process leaves
/// 800 ms after it told its units.
const STOP_GRACE: Duration = Duration::from_millis(450);

/// The messages a unit has in hand, kept in progress until each is settled,
/// so that no other instance is given one however long its tries and its
/// waits last. One thread for them all tells the bus every third of the ack
/// wait, and sleeps while there is none. When the runtime stops while a call
/// is under way, the thread gives them back, first to last: a stop waits for
/// no system, and they are the first the next holder takes, in order.
pub struct InHand {
    /// What is kept, and the bell that says it is some again, or over.
    kept: Arc<(Mutex<Kept>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Kept {
    keepers: VecDeque<(u64, bus::Keeper)>,
    next: u64,
    /// When the bus was last told, or the first message taken.
    last: Option<Instant>,
    over: bool,
}

impl Kept {
    fn tell(&mut self, every: Duration) {
        if self.last.is_some_and(|at| at.elapsed() >= every) {
            for (_, keeper) in &self.keepers {
                if keeper.in_progress().is_err() {
                    // the connection takes no writes: each would wait for it
                    break;
                }
            }
            self.last = Some(Instant::now());
        }
    }

    fn give_back(&mut self) {
        for (_, keeper) in self.keepers.drain(..) {
            if keeper.nak().is_err() {
                break;
            }
        }
        self.last = None;
    }
}

impl InHand {
    pub fn start() -> InHand {
        InHand::while_runs(&RUNNING)
    }

    /// `running`: the runtime's flag, or a test's.
    pub(crate) fn while_runs(running: &'static AtomicBool) -> InHand {
        let wait = ack_wait();
        // zero is the server's default, 30 s
        let wait = if wait.is_zero() { Duration::from_secs(30) } else { wait };
        let every = (wait / 3).max(Duration::from_millis(200));
        let shared: Arc<(Mutex<Kept>, Condvar)> = Arc::default();
        let thread = {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let (kept, bell) = &*shared;
                let mut stopping: Option<Instant> = None;
                // told and given back under the lock: once a message is out
                // of the list, nothing more is said of it
                let mut kept = locked(kept);
                while !kept.over {
                    if kept.keepers.is_empty() {
                        kept = bell.wait(kept).unwrap_or_else(PoisonError::into_inner);
                        continue;
                    }
                    if running.load(Ordering::SeqCst) {
                        kept.tell(every);
                    } else if stopping.get_or_insert_with(Instant::now).elapsed() >= STOP_GRACE {
                        kept.give_back();
                        return;
                    }
                    kept = bell.wait_timeout(kept, Duration::from_millis(50)).unwrap_or_else(PoisonError::into_inner).0;
                }
            })
        };
        InHand { kept: shared, thread: Some(thread) }
    }

    /// Keep a message in progress, behind those in hand, until [`InHand::done`]
    /// is told the number this gives.
    pub fn keep(&self, keeper: bus::Keeper) -> u64 {
        let mut kept = locked(&self.kept.0);
        if kept.keepers.is_empty() {
            kept.last = Some(Instant::now());
            self.kept.1.notify_one();
        }
        kept.next += 1;
        let number = kept.next;
        kept.keepers.push_back((number, keeper));
        number
    }

    /// A message is settled next: it is kept no longer.
    pub fn done(&self, number: u64) {
        let mut kept = locked(&self.kept.0);
        if let Some(at) = kept.keepers.iter().position(|(n, _)| *n == number) {
            kept.keepers.remove(at);
        }
    }

    /// Give the messages still in hand back to the bus at once, first to
    /// last, to come before those after them.
    pub fn give_back(&self) {
        locked(&self.kept.0).give_back();
    }
}

fn locked(kept: &Mutex<Kept>) -> MutexGuard<'_, Kept> {
    kept.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Drop for InHand {
    fn drop(&mut self) {
        locked(&self.kept.0).over = true;
        self.kept.1.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_act_is_taken_once_by_the_hold_it_was_asked_of() {
        let acts = Acts::default();
        let (first, second) = (acts.next_generation(), acts.next_generation());
        let word = acts.release.of(first).unwrap();
        assert!(!acts.release.take(second) && !acts.release.took(word), "not by another hold");
        assert_eq!(acts.release.of(second), None, "one act at a time");
        assert!(acts.release.take(first) && acts.release.took(word));
        assert!(!acts.release.take(first) && !acts.release.withdraw(word), "once");
        // nobody took it in time: it is asked no longer
        let word = acts.release.of(second).unwrap();
        assert!(acts.release.withdraw(word) && !acts.release.take(second) && !acts.release.took(word));
    }
}
