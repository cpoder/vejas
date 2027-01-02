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
use crate::clock::{epoch_secs, Moment};
use crate::settings::{setting, text, whole, Kind, Setting, DAY_MS};
use crate::hop::Host;
use crate::pull::ack_wait;
use crate::span::Span;
use crate::trace;
use crate::{Config, RUNNING};

// ───────────────────────── the settings ─────────────────────────

/// What a unit holds on while the bus does not store what it sends: its stream
/// is full, or has no leader. In place of a system's name ([`Held::service`]).
pub const THE_BUS: &str = "the bus";

/// The longest wait between two tries, whatever a setting or a system says.
pub const LONGEST: Duration = Duration::from_secs(3600);

/// The values `WHEN_DOWN` takes, the default first.
pub const WHEN_DOWN: &[&str] = &["hold", "dead-letter"];

/// What a sink and a declared service read of the hold.
pub const HOLD: &[Setting] = &[
    setting(
        "WHEN_DOWN",
        Kind::OneOf { among: &WHEN_DOWN, default: Some("hold") },
        "what becomes of a message while the system is down",
    ),
    whole("ATTEMPTS", 1, 1_000_000, 3, "the tries in hand, the first one included, before the unit says that it holds"),
    whole("DELAY_MS", 1, DAY_MS, 1000, "the wait between two tries in hand, and before the first probe"),
    whole("PROBE_MAX_MS", 1, DAY_MS, 60_000, "the longest wait between two probes (an hour at most is waited)"),
    text("HEALTH_URL", "a URL asked before a try while the system is down: 2xx says that it is up"),
];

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
            attempts: config.whole("ATTEMPTS").map_or(3, |n| n as i64),
            delay: Duration::from_millis(config.whole("DELAY_MS").unwrap_or(1000)).min(LONGEST),
            max: Duration::from_millis(config.whole("PROBE_MAX_MS").unwrap_or(60_000)).min(LONGEST),
            health,
        }
    }

    /// A hold on the bus: a probe is one small publish, which is cheap to make
    /// often.
    pub fn of_the_bus() -> Pace {
        Pace { attempts: 3, delay: Duration::from_secs(1), max: Duration::from_secs(5), health: None }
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
            "generation": self.generation, "trace_id": format!("{:032x}", self.on.trace.trace_id),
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
    /// sink can page someone from. While the connection to the bus is down it
    /// goes out once that is back, and no answer is waited for.
    pub fn announce(&self, js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str) {
        let subject = format!("{subj_root}.flow.events");
        let body = serde_json::to_vec(&self.event(unit, transition)).unwrap_or_default();
        let told = match js.connected() {
            true => js.publish_traced(&subject, body, &self.on.trace).map(|_| ()),
            false => js.bus().publish_traced(&subject, body, &self.on.trace),
        };
        if let Err(e) = told {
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
    /// Whether it runs, and what it has in hand is its own
    /// ([`InHand::ours`]): every wait ends once it does not.
    pub alive: &'a dyn Fn() -> bool,
    /// None in a test without a bus: nothing is announced.
    pub place: Option<Place<'a>>,
}

/// What a unit says while its connection to the bus is down.
const BUS_AWAY: &str = "the connection to the bus is down: nothing is sent meanwhile";

/// How often a unit that waits looks for what ends its wait.
const LOOK_EVERY: Duration = Duration::from_millis(100);

impl Holder<'_> {
    /// Whether a message may be sent now: the unit runs, what it has in hand
    /// is its own, and the bus can take the ack.
    pub(crate) fn may_send(&self) -> bool {
        (self.alive)() && self.reaches_the_bus()
    }

    /// Wait until a message may be sent. False when none will: the unit
    /// stops, or what it has in hand is its own no more.
    pub(crate) fn ready(&self) -> bool {
        self.wait(Duration::ZERO, 0, &mut |_| false) == Woken::Due
    }

    /// The connection to the bus is up. While it is down, no message is sent:
    /// its ack would go nowhere, and the bus would give it again.
    fn reaches_the_bus(&self) -> bool {
        self.place.is_none_or(|at| at.js.connected())
    }

    fn wait(&self, pause: Duration, generation: u64, woken: &mut dyn FnMut(Duration) -> bool) -> Woken {
        let until = Instant::now() + pause;
        let mut away = false;
        let ended = loop {
            if !(self.alive)() {
                break Woken::Stop;
            }
            if generation != 0 && self.acts.release.take(generation) {
                break Woken::Release;
            }
            if generation != 0 && self.acts.probe_now.take(generation) {
                break Woken::ProbeNow;
            }
            let looked = Instant::now();
            let left = until.saturating_duration_since(looked);
            let mut nap = left.min(LOOK_EVERY);
            if !self.reaches_the_bus() {
                if !away {
                    away = true;
                    eprintln!("{} {BUS_AWAY}", self.says);
                    self.host.waits(self.name, Some(BUS_AWAY));
                }
                nap = LOOK_EVERY;
            } else if left.is_zero() || woken(left) {
                break Woken::Due;
            }
            // none after a `woken` that waited
            std::thread::sleep(nap.saturating_sub(looked.elapsed()));
        };
        if away {
            self.host.waits(self.name, None);
        }
        ended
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
    /// `held` went out on the bus.
    announced: bool,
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
        Hold { holder, began: Instant::now(), state, announced: false }
    }

    /// Whether it is said, and a person can act on it.
    pub fn said(&self) -> bool {
        self.state.generation != 0
    }

    /// The unit is held from now on: said in the log, and with a number of its
    /// own for a person's acts. Its state says so, then the bus, with the
    /// first [`Hold::show`].
    pub fn say(&mut self) {
        self.state.generation = self.holder.acts.next_generation();
        match self.system() {
            Some(THE_BUS) => eprintln!("{} held, the bus does not store what it sends: {}", self.holder.says, self.state.last_error),
            Some(system) => eprintln!("{} held while {system} is down: {}", self.holder.says, self.state.last_error),
            None => eprintln!("{} {}", self.holder.says, self.state.last_error),
        }
    }

    /// What the log calls the system that is down. A sink's has no name but
    /// the sink's own.
    fn system(&self) -> Option<&str> {
        let service = self.state.service.as_deref()?;
        let unit = self.holder.name;
        Some(if unit.strip_prefix("connector:").unwrap_or(unit) == service { "its system" } else { service })
    }

    /// Show it as it is, before a wait of `next`: the unit has `in_hand`
    /// messages behind the one it holds on, and the bus has the others. A bus
    /// that is away or slow is not waited for to count them: neither the state
    /// nor the next probe is late for it.
    pub fn show(&mut self, next: Duration, in_hand: u64) {
        self.state.next_probe_at = epoch_secs() + next.as_secs();
        let on_the_bus = self.holder.place.filter(|at| at.js.connected()).and_then(|at| at.js.pending_within(at.stream, at.durable, Duration::from_secs(1)));
        self.state.behind = on_the_bus.map(|pending| pending + in_hand);
        self.holder.host.hold(self.holder.name, &self.state);
        if !std::mem::replace(&mut self.announced, true) {
            self.announce("held");
        }
    }

    /// Wait `pause`. A stop ends the wait at once; so does `woken`, and, once
    /// the hold is said, a release or a probe a person asked for.
    pub fn wait(&self, pause: Duration, woken: &mut dyn FnMut(Duration) -> bool) -> Woken {
        self.holder.wait(pause, self.state.generation, woken)
    }

    /// The hold ends with `transition`: `resumed`, `failed`, `released` or
    /// `stopped`.
    pub fn over(&mut self, transition: &str) {
        if !self.said() || self.state.over {
            return;
        }
        self.state.over = true;
        self.holder.host.hold(self.holder.name, &self.state);
        if let Some(system) = self.system() {
            let says = self.holder.says;
            match transition {
                "resumed" if system == THE_BUS => eprintln!("{says} the bus stores what it sends again, resumed"),
                "resumed" | "failed" => eprintln!("{says} {system} answers again, {transition}"),
                other => eprintln!("{says} held for {} s, {other}", self.began.elapsed().as_secs()),
            }
        }
        self.announce(transition);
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
            last_error: self.state.last_error.clone(),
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
/// was in hand, its tries, the probes, and why the last that failed did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldNote {
    pub service: String,
    pub millis: u64,
    pub tries: i64,
    pub probes: u64,
    pub last_error: String,
}

impl HoldNote {
    pub fn on(&self, span: Span) -> Span {
        span.attr("vejas.hold.service", self.service.clone())
            .attr("vejas.hold.ms", self.millis)
            .attr("vejas.hold.tries", self.tries)
            .attr("vejas.hold.probes", self.probes)
            .attr("vejas.hold.last_error", self.last_error.clone())
    }
}

/// The span of the hop that a held message has from the start of its hold,
/// beside the one its run ends with: failed, and marked `vejas.hold`. Its
/// place is a child of the message's hop ([`trace::Context::child`]).
pub fn held_span(span: Span, why: &str) -> Span {
    span.attr("vejas.hold", true).failed(why)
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
    /// This try had something pass before it met the refusal: the next ones
    /// start from the first delay.
    pub went_on: bool,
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
    /// A person lets go of the message, which `last` kept from passing. None
    /// when it could not be done yet: it is asked again in a second, still
    /// releasing.
    fn release(&mut self, last: &Down) -> Option<Self::End>;
    /// The message it holds on.
    fn on(&self) -> On;
    /// The hold is said: what the unit has to record of it.
    fn held(&mut self, _hold: &Held) {}
    /// Whether what came meanwhile is worth a probe at once. Asked over and
    /// over during a wait that has `left` to go: it may itself wait that
    /// long, half a second at most.
    fn woken(&mut self, _left: Duration) -> bool {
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
    /// The unit stops: what it has in hand goes back to the bus now. Or the
    /// bus has taken it back ([`InHand::ours`]).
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
        if hold.wait(down.after.unwrap_or_default().max(delay), &mut |_| false) == Woken::Stop {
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
        match hold.wait(next, &mut |left| what.woken(left)) {
            Woken::Stop => {
                hold.over("stopped");
                return Ended::Stopped;
            }
            Woken::Release => loop {
                if let Some(end) = what.release(&down) {
                    hold.over("released");
                    return Ended::Over(end, hold.note());
                }
                if hold.wait(Duration::from_secs(1), &mut |_| false) == Woken::Stop {
                    hold.over("stopped");
                    return Ended::Stopped;
                }
            },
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
        // the check may have lasted
        if !holder.may_send() {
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
                pause = after_a_probe(pause, &down, &next);
                down = next;
                failed(&mut hold, &down, what.on());
            }
        }
    }
}

/// The wait before the probe that follows one which found `next`: twice the
/// last, and the first delay once another system is down, or once a try went
/// on before it met the refusal.
fn after_a_probe(pause: Duration, down: &Down, next: &Down) -> Duration {
    if next.service == down.service && !next.went_on { pause * 2 } else { next.pace.delay }.min(next.pace.max)
}

fn failed(hold: &mut Hold, down: &Down, on: On) {
    hold.state.service = Some(down.service.clone());
    hold.state.last_error = down.why.clone();
    hold.state.status = down.status;
    hold.state.on = on;
}

// ───────────────────────── in hand ─────────────────────────

/// How long after the runtime was told to stop the messages in hand go back
/// to the bus although a call of theirs is under way. By then the last
/// request the unit sent for more is over: the bus would answer it with the
/// first of them, which would leave with the process and come again after the
/// ack wait, behind the others. The process leaves 800 ms after it told its
/// units.
const STOP_GRACE: Duration = Duration::from_millis(bus::PULL_EXPIRES_MS + 50);

/// The messages a unit has in hand, kept in progress until each is settled,
/// so that no other instance is given one however long its tries and its
/// waits last. One thread for them all tells the bus every third of the ack
/// wait, and sleeps while there is none. When the runtime stops while a call
/// is under way, the thread gives them back, first to last: a stop waits for
/// no system, and they are the first the next holder takes, in order. A unit
/// that waits for such a call to be answered says so ([`InHand::busy`]).
///
/// They are the unit's ([`InHand::ours`]) while the bus takes its word for
/// them. A bus that was not reached for an ack wait gives them to another
/// instance: a third of it before, the unit sends none of them any more, and
/// says no more of them.
pub struct InHand {
    /// What is kept, and the bell that says it is some again, or over.
    kept: Arc<(Mutex<Kept>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct Kept {
    keepers: VecDeque<(u64, bus::Keeper)>,
    next: u64,
    /// How long the bus waits for word of a message, and how often it is told.
    wait: Duration,
    every: Duration,
    /// Since when, at the earliest, the bus waits for word of one of them:
    /// when it last took the unit's, or was asked for the message.
    word: Option<Moment>,
    /// What it was told since, when, and its own word on it.
    asked: Vec<(Moment, bus::Word)>,
    /// When it may have begun to wait anew, at the latest. By the clock that
    /// is never ahead: what waits for the bus to take them back must not be
    /// cut short by a wall clock that is set.
    told: Option<Instant>,
    /// It took no word in time: they are the unit's no more, whatever comes.
    lost: bool,
    /// How many [`Busy`] live.
    busy: usize,
    over: bool,
}

/// While one lives, a stop of the runtime gives nothing in hand back: it stays
/// in progress on the bus. It has no bound of its own, so whoever takes one
/// drops it once its call is answered, or once the stop has waited long enough.
pub struct Busy(Arc<(Mutex<Kept>, Condvar)>);

impl Drop for Busy {
    fn drop(&mut self) {
        locked(&self.0 .0).busy -= 1;
    }
}

/// How long after an ack wait the bus has surely taken a message back.
const TAKEN_BACK: Duration = Duration::from_millis(500);

impl Kept {
    fn of(wait: Duration) -> Kept {
        Kept {
            keepers: VecDeque::new(),
            next: 0,
            wait,
            every: (wait / 3).max(Duration::from_millis(200)),
            word: None,
            asked: Vec::new(),
            told: None,
            lost: false,
            busy: 0,
            over: false,
        }
    }

    /// Hear what the bus took. A word counts from when it was said, and for
    /// nothing once the one before it is too old: the bus may have given the
    /// messages away between the two.
    fn hear(&mut self) {
        self.lost |= self.word.is_some_and(|word| word.elapsed() >= self.wait - self.every);
        // the last one that came speaks for those before it
        let Some(came) = self.asked.iter_mut().rposition(|(_, word)| word.came()) else { return };
        let said = self.asked.drain(..=came).next_back().map(|(said, _)| said);
        if !self.lost {
            self.word = said;
        }
        self.told = Some(Instant::now());
    }

    /// Tell the bus that they are in progress, every third of its wait, and
    /// again at each third of that while it says nothing.
    fn tell(&mut self) {
        self.hear();
        let lately = |at: Moment, within: Duration| at.elapsed() < within;
        if self.lost
            || self.word.is_none_or(|word| lately(word, self.every))
            || self.asked.last().is_some_and(|(said, _)| lately(*said, self.every / 3))
        {
            return;
        }
        // told while the connection is down, it would hear it once that is
        // back, theirs or not
        let Some((_, last)) = self.keepers.back().filter(|(_, last)| last.connected()) else { return };
        let said = Moment::now();
        // none after an error: the connection takes no writes, and each would
        // wait for it
        let before = self.keepers.len() - 1;
        if self.keepers.iter().take(before).all(|(_, keeper)| keeper.in_progress().is_ok()) {
            self.asked.extend(last.in_progress_said().map(|word| (said, word)));
        }
        self.told = Some(Instant::now());
    }

    fn give_back(&mut self) {
        self.hear();
        // those that are the unit's no more may be in another's hands: given
        // back, they would go to a third
        if !self.lost {
            for (_, keeper) in &self.keepers {
                if keeper.nak().is_err() {
                    break;
                }
            }
        }
        self.empty();
    }

    /// None is in hand any more.
    fn empty(&mut self) {
        self.keepers.clear();
        self.asked.clear();
        (self.word, self.told, self.lost) = (None, None, false);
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
        let shared = Arc::new((Mutex::new(Kept::of(wait)), Condvar::new()));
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
                    let stopped = !running.load(Ordering::SeqCst);
                    if stopped && stopping.get_or_insert_with(Instant::now).elapsed() >= STOP_GRACE && kept.busy == 0 {
                        kept.give_back();
                        return;
                    }
                    if !stopped || kept.busy > 0 {
                        kept.tell();
                    }
                    kept = bell.wait_timeout(kept, Duration::from_millis(50)).unwrap_or_else(PoisonError::into_inner).0;
                }
            })
        };
        InHand { kept: shared, thread: Some(thread) }
    }

    /// Keep a message in progress, behind those in hand, until [`InHand::done`]
    /// is told the number this gives. The bus has waited for word of it
    /// `since` then, at the earliest.
    pub fn keep(&self, keeper: bus::Keeper, since: Moment) -> u64 {
        let mut kept = locked(&self.kept.0);
        if kept.keepers.is_empty() {
            self.kept.1.notify_one();
        }
        // the oldest word stands for them all, and what the bus was told
        // before says nothing of this one
        kept.word = kept.word.filter(|word| word.elapsed() > since.elapsed()).or(Some(since));
        kept.asked.clear();
        kept.told = Some(Instant::now());
        kept.next += 1;
        let number = kept.next;
        kept.keepers.push_back((number, keeper));
        number
    }

    /// Wait for a call under way when the runtime stops: see [`Busy`].
    pub fn busy(&self) -> Busy {
        locked(&self.kept.0).busy += 1;
        Busy(self.kept.clone())
    }

    /// Whether the messages in hand are still the unit's: the bus took its
    /// word for them within the ack wait, less a third of it. One it sends
    /// later may be in another instance's hands. Once they are not, they stay
    /// so until they are let go ([`InHand::let_go`]).
    pub fn ours(&self) -> bool {
        let mut kept = locked(&self.kept.0);
        kept.hear();
        !kept.lost
    }

    /// A message is settled next: it is kept no longer.
    pub fn done(&self, number: u64) {
        let mut kept = locked(&self.kept.0);
        if let Some(at) = kept.keepers.iter().position(|(n, _)| *n == number) {
            kept.keepers.remove(at);
        }
        if kept.keepers.is_empty() {
            kept.empty();
        }
    }

    /// Give the messages still in hand back to the bus at once, first to
    /// last, to come before those after them.
    pub fn give_back(&self) {
        locked(&self.kept.0).give_back();
    }

    /// Let go of messages that are the unit's no more, and wait until the bus
    /// has surely taken back those no other instance took: asked for some
    /// then, it gives them first, before the messages after them. A bus that
    /// stalls reads what it was told once it goes on, and waits anew from
    /// then: `read` says that it has read it, if it does. A stop ends the wait.
    pub fn let_go(&self, alive: &dyn Fn() -> bool, read: &dyn Fn() -> bool) {
        let unheard = {
            let mut kept = locked(&self.kept.0);
            kept.keepers.clear();
            kept.hear();
            !kept.asked.is_empty()
        };
        if unheard && read() {
            locked(&self.kept.0).told = Some(Instant::now());
        }
        while alive() {
            let mut kept = locked(&self.kept.0);
            // a word that it takes late has it wait anew
            kept.hear();
            if kept.told.is_none_or(|told| told.elapsed() >= kept.wait + TAKEN_BACK) {
                break;
            }
            drop(kept);
            std::thread::sleep(Duration::from_millis(50));
        }
        locked(&self.kept.0).empty();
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
    fn the_pace_reads_a_number_written_as_a_text() {
        let config = serde_json::json!({"ATTEMPTS": "9", "DELAY_MS": " 20 ", "PROBE_MAX_MS": "500"});
        let read = crate::settings::read("a sink", HOLD, config.as_object().cloned().unwrap(), &Default::default());
        let pace = Pace::of(&read.ok().unwrap(), None);
        assert_eq!((pace.attempts, pace.delay.as_millis(), pace.max.as_millis()), (9, 20, 500));
    }

    /// A system that fails its first tries for these reasons, then answers.
    struct Fails(Vec<&'static str>);

    impl Fails {
        fn next(&mut self) -> Option<Down> {
            let why = (!self.0.is_empty()).then(|| self.0.remove(0))?;
            let pace = Pace { attempts: 3, delay: Duration::ZERO, max: Duration::ZERO, health: None };
            Some(Down { service: "crm".into(), why: why.into(), status: None, after: None, pace, went_on: false })
        }
    }

    #[test]
    fn a_hold_on_the_bus_probes_after_5_s_at_most_and_from_1_s_once_a_try_went_on() {
        let down = |went_on| {
            let pace = Pace::of_the_bus();
            Down { service: THE_BUS.into(), why: String::new(), status: None, after: None, pace, went_on }
        };
        let pace = down(false).pace;
        assert_eq!((pace.attempts, pace.delay.as_secs()), (3, 1));
        let mut pause = pace.delay;
        let pauses = [false, false, false, false, true, false].map(|went_on| {
            pause = after_a_probe(pause, &down(false), &down(went_on));
            pause.as_secs()
        });
        assert_eq!(pauses, [2, 4, 5, 5, 1, 2]);
    }

    impl Again for Fails {
        type End = ();
        fn again(&mut self, _: Try) -> Result<Over<()>, Down> {
            self.next().map_or(Ok(Over { end: (), transition: "resumed", status: None }), Err)
        }
        fn release(&mut self, _: &Down) -> Option<()> {
            None
        }
        fn on(&self) -> On {
            On { subject: "vx.t".into(), stream_seq: None, trace: trace::Hop::begin(None).context() }
        }
    }

    #[test]
    fn a_hop_says_why_the_last_try_that_failed_did() {
        struct Unseen;
        impl Host for Unseen {
            fn observing(&self) -> bool {
                false
            }
            fn hop(&self, _: crate::hop::HopEvent<'_>) {}
        }
        // in hand, then held
        for (whys, tries, probes) in [(vec!["refused", "timed out"], 3, 0), (vec!["refused", "timed out", "HTTP 503", "HTTP 502"], 5, 2)] {
            let (last, acts) = (*whys.last().unwrap(), Acts::default());
            let holder = Holder { name: "flow:t", says: "[flow:t]", host: &Unseen, acts: &acts, alive: &|| true, place: None };
            let mut system = Fails(whys);
            let Ended::Over((), note) = hold(&holder, system.next().unwrap(), &mut system) else { panic!("it was told to stop") };
            assert_eq!((note.tries, note.probes, note.last_error.as_str()), (tries, probes, last));
            let hop = trace::Hop::begin(None);
            let span = note.on(Span::hop(&hop, crate::span::Kind::Client, "flow:t", 0));
            let said = span.attrs.iter().find(|(name, _)| *name == "vejas.hold.last_error");
            assert!(matches!(said, Some((_, crate::span::Attr::Str(why))) if why == last));
        }
    }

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

    /// What is kept with an ack wait of 30 s, told every 10, when the bus
    /// last took a word `secs` ago.
    fn last_word(secs: u64) -> Kept {
        Kept { word: Some(ago(secs)), ..Kept::of(Duration::from_secs(30)) }
    }

    fn ago(secs: u64) -> Moment {
        Moment::ago(Duration::from_secs(secs))
    }

    /// How long ago the bus last took a word, in seconds.
    fn age(kept: &Kept) -> u64 {
        kept.word.unwrap().elapsed().as_secs()
    }

    #[test]
    fn what_is_in_hand_is_the_units_until_a_third_before_the_ack_wait_is_over() {
        for (secs, lost) in [(0, false), (19, false), (20, true), (3600, true)] {
            let mut kept = last_word(secs);
            kept.hear();
            assert_eq!(kept.lost, lost, "{secs} s after the last word");
        }
    }

    #[test]
    fn a_word_that_the_bus_took_counts_from_when_it_was_said() {
        let mut kept = last_word(19);
        let (says, word) = bus::Word::of_test();
        kept.asked.push((ago(9), word));
        kept.hear();
        assert_eq!((kept.lost, age(&kept)), (false, 19), "it said nothing yet");
        says.send(()).unwrap();
        kept.hear();
        assert_eq!((kept.lost, age(&kept)), (false, 9));
        assert!(kept.asked.is_empty() && kept.told.unwrap().elapsed() < Duration::from_secs(5));
    }

    // Asked again while it says nothing: the last word speaks for those before.
    #[test]
    fn a_word_speaks_for_those_before_it_and_not_for_those_after() {
        let mut kept = last_word(18);
        let (mut say, mut words): (Vec<_>, Vec<_>) = (0..3).map(|_| bus::Word::of_test()).unzip();
        kept.asked = [8, 5, 2].map(ago).into_iter().zip(words.drain(..)).collect();
        say.remove(1).send(()).unwrap();
        kept.hear();
        assert_eq!((age(&kept), kept.asked.len()), (5, 1));
        // one that comes after a later one says nothing new
        let _ = say.remove(0).send(());
        kept.hear();
        assert_eq!((age(&kept), kept.asked.len()), (5, 1));
        say.remove(0).send(()).unwrap();
        kept.hear();
        assert_eq!((age(&kept), kept.asked.len()), (2, 0));
    }

    // The bus may have given the messages away between the two words.
    #[test]
    fn a_word_that_comes_too_late_gives_nothing_back() {
        let mut kept = last_word(21);
        let (says, word) = bus::Word::of_test();
        kept.asked.push((ago(1), word));
        says.send(()).unwrap();
        for _ in 0..2 {
            kept.hear();
            assert!(kept.lost);
        }
        assert!(kept.told.is_some(), "the bus waits anew all the same");
    }
}
