//! The sink loop every sink driver runs, and what a driver says of a message
//! ([`Failed`]).

use std::cell::Cell;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::bus;
use crate::dlq::{letter_id, to_dlq, to_dlq_once, Died};
use crate::envelope::{Carries, Envelope, Sends};
use crate::hold::{self, Again, Down, Ended, Held, HoldNote, Holder, InHand, On, Over, Pace, Place, Try, LONGEST};
use crate::hop::{self, summarize, trace_preview, HopEvent};
use crate::left;
use crate::durable;
use crate::pull::{self, ack_wait, MessageMark};
use crate::span::{now_nanos, Kind, Span};
use crate::trace;
use crate::{Ctx, MAX_DELIVERIES};

/// What a sink does with one message: see [`Ctx::consume`].
type One<'a> = dyn Fn(&[u8], &Envelope, &trace::Context, Option<u64>) -> Result<Option<String>, Failed> + 'a;
/// What a sink does with several: see [`Ctx::consume_several`].
type Several<'a> = dyn Fn(&[Each]) -> Result<Passed, Failed> + 'a;
/// Why a sink does not send a header a flow set, or None when it does.
type LeavesOut<'a> = dyn Fn(&str) -> Option<&'static str> + 'a;

/// What a sink does with the messages in hand.
#[derive(Clone, Copy)]
enum Handler<'a> {
    One(&'a One<'a>),
    /// `most` messages at once, and `most_bytes` of their payloads.
    Several { most: usize, most_bytes: usize, make: &'a Several<'a> },
}

/// What passed of the messages that a sink made at once
/// ([`Ctx::consume_several`]): what the system answered for the first one, and
/// for each of those behind it that passed with it, in their order.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Passed {
    pub first: Option<String>,
    pub behind: Vec<Option<String>>,
    /// The system had them before, and took none of them now: that says nothing
    /// of a message that it answered an error a moment ago.
    pub already: bool,
}

impl Passed {
    /// What it says of the `given` messages that the sink got: it says nothing
    /// of another.
    fn among(mut self, given: usize) -> Passed {
        self.behind.truncate(given - 1);
        self
    }
}

/// Why a sink did not deliver one message, as its driver can tell: whether
/// the fault is the message's, the system's, or not known. The loop does the
/// rest ([`Ctx::consume`]). An error given as a text is [`Failed::Down`].
#[derive(Debug, PartialEq, Eq)]
pub enum Failed {
    /// The message cannot pass, however often it is sent: the system refused
    /// it for what it is (HTTP 400), or it cannot be put in a request. It is
    /// a dead letter at once.
    Lasting(String),
    /// The system takes no message now: no connection, or an answer that says
    /// so (HTTP 503). The message stays first, and the sink holds until the
    /// system takes it. `after`: how long the system asks to be left alone
    /// (`Retry-After`).
    Down { why: String, status: Option<u16>, after: Option<Duration> },
    /// The system was there, and nothing says whose fault the failure is: it
    /// answered an error (HTTP 500, the status of a command), refused the
    /// credential or what it was asked (HTTP 401, 403), broke the
    /// connection once it was made, or gave no answer in time. The message is
    /// tried again, then the message after it says: when that one passes, this
    /// one is a dead letter; when it fails too, the sink holds.
    Answered { why: String, status: Option<u16> },
    /// The system took a part of the message and can never take what is left.
    /// It is a dead letter at once, whose payload is `rest` in place of the
    /// message: a replay sends that alone.
    Part { why: String, rest: Vec<u8> },
}

impl Failed {
    /// [`Failed::Down`], with no status and no time to come back.
    pub fn down(why: impl Into<String>) -> Failed {
        Failed::Down { why: why.into(), status: None, after: None }
    }

    /// [`Failed::Answered`], with no status.
    pub fn answered(why: impl Into<String>) -> Failed {
        Failed::Answered { why: why.into(), status: None }
    }

    pub fn why(&self) -> &str {
        match self {
            Failed::Lasting(why) | Failed::Down { why, .. } | Failed::Answered { why, .. } | Failed::Part { why, .. } => why,
        }
    }
}

impl From<String> for Failed {
    fn from(why: String) -> Failed {
        Failed::down(why)
    }
}

impl From<&str> for Failed {
    fn from(why: &str) -> Failed {
        Failed::down(why)
    }
}

impl Ctx {
    /// The sink loop: a durable pull consumer on `subject`, one call of
    /// `handler` per message, in order, and an ack when it passed.
    ///
    /// When it did not, [`Failed`] says why, and the sink does what a flow
    /// does while a system it calls is down (ADR-0040): it tries the message
    /// again in hand, then holds and probes until the system answers. The
    /// messages behind it wait. A message the system refuses while it takes
    /// the one after it is a dead letter, and holds nobody else. With
    /// `WHEN_DOWN = "dead-letter"` a message that failed comes back later
    /// instead, behind others, and is a dead letter at its fifth delivery.
    ///
    /// `handler` does the side effect for one message and gets the trace
    /// context to hand on (ADR-0034): an HTTP sink sends it as `traceparent`,
    /// an exec sink as `TRACEPARENT` in the child's environment, so a
    /// downstream system that traces hangs its spans under the sink's. It may
    /// return what the downstream answered: the events ring shows its
    /// beginning (rejected facts, skips…), the trace record keeps it whole.
    /// It must end: bound every call it makes, for the messages in hand are
    /// kept from every other instance until it does.
    pub fn consume<E: Into<Failed>>(
        &self,
        subject: &str,
        handler: impl Fn(&[u8], &trace::Context) -> Result<Option<String>, E>,
    ) -> Result<(), String> {
        let sends = if self.body_alone() { Sends::Body } else { Sends::Parts(Carries::NOTHING) };
        self.consume_with(subject, sends, None, Handler::One(&|data, _, trace, _| handler(data, trace).map_err(Into::into)))
    }

    /// The same loop for a sink that has a place for some of what a message
    /// carries beside its body (ADR-0042, ADR-0043): `handler` gets the parts
    /// of the key, headers, time and id the message came with that `sends`
    /// says the sink sends ([`Ctx::sends`]). A part a flow set that the sink
    /// does not send is named on its hop, never dropped in silence; with
    /// [`Sends::Body`] (`OPTIONS = "body"`) the sink sends the body alone,
    /// knowingly, and nothing is named.
    pub fn consume_carrying(
        &self,
        subject: &str,
        sends: Sends,
        handler: impl Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, None, Handler::One(&|data, envelope, trace, _| handler(data, envelope, trace)))
    }

    /// [`Ctx::consume_carrying`] for a sink that tells its system which
    /// message it sends: `handler` gets, last, the message's sequence in the
    /// stream, the same at each delivery of it, another for a replay.
    pub fn consume_numbered(
        &self,
        subject: &str,
        sends: Sends,
        handler: impl Fn(&[u8], &Envelope, &trace::Context, Option<u64>) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, None, Handler::One(&handler))
    }

    /// The same loop for a sink that makes several messages at once, as a
    /// transaction does: `handler` gets the first message in hand and those
    /// behind it, in the order of the stream, `most` at most and `most_bytes`
    /// of their payloads together (the first one whatever its size). It makes
    /// as many of them as it likes, from the first and with none left out
    /// between two, and says which passed ([`Passed`]), or why the first one
    /// did not: it never says so of another. Those that passed are settled at
    /// once, whatever stops meanwhile. The others stay in hand: the next of
    /// them is the first at the next call.
    ///
    /// A message that is asked after the first one failed, to tell whose
    /// fault it is, comes alone.
    pub fn consume_several(
        &self,
        subject: &str,
        sends: Sends,
        (most, most_bytes): (usize, usize),
        handler: impl Fn(&[Each]) -> Result<Passed, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, None, Handler::Several { most, most_bytes, make: &handler })
    }

    /// The same loop for a sink that sends the headers a flow set, but some:
    /// `leaves_out` says why it does not send one, or None when it does. A
    /// header it leaves out is named on the hop (`header <name>`) and once
    /// on the log with the reason, never dropped in silence (ADR-0043, point
    /// 3); `handler` gets the headers it sends.
    pub fn consume_carrying_but(
        &self,
        subject: &str,
        sends: Sends,
        leaves_out: impl Fn(&str) -> Option<&'static str>,
        handler: impl Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        let handler = |data: &[u8], envelope: &Envelope, trace: &trace::Context, _| handler(data, envelope, trace);
        self.consume_with(subject, sends, Some(&leaves_out), Handler::One(&handler))
    }

    /// Whether this sink's manifest asks for the body alone (`OPTIONS = "body"`).
    pub fn body_alone(&self) -> bool {
        self.config.str("OPTIONS").is_some_and(|o| o.trim().eq_ignore_ascii_case("body"))
    }

    /// What this sink sends beside a message's body (ADR-0043, point 3): what
    /// its manifest's `OPTIONS` declares among the parts its driver has a
    /// place for (`can`), else `default`.
    pub fn sends(&self, can: Carries, default: Carries) -> Result<Sends, String> {
        Ok(Carries::declared(self.config.str("OPTIONS").as_deref(), can)?.unwrap_or(Sends::Parts(default)))
    }

    /// This sink's own durable consumer, which its name gives, or
    /// [`Ctx::durable_as`]. It reads through it, or through one of its
    /// subject's ([`durable::shared`]).
    pub fn durable(&self) -> String {
        self.durable_as.clone().unwrap_or_else(|| own_durable(&self.name))
    }

    /// The system a sink delivers to, as the state and the events of its hold
    /// name it: the sink's own name.
    pub fn service(&self) -> &str {
        self.name.strip_prefix("connector:").unwrap_or(&self.name)
    }

    /// This sink as one that holds (ADR-0040): what [`hold::hold`] and
    /// [`hold::Hold`] need of it.
    pub fn holder<'a>(&'a self, js: &'a bus::JetStream, durable: &'a str, says: &'a str, alive: &'a dyn Fn() -> bool) -> Holder<'a> {
        Holder {
            name: &self.name,
            says,
            host: &*self.host,
            acts: &self.acts,
            alive,
            place: Some(Place { js, stream: &self.stream, durable, subj_root: &self.subj_root }),
        }
    }

    /// The loop of a sink that delivers its messages in turn, compiled once
    /// for every sink: a closure per driver would compile it again for each
    /// (see the note in `bus`).
    fn consume_with(
        &self,
        subject: &str,
        sends: Sends,
        leaves_out: Option<&LeavesOut>,
        handler: Handler,
    ) -> Result<(), String> {
        let holds = hold::holds(&self.config)?;
        let pace = Pace::of(&self.config, self.health.clone());
        let (js, durable, sub) = self.pull(subject)?;
        let hand = Hand::new(self, &js, &durable, subject, sends, leaves_out);
        let (its_own, gone) = (hand.alive(), Cell::new(false));
        let (says, alive) = (format!("[{}]", self.name), || its_own() && !gone.get());
        let holder = self.holder(&js, &durable, &says, &alive);
        let mut said: Option<Instant> = None;
        // its messages go in turn: one round is enough of them in hand
        hand.rounds(bus::PULL_BATCH, usize::MAX, pulls(self, &sub), &|| false, |hand| {
            let mut in_turn = InTurn { hand, handler, sub: &sub, gone: &gone };
            if holds {
                in_order(&mut in_turn, &holder, self.service(), &pace, &mut said);
            } else {
                while in_turn.len() > 0 && holder.ready() {
                    in_turn.once(pace.delay);
                }
            }
            Ok(())
        })
    }

    /// The sink loop for a sink that delivers its messages in batches
    /// (kafka-out, ADR-0044 point 3): a durable pull consumer on `subject`
    /// that instances share, as [`Ctx::consume_carrying`] runs. A batch is
    /// the messages of one round, and of the rounds after it while the bus
    /// has more at hand, up to `most` messages, or until their payloads
    /// reach `most_bytes`. `deliver` gets them in order, with what the sink
    /// sends of what each carried and the trace context to hand on, and
    /// says what became of each, in order ([`Settled`]). No more messages are
    /// taken meanwhile: a system that is down holds the sink for as long as
    /// `deliver` keeps the batch, which it says itself ([`hold::Hold`]).
    ///
    /// The messages are kept in progress until the batch is settled, so that
    /// no other instance is given them. Once the bus was not reached for too
    /// long they may be another's: `deliver` gets, beside them, whether the
    /// unit runs and they are its own, and sends none after that says no. A
    /// message it did not get done, when the unit stops or fails, is given
    /// back to the bus at once ([`Settled::Left`]), to come before the
    /// messages after it. An error beside the outcomes fails the unit once
    /// they are settled.
    ///
    /// `deliver` is given the name of the consumer read, last: what a hold
    /// asks the bus about ([`Ctx::holder`]).
    pub fn consume_batches(
        &self,
        subject: &str,
        sends: Sends,
        most: usize,
        most_bytes: usize,
        deliver: impl FnMut(&[Taken], &dyn Fn() -> bool, &InHand, &mut UntilTold, &str) -> (Vec<Settled>, Result<(), String>),
    ) -> Result<(), String> {
        hold::holds(&self.config)?;
        let (js, durable, sub) = self.pull(subject)?;
        self.batches(subject, sends, most, most_bytes, &js, &durable, pulls(self, &sub), &|| sub.has_more(), deliver)
    }

    /// The loop of [`Ctx::consume_batches`], on the rounds `rounds` gives:
    /// the pull's, or a test's. `more` says of the last one what
    /// [`bus::Puller::has_more`] does.
    #[allow(clippy::too_many_arguments)]
    fn batches<R: IntoIterator<Item = bus::Message>>(
        &self,
        subject: &str,
        sends: Sends,
        most: usize,
        most_bytes: usize,
        js: &bus::JetStream,
        durable: &str,
        rounds: impl FnMut(bool, usize) -> Result<R, String>,
        more: &dyn Fn() -> bool,
        mut deliver: impl FnMut(&[Taken], &dyn Fn() -> bool, &InHand, &mut UntilTold, &str) -> (Vec<Settled>, Result<(), String>),
    ) -> Result<(), String> {
        let delay = Pace::of(&self.config, None).delay;
        let hand = Hand::new(self, js, durable, subject, sends, None);
        let alive = hand.alive();
        hand.rounds(most, most_bytes, rounds, more, |hand| {
            let began = (Instant::now(), now_nanos());
            let values: Vec<Vec<(String, String)>> = hand.queue.iter().map(|p| p.msg.header_values(&p.envelope)).collect();
            let taken: Vec<Taken> = hand
                .queue
                .iter()
                .zip(&values)
                .map(|(p, headers)| Taken {
                    data: &p.msg.data,
                    subject: &p.msg.subject,
                    stream_seq: p.stream_seq(),
                    envelope: &p.envelope,
                    headers,
                    trace: &p.carried,
                    delivery: p.msg.delivery(),
                    request: Cell::new(None),
                })
                .collect();
            let mut until_told = None;
            let (settled, then) = deliver(&taken, &alive, &hand.kept, &mut until_told, hand.durable);
            // what each message's own request took, when the sink says it
            let requests: Vec<_> = taken.iter().map(|t| t.request.get()).collect();
            drop(taken);
            let whole = began.0.elapsed();
            let mut requests = requests.into_iter();
            let mut at = 0;
            for became in settled {
                let Some(pending) = hand.queue.get_mut(at) else { break };
                let (nanos, latency) = requests.next().flatten().unwrap_or((began.1, whole));
                (pending.began, pending.tries) = (Some((began.0, nanos)), 1);
                match became {
                    Settled::Sent(answer) => hand.settle(at, Became::Sent(answer), latency),
                    Settled::Failed(failed) => {
                        if !hand.failed(at, failed, delay, latency) {
                            break;
                        }
                    }
                    Settled::Released(why) => {
                        pending.failed = why;
                        if !hand.letter(at, Because::Released, latency, None) {
                            break;
                        }
                    }
                    Settled::Left => at += 1,
                }
            }
            hand.give_back();
            // a process that stops must not leave before the bus has read it
            if until_told.is_some() && !hand.ctx.alive() {
                let _ = hand.js.read_by_the_server();
            }
            drop(until_told);
            then
        })
    }

    /// The consumer through which this sink reads `subject` ([`durable::shared`]):
    /// the bus, the consumer's name, and the pulls on it.
    fn pull(&self, subject: &str) -> Result<(bus::JetStream, String, bus::Puller), String> {
        let js = self.jetstream()?;
        let wanted = [subject.to_string()];
        let name = placed(&js, &self.stream, &self.name, &self.durable(), subject, &self.load)?;
        let left = left::of(&self.nats_url, &self.stream, &self.name, "", left::Kind::Sink);
        left.reads(&[(subject.to_string(), name.clone())]);
        let sub = js.pull_durable(&self.stream, &name, Some(subject))?.kept_for(&left).alone();
        self.host.reads(&self.name, &wanted);
        eprintln!("[{}] consuming {subject}", self.name);
        Ok((js, name, sub))
    }
}

/// The durable of the unit `name`.
fn own_durable(name: &str) -> String {
    name.replace([':', '.', '-'], "_")
}

/// The consumer through which the sink `unit` reads `subject`, found or made
/// ([`durable::shared`]).
fn placed(js: &bus::JetStream, stream: &str, unit: &str, durable: &str, subject: &str, load: &durable::Load) -> Result<String, String> {
    let mut read = durable::shared(js, stream, unit, durable, &[subject.to_string()], ack_wait(), None, &|| Ok(None), load)?;
    Ok(read.remove(0))
}

/// Give the sink `unit` its place on the bus before its driver runs: the
/// consumer that reads `raw`, its `SUBJECT` as written. A subject that
/// [`Ctx::filter`] refuses takes none.
pub fn take_place(url: &str, stream: &str, subj_root: &str, unit: &str, raw: &str, load: &durable::Load) -> Result<(), String> {
    let Ok(subject) = crate::rooted(subj_root, raw, crate::subject::reads) else { return Ok(()) };
    let js = crate::stream_of(url, stream, subj_root)?;
    placed(&js, stream, unit, &own_durable(unit), &subject, load).map(drop)
}

/// The rounds of a sink's consumer: the first of a hand waits for a message,
/// and those after it take what the bus has at hand.
fn pulls<'p>(ctx: &'p Ctx, sub: &'p bus::Puller) -> impl FnMut(bool, usize) -> Result<bus::Round<'p>, String> {
    let mut works = false;
    move |first, want| {
        // the sink reads: its first pull was answered, with messages or none
        if !works && sub.answered() {
            works = true;
            ctx.host.works(&ctx.name);
        }
        if let Some(why) = sub.refusal_news() {
            ctx.host.trouble(&ctx.name, "pulls", why.as_deref());
        }
        if first { sub.round_of(want) } else { sub.round_within(want, MORE_WITHIN) }
    }
}

/// How long a round that fills a hand waits for more once the first round
/// came back full.
const MORE_WITHIN: Duration = Duration::from_millis(5);

/// A message tried again in hand is said in the log once a minute at most.
const SAY_EVERY: Duration = Duration::from_secs(60);

/// What a delivery of [`Ctx::consume_batches`] has the loop hold until the
/// bus is told what became of the messages: an [`InHand::busy`] guard, or what
/// has the process wait for the unit.
pub type UntilTold = Option<Box<dyn std::any::Any>>;

/// One message of a batch, as a batching sink gets it ([`Ctx::consume_batches`]).
pub struct Taken<'a> {
    /// Its payload.
    pub data: &'a [u8],
    /// The subject it came on, and its sequence in the stream.
    pub subject: &'a str,
    pub stream_seq: Option<u64>,
    /// What the sink sends of what it carried beside its payload.
    pub envelope: &'a Envelope,
    /// The envelope's headers one value at a time, in the order they came:
    /// a name set twice is two entries, where `envelope.headers` joins them
    /// for a flow ([`bus::Message::header_values`]).
    pub headers: &'a [(String, String)],
    /// The trace context to hand on to the system it goes to (ADR-0034).
    pub trace: &'a trace::Context,
    /// The delivery that brought it, for the hop of a hold ([`hop::held`]).
    pub delivery: Option<bus::Delivery>,
    /// When the request that carried it went out (nanoseconds since 1970)
    /// and how long its answer took, set by the sink: its hop's time. A sink
    /// that leaves it takes the whole round's for it.
    pub request: Cell<Option<(u128, Duration)>>,
}

/// One message of those that a sink makes at once ([`Ctx::consume_several`]).
pub struct Each<'a> {
    /// Its payload.
    pub data: &'a [u8],
    /// The subject it came on.
    pub subject: &'a str,
    /// What the sink sends of what it carried beside its payload.
    pub envelope: &'a Envelope,
    /// The trace context to hand on to the system it goes to (ADR-0034).
    pub trace: &'a trace::Context,
    msg: &'a bus::Message,
    /// What it came with.
    kept: &'a Envelope,
}

impl Each<'_> {
    /// What tells it from every other message, for a system that is to take it
    /// once ([`bus::Message::name`]).
    pub fn name(&self) -> Option<String> {
        self.msg.name(self.kept.id.as_deref())
    }
}

/// What became of one message of a batch ([`Ctx::consume_batches`]).
#[derive(Debug, PartialEq, Eq)]
pub enum Settled {
    /// Delivered: what the system answered, if anything, for its hop.
    Sent(Option<String>),
    /// Not delivered: a dead letter at once ([`Failed::Lasting`]), or back to
    /// the bus for a later delivery, and a dead letter at the fifth.
    Failed(Failed),
    /// Held until a person let go of it (ADR-0040, point 5): a dead letter,
    /// with why it was held.
    Released(String),
    /// Not done when the unit stopped or failed: given back to the bus at
    /// once, with no hop, to come again before the messages after it.
    Left,
}

// ───────────────────────── the messages in hand ─────────────────────────

/// A message taken from the bus and not settled yet.
struct Pending {
    msg: bus::Message,
    delivery: Option<bus::Delivery>,
    mark: MessageMark,
    /// What `InHand` knows it by.
    number: u64,
    hop: trace::Hop,
    carried: trace::Context,
    preview: String,
    kept: Envelope,
    envelope: Envelope,
    not_sent: Vec<String>,
    /// When it was first tried, how often it was, and why it did not pass.
    began: Option<(Instant, u128)>,
    tries: i64,
    failed: String,
    /// What its letter holds in place of its payload ([`Failed::Part`]).
    rest: Option<Vec<u8>>,
}

impl Pending {
    fn note(&mut self, failed: &Failed) {
        self.failed = failed.why().to_string();
        self.rest = match failed {
            Failed::Part { rest, .. } => Some(rest.clone()),
            _ => None,
        };
    }

    fn stream_seq(&self) -> Option<u64> {
        self.delivery.as_ref().map(|d| d.stream_seq)
    }
}

/// What a sink's log said once: the parts a flow set that it does not send,
/// and the first 64 header names it leaves out.
#[derive(Default)]
struct Said {
    not_sent: bool,
    left_out: HashSet<String>,
}

/// What became of a message, its dead letter written if it is one.
enum Became {
    Sent(Option<String>),
    Letter(Because),
    /// Given back to the bus, which delivers it again after this long.
    Back(Duration),
}

/// Why a message is a dead letter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Because {
    /// No later delivery can change its failure.
    Lasting,
    /// Its deliveries are spent.
    Spent(i64),
    /// It was answered an error, and the system took the one after it.
    TakesOthers,
    /// A person let go of it.
    Released,
}

impl Because {
    /// How the log and the events ring say it, after "dead-lettered".
    fn said(self) -> String {
        match self {
            Because::Lasting => "at once: no delivery could change it".into(),
            Because::Spent(delivered) => format!("after {delivered} deliveries"),
            Because::TakesOthers => "as the system takes the messages after it".into(),
            Because::Released => "as a person released it".into(),
        }
    }

    /// The error its letter keeps: why it failed, and what made it a letter
    /// when that is not the failure itself.
    fn letter(self, why: &str) -> String {
        match self {
            Because::Lasting | Because::Spent(_) => why.to_string(),
            Because::TakesOthers => format!("{why}: the system takes the messages after it"),
            Because::Released => format!("{why}: released by a person"),
        }
    }
}

/// How long a message waits for its next delivery, delivered `delivered`
/// times by now, when the sink does not hold: `DELAY_MS`, then 5, 15 and 30 s,
/// or `DELAY_MS` when that is longer.
fn back_in(delivered: i64, delay: Duration) -> Duration {
    delay.max(Duration::from_secs(match delivered {
        ..=1 => 0,
        2 => 5,
        3 => 15,
        _ => 30,
    }))
}

/// The messages a sink has in hand, first to last, from the bus to what
/// became of each. They are kept in progress until each is settled; what is
/// left when the sink stops or fails goes back to the bus at once, in order.
/// Those that are the sink's no more ([`InHand::ours`]) are dropped: none is
/// sent, nor made a dead letter of, and nothing is said of them to the bus.
struct Hand<'a> {
    ctx: &'a Ctx,
    js: &'a bus::JetStream,
    durable: &'a str,
    subject: &'a str,
    sends: Sends,
    leaves_out: Option<&'a LeavesOut<'a>>,
    said: Said,
    queue: VecDeque<Pending>,
    kept: Arc<InHand>,
    settled: pull::Settled,
    /// The subject of a message that came and is not of this sink's: its
    /// consumer was given another subject, and the unit starts again.
    foreign: Option<String>,
}

impl<'a> Hand<'a> {
    fn new(
        ctx: &'a Ctx,
        js: &'a bus::JetStream,
        durable: &'a str,
        subject: &'a str,
        sends: Sends,
        leaves_out: Option<&'a LeavesOut<'a>>,
    ) -> Hand<'a> {
        let (said, queue, kept, settled) = (Said::default(), VecDeque::new(), Arc::new(InHand::start()), pull::Settled::default());
        Hand { ctx, js, durable, subject, sends, leaves_out, said, queue, kept, settled, foreign: None }
    }

    /// Whether the unit runs and what is in hand is its own.
    fn alive(&self) -> impl Fn() -> bool + 'a {
        let (ctx, kept) = (self.ctx, self.kept.clone());
        move || ctx.alive() && kept.ours()
    }

    /// The loop of every sink, until it stops: fill the hand, deliver what it
    /// holds, and again. A round that fails once messages are in hand ends
    /// the filling: they are delivered, then the unit fails. Given back
    /// instead, they would go out on the connection that failed.
    fn rounds<R: IntoIterator<Item = bus::Message>>(
        mut self,
        most: usize,
        most_bytes: usize,
        mut rounds: impl FnMut(bool, usize) -> Result<R, String>,
        more: &dyn Fn() -> bool,
        mut deliver: impl FnMut(&mut Hand<'a>) -> Result<(), String>,
    ) -> Result<(), String> {
        let (says, alive) = (format!("[{}]", self.ctx.name), self.alive());
        let holder = self.ctx.holder(self.js, self.durable, &says, &alive);
        // while the bus is away its state says so, with nothing in hand too
        while holder.ready() || self.ctx.alive() {
            let filled = self.fill(most.max(1), most_bytes, &mut rounds, more);
            // those that come again come as the bus took them back
            self.queue.make_contiguous().sort_unstable_by_key(Pending::stream_seq);
            if !self.queue.is_empty() && holder.ready() {
                deliver(&mut self)?;
            }
            filled?;
            if !self.kept.ours() {
                self.let_go();
            }
        }
        Ok(())
    }

    /// Drop what is in hand and the sink's no more.
    fn let_go(&mut self) {
        let (ctx, dropped) = (self.ctx, self.queue.len());
        let why = format!("the bus was not reached for most of an ack wait: what was in hand is dropped, not sent, and comes again from the bus, to this instance or another (messages: {dropped})");
        eprintln!("[{}] {why}", ctx.name);
        self.queue.clear();
        ctx.host.waits(&ctx.name, Some(&why));
        let alive = || ctx.alive();
        self.kept.let_go(&alive, &|| self.js.has_read(&ctx.stream, self.durable, &alive));
        ctx.host.waits(&ctx.name, None);
    }

    fn fill<R: IntoIterator<Item = bus::Message>>(
        &mut self,
        most: usize,
        most_bytes: usize,
        rounds: &mut impl FnMut(bool, usize) -> Result<R, String>,
        more: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        let (mut bytes, mut first) = (0usize, true);
        loop {
            let want = (most - self.queue.len()).min(bus::PULL_BATCH);
            let mut got = 0;
            for msg in rounds(first, want)? {
                got += 1;
                bytes += msg.data.len();
                self.add(msg);
            }
            if let Some(other) = &self.foreign {
                return Err(format!(
                    "received {other}, which this sink does not read ({}): its consumer was given other subjects; \
                     it starts again",
                    self.subject
                ));
            }
            first = false;
            // a round that brought fewer than it asked for took all there
            // was, unless their size ended it
            let all = got == 0 || (got < want && !more());
            if all || self.queue.len() >= most || bytes >= most_bytes || !self.ctx.alive() {
                return Ok(());
            }
        }
    }

    /// Take a message off the bus, behind those in hand.
    fn add(&mut self, msg: bus::Message) {
        // the replay of another unit's dead letter (ADR-0015 Amendment C)
        if msg.replay_elsewhere(&self.ctx.name) {
            let _ = msg.ack();
            return;
        }
        // not this sink's: back to the bus, for an instance that reads it
        if !pull::subject_matches(self.subject, &msg.subject) {
            let _ = msg.nak_after(Duration::from_secs(1));
            self.foreign = Some(msg.subject.clone());
            return;
        }
        let delivery = msg.delivery();
        let mark = MessageMark::in_delivery(delivery.as_ref());
        if delivery.as_ref().is_some_and(|d| d.delivered > 1) {
            // settled, and delivered again (`pull::Settled`)
            if self.settled.holds(mark) {
                let _ = msg.ack();
                return;
            }
            // a copy of one in hand, made while the bus was away
            if self.queue.iter().any(|p| p.mark == mark) {
                msg.done();
                return;
            }
        }
        let number = self.kept.keep(msg.keeper(), msg.since());
        let pending = self.take(msg, delivery, mark, number);
        self.queue.push_back(pending);
    }

    /// A message ready for its handler: its hop begun, and what the sink
    /// sends of what it carried.
    fn take(&mut self, msg: bus::Message, delivery: Option<bus::Delivery>, mark: MessageMark, number: u64) -> Pending {
        let (name, subject, said) = (&self.ctx.name, self.subject, &mut self.said);
        let hop = trace::Hop::of(&msg);
        let carried = hop.context();
        let preview = trace_preview(&msg.data);
        // what the message came with, which its dead letter keeps
        let kept = msg.envelope();
        let (mut envelope, parts_not_sent) = self.sends.of(&kept);
        if !parts_not_sent.is_empty() && !said.not_sent {
            said.not_sent = true;
            eprintln!("[{name}] {}", not_sent_line(&parts_not_sent, subject));
        }
        let mut not_sent: Vec<String> = parts_not_sent.iter().map(|part| part.to_string()).collect();
        if let Some(leaves_out) = self.leaves_out {
            envelope.headers.retain(|(header, _)| {
                let Some(why) = leaves_out(header) else { return true };
                if said.left_out.len() < 64 && said.left_out.insert(header.to_ascii_lowercase()) {
                    eprintln!("[{name}] the header {header} of the messages on {subject} is not sent: {why} (said once a header)");
                }
                not_sent.push(format!("header {header}"));
                false
            });
        }
        let (began, tries, failed, rest) = (None, 0, String::new(), None);
        Pending { msg, delivery, mark, number, hop, carried, preview, kept, envelope, not_sent, began, tries, failed, rest }
    }

    /// The message at `at` failed, and the sink does not hold for it: a dead
    /// letter when no delivery can change it or its deliveries are spent, else
    /// back to the bus for a while. False when the unit stopped before its
    /// letter was written, or the message is its own no more.
    fn failed(&mut self, at: usize, failed: Failed, delay: Duration, latency: Duration) -> bool {
        if !self.kept.ours() {
            return false;
        }
        let pending = &mut self.queue[at];
        pending.note(&failed);
        let delivered = pending.delivery.as_ref().map_or(1, |d| d.delivered);
        let after = match failed {
            Failed::Lasting(_) | Failed::Part { .. } => return self.letter(at, Because::Lasting, latency, None),
            _ if delivered >= MAX_DELIVERIES => return self.letter(at, Because::Spent(delivered), latency, None),
            Failed::Down { after, .. } => after.unwrap_or_default().min(LONGEST),
            Failed::Answered { .. } => Duration::ZERO,
        };
        self.settle(at, Became::Back(back_in(delivered, delay).max(after)), latency);
        true
    }

    /// Write the message at `at` as a dead letter, then settle it: published
    /// before the ack, so that it is never lost (ADR-0015). A letter the bus
    /// does not take is tried again, with the message in hand and the state
    /// that says so, until it does, the unit stops or the message is its own
    /// no more: false then, and the message is still in hand.
    fn letter(&mut self, at: usize, because: Because, latency: Duration, note: Option<HoldNote>) -> bool {
        let ctx = self.ctx;
        if !self.kept.ours() {
            return false;
        }
        let pending = &self.queue[at];
        // its deliveries, or its tries in hand when they are more
        let attempts = pending.delivery.as_ref().map_or(1, |d| d.delivered).max(pending.tries);
        let error = because.letter(&pending.failed);
        let message = pending.delivery.as_ref().map(bus::Delivery::message);
        // of this delivery's own message, never of the one it replays: a
        // letter whose ack was lost is written once
        let id = pending.delivery.as_ref().map(|_| letter_id(&ctx.name, "", &ctx.stream, pending.mark));
        let mut pause = Duration::from_secs(1);
        let mut waits = false;
        let written = loop {
            // each question to a bus that is away lasts its whole wait
            let tried = match self.js.connected() {
                true => {
                    let died = Died {
                        unit: &ctx.name,
                        subject: &pending.msg.subject,
                        attempts,
                        error: &error,
                        payload: pending.rest.as_deref().unwrap_or(&pending.msg.data),
                        version: "",
                        trace: Some(&pending.carried),
                        message,
                        consumer: self.durable,
                        stored: pending.delivery.as_ref().and_then(|d| d.stored),
                        received: pending.delivery.as_ref().and_then(bus::Delivery::received),
                        carried: &pending.kept,
                    };
                    match &id {
                        Some(id) => to_dlq_once(self.js, &died, id).map(|_| ()),
                        None => to_dlq(self.js, &died),
                    }
                }
                false => Err("the connection to the bus is down".to_string()),
            };
            let Err(e) = tried else { break true };
            let why = format!("its dead letter cannot be written: {e}; tried again, the messages behind wait");
            eprintln!("[{}] {error}: {why} (next in {} s)", ctx.name, pause.as_secs());
            ctx.host.waits(&ctx.name, Some(&why));
            if !std::mem::replace(&mut waits, true) {
                ctx.host.hop(HopEvent {
                    unit: &ctx.name,
                    subject: &pending.msg.subject,
                    error: Some(format!("{error}; {why}")),
                    preview: pending.preview.clone(),
                    delivery: pending.msg.delivery(),
                    ..HopEvent::default()
                });
            }
            if !ctx.pause(pause) || !self.kept.ours() {
                break false;
            }
            pause = (pause * 2).min(Duration::from_secs(30));
        };
        if waits {
            ctx.host.waits(&ctx.name, None);
        }
        if !written {
            return false;
        }
        self.settle_with(at, Became::Letter(because), latency, note);
        true
    }

    fn settle(&mut self, at: usize, became: Became, latency: Duration) {
        self.settle_with(at, became, latency, None);
    }

    /// The message at `at` leaves the hand: its hop is recorded, then the bus
    /// is told. `note`: the hold it went through.
    fn settle_with(&mut self, at: usize, became: Became, latency: Duration, note: Option<HoldNote>) {
        let Some(pending) = self.queue.remove(at) else { return };
        let ctx = self.ctx;
        let Pending { msg, delivery, mark, number, hop, preview, kept, not_sent, began, failed, .. } = pending;
        let start_nanos = began.map_or_else(now_nanos, |(_, nanos)| nanos);
        // The span of one delivery: kind CLIENT, as the runtime is the client of
        // the system the sink delivers to.
        let sink_span = || {
            let mut span = Span::hop(&hop, Kind::Client, &ctx.name, start_nanos).messaging("process", &msg.subject);
            if !not_sent.is_empty() {
                span = span.attr("vejas.not_sent", not_sent.join(","));
            }
            span = span.delivery(delivery.as_ref());
            match &note {
                Some(note) => note.on(span),
                None => span,
            }
        };
        let (answer, error, span) = match &became {
            Became::Sent(answer) => (answer.as_deref(), None, ctx.host.wants(hop.sampled, false).then(sink_span)),
            Became::Letter(because) => {
                eprintln!("[{}] {failed} -> DLQ {}", ctx.name, because.said());
                let span = ctx.host.observing().then(|| sink_span().attr("vejas.dlq", true).failed(failed.clone()));
                (None, Some(format!("{failed} — dead-lettered {}", because.said())), span)
            }
            Became::Back(after) => {
                eprintln!("[{}] {failed} -> nak, again in {} ms", ctx.name, after.as_millis());
                let span = ctx.host.observing().then(|| sink_span().failed(failed.clone()));
                (None, Some(failed.clone()), span)
            }
        };
        ctx.host.hop(HopEvent {
            unit: &ctx.name,
            subject: &msg.subject,
            trace: Some(&hop),
            error,
            preview,
            summary: answer.and_then(|a| summarize(a.as_bytes())),
            span,
            input: Some(&msg.data),
            answer,
            latency: Some(latency),
            dead_lettered: matches!(became, Became::Letter(_)),
            delivery,
            envelope: Some(&kept),
            not_sent: not_sent.clone(),
            ..HopEvent::default()
        });
        // no in-progress after the bus is told
        self.kept.done(number);
        let _ = match became {
            Became::Back(after) => {
                msg.because(&failed);
                msg.nak_after(after)
            }
            Became::Sent(_) | Became::Letter(_) => {
                self.settled.keep(mark);
                msg.ack()
            }
        };
    }

    /// What is left in hand goes back to the bus at once, first to last, to
    /// come again before the messages after it.
    fn give_back(&mut self) {
        if self.kept.ours() {
            for pending in self.queue.iter().filter(|pending| !pending.failed.is_empty()) {
                pending.msg.because(&pending.failed);
            }
            self.kept.give_back();
            self.queue.clear();
        }
    }
}

impl Drop for Hand<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // the message its driver panicked on comes back after its ack
            // wait, so that the others are taken before it
            if let Some(first) = self.queue.front() {
                self.kept.done(first.number);
            }
        }
        self.give_back();
    }
}

// ───────────────────────── trying them ─────────────────────────

/// Deliver the messages in hand, first to last, and hold while their system is
/// down (ADR-0040), until none is left or the unit stops. `said`: when the log
/// last said that a message is tried again.
fn in_order<M: Messages>(messages: &mut M, holder: &Holder, service: &str, pace: &Pace, said: &mut Option<Instant>) {
    while messages.len() > 0 && holder.ready() {
        let mut tries = Tries { messages, holder, service, pace, width: 2, answered: false, slow: false, probes: 0 };
        let Err(down) = tries.again(Try { last: pace.attempts <= 1, probes: 0 }) else { continue };
        if said.is_none_or(|at| at.elapsed() >= SAY_EVERY) {
            *said = Some(Instant::now());
            eprintln!("{} {}: the message stays in hand and is tried again (said once a minute)", holder.says, down.why);
        }
        if let Ended::Stopped = hold::hold(holder, down, &mut tries) {
            return;
        }
    }
}

/// The messages in hand as [`Tries`] sees them, first to last: a sink's
/// ([`InTurn`]), or a test's.
trait Messages {
    fn len(&self) -> usize;
    /// Try the one at `at`, and with the first one those behind it, when the
    /// sink makes several at once: what passed from that one on, or why that
    /// one did not.
    fn deliver(&mut self, at: usize) -> Result<Passed, Failed>;
    /// The one at `at` passed.
    fn sent(&mut self, at: usize, answer: Option<String>, probes: u64);
    /// The one at `at` passed, and those behind it that `passed` says. What is
    /// done is settled here, all of it: neither a stop nor a bus that goes
    /// comes between two.
    fn passed(&mut self, at: usize, passed: Passed, probes: u64) {
        for answer in std::iter::once(passed.first).chain(passed.behind) {
            self.sent(at, answer, probes);
        }
    }
    /// The one at `at` is a dead letter, for the failure of its last try.
    /// False when the unit stopped before its letter was written, or the
    /// message is its own no more.
    fn letter(&mut self, at: usize, because: Because, probes: u64) -> bool;
    /// Take `want` more off the bus, if it has some now: whether it had.
    fn more(&mut self, want: usize) -> bool;
    /// Wait for the next one as a sink with nothing in hand does, `within`
    /// half a second at most: whether it came.
    fn next(&mut self, within: Duration) -> bool;
    /// The first one.
    fn on(&self) -> On;
    fn held(&mut self, hold: &Held);
    /// The time: a test has a clock of its own.
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// The most messages one probe tries.
const WIDEST: usize = 10;

/// How long the error of the first message may have taken for the one behind
/// it to be asked at once. A system that hung, and gave this error or none
/// after so long, may have come back meanwhile: it would take the second, and
/// the first would be a dead letter with nothing wrong with it.
const TO_THE_SECOND: Duration = Duration::from_secs(10);

/// How long a probe goes on past its second message while each is answered an
/// error: the longer it lasts, the likelier the system comes back in the
/// middle of it, for those it refused before.
const PAST_THE_SECOND: Duration = Duration::from_secs(1);

/// One probe in this many tries [`WIDEST`] messages however long that takes:
/// it finds one, or several in a row, that a system is slow to refuse.
const TAKES_ITS_TIME: u64 = 10;

/// The tries of the messages in hand, in order (ADR-0040, amendment of
/// 2026-12-24). A try is of the first one alone, but for the last in hand and
/// the probes: there, a message answered an error is followed at once by the
/// next one, which says whose fault it is. When it passes, the system is
/// well, and those before it, each answered an error a moment ago, are dead
/// letters: a message is never sent after one behind it. When all are answered
/// an error, none is, and the next probe goes one message further, up to
/// [`WIDEST`], and for a second at most ([`PAST_THE_SECOND`]) but for one in ten
/// ([`TAKES_ITS_TIME`]). That one alone goes on behind a first message whose
/// error took long to come ([`TO_THE_SECOND`]). When the system goes down in
/// the middle, nothing is known, and the first one waits.
struct Tries<'m, M> {
    messages: &'m mut M,
    holder: &'m Holder<'m>,
    service: &'m str,
    pace: &'m Pace,
    /// How many messages the next probe tries while each is answered an error.
    width: usize,
    /// Every message of the last try was answered an error: one more may tell.
    answered: bool,
    /// The first one's error took too long for the one behind to be asked at
    /// once ([`TO_THE_SECOND`]).
    slow: bool,
    probes: u64,
}

impl<M> Tries<'_, M> {
    fn down(&self, why: String, status: Option<u16>, after: Option<Duration>) -> Down {
        Down { service: self.service.to_string(), why, status, after, pace: self.pace.clone(), went_on: false }
    }
}

impl<M: Messages> Again for Tries<'_, M> {
    type End = ();

    fn again(&mut self, at: Try) -> Result<Over<()>, Down> {
        self.probes = at.probes;
        self.answered = false;
        let at_length = at.probes > 0 && at.probes % TAKES_ITS_TIME == 0;
        let width = match at.last {
            false => 1,
            true if at_length => WIDEST,
            true => self.width,
        };
        let began = self.messages.now();
        // those before `tried` were each answered an error, and are in hand
        let mut tried = 0;
        let mut first: Option<(String, Option<u16>)> = None;
        let mut latest = String::new();
        while tried < width {
            // a stop ends the probe where it is, and so does a bus that goes
            if tried > 0 && !self.holder.may_send() {
                break;
            }
            let most = if tried == 1 { TO_THE_SECOND } else { PAST_THE_SECOND };
            if tried > 0 && !at_length && self.messages.now() - began >= most {
                break;
            }
            if tried == self.messages.len() && !self.messages.more(width - tried) {
                break;
            }
            match self.messages.deliver(tried) {
                Ok(passed) => {
                    let already = passed.already;
                    self.messages.passed(tried, passed, at.probes);
                    // behind another one, this says nothing of those before:
                    // the one after it takes its place
                    if already && tried > 0 {
                        continue;
                    }
                    for _ in 0..tried {
                        if !self.messages.letter(0, Because::TakesOthers, at.probes) {
                            break;
                        }
                    }
                    return Ok(Over { end: (), transition: "resumed", status: None });
                }
                Err(Failed::Lasting(why) | Failed::Part { why, .. }) => {
                    if !self.messages.letter(tried, Because::Lasting, at.probes) {
                        return Err(self.down(why, None, None));
                    }
                    // the one it held on is settled: the next one has its own
                    // tries. Behind it, this says nothing of those before,
                    // and the one after it takes its place in the probe
                    if tried == 0 {
                        break;
                    }
                }
                Err(Failed::Down { why, status, after }) => {
                    // the first one may be what the system falls on
                    let why = match &first {
                        Some((first, _)) => format!("{first}; the message after it found the system down: {why}"),
                        None => why,
                    };
                    return Err(self.down(why, status, after));
                }
                Err(Failed::Answered { why, status }) => {
                    match first {
                        None => first = Some((why, status)),
                        Some(_) => latest = why,
                    }
                    tried += 1;
                }
            }
        }
        let Some((why, status)) = first else {
            return Ok(Over { end: (), transition: "failed", status: None });
        };
        self.answered = true;
        self.slow = tried == 1 && self.messages.now() - began >= TO_THE_SECOND;
        if at.last && tried == width {
            self.width = (width + 1).min(WIDEST);
        }
        let why = match tried - 1 {
            0 => why,
            1 => format!("{why}; the message after it failed too: {latest}"),
            n => format!("{why}; the {n} messages after it failed too, the last one: {latest}"),
        };
        Err(self.down(why, status, None))
    }

    /// Done once the letter is written. It is not when the unit stops or the
    /// message is the sink's no more: the hold ends then as its next wait
    /// does, and the message comes again from the bus.
    fn release(&mut self, _last: &Down) -> Option<()> {
        if self.messages.letter(0, Because::Released, self.probes) {
            return Some(());
        }
        eprintln!("{} the letter of the released message is not written: the message comes again from the bus", self.holder.says);
        None
    }

    fn on(&self) -> On {
        self.messages.on()
    }

    fn held(&mut self, hold: &Held) {
        self.messages.held(hold);
    }

    /// The first message that comes behind one that is alone, answered an
    /// error, is the next one to try: it does not wait for the next probe,
    /// unless that error took long. The sink asks for it as those of the other
    /// instances that have nothing in hand do, or they would be given each
    /// message that comes.
    fn woken(&mut self, left: Duration) -> bool {
        self.answered && self.messages.len() == 1 && self.messages.next(left) && !self.slow
    }

    fn behind(&self) -> u64 {
        self.messages.len().saturating_sub(1) as u64
    }
}

/// How many messages of the sizes `sizes` a sink makes at once, from the first:
/// `most`, and `most_bytes` together. The first one is made whatever its size.
fn together(sizes: impl Iterator<Item = usize>, most: usize, most_bytes: usize) -> usize {
    let mut bytes = 0;
    let fit = |size| {
        bytes += size;
        bytes <= most_bytes
    };
    sizes.take(most).map(fit).take_while(|fits| *fits).count().max(1)
}

/// The messages in hand of a sink that delivers them in turn, one by one or
/// several at once.
struct InTurn<'h, 'a, 'f> {
    hand: &'h mut Hand<'a>,
    handler: Handler<'f>,
    sub: &'h bus::Puller,
    /// Set when it hears that its consumer is gone: it holds no longer, and
    /// the unit starts again.
    gone: &'h Cell<bool>,
}

impl InTurn<'_, '_, '_> {
    /// Try the first message once, for a sink that does not hold
    /// (`WHEN_DOWN = "dead-letter"`): it passes, or it comes back later.
    fn once(&mut self, delay: Duration) {
        match self.deliver(0) {
            Ok(passed) => self.passed(0, passed, 0),
            Err(failed) => {
                let latency = self.latency(0);
                self.hand.failed(0, failed, delay, latency);
            }
        }
    }

    /// Ask the bus for `want` more, which it may wait for `within` that long:
    /// whether it gave some.
    fn asked(&mut self, want: usize, within: Duration) -> bool {
        let before = self.hand.queue.len();
        match self.sub.round_within(want, within) {
            Ok(round) => round.for_each(|msg| self.hand.add(msg)),
            Err(_) => self.gone.set(true),
        }
        self.hand.queue.len() > before
    }

    fn latency(&self, at: usize) -> Duration {
        self.hand.queue[at].began.map_or(Duration::ZERO, |(began, _)| began.elapsed())
    }

    /// What its hop says of the hold it went through, tried more than once.
    fn note(&self, at: usize, probes: u64) -> Option<HoldNote> {
        let pending = &self.hand.queue[at];
        (pending.tries > 1).then(|| HoldNote {
            service: self.hand.ctx.service().to_string(),
            millis: self.latency(at).as_millis() as u64,
            tries: pending.tries,
            probes,
            last_error: pending.failed.clone(),
        })
    }
}

impl Messages for InTurn<'_, '_, '_> {
    fn len(&self) -> usize {
        self.hand.queue.len()
    }

    fn deliver(&mut self, at: usize) -> Result<Passed, Failed> {
        let began = (Instant::now(), now_nanos());
        let queue = &mut self.hand.queue;
        let outcome = match self.handler {
            Handler::One(make) => {
                let one = &queue[at];
                make(&one.msg.data, &one.envelope, &one.carried, one.stream_seq()).map(|first| Passed { first, ..Passed::default() })
            }
            Handler::Several { most, most_bytes, make } => {
                // one that is asked behind a failure is asked alone
                let given = if at == 0 { together(queue.iter().map(|one| one.msg.data.len()), most, most_bytes) } else { 1 };
                let each = queue.range(at..at + given).map(|Pending { msg, envelope, carried, kept, .. }| Each {
                    data: &msg.data,
                    subject: &msg.subject,
                    envelope,
                    trace: carried,
                    msg,
                    kept,
                });
                make(&each.collect::<Vec<_>>()).map(|passed| passed.among(given))
            }
        };
        let behind = outcome.as_ref().map_or(0, |passed| passed.behind.len());
        for tried in queue.range_mut(at..=at + behind) {
            tried.tries += 1;
            tried.began.get_or_insert(began);
        }
        if let Err(failed) = &outcome {
            queue[at].note(failed);
        }
        outcome
    }

    fn sent(&mut self, at: usize, answer: Option<String>, probes: u64) {
        let (latency, note) = (self.latency(at), self.note(at, probes));
        self.hand.settle_with(at, Became::Sent(answer), latency, note);
    }

    fn letter(&mut self, at: usize, because: Because, probes: u64) -> bool {
        let (latency, note) = (self.latency(at), self.note(at, probes));
        self.hand.letter(at, because, latency, note)
    }

    fn more(&mut self, want: usize) -> bool {
        self.asked(want, MORE_WITHIN)
    }

    fn next(&mut self, within: Duration) -> bool {
        self.asked(1, within)
    }

    fn on(&self) -> On {
        let first = &self.hand.queue[0];
        On { subject: first.msg.subject.clone(), stream_seq: first.stream_seq(), trace: first.carried.clone() }
    }

    fn held(&mut self, hold: &Held) {
        let (ctx, first) = (self.hand.ctx, &self.hand.queue[0]);
        let why = format!("{}, held while its system is down", hold.last_error);
        let delivery = first.msg.delivery();
        hop::held(&*ctx.host, &ctx.name, &first.carried, &first.msg.subject, &first.msg.data, delivery, &first.kept, why);
    }
}

/// What the log says once of the parts a sink does not send: "the key of the
/// messages on vx.a is not sent", "the key and the time … are".
fn not_sent_line(parts: &[&str], subject: &str) -> String {
    let each: Vec<String> = parts.iter().map(|part| format!("the {part}")).collect();
    let named = match each.as_slice() {
        [rest @ .., last] if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        _ => each.concat(),
    };
    let (verb, them) = if parts.len() == 1 { ("is", "it") } else { ("are", "them") };
    format!(
        "{named} of the messages on {subject} {verb} not sent: this sink does not send {them} as its manifest stands (its manifest names what it sends; OPTIONS = \"body\" there leaves {them} out knowingly)"
    )
}

/// The batching loop against a real server: each test starts a `nats-server`
/// of its own. Excluded from CI's plain run like every test that needs one;
/// the connector-crate job runs them: `cargo test sink::live -- --ignored`.
#[cfg(test)]
mod live {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use serde_json::json;

    use super::{Became, Failed, Hand, Passed, Settled};
    use crate::left;
    use crate::bus::live::Server;
    use crate::durable;
    use crate::bus::{Discard, StreamConfig};
    use crate::clock::Moment;
    use crate::envelope::{Carries, Sends};
    use crate::hold::{Held, Hold, InHand, On};
    use crate::hop::{HopEvent, Host};
    use crate::span::Attr;
    use crate::{Config, Ctx};

    /// What the hops said: each message's payload and its error, if any.
    #[derive(Default)]
    struct Hops(Mutex<Vec<(String, Option<String>)>>);

    /// The live tests, one at a time: some set the environment the others read.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

    /// The sink `connector:<name>` on `server`.
    fn sink(server: &Server, name: &str, config: serde_json::Value, running: &Arc<AtomicBool>, hops: &Arc<Hops>) -> Ctx {
        Ctx {
            name: format!("connector:{name}"),
            place: format!("connector:{name}"),
            nats_url: server.url(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config: Config(config.as_object().cloned().unwrap_or_default()),
            running: running.clone(),
            host: hops.clone(),
            acts: Arc::default(),
            health: None,
            durable_as: None,
            load: durable::Load::now(),
        }
    }

    fn text(data: &[u8]) -> String {
        String::from_utf8_lossy(data).into_owned()
    }

    // A request is bounded in bytes, a batch is not one request: it takes the
    // next ones while messages are at hand, up to its own bounds.
    #[test]
    #[ignore]
    fn a_batch_of_large_messages_is_filled_past_one_request() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let running = Arc::new(AtomicBool::new(true));
        let ctx = sink(&server, "large_t", json!({}), &running, &Arc::default());
        let js = ctx.jetstream().unwrap();
        for _ in 0..70 {
            js.publish("vx.g.in", vec![b'x'; 100_000]).unwrap();
        }
        let mut batches = Vec::new();
        ctx.consume_batches("vx.g.in", Sends::Body, 500, 5_000_000, |taken, _, _, _, _| {
            batches.push(taken.len());
            running.store(batches.iter().sum::<usize>() < 70, Ordering::SeqCst);
            (taken.iter().map(|_| Settled::Sent(None)).collect(), Ok(()))
        })
        .unwrap();
        // 5 MB, and what the round that passes it brings: 2 MiB at most
        assert!((50..=70).contains(&batches[0]) && batches.len() <= 2, "{batches:?}");
        assert_eq!(batches.iter().sum::<usize>(), 70, "{batches:?}");
    }

    // A round that fails once messages are in hand ends the batch: they are
    // delivered and settled, then the unit fails. Left unsettled, they would
    // come back after their ack wait, behind newer messages.
    #[test]
    #[ignore]
    fn a_round_that_fails_mid_batch_settles_what_is_in_hand() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let hops = Arc::new(Hops::default());
        let ctx = sink(&server, "round_t", json!({}), &Arc::new(AtomicBool::new(true)), &hops);
        let js = ctx.jetstream().unwrap();
        for n in 0..70 {
            js.publish("vx.r.in", n.to_string()).unwrap();
        }
        let (bus_js, durable, sub) = ctx.pull("vx.r.in").unwrap();
        let mut calls = 0;
        let mut delivered = Vec::new();
        let why = "timed out: the bus connection is not taking writes".to_string();
        let ended = ctx.batches(
            "vx.r.in",
            Sends::Parts(Carries::ALL),
            100,
            1 << 20,
            &bus_js,
            &durable,
            |first, want| {
                calls += 1;
                if calls == 2 {
                    return Err(why.clone());
                }
                if first {
                    sub.round_of(want)
                } else {
                    sub.round_within(want, super::MORE_WITHIN)
                }
            },
            &|| false,
            |taken, _, _, _, _| {
                delivered.push(taken.len());
                (taken.iter().map(|_| Settled::Sent(None)).collect(), Ok(()))
            },
        );
        assert_eq!(ended, Err(why.clone()));
        let full = crate::bus::PULL_BATCH;
        assert_eq!(delivered, [full], "the first round, in hand, is delivered");
        assert_eq!(hops.0.lock().unwrap().len(), full, "and settled");
        // the server counts an ack a moment after it is sent
        let info = || js.consumer_info("VEJAS", "connector_round_t").unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while info()["num_ack_pending"].as_u64() != Some(0) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        let info = info();
        assert_eq!((info["num_ack_pending"].as_u64(), info["num_pending"].as_u64()), (Some(0), Some(70 - full as u64)), "{info}");
    }

    impl Host for Hops {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            self.0.lock().unwrap().push((text(hop.input.unwrap_or_default()), hop.error));
        }
    }

    // Each message settles as its delivery says: one sent is acked once; one
    // left when the unit fails is given back at once, and comes first when
    // the unit starts again; one that failed for good is a dead letter at
    // once. A batch held three ack waits is kept in progress meanwhile: none
    // of it is delivered again.
    #[test]
    #[ignore]
    fn a_batch_settles_as_its_delivery_says_and_is_kept_while_held() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let hops = Arc::new(Hops::default());
        let running = Arc::new(AtomicBool::new(true));
        let ctx = Arc::new(sink(&server, "batch_t", json!({}), &running, &hops));
        let js = ctx.jetstream().unwrap();
        for n in 0..10 {
            js.publish("vx.t.in", n.to_string()).unwrap();
        }
        let payloads = |taken: &[super::Taken]| -> Vec<String> { taken.iter().map(|t| text(t.data)).collect() };
        // the first run: two sent, two left, and the unit fails
        let mut first = Vec::new();
        let failed = ctx.consume_batches("vx.t.in", Sends::Parts(Carries::ALL), 4, 1 << 20, |taken, _, _, _, _| {
            first = payloads(taken);
            (vec![Settled::Sent(None), Settled::Sent(None), Settled::Left, Settled::Left], Err("the unit fails".to_string()))
        });
        assert_eq!(failed, Err("the unit fails".to_string()));
        assert_eq!(first, ["0", "1", "2", "3"]);
        // the unit starts again
        let batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        let seen = batches.clone();
        let again = ctx.clone();
        let consumer = std::thread::spawn(move || {
            again.consume_batches("vx.t.in", Sends::Parts(Carries::ALL), 4, 1 << 20, |taken, _, _, _, _| {
                let payloads = payloads(taken);
                let call = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(payloads.clone());
                    seen.len()
                };
                let each = match call {
                    // held three ack waits, then sent
                    1 => {
                        std::thread::sleep(Duration::from_millis(3500));
                        payloads.iter().map(|_| Settled::Sent(None)).collect()
                    }
                    // the first of the second batch fails for good
                    _ => (0..payloads.len())
                        .map(|i| if i == 0 && call == 2 { Settled::Failed(Failed::Lasting("refused for good".into())) } else { Settled::Sent(None) })
                        .collect(),
                };
                (each, Ok(()))
            })
        });
        let until = Instant::now() + Duration::from_secs(20);
        while hops.0.lock().unwrap().len() < 10 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(50));
        }
        // a while longer: a message delivered again would show here
        std::thread::sleep(Duration::from_millis(1500));
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
        let batches = batches.lock().unwrap().clone();
        assert!(batches.iter().all(|b| b.len() <= 4), "{batches:?}");
        assert_eq!(&batches[0][..2], ["2", "3"], "the two left come first: {batches:?}");
        let hops = hops.0.lock().unwrap().clone();
        let mut settled: Vec<String> = hops.iter().map(|(p, _)| p.clone()).collect();
        settled.sort_by_key(|p| p.parse::<u32>().unwrap());
        assert_eq!(settled, (0..10).map(|n| n.to_string()).collect::<Vec<_>>(), "each settled once: {hops:?}");
        let failed: Vec<&(String, Option<String>)> = hops.iter().filter(|(_, e)| e.is_some()).collect();
        assert_eq!(failed.len(), 1, "{hops:?}");
        assert!(failed[0].1.as_deref().unwrap().contains("dead-lettered at once"), "{failed:?}");
        assert_eq!(js.stream_state("VEJAS_DLQ").unwrap().messages, 1);
        let info = js.consumer_info("VEJAS", "connector_batch_t").unwrap();
        assert_eq!((info["num_ack_pending"].as_u64(), info["num_pending"].as_u64()), (Some(0), Some(0)), "{info}");
        // twelve deliveries: the batch held three ack waits was delivered
        // once, and only the two left were delivered again
        assert_eq!(info["delivered"]["consumer_seq"].as_u64(), Some(12), "{info}");
    }

    // Two versions of a sink, each with its SUBJECT, read each their own: the
    // consumer of the first is never changed, and the second has one more.
    #[test]
    #[ignore]
    fn a_sink_whose_subject_changed_reads_it_through_a_consumer_of_its_own() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let ctx = sink(&server, "edit_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..3 {
            js.publish("vx.a", n.to_string()).unwrap();
        }
        let filters = |name: &str| js.consumer_filters("VEJAS", name).unwrap();
        let (_, first, sub) = ctx.pull("vx.a").unwrap();
        assert_eq!(first, "connector_edit_t");
        // one of them is in hand
        assert_eq!(sub.round_of(1).unwrap().count(), 1);
        let (_, second, _sub) = ctx.pull("vx.b").unwrap();
        assert_eq!(second, durable::of_subject("connector_edit_t", "vx.b"));
        assert_eq!((filters(&first), filters(&second)), (vec!["vx.a".to_string()], vec!["vx.b".to_string()]));
        // and back: the first goes on where it was
        let (_, again, _sub) = ctx.pull("vx.a").unwrap();
        assert_eq!(again, first);
        assert_eq!(js.consumers("VEJAS").unwrap().consumers.len(), 2);
    }

    // A consumer that cannot be made: the error says why.
    #[test]
    #[ignore]
    fn a_consumer_that_cannot_be_made_says_why() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let ctx = sink(&server, "unmade_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        // no server takes this filter
        let why = ctx.pull("vx..a").map(|_| ()).unwrap_err();
        assert!(why.starts_with("consumer connector_unmade_t: "), "{why}");
        ctx.pull("vx.a").unwrap();
        let why = ctx.pull("vx..a").map(|_| ()).unwrap_err();
        assert!(why.starts_with("consumer connector-unmade_t-"), "{why}");
    }

    /// The subject and the error of each hop.
    #[derive(Default)]
    struct Subjects(Mutex<Vec<(String, Option<String>)>>);

    impl Host for Subjects {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            self.0.lock().unwrap().push((hop.subject.to_string(), hop.error));
        }
    }

    /// The text attributes of each hop's span.
    #[derive(Default)]
    struct Texts(Mutex<Vec<Vec<(&'static str, String)>>>);

    impl Host for Texts {
        fn observing(&self) -> bool {
            true
        }
        fn hop(&self, hop: HopEvent<'_>) {
            let attrs = hop.span.unwrap().attrs.into_iter();
            let texts = attrs.filter_map(|(name, value)| if let Attr::Str(text) = value { Some((name, text)) } else { None });
            self.0.lock().unwrap().push(texts.collect());
        }
    }

    // A message that passed at its third try: what it came across is told. One
    // that passed at its first says nothing of a hold.
    #[test]
    #[ignore]
    fn a_message_that_passes_at_last_says_why_the_try_before_did_not() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let (seen, running) = (Arc::new(Texts::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Ctx { host: seen.clone(), ..sink(&server, "again_t", json!({"DELAY_MS": 1}), &running, &Arc::default()) };
        let js = ctx.jetstream().unwrap();
        for message in ["1", "2"] {
            js.publish("vx.again", message).unwrap();
        }
        let fails = Mutex::new(vec!["no answer to the commit", "refused"]);
        std::thread::scope(|scope| {
            let consumer = scope.spawn(|| {
                ctx.consume("vx.again", |_, _| match fails.lock().unwrap().pop() {
                    Some(why) => Err(Failed::down(why)),
                    None => Ok(None),
                })
            });
            assert!(comes(|| seen.0.lock().unwrap().len() == 2));
            running.store(false, Ordering::SeqCst);
            consumer.join().unwrap().unwrap();
        });
        let said = |hop: usize| seen.0.lock().unwrap()[hop].iter().find(|(name, _)| *name == "vejas.hold.last_error").map(|(_, why)| why.clone());
        assert_eq!((said(0).as_deref(), said(1)), (Some("no answer to the commit"), None));
    }

    // A sink's subject may be a filter: the letter and the hop of a message
    // name the subject it came on, which a replay publishes on.
    #[test]
    #[ignore]
    fn a_letter_and_a_hop_name_the_subject_of_their_message() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        for batched in [false, true] {
            let (seen, running) = (Arc::new(Subjects::default()), Arc::new(AtomicBool::new(true)));
            let root = if batched { "vx.batched" } else { "vx.round" };
            let name = if batched { "wild_batch_t" } else { "wild_t" };
            let ctx = Ctx { host: seen.clone(), ..sink(&server, name, json!({}), &running, &Arc::default()) };
            let js = ctx.jetstream().unwrap();
            let before = letters(&js);
            js.publish(&format!("{root}.a.b"), "refused").unwrap();
            js.publish(&format!("{root}.c"), "taken").unwrap();
            std::thread::scope(|scope| {
                let consumer = scope.spawn(|| {
                    let filter = format!("{root}.>");
                    let refused = |data: &[u8]| data == b"refused";
                    if batched {
                        ctx.consume_batches(&filter, Sends::Body, 8, 1 << 20, |taken, _, _, _, _| {
                            let each = taken.iter().map(|t| match refused(t.data) {
                                true => Settled::Failed(Failed::Lasting("no".into())),
                                false => Settled::Sent(None),
                            });
                            (each.collect(), Ok(()))
                        })
                    } else {
                        ctx.consume(&filter, |data, _| if refused(data) { Err(Failed::Lasting("no".into())) } else { Ok(None) })
                    }
                });
                assert!(comes(|| seen.0.lock().unwrap().len() == 2));
                running.store(false, Ordering::SeqCst);
                consumer.join().unwrap().unwrap();
            });
            let subjects: Vec<String> = seen.0.lock().unwrap().iter().map(|(subject, _)| subject.clone()).collect();
            assert_eq!(subjects, [format!("{root}.a.b"), format!("{root}.c")], "batched: {batched}");
            assert_eq!(letters(&js), before + 1);
            let letter = js.get_message("VEJAS_DLQ", before + 1).unwrap();
            let letter: serde_json::Value = serde_json::from_slice(&letter.data).unwrap();
            assert_eq!(letter["original_subject"], format!("{root}.a.b"), "batched: {batched}");
        }
    }

    // The bus can give a message again while the sink has it in hand: the
    // copy is dropped, and is not one that the sink left.
    #[test]
    #[ignore]
    fn consumer_copy_of_a_message_in_hand_is_not_kept() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let ctx = sink(&server, "copy_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        js.create_pull_consumer("VEJAS", "copy_t", &["vx.copy.in".into()], Duration::from_secs(30), None).unwrap();
        let left = left::of(&ctx.nats_url, "VEJAS", &ctx.name, "", left::Kind::Sink);
        let puller = js.pull_durable("VEJAS", "copy_t", None).unwrap().kept_for(&left);
        js.publish("vx.copy.in", "one").unwrap();
        let next = || puller.round_within(1, Duration::from_secs(2)).unwrap().next().expect("the message");
        let mut hand = Hand::new(&ctx, &js, "copy_t", "vx.copy.in", Sends::Body, None);
        let first = next();
        first.keeper().nak().unwrap();
        hand.add(first);
        hand.add(next());
        assert_eq!((hand.queue.len(), left.has_entries()), (1, false));
    }

    // A message whose letter is written comes again, as when its ack is lost:
    // one letter. A replay is a message of its own, and a letter that was
    // removed is written again.
    #[test]
    #[ignore]
    fn a_dead_letter_of_a_message_is_written_once_while_the_queue_holds_it() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let ctx = sink(&server, "again_t", json!({}), &running, &hops);
        let js = ctx.jetstream().unwrap();
        let _ = js.purge_stream("VEJAS_DLQ");
        js.publish("vx.g.in", "bad").unwrap();
        // every message of the subject, from the first: how many letters then
        let read_all = |messages: usize| {
            running.store(true, Ordering::SeqCst);
            let _ = js.delete_consumer("VEJAS", &ctx.durable());
            let before = hops.0.lock().unwrap().len();
            std::thread::scope(|scope| {
                let consumer = scope.spawn(|| ctx.consume("vx.g.in", |_, _| Err(Failed::Lasting("HTTP 400".into()))));
                assert!(comes(|| hops.0.lock().unwrap().len() == before + messages));
                running.store(false, Ordering::SeqCst);
                consumer.join().unwrap().unwrap();
            });
            letters(&js)
        };
        assert_eq!(read_all(1), 1);
        assert_eq!(read_all(1), 1, "the same message again");
        js.publish_replay("vx.g.in", "bad", &crate::trace::Hop::begin(None).context(), &ctx.name, Some(1)).unwrap();
        assert_eq!(read_all(2), 2, "its replay has a letter of its own");
        js.purge_stream("VEJAS_DLQ").unwrap();
        assert_eq!(read_all(2), 2, "removed, then the same messages again");
    }

    // While its system is down, a sink keeps what it has in hand from every
    // other instance, however long. As it stops, what it did not deliver goes
    // back to the bus at once: it comes again first, in its order, before the
    // messages after it.
    #[test]
    #[ignore]
    fn a_sink_that_holds_keeps_its_messages_and_gives_them_back_in_order() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Arc::new(sink(&server, "hold_t", json!({"ATTEMPTS": 1, "DELAY_MS": 100, "PROBE_MAX_MS": 200}), &running, &hops));
        let js = ctx.jetstream().unwrap();
        for n in 0..5 {
            js.publish("vx.h.in", n.to_string()).unwrap();
        }
        let deliveries = || js.consumer_info("VEJAS", "connector_hold_t").unwrap()["delivered"]["consumer_seq"].as_u64();
        // what the system was sent, and whether it answers
        let tried: Arc<Mutex<Vec<String>>> = Arc::default();
        let up = Arc::new(AtomicBool::new(false));
        let start = || {
            let (ctx, tried, up) = (ctx.clone(), tried.clone(), up.clone());
            running.store(true, Ordering::SeqCst);
            std::thread::spawn(move || {
                ctx.consume("vx.h.in", |data, _| {
                    tried.lock().unwrap().push(text(data));
                    if up.load(Ordering::SeqCst) { Ok(None) } else { Err(Failed::down("refused")) }
                })
            })
        };
        // held for more than three ack waits
        let held = start();
        std::thread::sleep(Duration::from_millis(3500));
        assert_eq!(deliveries(), Some(5), "each was delivered once");
        let sent = tried.lock().unwrap().split_off(0);
        assert!(sent.len() > 5 && sent.iter().all(|m| m == "0"), "the first one is probed alone: {sent:?}");
        js.publish("vx.h.in", "5").unwrap();
        let stopped = Instant::now();
        running.store(false, Ordering::SeqCst);
        held.join().unwrap().unwrap();
        assert!(stopped.elapsed() < Duration::from_millis(700), "a stop waits for no probe");
        // the sink starts again, and the system answers
        tried.lock().unwrap().clear();
        up.store(true, Ordering::SeqCst);
        let again = start();
        while tried.lock().unwrap().len() < 6 && stopped.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(20));
        }
        running.store(false, Ordering::SeqCst);
        again.join().unwrap().unwrap();
        assert_eq!(*tried.lock().unwrap(), ["0", "1", "2", "3", "4", "5"]);
        assert_eq!(deliveries(), Some(11));
    }

    // A transaction writes several messages, and a stop comes while it is under
    // way: what it wrote is acked, and the rest goes back to the bus at once,
    // to come first at the next start.
    #[test]
    #[ignore]
    fn messages_made_at_once_are_acked_together_and_the_others_come_again_first() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let ctx = sink(&server, "several_t", json!({}), &running, &hops);
        let js = ctx.jetstream().unwrap();
        for n in 0..25 {
            js.publish("vx.s.in", format!("{n:02}")).unwrap();
        }
        let given: Mutex<Vec<Vec<String>>> = Mutex::default();
        let run = |all: usize| {
            running.store(true, Ordering::SeqCst);
            ctx.consume_several("vx.s.in", Sends::Body, (10, 16), |each| {
                given.lock().unwrap().push(each.iter().map(|one| text(one.data)).collect());
                let done = hops.0.lock().unwrap().len() + each.len().min(6);
                running.store(done < all, Ordering::SeqCst);
                Ok(Passed { behind: vec![None; each.len().min(6) - 1], ..Passed::default() })
            })
            .unwrap();
        };
        let acked = |n: u64| {
            let info = || js.consumer_info("VEJAS", "connector_several_t").unwrap();
            comes(|| info()["ack_floor"]["stream_seq"].as_u64() == Some(n))
        };
        run(6);
        // eight of two bytes are all that go together
        let from = |first: usize| (first..25.min(first + 8)).map(|n| format!("{n:02}")).collect::<Vec<_>>();
        assert_eq!(*given.lock().unwrap(), [from(0)]);
        assert!(acked(6), "the six that were made");
        let again = Instant::now();
        run(25);
        assert!(again.elapsed() < Duration::from_secs(10), "no ack wait is waited for");
        assert_eq!(*given.lock().unwrap(), [0, 6, 12, 18, 24].map(from));
        assert!(acked(25));
        let became: Vec<(String, Option<String>)> = hops.0.lock().unwrap().clone();
        assert_eq!(became, (0..25).map(|n| (format!("{n:02}"), None)).collect::<Vec<_>>());
    }

    // The bus stalls for longer than an ack wait, and the system comes back
    // meanwhile. What the sink has in hand may be another instance's by then:
    // it sends none of it before the bus gives it again, and then in order.
    #[test]
    #[ignore]
    fn what_the_bus_had_no_word_of_is_not_sent_before_it_gives_it_again() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "2") };
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Arc::new(sink(&server, "lost_t", json!({"ATTEMPTS": 1, "DELAY_MS": 50, "PROBE_MAX_MS": 100}), &running, &hops));
        let js = ctx.jetstream().unwrap();
        for n in 0..5 {
            js.publish("vx.l.in", n.to_string()).unwrap();
        }
        let tried: Arc<Mutex<Vec<String>>> = Arc::default();
        let up = Arc::new(AtomicBool::new(false));
        let consumer = {
            let (ctx, tried, up) = (ctx.clone(), tried.clone(), up.clone());
            std::thread::spawn(move || {
                ctx.consume("vx.l.in", |data, _| {
                    tried.lock().unwrap().push(text(data));
                    if up.load(Ordering::SeqCst) { Ok(None) } else { Err(Failed::down("refused")) }
                })
            })
        };
        // it holds, for longer than an ack wait, and the bus takes its word
        std::thread::sleep(Duration::from_millis(3000));
        assert!(tried.lock().unwrap().len() > 5);
        server.freeze(true);
        std::thread::sleep(Duration::from_millis(1900));
        tried.lock().unwrap().clear();
        up.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(1600));
        assert_eq!(*tried.lock().unwrap(), Vec::<String>::new(), "sent, and maybe by another instance too");
        server.freeze(false);
        js.publish("vx.l.in", "5").unwrap();
        let until = Instant::now() + Duration::from_secs(15);
        while hops.0.lock().unwrap().iter().filter(|(_, error)| error.is_none()).count() < 6 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
        assert_eq!(*tried.lock().unwrap(), ["0", "1", "2", "3", "4", "5"]);
        let info = js.consumer_info("VEJAS", "connector_lost_t").unwrap();
        assert_eq!(info["num_ack_pending"].as_u64(), Some(0), "{info}");
    }

    /// What the state says a sink waits for, and the errors of its events.
    #[derive(Default)]
    struct Waits(Mutex<Vec<Option<String>>>, Mutex<Vec<String>>);

    impl Host for Waits {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            self.1.lock().unwrap().extend(hop.error);
        }
        fn waits(&self, _: &str, why: Option<&str>) {
            self.0.lock().unwrap().push(why.map(str::to_string));
        }
    }

    // What it sent while the bus is away could not be acked, and the bus
    // would give it again.
    #[test]
    #[ignore]
    fn nothing_is_sent_while_the_bus_is_away() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "4") };
        let mut server = Server::start();
        let (waits, running) = (Arc::new(Waits::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Arc::new(Ctx { host: waits.clone(), ..sink(&server, "away_t", json!({}), &running, &Arc::default()) });
        let js = ctx.jetstream().unwrap();
        for n in 0..10 {
            js.publish("vx.w.in", n.to_string()).unwrap();
        }
        let tried: Arc<Mutex<Vec<String>>> = Arc::default();
        let consumer = {
            let (ctx, tried) = (ctx.clone(), tried.clone());
            std::thread::spawn(move || {
                ctx.consume("vx.w.in", |data, _| -> Result<Option<String>, Failed> {
                    tried.lock().unwrap().push(text(data));
                    std::thread::sleep(Duration::from_millis(150));
                    Ok(None)
                })
            })
        };
        let sent = || tried.lock().unwrap().len();
        let until = Instant::now() + Duration::from_secs(20);
        while sent() < 3 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        server.stop();
        std::thread::sleep(Duration::from_millis(300));
        let gone = sent();
        std::thread::sleep(Duration::from_millis(1200));
        assert_eq!(sent(), gone);
        assert!(waits.0.lock().unwrap()[0].as_ref().unwrap().starts_with("the connection to the bus is down"));
        server.start_again();
        let all = || (0..10).all(|n| tried.lock().unwrap().contains(&n.to_string()));
        while !all() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
        assert_eq!(*waits.0.lock().unwrap().last().unwrap(), None, "it waits no more");
        let mut tried = tried.lock().unwrap().clone();
        // those acked as it went may be given again, and sent once more
        tried.dedup();
        let first = tried.iter().position(|n| *n == gone.to_string()).expect("the one after the cut");
        assert_eq!(tried[first..], (gone..10).map(|n| n.to_string()).collect::<Vec<_>>()[..], "{tried:?}");
    }

    // A bus that is away for longer than that, while the sink holds: it drops
    // what it had in hand, waits for no answer to the event that says so, and
    // its state says that it waits until the bus is back.
    #[test]
    #[ignore]
    fn a_sink_says_that_it_waits_for_as_long_as_the_bus_is_away() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let mut server = Server::start();
        let (waits, running) = (Arc::new(Waits::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Ctx { host: waits.clone(), ..sink(&server, "gone_for_long_t", json!({"DELAY_MS": 50}), &running, &Arc::default()) };
        ctx.jetstream().unwrap().publish("vx.g.in", "0").unwrap();
        let (tries, up) = (Arc::new(Mutex::new(0)), Arc::new(AtomicBool::new(false)));
        let consumer = {
            let (tries, up) = (tries.clone(), up.clone());
            std::thread::spawn(move || {
                ctx.consume("vx.g.in", |_, _| {
                    *tries.lock().unwrap() += 1;
                    if up.load(Ordering::SeqCst) { Ok(None) } else { Err(Failed::from("HTTP 503")) }
                })
            })
        };
        let says = |what: &str| waits.0.lock().unwrap().iter().flatten().any(|why| why.starts_with(what));
        let last = || waits.0.lock().unwrap().last().cloned().flatten();
        assert!(comes(|| *tries.lock().unwrap() > 3), "it is held");
        server.stop();
        std::thread::sleep(Duration::from_secs(4));
        assert!(says("the bus was not reached"), "it drops what it had in hand");
        assert_eq!(last().as_deref(), Some("the connection to the bus is down: nothing is sent meanwhile"));
        up.store(true, Ordering::SeqCst);
        server.start_again();
        assert!(comes(|| last().is_none()), "the bus is back");
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
    }

    /// The dead letters there are.
    fn letters(js: &crate::bus::JetStream) -> u64 {
        js.stream_state("VEJAS_DLQ").map_or(0, |state| state.messages)
    }

    /// Wait for `what`, twenty seconds at most: whether it came.
    fn comes(what: impl Fn() -> bool) -> bool {
        let until = Instant::now() + Duration::from_secs(20);
        while !what() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        what()
    }

    /// When it was shown a hold.
    #[derive(Default)]
    struct Shown(Mutex<Vec<Instant>>);

    impl Host for Shown {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, _: HopEvent<'_>) {}
        fn hold(&self, _: &str, _: &Held) {
            self.0.lock().unwrap().push(Instant::now());
        }
    }

    // The bus may take long to count the messages behind, and to take the
    // event: the state is there before.
    #[test]
    #[ignore]
    fn a_hold_is_in_the_state_before_a_bus_that_stalls_was_told() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let shown = Arc::new(Shown::default());
        let ctx = Ctx { host: shown.clone(), ..sink(&server, "seen_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default()) };
        let (js, durable, _sub) = ctx.pull("vx.s.in").unwrap();
        let (alive, says) = (|| true, "[connector:seen_t]");
        let holder = ctx.holder(&js, &durable, says, &alive);
        let on = On { subject: "vx.s.in".into(), stream_seq: Some(1), trace: crate::trace::Hop::begin(None).context() };
        let mut hold = Hold::of(&holder, Some("s"), "HTTP 503", Some(503), on);
        server.freeze(true);
        let began = Instant::now();
        hold.say();
        hold.show(Duration::from_secs(1), 0);
        server.freeze(false);
        let told = began.elapsed();
        let seen = shown.0.lock().unwrap()[0] - began;
        assert!(seen < Duration::from_secs(3) && seen < told, "in the state after {seen:?}, the event after {told:?}");
    }

    // A stream that is full refuses the letter: the sink says so for as long
    // as it waits, and then goes on. A stop meanwhile settles nothing: the
    // next start writes the letter.
    #[test]
    #[ignore]
    fn a_dead_letter_that_the_bus_refuses_is_said_until_it_is_written() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let (waits, running) = (Arc::new(Waits::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Arc::new(Ctx { host: waits.clone(), ..sink(&server, "full_t", json!({}), &running, &Arc::default()) });
        let js = ctx.jetstream().unwrap();
        let _ = js.delete_stream("VEJAS_DLQ");
        let full = StreamConfig {
            name: "FULL".into(),
            subjects: vec!["vxdlq.>".into()],
            max_msgs: 1,
            discard: Discard::New,
            ..Default::default()
        };
        js.add_stream(&full).unwrap();
        js.publish("vxdlq.first", "x").unwrap();
        for n in 0..3 {
            js.publish("vx.f.in", n.to_string()).unwrap();
        }
        let passed: Arc<Mutex<Vec<String>>> = Arc::default();
        let start = || {
            let (ctx, passed) = (ctx.clone(), passed.clone());
            std::thread::spawn(move || {
                ctx.consume("vx.f.in", |data, _| {
                    if data == b"0" {
                        return Err(Failed::Lasting("HTTP 400".into()));
                    }
                    passed.lock().unwrap().push(text(data));
                    Ok(None)
                })
            })
        };
        let consumer = start();
        let said = || waits.0.lock().unwrap().clone();
        assert!(comes(|| said().len() >= 2), "tried again");
        assert!(said().iter().all(|why| why.as_ref().is_some_and(|why| why.starts_with("its dead letter cannot be written: "))), "{:?}", said());
        assert_eq!(waits.1.lock().unwrap().iter().filter(|error| error.starts_with("HTTP 400; its dead letter")).count(), 1, "one event");
        assert!(passed.lock().unwrap().is_empty(), "those behind it wait");
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
        running.store(true, Ordering::SeqCst);
        let consumer = start();
        js.delete_stream("FULL").unwrap();
        assert!(comes(|| passed.lock().unwrap().len() == 2));
        assert_eq!((said().last().unwrap(), letters(&js)), (&None, 1));
        running.store(false, Ordering::SeqCst);
        consumer.join().unwrap().unwrap();
    }

    // The message that tells whose fault an error is comes to the instance
    // that waits for it too, not each time to the one that has nothing to do.
    #[test]
    #[ignore]
    fn alone_on_an_error_a_sink_is_given_the_next_message_beside_an_idle_instance() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let config = json!({"ATTEMPTS": 1, "DELAY_MS": 60_000, "PROBE_MAX_MS": 60_000});
        let instances: Vec<Arc<Ctx>> = (0..2).map(|_| Arc::new(sink(&server, "pair_t", config.clone(), &running, &hops))).collect();
        let js = instances[0].jetstream().unwrap();
        js.publish("vx.a.in", "bad").unwrap();
        let consumers: Vec<_> = instances
            .iter()
            .map(|ctx| {
                let ctx = ctx.clone();
                std::thread::spawn(move || {
                    ctx.consume("vx.a.in", |data, _| if data == b"bad" { Err(Failed::answered("HTTP 500")) } else { Ok(None) })
                })
            })
            .collect();
        assert!(comes(|| !hops.0.lock().unwrap().is_empty()), "one of them holds");
        std::thread::sleep(Duration::from_millis(1500));
        assert_eq!(letters(&js), 0, "with nothing behind it");
        let mut sent = 0;
        while letters(&js) == 0 && sent < 50 {
            js.publish("vx.a.in", format!("m{sent}")).unwrap();
            sent += 1;
            std::thread::sleep(Duration::from_millis(200));
        }
        assert!(comes(|| hops.0.lock().unwrap().iter().filter(|(_, error)| error.is_none()).count() == sent), "each of the others passes once");
        running.store(false, Ordering::SeqCst);
        for consumer in consumers {
            consumer.join().unwrap().unwrap();
        }
        assert_eq!(letters(&js), 1, "none after {sent} messages");
        assert!(sent < 20, "{sent} messages before it was given one");
    }

    #[test]
    #[ignore]
    fn alone_on_an_error_a_sink_hears_that_its_consumer_is_gone() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it. Long,
        // so that no word that is missing ends the hold first
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "30") };
        let server = Server::start();
        let (hops, running) = (Arc::new(Hops::default()), Arc::new(AtomicBool::new(true)));
        let ctx = Arc::new(sink(&server, "gone_t", json!({"ATTEMPTS": 1, "DELAY_MS": 60_000, "PROBE_MAX_MS": 60_000}), &running, &hops));
        let js = ctx.jetstream().unwrap();
        js.publish("vx.g.in", "bad").unwrap();
        let consumer = {
            let ctx = ctx.clone();
            std::thread::spawn(move || ctx.consume("vx.g.in", |_, _| -> Result<Option<String>, Failed> { Err(Failed::answered("HTTP 500")) }))
        };
        assert!(comes(|| !hops.0.lock().unwrap().is_empty()), "it holds");
        js.delete_consumer("VEJAS", "connector_gone_t").unwrap();
        assert!(comes(|| consumer.is_finished()));
        running.store(false, Ordering::SeqCst);
        assert!(consumer.join().unwrap().unwrap_err().contains("consumer gone"));
        assert_eq!(letters(&js), 0);
    }

    // The messages that are the unit's no more go to no third instance: the
    // bus gets no nak. Asked for some once they are let go, it gives them
    // first, before those that came after them.
    #[test]
    #[ignore]
    fn messages_that_are_let_go_come_again_first_and_after_the_ack_wait() {
        static RUNS: AtomicBool = AtomicBool::new(true);
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "2") };
        let server = Server::start();
        let ctx = sink(&server, "again_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..3 {
            js.publish("vx.a.in", n.to_string()).unwrap();
        }
        let (_, _, sub) = ctx.pull("vx.a.in").unwrap();
        let kept = InHand::while_runs(&RUNS);
        let keep = |msgs: &[crate::bus::Message], since: fn(&crate::bus::Message) -> Moment| {
            for msg in msgs {
                kept.keep(msg.keeper(), since(msg));
            }
        };
        let old = |_: &crate::bus::Message| Moment::ago(Duration::from_secs(5));
        let taken: Vec<_> = sub.round_of(3).unwrap().collect();
        keep(&taken, |msg| msg.since());
        assert!(kept.ours());
        keep(&taken[..1], old);
        assert!(!kept.ours(), "the oldest word stands for them all");
        let began = Instant::now();
        kept.give_back();
        assert_eq!(sub.round_of(3).unwrap().count(), 0, "no nak: they come after the ack wait");
        js.publish("vx.a.in", "3").unwrap();
        let other: Vec<_> = sub.round_of(1).unwrap().collect();
        assert_eq!(text(&other[0].data), "3");
        other[0].ack().unwrap();
        // let go, after two that the bus is asked for behind them
        let mut again = Vec::new();
        while again.len() < 3 && began.elapsed() < Duration::from_secs(10) {
            again.extend(sub.round_of(3).unwrap());
        }
        keep(&again, old);
        js.publish("vx.a.in", "4").unwrap();
        kept.let_go(&|| true, &|| false);
        assert!(kept.ours(), "none is in hand");
        let first: Vec<_> = sub.round_of(64).unwrap().map(|msg| text(&msg.data)).collect();
        assert_eq!(first[..3], ["0", "1", "2"], "{first:?}");
        assert_eq!(first.last().map(String::as_str), Some("4"));
    }

    // A server that stalls for longer than that reads what it was told once it
    // goes on, and waits an ack wait more: it is asked for messages after that.
    #[test]
    #[ignore]
    fn messages_let_go_while_the_bus_stalls_come_again_first() {
        static RUNS: AtomicBool = AtomicBool::new(true);
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let ctx = sink(&server, "stall_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..3 {
            js.publish("vx.s.in", n.to_string()).unwrap();
        }
        let (_, durable, sub) = ctx.pull("vx.s.in").unwrap();
        let kept = InHand::while_runs(&RUNS);
        for msg in sub.round_of(3).unwrap() {
            kept.keep(msg.keeper(), msg.since());
        }
        server.freeze(true);
        let mut again: Vec<_> = std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_secs(3));
                server.freeze(false);
                js.publish("vx.s.in", "3").unwrap();
            });
            while kept.ours() {
                std::thread::sleep(Duration::from_millis(20));
            }
            kept.let_go(&|| true, &|| js.has_read("VEJAS", &durable, &|| true));
            sub.round_of(64).unwrap().map(|msg| text(&msg.data)).collect()
        });
        assert_eq!(again.len(), 4, "{again:?}");
        again[..3].sort();
        assert_eq!(again, ["0", "1", "2", "3"]);
    }

    // A message read long after the bus was asked for it may be another
    // instance's by then: it is not sent, and comes again.
    #[test]
    #[ignore]
    fn a_message_that_lay_unread_is_not_sent_until_it_comes_again() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let running = Arc::new(AtomicBool::new(true));
        let ctx = sink(&server, "late_t", json!({}), &running, &Arc::default());
        ctx.jetstream().unwrap().publish("vx.l.in", "0").unwrap();
        let (js, durable, sub) = ctx.pull("vx.l.in").unwrap();
        let hand = Hand::new(&ctx, &js, &durable, "vx.l.in", Sends::Body, None);
        let (mut unread, mut sent_at) = (Duration::from_millis(900), None);
        let late = |_: bool, want: usize| {
            let round = sub.round_of(want)?;
            std::thread::sleep(std::mem::take(&mut unread));
            Ok(round)
        };
        hand.rounds(64, usize::MAX, late, &|| false, |hand| {
            sent_at = hand.queue[0].delivery.as_ref().map(|d| d.delivered);
            hand.settle(0, Became::Sent(None), Duration::ZERO);
            running.store(false, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
        assert!(sent_at > Some(1), "at its delivery {sent_at:?}");
    }

    // While a call is under way and its unit says so, a stop of the runtime
    // gives nothing back, and the bus hears that the messages are in progress.
    #[test]
    #[ignore]
    fn a_busy_hand_is_not_given_back_at_a_stop() {
        static RUNS: AtomicBool = AtomicBool::new(true);
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let ctx = sink(&server, "busy_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..3 {
            js.publish("vx.b.in", n.to_string()).unwrap();
        }
        let (_, _, sub) = ctx.pull("vx.b.in").unwrap();
        let kept = InHand::while_runs(&RUNS);
        for msg in sub.round_of(3).unwrap() {
            kept.keep(msg.keeper(), msg.since());
        }
        let busy = kept.busy();
        RUNS.store(false, Ordering::SeqCst);
        let began = Instant::now();
        while began.elapsed() < Duration::from_secs(3) {
            assert_eq!(sub.round_of(3).unwrap().count(), 0, "after {:?}", began.elapsed());
        }
        drop(busy);
        let mut again: Vec<String> = Vec::new();
        let dropped = Instant::now();
        while again.len() < 3 && dropped.elapsed() < Duration::from_secs(5) {
            again.extend(sub.round_of(3).unwrap().map(|msg| text(&msg.data)));
        }
        assert_eq!(again, ["0", "1", "2"]);
    }

    // The bus gives messages again in the order in which it took them back,
    // which is here the last one first: they are sent in the stream's order.
    #[test]
    #[ignore]
    fn messages_that_come_again_are_sent_in_the_order_of_the_stream() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let running = Arc::new(AtomicBool::new(true));
        let ctx = sink(&server, "order_t", json!({}), &running, &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..5 {
            js.publish("vx.o.in", n.to_string()).unwrap();
        }
        let (_, _, sub) = ctx.pull("vx.o.in").unwrap();
        let taken: Vec<_> = sub.round_of(5).unwrap().collect();
        assert!(taken.iter().rev().all(|msg| msg.nak().is_ok()));
        // what the bus is told is taken in turn: its word on this one says
        // that it has them all
        let (mut word, asked) = (taken[0].keeper().in_progress_said().unwrap(), Instant::now());
        while !word.came() {
            assert!(asked.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(5));
        }
        let sent = Mutex::new(Vec::new());
        ctx.consume("vx.o.in", |data, _| -> Result<Option<String>, Failed> {
            let mut sent = sent.lock().unwrap();
            sent.push(text(data));
            running.store(sent.len() < 5, Ordering::SeqCst);
            Ok(None)
        })
        .unwrap();
        assert_eq!(*sent.lock().unwrap(), ["0", "1", "2", "3", "4"]);
    }

    // The bus delivers a message again when it heard nothing of it for an ack
    // wait, a broken connection for one. The copy is not sent, neither while
    // the message is in hand nor once it is settled.
    #[test]
    #[ignore]
    fn a_copy_of_a_message_in_hand_or_settled_is_not_sent() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "1") };
        let server = Server::start();
        let ctx = sink(&server, "copy_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        ctx.jetstream().unwrap().publish("vx.c.in", "0").unwrap();
        let (js, durable, sub) = ctx.pull("vx.c.in").unwrap();
        // the message, then a copy of it at each ack wait
        let next = || {
            let until = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(msg) = sub.round_of(1).unwrap().next() {
                    return msg;
                }
                assert!(Instant::now() < until, "no delivery");
            }
        };
        let (first, second, third) = (next(), next(), next());
        assert_eq!(third.delivery().map(|d| d.delivered), Some(3));
        let mut hand = Hand::new(&ctx, &js, &durable, "vx.c.in", Sends::Body, None);
        hand.add(first);
        hand.add(second);
        assert_eq!(hand.queue.len(), 1, "it is in hand");
        hand.settle(0, Became::Sent(None), Duration::ZERO);
        hand.add(third);
        assert_eq!(hand.queue.len(), 0, "it is settled");
    }

    // The runtime stops while a call is under way: the messages in hand go
    // back to the bus, first to last, although the call has not ended.
    #[test]
    #[ignore]
    fn a_stop_gives_the_messages_back_while_a_call_is_under_way() {
        static RUNS: AtomicBool = AtomicBool::new(true);
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the live tests run one at a time, and only they read it
        unsafe { std::env::set_var("VEJAS_ACK_WAIT_SECS", "3") };
        let server = Server::start();
        let ctx = sink(&server, "stop_t", json!({}), &Arc::new(AtomicBool::new(true)), &Arc::default());
        let js = ctx.jetstream().unwrap();
        for n in 0..3 {
            js.publish("vx.s.in", n.to_string()).unwrap();
        }
        let (_, _, sub) = ctx.pull("vx.s.in").unwrap();
        let kept = InHand::while_runs(&RUNS);
        let in_hand: Vec<_> = sub.round_of(3).unwrap().collect();
        assert_eq!(in_hand.len(), 3);
        for msg in &in_hand {
            kept.keep(msg.keeper(), msg.since());
        }
        // the call lasts longer than the ack wait, and the messages stay
        std::thread::sleep(Duration::from_millis(3700));
        assert_eq!(sub.round_of(3).unwrap().count(), 0);
        RUNS.store(false, Ordering::SeqCst);
        let stopped = Instant::now();
        // its own request, sent as it was told to stop, ends before they are
        // given back: it would take the first of them along
        assert_eq!(sub.round_of(1).unwrap().count(), 0, "given to the unit that stops");
        // a request that ends as they come would change their order
        std::thread::sleep(Duration::from_millis(200));
        let again: Vec<_> = sub.round_of(3).unwrap().map(|msg| text(&msg.data)).collect();
        assert_eq!(again, ["0", "1", "2"]);
        // told every second that they are in progress, they would come two
        // seconds after the stop at the earliest
        assert!(stopped.elapsed() < Duration::from_millis(1500), "{:?}", stopped.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use super::{back_in, in_order, not_sent_line, together, Because, Failed, Messages, Passed};
    use crate::hold::{Acts, Held, Holder, On, Pace};
    use crate::hop::{HopEvent, Host};

    /// What a message became when it passed.
    const SENT: &str = "sent";

    type Answer = Result<Option<String>, Failed>;
    /// What a system that takes several messages at once says of them.
    type Answers = Result<Passed, Failed>;

    /// What the system was sent, what became of each message, and what the
    /// host was shown.
    #[derive(Default)]
    struct Seen {
        /// The first message of each call, and when.
        calls: Mutex<Vec<(u32, Instant)>>,
        /// The messages of each call.
        given: Mutex<Vec<Vec<u32>>>,
        became: Mutex<Vec<(u32, String)>>,
        shown: Mutex<Vec<Held>>,
        acts: Acts,
        /// What happens as a hold is first shown.
        then: Option<fn(&Seen, &Held)>,
        /// The act a person asked then.
        asked: AtomicU64,
        stopped: AtomicBool,
        /// How long the system takes to answer, by the test's clock.
        slow: Duration,
        /// The letters that are not written yet when asked for.
        no_letter: AtomicU64,
    }

    impl Host for Seen {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, _: HopEvent<'_>) {}
        fn hold(&self, unit: &str, held: &Held) {
            assert_eq!(unit, "connector:t");
            let first = self.shown.lock().unwrap().is_empty();
            self.shown.lock().unwrap().push(held.clone());
            if let (true, Some(then)) = (first, self.then) {
                then(self, held);
            }
        }
    }

    impl Seen {
        fn that(then: fn(&Seen, &Held)) -> Seen {
            Seen { then: Some(then), ..Seen::default() }
        }

        /// Deliver `hand`, with `stream` behind it, to `system`, as a sink
        /// does, and give what is still in hand at the end. `system` answers
        /// a message by the number of the call.
        fn deliver(&self, pace: &Pace, hand: &[u32], stream: &[u32], system: &dyn Fn(u32, usize) -> Answer) -> Vec<u32> {
            let system = |given: &[u32], n: usize| system(given[0], n).map(|first| Passed { first, ..Passed::default() });
            self.deliver_several(pace, hand, stream, 1, &system)
        }

        /// The same, to a system that is given `most` messages at once.
        fn deliver_several(
            &self,
            pace: &Pace,
            hand: &[u32],
            stream: &[u32],
            most: usize,
            system: &dyn Fn(&[u32], usize) -> Answers,
        ) -> Vec<u32> {
            let alive = || !self.stopped.load(Ordering::SeqCst);
            let holder = Holder { name: "connector:t", says: "[connector:t]", host: self, acts: &self.acts, alive: &alive, place: None };
            let (hand, stream) = (hand.to_vec(), stream.iter().copied().collect());
            let mut hand = Hand { hand, stream, looked: 0, most, system, seen: self, began: Instant::now() };
            in_order(&mut hand, &holder, "t", pace, &mut None);
            hand.hand
        }

        /// What was sent to the system, in order.
        fn calls(&self) -> Vec<u32> {
            self.calls.lock().unwrap().iter().map(|(message, _)| *message).collect()
        }

        /// What it was given at each call.
        fn given(&self) -> Vec<Vec<u32>> {
            self.given.lock().unwrap().clone()
        }

        fn became(&self) -> Vec<(u32, String)> {
            self.became.lock().unwrap().clone()
        }

        /// The holds shown: how many began, and whether the last is over.
        fn holds(&self) -> (usize, bool) {
            let shown = self.shown.lock().unwrap();
            let mut generations: Vec<u64> = shown.iter().map(|held| held.generation).collect();
            generations.dedup();
            (generations.len(), shown.last().is_none_or(|held| held.over))
        }
    }

    /// The messages of a sink without a bus: those in hand, and those that
    /// come on the stream after the sink first looked for more.
    struct Hand<'t> {
        hand: Vec<u32>,
        stream: VecDeque<u32>,
        looked: usize,
        /// How many it gives the system at once.
        most: usize,
        system: &'t dyn Fn(&[u32], usize) -> Answers,
        seen: &'t Seen,
        began: Instant,
    }

    impl Messages for Hand<'_> {
        fn len(&self) -> usize {
            self.hand.len()
        }
        fn deliver(&mut self, at: usize) -> Answers {
            let given = if at == 0 { together(self.hand.iter().map(|_| 1), self.most, usize::MAX) } else { 1 };
            let given = &self.hand[at..at + given];
            let mut calls = self.seen.calls.lock().unwrap();
            calls.push((given[0], Instant::now()));
            self.seen.given.lock().unwrap().push(given.to_vec());
            (self.system)(given, calls.len()).map(|passed| passed.among(given.len()))
        }
        fn sent(&mut self, at: usize, _: Option<String>, _: u64) {
            self.seen.became.lock().unwrap().push((self.hand.remove(at), SENT.into()));
        }
        fn letter(&mut self, at: usize, because: Because, _: u64) -> bool {
            if self.seen.no_letter.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
                return false;
            }
            self.seen.became.lock().unwrap().push((self.hand.remove(at), format!("{because:?}")));
            true
        }
        fn more(&mut self, want: usize) -> bool {
            self.looked += 1;
            if self.looked == 1 {
                return false;
            }
            let came = want.min(self.stream.len());
            self.hand.extend(self.stream.drain(..came));
            came > 0
        }
        fn next(&mut self, within: Duration) -> bool {
            assert_eq!(self.hand.len(), 1, "it asks for one when it is alone");
            self.more(1) || {
                std::thread::sleep(within.min(Duration::from_millis(5)));
                false
            }
        }
        fn on(&self) -> On {
            On { subject: "vx.t".into(), stream_seq: Some(self.hand[0].into()), trace: crate::trace::Hop::begin(None).context() }
        }
        fn held(&mut self, _: &Held) {}
        fn now(&self) -> Instant {
            self.began + self.seen.slow * self.seen.calls.lock().unwrap().len() as u32
        }
    }

    /// Three tries in hand, and probes up to 8 ms apart.
    fn pace() -> Pace {
        Pace { attempts: 3, delay: Duration::from_millis(2), max: Duration::from_millis(8), health: None }
    }

    /// One try, then a probe a minute later.
    fn a_minute_apart() -> Pace {
        Pace { attempts: 1, delay: Duration::from_secs(60), max: Duration::from_secs(60), health: None }
    }

    fn became(each: &[(u32, &str)]) -> Vec<(u32, String)> {
        each.iter().map(|(message, what)| (*message, what.to_string())).collect()
    }

    /// The first `n` messages of a call passed.
    fn passed(n: usize) -> Answers {
        Ok(Passed { behind: vec![None; n - 1], ..Passed::default() })
    }

    #[test]
    fn a_blip_costs_a_delay_and_nothing_else() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2], &[], &|_, n| if n <= 2 { Err(Failed::down("refused")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 1, 1, 2]);
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT)]));
        assert_eq!(seen.holds(), (0, true), "its tries in hand were enough");
    }

    #[test]
    fn a_system_that_is_down_is_waited_for_and_gets_every_message_in_order() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2, 3], &[], &|_, n| if n <= 9 { Err(Failed::down("refused")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 3], "nothing behind the first is sent meanwhile");
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT), (3, SENT)]));
        assert_eq!(seen.holds(), (1, true));
        let shown = seen.shown.lock().unwrap();
        let (held, last) = (&shown[0], shown.last().unwrap());
        assert_eq!((held.service.as_deref(), held.last_error.as_str(), held.tries, held.probes), (Some("t"), "refused", 3, 0));
        assert_eq!((last.tries, last.probes), (10, 7), "each probe is a try");
    }

    // The next message passes: the fault is the message's own.
    #[test]
    fn a_message_answered_an_error_is_a_dead_letter_once_the_next_one_passes() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2, 3, 4], &[], &|m, _| if m == 2 { Err(Failed::answered("HTTP 500")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 2, 2, 2, 3, 4], "its three tries, the last one right before the next message");
        assert_eq!(seen.became(), became(&[(1, SENT), (3, SENT), (2, "TakesOthers"), (4, SENT)]));
        assert_eq!(seen.holds(), (0, true));
    }

    // The next one fails too: the fault is the system's, and none is a dead
    // letter for it.
    #[test]
    fn a_system_that_answers_an_error_to_every_message_is_waited_for() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2, 3], &[], &|_, n| if n <= 10 { Err(Failed::answered("HTTP 500")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 1, 1, 2, 1, 2, 3, 1, 2, 3, 1, 2, 3]);
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT), (3, SENT)]));
        assert_eq!(seen.holds(), (1, true));
        assert_eq!(seen.shown.lock().unwrap()[0].last_error, "HTTP 500; the message after it failed too: HTTP 500");
    }

    // The system fell after it answered the first message: that one may be what
    // it falls on, and the hold says both.
    #[test]
    fn a_hold_says_what_came_before_the_system_was_down() {
        let seen = Seen::default();
        let refused = || Failed::down("connection refused");
        seen.deliver(&pace(), &[1, 2], &[], &|m, n| match (m, n) {
            (1, ..=3) => Err(Failed::answered("the connection was closed")),
            (_, ..=6) => Err(refused()),
            _ => Ok(None),
        });
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT)]));
        let said: Vec<String> = seen.shown.lock().unwrap().iter().map(|held| held.last_error.clone()).collect();
        assert_eq!(said[0], "the connection was closed; the message after it found the system down: connection refused");
        assert_eq!(said[1], "connection refused", "{said:?}");
    }

    #[test]
    fn each_probe_tries_one_message_more_until_one_passes() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2, 3, 4, 5, 6], &[], &|m, _| if m <= 4 { Err(Failed::answered("HTTP 500")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 1, 1, 2, 1, 2, 3, 1, 2, 3, 4, 1, 2, 3, 4, 5, 6]);
        let letters = [1, 2, 3, 4].map(|m| (m, "TakesOthers"));
        assert_eq!(seen.became(), became(&[&[(5, SENT)], &letters[..], &[(6, SENT)]].concat()));
        assert_eq!(seen.holds(), (1, true));
    }

    // Order comes first: what it refused a moment before is not sent after
    // the one it takes. RETRY_ON is for a status that means it is down.
    #[test]
    fn a_system_that_comes_back_in_a_probe_leaves_those_it_refused_in_it_to_a_replay() {
        for (says, calls, letters) in [
            (Failed::answered as fn(&'static str) -> Failed, vec![1, 1, 1, 2, 1, 2, 3, 4], 1),
            (Failed::down, vec![1, 1, 1, 1, 1, 1, 2, 3, 4], 0),
        ] {
            let seen = Seen::default();
            seen.deliver(&pace(), &[1, 2, 3, 4], &[], &|_, n| if n <= 5 { Err(says("HTTP 500")) } else { Ok(None) });
            assert_eq!(seen.calls(), calls);
            assert_eq!(seen.became().iter().filter(|(_, what)| what == "TakesOthers").count(), letters);
        }
    }

    #[test]
    fn a_probe_tries_ten_messages_at_most() {
        let seen = Seen::default();
        let hand: Vec<u32> = (1..=20).collect();
        let left = seen.deliver(&pace(), &hand, &[], &|_, n| {
            if n == 100 {
                seen.stopped.store(true, Ordering::SeqCst);
            }
            Err(Failed::answered("HTTP 500"))
        });
        assert_eq!((left, seen.became()), (hand, vec![]), "a stop settles nothing");
        assert_eq!((seen.calls().len(), seen.calls().into_iter().max()), (100, Some(10)), "and ends a probe where it is");
    }

    // The longer a probe lasts, the likelier the system comes back in the
    // middle of it.
    #[test]
    fn a_probe_goes_behind_a_slow_error_and_past_the_second_message_once_in_ten() {
        for (millis, behind) in [
            // a system that hung for so long may be back: the last try in hand
            // asks nobody, nor does a probe but for one in ten
            (10_000, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0]),
            (9_999, [0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 9, 1]),
            (3000, [0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 9, 1]),
            (300, [0, 0, 1, 2, 3, 3, 3, 3, 3, 3, 3, 3, 9, 3]),
            (0, [0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9]),
        ] {
            let seen = Seen { slow: Duration::from_millis(millis), ..Seen::default() };
            let hand: Vec<u32> = (1..=20).collect();
            seen.deliver(&pace(), &hand, &[], &|_, n| {
                if n == behind.iter().sum::<usize>() + behind.len() {
                    seen.stopped.store(true, Ordering::SeqCst);
                }
                Err(Failed::answered("HTTP 500"))
            });
            // how many messages each try went on to, after the first one
            let calls = seen.calls();
            let tries: Vec<usize> = calls.split(|message| *message == 1).skip(1).map(|behind| behind.len()).collect();
            assert_eq!(tries, behind, "{millis} ms an answer: two tries of the first, the last in hand, then the probes");
        }
    }

    #[test]
    fn messages_in_a_row_that_are_slowly_refused_are_found_by_the_tenth_probe() {
        let seen = Seen { slow: Duration::from_secs(3), ..Seen::default() };
        seen.deliver(&pace(), &[1, 2, 3, 4, 5], &[], &|m, _| if m <= 3 { Err(Failed::answered("HTTP 500")) } else { Ok(None) });
        assert_eq!(seen.calls(), [&[1, 1][..], &[1, 2].repeat(10), &[1, 2, 3, 4, 5]].concat());
        let letters = [1, 2, 3].map(|m| (m, "TakesOthers"));
        assert_eq!(seen.became(), became(&[&[(4, SENT)], &letters[..], &[(5, SENT)]].concat()));
    }

    // One the system hangs on, for ever: it holds the others until the tenth
    // probe, and no longer.
    #[test]
    fn a_message_whose_answer_never_comes_in_time_is_found_by_the_tenth_probe() {
        let seen = Seen { slow: Duration::from_secs(30), ..Seen::default() };
        seen.deliver(&pace(), &[1, 2, 3], &[], &|m, _| if m == 1 { Err(Failed::answered("no answer within 30 s")) } else { Ok(None) });
        assert_eq!(seen.calls(), [&[1; 13][..], &[2, 3]].concat(), "three tries, ten probes, and the next one");
        assert_eq!(seen.became(), became(&[(2, SENT), (1, "TakesOthers"), (3, SENT)]));
        assert_eq!(seen.holds(), (1, true));
    }

    /// The calls made in half a second for `hand`, whose system says `failed`
    /// to each after `slow`, while another message comes; and what is in hand
    /// then.
    fn while_another_comes(hand: &[u32], slow: Duration, failed: fn(&'static str) -> Failed) -> (Vec<u32>, Vec<u32>) {
        let seen = Seen { slow, ..Seen::default() };
        let left = std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(500));
                seen.stopped.store(true, Ordering::SeqCst);
            });
            seen.deliver(&a_minute_apart(), hand, &[3], &|_, _| Err(failed("no")))
        });
        (seen.calls(), left)
    }

    // Tried at once, each message that comes would make a probe of its own.
    #[test]
    fn a_message_that_comes_behind_two_waits_for_the_next_probe() {
        assert_eq!(while_another_comes(&[1, 2], Duration::ZERO, Failed::answered), (vec![1, 2], vec![1, 2]));
    }

    // A system that is down is down for the next message too.
    #[test]
    fn a_message_that_comes_while_the_system_is_down_waits_for_the_next_probe() {
        assert_eq!(while_another_comes(&[1], Duration::ZERO, Failed::down), (vec![1], vec![1]));
    }

    // In hand, it is there for the probe that asks it.
    #[test]
    fn a_message_that_comes_behind_a_slow_error_is_taken_and_not_asked_at_once() {
        assert_eq!(while_another_comes(&[1], Duration::from_secs(30), Failed::answered), (vec![1], vec![1, 3]));
    }

    // The first is answered an error, then nobody answers: nothing says
    // whose fault the first one was.
    #[test]
    fn a_system_that_goes_down_in_a_probe_makes_no_dead_letter() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2], &[], &|m, n| match m {
            _ if n > 8 => Ok(None),
            1 => Err(Failed::answered("HTTP 500")),
            _ => Err(Failed::down("refused")),
        });
        assert_eq!(seen.calls(), [1, 1, 1, 2, 1, 2, 1, 2, 1, 2]);
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT)]));
    }

    // A message refused for what it is says nothing of the one before it.
    #[test]
    fn a_message_refused_for_good_in_a_probe_is_a_dead_letter_of_its_own() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2, 3], &[], &|m, _| match m {
            1 => Err(Failed::answered("HTTP 500")),
            2 => Err(Failed::Lasting("HTTP 400".into())),
            _ => Ok(None),
        });
        assert_eq!(seen.calls(), [1, 1, 1, 2, 3]);
        assert_eq!(seen.became(), became(&[(2, "Lasting"), (3, SENT), (1, "TakesOthers")]));
    }

    #[test]
    fn a_message_refused_for_good_after_an_outage_ends_the_hold() {
        let seen = Seen::default();
        seen.deliver(&pace(), &[1, 2], &[], &|_, n| match n {
            ..=5 => Err(Failed::down("refused")),
            6 => Err(Failed::Lasting("HTTP 400".into())),
            7 => Err(Failed::answered("HTTP 500")),
            _ => Ok(None),
        });
        assert_eq!(seen.calls(), [1, 1, 1, 1, 1, 1, 2, 2], "the next one has its own tries");
        assert_eq!(seen.became(), became(&[(1, "Lasting"), (2, SENT)]));
        assert_eq!(seen.holds(), (1, true));
    }

    #[test]
    fn alone_a_message_answered_an_error_waits_for_the_next_one_that_comes() {
        let seen = Seen::default();
        let began = Instant::now();
        seen.deliver(&a_minute_apart(), &[1], &[2], &|m, _| if m == 1 { Err(Failed::answered("HTTP 500")) } else { Ok(None) });
        assert_eq!(seen.calls(), [1, 1, 2]);
        assert_eq!(seen.became(), became(&[(2, SENT), (1, "TakesOthers")]));
        assert_eq!(seen.holds(), (1, true));
        assert!(began.elapsed() < Duration::from_secs(20), "tried as it comes, not at the next probe");
    }

    #[test]
    fn a_person_releases_the_message_it_holds_on() {
        let seen = Seen::that(|seen, held| seen.asked.store(seen.acts.release.of(held.generation).unwrap(), Ordering::SeqCst));
        seen.deliver(&a_minute_apart(), &[1, 2], &[], &|m, _| if m == 1 { Err(Failed::down("HTTP 503")) } else { Ok(None) });
        assert_eq!(seen.became(), became(&[(1, "Released"), (2, SENT)]));
        assert_eq!(seen.holds(), (1, true));
        assert!(seen.acts.release.took(seen.asked.load(Ordering::SeqCst)), "the act is confirmed");
    }

    // A release is done once the letter is written, not before.
    #[test]
    fn a_release_whose_letter_is_not_written_is_asked_again() {
        let seen = Seen::that(|seen, held| seen.asked.store(seen.acts.release.of(held.generation).unwrap(), Ordering::SeqCst));
        seen.no_letter.store(1, Ordering::SeqCst);
        // the system answers any later try: none is to be made of the first one
        seen.deliver(&a_minute_apart(), &[1, 2], &[], &|_, n| if n == 1 { Err(Failed::down("HTTP 503")) } else { Ok(None) });
        assert_eq!(seen.became(), became(&[(1, "Released"), (2, SENT)]));
        assert_eq!(seen.calls(), [1, 2]);
        assert_eq!(seen.holds(), (1, true));
    }

    #[test]
    fn a_person_asks_for_a_probe_now() {
        let seen = Seen::that(|seen, held| seen.asked.store(seen.acts.probe_now.of(held.generation).unwrap(), Ordering::SeqCst));
        let began = Instant::now();
        seen.deliver(&a_minute_apart(), &[1], &[], &|_, n| if n == 1 { Err(Failed::down("refused")) } else { Ok(None) });
        assert_eq!(seen.became(), became(&[(1, SENT)]));
        assert!(began.elapsed() < Duration::from_secs(20));
    }

    #[test]
    fn a_stop_ends_a_hold_at_once_and_leaves_its_messages_in_hand() {
        let seen = Seen::that(|seen, _| seen.stopped.store(true, Ordering::SeqCst));
        let began = Instant::now();
        let left = seen.deliver(&a_minute_apart(), &[1, 2, 3], &[], &|_, _| Err(Failed::down("refused")));
        assert_eq!((left, seen.became()), (vec![1, 2, 3], vec![]));
        assert_eq!(seen.holds(), (1, true));
        assert!(began.elapsed() < Duration::from_secs(20));
    }

    #[test]
    fn a_system_that_says_when_to_come_back_is_not_asked_before() {
        let after = Duration::from_millis(120);
        let busy = move |n| if n == 1 { Err(Failed::Down { why: "HTTP 429".into(), status: Some(429), after: Some(after) }) } else { Ok(None) };
        let waited = |seen: &Seen| {
            let calls = seen.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            calls[1].1 - calls[0].1
        };
        // in hand, when it is no longer than the wait between two probes
        let seen = Seen::default();
        seen.deliver(&Pace { max: Duration::from_secs(1), ..pace() }, &[1], &[], &|_, n| busy(n));
        assert!(waited(&seen) >= after);
        assert_eq!(seen.holds(), (0, true));
        // held, when it is
        let seen = Seen::default();
        seen.deliver(&pace(), &[1], &[], &|_, n| busy(n));
        assert!(waited(&seen) >= after);
        assert_eq!(seen.holds(), (1, true));
        let shown = seen.shown.lock().unwrap();
        assert_eq!((shown[0].tries, shown[0].status), (1, Some(429)));
    }

    #[test]
    fn the_pause_before_a_probe_doubles_up_to_the_longest() {
        let ms = Duration::from_millis;
        let seen = Seen::default();
        let pace = Pace { attempts: 1, delay: ms(5), max: ms(40), health: None };
        seen.deliver(&pace, &[1], &[], &|_, n| if n <= 13 { Err(Failed::down("refused")) } else { Ok(None) });
        let calls = seen.calls.lock().unwrap();
        let pauses: Vec<_> = calls.windows(2).map(|two| two[1].1 - two[0].1).collect();
        for (pause, least) in pauses.iter().zip([5, 10, 20, 40, 40]) {
            assert!(*pause >= ms(least), "{pauses:?}");
        }
        // twice as long each time, the thirteenth alone would last 20 s
        assert!(calls[13].1 - calls[0].1 < Duration::from_secs(10), "{pauses:?}");
    }

    // The state would say for ever that it holds.
    #[test]
    fn a_hold_that_a_panic_ends_is_over() {
        let seen = Seen::default();
        let ends = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            seen.deliver(&pace(), &[1], &[], &|_, n| if n <= 5 { Err(Failed::down("refused")) } else { panic!("in the driver") })
        }));
        assert!(ends.is_err());
        assert_eq!(seen.holds(), (1, true));
    }

    #[test]
    fn a_probe_asks_the_health_url_before_it_sends_the_message() {
        let seen = Seen::default();
        let asked = Arc::new(AtomicUsize::new(0));
        let health = {
            let asked = asked.clone();
            Arc::new(move || if asked.fetch_add(1, Ordering::SeqCst) < 4 { Err("HTTP 503".to_string()) } else { Ok(()) })
        };
        seen.deliver(&Pace { health: Some(health), ..pace() }, &[1], &[], &|_, n| if n <= 3 { Err(Failed::down("refused")) } else { Ok(None) });
        assert_eq!((seen.calls().len(), asked.load(Ordering::SeqCst)), (4, 5));
        assert_eq!(seen.shown.lock().unwrap()[2].last_error, "t: HTTP 503");
        assert_eq!(seen.became(), became(&[(1, SENT)]));
    }

    #[test]
    fn what_passed_of_the_messages_made_at_once_is_settled_and_the_next_one_comes_first() {
        let seen = Seen::default();
        let left = seen.deliver_several(&pace(), &[1, 2, 3, 4, 5, 6], &[], 4, &|_, n| passed([3, 1, 2][n - 1]));
        assert_eq!(seen.given(), [vec![1, 2, 3, 4], vec![4, 5, 6], vec![5, 6]]);
        assert_eq!(seen.became(), became(&[1, 2, 3, 4, 5, 6].map(|m| (m, SENT))), "each once, in order");
        assert_eq!(left, Vec::<u32>::new());
        assert_eq!(seen.holds(), (0, true));
    }

    #[test]
    fn no_message_is_settled_that_the_sink_was_not_given() {
        let seen = Seen::default();
        seen.deliver_several(&pace(), &[1, 2, 3], &[], 2, &|given, n| match given[0] {
            1 => passed(9),
            _ if n == 2 => Err(Failed::Lasting("HTTP 400".into())),
            _ => passed(1),
        });
        assert_eq!(seen.became(), became(&[(1, SENT), (2, SENT), (3, "Lasting")]));
    }

    // Only the first one is said not to pass. Those behind it have their own
    // call, in which the next of them is the first.
    #[test]
    fn a_first_message_that_does_not_pass_says_nothing_of_those_made_with_it() {
        let seen = Seen::default();
        let bad = |given: &[u32], _| match given[0] {
            1 | 4 => Err(Failed::Lasting("23505".into())),
            // up to the one that it finds to be refused
            _ => passed(given.iter().take_while(|m| **m != 4).count()),
        };
        seen.deliver_several(&pace(), &[1, 2, 3, 4, 5], &[], 5, &bad);
        assert_eq!(seen.given(), [vec![1, 2, 3, 4, 5], vec![2, 3, 4, 5], vec![4, 5], vec![5]]);
        assert_eq!(seen.became(), became(&[(1, "Lasting"), (2, SENT), (3, SENT), (4, "Lasting"), (5, SENT)]));
    }

    #[test]
    fn a_hold_among_messages_made_at_once_is_on_the_first_that_did_not_pass() {
        let seen = Seen::default();
        seen.deliver_several(&pace(), &[1, 2, 3, 4, 5], &[], 3, &|given, n| match n {
            1 => passed(2),
            2..=8 => Err(Failed::down("refused")),
            _ => passed(given.len()),
        });
        let (first, held) = (vec![1, 2, 3], vec![3, 4, 5]);
        assert_eq!(seen.given(), [vec![first], vec![held; 8]].concat(), "the same ones, until they pass");
        assert_eq!(seen.became(), became(&[1, 2, 3, 4, 5].map(|m| (m, SENT))));
        assert_eq!(seen.holds(), (1, true));
        let shown = seen.shown.lock().unwrap();
        assert!(shown.iter().all(|held| held.on.stream_seq == Some(3)), "{shown:?}");
    }

    // The system is locked for all, and the sink finds that it has the second
    // and the third one already. They are settled, and the fourth one says.
    #[test]
    fn a_message_that_the_system_had_already_accuses_none_before_it() {
        let hand = |failing: usize, hand: &[u32]| {
            let seen = Seen::default();
            seen.deliver_several(&pace(), hand, &[], 1, &|given, n| match given[0] {
                2 | 3 => Ok(Passed { already: true, ..Passed::default() }),
                _ if n <= failing => Err(Failed::answered("57014")),
                _ => passed(given.len()),
            });
            seen.became()
        };
        assert_eq!(hand(8, &[1, 2, 3, 4]), became(&[(2, SENT), (3, SENT), (1, SENT), (4, SENT)]));
        // it takes the fourth one, just after it refused the first
        assert_eq!(hand(5, &[1, 2, 3, 4]), became(&[(2, SENT), (3, SENT), (4, SENT), (1, "TakesOthers")]));
        // and one that comes first is settled as any other
        assert_eq!(hand(0, &[2, 3, 4]), became(&[(2, SENT), (3, SENT), (4, SENT)]));
    }

    // What tells whose fault an error is must be the next one's own answer.
    #[test]
    fn a_message_asked_after_one_that_failed_is_made_alone() {
        let seen = Seen::default();
        seen.deliver_several(&pace(), &[1, 2, 3, 4], &[], 4, &|given, _| match given[0] {
            1 => Err(Failed::answered("40001")),
            _ => passed(given.len()),
        });
        let all = vec![1, 2, 3, 4];
        assert_eq!(seen.given(), [all.clone(), all.clone(), all, vec![2], vec![3, 4]]);
        assert_eq!(seen.became(), became(&[(2, SENT), (1, "TakesOthers"), (3, SENT), (4, SENT)]));
    }

    // They are written: given back, they would be written again.
    #[test]
    fn a_stop_settles_all_that_passed_at_once_and_leaves_the_others_in_hand() {
        let seen = Seen::default();
        let left = seen.deliver_several(&pace(), &[1, 2, 3, 4, 5], &[], 5, &|_, _| {
            seen.stopped.store(true, Ordering::SeqCst);
            passed(3)
        });
        assert_eq!(seen.became(), became(&[1, 2, 3].map(|m| (m, SENT))));
        assert_eq!((left, seen.given().len()), (vec![4, 5], 1), "and none of these is sent");
    }

    #[test]
    fn messages_made_at_once_are_bounded_in_number_and_in_bytes() {
        let of = |sizes: &[usize]| together(sizes.iter().copied(), 4, 100);
        assert_eq!(of(&[1]), 1);
        assert_eq!(of(&[20, 20, 20, 20, 20]), 4);
        assert_eq!(of(&[50, 50, 1]), 2);
        assert_eq!(of(&[50, 51, 1]), 1);
        assert_eq!(of(&[101, 1]), 1, "the first goes whatever its size");
        assert_eq!(of(&[0, 101, 1]), 1);
    }

    #[test]
    fn a_sink_that_does_not_hold_spaces_the_deliveries_of_a_message() {
        let secs = |delay| [1, 2, 3, 4].map(|delivered| back_in(delivered, Duration::from_secs(delay)).as_secs());
        assert_eq!(secs(1), [1, 5, 15, 30]);
        assert_eq!(secs(20), [20, 20, 20, 30]);
    }

    #[test]
    fn one_part_is_not_sent_and_two_are() {
        assert_eq!(
            not_sent_line(&["key"], "vx.a"),
            "the key of the messages on vx.a is not sent: this sink does not send it as its manifest stands (its manifest names what it sends; OPTIONS = \"body\" there leaves it out knowingly)"
        );
        assert!(not_sent_line(&["key", "time"], "vx.a").starts_with("the key and the time of the messages on vx.a are not sent"));
        assert!(not_sent_line(&["key", "headers", "time"], "vx.a").starts_with("the key, the headers and the time of"));
    }
}
