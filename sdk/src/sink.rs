//! The sink loop every sink driver runs.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::bus;
use crate::dlq::to_dlq;
use crate::envelope::{Carries, Envelope, Sends};
use crate::hop::{summarize, trace_preview, HopEvent};
use crate::pull::ack_wait;
use crate::span::{now_nanos, Kind, Span};
use crate::trace;
use crate::{Ctx, MAX_DELIVERIES};

/// What a sink does with one message: see [`Ctx::consume`].
type Handler<'a> = dyn Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed> + 'a;
/// Why a sink does not send a header a flow set, or None when it does.
type LeavesOut<'a> = dyn Fn(&str) -> Option<&'static str> + 'a;

/// Why a sink did not deliver one message.
#[derive(Debug, PartialEq, Eq)]
pub enum Failed {
    /// A later delivery may go through: the system is down, it answered an
    /// error. The message is tried again, and parked in the dead-letter
    /// queue past `MAX_DELIVERIES`.
    Again(String),
    /// No later delivery can change it (a header value HTTP cannot carry): the
    /// message is parked in the dead-letter queue at once, with the reason.
    Lasting(String),
}

impl From<String> for Failed {
    fn from(error: String) -> Failed {
        Failed::Again(error)
    }
}

impl From<&str> for Failed {
    fn from(error: &str) -> Failed {
        Failed::Again(error.to_string())
    }
}

impl Ctx {
    /// The sink loop: a durable pull consumer on `subject`, one call of
    /// `handler` per message; ack on Ok, nak on Err, and past
    /// `MAX_DELIVERIES` the message goes to the dead-letter queue.
    ///
    /// `handler` does the side effect for one message and gets the trace
    /// context to hand on (ADR-0034): an HTTP sink sends it as `traceparent`,
    /// an exec sink as `TRACEPARENT` in the child's environment, so a
    /// downstream system that traces hangs its spans under the sink's. It may
    /// return what the downstream answered: the events ring shows its
    /// beginning (rejected facts, skips…), the trace record keeps it whole.
    pub fn consume(
        &self,
        subject: &str,
        handler: impl Fn(&[u8], &trace::Context) -> Result<Option<String>, String>,
    ) -> Result<(), String> {
        let sends = if self.body_alone() { Sends::Body } else { Sends::Parts(Carries::NOTHING) };
        self.consume_with(subject, sends, None, &|data, _, trace| handler(data, trace).map_err(Failed::Again))
    }

    /// The same loop for a sink that has a place for some of what a message
    /// carries beside its body (ADR-0042, ADR-0043): `handler` gets the parts
    /// of the key, headers, time and id the message came with that `sends`
    /// says the sink sends ([`Ctx::sends`]). A part a flow set that the sink
    /// does not send is named on its hop, never dropped in silence; with
    /// [`Sends::Body`] (`OPTIONS = "body"`) the sink sends the body alone,
    /// knowingly, and nothing is named. A [`Failed::Lasting`] failure is a
    /// dead letter at once.
    pub fn consume_carrying(
        &self,
        subject: &str,
        sends: Sends,
        handler: impl Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, None, &handler)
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
        self.consume_with(subject, sends, Some(&leaves_out), &handler)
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

    /// The loop itself, compiled once for every sink: a closure per driver
    /// would compile it again for each (see the note in `bus`).
    fn consume_with(
        &self,
        subject: &str,
        sends: Sends,
        leaves_out: Option<&LeavesOut>,
        handler: &Handler,
    ) -> Result<(), String> {
        let ctx = self;
        let mut said = Said::default();
        let (js, durable, sub) = ctx.pull(subject)?;
        loop {
            if !ctx.alive() {
                return Ok(());
            }
            for msg in sub.round()? {
                if !ctx.alive() {
                    // stopped mid-batch: leave the message un-acked, it redelivers
                    return Ok(());
                }
                // the replay of another unit's dead letter (ADR-0015 Amendment C)
                if msg.replay_elsewhere(&ctx.name) {
                    let _ = msg.ack();
                    continue;
                }
                let taken = ctx.take(msg, subject, sends, leaves_out, &mut said);
                let t0 = Instant::now();
                let start_nanos = now_nanos();
                let outcome = handler(&taken.msg.data, &taken.envelope, &taken.carried);
                ctx.settle(&js, &durable, subject, taken, outcome, t0.elapsed(), start_nanos);
            }
        }
    }

    /// The sink loop for a sink that delivers its messages in batches
    /// (kafka-out, ADR-0044 point 3): a durable pull consumer on `subject`
    /// that instances share, as [`Ctx::consume_carrying`] runs. A batch is
    /// the messages of one round, and of the rounds after it while the bus
    /// has more at hand, up to `most` messages, or until their payloads
    /// reach `most_bytes`. `deliver` gets them in order, with what the sink
    /// sends of what each carried and the trace context to hand on, and
    /// says what became of each, in order ([`Settled`]); each is then
    /// settled as [`Ctx::consume_carrying`] settles one: a hop, and an ack,
    /// a nak, or a dead letter. No more messages are taken meanwhile.
    ///
    /// From the first message taken until the batch is settled, a thread
    /// tells the bus every third of the ack wait that its messages are in
    /// progress, so that a delivery that holds (the system is down) keeps
    /// them, and no other instance is given them. A message `deliver` did
    /// not get done, when the unit stops or fails, is given back to the bus
    /// at once ([`Settled::Left`]), to come before the messages after it.
    /// An error beside the outcomes fails the unit once they are settled.
    pub fn consume_batches(
        &self,
        subject: &str,
        sends: Sends,
        most: usize,
        most_bytes: usize,
        deliver: impl FnMut(&[Taken]) -> (Vec<Settled>, Result<(), String>),
    ) -> Result<(), String> {
        let (js, durable, sub) = self.pull(subject)?;
        // the first round waits for a message, as every sink's does; the
        // rounds after it take what the bus has at hand
        let rounds = |first: bool, want: usize| if first { sub.round_of(want) } else { sub.round_within(want, MORE_WITHIN) };
        self.batches(subject, sends, most, most_bytes, &js, &durable, rounds, deliver)
    }

    /// The loop of [`Ctx::consume_batches`], on the rounds `rounds` gives:
    /// the pull's, or a test's. A round that fails once messages are in hand
    /// ends the batch: they are delivered and settled, then the unit fails.
    /// Left unsettled, they would come back after their ack wait, behind
    /// newer messages; a nak would go out on the connection that failed.
    #[allow(clippy::too_many_arguments)]
    fn batches<R: IntoIterator<Item = bus::Message>>(
        &self,
        subject: &str,
        sends: Sends,
        most: usize,
        most_bytes: usize,
        js: &bus::JetStream,
        durable: &str,
        mut rounds: impl FnMut(bool, usize) -> Result<R, String>,
        mut deliver: impl FnMut(&[Taken]) -> (Vec<Settled>, Result<(), String>),
    ) -> Result<(), String> {
        let ctx = self;
        let most = most.max(1);
        let mut said = Said::default();
        let in_hand = InHand::start();
        loop {
            if !ctx.alive() {
                return Ok(());
            }
            let mut batch: Vec<Pending> = Vec::new();
            let mut bytes = 0usize;
            let mut first = true;
            let mut round_failed = None;
            loop {
                let want = (most - batch.len()).min(bus::PULL_BATCH);
                let round = match rounds(first, want) {
                    Ok(round) => round,
                    Err(e) if batch.is_empty() => return Err(e),
                    Err(e) => {
                        round_failed = Some(e);
                        break;
                    }
                };
                first = false;
                let mut got = 0;
                for msg in round {
                    got += 1;
                    if msg.replay_elsewhere(&ctx.name) {
                        let _ = msg.ack();
                        continue;
                    }
                    in_hand.keep(msg.keeper());
                    bytes += msg.data.len();
                    batch.push(ctx.take(msg, subject, sends, None, &mut said));
                }
                if got < want || batch.len() >= most || bytes >= most_bytes || !ctx.alive() {
                    break;
                }
            }
            if batch.is_empty() {
                continue;
            }
            if !ctx.alive() {
                in_hand.clear();
                for pending in &batch {
                    let _ = pending.msg.nak();
                }
                return Ok(());
            }
            let values: Vec<Vec<(String, String)>> = batch.iter().map(|p| p.msg.header_values(&p.envelope)).collect();
            let taken: Vec<Taken> = batch
                .iter()
                .zip(&values)
                .map(|(p, headers)| Taken { data: &p.msg.data, envelope: &p.envelope, headers, trace: &p.carried })
                .collect();
            let t0 = Instant::now();
            let start_nanos = now_nanos();
            let (settled, then) = deliver(&taken);
            drop(taken);
            let latency = t0.elapsed();
            // no message is kept in progress past here: each is settled next
            in_hand.clear();
            let mut settled = settled.into_iter();
            for pending in batch {
                match settled.next() {
                    Some(Settled::Sent(answer)) => ctx.settle(js, durable, subject, pending, Ok(answer), latency, start_nanos),
                    Some(Settled::Failed(failed)) => ctx.settle(js, durable, subject, pending, Err(failed), latency, start_nanos),
                    Some(Settled::Left) | None => {
                        let _ = pending.msg.nak();
                    }
                }
            }
            then?;
            if let Some(e) = round_failed {
                return Err(e);
            }
        }
    }

    /// The durable pull consumer of a sink on `subject`, made if it is not
    /// there: the bus, the durable's name, and the consumer.
    fn pull(&self, subject: &str) -> Result<(bus::JetStream, String, bus::Puller), String> {
        let js = self.jetstream()?;
        let durable = self.name.replace([':', '.', '-'], "_");
        let filter = [subject.to_string()];
        let _ = js.create_pull_consumer(&self.stream, &durable, &filter, ack_wait(), None);
        let sub = js.pull_durable(&self.stream, &durable, Some(subject))?;
        eprintln!("[{}] consuming {subject}", self.name);
        Ok((js, durable, sub))
    }

    /// A message taken from the bus, ready for its handler: its hop begun,
    /// and what the sink sends of what it carried.
    fn take(&self, msg: bus::Message, subject: &str, sends: Sends, leaves_out: Option<&LeavesOut>, said: &mut Said) -> Pending {
        let hop = trace::Hop::begin(trace::of(&msg));
        let carried = hop.context();
        let preview = trace_preview(&msg.data);
        // what the message came with, which its dead letter keeps
        let kept = msg.envelope();
        let (mut envelope, parts_not_sent) = match sends {
            Sends::Body => (Envelope::default(), Vec::new()),
            // what a flow set that this sink has no place for
            Sends::Parts(parts) => (kept.sent_by(parts), kept.not_carried(parts)),
        };
        if !parts_not_sent.is_empty() && !said.not_sent {
            said.not_sent = true;
            eprintln!("[{}] {}", self.name, not_sent_line(&parts_not_sent, subject));
        }
        let mut not_sent: Vec<String> = parts_not_sent.iter().map(|part| part.to_string()).collect();
        if let Some(leaves_out) = leaves_out {
            envelope.headers.retain(|(name, _)| {
                let Some(why) = leaves_out(name) else { return true };
                if said.left_out.len() < 64 && said.left_out.insert(name.to_ascii_lowercase()) {
                    eprintln!("[{}] the header {name} of the messages on {subject} is not sent: {why} (said once a header)", self.name);
                }
                not_sent.push(format!("header {name}"));
                false
            });
        }
        Pending { msg, hop, carried, preview, kept, envelope, not_sent }
    }

    /// What became of one message: its hop recorded, then an ack, or a nak,
    /// or past `MAX_DELIVERIES` (at once for a lasting failure) a dead letter
    /// and an ack.
    #[allow(clippy::too_many_arguments)]
    fn settle(
        &self,
        js: &bus::JetStream,
        durable: &str,
        subject: &str,
        pending: Pending,
        outcome: Result<Option<String>, Failed>,
        latency: std::time::Duration,
        start_nanos: u128,
    ) {
        let ctx = self;
        let Pending { msg, hop, carried, preview, kept, not_sent, .. } = pending;
        // The span of one delivery: kind CLIENT, as the runtime is the client of
        // the system the sink delivers to.
        let sink_span = |not_sent: &[String]| {
            let mut span = Span::hop(&hop, Kind::Client, &ctx.name, start_nanos).messaging("process", &msg.subject);
            if !not_sent.is_empty() {
                span = span.attr("vejas.not_sent", not_sent.join(","));
            }
            if let Some(d) = msg.delivery() {
                span = span
                    .attr("messaging.message.id", d.stream_seq.to_string())
                    .attr("vejas.delivery.attempt", d.delivered);
                if let Some(died) = d.replay_of {
                    span = span.attr("vejas.replay_of", died.to_string());
                }
            }
            span
        };
        match outcome {
            Ok(response) => {
                let span = ctx.host.wants(hop.sampled, false).then(|| sink_span(&not_sent));
                ctx.host.hop(HopEvent {
                    unit: &ctx.name,
                    subject,
                    trace: Some(&hop),
                    preview,
                    summary: response.as_deref().and_then(|r| summarize(r.as_bytes())),
                    span,
                    input: Some(&msg.data),
                    answer: response.as_deref(),
                    latency: Some(latency),
                    delivery: msg.delivery(),
                    envelope: Some(&kept),
                    not_sent: not_sent.clone(),
                    ..HopEvent::default()
                });
                let _ = msg.ack();
            }
            Err(failed) => {
                // poison guard: give up after MAX_DELIVERIES attempts,
                // or at once when no delivery could change it
                let delivery = msg.delivery();
                let delivered = delivery.as_ref().map(|i| i.delivered).unwrap_or(1);
                let (e, lasting) = match failed {
                    Failed::Again(e) => (e, false),
                    Failed::Lasting(e) => (e, true),
                };
                // Poison: park it in the DLQ, then ack — publish before ack
                // so it is never lost (ADR-0015). On DLQ failure, nak.
                let parked = (lasting || delivered >= MAX_DELIVERIES)
                    .then(|| to_dlq(js, &ctx.name, subject, delivered, &e, &msg.data, "", Some(&carried), delivery.as_ref().map(bus::Delivery::message), durable, &kept));
                let (ring_error, dead_lettered) = match &parked {
                    Some(Ok(())) if lasting => {
                        eprintln!("[{}] {e} -> DLQ at once: no delivery could change it", ctx.name);
                        (format!("{e} — dead-lettered at once: no delivery could change it"), true)
                    }
                    Some(Ok(())) => {
                        eprintln!("[{}] {e} -> DLQ after {delivered} deliveries", ctx.name);
                        (format!("{e} — dead-lettered after {delivered} deliveries"), true)
                    }
                    Some(Err(de)) => {
                        eprintln!("[{}] {e} -> DLQ publish failed ({de}); nak", ctx.name);
                        (format!("{e} — DLQ publish failed: {de}"), false)
                    }
                    None => {
                        eprintln!("[{}] {e} -> nak", ctx.name);
                        (e.clone(), false)
                    }
                };
                let span = ctx.host.observing().then(|| {
                    let span = sink_span(&not_sent);
                    let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
                    span.failed(e)
                });
                ctx.host.hop(HopEvent {
                    unit: &ctx.name,
                    subject,
                    trace: Some(&hop),
                    error: Some(ring_error),
                    preview,
                    span,
                    input: Some(&msg.data),
                    latency: Some(latency),
                    dead_lettered,
                    delivery,
                    envelope: Some(&kept),
                    not_sent,
                    ..HopEvent::default()
                });
                if dead_lettered {
                    let _ = msg.ack();
                } else {
                    let _ = msg.nak();
                }
            }
        }
    }
}

/// How long a round that fills a batch waits for more once the first round
/// came back full.
const MORE_WITHIN: std::time::Duration = std::time::Duration::from_millis(5);

/// One message of a batch, as a batching sink gets it ([`Ctx::consume_batches`]).
pub struct Taken<'a> {
    /// Its payload.
    pub data: &'a [u8],
    /// What the sink sends of what it carried beside its payload.
    pub envelope: &'a Envelope,
    /// The envelope's headers one value at a time, in the order they came:
    /// a name set twice is two entries, where `envelope.headers` joins them
    /// for a flow ([`bus::Message::header_values`]).
    pub headers: &'a [(String, String)],
    /// The trace context to hand on to the system it goes to (ADR-0034).
    pub trace: &'a trace::Context,
}

/// What became of one message of a batch ([`Ctx::consume_batches`]).
#[derive(Debug, PartialEq, Eq)]
pub enum Settled {
    /// Delivered: what the system answered, if anything, for its hop.
    Sent(Option<String>),
    /// Not delivered: tried again, or a dead letter, as [`Failed`] says.
    Failed(Failed),
    /// Not done when the unit stopped or failed: given back to the bus at
    /// once, with no hop, to come again before the messages after it.
    Left,
}

/// A message taken from the bus and not settled yet.
struct Pending {
    msg: bus::Message,
    hop: trace::Hop,
    carried: trace::Context,
    preview: String,
    kept: Envelope,
    envelope: Envelope,
    not_sent: Vec<String>,
}

/// What a sink's log said once: the parts a flow set that it does not send,
/// and the first 64 header names it leaves out.
#[derive(Default)]
struct Said {
    not_sent: bool,
    left_out: HashSet<String>,
}

/// The messages of a batch in hand, kept in progress by a thread of their
/// own every third of the ack wait, from the first one taken until the batch
/// is settled ([`Ctx::consume_batches`]).
struct InHand {
    kept: Arc<Mutex<Kept>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Kept {
    keepers: Vec<bus::Keeper>,
    /// When the bus was last told, or the first message taken.
    last: Option<Instant>,
}

impl InHand {
    fn start() -> InHand {
        let wait = ack_wait();
        // zero is the server's default, 30 s
        let wait = if wait.is_zero() { std::time::Duration::from_secs(30) } else { wait };
        let every = (wait / 3).max(std::time::Duration::from_millis(200));
        let kept: Arc<Mutex<Kept>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (kept, stop) = (kept.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    {
                        // told under the lock: once `clear` returns, no
                        // message of the batch is told in progress again
                        let mut kept = kept.lock().unwrap();
                        if kept.last.is_some_and(|at| at.elapsed() >= every) {
                            for keeper in &kept.keepers {
                                let _ = keeper.in_progress();
                            }
                            kept.last = Some(Instant::now());
                        }
                    }
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
            })
        };
        InHand { kept, stop, thread: Some(thread) }
    }

    /// Keep this message in progress until the batch is cleared.
    fn keep(&self, keeper: bus::Keeper) {
        let mut kept = self.kept.lock().unwrap();
        kept.keepers.push(keeper);
        kept.last.get_or_insert_with(Instant::now);
    }

    /// The batch is settled, or given back: no message of it is kept now.
    fn clear(&self) {
        let mut kept = self.kept.lock().unwrap();
        kept.keepers.clear();
        kept.last = None;
    }
}

impl Drop for InHand {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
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
        "{named} of the messages on {subject} {verb} not sent: this sink does not send {them} as its manifest stands (its OPTIONS names what it sends; OPTIONS = \"body\" sends the body alone, knowingly)"
    )
}

/// The batching loop against a real server: each test starts a `nats-server`
/// of its own. Excluded from CI's plain run like every test that needs one;
/// the connector-crate job runs them: `cargo test sink::live -- --ignored`.
#[cfg(test)]
mod live {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use super::{Failed, Settled};
    use crate::bus::live::Server;
    use crate::envelope::{Carries, Sends};
    use crate::hop::{HopEvent, Host};
    use crate::{Config, Ctx};

    /// What the hops said: each message's payload and its error, if any.
    #[derive(Default)]
    struct Hops(Mutex<Vec<(String, Option<String>)>>);

    /// The live tests, one at a time: one sets the environment the others read.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

    // A round that fails once messages are in hand ends the batch: they are
    // delivered and settled, then the unit fails. Left unsettled, they would
    // come back after their ack wait, behind newer messages.
    #[test]
    #[ignore]
    fn a_round_that_fails_mid_batch_settles_what_is_in_hand() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let server = Server::start();
        let hops = Arc::new(Hops::default());
        let ctx = Ctx {
            name: "connector:round_t".into(),
            nats_url: server.url(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config: Config::default(),
            running: Arc::new(AtomicBool::new(true)),
            host: hops.clone(),
        };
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
            |taken| {
                delivered.push(taken.len());
                (taken.iter().map(|_| Settled::Sent(None)).collect(), Ok(()))
            },
        );
        assert_eq!(ended, Err(why.clone()));
        let full = crate::bus::PULL_BATCH;
        assert_eq!(delivered, [full], "the first round, in hand, is delivered");
        assert_eq!(hops.0.lock().unwrap().len(), full, "and settled");
        let info = js.consumer_info("VEJAS", "connector_round_t").unwrap();
        assert_eq!((info["num_ack_pending"].as_u64(), info["num_pending"].as_u64()), (Some(0), Some(70 - full as u64)), "{info}");
    }

    impl Host for Hops {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            let payload = String::from_utf8_lossy(hop.input.unwrap_or_default()).into_owned();
            self.0.lock().unwrap().push((payload, hop.error));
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
        let ctx = Arc::new(Ctx {
            name: "connector:batch_t".into(),
            nats_url: server.url(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config: Config::default(),
            running: running.clone(),
            host: hops.clone(),
        });
        let js = ctx.jetstream().unwrap();
        for n in 0..10 {
            js.publish("vx.t.in", n.to_string()).unwrap();
        }
        let payloads = |taken: &[super::Taken]| -> Vec<String> { taken.iter().map(|t| String::from_utf8_lossy(t.data).into_owned()).collect() };
        // the first run: two sent, two left, and the unit fails
        let mut first = Vec::new();
        let failed = ctx.consume_batches("vx.t.in", Sends::Parts(Carries::ALL), 4, 1 << 20, |taken| {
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
            again.consume_batches("vx.t.in", Sends::Parts(Carries::ALL), 4, 1 << 20, |taken| {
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
        running.store(false, std::sync::atomic::Ordering::SeqCst);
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
        assert_eq!(js.stream_state(crate::dlq::DLQ_STREAM).unwrap().messages, 1);
        let info = js.consumer_info("VEJAS", "connector_batch_t").unwrap();
        assert_eq!((info["num_ack_pending"].as_u64(), info["num_pending"].as_u64()), (Some(0), Some(0)), "{info}");
        // twelve deliveries: the batch held three ack waits was delivered
        // once, and only the two left were delivered again
        assert_eq!(info["delivered"]["consumer_seq"].as_u64(), Some(12), "{info}");
    }
}

#[cfg(test)]
mod tests {
    use super::not_sent_line;

    #[test]
    fn one_part_is_not_sent_and_two_are() {
        assert_eq!(
            not_sent_line(&["key"], "vx.a"),
            "the key of the messages on vx.a is not sent: this sink does not send it as its manifest stands (its OPTIONS names what it sends; OPTIONS = \"body\" sends the body alone, knowingly)"
        );
        assert!(not_sent_line(&["key", "time"], "vx.a").starts_with("the key and the time of the messages on vx.a are not sent"));
        assert!(not_sent_line(&["key", "headers", "time"], "vx.a").starts_with("the key, the headers and the time of"));
    }
}
