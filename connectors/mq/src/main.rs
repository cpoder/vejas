//! Vejas IBM MQ connector (ADR-0023) — a first-class bus citizen.
//!
//! Not an exec-bridge (ADR-0022's kcat shape) and not an exec-stdout child (the
//! SAP/Salesforce shape): a destructive `MQGET` under syncpoint may only `MQCMIT`
//! *after* the bus publish is confirmed, and a stdout-only child cannot know the
//! bus confirmed. So this process owns BOTH sides — the MQ transaction and its own
//! NATS client — and the commit ordering lives in one place:
//!
//!   source (MQ→bus): MQGET syncpoint → NATS publish (await pub-ack) → MQCMIT
//!                     (crash before MQCMIT → message re-got; MQBACK on any error)
//!   sink   (bus→MQ): NATS durable pull → MQPUT syncpoint → MQCMIT → ack NATS
//!                     (crash between MQCMIT and ack → bus redelivers → dup MQPUT;
//!                      carry an idempotency key in CorrelId so downstream dedups)
//!
//! The MQI itself is hand-declared FFI, dlopen'd at runtime (see mqi.rs). The
//! transactional invariants above are exercised in tests against an in-memory fake
//! broker with fault injection; real-queue-manager certification is the declared
//! CI exception (ADR-0023, like SAP/ADR-0017).

// The bus, from the connector crate (ADR-0038): one sync API over `async-nats`
// on one small tokio runtime, and no NATS type anywhere else (ADR-0035).
use vejas_connector::{bus, lease, names, Envelope};
mod mqi;

use mqi::{Broker, Got, MqMessage, MqiQueue};
use serde_json::{json, Value};
use std::os::raw::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn on_signal(_: c_int) {
    STOP.store(true, Ordering::SeqCst); // atomic store is async-signal-safe
}
/// A reload asked (SIGHUP): a source that holds takes messages again.
static RELOAD: AtomicBool = AtomicBool::new(false);
extern "C" fn on_reload(_: c_int) {
    RELOAD.store(true, Ordering::SeqCst);
}
extern "C" {
    fn signal(signum: c_int, handler: extern "C" fn(c_int)) -> usize;
}
fn install_signals(source: bool) {
    unsafe {
        signal(2, on_signal); // SIGINT
        signal(15, on_signal); // SIGTERM
        if source {
            signal(1, on_reload); // SIGHUP
        }
    }
}
fn alive() -> bool {
    !STOP.load(Ordering::SeqCst)
}
/// Whether a reload was asked since the last look.
fn reloaded() -> bool {
    RELOAD.swap(false, Ordering::SeqCst)
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}
fn env_or(key: &str, default: &str) -> String {
    env(key).unwrap_or_else(|| default.to_string())
}

struct Config {
    mode: String,
    qmgr: String,
    queue: String,
    nats_url: String,
    subject: String,
    durable: String,
    wait: Duration,
    dedup_field: Option<String>,
    competing: bool,
}

fn load_config() -> Result<Config, String> {
    let mode = env("VEJAS_MQ_MODE").ok_or("VEJAS_MQ_MODE must be source or sink")?;
    if mode != "source" && mode != "sink" {
        return Err(format!("VEJAS_MQ_MODE={mode} — must be source or sink"));
    }
    let queue = env("VEJAS_MQ_QUEUE").ok_or("VEJAS_MQ_QUEUE required")?;
    let subject = env("VEJAS_MQ_SUBJECT")
        .or_else(|| env("VEJAS_SUBJECT"))
        .ok_or("VEJAS_MQ_SUBJECT required (the bus subject to publish to / consume)")?;
    let check = if mode == "sink" { vejas_connector::subject::reads } else { vejas_connector::subject::own };
    check(vejas_connector::subject::root(), &subject).map_err(|e| format!("VEJAS_MQ_SUBJECT {e}"))?;
    Ok(Config {
        mode,
        qmgr: env_or("VEJAS_MQ_QMGR", ""),
        queue,
        nats_url: env_or("NATS_URL", "127.0.0.1:4222"),
        subject,
        durable: env_or("VEJAS_MQ_DURABLE", "vejas_mq"),
        wait: Duration::from_secs(
            env("VEJAS_MQ_WAIT_SECS").and_then(|s| s.parse().ok()).unwrap_or(3),
        ),
        dedup_field: env("VEJAS_MQ_DEDUP_FIELD"),
        competing: matches!(env("VEJAS_MQ_COMPETING").as_deref(), Some("1") | Some("true")),
    })
}

// ───────────────────────── source: MQ → bus ─────────────────────────
/// The buffer a source reads a message into at first, within the largest
/// message the bus takes. A longer message is read again with a buffer of its
/// length.
const FIRST_ROOM: usize = 4 * 1024 * 1024;

/// How often a source that holds looks for a reload or a stop.
const HOLD_LOOK: Duration = Duration::from_millis(200);

/// What a source is set to do.
struct Source {
    queue: String,
    subject: String,
    /// Its name in the events it publishes: `connector:` and its subject, as
    /// an AMQP source is named.
    unit: String,
    /// Where it says that it holds: `<root>.flow.events`.
    events: String,
    /// MQGET wait per poll round.
    wait: Duration,
    /// The buffer of its first read ([`FIRST_ROOM`]).
    room: usize,
}

/// What a source needs of the bus.
trait SourceBus {
    /// The largest body the bus takes, as the server said it when the
    /// connection was made.
    fn max_payload(&self) -> usize;
    /// Store `body` on `subject`: Ok once the stream stored it. A refusal says
    /// whether a later try may store it.
    fn store(&self, subject: &str, body: &[u8]) -> Result<(), bus::Refusal>;
    /// Publish an event the bridge wrote itself.
    fn announce(&self, subject: &str, event: &Value) -> Result<(), String>;
    /// Connect to the bus again, and read what the server takes from now on.
    fn renew(&self) -> Result<(), String>;
}

/// The bus a source publishes to. A server says the largest message it
/// takes when a connection is made, and that connection keeps the figure:
/// a reload of the source while it holds connects again
/// ([`SourceBus::renew`]), so that a limit raised since is read.
struct SourceConn {
    url: String,
    js: std::cell::RefCell<bus::JetStream>,
}

impl SourceConn {
    fn on(url: &str, js: &bus::JetStream) -> SourceConn {
        SourceConn { url: url.to_string(), js: std::cell::RefCell::new(js.clone()) }
    }
}

impl SourceBus for SourceConn {
    fn max_payload(&self) -> usize {
        self.js.borrow().max_payload()
    }
    fn store(&self, subject: &str, body: &[u8]) -> Result<(), bus::Refusal> {
        self.js.borrow().publish_carrying(subject, body, &Envelope::default()).map(|_| ())
    }
    fn announce(&self, subject: &str, event: &Value) -> Result<(), String> {
        self.js.borrow().publish(subject, serde_json::to_vec(event).unwrap_or_default()).map(|_| ())
    }
    fn renew(&self) -> Result<(), String> {
        // a connection of its own: the one the process shares keeps what the
        // server said when it was made
        let js = bus::connect_own(&self.url)?.jetstream();
        *self.js.borrow_mut() = js;
        Ok(())
    }
}

/// Get under syncpoint, publish to the bus awaiting the JetStream pub-ack, then —
/// and only then — MQCMIT. Any failure before the commit is an MQBACK, so the
/// message stays on the queue and is re-got: at-least-once, no loss. The broker is
/// the durable cursor (no offset KV — contrast Kafka/ADR-0022).
///
/// Each message is published whole. One longer than the buffer stays on the
/// queue and is read again with a buffer of its length, up to the largest
/// message the bus takes. One the bus can never take holds the source
/// ([`hold`]).
fn run_source(
    broker: &mut dyn Broker,
    bus: &dyn SourceBus,
    source: &Source,
    alive: impl Fn() -> bool,
    reloaded: impl Fn() -> bool,
    pause: &mut dyn FnMut(Duration),
) -> Result<(), String> {
    eprintln!("[vejas-mq] source: MQ → {} (get→publish→commit)", source.subject);
    let mut fails: u32 = 0;
    let mut room = source.room.min(bus.max_payload());
    while alive() {
        let got = broker
            .get_syncpoint(source.wait, room)
            .map_err(|e| format!("get: {e}"))?;
        let msg = match got {
            Got::Nothing => continue, // idle: no message within the wait
            Got::Message(msg) => msg,
            Got::Larger(len) => {
                let max = bus.max_payload();
                if len <= max {
                    // it stayed on the queue: the next get has room for it
                    room = len;
                } else {
                    let why = format!("the next message on the queue is {len} bytes, and the bus takes {max} at most");
                    hold(bus, source, &why, len, &alive, &reloaded, pause);
                }
                continue;
            }
        };
        match bus.store(&source.subject, &msg.body) {
            Ok(()) => {
                // JetStream pub-ack received (message is durable on the bus) →
                // safe to remove it from MQ.
                broker.commit().map_err(|e| format!("commit after publish: {e}"))?;
                fails = 0;
            }
            Err(refused) if refused.lasting => {
                // the bus never takes it: it goes back to the queue
                broker.backout().map_err(|e| format!("backout: {e}"))?;
                let len = msg.body.len();
                let why = format!("the bus refuses the next message on the queue, {len} bytes, for good: {refused}");
                hold(bus, source, &why, len, &alive, &reloaded, pause);
            }
            Err(e) => {
                // bus not confirmed → leave the message on the queue.
                eprintln!("[vejas-mq] publish failed ({e}); MQBACK, will re-get");
                broker.backout().map_err(|e| format!("backout: {e}"))?;
                // Progressive backoff: without it, a bus outage spins get→publish-
                // fail→MQBACK at ~600/s, hammering the queue manager. Back off 100ms
                // doubling to 5s, reset on the next success. Sleep in short ticks so
                // a stop is still noticed promptly.
                fails = fails.saturating_add(1);
                let backoff_ms = (50u64 << fails.min(7)).min(5000);
                let mut slept = 0u64;
                while slept < backoff_ms && alive() {
                    std::thread::sleep(Duration::from_millis(50));
                    slept += 50;
                }
            }
        }
    }
    Ok(())
}

/// Hold the source on a message the bus never takes: it stays on the queue,
/// and the source takes no more messages until a reload (SIGHUP) or a stop.
/// The hold says why once in the log, and in a `held` event on
/// `<root>.flow.events`, as a flow that holds does (ADR-0040); it ends with
/// a `resumed` event on a reload, after which the source connects to the bus
/// again and gets again, or a `stopped` one.
fn hold(
    bus: &dyn SourceBus,
    source: &Source,
    why: &str,
    bytes: usize,
    alive: &dyn Fn() -> bool,
    reloaded: &dyn Fn() -> bool,
    pause: &mut dyn FnMut(Duration),
) {
    // a reload asked before the hold does not end it; one asked once the
    // log says it holds does
    reloaded();
    let since = vejas_connector::clock::epoch_secs();
    eprintln!(
        "[vejas-mq] the source of {} holds: {why}. The message stays on the queue, and the source takes no more \
         messages until a reload (SIGHUP)",
        source.queue
    );
    announce(bus, source, "held", since, Some((why, bytes)));
    loop {
        if !alive() {
            announce(bus, source, "stopped", since, None);
            return;
        }
        if reloaded() {
            // what the server takes is read again before the next get: a
            // limit raised since the hold began lets the message through
            if let Err(e) = bus.renew() {
                eprintln!(
                    "[vejas-mq] the source of {} cannot connect to the bus again ({e}): it tries on the connection it has",
                    source.queue
                );
            }
            eprintln!(
                "[vejas-mq] the source of {} takes messages again on a reload; the bus takes {} bytes at most",
                source.queue,
                bus.max_payload()
            );
            announce(bus, source, "resumed", since, None);
            return;
        }
        pause(HOLD_LOOK);
    }
}

/// A transition of a source's hold on `<root>.flow.events`, with the fields a
/// flow's hold event has (ADR-0040): no system is down, so `service` is null,
/// and `reason` says why it holds. It holds what the bridge wrote itself,
/// never the message.
fn announce(bus: &dyn SourceBus, source: &Source, transition: &str, since: u64, why: Option<(&str, usize)>) {
    let now = vejas_connector::clock::epoch_secs();
    let mut event = json!({
        "transition": transition, "ts": now, "unit": source.unit, "service": Value::Null,
        "subject": source.subject, "queue": source.queue, "since": since,
        "held_secs": now.saturating_sub(since), "probes": 0, "status": Value::Null,
    });
    if let Some((why, bytes)) = why {
        event["reason"] = why.into();
        event["bytes"] = bytes.into();
    }
    if let Err(e) = bus.announce(&source.events, &event) {
        eprintln!("[vejas-mq] {}: {transition} event not published: {e}", source.unit);
    }
}

// ───────────────────────── sink: bus → MQ ─────────────────────────
/// Durable pull → MQPUT under syncpoint → MQCMIT → ack the NATS message
/// (side-effect-before-ack, SUBJECTS.md rule 3). A crash between MQCMIT and the ack
/// redelivers the bus message → a duplicate MQPUT; carrying an idempotency key in
/// CorrelId (VEJAS_MQ_DEDUP_FIELD) lets a downstream consumer dedup.
fn run_sink(
    broker: &mut dyn Broker,
    sub: &bus::Puller,
    dedup_field: Option<&str>,
    alive: impl Fn() -> bool,
) -> Result<(), String> {
    eprintln!("[vejas-mq] sink: bus → MQ (put→commit→ack)");
    // This bridge puts the body alone, as before ADR-0042: message properties
    // take a version 3 put and a message handle, which it does not declare yet.
    // A part it does not send is said once, never dropped in silence
    // (ADR-0043, point 3).
    let mut said: Vec<&'static str> = Vec::new();
    while alive() {
        // One bounded round as a continuous long-poll: messages the instant they
        // arrive, else the pull is held server-side for the window and comes back
        // empty (no client sleep, no coverage gap, the shape the runtime uses).
        for m in sub.round()? {
            if !alive() {
                return Ok(()); // stopped mid-batch: leave un-acked, it redelivers
            }
            // a dead letter's replay is for the unit the letter died in, never
            // this bridge, which writes none (ADR-0015 Amendment C)
            if m.replay_for().is_some() {
                let _ = m.ack();
                continue;
            }
            for part in m.envelope().not_carried(vejas_connector::envelope::Carries::NOTHING) {
                if !said.contains(&part) {
                    said.push(part);
                    eprintln!(
                        "[vejas-mq] the {part} of the messages on the bus is not put on MQ: this bridge puts the body alone (said once per part)"
                    );
                }
            }
            let correlid = dedup_field
                .and_then(|f| dedup_key(&m.data, f))
                .map(|k| mqi::correlid_from_key(&k))
                .unwrap_or_default();
            let out = MqMessage { body: m.data.to_vec(), correlid };
            match broker.put_syncpoint(&out) {
                Ok(()) => match broker.commit() {
                    Ok(()) => {
                        let _ = m.ack(); // committed to MQ → safe to ack the bus
                    }
                    Err(e) => {
                        eprintln!("[vejas-mq] MQCMIT failed ({e}); not acking, will redeliver");
                        let _ = broker.backout();
                    }
                },
                Err(e) => {
                    eprintln!("[vejas-mq] MQPUT failed ({e}); MQBACK, not acking");
                    let _ = broker.backout();
                }
            }
        }
    }
    Ok(())
}

/// Pull a stringified idempotency key out of the JSON body at a top-level field.
fn dedup_key(body: &[u8], field: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    match v.get(field)? {
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// The key of a source's lease, and the one 0.8.0 held for its queue.
fn lease_keys(queue: &str, unit: &str, qmgr: &str) -> (String, String) {
    (lease::bridge_key("mq", queue, unit, qmgr), lease::queue_key("mq", queue))
}

/// The source. Singleton by default (ADR-0023, "because order"): it takes the
/// lease, so that one instance gets, and a lost lease closes the queue and
/// stands by again; the process stays up. COMPETING skips the lease. With no
/// bucket and no cluster declared it runs unleased; in a cluster
/// (`VEJAS_CLUSTER=1`) it never does, and stands by until the bucket opens.
fn source(cfg: &Config, js: &bus::JetStream) -> Result<(), String> {
    let open = || MqiQueue::open(&cfg.qmgr, &cfg.queue, false);
    let settings = Source {
        queue: cfg.queue.clone(),
        subject: cfg.subject.clone(),
        unit: format!("connector:{}", cfg.subject),
        events: format!("{}.flow.events", names::here().root),
        wait: cfg.wait,
        room: FIRST_ROOM,
    };
    let conn = SourceConn::on(&cfg.nats_url, js);
    let run = |q: &mut MqiQueue, alive: &dyn Fn() -> bool| {
        run_source(q, &conn, &settings, alive, reloaded, &mut |pause| std::thread::sleep(pause))
    };
    if cfg.competing {
        return open().and_then(|mut q| run(&mut q, &alive));
    }
    let (key, former) = lease_keys(&cfg.queue, &settings.unit, &cfg.qmgr);
    loop {
        let held = match lease::stand_by_after(js, &key, &former, "vejas-mq", alive) {
            Some(lease::Singleton::Leased(held)) => Some(held),
            Some(lease::Singleton::Unleased) => None,
            None => {
                eprintln!("[vejas-mq] stopped before acquiring the lease");
                return Ok(());
            }
        };
        // stop getting if the lease is lost (fenced / aged out) as well as on signal
        let source_alive = || alive() && held.as_ref().is_none_or(|l| !l.lost());
        open().and_then(|mut q| run(&mut q, &source_alive))?;
        if !alive() || held.is_none() {
            return Ok(());
        }
        // the lease was lost: the queue is closed, and the lease module said
        // so; this instance stands by again
    }
}

fn main() {
    // VEJAS_CLUSTER takes 1, true, 0 or false, as the runtime reads it. Any
    // other value refuses the start: a bridge of a cluster runs its queue
    // under the lease, and never unleased while a peer may hold it
    // (ADR-0020).
    if let Err(why) = lease::flag("VEJAS_CLUSTER") {
        eprintln!("[vejas-mq] {why}");
        std::process::exit(2);
    }
    if let Err(why) = names::here().check() {
        eprintln!("[vejas-mq] {why}");
        std::process::exit(2);
    }
    // the numbers that the kit reads, within their bounds
    if let Err(why) = vejas_connector::environment::check() {
        eprintln!("[vejas-mq] {why}");
        std::process::exit(2);
    }
    let cfg = match load_config() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[vejas-mq] config error: {e}");
            std::process::exit(2);
        }
    };
    install_signals(cfg.mode == "source");
    if cfg.mode == "source" && cfg.competing {
        eprintln!(
            "[vejas-mq] source in COMPETING mode — N getters, no ordering guarantee \
             (ADR-0023: default is singleton/ordered; you chose throughput on purpose)"
        );
    }

    let js = match bus::connect(&cfg.nats_url) {
        Ok(bus) => bus.jetstream(),
        Err(e) => {
            eprintln!("[vejas-mq] cannot connect to NATS at {}: {e}", cfg.nats_url);
            std::process::exit(1);
        }
    };

    let result = if cfg.mode == "source" {
        source(&cfg, &js)
    } else {
        // durable pull consumer, competing-safe by its own durable (SUBJECTS.md).
        // pull_durable only BINDS an existing durable — the runtime owns the
        // stream, but a standalone connector must declare the consumer first
        // (idempotent), or binding 404s. VEJAS_STREAM names the stream.
        let stream = &names::here().stream;
        let filter = [cfg.subject.clone()];
        let _ = js.create_pull_consumer(stream, &cfg.durable, &filter, Duration::ZERO, None);
        let sub = js.pull_durable(stream, &cfg.durable, Some(&cfg.subject));
        match (MqiQueue::open(&cfg.qmgr, &cfg.queue, true), sub) {
            (Ok(mut q), Ok(sub)) => run_sink(&mut q, &sub, cfg.dedup_field.as_deref(), alive),
            (Err(e), _) | (_, Err(e)) => Err(e),
        }
    };

    match result {
        Ok(()) => eprintln!("[vejas-mq] stopped cleanly"),
        Err(e) => {
            eprintln!("[vejas-mq] fatal: {e}");
            std::process::exit(1);
        }
    }
}

// ───────────────────────── tests ─────────────────────────
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;
    use std::rc::Rc;

    /// A buffer the tests' gets take every message in.
    const ROOM: usize = 1 << 20;

    /// In-memory queue with a single unit of work, modelling MQ syncpoint
    /// semantics so the loops' commit-ordering invariants can be tested without a
    /// live queue manager. `committed` is the durable queue; `in_flight` is a
    /// got-but-uncommitted message; `staged` is put-but-uncommitted. A message
    /// longer than the buffer of a get stays on the queue, as MQGET leaves it.
    #[derive(Default)]
    struct FakeBroker {
        committed: VecDeque<MqMessage>,
        in_flight: Option<MqMessage>,
        staged: Vec<MqMessage>,
        delivered: Vec<MqMessage>, // committed puts (the "downstream")
        fail_next_commit: bool,
        /// The buffer of each get, in order.
        rooms: Vec<usize>,
        /// Set once a get found the queue empty.
        drained: Rc<Cell<bool>>,
    }
    impl FakeBroker {
        fn with(msgs: &[&str]) -> Self {
            let mut b = FakeBroker::default();
            for m in msgs {
                b.committed.push_back(MqMessage { body: m.as_bytes().to_vec(), correlid: [0; 24] });
            }
            b
        }
    }
    impl Broker for FakeBroker {
        fn get_syncpoint(&mut self, _wait: Duration, room: usize) -> Result<Got, mqi::MqError> {
            if self.in_flight.is_some() {
                panic!("got a second message before committing the first");
            }
            self.rooms.push(room);
            if let Some(m) = self.committed.front().filter(|m| m.body.len() > room) {
                return Ok(Got::Larger(m.body.len()));
            }
            match self.committed.pop_front() {
                Some(m) => {
                    self.in_flight = Some(m.clone());
                    Ok(Got::Message(m))
                }
                None => {
                    self.drained.set(true);
                    Ok(Got::Nothing)
                }
            }
        }
        fn put_syncpoint(&mut self, msg: &MqMessage) -> Result<(), mqi::MqError> {
            self.staged.push(msg.clone());
            Ok(())
        }
        fn commit(&mut self) -> Result<(), mqi::MqError> {
            if self.fail_next_commit {
                self.fail_next_commit = false;
                return Err(mqi::MqError { op: "MQCMIT", comp_code: 2, reason: 2003 });
            }
            self.in_flight = None; // got message consumed for good
            self.delivered.append(&mut self.staged);
            Ok(())
        }
        fn backout(&mut self) -> Result<(), mqi::MqError> {
            if let Some(m) = self.in_flight.take() {
                self.committed.push_front(m); // got message returns to the queue
            }
            self.staged.clear();
            Ok(())
        }
    }

    /// The message a get gave, if any.
    fn message(got: Got) -> Option<MqMessage> {
        match got {
            Got::Message(m) => Some(m),
            _ => None,
        }
    }

    // The ADR's central claim: a crash after the bus publish but BEFORE MQCMIT must
    // not lose the message — it stays on the queue and is re-got.
    #[test]
    fn source_no_loss_when_crash_before_commit() {
        let mut b = FakeBroker::with(&["m1"]);
        let got = message(b.get_syncpoint(Duration::ZERO, ROOM).unwrap()).unwrap();
        assert_eq!(got.body, b"m1");
        // ...publish to the bus succeeds here... then the process dies before commit.
        // Recovery (a fresh unit of work) rolls the uncommitted get back:
        b.backout().unwrap();
        let again = message(b.get_syncpoint(Duration::ZERO, ROOM).unwrap()).unwrap();
        assert_eq!(again.body, b"m1", "message must survive a crash-before-commit");
    }

    #[test]
    fn source_consumes_only_after_commit() {
        let mut b = FakeBroker::with(&["m1"]);
        message(b.get_syncpoint(Duration::ZERO, ROOM).unwrap()).unwrap();
        b.commit().unwrap(); // bus confirmed → commit
        assert!(matches!(b.get_syncpoint(Duration::ZERO, ROOM).unwrap(), Got::Nothing), "consumed after commit");
    }

    #[test]
    fn sink_put_invisible_until_commit_and_gone_on_backout() {
        let mut b = FakeBroker::default();
        b.put_syncpoint(&MqMessage { body: b"x".to_vec(), correlid: [0; 24] }).unwrap();
        assert_eq!(b.delivered.len(), 0, "staged put must not be visible pre-commit");
        b.backout().unwrap();
        b.commit().unwrap();
        assert_eq!(b.delivered.len(), 0, "backed-out put must never appear");

        b.put_syncpoint(&MqMessage { body: b"y".to_vec(), correlid: [0; 24] }).unwrap();
        b.commit().unwrap();
        assert_eq!(b.delivered.len(), 1, "committed put is durable");
    }

    // Sink loop wiring: a failed MQCMIT must NOT ack the bus message (so it
    // redelivers) — model the ordering through the broker directly.
    #[test]
    fn sink_commit_failure_leaves_message_for_redelivery() {
        let mut b = FakeBroker::default();
        b.fail_next_commit = true;
        b.put_syncpoint(&MqMessage { body: b"z".to_vec(), correlid: [0; 24] }).unwrap();
        assert!(b.commit().is_err(), "commit fails");
        // loop would skip the ack → NATS redelivers; downstream saw nothing yet.
        assert_eq!(b.delivered.len(), 0);
    }

    // End-to-end wiring: the source loop, driven by a fake MQ queue, must land the
    // messages on the real bus (proves the publish subject + await-ack path).
    // Needs a live NATS on 127.0.0.1:4222; excluded from CI.
    // Run: cargo test source_publishes_to_bus_e2e -- --ignored --nocapture
    #[test]
    #[ignore]
    fn source_publishes_to_bus_e2e() {
        let url = std::env::var("NATS_URL").unwrap_or_else(|_| "127.0.0.1:4222".into());
        let nc = bus::connect(&url).expect("connect");
        let js = nc.jetstream();
        let pid = std::process::id();
        let stream = format!("MQPROBE_{pid}");
        let subject = format!("mqprobe.{pid}.in");
        let _ = js.delete_stream(&stream);
        js.add_stream(&bus::StreamConfig {
            name: stream.clone(),
            subjects: vec![format!("mqprobe.{pid}.>")],
            ..Default::default()
        })
        .expect("add_stream");
        // a plain subscriber to observe what lands on the bus
        let mut sub = nc.subscribe(&subject).expect("sub");

        let mut broker = FakeBroker::with(&["a1", "b2", "c3"]);
        // stop once the queue has drained (a get finds it empty) — bounded, no globals.
        let drained = broker.drained.clone();
        let alive = || !drained.get();
        let source = settings(&subject, ROOM);
        run_source(&mut broker, &SourceConn::on(&url, &js), &source, alive, || false, &mut |_| ()).expect("source");

        let mut got = Vec::new();
        while let Ok(m) = sub.next_timeout(Duration::from_millis(300)) {
            got.push(String::from_utf8_lossy(&m.data).to_string());
        }
        assert_eq!(got, vec!["a1", "b2", "c3"], "all MQ messages reached the bus, in order");
        // and the fake queue was fully consumed (each commit fired after publish)
        assert!(matches!(broker.get_syncpoint(Duration::ZERO, ROOM).unwrap(), Got::Nothing));
        let _ = js.delete_stream(&stream);
    }

    /// A bus that stores in memory, takes bodies of `max` bytes at most, and
    /// refuses for good those longer than `stream_max`, as a stream's own
    /// limit does. Its connection reads the server's limit, `server`, when it
    /// is made: at first, and at each renewal.
    struct FakeBus {
        max: Cell<usize>,
        server: Cell<usize>,
        stream_max: usize,
        renewals: Cell<usize>,
        stored: RefCell<Vec<Vec<u8>>>,
        events: RefCell<Vec<(String, Value)>>,
    }
    impl FakeBus {
        fn taking(max: usize) -> FakeBus {
            FakeBus {
                max: Cell::new(max),
                server: Cell::new(max),
                stream_max: usize::MAX,
                renewals: Cell::new(0),
                stored: RefCell::default(),
                events: RefCell::default(),
            }
        }
        fn transitions(&self) -> Vec<String> {
            self.events.borrow().iter().map(|(_, e)| e["transition"].as_str().unwrap_or("?").to_string()).collect()
        }
    }
    impl SourceBus for FakeBus {
        fn max_payload(&self) -> usize {
            self.max.get()
        }
        fn store(&self, _subject: &str, body: &[u8]) -> Result<(), bus::Refusal> {
            if body.len() > self.max.get().min(self.server.get()).min(self.stream_max) {
                return Err(bus::Refusal { error: "message size exceeds maximum allowed".into(), lasting: true });
            }
            self.stored.borrow_mut().push(body.to_vec());
            Ok(())
        }
        fn announce(&self, subject: &str, event: &Value) -> Result<(), String> {
            self.events.borrow_mut().push((subject.to_string(), event.clone()));
            Ok(())
        }
        fn renew(&self) -> Result<(), String> {
            self.renewals.set(self.renewals.get() + 1);
            self.max.set(self.server.get());
            Ok(())
        }
    }

    fn settings(subject: &str, room: usize) -> Source {
        Source {
            queue: "DEV.QUEUE.1".into(),
            subject: subject.into(),
            unit: format!("connector:{subject}"),
            events: "vx.flow.events".into(),
            wait: Duration::ZERO,
            room,
        }
    }

    fn bodies(msgs: &[Vec<u8>]) -> FakeBroker {
        let mut b = FakeBroker::default();
        for m in msgs {
            b.committed.push_back(MqMessage { body: m.clone(), correlid: [0; 24] });
        }
        b
    }

    /// A message longer than the buffer stays on the queue, and the next get
    /// reads it whole with a buffer of its length.
    #[test]
    fn a_message_longer_than_the_buffer_is_read_again_and_published_whole() {
        let long = vec![b'x'; 600];
        let mut broker = bodies(&[b"m1".to_vec(), long.clone(), b"m3".to_vec()]);
        let drained = broker.drained.clone();
        let bus = FakeBus::taking(1000);
        let source = settings("vx.mq.in", 100);
        run_source(&mut broker, &bus, &source, || !drained.get(), || false, &mut |_| ()).expect("source");
        assert_eq!(*bus.stored.borrow(), vec![b"m1".to_vec(), long, b"m3".to_vec()], "each message whole, in order");
        assert_eq!(broker.rooms[..3], [100, 100, 600], "read again with a buffer of its length");
        assert!(broker.committed.is_empty() && broker.in_flight.is_none(), "each one committed");
        assert!(bus.events.borrow().is_empty(), "no hold");
    }

    /// The first buffer is within the largest message the bus takes.
    #[test]
    fn the_first_buffer_is_within_what_the_bus_takes() {
        let mut broker = bodies(&[b"m1".to_vec()]);
        let drained = broker.drained.clone();
        let bus = FakeBus::taking(512);
        run_source(&mut broker, &bus, &settings("vx.mq.in", FIRST_ROOM), || !drained.get(), || false, &mut |_| ())
            .expect("source");
        assert_eq!(broker.rooms[0], 512);
    }

    /// A message longer than the bus takes holds the source: nothing is taken
    /// from the queue, the hold is announced, and a reload resumes the
    /// source, which holds again on the same message.
    #[test]
    fn a_message_longer_than_the_bus_takes_holds_the_source_until_a_reload() {
        let long = vec![b'x'; 2000];
        let mut broker = bodies(&[b"m1".to_vec(), long.clone(), b"m3".to_vec()]);
        let bus = FakeBus::taking(1000);
        let source = settings("vx.mq.in", 100);
        // the first pause of a hold asks for a reload, the second for a stop
        let (reload, stop, pauses) = (Cell::new(false), Cell::new(false), Cell::new(0));
        let mut pause = |_: Duration| {
            pauses.set(pauses.get() + 1);
            if pauses.get() == 1 {
                reload.set(true);
            } else {
                stop.set(true);
            }
        };
        run_source(&mut broker, &bus, &source, || !stop.get(), || reload.replace(false), &mut pause).expect("source");
        assert_eq!(*bus.stored.borrow(), vec![b"m1".to_vec()], "nothing after the message the bus does not take");
        let left: Vec<_> = broker.committed.iter().map(|m| m.body.clone()).collect();
        assert_eq!(left, vec![long, b"m3".to_vec()], "nothing removed from the queue");
        assert!(broker.in_flight.is_none(), "nothing taken");
        assert_eq!(bus.transitions(), ["held", "resumed", "held", "stopped"]);
        let events = bus.events.borrow();
        let (subject, held) = &events[0];
        assert_eq!(subject, "vx.flow.events");
        assert_eq!(held["unit"], "connector:vx.mq.in");
        assert_eq!(held["queue"], "DEV.QUEUE.1");
        assert_eq!(held["subject"], "vx.mq.in");
        assert_eq!(held["bytes"], 2000);
        assert!(held["reason"].as_str().is_some_and(|r| r.contains("2000 bytes") && r.contains("1000")), "{held}");
        assert!(held["service"].is_null());
    }

    /// The server's limit raised while the source holds: the reload connects
    /// to the bus again and reads it, and the message is published whole,
    /// then those after it.
    #[test]
    fn a_reload_while_the_source_holds_reads_the_limit_the_server_takes_now() {
        let mut broker = bodies(&[b"m1".to_vec(), vec![b'x'; 2000], b"m3".to_vec()]);
        let drained = broker.drained.clone();
        let bus = FakeBus::taking(1000);
        let (reload, pauses) = (Cell::new(false), Cell::new(0));
        // while the source holds, the server's limit is raised, then a
        // reload asked
        let mut pause = |_: Duration| {
            pauses.set(pauses.get() + 1);
            bus.server.set(4000);
            reload.set(true);
        };
        // at most 5 pauses: a source that holds again stops there
        let alive = || !drained.get() && pauses.get() < 5;
        run_source(&mut broker, &bus, &settings("vx.mq.in", 100), alive, || reload.replace(false), &mut pause)
            .expect("source");
        let lengths: Vec<usize> = bus.stored.borrow().iter().map(Vec::len).collect();
        assert_eq!(lengths, [2, 2000, 2], "each message whole, in order");
        assert!(broker.committed.is_empty() && broker.in_flight.is_none(), "each one committed");
        assert_eq!(bus.transitions(), ["held", "resumed"]);
        assert_eq!(bus.renewals.get(), 1, "connected again once, on the reload");
        assert_eq!(bus.max_payload(), 4000);
    }

    /// A reload asked before a hold does not end it.
    #[test]
    fn a_reload_asked_before_the_hold_does_not_end_it() {
        let mut broker = bodies(&[vec![b'x'; 2000]]);
        let bus = FakeBus::taking(1000);
        let (reload, stop) = (Cell::new(true), Cell::new(false));
        run_source(&mut broker, &bus, &settings("vx.mq.in", 100), || !stop.get(), || reload.replace(false), &mut |_| {
            stop.set(true)
        })
        .expect("source");
        assert_eq!(bus.transitions(), ["held", "stopped"]);
    }

    /// A message the stream refuses for good, within the server's limit, goes
    /// back to the queue, and holds the source.
    #[test]
    fn a_message_the_stream_refuses_for_good_goes_back_and_holds_the_source() {
        let long = vec![b'x'; 600];
        let mut broker = bodies(&[long.clone(), b"m2".to_vec()]);
        let bus = FakeBus { stream_max: 500, ..FakeBus::taking(1000) };
        let stop = Cell::new(false);
        run_source(&mut broker, &bus, &settings("vx.mq.in", ROOM), || !stop.get(), || false, &mut |_| stop.set(true))
            .expect("source");
        assert!(bus.stored.borrow().is_empty());
        let left: Vec<_> = broker.committed.iter().map(|m| m.body.clone()).collect();
        assert_eq!(left, vec![long, b"m2".to_vec()], "it went back to the queue, first");
        assert!(broker.in_flight.is_none());
        assert_eq!(bus.transitions(), ["held", "stopped"]);
        let events = bus.events.borrow();
        assert!(events[0].1["reason"].as_str().is_some_and(|r| r.contains("for good")), "{}", events[0].1);
    }

    #[test]
    fn correlid_is_deterministic_and_fills_24_bytes() {
        let a = mqi::correlid_from_key("invoice-42");
        let b = mqi::correlid_from_key("invoice-42");
        let c = mqi::correlid_from_key("invoice-43");
        assert_eq!(a, b, "same key → same CorrelId (downstream dedup)");
        assert_ne!(a, c, "different key → different CorrelId");
        assert!(a.iter().any(|&x| x != 0), "fills the 24 bytes");
    }

    /// Against a real server: the test starts a `nats-server` of its own (on
    /// PATH), on a config file that it rewrites and has the server reload.
    /// CI runs it after installing the server. Run:
    /// `cargo test --manifest-path connectors/mq/Cargo.toml tests::live -- --ignored`
    mod live {
        use super::*;
        use std::io::BufRead;
        use std::path::PathBuf;
        use std::process::{Child, Command, Stdio};

        /// A `nats-server` with JetStream, on a port it chooses, and the
        /// largest message it takes set in its config file.
        struct Server {
            child: Child,
            port: u16,
            dir: PathBuf,
        }

        impl Server {
            fn start(max_payload: usize) -> Server {
                let dir = std::env::temp_dir().join(format!("vejas-mq-live-{}", std::process::id()));
                let _ = std::fs::remove_dir_all(&dir);
                std::fs::create_dir_all(&dir).expect("its directory");
                configure(&dir, max_payload);
                let mut child = Command::new("nats-server")
                    .arg("-c")
                    .arg(dir.join("nats.conf"))
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .spawn()
                    .expect("nats-server on PATH");
                let stderr = child.stderr.take().expect("its log");
                let (ready, said) = std::sync::mpsc::channel();
                // read to the end, so that the server never waits on a full pipe
                std::thread::spawn(move || {
                    let mut listening = None;
                    for line in std::io::BufReader::new(stderr).lines().map_while(Result::ok) {
                        if let Some(at) = line.split("Listening for client connections on ").nth(1) {
                            listening = at.rsplit(':').next().and_then(|p| p.trim().parse::<u16>().ok());
                        }
                        if line.contains("Server is ready") {
                            let _ = ready.send(listening);
                        }
                    }
                });
                let port = said.recv_timeout(Duration::from_secs(5)).ok().flatten();
                if port.is_none() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                Server { child, port: port.expect("nats-server comes up"), dir }
            }

            /// Raise the largest message the server takes, by its config and a
            /// reload of it (SIGHUP), as an operator does.
            fn raise(&self, max_payload: usize) {
                configure(&self.dir, max_payload);
                let done = Command::new("kill").args(["-HUP", &self.child.id().to_string()]).status().expect("kill");
                assert!(done.success(), "kill -HUP");
            }

            fn url(&self) -> String {
                format!("nats://127.0.0.1:{}", self.port)
            }
        }

        /// The server's config: a port it chooses, JetStream, and `max_payload`.
        fn configure(dir: &std::path::Path, max_payload: usize) {
            let conf = format!(
                "listen: \"127.0.0.1:-1\"\nmax_payload: {max_payload}\njetstream {{ store_dir: {:?} }}\n",
                dir.join("js")
            );
            std::fs::write(dir.join("nats.conf"), conf).expect("its config");
        }

        impl Drop for Server {
            fn drop(&mut self) {
                let _ = self.child.kill();
                let _ = self.child.wait();
                let _ = std::fs::remove_dir_all(&self.dir);
            }
        }

        /// A source holds on a message longer than the server takes. The
        /// operator raises the server's limit, reloads the server, then the
        /// source: the source reads the new limit, publishes the message
        /// whole, and the queue moves on.
        #[test]
        #[ignore]
        fn a_reload_reads_the_limit_the_server_was_raised_to() {
            let server = Server::start(4096);
            let url = server.url();
            let js = bus::connect(&url).expect("connect").jetstream();
            assert_eq!(js.max_payload(), 4096);
            js.add_stream(&bus::StreamConfig {
                name: "MQLIVE".into(),
                subjects: vec!["mqlive.>".into()],
                ..Default::default()
            })
            .expect("the stream");
            let watch = bus::connect(&url).expect("connect");
            let mut stored = watch.subscribe("mqlive.in").expect("subscribe");
            let mut broker = bodies(&[vec![b'q'; 5000], b"m2".to_vec()]);
            let drained = broker.drained.clone();
            let mut source = settings("mqlive.in", FIRST_ROOM);
            source.events = "mqlive.flow.events".into();
            let conn = SourceConn::on(&url, &js);
            let (reload, pauses) = (Cell::new(false), Cell::new(0));
            let mut pause = |_: Duration| {
                pauses.set(pauses.get() + 1);
                if pauses.get() == 1 {
                    server.raise(8192);
                    // the server has read its config once a new connection is
                    // told the new limit
                    let raised = (0..50).any(|_| {
                        std::thread::sleep(Duration::from_millis(100));
                        bus::connect_own(&url).is_ok_and(|bus| bus.jetstream().max_payload() == 8192)
                    });
                    assert!(raised, "the server took its new config");
                    reload.set(true);
                }
            };
            // at most 50 pauses: a source that holds again stops there
            run_source(
                &mut broker,
                &conn,
                &source,
                || !drained.get() && pauses.get() < 50,
                || reload.replace(false),
                &mut pause,
            )
            .expect("source");
            let mut lengths = Vec::new();
            while let Ok(m) = stored.next_timeout(Duration::from_millis(500)) {
                lengths.push(m.data.len());
            }
            assert_eq!(lengths, [5000, 2], "the message whole, then the next");
            assert!(broker.committed.is_empty() && broker.in_flight.is_none(), "the queue moved on");
            assert_eq!(conn.max_payload(), 8192);
            assert_eq!(pauses.get(), 1, "held once");
        }
    }

    #[test]
    fn bridges_of_two_queue_managers_or_two_subjects_have_leases_of_their_own() {
        let key = |unit: &str, qmgr: &str| lease_keys("DEV.QUEUE.1", unit, qmgr).0;
        let one = key("connector:vx.orders", "QM1");
        assert_eq!(one, key("connector:vx.orders", "QM1"));
        assert_ne!(one, key("connector:vx.orders", "QM2"));
        assert_ne!(one, key("connector:vx.eu.orders", "QM1"));
        assert_eq!(lease_keys("DEV.QUEUE.1", "connector:vx.orders", "QM1").1, "mq_source_DEV_QUEUE_1");
    }
}
