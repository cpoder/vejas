//! Vejas IBM MQ connector (ADR-0023) — a first-class bus citizen.
//!
//! Not an exec-bridge (ADR-0022's kcat shape) and not an exec-stdout child (the
//! SAP/Salesforce shape): a destructive `MQGET` under syncpoint may only `MQCMIT`
//! *after* the bus publish is confirmed, and a stdout-only child cannot know the
//! bus confirmed. So this process owns BOTH sides — the MQ transaction and its own
//! NATS client — and the commit ordering is:
//!
//!   source (MQ→bus): MQGET syncpoint → NATS publish (await pub-ack) → MQCMIT
//!                     (crash before MQCMIT → message re-got; MQBACK on any error)
//!   sink   (bus→MQ): the crate's sink loop (`Ctx::consume_batches`): MQPUT
//!                     syncpoint for a batch → one MQCMIT → ack NATS (crash
//!                     between MQCMIT and ack → redelivered → a second MQPUT,
//!                     with the same MsgId when the emit had an id)
//!
//! A source asks for its text in UTF-8 (`MQGMO_CONVERT`) and without the
//! message's properties; what could not be converted goes as it is, with the
//! headers `mq-ccsid`, `mq-encoding` and `mq-format`. It puts what a message
//! says beside its body in headers of its own: `mq-message-id`,
//! `mq-correlation-id`, `mq-reply-to-queue`, `mq-user`, and the put's date and
//! time as the message's time. A sink puts persistent messages, and takes
//! `mq-correlation-id` and `mq-reply-to-queue` from a flow.
//!
//! When the connection to the queue manager is gone, the bridge opens it again.
//! Only a first opening that fails ends it.
//!
//! VEJAS_MQ_MODE, _QMGR, _QUEUE, _SUBJECT, _USER, _PASSWORD, _WAIT_SECS,
//! _COMPETING, _DEDUP_FIELD, _LIB, and:
//!
//! - VEJAS_MQ_DURABLE (sink, required): the name of this sink's place on the
//!   bus, one for each sink.
//! - VEJAS_MQ_DEDUPE_MESSAGE_ID=1 (source): a message's MsgId is its id on the
//!   bus, as `mq:<unit>:<queue>:<hex>`, and the stream stores one message per id
//!   within its duplicate window. Off by default, so that two messages that
//!   share a MsgId are both stored.
//!
//! The MQI itself is hand-declared FFI, dlopen'd at runtime (see mqi.rs). The
//! loops are exercised against in-memory fakes with fault injection, and the
//! whole program against a stand-in of the client library (`stand-in/`,
//! e2e/mq.sh); real-queue-manager certification is the declared CI exception
//! (ADR-0023, like SAP/ADR-0017).

// Every line of this program goes through the masks of its process (`said`).
macro_rules! eprintln {
    ($($line:tt)*) => { vejas_connector::said::line(format_args!($($line)*)) };
}

// The bus, from the connector crate (ADR-0038): one sync API over `async-nats`
// on one small tokio runtime, and no NATS type anywhere else (ADR-0035).
use vejas_connector::envelope::{self, Carries, Envelope, Sends};
use vejas_connector::{bus, drawn_id, lease, names, secrets_of, store_drawn, Ctx, Gave, Stores, RUNNING};
mod mqi;
mod sink;

use mqi::{Broker, Got, MqError, MqMessage, Mqi, MqiQueue};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fmt::Write as _;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::os::raw::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

extern "C" fn on_signal(_: c_int) {
    RUNNING.store(false, Ordering::SeqCst); // atomic store is async-signal-safe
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
    RUNNING.load(Ordering::SeqCst)
}
/// Whether a reload was asked since the last look.
fn reloaded() -> bool {
    RELOAD.swap(false, Ordering::SeqCst)
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// What no line shows: `VEJAS_MQ_PASSWORD` and the passwords of `NATS_URL`.
static SECRETS: OnceLock<Vec<String>> = OnceLock::new();

fn mask(line: &str) -> String {
    let secrets = SECRETS.get().map_or(&[][..], Vec::as_slice);
    secrets.iter().fold(line.to_string(), |line, secret| line.replace(secret.as_str(), "***"))
}

/// The settings that are secret, longest first, so that none is left in part.
fn secrets(nats_url: &str, password: Option<String>) -> Vec<String> {
    let mut secrets = secrets_of(&[(nats_url, true)]);
    secrets.extend(password);
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets
}

/// The bytes MQI holds of a user id and of a password (MQCSP).
const USER_BYTES: usize = 64;
const PASSWORD_BYTES: usize = 256;

struct Config {
    mode: String,
    qmgr: String,
    queue: String,
    nats_url: String,
    subject: String,
    /// The sink's durable; empty for a source.
    durable: String,
    wait: Duration,
    dedup_field: Option<String>,
    dedupe: bool,
    competing: bool,
}

/// The settings, read with `env`: what cannot work is refused by its name.
fn load_config(env: &dyn Fn(&str) -> Option<String>) -> Result<Config, String> {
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
    let qmgr = env("VEJAS_MQ_QMGR").unwrap_or_default();
    let (user, password) = (env("VEJAS_MQ_USER"), env("VEJAS_MQ_PASSWORD"));
    match (&user, &password) {
        (Some(_), None) => return Err("VEJAS_MQ_USER is set without VEJAS_MQ_PASSWORD: set both, or neither".into()),
        (None, Some(_)) => return Err("VEJAS_MQ_PASSWORD is set without VEJAS_MQ_USER: set both, or neither".into()),
        _ => {}
    }
    for (name, value, most) in [
        ("VEJAS_MQ_QUEUE", queue.as_str(), sink::NAME),
        ("VEJAS_MQ_QMGR", qmgr.as_str(), sink::NAME),
        ("VEJAS_MQ_USER", user.as_deref().unwrap_or_default(), USER_BYTES),
        ("VEJAS_MQ_PASSWORD", password.as_deref().unwrap_or_default(), PASSWORD_BYTES),
    ] {
        if value.len() > most {
            return Err(format!("{name} is {} bytes, and IBM MQ takes {most} at most", value.len()));
        }
    }
    let durable = match mode.as_str() {
        "sink" => env("VEJAS_MQ_DURABLE").ok_or(
            "VEJAS_MQ_DURABLE is required: the name of this sink's place on the bus, one for each sink (a sink that ran without it reads on with VEJAS_MQ_DURABLE=vejas_mq)",
        )?,
        _ => String::new(),
    };
    Ok(Config {
        mode,
        qmgr,
        queue,
        nats_url: vejas_connector::bus_url!(),
        subject,
        durable,
        wait: Duration::from_secs(vejas_connector::environment::number("VEJAS_MQ_WAIT_SECS")),
        dedup_field: env("VEJAS_MQ_DEDUP_FIELD"),
        dedupe: lease::flag("VEJAS_MQ_DEDUPE_MESSAGE_ID")?,
        competing: lease::flag("VEJAS_MQ_COMPETING")?,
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
    /// VEJAS_MQ_DEDUPE_MESSAGE_ID: a message's MsgId is its id on the bus.
    dedupe: bool,
}

/// What a source needs of the bus, beside storing on it ([`Stores`]).
trait SourceBus: Stores {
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

impl Stores for SourceConn {
    fn max_payload(&self) -> usize {
        self.js.borrow().max_payload()
    }
    fn fits(&self, len: usize, envelope: &Envelope) -> bool {
        self.js.borrow().fits(len, envelope)
    }
    fn store(&self, subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
        Stores::store(&*self.js.borrow(), subject, body, envelope)
    }
}

impl SourceBus for SourceConn {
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::with_capacity(2 * bytes.len()), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// The put's date (`YYYYMMDD`) and time (`HHMMSSTH`), GMT, in milliseconds
/// since 1970; None for a message without them.
fn put_time(date: &str, time: &str) -> Option<i64> {
    let digits = |text: &str| text.len() == 8 && text.bytes().all(|b| b.is_ascii_digit());
    if !digits(date) || !digits(time) {
        return None;
    }
    envelope::rfc3339_millis(&format!(
        "{}-{}-{}T{}:{}:{}.{}Z",
        &date[..4],
        &date[4..6],
        &date[6..],
        &time[..2],
        &time[2..4],
        &time[4..6],
        &time[6..]
    ))
}

/// What a message says beside its body, as the headers, the time and the id
/// it has on the bus (ADR-0042). The headers are the source's own: a flow
/// reads them, and no sink sends them on unless a flow sets them.
fn envelope_of(message: &MqMessage, source: &Source) -> Envelope {
    let mut headers = Vec::new();
    let mut add = |name: &str, value: String| {
        if envelope::check_header(name, &value).is_ok() {
            headers.push((name.to_string(), value));
        }
    };
    if message.msg_id != [0; 24] {
        add("mq-message-id", hex(&message.msg_id));
    }
    if message.correl_id != [0; 24] {
        add(sink::CORRELATION_ID, hex(&message.correl_id));
    }
    let queue = message.reply_to_queue.trim();
    if !queue.is_empty() {
        let manager = message.reply_to_qmgr.trim();
        add(sink::REPLY_TO_QUEUE, if manager.is_empty() { queue.to_string() } else { format!("{queue}@{manager}") });
    }
    if !message.user.trim().is_empty() {
        add("mq-user", message.user.trim().to_string());
    }
    if message.unconverted {
        add("mq-ccsid", message.ccsid.to_string());
        add("mq-encoding", message.encoding.to_string());
    }
    // a header that stays before the body is named by the format
    if message.unconverted || !matches!(message.format.as_str(), "" | "MQSTR") {
        add("mq-format", message.format.clone());
    }
    let id = (source.dedupe && message.msg_id != [0; 24])
        .then(|| format!("mq:{}:{}:{}", source.unit, source.queue, hex(&message.msg_id)));
    Envelope {
        implicit: !headers.is_empty(),
        headers,
        time: put_time(&message.put_date, &message.put_time),
        id,
        ..Envelope::default()
    }
}

/// What a source said once, and the copies the stream dropped.
#[derive(Default)]
struct Tally {
    /// The format and CCSID of what could not be converted.
    unconverted: HashSet<(String, i32)>,
    gave: Option<Gave>,
    duplicates: u64,
    /// The message tried and not committed.
    held: Option<Held>,
}

/// A message that went back to its queue, to be read again.
struct Held {
    msg_id: [u8; 24],
    put: (String, String),
    /// A digest of its body.
    body: u64,
    /// The id drawn for it, when it has none of its own.
    drawn: Option<String>,
}

impl Held {
    /// What is held of `msg` as a get gives it: what `held` was of it, when it
    /// is that message read again, else anew. And whether it is read again.
    fn of(held: Option<Held>, msg: &MqMessage, source: &Source, own: bool) -> (Held, bool) {
        let put = (msg.put_date.clone(), msg.put_time.clone());
        let mut body = DefaultHasher::new();
        msg.body.hash(&mut body);
        let body = body.finish();
        let same = |held: &Held| held.msg_id == msg.msg_id && held.put == put && held.body == body;
        match held.filter(|held| msg.backout_count > 0 && same(held)) {
            Some(held) => (held, true),
            None => {
                let drawn = (!own).then(|| drawn_id(&format!("mq:{}:{}", source.unit, source.queue)));
                (Held { msg_id: msg.msg_id, put, body, drawn }, false)
            }
        }
    }
}

/// Get under syncpoint, publish to the bus awaiting the JetStream pub-ack, then —
/// and only then — MQCMIT. Any failure before the commit is an MQBACK, so the
/// message stays on the queue and is re-got: at-least-once, no loss. The broker is
/// the durable cursor (no offset KV — contrast Kafka/ADR-0022). An error of the
/// queue manager ends the session: the connection is opened again, and what was
/// got and not committed is on the queue.
///
/// Each message is published whole. One longer than the buffer stays on the
/// queue and is read again with a buffer of its length, up to the largest
/// message the bus takes. One the bus can never take holds the source
/// ([`hold`]).
fn run_source(
    broker: &mut dyn Broker,
    bus: &dyn SourceBus,
    source: &Source,
    tally: &mut Tally,
    alive: impl Fn() -> bool,
    reloaded: impl Fn() -> bool,
    pause: &mut dyn FnMut(Duration),
) -> Result<(), MqError> {
    eprintln!("[vejas-mq] source: MQ → {} (get→publish→commit)", source.subject);
    let mut fails: u32 = 0;
    let mut room = source.room.min(bus.max_payload());
    while alive() {
        let msg = match broker.get_syncpoint(source.wait, room)? {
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
        if msg.unconverted && tally.unconverted.insert((msg.format.clone(), msg.ccsid)) {
            eprintln!(
                "[vejas-mq] a message of CCSID {} and format {:?} from {} could not be converted: it goes as it is, with the headers mq-ccsid, mq-encoding and mq-format (said once for each format and CCSID)",
                msg.ccsid, msg.format, source.queue
            );
        }
        let envelope = envelope_of(&msg, source);
        let (held, again) = Held::of(tally.held.take(), &msg, source, envelope.id.is_some());
        let stored = store_drawn(bus, &source.subject, &msg.body, &envelope, held.drawn.as_deref());
        let drawn = held.drawn.is_some();
        tally.held = Some(held);
        match stored {
            Ok((stored, gave)) => {
                if let Some(gave) = gave.filter(|gave| tally.gave != Some(*gave)) {
                    tally.gave = Some(gave);
                    eprintln!("[vejas-mq] {}", gave.line(&source.queue));
                }
                // a drawn id is this message's alone: the stream holds a try of it
                if stored.duplicate && !drawn && again {
                    eprintln!(
                        "[vejas-mq] the stream holds the id of a message from {} already, from a try before this one or from a copy: it is not stored again",
                        source.queue
                    );
                } else if stored.duplicate && !drawn {
                    tally.duplicates += 1;
                    eprintln!(
                        "[vejas-mq] a copy of a message from {} is not stored: the stream holds its id already ({} so far)",
                        source.queue, tally.duplicates
                    );
                }
                // JetStream pub-ack received (message is durable on the bus) →
                // safe to remove it from MQ.
                broker.commit()?;
                // what is read next is another message
                tally.held = None;
                fails = 0;
            }
            Err(refused) if refused.lasting => {
                // the bus never takes it: it goes back to the queue
                broker.backout()?;
                let len = msg.body.len();
                let why = format!("the bus refuses the next message on the queue, {len} bytes, for good: {refused}");
                hold(bus, source, &why, len, &alive, &reloaded, pause);
            }
            Err(e) => {
                // bus not confirmed → leave the message on the queue.
                eprintln!("[vejas-mq] publish failed ({e}); MQBACK, will re-get");
                broker.backout()?;
                // Progressive backoff: without it, a bus outage spins get→publish-
                // fail→MQBACK at ~600/s, hammering the queue manager. Back off 100ms
                // doubling to 5s, reset on the next success. Sleep in short ticks so
                // a stop is still noticed promptly.
                fails = fails.saturating_add(1);
                rest(Duration::from_millis((50u64 << fails.min(7)).min(5000)), &alive);
            }
        }
    }
    Ok(())
}

/// Sleep for `pause`, and wake early when the bridge is asked to stop.
fn rest(pause: Duration, alive: &dyn Fn() -> bool) {
    let until = Instant::now() + pause;
    while alive() && Instant::now() < until {
        std::thread::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(50)));
    }
}

/// A connection that lasted this long starts its pauses again.
const STEADY: Duration = Duration::from_secs(30);

/// Open the queue, run `session` on it, and open it again when the connection
/// is lost, after a pause that doubles up to 30 s, or of 10 minutes after a
/// refused credential (a reload ends it). A failure to open it ends the bridge
/// only if `started` is false: before anything ran.
fn keep_open<Q>(
    open: &mut dyn FnMut() -> Result<Q, MqError>,
    alive: &dyn Fn() -> bool,
    reloaded: &dyn Fn() -> bool,
    pause_for: &mut dyn FnMut(Duration),
    started: &mut bool,
    mut session: impl FnMut(&mut Q) -> Result<(), MqError>,
) -> Result<(), String> {
    let mut pause = sink::FIRST_PAUSE;
    while alive() {
        let began = Instant::now();
        let (why, barred) = match open() {
            Ok(mut queue) => {
                *started = true;
                match session(&mut queue) {
                    Ok(()) => return Ok(()),
                    Err(e) => (e, false),
                }
            }
            Err(e) if !*started => return Err(e.to_string()),
            Err(e) => {
                let barred = e.reason == 2035;
                (e, barred)
            }
        };
        if began.elapsed() >= STEADY {
            pause = sink::FIRST_PAUSE;
        }
        let next = if barred { Duration::from_secs(600) } else { pause };
        eprintln!("[vejas-mq] {why}; opening the connection again in {:.1}s", next.as_secs_f32());
        let until = Instant::now() + next;
        while alive() && Instant::now() < until && !reloaded() {
            pause_for(until.saturating_duration_since(Instant::now()).min(HOLD_LOOK));
        }
        if !barred {
            pause = (pause * 2).min(sink::MAX_PAUSE);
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
/// The sink, on the crate's loop for one that delivers in batches (ADR-0023):
/// a batch is one unit of work, and its messages are acked on the bus once it
/// is committed (side-effect-before-ack, SUBJECTS.md rule 3). The queue that
/// cannot be opened at the start ends the bridge; later the sink holds.
fn sink_mode(cfg: &Config, mqi: Mqi) -> Result<(), String> {
    let ctx = Ctx {
        durable_as: Some(cfg.durable.clone()),
        ..Ctx::bridge(format!("connector:{}", cfg.durable), cfg.nats_url.clone())
    };
    let mut sender = sink::Sender::new(|| MqiQueue::open(mqi, &cfg.qmgr, &cfg.queue, true));
    sender.connect().map_err(|e| format!("cannot open {}: {e}", cfg.queue))?;
    let cannot = |e: String| format!("cannot connect to NATS at {}: {e}", ctx.nats_url);
    let (js, says) = (ctx.jetstream().map_err(cannot)?, format!("[{}]", ctx.name));
    eprintln!("[vejas-mq] sink: {} → MQ {} (put→commit→ack), dead letters of {}", cfg.subject, cfg.queue, ctx.name);
    let settings = sink::Settings { subject: cfg.subject.clone(), dedup_field: cfg.dedup_field.clone() };
    let mut said = sink::Said::default();
    let stops = || !ctx.alive();
    let parts = Sends::Parts(Carries::ALL);
    ctx.consume_batches(&cfg.subject, parts, sink::BATCH, sink::BATCH_BYTES, |taken, ours, kept, until_told, read| {
        // a stop gives nothing back while a unit of work is under way, and the
        // process does not leave before the bus was told what became of it
        *until_told = Some(Box::new(kept.busy()));
        let holder = ctx.holder(&js, read, &says, ours);
        let messages: Vec<_> = taken.iter().map(|t| sink::outgoing(t, &settings, &mut said)).collect();
        (sender.deliver(&holder, ctx.service(), taken, &messages, &stops), Ok(()))
    })
}

/// A lease that was not to be had for this long was held by another instance.
const STOOD_BY: Duration = Duration::from_secs(2);

/// The key of a source's lease, and the one 0.8.0 held for its queue.
fn lease_keys(queue: &str, unit: &str, qmgr: &str) -> (String, String) {
    (lease::bridge_key("mq", queue, unit, qmgr), lease::queue_key("mq", queue))
}

/// The source. Singleton by default (ADR-0023, "because order"): it takes the
/// lease, so that one instance gets, and a lost lease closes the queue and
/// stands by again; the process stays up. COMPETING skips the lease. With no
/// bucket and no cluster declared it runs unleased; in a cluster
/// (`VEJAS_CLUSTER=1`) it never does, and stands by until the bucket opens.
fn source(cfg: &Config, mqi: Mqi, js: &bus::JetStream) -> Result<(), String> {
    let mut open = || MqiQueue::open(mqi, &cfg.qmgr, &cfg.queue, false);
    let mut tally = Tally::default();
    let settings = Source {
        queue: cfg.queue.clone(),
        subject: cfg.subject.clone(),
        unit: format!("connector:{}", cfg.subject),
        events: format!("{}.flow.events", names::here().root),
        wait: cfg.wait,
        room: FIRST_ROOM,
        dedupe: cfg.dedupe,
    };
    let conn = SourceConn::on(&cfg.nats_url, js);
    let mut wait = |pause| std::thread::sleep(pause);
    // whether this source has run, or has stood by: a queue manager that cannot
    // be reached then does not end it
    let mut started = false;
    let mut serve = |alive: &dyn Fn() -> bool, started: &mut bool| {
        keep_open(&mut open, alive, &reloaded, &mut wait, started, |q| {
            run_source(q, &conn, &settings, &mut tally, alive, reloaded, &mut |pause| std::thread::sleep(pause))
        })
    };
    if cfg.competing {
        return serve(&alive, &mut started);
    }
    let (key, former) = lease_keys(&cfg.queue, &settings.unit, &cfg.qmgr);
    loop {
        let asked = Instant::now();
        let held = match lease::stand_by_after(js, &key, &former, "vejas-mq", alive, |_| {}) {
            Some(lease::Singleton::Leased(held)) => Some(held),
            Some(lease::Singleton::Unleased) => None,
            None => {
                eprintln!("[vejas-mq] stopped before acquiring the lease");
                return Ok(());
            }
        };
        // another held the lease: this one takes over from a source that ran
        started |= asked.elapsed() >= STOOD_BY;
        // stop getting if the lease is lost (fenced / aged out) as well as on signal
        let source_alive = || alive() && held.as_ref().is_none_or(|l| !l.lost());
        serve(&source_alive, &mut started)?;
        if !alive() || held.is_none() {
            return Ok(());
        }
        // the lease was lost: the queue is closed, and the lease module said
        // so; this instance stands by again
    }
}

/// The numbers of the table that this bridge reads itself.
const OWN_NUMBERS: [&str; 1] = ["VEJAS_MQ_WAIT_SECS"];

fn main() {
    // before the first line: no password is written
    let nats_url = vejas_connector::bus_url!();
    let _ = SECRETS.set(secrets(&nats_url, env("VEJAS_MQ_PASSWORD")));
    vejas_connector::said::mask_with(mask);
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
    // the numbers that are read, within their bounds
    if let Err(why) = vejas_connector::environment::check_with(&OWN_NUMBERS) {
        eprintln!("[vejas-mq] {why}");
        std::process::exit(2);
    }
    let cfg = match load_config(&env) {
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

    let result = Mqi::load().and_then(|mqi| {
        if cfg.mode == "sink" {
            return sink_mode(&cfg, mqi);
        }
        let bus = bus::connect(&cfg.nats_url).map_err(|e| format!("cannot connect to NATS at {}: {e}", cfg.nats_url))?;
        source(&cfg, mqi, &bus.jetstream())
    });

    // of what the sink did not finish, what the stream holds no more
    vejas_connector::left::last_look(Duration::ZERO);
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

    #[test]
    fn every_number_read_here_is_refused_at_the_start() {
        let code = include_str!("main.rs").split("mod tests {").next().unwrap();
        let read = code.split("environment::number(\"").skip(1).filter_map(|after| after.split('"').next());
        for name in read {
            assert!(OWN_NUMBERS.contains(&name), "{name}");
        }
    }

    /// A buffer the tests' gets take every message in.
    const ROOM: usize = 1 << 20;

    /// In-memory queue with a single unit of work, modelling MQ syncpoint
    /// semantics so the source's commit-ordering invariant can be tested without
    /// a live queue manager. `committed` is the durable queue; `in_flight` is a
    /// got-but-uncommitted message. A message
    /// longer than the buffer of a get stays on the queue, as MQGET leaves it.
    #[derive(Default)]
    struct FakeBroker {
        committed: VecDeque<MqMessage>,
        in_flight: Option<MqMessage>,
        /// The buffer of each get, in order.
        rooms: Vec<usize>,
        /// Set once a get found the queue empty.
        drained: Rc<Cell<bool>>,
    }
    impl FakeBroker {
        fn with(msgs: &[&str]) -> Self {
            let mut b = FakeBroker::default();
            for m in msgs {
                b.committed.push_back(MqMessage { body: m.as_bytes().to_vec(), ..MqMessage::default() });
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
        fn put_syncpoint(&mut self, _: &mqi::Outgoing) -> Result<(), mqi::MqError> {
            unreachable!("a source puts nothing")
        }
        fn commit(&mut self) -> Result<(), mqi::MqError> {
            self.in_flight = None; // got message consumed for good
            Ok(())
        }
        fn backout(&mut self) -> Result<(), mqi::MqError> {
            if let Some(mut m) = self.in_flight.take() {
                m.backout_count += 1;
                self.committed.push_front(m); // got message returns to the queue
            }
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
        run_source(&mut broker, &SourceConn::on(&url, &js), &source, &mut Tally::default(), alive, || false, &mut |_| ())
            .expect("source");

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
        /// The id of each try it stored.
        ids: RefCell<Vec<Option<String>>>,
        /// How many of the next tries it stores and answers nothing to.
        unanswered: Cell<usize>,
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
                ids: RefCell::default(),
                unanswered: Cell::new(0),
                events: RefCell::default(),
            }
        }
        fn transitions(&self) -> Vec<String> {
            self.events.borrow().iter().map(|(_, e)| e["transition"].as_str().unwrap_or("?").to_string()).collect()
        }
    }
    impl Stores for FakeBus {
        fn max_payload(&self) -> usize {
            self.max.get()
        }
        fn fits(&self, len: usize, _: &Envelope) -> bool {
            len <= self.max.get()
        }
        fn store(&self, _subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
            if body.len() > self.max.get().min(self.server.get()).min(self.stream_max) {
                return Err(bus::Refusal { error: "message size exceeds maximum allowed".into(), lasting: true });
            }
            let duplicate = envelope.id.is_some() && self.ids.borrow().contains(&envelope.id);
            self.stored.borrow_mut().push(body.to_vec());
            self.ids.borrow_mut().push(envelope.id.clone());
            if self.unanswered.get() > 0 {
                self.unanswered.set(self.unanswered.get() - 1);
                return Err(bus::Refusal { error: "no answer in time".into(), lasting: false });
            }
            Ok(bus::Stored { sequence: self.stored.borrow().len() as u64, duplicate })
        }
    }
    impl SourceBus for FakeBus {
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
            dedupe: false,
        }
    }

    fn bodies(msgs: &[Vec<u8>]) -> FakeBroker {
        let mut b = FakeBroker::default();
        for m in msgs {
            b.committed.push_back(MqMessage { body: m.clone(), ..MqMessage::default() });
        }
        b
    }

    /// The ids of the tries that a source makes of `messages`, of which the
    /// first `unanswered` are stored and not answered.
    fn ids_of(messages: &[MqMessage], unanswered: usize) -> Vec<Option<String>> {
        let mut broker = FakeBroker::default();
        broker.committed.extend(messages.iter().cloned());
        let drained = broker.drained.clone();
        let bus = FakeBus::taking(1000);
        bus.unanswered.set(unanswered);
        let source = settings("vx.mq.in", 100);
        run_source(&mut broker, &bus, &source, &mut Tally::default(), || !drained.get(), || false, &mut |_| ()).expect("source");
        bus.ids.take()
    }

    /// A try that got no answer may be stored: the message read again has the
    /// id of that try, and every other message one of its own, whatever its
    /// MsgId.
    #[test]
    fn every_try_of_a_message_in_hand_has_one_id_and_the_next_message_another() {
        let one = MqMessage { body: b"m1".to_vec(), msg_id: [7; 24], ..MqMessage::default() };
        let two = MqMessage { body: b"m2".to_vec(), msg_id: [8; 24], ..MqMessage::default() };
        let ids = ids_of(&[one.clone(), two], 2);
        assert_eq!(ids.len(), 4);
        let first = ids[0].clone().expect("an id");
        assert!(first.starts_with("mq:connector:vx.mq.in:DEV.QUEUE.1:"), "{first}");
        assert_eq!(ids[1..3], [Some(first.clone()), Some(first.clone())]);
        assert!(ids[3].as_ref().is_some_and(|next| *next != first), "{ids:?}");
        // one MsgId for two messages, each of which was backed out before
        let again = MqMessage { body: b"m3".to_vec(), backout_count: 1, ..one.clone() };
        let ids = ids_of(&[one.clone(), again], 0);
        assert_ne!(ids[0], ids[1], "the second is not the first read again");
        // and with a MsgId alike, but never backed out
        let ids = ids_of(&[one.clone(), one], 0);
        assert_ne!(ids[0], ids[1]);
    }

    #[test]
    fn a_message_is_held_to_be_the_one_read_again_when_it_is_that_one() {
        let first = MqMessage { body: b"m1".to_vec(), msg_id: [7; 24], put_time: "10".into(), ..MqMessage::default() };
        let read = |msg: &MqMessage| {
            let source = settings("vx.mq.in", 100);
            let (held, _) = Held::of(None, &first, &source, false);
            let drawn = held.drawn.clone();
            let (held, again) = Held::of(Some(held), msg, &source, false);
            (again, held.drawn == drawn)
        };
        let back = MqMessage { backout_count: 1, ..first.clone() };
        assert_eq!(read(&back), (true, true));
        assert_eq!(read(&first), (false, false), "never backed out");
        for other in [
            MqMessage { msg_id: [8; 24], ..back.clone() },
            MqMessage { put_time: "11".into(), ..back.clone() },
            MqMessage { body: b"m2".to_vec(), ..back.clone() },
        ] {
            assert_eq!(read(&other), (false, false), "{other:?}");
        }
    }

    /// With the MsgId as the id, a try that the stream had taken is no copy
    /// that the broker gave.
    #[test]
    fn a_try_that_the_stream_had_taken_is_not_counted_as_a_copy() {
        let one = MqMessage { body: b"m1".to_vec(), msg_id: [7; 24], ..MqMessage::default() };
        let mut broker = FakeBroker::default();
        broker.committed.extend([one.clone(), one]);
        let drained = broker.drained.clone();
        let bus = FakeBus::taking(1000);
        bus.unanswered.set(1);
        let mut source = settings("vx.mq.in", 100);
        source.dedupe = true;
        let mut tally = Tally::default();
        run_source(&mut broker, &bus, &source, &mut tally, || !drained.get(), || false, &mut |_| ()).expect("source");
        // three tries; the last is the broker's second message of that MsgId
        assert_eq!((bus.ids.borrow().len(), tally.duplicates), (3, 1));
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
        run_source(&mut broker, &bus, &source, &mut Tally::default(), || !drained.get(), || false, &mut |_| ()).expect("source");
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
        run_source(&mut broker, &bus, &settings("vx.mq.in", FIRST_ROOM), &mut Tally::default(), || !drained.get(), || false, &mut |_| ())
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
        run_source(&mut broker, &bus, &source, &mut Tally::default(), || !stop.get(), || reload.replace(false), &mut pause).expect("source");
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
        run_source(&mut broker, &bus, &settings("vx.mq.in", 100), &mut Tally::default(), alive, || reload.replace(false), &mut pause)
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
        run_source(&mut broker, &bus, &settings("vx.mq.in", 100), &mut Tally::default(), || !stop.get(), || reload.replace(false), &mut |_| {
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
        run_source(&mut broker, &bus, &settings("vx.mq.in", ROOM), &mut Tally::default(), || !stop.get(), || false, &mut |_| stop.set(true))
            .expect("source");
        assert!(bus.stored.borrow().is_empty());
        let left: Vec<_> = broker.committed.iter().map(|m| m.body.clone()).collect();
        assert_eq!(left, vec![long, b"m2".to_vec()], "it went back to the queue, first");
        assert!(broker.in_flight.is_none());
        assert_eq!(bus.transitions(), ["held", "stopped"]);
        let events = bus.events.borrow();
        assert!(events[0].1["reason"].as_str().is_some_and(|r| r.contains("for good")), "{}", events[0].1);
    }

    /// What a message says beside its body: headers of the source's own, the
    /// put's time, and its id with the setting.
    #[test]
    fn what_a_message_says_goes_as_headers_time_and_id() {
        let mut source = settings("vx.mq.in", ROOM);
        let message = MqMessage {
            msg_id: [0xab; 24],
            reply_to_queue: "REPLIES".into(),
            reply_to_qmgr: "QM2".into(),
            user: "app".into(),
            put_date: "19700102".into(),
            put_time: "00000150".into(),
            ..MqMessage::default()
        };
        let envelope = envelope_of(&message, &source);
        let header = |name: &str| envelope.headers.iter().find(|h| h.0 == name).map(|h| h.1.clone());
        assert_eq!(header("mq-message-id"), Some("ab".repeat(24)));
        assert_eq!(header("mq-reply-to-queue").as_deref(), Some("REPLIES@QM2"));
        assert_eq!(header("mq-user").as_deref(), Some("app"));
        assert_eq!((header("mq-correlation-id"), header("mq-ccsid")), (None, None));
        assert!(envelope.implicit && envelope.id.is_none());
        assert_eq!(envelope.time, Some(86_401_500));
        let dead = envelope_of(&MqMessage { format: "MQDEAD".into(), ..message.clone() }, &source);
        assert!(dead.headers.contains(&("mq-format".into(), "MQDEAD".into())));
        assert!(!dead.headers.iter().any(|h| h.0 == "mq-ccsid"));
        source.dedupe = true;
        let id = envelope_of(&message, &source).id;
        assert_eq!(id, Some(format!("mq:connector:vx.mq.in:DEV.QUEUE.1:{}", "ab".repeat(24))));
    }

    #[test]
    fn a_lost_connection_is_opened_again_and_a_first_opening_that_fails_ends() {
        let failed = |reason| MqError { op: "MQGET", comp_code: 2, reason };
        let (opened, paused) = (Cell::new(0), RefCell::new(Vec::new()));
        let mut open = || {
            opened.set(opened.get() + 1);
            if opened.get() == 2 { Err(failed(2538)) } else { Ok(opened.get()) }
        };
        let mut pause = |p: Duration| paused.borrow_mut().push(p);
        // a session that loses its connection once
        keep_open(&mut open, &|| true, &|| true, &mut pause, &mut false, |n| if *n == 1 { Err(failed(2009)) } else { Ok(()) })
            .expect("opened again");
        assert_eq!(opened.get(), 3);
        let mut refused = || Err::<u8, _>(failed(2035));
        let ended = keep_open(&mut refused, &|| true, &|| false, &mut pause, &mut false, |_| Ok(()));
        assert_eq!(ended, Err("MQ MQGET failed: 2035, not authorised".to_string()));
        // one that takes over from a source that ran asks again
        let tries = Cell::new(0);
        let mut away = || {
            tries.set(tries.get() + 1);
            Err::<u8, _>(failed(2538))
        };
        let ended = keep_open(&mut away, &|| tries.get() < 3, &|| true, &mut pause, &mut true, |_| Ok(()));
        assert_eq!((ended, tries.get()), (Ok(()), 3));
    }

    #[test]
    fn settings_that_cannot_work_are_refused_by_name() {
        let refused = |name: &str, value: Option<&str>| {
            let env = |key: &str| match key {
                k if k == name => value.map(str::to_string),
                "VEJAS_MQ_MODE" => Some("sink".into()),
                "VEJAS_MQ_QUEUE" => Some("Q".into()),
                "VEJAS_MQ_SUBJECT" => Some("vx.mq.out".into()),
                "VEJAS_MQ_DURABLE" => Some("d".into()),
                _ => None,
            };
            load_config(&env).err().unwrap_or_default()
        };
        assert_eq!(refused("VEJAS_MQ_QMGR", Some("QM1")), "");
        assert!(refused("VEJAS_MQ_DURABLE", None).starts_with("VEJAS_MQ_DURABLE is required"));
        assert!(refused("VEJAS_MQ_USER", Some("app")).contains("without VEJAS_MQ_PASSWORD"));
        assert!(refused("VEJAS_MQ_PASSWORD", Some("p")).contains("without VEJAS_MQ_USER"));
        for name in ["VEJAS_MQ_QUEUE", "VEJAS_MQ_QMGR"] {
            assert!(refused(name, Some(&"q".repeat(49))).starts_with(&format!("{name} is 49 bytes")));
        }
    }

    #[test]
    fn no_line_shows_a_password() {
        let secrets = secrets("nats://app:hunter2@bus:4222,nats://t0ken@other", Some("s3cret".into()));
        let _ = SECRETS.set(secrets);
        assert_eq!(mask("app hunter2 t0ken s3cret"), "app *** *** ***");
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
                &mut Tally::default(),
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
