//! Vejas AMQP 0-9-1 (RabbitMQ) connector (ADR-0026).
//!
//! A first-class bus citizen owning its own NATS client, like the IBM MQ connector
//! (ADR-0023) — but simpler, because AMQP has no two-phase syncpoint: `basic.ack`
//! IS the commit.
//!
//!   source (AMQP→bus): basic_consume (manual ack) → NATS publish (await pub-ack)
//!                      → ack. Crash before the ack → redelivered (no loss).
//!   sink   (bus→AMQP): durable pull → basic_publish + publisher confirm → ack NATS.
//!                      Crash between confirm and ack → dup publish; the emit's
//!                      id goes as `message_id` for downstream dedup (ADR-0043).
//!
//! What a message carries beside its body maps both ways (ADR-0042, ADR-0043):
//! application headers ↔ headers, the `timestamp` property (seconds) ↔ the time
//! (milliseconds). A source lets a message's application headers in as its own,
//! as http-in does its request's: a flow reads them in `envelope.headers`, and
//! no sink sends them on unless a flow sets them on an emit, so a bare relay
//! from a source to a sink sends none. A sink sends the headers a flow set, and
//! the emit's id as `message_id`. The key becomes the routing key only
//! with VEJAS_AMQP_KEY_ROUTES=1, since the routing key decides where the message
//! goes; otherwise it is not sent, and the log says so. A source lets
//! `message_id` in as the id only with VEJAS_AMQP_DEDUPE_MESSAGE_ID=1, below.
//!
//! AMQP holds a routing key, a `message_id` and a header name in 255 bytes. A
//! longer routing key is a lasting failure: its message is a dead letter at
//! once. A longer id goes as `sha256:` and the hex of its SHA-256, the same for
//! the same id. A header with a longer name is not sent, nor is a time before
//! 1970, which an AMQP timestamp cannot hold; the log says each once.
//!
//! Beside VEJAS_AMQP_MODE, _URL, _QUEUE, _SUBJECT, _ROUTING_KEY, _DURABLE,
//! _COMPETING, _WAIT_SECS, the TLS settings and VEJAS_STREAM:
//!
//! - VEJAS_AMQP_EXCHANGE (sink): the exchange it publishes on. The bridge checks
//!   at start that the broker has it (a passive declare) and does not start
//!   otherwise. Unset: the default exchange, where a routing key names a queue.
//! - VEJAS_AMQP_KEY_ROUTES=1 (sink): a message's key is its routing key on
//!   VEJAS_AMQP_EXCHANGE, without which the bridge does not start (exit 2); a
//!   message without a key goes with VEJAS_AMQP_ROUTING_KEY.
//! - VEJAS_AMQP_DEDUPE_MESSAGE_ID=1 (source): a message's `message_id` is its id
//!   on the bus, as `amqp:<unit>:<queue>:<message_id>`, and the stream stores one
//!   message per id within its duplicate window; the log counts the copies it
//!   drops. Off by default, so that two messages that share a `message_id` are
//!   both stored, as is a message that comes back from a sink with the id of
//!   the emit it was.
//! - VEJAS_AMQP_UNIT: the bridge's name on the bus. A sink files its dead
//!   letters under it, in <stream>_DLQ, and takes their replays; a source puts it
//!   in its ids, so that two bridges that read copies of one message into the
//!   bus store both. Default: `connector:<VEJAS_AMQP_DURABLE>` for a sink,
//!   `connector:<VEJAS_AMQP_SUBJECT>` for a source.
//!
//! A sink sends each message `mandatory`: one that no queue takes (an exchange
//! with no binding for its routing key, or the default exchange and a routing
//! key that names no queue) comes back from the broker, is not acked on the
//! bus, goes again a second later, and is a dead letter after 5 deliveries,
//! with the broker's reason (312 NO_ROUTE). A message the broker refuses
//! (`basic.nack`) is not acked, and comes again when the consumer's ack wait
//! runs out; the log counts them.
//!
//! A source stores a message with what it carries. When that does not fit on
//! the bus, the headers give way first, and the marker that says they are the
//! source's own with them, then the time and the id; the log says so once. A
//! message the bus can never store (its body alone over the server's limit, a
//! stream's own size limit, a sealed stream) goes back to the broker with
//! `basic.reject` and no requeue, to the queue's dead-letter exchange if it has
//! one, and is a dead letter of the bridge's unit without its body: its queue,
//! `message_id`, size and the reason. One the bus may take later (a full
//! stream, no leader) goes back to the queue, and comes again after a pause
//! that doubles from half a second up to 30 s.
//!
//! When the broker closes
//! the connection or the channel, or they are lost, the bridge opens them
//! again, after half a second, then twice as long each time up to 30 s: the
//! message a sink had in hand goes again, and one a source had not acked comes
//! again from the broker. Only at start does a failure to open them stop the
//! bridge.
//!
//! amiquip is sync/no-tokio, with its default features off (no openssl-sys):
//! amqps:// runs TLS through rustls over amiquip's mio stream (`tls.rs`). The
//! transactional ordering is exercised against a fake below with fault
//! injection, and CI certifies the connector against a real RabbitMQ (the
//! amqp_source and amqp_sink recipes, ADR-0017, and e2e/amqp-carries.sh).

// The bus, from the connector crate (ADR-0038): one sync API over `async-nats`
// on one small tokio runtime, and no NATS type anywhere else (ADR-0035).
use vejas_connector::bus;
use vejas_connector::dlq;
use vejas_connector::envelope::{self, Carries, Envelope};
use vejas_connector::lease;
use vejas_connector::names;
use vejas_connector::trace;
use vejas_connector::MAX_DELIVERIES;
mod tls;

use amiquip::{
    AmqpProperties, AmqpValue, Auth, Channel, Confirm, ConfirmPayload, Connection, ConnectionOptions, ConnectionTuning,
    Consumer, ConsumerMessage, ConsumerOptions, Exchange, FieldTable, Publish, QueueDeclareOptions, Return,
};
use crossbeam_channel::{Receiver, RecvTimeoutError};

// Present our rustls-over-mio stream to amiquip as a pollable byte stream (ADR-0026).
impl amiquip::IoStream for tls::RustlsMioStream {}
use std::collections::HashMap;
use std::fmt::Write as _;
use std::os::raw::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn on_signal(_: c_int) {
    STOP.store(true, Ordering::SeqCst);
}
extern "C" {
    fn signal(signum: c_int, handler: extern "C" fn(c_int)) -> usize;
}
fn install_signals() {
    unsafe {
        signal(2, on_signal);
        signal(15, on_signal);
    }
}
fn alive() -> bool {
    !STOP.load(Ordering::SeqCst)
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}
fn env_or(k: &str, d: &str) -> String {
    env(k).unwrap_or_else(|| d.to_string())
}
fn flag(k: &str) -> bool {
    matches!(env(k).as_deref(), Some("1") | Some("true"))
}

/// AMQP holds a short string (a routing key, a `message_id`, a header name) in
/// 255 bytes, and RabbitMQ closes the connection on a longer one.
const SHORT: usize = 255;
/// How long a message the broker returned waits on the bus before it goes again.
const RETRY_AFTER: Duration = Duration::from_secs(1);
/// How long the sink waits for the broker's answer to one publish.
const CONFIRM_WAIT: Duration = Duration::from_secs(30);
/// The pause before the connection opens again: doubled each time up to
/// MAX_PAUSE, and FIRST_PAUSE again after a connection that lasted STEADY. A
/// source waits the same way before a message the bus may take later comes
/// again, and from FIRST_PAUSE again once the bus takes one.
const FIRST_PAUSE: Duration = Duration::from_millis(500);
const MAX_PAUSE: Duration = Duration::from_secs(30);
const STEADY: Duration = Duration::from_secs(60);

// ───────────────────────── the seams ─────────────────────────
/// One message consumed from AMQP: the body plus the delivery tag used to ack it,
/// what its properties carry beside the body (ADR-0042), and its `message_id`,
/// which a dead letter names.
pub struct InMsg {
    pub body: Vec<u8>,
    pub tag: u64,
    pub envelope: Envelope,
    pub message_id: Option<String>,
}

/// Source seam — consume with manual ack. The loop acks a message only after the
/// bus confirms it, so a crash in between redelivers (at-least-once). Abstracted so
/// the ordering can be tested against a fake without a live broker. An error is a
/// lost channel or connection: the bridge opens them again, and the broker
/// delivers again what was not acked.
pub trait AmqpSource {
    fn recv(&mut self, wait: Duration) -> Result<Option<InMsg>, String>;
    fn ack(&mut self, tag: u64) -> Result<(), String>;
    /// Back to the queue (`basic.nack`, requeue): it comes again.
    fn nack(&mut self, tag: u64) -> Result<(), String>;
    /// Back to the broker for good (`basic.reject`, no requeue): to the
    /// queue's dead-letter exchange if it has one, and gone otherwise.
    fn reject(&mut self, tag: u64) -> Result<(), String>;
}

/// The bus, as a source uses it: what fits, a publish that waits for the
/// stream, and a letter for a message it can never store. Abstracted so the
/// source loop can be tested without a server.
pub trait SourceBus {
    fn max_payload(&self) -> usize;
    fn fits(&self, len: usize, envelope: &Envelope) -> bool;
    fn store(&self, subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal>;
    /// A dead letter without the body: where the message was going, why, its
    /// size and where it came from.
    fn park(&self, unit: &str, subject: &str, why: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String>;
}

impl SourceBus for bus::JetStream {
    fn max_payload(&self) -> usize {
        bus::JetStream::max_payload(self)
    }
    fn fits(&self, len: usize, envelope: &Envelope) -> bool {
        bus::JetStream::fits(self, len, envelope)
    }
    fn store(&self, subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
        self.publish_carrying(subject, body, envelope)
    }
    fn park(&self, unit: &str, subject: &str, why: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String> {
        dlq::unkept_to_dlq(self, unit, subject, why, size, from)
    }
}

/// What the broker answered a publish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// `basic.ack`: the broker has the message.
    Confirmed,
    /// `basic.nack`: the broker refused it.
    Refused,
    /// `basic.return`: no queue took a `mandatory` message; the broker's code
    /// and text.
    Returned(String),
}

/// Sink seam — publish one message and wait for the broker's answer. An error is
/// a lost channel or connection.
pub trait AmqpSink {
    fn publish(&mut self, body: &[u8], routing_key: &str, properties: AmqpProperties) -> Result<Answer, String>;
}

// ───────────────────────── what a message carries ─────────────────────────
/// What an AMQP message's properties carry, as the bus carries it (ADR-0042,
/// point 4): its application headers whose value is a scalar and whose name a
/// flow could set, and its `timestamp` in milliseconds. Its `message_id` is the
/// id only with `dedupe`, the bridge's unit and its queue (ADR-0043), as
/// [`dedupe_id`] writes it.
fn envelope_of(properties: &AmqpProperties, dedupe: Option<(&str, &str)>) -> Envelope {
    let mut headers = Vec::new();
    if let Some(table) = properties.headers() {
        for (name, value) in table {
            let value = match value {
                AmqpValue::LongString(s) => s.clone(),
                AmqpValue::Boolean(b) => b.to_string(),
                AmqpValue::ShortShortInt(n) => n.to_string(),
                AmqpValue::ShortShortUInt(n) => n.to_string(),
                AmqpValue::ShortInt(n) => n.to_string(),
                AmqpValue::ShortUInt(n) => n.to_string(),
                AmqpValue::LongInt(n) => n.to_string(),
                AmqpValue::LongUInt(n) => n.to_string(),
                AmqpValue::LongLongInt(n) => n.to_string(),
                AmqpValue::Float(n) => n.to_string(),
                AmqpValue::Double(n) => n.to_string(),
                AmqpValue::Timestamp(n) => n.to_string(),
                // a table, an array, bytes: no text a header holds
                _ => continue,
            };
            // a name of the bus's or the runtime's, or one no header can have,
            // stays in AMQP
            if envelope::check_header(name, &value).is_ok() {
                headers.push((name.clone(), value));
            }
        }
    }
    let id = dedupe.and_then(|(unit, queue)| {
        let message_id = properties.message_id().as_deref().filter(|id| !id.is_empty())?;
        Some(dedupe_id(unit, queue, message_id)).filter(|id| !id.contains(['\r', '\n']))
    });
    // the headers are the source's own, as http-in's request headers are: a
    // flow reads them, and no sink sends them on unless a flow sets them
    let implicit = !headers.is_empty();
    Envelope {
        repeats: Vec::new(),
        key: None,
        headers,
        time: properties.timestamp().and_then(|secs| i64::try_from(secs).ok()).map(|secs| secs.saturating_mul(1000)),
        id,
        implicit,
        // the message's own timestamp property
        time_from_field: false,
    }
}

/// The id a message from `queue` takes on the bus with
/// VEJAS_AMQP_DEDUPE_MESSAGE_ID=1: its `message_id`, within the bridge's unit
/// and its queue. The stream drops a duplicate across all its subjects, so two
/// bridges reading copies of one message into the bus store both, and a message
/// that comes back from a sink with the id of the emit it was is no duplicate
/// of that emit.
fn dedupe_id(unit: &str, queue: &str, message_id: &str) -> String {
    format!("amqp:{unit}:{queue}:{message_id}")
}

/// The bridge's name on the bus (VEJAS_AMQP_UNIT): a sink files its dead
/// letters under it, a source puts it in its ids. By default a sink is named
/// after its durable consumer, a source after the subject it writes.
fn unit_of(named: Option<String>, sink: bool, durable: &str, subject: &str) -> String {
    named.unwrap_or_else(|| format!("connector:{}", if sink { durable } else { subject }))
}

/// The key of a source's lease, and the one 0.8.0 held for its queue. The
/// broker's address is not in it: the instances of one bridge may each reach
/// another node of a cluster. The vhost is.
fn lease_keys(queue: &str, unit: &str, url: &str) -> (String, String) {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let hostpart = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    let vhost = hostpart.split_once('/').map_or("", |(_, path)| path.split('?').next().unwrap_or_default());
    let vhost = if vhost.is_empty() { "/" } else { vhost };
    (lease::bridge_key("amqp", queue, unit, vhost), lease::queue_key("amqp", queue))
}

/// What a sink sends beside a body: the headers a flow set, the time, the id,
/// and the key only as the routing key, with VEJAS_AMQP_KEY_ROUTES=1.
fn carries(key_routes: bool) -> Carries {
    Carries { key: key_routes, headers: true, time: true, id: true }
}

/// What a sink cannot send as a flow set it, or a source store as it came,
/// which its log says once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Note {
    /// The key, without VEJAS_AMQP_KEY_ROUTES=1.
    Key,
    /// A header whose name is past AMQP's 255 bytes.
    LongName,
    /// A time before 1970.
    EarlyTime,
    /// An id past AMQP's 255 bytes, which goes hashed.
    LongId,
    /// A source's message whose headers did not fit on the bus with its body.
    NoHeaders,
    /// A source's message whose time or id did not fit on the bus with its body.
    BodyAlone,
}

impl Note {
    /// The line for the messages on `subject`, or from the queue a source reads.
    fn line(self, subject: &str) -> String {
        match self {
            Note::NoHeaders => format!(
                "a message from {subject} did not fit on the bus with its headers: its body went without them, here and on such messages from now on"
            ),
            Note::BodyAlone => format!(
                "a message from {subject} did not fit on the bus with what it carries: its body went alone, without headers, time or id, here and on such messages from now on"
            ),
            Note::Key => format!(
                "the key of the messages on {subject} is not sent: AMQP has a place for it in the routing key only, which VEJAS_AMQP_KEY_ROUTES=1 asks for"
            ),
            Note::LongName => format!(
                "the headers of the messages on {subject} whose name is over {SHORT} bytes are not sent: AMQP holds a header name in {SHORT}"
            ),
            Note::EarlyTime => format!(
                "the time of the messages on {subject} is not sent when it is before 1970: an AMQP timestamp counts seconds from 1970"
            ),
            Note::LongId => format!(
                "the id of the messages on {subject} goes as sha256:<its SHA-256 in hex> when it is over {SHORT} bytes: AMQP holds a message_id in {SHORT}"
            ),
        }
    }
}

/// The properties of an AMQP message that carries `envelope` (ADR-0042, point
/// 4): its headers as application headers, its time as the `timestamp`, in
/// seconds as AMQP counts them, its id as `message_id`. With them, what does
/// not fit AMQP as it is.
fn properties_of(envelope: &Envelope) -> (AmqpProperties, Vec<Note>) {
    let mut properties = AmqpProperties::default();
    let mut notes = Vec::new();
    let mut table = FieldTable::new();
    for (name, value) in &envelope.headers {
        if name.len() > SHORT {
            notes.push(Note::LongName);
        } else {
            table.insert(name.clone(), AmqpValue::LongString(value.clone()));
        }
    }
    if !table.is_empty() {
        properties = properties.with_headers(table);
    }
    match envelope.time.map(|ms| u64::try_from(ms.div_euclid(1000))) {
        Some(Ok(secs)) => properties = properties.with_timestamp(secs),
        Some(Err(_)) => notes.push(Note::EarlyTime),
        None => {}
    }
    if let Some(id) = &envelope.id {
        if id.len() > SHORT {
            notes.push(Note::LongId);
            properties = properties.with_message_id(short_id(id));
        } else {
            properties = properties.with_message_id(id.clone());
        }
    }
    notes.dedup();
    (properties, notes)
}

/// What goes as `message_id` for an id past AMQP's 255 bytes: `sha256:` and the
/// hex of its SHA-256, the same for the same id, so that a consumer downstream
/// still drops a duplicate.
fn short_id(id: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, id.as_bytes());
    let mut short = String::with_capacity(7 + 64);
    short.push_str("sha256:");
    for byte in digest.as_ref() {
        let _ = write!(short, "{byte:02x}");
    }
    short
}

/// The sink's settings that cannot work, refused before anything opens.
fn check_sink(key_routes: bool, exchange: Option<&str>, routing_key: &str) -> Result<(), String> {
    if key_routes && exchange.is_none() {
        return Err("VEJAS_AMQP_KEY_ROUTES=1 needs VEJAS_AMQP_EXCHANGE: on the default exchange a routing key names a queue, and a message's key would name the queue it goes to".into());
    }
    if routing_key.len() > SHORT {
        return Err(format!(
            "VEJAS_AMQP_ROUTING_KEY is {} bytes, and AMQP holds a routing key in {SHORT}",
            routing_key.len()
        ));
    }
    Ok(())
}

// ───────────────────────── what becomes of a message ─────────────────────────
/// What becomes of one message the sink read.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Outcome {
    /// The broker has it: ack it on the bus.
    Ack,
    /// No queue took it: nak it, and it goes again after RETRY_AFTER.
    Retry(String),
    /// The broker refused it: leave it, and it comes again when the consumer's
    /// ack wait runs out.
    Leave(String),
    /// No delivery could change it, or it came MAX_DELIVERIES times: a dead letter.
    DeadLetter(String),
    /// The channel or the connection is lost: nak it, and open them again.
    Reconnect(String),
}

/// One message to the broker, on its `delivered`th delivery, and what becomes
/// of it. A routing key past AMQP's 255 bytes is no delivery's to change.
fn deliver(
    sink: &mut dyn AmqpSink,
    body: &[u8],
    routing_key: &str,
    properties: AmqpProperties,
    delivered: i64,
) -> Outcome {
    if routing_key.len() > SHORT {
        return Outcome::DeadLetter(format!(
            "the routing key is {} bytes, and AMQP holds one in {SHORT}",
            routing_key.len()
        ));
    }
    decide(sink.publish(body, routing_key, properties), delivered)
}

/// What the broker's answer to the `delivered`th delivery of a message makes of it.
fn decide(answer: Result<Answer, String>, delivered: i64) -> Outcome {
    match answer {
        Ok(Answer::Confirmed) => Outcome::Ack,
        Ok(Answer::Refused) => Outcome::Leave("the broker refused it (basic.nack)".into()),
        // the dead letter counts the deliveries (`attempts`)
        Ok(Answer::Returned(why)) if delivered >= MAX_DELIVERIES => {
            Outcome::DeadLetter(format!("the broker returned it: {why}"))
        }
        Ok(Answer::Returned(why)) => Outcome::Retry(format!("the broker returned it: {why}")),
        Err(lost) => Outcome::Reconnect(lost),
    }
}

/// Why a loop ended before it was asked to stop.
#[derive(Debug)]
enum Stop {
    /// Opening the channel or what it works on failed.
    Open(String),
    /// The channel or the connection is lost.
    Lost(String),
    /// The bus failed: the bridge ends.
    Fatal(String),
}

/// What a bridge keeps across connections: the notes it wrote, and its counts.
#[derive(Default)]
struct Tally {
    said: Vec<Note>,
    /// A sink's messages the broker returned (`basic.return`).
    returned: u64,
    /// A sink's messages the broker refused (`basic.nack`).
    refused: u64,
    /// The dead letters the bridge wrote.
    dead: u64,
    /// A source's copies the stream dropped for a duplicate.
    duplicates: u64,
}

impl Tally {
    fn say(&mut self, note: Note, subject: &str) {
        if !self.said.contains(&note) {
            self.said.push(note);
            eprintln!("[vejas-amqp] {}", note.line(subject));
        }
    }
}

/// What a sink is set to do.
struct SinkSettings {
    unit: String,
    durable: String,
    subject: String,
    routing_key: String,
    key_routes: bool,
    exchange: Option<String>,
}

/// What a source is set to do.
struct SourceSettings {
    unit: String,
    queue: String,
    subject: String,
    wait: Duration,
    dedupe: bool,
}

// ───────────────────────── loops ─────────────────────────
/// Read messages from AMQP into the bus until asked to stop. A message is acked
/// once the stream stored it. One the bus can never store is a dead letter
/// without its body, and goes back to the broker without a requeue. One the
/// bus may take later goes back to the queue after a pause, which `pause_for`
/// takes, doubled each time, so that the loop never spins on it.
fn run_source(
    src: &mut dyn AmqpSource,
    bus: &dyn SourceBus,
    source: &SourceSettings,
    tally: &mut Tally,
    alive: &dyn Fn() -> bool,
    pause_for: &mut dyn FnMut(Duration),
) -> Result<(), Stop> {
    let mut pause = FIRST_PAUSE;
    while alive() {
        let Some(msg) = src.recv(source.wait).map_err(Stop::Lost)? else { continue };
        let why = match store(bus, source, &msg, tally) {
            Ok(stored) => {
                pause = FIRST_PAUSE;
                if stored.duplicate {
                    tally.duplicates += 1;
                    eprintln!(
                        "[vejas-amqp] a copy of {} is not stored: the stream holds that id already ({} duplicate{} so far)",
                        msg.envelope.id.as_deref().unwrap_or("?"),
                        tally.duplicates,
                        if tally.duplicates == 1 { "" } else { "s" }
                    );
                }
                src.ack(msg.tag).map_err(Stop::Lost)?; // bus durable → ack the broker
                continue;
            }
            Err(refused) if refused.lasting => {
                let size = msg.body.len();
                let mut from = vec![("queue", source.queue.as_str())];
                if let Some(id) = msg.message_id.as_deref() {
                    from.push(("message_id", id));
                }
                match bus.park(&source.unit, &source.subject, &refused.error, size, &from) {
                    Ok(()) => {
                        // the letter first, as a sink acks a message once its letter is stored
                        src.reject(msg.tag).map_err(Stop::Lost)?;
                        tally.dead += 1;
                        // quoted: it comes from outside, and a line break must not forge a log line
                        let id = msg.message_id.as_deref().map(|id| format!(", message_id {id:?}")).unwrap_or_default();
                        eprintln!(
                            "[vejas-amqp] a message from {} ({size} bytes{id}) can never be stored on the bus: {refused}; it went back to the broker without a requeue, to the queue's dead-letter exchange if it has one, and is a dead letter of {} without its body ({} dead letter{} so far)",
                            source.queue,
                            source.unit,
                            tally.dead,
                            if tally.dead == 1 { "" } else { "s" }
                        );
                        continue;
                    }
                    Err(e) => {
                        format!("it can never be stored on the bus ({refused}), and its dead letter failed ({e})")
                    }
                }
            }
            Err(refused) => format!("the bus did not take it ({refused})"),
        };
        eprintln!(
            "[vejas-amqp] a message from {} is not stored: {why}; it goes back to the queue, and comes again in {:.1}s",
            source.queue,
            pause.as_secs_f32()
        );
        pause_for(pause);
        pause = (pause * 2).min(MAX_PAUSE);
        src.nack(msg.tag).map_err(Stop::Lost)?;
    }
    Ok(())
}

/// Store a message on the bus with what it carries, or with what of it fits:
/// the headers give way first, then the time and the id, as http-in's do. A
/// stream that refuses it for good with any of them is asked once more for the
/// body alone. The log says once what gave way.
fn store(
    bus: &dyn SourceBus,
    source: &SourceSettings,
    msg: &InMsg,
    tally: &mut Tally,
) -> Result<bus::Stored, bus::Refusal> {
    let len = msg.body.len();
    if !bus.fits(len, &Envelope::default()) {
        let error = format!("it is {len} bytes, and the bus takes {} at most", bus.max_payload());
        return Err(bus::Refusal { error, lasting: true });
    }
    let (envelope, gave) = fitted(bus, len, &msg.envelope);
    let (stored, gave) = match bus.store(&source.subject, &msg.body, &envelope) {
        // a stream's own size limit, which the server's says nothing of
        Err(refused) if refused.lasting && !envelope.is_empty() => {
            (bus.store(&source.subject, &msg.body, &Envelope::default()), Some(Note::BodyAlone))
        }
        stored => (stored, gave),
    };
    if let (Ok(_), Some(note)) = (&stored, gave) {
        tally.say(note, &source.queue);
    }
    stored
}

/// What of `carried` fits on the bus beside a body of `len` bytes, which fits
/// alone: all of it, or all but the headers and the marker that says they are
/// the source's own, or nothing. With it, what gave way.
fn fitted(bus: &dyn SourceBus, len: usize, carried: &Envelope) -> (Envelope, Option<Note>) {
    if bus.fits(len, carried) {
        return (carried.clone(), None);
    }
    let without = Envelope { headers: Vec::new(), implicit: false, ..carried.clone() };
    if !carried.headers.is_empty() && bus.fits(len, &without) {
        return (without, Some(Note::NoHeaders));
    }
    (Envelope::default(), Some(Note::BodyAlone))
}

/// Sleep for `pause`, and wake early when the bridge is asked to stop.
fn rest(pause: Duration, alive: &dyn Fn() -> bool) {
    let until = Instant::now() + pause;
    while alive() && Instant::now() < until {
        std::thread::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(100)));
    }
}

fn run_sink(
    sink: &mut dyn AmqpSink,
    js: &bus::JetStream,
    sub: &bus::Puller,
    settings: &SinkSettings,
    tally: &mut Tally,
    alive: &dyn Fn() -> bool,
) -> Result<(), Stop> {
    let carries = carries(settings.key_routes);
    while alive() {
        for m in sub.round().map_err(Stop::Fatal)? {
            if !alive() {
                return Ok(()); // left un-acked: it comes again
            }
            // a dead letter's replay is for the unit the letter died in
            // (ADR-0015 Amendment C)
            if m.replay_elsewhere(&settings.unit) {
                let _ = m.ack();
                continue;
            }
            // what the message came with, which a dead letter keeps, and what
            // goes: never the headers a source let in (ADR-0042)
            let kept = m.envelope();
            if !kept.not_carried(carries).is_empty() {
                // never in silence (ADR-0043, point 3)
                tally.say(Note::Key, &settings.subject);
            }
            let sent = kept.sent_by(carries);
            let routing = sent.key.as_deref().unwrap_or(&settings.routing_key);
            let (properties, notes) = properties_of(&sent);
            for note in notes {
                tally.say(note, &settings.subject);
            }
            let delivered = m.delivery().map_or(1, |d| d.delivered);
            match deliver(sink, &m.data, routing, properties, delivered) {
                Outcome::Ack => {
                    let _ = m.ack(); // confirmed by the broker → safe to ack the bus
                }
                Outcome::Retry(why) => {
                    tally.returned += 1;
                    eprintln!(
                        "[vejas-amqp] a message on {} is not delivered: {why}; it goes again in {}s, delivery {delivered} of {MAX_DELIVERIES} ({} returned so far)",
                        m.subject,
                        RETRY_AFTER.as_secs(),
                        tally.returned
                    );
                    let _ = m.nak_after(RETRY_AFTER);
                }
                Outcome::Leave(why) => {
                    tally.refused += 1;
                    eprintln!(
                        "[vejas-amqp] a message on {} is not delivered: {why}; not acking, will redeliver ({} refused so far)",
                        m.subject, tally.refused
                    );
                }
                Outcome::DeadLetter(why) => {
                    let parked = dlq::to_dlq(
                        js,
                        &dlq::Died {
                            unit: &settings.unit,
                            subject: &m.subject,
                            attempts: delivered,
                            error: &why,
                            payload: &m.data,
                            version: "",
                            trace: Some(&trace::Hop::of(&m).context()),
                            message: m.delivery().map(|d| d.message()),
                            consumer: &settings.durable,
                            stored: m.delivery().and_then(|d| d.stored),
                            carried: &kept,
                        },
                    );
                    match parked {
                        Ok(()) => {
                            tally.dead += 1;
                            eprintln!(
                                "[vejas-amqp] a message on {} is a dead letter of {}, on delivery {delivered}: {why} ({} dead letter{} so far)",
                                m.subject,
                                settings.unit,
                                tally.dead,
                                if tally.dead == 1 { "" } else { "s" }
                            );
                            let _ = m.ack();
                        }
                        Err(e) => {
                            eprintln!("[vejas-amqp] a message on {} is not delivered: {why}; its dead letter failed ({e}), it goes again", m.subject);
                            let _ = m.nak_after(RETRY_AFTER);
                        }
                    }
                }
                Outcome::Reconnect(why) => {
                    let _ = m.nak();
                    return Err(Stop::Lost(why));
                }
            }
        }
    }
    Ok(())
}

// ───────────────────────── amiquip-backed impls ─────────────────────────
/// Real source: an amiquip Consumer plus a tag→Delivery map (amiquip acks a
/// Delivery by value, so the loop-facing tag API holds the deliveries until acked).
struct AmqpConsumer<'a> {
    consumer: Consumer<'a>,
    pending: HashMap<u64, amiquip::Delivery>,
    /// The unit and the queue, with VEJAS_AMQP_DEDUPE_MESSAGE_ID=1.
    dedupe: Option<(&'a str, &'a str)>,
}
impl AmqpSource for AmqpConsumer<'_> {
    fn recv(&mut self, wait: Duration) -> Result<Option<InMsg>, String> {
        match self.consumer.receiver().recv_timeout(wait) {
            Ok(ConsumerMessage::Delivery(d)) => {
                let tag = d.delivery_tag();
                let body = d.body.clone();
                let envelope = envelope_of(&d.properties, self.dedupe);
                let message_id = d.properties.message_id().clone();
                self.pending.insert(tag, d);
                Ok(Some(InMsg { body, tag, envelope, message_id }))
            }
            Ok(ConsumerMessage::ServerClosedChannel(e)) | Ok(ConsumerMessage::ServerClosedConnection(e)) => {
                Err(e.to_string())
            }
            Ok(ConsumerMessage::ServerCancelled) => Err("the broker cancelled the consumer".into()),
            Ok(_) => Err("the consumer is closed".into()),
            Err(RecvTimeoutError::Timeout) => Ok(None), // no message within the wait
            Err(RecvTimeoutError::Disconnected) => Err("the connection is gone".into()),
        }
    }
    fn ack(&mut self, tag: u64) -> Result<(), String> {
        if let Some(d) = self.pending.remove(&tag) {
            self.consumer.ack(d).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    fn nack(&mut self, tag: u64) -> Result<(), String> {
        if let Some(d) = self.pending.remove(&tag) {
            self.consumer.nack(d, true).map_err(|e| e.to_string())?; // requeue
        }
        Ok(())
    }
    fn reject(&mut self, tag: u64) -> Result<(), String> {
        if let Some(d) = self.pending.remove(&tag) {
            self.consumer.reject(d, false).map_err(|e| e.to_string())?; // no requeue
        }
        Ok(())
    }
}

/// Real sink: a confirm-enabled channel, its confirms, and the messages the
/// broker returns. Publish one `mandatory`, wait for its confirm, report what
/// the broker answered.
struct AmqpPublisher<'a> {
    exchange: Exchange<'a>,
    confirms: Receiver<Confirm>,
    /// The messages no queue took (`basic.return`).
    returns: Receiver<Return>,
    /// The delivery tag of the last publish on this channel: the broker
    /// numbers them from 1.
    published: u64,
}

/// Whether a confirm is the one of the publish numbered `tag`.
fn confirms_tag(payload: ConfirmPayload, tag: u64) -> bool {
    payload.delivery_tag == tag || (payload.multiple && payload.delivery_tag > tag)
}

impl AmqpSink for AmqpPublisher<'_> {
    fn publish(&mut self, body: &[u8], routing_key: &str, properties: AmqpProperties) -> Result<Answer, String> {
        // whatever the exchange and the key: a message no queue takes comes
        // back, and is never lost in silence
        let publish =
            Publish { body, routing_key: routing_key.to_string(), mandatory: true, immediate: false, properties };
        self.exchange.publish(publish).map_err(|e| format!("the publish failed: {e}"))?;
        self.published += 1;
        let deadline = Instant::now() + CONFIRM_WAIT;
        let confirmed = loop {
            match self.confirms.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Confirm::Ack(p)) if confirms_tag(p, self.published) => break true,
                Ok(Confirm::Nack(p)) if confirms_tag(p, self.published) => break false,
                Ok(_) => continue, // an earlier publish's
                Err(RecvTimeoutError::Timeout) => {
                    return Err(format!("no publisher confirm within {}s", CONFIRM_WAIT.as_secs()))
                }
                Err(RecvTimeoutError::Disconnected) => return Err("the channel is closed".into()),
            }
        };
        // the broker returns a mandatory message no queue took (basic.return)
        // before it confirms it (basic.ack), on the same channel
        if let Some(back) = self.returns.try_iter().last() {
            return Ok(Answer::Returned(format!("{} {}", back.reply_code, back.reply_text)));
        }
        Ok(if confirmed { Answer::Confirmed } else { Answer::Refused })
    }
}

fn main() {
    // VEJAS_CLUSTER takes 1, true, 0 or false, as the runtime reads it. Any
    // other value used to read as no: a bridge of a cluster that could not
    // open the lease's bucket ran its queue unleased, while a peer could hold
    // the lease (ADR-0020). It refuses the start.
    if let Err(why) = lease::flag("VEJAS_CLUSTER") {
        eprintln!("[vejas-amqp] {why}");
        std::process::exit(2);
    }
    if let Err(why) = names::here().check() {
        eprintln!("[vejas-amqp] {why}");
        std::process::exit(2);
    }
    // the numbers that the kit reads, within their bounds
    if let Err(why) = vejas_connector::environment::check() {
        eprintln!("[vejas-amqp] {why}");
        std::process::exit(2);
    }
    install_signals();
    let sink = match env("VEJAS_AMQP_MODE").as_deref() {
        Some("sink") => true,
        Some("source") => false,
        _ => {
            eprintln!("[vejas-amqp] VEJAS_AMQP_MODE must be source or sink");
            std::process::exit(2);
        }
    };
    let url = env_or("VEJAS_AMQP_URL", "amqp://guest:guest@127.0.0.1:5672");
    let queue = env("VEJAS_AMQP_QUEUE").unwrap_or_default();
    let subject = match env("VEJAS_AMQP_SUBJECT").or_else(|| env("VEJAS_SUBJECT")) {
        Some(s) => s,
        None => {
            eprintln!("[vejas-amqp] VEJAS_AMQP_SUBJECT required");
            std::process::exit(2);
        }
    };
    let check = if sink { vejas_connector::subject::reads } else { vejas_connector::subject::own };
    if let Err(e) = check(vejas_connector::subject::root(), &subject) {
        eprintln!("[vejas-amqp] VEJAS_AMQP_SUBJECT {e}");
        std::process::exit(2);
    }
    let nats_url = env_or("NATS_URL", "127.0.0.1:4222");
    let durable = env_or("VEJAS_AMQP_DURABLE", "vejas_amqp");
    let stream = names::here().stream.clone();
    let unit = unit_of(env("VEJAS_AMQP_UNIT"), sink, &durable, &subject);

    let sink_settings = SinkSettings {
        unit: unit.clone(),
        durable,
        subject: subject.clone(),
        routing_key: env_or("VEJAS_AMQP_ROUTING_KEY", &queue),
        key_routes: flag("VEJAS_AMQP_KEY_ROUTES"),
        exchange: env("VEJAS_AMQP_EXCHANGE"),
    };
    if sink {
        let s = &sink_settings;
        if let Err(e) = check_sink(s.key_routes, s.exchange.as_deref(), &s.routing_key) {
            eprintln!("[vejas-amqp] {e}");
            std::process::exit(2);
        }
    }

    let js = match bus::connect(&nats_url) {
        Ok(bus) => bus.jetstream(),
        Err(e) => {
            eprintln!("[vejas-amqp] cannot connect to NATS at {nats_url}: {e}");
            std::process::exit(1);
        }
    };

    let result = if sink {
        sink_mode(&js, &url, &stream, &sink_settings)
    } else {
        let source = SourceSettings {
            unit,
            queue,
            subject,
            wait: Duration::from_secs(env("VEJAS_AMQP_WAIT_SECS").and_then(|s| s.parse().ok()).unwrap_or(3)),
            dedupe: flag("VEJAS_AMQP_DEDUPE_MESSAGE_ID"),
        };
        source_mode(&js, &url, &source, flag("VEJAS_AMQP_COMPETING"))
    };
    match result {
        Ok(()) => eprintln!("[vejas-amqp] stopped cleanly"),
        Err(e) => {
            eprintln!("[vejas-amqp] fatal: {e}");
            std::process::exit(1);
        }
    }
}

fn source_mode(js: &bus::JetStream, url: &str, source: &SourceSettings, competing: bool) -> Result<(), String> {
    // Singleton by default (ADR-0026, because order): RabbitMQ round-robins N
    // consumers so competing is duplication-safe, but the queue's order is lost
    // across N — so one consumer holds a lease. VEJAS_AMQP_COMPETING=1 opts out.
    // A lost lease closes the connection and stands by again; the process
    // stays up. With no bucket and no cluster declared it runs unleased; in a
    // cluster (VEJAS_CLUSTER=1) it never does, and stands by until the bucket
    // opens.
    let mut tally = Tally::default();
    if competing {
        return keep_open(url, &alive, |channel| run_source_amqp(channel, js, source, &mut tally, &alive));
    }
    let (key, former) = lease_keys(&source.queue, &source.unit, url);
    loop {
        let held = match lease::stand_by_after(js, &key, &former, "vejas-amqp", alive) {
            Some(lease::Singleton::Leased(held)) => Some(held),
            Some(lease::Singleton::Unleased) => None,
            None => {
                eprintln!("[vejas-amqp] stopped before acquiring the lease");
                return Ok(());
            }
        };
        let source_alive = || alive() && held.as_ref().is_none_or(|l| !l.lost());
        keep_open(url, &source_alive, |channel| run_source_amqp(channel, js, source, &mut tally, &source_alive))?;
        if !alive() || held.is_none() {
            return Ok(());
        }
        // the lease was lost: the connection is closed, and the lease module
        // said so; this instance stands by again
    }
}

fn run_source_amqp(
    channel: &Channel,
    js: &bus::JetStream,
    source: &SourceSettings,
    tally: &mut Tally,
    alive: &dyn Fn() -> bool,
) -> Result<(), Stop> {
    let queue = source.queue.as_str();
    // passive-ish: declare durable so the queue exists; a real recipe may bind it.
    channel
        .queue_declare(queue, QueueDeclareOptions { durable: true, ..Default::default() })
        .map_err(|e| Stop::Open(format!("cannot declare the queue {queue:?}: {e}")))?;
    let consumer = channel
        .basic_consume(queue, ConsumerOptions::default())
        .map_err(|e| Stop::Open(format!("cannot consume the queue {queue:?}: {e}")))?;
    let dedupe = source.dedupe.then_some((source.unit.as_str(), queue));
    let ids = match dedupe {
        Some(_) => format!(", message_id as the id under {}", source.unit),
        None => String::new(),
    };
    eprintln!("[vejas-amqp] source: AMQP {queue} → {} (consume→publish→ack){ids}", source.subject);
    let mut src = AmqpConsumer { consumer, pending: HashMap::new(), dedupe };
    run_source(&mut src, js, source, tally, alive, &mut |pause| rest(pause, alive))
}

fn sink_mode(js: &bus::JetStream, url: &str, stream: &str, sink: &SinkSettings) -> Result<(), String> {
    // Bind (creating if absent) the durable pull consumer on the stream — the
    // runtime owns the stream, but pull_durable only BINDS an existing durable,
    // so a standalone connector must declare it first (idempotent). It outlives
    // the AMQP connections.
    let filter = [sink.subject.clone()];
    let _ = js.create_pull_consumer(stream, &sink.durable, &filter, Duration::ZERO, None);
    let sub = js.pull_durable(stream, &sink.durable, Some(&sink.subject))?;
    let mut tally = Tally::default();
    keep_open(url, &alive, |channel| run_sink_amqp(channel, js, &sub, sink, &mut tally))
}

fn run_sink_amqp(
    channel: &Channel,
    js: &bus::JetStream,
    sub: &bus::Puller,
    sink: &SinkSettings,
    tally: &mut Tally,
) -> Result<(), Stop> {
    let open = |e: amiquip::Error| Stop::Open(e.to_string());
    let exchange = match &sink.exchange {
        Some(name) => channel.exchange_declare_passive(name.as_str()).map_err(|e| {
            Stop::Open(format!("the exchange {name:?} (VEJAS_AMQP_EXCHANGE) is not one the broker has: {e}"))
        })?,
        None => Exchange::direct(channel),
    };
    channel.enable_publisher_confirms().map_err(open)?;
    let confirms = channel.listen_for_publisher_confirms().map_err(open)?;
    let returns = channel.listen_for_returns().map_err(open)?;
    let on = match &sink.exchange {
        Some(name) => format!("exchange {name}"),
        None => "the default exchange".into(),
    };
    eprintln!("[vejas-amqp] sink: {} → AMQP {on} (publish→confirm→ack), dead letters of {}", sink.subject, sink.unit);
    let mut publisher = AmqpPublisher { exchange, confirms, returns, published: 0 };
    run_sink(&mut publisher, js, sub, sink, tally, &alive)
}

/// Open the connection and a channel, run `session` on them, and open them
/// again when they are lost, after a pause that doubles up to MAX_PAUSE. A
/// failure to open them ends the bridge at start only, as does a failure of
/// the bus at any time.
fn keep_open(
    url: &str,
    alive: &dyn Fn() -> bool,
    mut session: impl FnMut(&Channel) -> Result<(), Stop>,
) -> Result<(), String> {
    let mut started = false;
    let mut pause = FIRST_PAUSE;
    while alive() {
        let began = Instant::now();
        let stop = match open(url) {
            Err(e) => Stop::Open(format!("cannot open AMQP at {}: {e}", redact(url))),
            Ok(mut conn) => {
                let ended = match conn.open_channel(None) {
                    Ok(channel) => session(&channel),
                    Err(e) => Err(Stop::Open(format!("cannot open a channel: {e}"))),
                };
                let _ = conn.close();
                match ended {
                    Ok(()) => return Ok(()),
                    Err(stop) => stop,
                }
            }
        };
        let why = match stop {
            Stop::Fatal(e) => return Err(e),
            Stop::Open(e) if !started => return Err(e),
            Stop::Open(e) => e,
            Stop::Lost(e) => {
                started = true;
                e
            }
        };
        if began.elapsed() >= STEADY {
            pause = FIRST_PAUSE;
        }
        eprintln!("[vejas-amqp] {why}; opening the connection again in {:.1}s", pause.as_secs_f32());
        rest(pause, alive);
        pause = (pause * 2).min(MAX_PAUSE);
    }
    Ok(())
}

/// amqps:// → pure-Rust rustls over amiquip's mio stream (ADR-0026 Q1); amqp://
/// → plaintext. Both avoid amiquip's native-tls (openssl-sys) default.
fn open(url: &str) -> Result<Connection, String> {
    if url.starts_with("amqps://") {
        open_tls(url)
    } else {
        Connection::insecure_open(url).map_err(|e| e.to_string())
    }
}

/// The URL as the log shows it: without its password.
fn redact(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else { return url.to_string() };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    match authority.rsplit_once('@') {
        Some((userinfo, host)) if userinfo.contains(':') => {
            let user = userinfo.split_once(':').map_or(userinfo, |(user, _)| user);
            format!("{scheme}://{user}:***@{host}{path}")
        }
        _ => url.to_string(),
    }
}

/// Open an amqps:// connection with pure-Rust rustls TLS (ADR-0026 Q1). Minimal URL
/// parse (amqps://[user:pass@]host[:port][/vhost]); trust roots come from
/// VEJAS_AMQP_TLS_CA (a PEM, e.g. a self-signed broker) or the webpki roots, and the
/// SNI defaults to the URL host (VEJAS_AMQP_TLS_SERVER_NAME overrides).
fn open_tls(url: &str) -> Result<Connection, String> {
    let rest = url.trim_start_matches("amqps://");
    let (userinfo, hostpart) = rest.split_once('@').unwrap_or(("", rest));
    let (user, pass) = match userinfo.split_once(':') {
        Some((u, p)) => (u.to_string(), p.to_string()),
        None if !userinfo.is_empty() => (userinfo.to_string(), String::new()),
        None => ("guest".to_string(), "guest".to_string()),
    };
    let (hostport, vhost) = match hostpart.split_once('/') {
        Some((hp, v)) if !v.is_empty() => (hp, v.to_string()),
        Some((hp, _)) => (hp, "/".to_string()),
        None => (hostpart, "/".to_string()),
    };
    let (host, port) = match hostport.split_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().map_err(|_| "bad port in URL")?),
        None => (hostport.to_string(), 5671),
    };
    let server_name = env("VEJAS_AMQP_TLS_SERVER_NAME").unwrap_or_else(|| host.clone());
    let stream = tls::connect(&host, port, &server_name, env("VEJAS_AMQP_TLS_CA").as_deref())?;
    let options = ConnectionOptions::default().auth(Auth::Plain { username: user, password: pass }).virtual_host(vhost);
    Connection::insecure_open_stream(stream, options, ConnectionTuning::default()).map_err(|e| e.to_string())
}

// ───────────────────────── tests ─────────────────────────
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;

    /// Models an AMQP queue's manual-ack semantics: a delivered-but-unacked message
    /// is redelivered on nack/requeue (or if never acked). Lets the source loop's
    /// no-loss ordering be tested without a broker.
    #[derive(Default)]
    struct FakeSource {
        queue: VecDeque<Vec<u8>>,
        unacked: HashMap<u64, Vec<u8>>,
        next_tag: u64,
        /// What every message carries, and its message_id.
        envelope: Envelope,
        message_id: Option<String>,
        /// How many messages came, and those rejected without a requeue.
        received: usize,
        rejected: Vec<Vec<u8>>,
    }
    impl FakeSource {
        fn with(msgs: &[&str]) -> Self {
            let mut s = FakeSource::default();
            for m in msgs {
                s.queue.push_back(m.as_bytes().to_vec());
            }
            s
        }
    }
    impl AmqpSource for FakeSource {
        fn recv(&mut self, _w: Duration) -> Result<Option<InMsg>, String> {
            match self.queue.pop_front() {
                Some(body) => {
                    self.next_tag += 1;
                    self.received += 1;
                    let tag = self.next_tag;
                    self.unacked.insert(tag, body.clone());
                    Ok(Some(InMsg { body, tag, envelope: self.envelope.clone(), message_id: self.message_id.clone() }))
                }
                None => Ok(None),
            }
        }
        fn ack(&mut self, tag: u64) -> Result<(), String> {
            self.unacked.remove(&tag); // acked = gone for good
            Ok(())
        }
        fn nack(&mut self, tag: u64) -> Result<(), String> {
            if let Some(body) = self.unacked.remove(&tag) {
                self.queue.push_front(body); // requeue
            }
            Ok(())
        }
        fn reject(&mut self, tag: u64) -> Result<(), String> {
            if let Some(body) = self.unacked.remove(&tag) {
                self.rejected.push(body); // to the dead-letter exchange, or gone
            }
            Ok(())
        }
    }

    /// A bus whose server takes `limit` bytes, what a message carries counted
    /// as its headers would be, and whose stream answers as told, then stores.
    struct FakeBus {
        limit: usize,
        answers: RefCell<VecDeque<Result<bus::Stored, bus::Refusal>>>,
        stored: RefCell<Vec<(Vec<u8>, Envelope)>>,
        parked: RefCell<Vec<String>>,
        letters_fail: bool,
    }
    impl FakeBus {
        fn taking(limit: usize) -> FakeBus {
            FakeBus {
                limit,
                answers: RefCell::default(),
                stored: RefCell::default(),
                parked: RefCell::default(),
                letters_fail: false,
            }
        }
        fn answering(self, answers: Vec<Result<bus::Stored, bus::Refusal>>) -> FakeBus {
            FakeBus { answers: RefCell::new(answers.into()), ..self }
        }
    }
    fn beside(envelope: &Envelope) -> usize {
        if envelope.is_empty() {
            return 0;
        }
        let headers: usize = envelope.headers.iter().map(|(name, value)| name.len() + value.len() + 4).sum();
        12 + headers + envelope.id.as_ref().map_or(0, |id| id.len() + 15) + envelope.time.map_or(0, |_| 25)
    }
    impl SourceBus for FakeBus {
        fn max_payload(&self) -> usize {
            self.limit
        }
        fn fits(&self, len: usize, envelope: &Envelope) -> bool {
            len + beside(envelope) <= self.limit
        }
        fn store(&self, _subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
            let answer = self.answers.borrow_mut().pop_front().unwrap_or_else(|| stored(1));
            if answer.is_ok() {
                self.stored.borrow_mut().push((body.to_vec(), envelope.clone()));
            }
            answer
        }
        fn park(&self, unit: &str, subject: &str, why: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String> {
            if self.letters_fail {
                return Err("no stream stores vxdlq.>".into());
            }
            self.parked.borrow_mut().push(format!("{unit} {subject} {size} {from:?}: {why}"));
            Ok(())
        }
    }
    fn stored(sequence: u64) -> Result<bus::Stored, bus::Refusal> {
        Ok(bus::Stored { sequence, duplicate: false })
    }
    fn refused(error: &str, lasting: bool) -> Result<bus::Stored, bus::Refusal> {
        Err(bus::Refusal { error: error.into(), lasting })
    }

    /// The source loop for `rounds` turns: the pauses it took.
    fn run(src: &mut FakeSource, bus: &FakeBus, rounds: usize, tally: &mut Tally) -> Vec<Duration> {
        let source = SourceSettings {
            unit: "connector:vx.in".into(),
            queue: "orders".into(),
            subject: "vx.in".into(),
            wait: Duration::ZERO,
            dedupe: false,
        };
        let turns = Cell::new(0);
        let alive = || {
            turns.set(turns.get() + 1);
            turns.get() <= rounds
        };
        let mut pauses = Vec::new();
        run_source(src, bus, &source, tally, &alive, &mut |pause| pauses.push(pause)).unwrap();
        pauses
    }

    #[test]
    fn a_message_too_large_with_its_headers_goes_without_them_then_alone() {
        let carried = Envelope {
            repeats: Vec::new(),
            key: None,
            headers: vec![("eventType".into(), "e".repeat(40))],
            time: Some(1_000),
            id: Some("amqp:u:q:m-1".into()),
            implicit: true,
            time_from_field: false,
        };
        assert_eq!(beside(&carried), 117);
        let (whole, without, alone) = ("w".repeat(60), "h".repeat(120), "a".repeat(150));
        let mut src = FakeSource::with(&[&whole, &without, &alone]);
        src.envelope = carried.clone();
        let bus = FakeBus::taking(200);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 3, &mut tally);
        let stored = bus.stored.borrow();
        assert_eq!(stored.len(), 3);
        assert_eq!(stored[0].1, carried, "it fits whole");
        let no_headers = Envelope { headers: Vec::new(), implicit: false, ..carried.clone() };
        assert_eq!(stored[1].1, no_headers, "the headers gave way, and the marker with them");
        assert_eq!(stored[2].1, Envelope::default(), "then the time and the id");
        assert_eq!(tally.said, vec![Note::NoHeaders, Note::BodyAlone], "each said once");
        assert!(Note::NoHeaders
            .line("orders")
            .starts_with("a message from orders did not fit on the bus with its headers"));
        assert!(pauses.is_empty() && src.unacked.is_empty() && src.rejected.is_empty());
    }

    #[test]
    fn a_message_the_bus_can_never_store_is_a_letter_without_its_body_and_goes_back_once() {
        let big = "b".repeat(150);
        let mut src = FakeSource::with(&[&big, "small"]);
        src.message_id = Some("m-9".into());
        let bus = FakeBus::taking(100);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 4, &mut tally);
        assert_eq!(src.rejected, vec![big.into_bytes()], "back to the broker, without a requeue");
        assert_eq!(src.received, 2, "it never came again");
        assert!(pauses.is_empty(), "nothing to wait for");
        assert_eq!(
            *bus.parked.borrow(),
            [
                r#"connector:vx.in vx.in 150 [("queue", "orders"), ("message_id", "m-9")]: it is 150 bytes, and the bus takes 100 at most"#
            ]
        );
        assert_eq!(tally.dead, 1);
        assert_eq!(*bus.stored.borrow(), vec![(b"small".to_vec(), Envelope::default())], "the next one is stored");
    }

    #[test]
    fn a_stream_that_refuses_a_message_for_good_is_asked_once_for_its_body_alone() {
        let mut src = FakeSource::with(&["m1", "m2"]);
        src.envelope =
            Envelope { headers: vec![("eventType".into(), "e".into())], implicit: true, ..Envelope::default() };
        // a stream's own size limit takes m1 without its headers; a sealed
        // stream takes nothing of m2
        let bus = FakeBus::taking(1000).answering(vec![
            refused("message size exceeds maximum allowed", true),
            stored(1),
            refused("stream is sealed", true),
            refused("stream is sealed", true),
        ]);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 3, &mut tally);
        assert_eq!(*bus.stored.borrow(), vec![(b"m1".to_vec(), Envelope::default())]);
        assert_eq!(tally.said, vec![Note::BodyAlone]);
        assert_eq!(src.rejected, vec![b"m2".to_vec()]);
        assert!(bus.parked.borrow()[0].ends_with("[(\"queue\", \"orders\")]: stream is sealed"), "{:?}", bus.parked);
        assert!(pauses.is_empty());
    }

    #[test]
    fn a_refusal_that_may_clear_sends_the_message_back_after_a_pause_that_doubles() {
        let full = || refused("maximum messages exceeded", false);
        let mut src = FakeSource::with(&["m1", "m2"]);
        let bus = FakeBus::taking(1000).answering(vec![full(), full(), full(), stored(1), full()]);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 6, &mut tally);
        let ms = Duration::from_millis;
        assert_eq!(pauses, [ms(500), ms(1000), ms(2000), ms(500)], "from half a second again once one is stored");
        assert_eq!(src.received, 6, "m1 four times, m2 twice");
        assert_eq!(bus.stored.borrow().len(), 2);
        assert!(src.rejected.is_empty() && bus.parked.borrow().is_empty());
        // and never more than MAX_PAUSE
        let mut src = FakeSource::with(&["m3"]);
        let bus = FakeBus::taking(1000).answering((0..8).map(|_| full()).collect());
        let pauses = run(&mut src, &bus, 8, &mut tally);
        assert_eq!(pauses[5..], [ms(16_000), MAX_PAUSE, MAX_PAUSE]);
        assert_eq!(src.queue.len(), 1, "still in the queue");
    }

    #[test]
    fn a_message_whose_letter_fails_goes_back_to_the_queue_after_a_pause() {
        let big = "b".repeat(150);
        let mut src = FakeSource::with(&[&big]);
        let bus = FakeBus { letters_fail: true, ..FakeBus::taking(100) };
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 2, &mut tally);
        assert_eq!(pauses.len(), 2);
        assert!(src.rejected.is_empty(), "never let go of without its letter");
        assert_eq!((src.queue.len(), tally.dead), (1, 0));
    }

    #[test]
    fn source_acks_only_after_publish_and_requeues_on_failure() {
        let mut s = FakeSource::with(&["m1"]);
        let m = s.recv(Duration::ZERO).unwrap().unwrap();
        // publish failed → nack/requeue → still available
        s.nack(m.tag).unwrap();
        let again = s.recv(Duration::ZERO).unwrap().unwrap();
        assert_eq!(again.body, b"m1", "nack requeues (no loss)");
        // now publish succeeds → ack → consumed
        s.ack(again.tag).unwrap();
        assert!(s.recv(Duration::ZERO).unwrap().is_none(), "acked message is gone");
    }

    #[test]
    fn source_unacked_message_is_not_lost() {
        let mut s = FakeSource::with(&["a", "b"]);
        let first = s.recv(Duration::ZERO).unwrap().unwrap();
        // crash before ack: the message is still unacked → recovery requeues it
        s.nack(first.tag).unwrap();
        assert_eq!(s.queue.len(), 2, "unacked message returns to the queue");
    }

    /// A broker that answers each publish as told, or has lost the connection.
    #[derive(Default)]
    struct FakeSink {
        delivered: Vec<(Vec<u8>, String)>,
        answer: Option<Answer>,
        calls: usize,
    }
    impl AmqpSink for FakeSink {
        fn publish(&mut self, body: &[u8], routing_key: &str, _properties: AmqpProperties) -> Result<Answer, String> {
            self.calls += 1;
            let answer = self.answer.clone().ok_or("connection closed by the broker")?;
            if answer == Answer::Confirmed {
                self.delivered.push((body.to_vec(), routing_key.to_string()));
            }
            Ok(answer)
        }
    }
    fn answering(answer: Option<Answer>) -> FakeSink {
        FakeSink { answer, ..Default::default() }
    }

    #[test]
    fn sink_confirms_gate_the_bus_ack() {
        let mut ok = answering(Some(Answer::Confirmed));
        assert_eq!(deliver(&mut ok, b"x", "rk", AmqpProperties::default(), 1), Outcome::Ack);
        assert_eq!(ok.delivered, vec![(b"x".to_vec(), "rk".to_string())]);

        // a broker nack: not acked, it comes again when the ack wait runs out,
        // and is never a dead letter
        let mut refused = answering(Some(Answer::Refused));
        for delivered in [1, MAX_DELIVERIES, MAX_DELIVERIES + 3] {
            let outcome = deliver(&mut refused, b"y", "rk", AmqpProperties::default(), delivered);
            assert!(matches!(outcome, Outcome::Leave(_)), "{outcome:?}");
        }
        assert!(refused.delivered.is_empty(), "nack'd publish never delivered");
    }

    #[test]
    fn a_returned_message_goes_again_then_is_a_dead_letter_with_the_reason() {
        let mut sink = answering(Some(Answer::Returned("312 NO_ROUTE".into())));
        for delivered in 1..MAX_DELIVERIES {
            assert_eq!(
                deliver(&mut sink, b"m", "nobody", AmqpProperties::default(), delivered),
                Outcome::Retry("the broker returned it: 312 NO_ROUTE".into())
            );
        }
        match deliver(&mut sink, b"m", "nobody", AmqpProperties::default(), MAX_DELIVERIES) {
            Outcome::DeadLetter(why) => assert!(why.contains("312 NO_ROUTE"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert!(sink.delivered.is_empty());
    }

    #[test]
    fn a_routing_key_past_255_bytes_is_a_dead_letter_at_once() {
        let mut sink = answering(Some(Answer::Confirmed));
        let long = "k".repeat(300);
        match deliver(&mut sink, b"m", &long, AmqpProperties::default(), 1) {
            Outcome::DeadLetter(why) => assert!(why.contains("300 bytes"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(sink.calls, 0, "never sent: the broker would close the connection");
        // 255 bytes still go
        assert_eq!(deliver(&mut sink, b"m", &"k".repeat(255), AmqpProperties::default(), 1), Outcome::Ack);
    }

    #[test]
    fn a_lost_channel_reopens_and_the_message_is_not_acked() {
        let mut lost = answering(None);
        match deliver(&mut lost, b"m", "rk", AmqpProperties::default(), 1) {
            Outcome::Reconnect(why) => assert!(why.contains("closed"), "{why}"),
            other => panic!("{other:?}"),
        }
        // however many times it came: a lost connection is no message's fault
        assert!(matches!(decide(Err("gone".into()), MAX_DELIVERIES + 1), Outcome::Reconnect(_)));
    }

    #[test]
    fn a_confirm_is_matched_to_its_publish() {
        let p = |delivery_tag, multiple| ConfirmPayload { delivery_tag, multiple };
        assert!(confirms_tag(p(3, false), 3));
        assert!(!confirms_tag(p(2, false), 3), "a late confirm of an earlier publish");
        assert!(confirms_tag(p(4, true), 3));
        assert!(!confirms_tag(p(2, true), 3));
    }

    #[test]
    fn key_routes_needs_an_exchange() {
        let refused = check_sink(true, None, "q").unwrap_err();
        assert!(refused.contains("VEJAS_AMQP_EXCHANGE"), "{refused}");
        assert!(check_sink(true, Some("orders"), "q").is_ok());
        assert!(check_sink(false, None, "q").is_ok(), "a fixed routing key on the default exchange, as before");
        assert!(check_sink(false, Some("orders"), "q").is_ok());
        assert!(check_sink(false, None, &"q".repeat(256)).unwrap_err().contains("256 bytes"));
    }

    #[test]
    fn what_a_message_carries_maps_to_its_properties_and_back() {
        let carried = Envelope {
            repeats: Vec::new(),
            key: None,
            headers: vec![("eventType".into(), "order.accepted".into()), ("x-correlation-id".into(), "c-1".into())],
            time: Some(1_795_774_500_123),
            id: Some("VEJAS:42:0:flow:orders".into()),
            implicit: false,
            time_from_field: false,
        };
        let (properties, notes) = properties_of(&carried);
        assert!(notes.is_empty());
        assert_eq!(*properties.timestamp(), Some(1_795_774_500), "AMQP counts seconds");
        assert_eq!(properties.message_id().as_deref(), Some("VEJAS:42:0:flow:orders"));
        let back = envelope_of(&properties, None);
        assert_eq!(back.headers, carried.headers);
        assert_eq!(back.time, Some(1_795_774_500_000), "the milliseconds are AMQP's to lose");
        assert_eq!(back.id, None, "message_id is no id on the bus unless VEJAS_AMQP_DEDUPE_MESSAGE_ID=1");
        assert!(properties_of(&Envelope::default()).0.headers().is_none());
        // a header of the bus's or the runtime's, or one no NATS header can be,
        // stays in AMQP; a value that is no scalar has no text to carry
        let mut table = FieldTable::new();
        table.insert("Nats-Msg-Id".into(), AmqpValue::LongString("forged".into()));
        table.insert("traceparent".into(), AmqpValue::LongString("00-x".into()));
        table.insert("bad name".into(), AmqpValue::LongString("v".into()));
        table.insert("nested".into(), AmqpValue::FieldTable(FieldTable::new()));
        table.insert("retries".into(), AmqpValue::LongInt(3));
        let read = envelope_of(&AmqpProperties::default().with_headers(table), None);
        assert_eq!(read.headers, vec![("retries".to_string(), "3".to_string())]);
    }

    #[test]
    fn the_headers_a_source_lets_in_are_its_own_and_no_sink_sends_them_on() {
        let mut table = FieldTable::new();
        table.insert("eventType".into(), AmqpValue::LongString("order.accepted".into()));
        let came = AmqpProperties::default().with_headers(table).with_timestamp(1_795_774_500);
        let read = envelope_of(&came, None);
        // a flow reads them in envelope.headers
        assert_eq!(read.headers, vec![("eventType".to_string(), "order.accepted".to_string())]);
        assert!(read.implicit);
        // a bare relay to a sink sends the time, and no header of the source's
        let relayed = read.sent_by(carries(false));
        assert!(relayed.headers.is_empty());
        assert_eq!(relayed.time, Some(1_795_774_500_000));
        assert!(properties_of(&relayed).0.headers().is_none());
        assert!(read.not_carried(carries(false)).is_empty(), "nothing a flow set is dropped");
        // a message without headers is no source's own
        assert!(!envelope_of(&AmqpProperties::default().with_timestamp(1), None).implicit);
    }

    #[test]
    fn a_sink_sends_the_headers_a_flow_set_and_not_those_a_source_let_in() {
        let came = |implicit| Envelope {
            repeats: Vec::new(),
            key: Some("c-7".into()),
            headers: vec![("x-forwarded-for".into(), "10.0.0.1".into())],
            time: Some(1_000),
            id: Some("VEJAS:1".into()),
            implicit,
            time_from_field: false,
        };
        // http-in's own request headers: no sink sends them on, and none says it drops them
        let let_in = came(true);
        let sent = let_in.sent_by(carries(false));
        assert!(sent.headers.is_empty());
        assert_eq!((sent.time, sent.id.as_deref(), sent.key.as_deref()), (Some(1_000), Some("VEJAS:1"), None));
        assert_eq!(let_in.not_carried(carries(false)), vec!["key"]);
        assert!(properties_of(&sent).0.headers().is_none());
        // a flow's headers go, and the key goes as the routing key only with KEY_ROUTES
        let set = came(false);
        assert_eq!(set.sent_by(carries(false)).headers, set.headers);
        assert_eq!(set.sent_by(carries(true)).key.as_deref(), Some("c-7"));
        assert!(set.not_carried(carries(true)).is_empty());
    }

    #[test]
    fn an_id_past_255_bytes_goes_as_its_sha256() {
        assert_eq!(short_id("abc"), "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        let long = format!("amqp:connector:vx.orders:orders:{}", "m".repeat(300));
        let with = |id: &str| Envelope { id: Some(id.into()), ..Envelope::default() };
        let (properties, notes) = properties_of(&with(&long));
        let sent = properties.message_id().clone().unwrap();
        assert_eq!(sent, short_id(&long));
        assert!(sent.len() <= SHORT);
        assert_eq!(notes, vec![Note::LongId]);
        assert_eq!(
            properties_of(&with(&long)).0.message_id().as_deref(),
            Some(sent.as_str()),
            "the same id, the same hash"
        );
        assert_ne!(properties_of(&with(&format!("{long}x"))).0.message_id().as_deref(), Some(sent.as_str()));
        // 255 bytes go as they are
        let edge = "i".repeat(SHORT);
        assert_eq!(properties_of(&with(&edge)).0.message_id().as_deref(), Some(edge.as_str()));
    }

    #[test]
    fn a_header_name_past_255_bytes_is_not_sent_and_the_log_says_so() {
        let long = "h".repeat(256);
        let envelope = Envelope {
            headers: vec![(long.clone(), "a".into()), ("eventType".into(), "e".into()), ("x".repeat(300), "b".into())],
            ..Envelope::default()
        };
        let (properties, notes) = properties_of(&envelope);
        let names: Vec<&String> = properties.headers().as_ref().unwrap().keys().collect();
        assert_eq!(names, vec!["eventType"]);
        assert_eq!(notes, vec![Note::LongName], "said once per message");
        assert!(Note::LongName.line("vx.out").contains("are not sent"));
    }

    #[test]
    fn a_time_before_1970_is_not_sent_and_the_log_says_so() {
        let at = |ms| Envelope { time: Some(ms), ..Envelope::default() };
        let (properties, notes) = properties_of(&at(-1));
        assert_eq!(*properties.timestamp(), None);
        assert_eq!(notes, vec![Note::EarlyTime]);
        assert_eq!(
            Note::EarlyTime.line("vx.out"),
            "the time of the messages on vx.out is not sent when it is before 1970: an AMQP timestamp counts seconds from 1970"
        );
        let (properties, notes) = properties_of(&at(0));
        assert_eq!((*properties.timestamp(), notes), (Some(0), vec![]));
        assert!(Note::Key.line("vx.out").starts_with("the key of the messages on vx.out is not sent:"));
        // a note is written once, whatever comes after
        let mut tally = Tally::default();
        tally.say(Note::EarlyTime, "vx.out");
        tally.say(Note::EarlyTime, "vx.out");
        assert_eq!(tally.said, vec![Note::EarlyTime]);
    }

    #[test]
    fn message_id_is_an_id_only_when_asked_and_within_the_unit_and_queue() {
        let with = |id: &str| AmqpProperties::default().with_message_id(id.to_string());
        assert_eq!(envelope_of(&with("m-1"), None).id, None, "off by default");
        assert_eq!(
            envelope_of(&with("m-1"), Some(("connector:vx.orders", "orders"))).id.as_deref(),
            Some("amqp:connector:vx.orders:orders:m-1")
        );
        assert_eq!(envelope_of(&with(""), Some(("u", "q"))).id, None);
        assert_eq!(envelope_of(&with("a\r\nb"), Some(("u", "q"))).id, None, "no header holds a line break");
        assert_eq!(envelope_of(&AmqpProperties::default(), Some(("u", "q"))).id, None);
    }

    #[test]
    fn two_units_reading_copies_of_one_message_store_both() {
        // the same queue name and message_id, on two brokers or vhosts, read by
        // two bridges into two subjects: the stream drops a duplicate across
        // all its subjects, so each id holds its unit
        let a = dedupe_id("connector:twin_a", "orders", "m-1");
        let b = dedupe_id("connector:twin_b", "orders", "m-1");
        assert_ne!(a, b);
        assert_eq!(a, dedupe_id("connector:twin_a", "orders", "m-1"), "one unit: one id, wherever it runs");
        // by default a source is named after its subject, a sink after its durable
        assert_eq!(unit_of(None, false, "vejas_amqp", "vx.site_a.orders"), "connector:vx.site_a.orders");
        assert_eq!(unit_of(None, true, "orders_out", "vx.orders"), "connector:orders_out");
        assert_eq!(unit_of(Some("connector:mine".into()), true, "orders_out", "vx.orders"), "connector:mine");
        assert_ne!(
            dedupe_id(&unit_of(None, false, "d", "vx.site_a.orders"), "orders", "m-1"),
            dedupe_id(&unit_of(None, false, "d", "vx.site_b.orders"), "orders", "m-1")
        );
    }

    #[test]
    fn bridges_of_two_vhosts_or_two_subjects_have_leases_of_their_own() {
        let key = |queue: &str, unit: &str, url: &str| lease_keys(queue, unit, url).0;
        let one = key("orders", "connector:vx.orders", "amqp://u:p@a:5672");
        // the same bridge through another node of its cluster
        assert_eq!(one, key("orders", "connector:vx.orders", "amqps://u:p@b/"));
        assert_ne!(one, key("orders", "connector:vx.orders", "amqp://u:p@a:5672/tenant_b"));
        assert_ne!(one, key("orders", "connector:vx.eu.orders", "amqp://u:p@a:5672"));
        assert_ne!(key("eu.orders", "connector:mine", "amqp://a"), key("eu-orders", "connector:mine", "amqp://a"));
        assert_eq!(lease_keys("eu.orders", "connector:mine", "amqp://a").1, "amqp_source_eu_orders");
    }

    #[test]
    fn the_log_shows_no_password() {
        assert_eq!(redact("amqp://guest:s3cret@127.0.0.1:5672/v2"), "amqp://guest:***@127.0.0.1:5672/v2");
        assert_eq!(redact("amqps://u:p@ss@broker/vh@x"), "amqps://u:***@broker/vh@x");
        assert_eq!(redact("amqp://broker:5672"), "amqp://broker:5672");
        assert_eq!(redact("amqp://user@broker"), "amqp://user@broker");
    }
}
