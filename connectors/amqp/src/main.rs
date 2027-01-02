//! Vejas AMQP 0-9-1 (RabbitMQ) connector (ADR-0026).
//!
//! A first-class bus citizen owning its own NATS client, like the IBM MQ connector
//! (ADR-0023) — but simpler, because AMQP has no two-phase syncpoint: `basic.ack`
//! IS the commit.
//!
//!   source (AMQP→bus): basic_consume (manual ack) → NATS publish (await pub-ack)
//!                      → ack. Crash before the ack → redelivered (no loss).
//!   sink   (bus→AMQP): the crate's sink loop (`Ctx::consume_batches`, as
//!                      `kafka-out`): a batch is published, persistent, and its
//!                      messages are acked on the bus once the broker confirms
//!                      them, which is once they are on disk in a durable
//!                      queue. Crash in between → dup publish; the emit's id
//!                      goes as `message_id` for downstream dedup (ADR-0043).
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
//! VEJAS_AMQP_URL is `amqp[s]://user:password@host:port/vhost`, its user,
//! password and vhost percent-decoded, and takes the parameters `heartbeat`,
//! `connection_timeout` and `channel_max`, no other.
//!
//! Beside VEJAS_AMQP_MODE, _URL, _QUEUE, _SUBJECT, _ROUTING_KEY, _COMPETING,
//! _WAIT_SECS, the TLS settings and VEJAS_STREAM:
//!
//! - VEJAS_AMQP_DURABLE (sink, required): the name of this sink's place on
//!   the bus, one for each sink.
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
//! key that names no queue) comes back from the broker, goes again later, and
//! is a dead letter after 5 deliveries, with the broker's reason (312
//! NO_ROUTE). So is one the broker refuses (`basic.nack`), and one that makes
//! it close the channel. While the broker blocks its publishers, or the
//! connection is away, the sink keeps its messages in hand.
//!
//! A source stores a message with what it carries. When that does not fit on
//! the bus, the headers give way first, and the marker that says they are the
//! source's own with them, then the time and the id; the log says so once. A
//! message the bus can never store (its body alone over the server's limit, a
//! stream's own size limit, a sealed stream) goes back to the broker with
//! `basic.reject` and no requeue, to the queue's dead-letter exchange if it has
//! one, and is a dead letter of the bridge's unit without its body: its queue,
//! `message_id`, size and the reason. One the bus may take later (a full
//! stream, no leader) stays in hand and is tried again after a pause that
//! doubles from half a second up to 30 s; nothing behind it goes before it.
//!
//! When the broker closes the connection or the channel, or they are lost, the
//! bridge opens them again, after half a second, then twice as long each time
//! up to 30 s: a sink's messages that have no answer go again, and one a
//! source had not acked comes again from the broker. Only at start does a
//! failure to open them stop the bridge.
//!
//! amiquip is sync/no-tokio, with its default features off (no openssl-sys):
//! amqps:// runs TLS through rustls over amiquip's mio stream (`tls.rs`). The
//! transactional ordering is exercised against fakes with fault
//! injection, and CI certifies the connector against a real RabbitMQ (the
//! amqp_source and amqp_sink recipes, ADR-0017, and e2e/amqp-carries.sh).

// Every line of this program goes through the masks of its process (`said`).
macro_rules! eprintln {
    ($($line:tt)*) => { vejas_connector::said::line(format_args!($($line)*)) };
}

// The bus, from the connector crate (ADR-0038): one sync API over `async-nats`
// on one small tokio runtime, and no NATS type anywhere else (ADR-0035).
use vejas_connector::bus;
use vejas_connector::dlq;
use vejas_connector::envelope::{self, Carries, Envelope, Sends};
use vejas_connector::environment;
use vejas_connector::lease;
use vejas_connector::names;
use vejas_connector::{drawn_id, secrets_of, store_drawn, Ctx, Gave, Stores, Taken, RUNNING};
mod link;
mod sink;
mod tls;

use link::{Address, Link};
use sink::{Outgoing, Publisher, FIRST_PAUSE, MAX_PAUSE, SHORT};

use amiquip::{
    AmqpProperties, AmqpValue, Channel, Consumer, ConsumerMessage, ConsumerOptions, FieldTable,
};
use crossbeam_channel::RecvTimeoutError;

// Present our rustls-over-mio stream to amiquip as a pollable byte stream (ADR-0026).
impl amiquip::IoStream for tls::RustlsMioStream {}
use std::collections::HashMap;
use std::fmt::Write as _;
use std::os::raw::c_int;
use std::sync::atomic::Ordering;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// When the bridge first saw that it is to stop.
static STOPPING: OnceLock<Instant> = OnceLock::new();
extern "C" fn on_signal(_: c_int) {
    RUNNING.store(false, Ordering::SeqCst);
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
    let alive = RUNNING.load(Ordering::SeqCst);
    if !alive {
        STOPPING.get_or_init(Instant::now);
    }
    alive
}
/// What is left of `VEJAS_STOP_SECS`, and `most` at most: `most` while the
/// bridge runs.
fn left_to_stop(most: Duration) -> Duration {
    let Some(since) = STOPPING.get() else { return most };
    let bound = Duration::from_secs(environment::number("VEJAS_STOP_SECS"));
    bound.saturating_sub(since.elapsed() + Duration::from_millis(200)).min(most)
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}
fn env_or(k: &str, d: &str) -> String {
    env(k).unwrap_or_else(|| d.to_string())
}
/// The messages a source takes from its queue before it acks them.
const PREFETCH: u16 = 64;
/// A connection that lasted this long is opened again from the first pause.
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
    /// The headers that no header of the bus can hold.
    pub left: Vec<String>,
}

/// Source seam — consume with manual ack. The loop acks a message only after the
/// bus confirms it, so a crash in between redelivers (at-least-once). Abstracted so
/// the ordering can be tested against a fake without a live broker. An error is a
/// lost channel or connection: the bridge opens them again, and the broker puts
/// back what was not acked, where it was.
pub trait AmqpSource {
    fn recv(&mut self, wait: Duration) -> Result<Option<InMsg>, String>;
    fn ack(&mut self, tag: u64) -> Result<(), String>;
    /// Back to the broker for good (`basic.reject`, no requeue): to the
    /// queue's dead-letter exchange if it has one, and gone otherwise.
    fn reject(&mut self, tag: u64) -> Result<(), String>;
}

/// The bus, as a source uses it: what [`Stores`] does, and a letter for a
/// message it can never store. Abstracted so the source loop can be tested
/// without a server.
pub trait SourceBus: Stores {
    /// A dead letter without the body: where the message was going, why, its
    /// size and where it came from.
    fn park(&self, unit: &str, subject: &str, why: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String>;
}

impl SourceBus for bus::JetStream {
    fn park(&self, unit: &str, subject: &str, why: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String> {
        dlq::unkept_to_dlq(self, unit, subject, why, size, from)
    }
}

// ───────────────────────── what a message carries ─────────────────────────
/// The headers that are AMQP properties: a source reads each property as its
/// header, and a sink sends the header a flow set as the property. The user id
/// is a source's only: the broker takes it from no one but the user connected.
const PROPERTIES: [&str; 8] = [
    "content-type",
    "content-encoding",
    "amqp-correlation-id",
    "amqp-reply-to",
    "amqp-type",
    "amqp-app-id",
    "amqp-expiration",
    "amqp-priority",
];
const USER_ID: &str = "amqp-user-id";

/// The properties of a message as the headers they go on the bus as, in the
/// order of [`PROPERTIES`], then the user id.
fn property_headers(properties: &AmqpProperties) -> impl Iterator<Item = (&'static str, String)> {
    let values = [
        properties.content_type().clone(),
        properties.content_encoding().clone(),
        properties.correlation_id().clone(),
        properties.reply_to().clone(),
        properties.type_().clone(),
        properties.app_id().clone(),
        properties.expiration().clone(),
        properties.priority().map(|priority| priority.to_string()),
        properties.user_id().clone(),
    ];
    let names = PROPERTIES.into_iter().chain([USER_ID]);
    names.zip(values).filter_map(|(name, value)| Some((name, value?)))
}

/// What an AMQP message carries, as the bus carries it (ADR-0042, point 4): its
/// properties and its application headers as headers, and its `timestamp` in
/// milliseconds. Its `message_id` is the id only with `dedupe`, the bridge's
/// unit and its queue (ADR-0043), as [`dedupe_id`] writes it. With it, the
/// names of what no header of the bus can hold, which stays in AMQP.
fn envelope_of(properties: &AmqpProperties, dedupe: Option<(&str, &str)>) -> (Envelope, Vec<String>) {
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut left = Vec::new();
    for (name, value) in property_headers(properties) {
        match envelope::check_header(name, &value) {
            Ok(()) => headers.push((name.to_string(), value)),
            Err(_) => left.push(name.to_string()),
        }
    }
    for (name, value) in properties.headers().iter().flatten() {
        // a property's name is the property's, and only the broker vouches for
        // a user
        let taken = name.eq_ignore_ascii_case(USER_ID) || headers.iter().any(|(own, _)| own.eq_ignore_ascii_case(name));
        match text_of(value) {
            Some(value) if !taken && envelope::check_header(name, &value).is_ok() => headers.push((name.clone(), value)),
            _ => left.push(name.clone()),
        }
    }
    let id = dedupe.and_then(|(unit, queue)| {
        let message_id = properties.message_id().as_deref().filter(|id| !id.is_empty())?;
        Some(dedupe_id(unit, queue, message_id)).filter(|id| !id.contains(['\r', '\n']))
    });
    // the headers are the source's own, as http-in's request headers are: a
    // flow reads them, and no sink sends them on unless a flow sets them
    let implicit = !headers.is_empty();
    let envelope = Envelope {
        repeats: Vec::new(),
        key: None,
        headers,
        time: properties.timestamp().and_then(|secs| i64::try_from(secs).ok()).map(|secs| secs.saturating_mul(1000)),
        id,
        implicit,
        // the message's own timestamp property
        time_from_field: false,
    };
    (envelope, left)
}

/// The text of an application header: a number as its digits, a list or a
/// table as JSON, bytes as `hex:` and theirs. None for a header without a value.
fn text_of(value: &AmqpValue) -> Option<String> {
    Some(match value {
        AmqpValue::LongString(text) => text.clone(),
        AmqpValue::Void => return None,
        AmqpValue::ByteArray(bytes) => hex("hex:", bytes),
        AmqpValue::DecimalValue(decimal) => digits(decimal.scale, decimal.value),
        AmqpValue::Timestamp(n) => n.to_string(),
        AmqpValue::Float(n) => n.to_string(),
        AmqpValue::Double(n) => n.to_string(),
        other => json_of(other).to_string(),
    })
}

/// A value inside a list or a table, as JSON.
fn json_of(value: &AmqpValue) -> serde_json::Value {
    use serde_json::Value;
    match value {
        AmqpValue::Boolean(b) => Value::from(*b),
        AmqpValue::ShortShortInt(n) => Value::from(*n),
        AmqpValue::ShortShortUInt(n) => Value::from(*n),
        AmqpValue::ShortInt(n) => Value::from(*n),
        AmqpValue::ShortUInt(n) => Value::from(*n),
        AmqpValue::LongInt(n) => Value::from(*n),
        AmqpValue::LongUInt(n) => Value::from(*n),
        AmqpValue::LongLongInt(n) => Value::from(*n),
        AmqpValue::Timestamp(n) => Value::from(*n),
        // no number of JSON for these two when they are not finite: null
        AmqpValue::Float(n) => Value::from(*n),
        AmqpValue::Double(n) => Value::from(*n),
        AmqpValue::DecimalValue(decimal) => {
            let digits = digits(decimal.scale, decimal.value);
            digits.parse().map_or(Value::String(digits), Value::Number)
        }
        AmqpValue::LongString(text) => Value::from(text.as_str()),
        AmqpValue::ByteArray(bytes) => Value::from(hex("hex:", bytes)),
        AmqpValue::FieldArray(list) => list.iter().map(json_of).collect(),
        AmqpValue::FieldTable(table) => Value::Object(table.iter().map(|(name, v)| (name.clone(), json_of(v))).collect()),
        AmqpValue::Void => Value::Null,
    }
}

/// A decimal as its digits: `value` with `scale` of them after the point.
fn digits(scale: u8, value: u32) -> String {
    let scale = usize::from(scale);
    let mut digits = format!("{value:0>width$}", width = scale + 1);
    if scale > 0 {
        digits.insert(digits.len() - scale, '.');
    }
    digits
}

/// `prefix`, then the hexadecimal of `bytes`.
fn hex(prefix: &str, bytes: &[u8]) -> String {
    let mut text = String::with_capacity(prefix.len() + 2 * bytes.len());
    text.push_str(prefix);
    for byte in bytes {
        let _ = write!(text, "{byte:02x}");
    }
    text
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
    /// A header `CC` or `BCC`, which RabbitMQ reads as routing keys.
    Routing,
    /// A header whose name is past AMQP's 255 bytes.
    LongName,
    /// A header that is a property, with a value AMQP has no place for.
    Property,
    /// A header `amqp-user-id`, which the broker takes from nobody.
    UserId,
    /// A time before 1970.
    EarlyTime,
    /// An id past AMQP's 255 bytes, which goes hashed.
    LongId,
    /// A source's message that did not fit on the bus with all it carries.
    Gave(Gave),
}

impl Note {
    /// The line for the messages on `subject`, or from the queue a source reads.
    fn line(self, subject: &str) -> String {
        match self {
            Note::Gave(gave) => gave.line(subject),
            Note::Key => format!(
                "the key of the messages on {subject} is not sent: AMQP has a place for it in the routing key only, which VEJAS_AMQP_KEY_ROUTES=1 asks for"
            ),
            Note::Routing => format!(
                "the headers CC and BCC of the messages on {subject} are not sent: RabbitMQ reads them as lists of routing keys"
            ),
            Note::LongName => format!(
                "the headers of the messages on {subject} whose name is over {SHORT} bytes are not sent: AMQP holds a header name in {SHORT}"
            ),
            Note::Property => format!(
                "a header amqp-* or content-* of the messages on {subject} is not sent when AMQP has no place for its value: a property holds {SHORT} bytes, and amqp-priority is a whole number from 0 to 255"
            ),
            Note::UserId => format!(
                "the header {USER_ID} of the messages on {subject} is not sent: the broker takes a message's user from nobody but the user that is connected"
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
    // persistent: the broker confirms it once it is on disk, and keeps it
    let mut properties = AmqpProperties::default().with_delivery_mode(2);
    let mut notes = Vec::new();
    let mut table = FieldTable::new();
    for (name, value) in &envelope.headers {
        let property = PROPERTIES.iter().find(|property| name.eq_ignore_ascii_case(property));
        if let Some(property) = property {
            match with_property(properties.clone(), property, value) {
                Some(with) => properties = with,
                None => notes.push(Note::Property),
            }
        } else if name.eq_ignore_ascii_case(USER_ID) {
            notes.push(Note::UserId);
        } else if name == "CC" || name == "BCC" {
            notes.push(Note::Routing);
        } else if name.len() > SHORT {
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

/// `properties` with the one that the header `name` of [`PROPERTIES`] is, or
/// None when AMQP has no place for `value`.
fn with_property(properties: AmqpProperties, name: &str, value: &str) -> Option<AmqpProperties> {
    if value.len() > SHORT {
        return None;
    }
    let text = value.to_string();
    Some(match name {
        "content-type" => properties.with_content_type(text),
        "content-encoding" => properties.with_content_encoding(text),
        "amqp-correlation-id" => properties.with_correlation_id(text),
        "amqp-reply-to" => properties.with_reply_to(text),
        "amqp-type" => properties.with_type_(text),
        "amqp-app-id" => properties.with_app_id(text),
        "amqp-expiration" => properties.with_expiration(text),
        "amqp-priority" => properties.with_priority(value.parse().ok()?),
        _ => return None,
    })
}

/// What goes as `message_id` for an id past AMQP's 255 bytes: `sha256:` and the
/// hex of its SHA-256, the same for the same id, so that a consumer downstream
/// still drops a duplicate.
fn short_id(id: &str) -> String {
    hex("sha256:", ring::digest::digest(&ring::digest::SHA256, id.as_bytes()).as_ref())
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

/// Why a loop ended before it was asked to stop.
#[derive(Debug)]
enum Stop {
    /// Opening the channel or what it works on failed.
    Open(String),
    /// The channel or the connection is lost.
    Lost(String),
}

/// What a bridge keeps across connections: the notes it wrote, and its counts.
#[derive(Default)]
struct Tally {
    said: Vec<Note>,
    /// The names of the headers a source left in AMQP.
    left: Vec<String>,
    /// The messages a source stored or wrote a letter of.
    done: u64,
    /// The connections lost in a row with none of them.
    lost: u32,
    /// The dead letters a source wrote.
    dead: u64,
    /// A source's copies the stream dropped for a duplicate.
    duplicates: u64,
}

/// How many names of headers left in AMQP a bridge says: they come from
/// outside, and could be a new one with each message.
const NAMES_SAID: usize = 32;

/// After this many connections lost in a row without one message stored, the
/// line says that the queue may be stuck.
const STUCK: u32 = 5;

impl Tally {
    /// The line of a lost connection, which stored something or not: `why`, and
    /// after [`STUCK`] that stored nothing, what may be in the way.
    fn lost(&mut self, why: String, stored: bool, queue: &str) -> String {
        self.lost = if stored { 0 } else { self.lost.saturating_add(1) };
        if self.lost < STUCK {
            return why;
        }
        format!(
            "{why}; the connection was lost {} times in a row without one message stored from the queue {queue:?}: its first message may be one that the client cannot read",
            self.lost
        )
    }

    /// A header of a message from `queue` that stays in AMQP, said once.
    fn leave(&mut self, name: &str, queue: &str) {
        if self.left.len() < NAMES_SAID && !self.left.iter().any(|said| said == name) {
            self.left.push(name.to_string());
            // quoted: a line break must not forge a log line
            eprintln!(
                "[vejas-amqp] the header {name:?} of the messages from {queue} is not on the bus: a name of the bus's or the runtime's, one that a property has, or a value no header holds"
            );
        }
    }

    fn say(&mut self, note: Note, subject: &str) {
        if !self.said.contains(&note) {
            self.said.push(note);
            eprintln!("[vejas-amqp] {}", note.line(subject));
        }
    }
}

/// What a sink is set to do.
struct SinkSettings {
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
/// bus may take later stays in hand, so that nothing behind it goes before it:
/// it is tried again after a pause, which `pause_for` takes, doubled each time.
/// At a stop it is not acked, and the broker puts it back where it was.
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
        let drawn = msg.envelope.id.is_none().then(|| drawn_id(&format!("amqp:{}:{}", source.unit, source.queue)));
        let mut again = false;
        while let Some(why) = hand_over(src, bus, source, &msg, drawn.as_deref(), again, tally)? {
            again = true;
            eprintln!(
                "[vejas-amqp] a message from {} is not stored: {why}; it stays in hand, nothing behind it goes before it, and it is tried again in {:.1}s",
                source.queue,
                pause.as_secs_f32()
            );
            pause_for(pause);
            pause = (pause * 2).min(MAX_PAUSE);
            if !alive() {
                return Ok(());
            }
        }
        pause = FIRST_PAUSE;
    }
    Ok(())
}

/// Store `msg`, under the id `drawn` for it when it has none, and ack it, or
/// write its dead letter and give it back for good. Some says why neither could
/// be done for now; `again` says that it was tried before.
fn hand_over(
    src: &mut dyn AmqpSource,
    bus: &dyn SourceBus,
    source: &SourceSettings,
    msg: &InMsg,
    drawn: Option<&str>,
    again: bool,
    tally: &mut Tally,
) -> Result<Option<String>, Stop> {
    let refused = match store(bus, source, msg, drawn, tally) {
        Ok(stored) => {
            // a drawn id is this message's alone: the stream holds a try of it
            if stored.duplicate && drawn.is_none() && again {
                eprintln!(
                    "[vejas-amqp] the stream holds {} already, from a try before this one or from a copy: it is not stored again",
                    msg.envelope.id.as_deref().unwrap_or("?")
                );
            } else if stored.duplicate && drawn.is_none() {
                tally.duplicates += 1;
                eprintln!(
                    "[vejas-amqp] a copy of {} is not stored: the stream holds that id already ({} duplicate{} so far)",
                    msg.envelope.id.as_deref().unwrap_or("?"),
                    tally.duplicates,
                    if tally.duplicates == 1 { "" } else { "s" }
                );
            }
            src.ack(msg.tag).map_err(Stop::Lost)?; // bus durable → ack the broker
            tally.done += 1;
            return Ok(None);
        }
        Err(refused) => refused,
    };
    if !refused.lasting {
        return Ok(Some(format!("the bus did not take it ({refused})")));
    }
    let size = msg.body.len();
    let mut from = vec![("queue", source.queue.as_str())];
    if let Some(id) = msg.message_id.as_deref() {
        from.push(("message_id", id));
    }
    if let Err(e) = bus.park(&source.unit, &source.subject, &refused.error, size, &from) {
        return Ok(Some(format!("it can never be stored on the bus ({refused}), and its dead letter failed ({e})")));
    }
    // the letter first, as a sink acks a message once its letter is stored
    src.reject(msg.tag).map_err(Stop::Lost)?;
    tally.done += 1;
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
    Ok(None)
}

/// Store a message on the bus, with what of its envelope fits
/// ([`store_drawn`]). The log says once what gave way.
fn store(
    bus: &dyn SourceBus,
    source: &SourceSettings,
    msg: &InMsg,
    drawn: Option<&str>,
    tally: &mut Tally,
) -> Result<bus::Stored, bus::Refusal> {
    for name in &msg.left {
        tally.leave(name, &source.queue);
    }
    let (stored, gave) = store_drawn(bus, &source.subject, &msg.body, &msg.envelope, drawn)?;
    if let Some(gave) = gave {
        tally.say(Note::Gave(gave), &source.queue);
    }
    Ok(stored)
}

/// Sleep for `pause`, and wake early when the bridge is asked to stop.
fn rest(pause: Duration, alive: &dyn Fn() -> bool) {
    let until = Instant::now() + pause;
    while alive() && Instant::now() < until {
        std::thread::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(100)));
    }
}

/// A message as it goes to the broker: its properties, and its routing key,
/// which is its own key only with VEJAS_AMQP_KEY_ROUTES=1.
fn outgoing<'a>(taken: &Taken<'a>, settings: &SinkSettings, tally: &mut Tally) -> Outgoing<'a> {
    let key = taken.envelope.key.as_deref();
    if key.is_some() && !settings.key_routes {
        // never in silence (ADR-0043, point 3)
        tally.say(Note::Key, &settings.subject);
    }
    let (properties, notes) = properties_of(taken.envelope);
    for note in notes {
        tally.say(note, &settings.subject);
    }
    let routing_key = key.filter(|_| settings.key_routes).unwrap_or(&settings.routing_key).to_string();
    Outgoing { body: taken.data, routing_key, properties }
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
                let (envelope, left) = envelope_of(&d.properties, self.dedupe);
                let message_id = d.properties.message_id().clone();
                self.pending.insert(tag, d);
                Ok(Some(InMsg { body, tag, envelope, message_id, left }))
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
    fn reject(&mut self, tag: u64) -> Result<(), String> {
        if let Some(d) = self.pending.remove(&tag) {
            self.consumer.reject(d, false).map_err(|e| e.to_string())?; // no requeue
        }
        Ok(())
    }
}

/// The passwords that no line shows: those of `VEJAS_AMQP_URL`, as written
/// and decoded, and of `NATS_URL`, a token too.
static SECRETS: OnceLock<Vec<String>> = OnceLock::new();

fn mask(line: &str) -> String {
    let secrets = SECRETS.get().map_or(&[][..], Vec::as_slice);
    secrets.iter().fold(line.to_string(), |line, secret| line.replace(secret.as_str(), "***"))
}

/// A setting that takes 1, true, 0 or false: another value stops the start.
fn switch(name: &str) -> bool {
    lease::flag(name).unwrap_or_else(|why| refuse(&why))
}

fn refuse(why: &str) -> ! {
    eprintln!("[vejas-amqp] {why}");
    std::process::exit(2);
}

/// A sink's durable, which it does not start without.
fn durable_of(named: Option<String>) -> Result<String, String> {
    named.ok_or_else(|| {
        "VEJAS_AMQP_DURABLE is required: the name of this sink's place on the bus, one for each sink (a sink that ran without it reads on with VEJAS_AMQP_DURABLE=vejas_amqp)".into()
    })
}

/// The numbers of the table that this bridge reads itself.
const OWN_NUMBERS: [&str; 2] = ["VEJAS_AMQP_WAIT_SECS", "VEJAS_STOP_SECS"];

fn main() {
    // before the first line: no password is written
    let url = env_or("VEJAS_AMQP_URL", "amqp://guest:guest@127.0.0.1:5672");
    let nats_url = vejas_connector::bus_url!();
    let written = env("VEJAS_AMQP_URL").unwrap_or_default();
    let _ = SECRETS.set(secrets_of(&[(&written, false), (&nats_url, true)]));
    vejas_connector::said::mask_with(mask);
    // VEJAS_CLUSTER takes 1, true, 0 or false, as the runtime reads it. Any
    // other value used to read as no: a bridge of a cluster that could not
    // open the lease's bucket ran its queue unleased, while a peer could hold
    // the lease (ADR-0020). It refuses the start.
    if let Err(why) = lease::flag("VEJAS_CLUSTER") {
        refuse(&why);
    }
    if let Err(why) = names::here().check() {
        refuse(&why);
    }
    // the numbers that are read, within their bounds
    if let Err(why) = environment::check_with(&OWN_NUMBERS) {
        refuse(&why);
    }
    install_signals();
    let sink = match env("VEJAS_AMQP_MODE").as_deref() {
        Some("sink") => true,
        Some("source") => false,
        _ => refuse("VEJAS_AMQP_MODE must be source or sink"),
    };
    let queue = env("VEJAS_AMQP_QUEUE").unwrap_or_default();
    let subject = match env("VEJAS_AMQP_SUBJECT").or_else(|| env("VEJAS_SUBJECT")) {
        Some(s) => s,
        None => refuse("VEJAS_AMQP_SUBJECT required"),
    };
    if !sink && queue.is_empty() {
        refuse("VEJAS_AMQP_QUEUE is required: the queue the source reads, which its owner makes");
    }
    let check = if sink { vejas_connector::subject::reads } else { vejas_connector::subject::own };
    if let Err(e) = check(vejas_connector::subject::root(), &subject) {
        refuse(&format!("VEJAS_AMQP_SUBJECT {e}"));
    }
    let server_name = env("VEJAS_AMQP_TLS_SERVER_NAME");
    let address = Address::read(&url, server_name, env("VEJAS_AMQP_TLS_CA")).unwrap_or_else(|why| refuse(&why));
    let (key_routes, dedupe, competing) = (
        switch("VEJAS_AMQP_KEY_ROUTES"),
        switch("VEJAS_AMQP_DEDUPE_MESSAGE_ID"),
        switch("VEJAS_AMQP_COMPETING"),
    );
    let durable = sink.then(|| durable_of(env("VEJAS_AMQP_DURABLE")).unwrap_or_else(|why| refuse(&why)));
    let unit = unit_of(env("VEJAS_AMQP_UNIT"), sink, durable.as_deref().unwrap_or_default(), &subject);
    let ctx = Ctx { durable_as: durable, ..Ctx::bridge(unit.clone(), nats_url) };

    let result = if sink {
        let settings = SinkSettings {
            subject,
            routing_key: env_or("VEJAS_AMQP_ROUTING_KEY", &queue),
            key_routes,
            exchange: env("VEJAS_AMQP_EXCHANGE"),
        };
        if let Err(e) = check_sink(key_routes, settings.exchange.as_deref(), &settings.routing_key) {
            refuse(&e);
        }
        sink_mode(&ctx, address, &url, &settings)
    } else {
        let source = SourceSettings {
            unit,
            queue,
            subject,
            wait: Duration::from_secs(environment::number("VEJAS_AMQP_WAIT_SECS")),
            dedupe,
        };
        match bus::connect(&ctx.nats_url) {
            Ok(bus) => source_mode(&bus.jetstream(), &url, &address, &source, competing),
            Err(e) => Err(format!("cannot connect to NATS at {}: {e}", ctx.nats_url)),
        }
    };
    // of what the sink did not finish, what the stream holds no more
    vejas_connector::left::last_look(Duration::ZERO);
    match result {
        Ok(()) => eprintln!("[vejas-amqp] stopped cleanly"),
        Err(e) => {
            eprintln!("[vejas-amqp] fatal: {e}");
            std::process::exit(1);
        }
    }
}

fn source_mode(
    js: &bus::JetStream,
    url: &str,
    address: &Address,
    source: &SourceSettings,
    competing: bool,
) -> Result<(), String> {
    // Singleton by default (ADR-0026, because order): RabbitMQ round-robins N
    // consumers so competing is duplication-safe, but the queue's order is lost
    // across N — so one consumer holds a lease. VEJAS_AMQP_COMPETING=1 opts out.
    // A lost lease closes the connection and stands by again; the process
    // stays up. With no bucket and no cluster declared it runs unleased; in a
    // cluster (VEJAS_CLUSTER=1) it never does, and stands by until the bucket
    // opens.
    let mut tally = Tally::default();
    // whether this source has run, or has stood by: a broker that cannot be
    // reached then does not end it
    let mut started = false;
    let queue = source.queue.clone();
    let ready = move |channel: &Channel| ready_to_read(channel, &queue);
    let mut session = |channel: &Channel, alive: &dyn Fn() -> bool| {
        let done = tally.done;
        run_source_amqp(channel, js, source, &mut tally, alive).map_err(|stop| match stop {
            Stop::Lost(why) => Stop::Lost(tally.lost(why, tally.done > done, &source.queue)),
            open => open,
        })
    };
    if competing {
        return keep_open(address, url, &alive, &mut started, &ready, |channel| session(channel, &alive));
    }
    let (key, former) = lease_keys(&source.queue, &source.unit, url);
    loop {
        let asked = Instant::now();
        let held = match lease::stand_by_after(js, &key, &former, "vejas-amqp", alive, |_| {}) {
            Some(lease::Singleton::Leased(held)) => Some(held),
            Some(lease::Singleton::Unleased) => None,
            None => {
                eprintln!("[vejas-amqp] stopped before acquiring the lease");
                return Ok(());
            }
        };
        // another held the lease: this one takes over from a source that ran
        started |= asked.elapsed() >= STOOD_BY;
        let source_alive = || alive() && held.as_ref().is_none_or(|l| !l.lost());
        keep_open(address, url, &source_alive, &mut started, &ready, |channel| session(channel, &source_alive))?;
        if !alive() || held.is_none() {
            return Ok(());
        }
        // the lease was lost: the connection is closed, and the lease module
        // said so; this instance stands by again
    }
}

/// A lease that was not to be had for this long was held by another instance.
const STOOD_BY: Duration = Duration::from_secs(2);

/// What a source asks of its channel before it reads: a bound on what it holds
/// unacked, and that the queue is there. The queue is its owner's: the source
/// makes none and changes none.
fn ready_to_read(channel: &Channel, queue: &str) -> Result<(), String> {
    channel.qos(0, PREFETCH, false).map_err(|e| format!("cannot bound what the source takes: {e}"))?;
    channel
        .queue_declare_passive(queue)
        .map_err(|e| format!("cannot read the queue {queue:?}, which its owner makes and the source does not: {e}"))?;
    Ok(())
}

fn run_source_amqp(
    channel: &Channel,
    js: &bus::JetStream,
    source: &SourceSettings,
    tally: &mut Tally,
    alive: &dyn Fn() -> bool,
) -> Result<(), Stop> {
    let queue = source.queue.as_str();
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

/// The sink, on the crate's loop for one that delivers in batches. A broker
/// that cannot be reached at the start ends the bridge; later the sink holds.
fn sink_mode(ctx: &Ctx, address: Address, url: &str, sink: &SinkSettings) -> Result<(), String> {
    let mut publisher = Publisher::new(Link::new(address, sink.exchange.clone()));
    let stops = || !alive();
    match sink::Broker::ready(&mut publisher.broker, &stops) {
        Ok(true) => {}
        Ok(false) => return Ok(()),
        Err(e) => return Err(format!("cannot open AMQP at {}: {e}", redact(url))),
    }
    let on = match &sink.exchange {
        Some(name) => format!("exchange {name}"),
        None => "the default exchange".into(),
    };
    eprintln!("[vejas-amqp] sink: {} → AMQP {on} (publish→confirm→ack), dead letters of {}", sink.subject, ctx.name);
    let cannot = |e: String| format!("cannot connect to NATS at {}: {e}", ctx.nats_url);
    let (js, says) = (ctx.jetstream().map_err(cannot)?, format!("[{}]", ctx.name));
    let mut tally = Tally::default();
    let parts = Sends::Parts(carries(true));
    let ran = ctx.consume_batches(&sink.subject, parts, sink::BATCH, sink::BATCH_BYTES, |taken, ours, kept, until_told, read| {
        // a stop gives nothing back while its answers are waited for, and the
        // process does not leave before the bus was told what became of them
        *until_told = Some(Box::new(kept.busy()));
        let holder = ctx.holder(&js, read, &says, ours);
        let messages: Vec<Outgoing> = taken.iter().map(|t| outgoing(t, sink, &mut tally)).collect();
        // a second of the bound is left to tell the bus, and to close
        let bound = Duration::from_secs(environment::number("VEJAS_STOP_SECS")).saturating_sub(Duration::from_millis(1500));
        let stop = sink::Stop { told: &stops, bound: bound.max(Duration::from_millis(500)) };
        (publisher.deliver(&holder, ctx.service(), taken, &messages, stop), Ok(()))
    });
    publisher.broker.close(left_to_stop(link::CLOSE_WAIT));
    ran
}

/// Open the connection and a channel that is `ready`, run `session` on them,
/// and open them again when they are lost, after a pause that doubles up to
/// MAX_PAUSE. A failure to open them ends the bridge only if `started` is
/// false: before anything ran.
fn keep_open(
    address: &Address,
    url: &str,
    alive: &dyn Fn() -> bool,
    started: &mut bool,
    ready: &(impl Fn(&Channel) -> Result<(), String> + Clone + Send + 'static),
    mut session: impl FnMut(&Channel) -> Result<(), Stop>,
) -> Result<(), String> {
    let mut pause = FIRST_PAUSE;
    let cannot = |e: String| Stop::Open(format!("cannot open AMQP at {}: {e}", redact(url)));
    while alive() {
        let began = Instant::now();
        let mut open = None;
        let ended = match link::open(address, &|| !alive(), ready.clone()) {
            Ok(None) => return Ok(()),
            Err(e) => Err(cannot(e)),
            Ok(Some((channel, connection))) => {
                let ended = session(&channel);
                open = Some((channel, connection));
                ended
            }
        };
        let close = |open: Option<(Channel, amiquip::Connection)>| {
            if let Some((channel, connection)) = open {
                link::close(Some(channel), connection, left_to_stop(link::CLOSE_WAIT));
            }
        };
        let why = match after(ended, started) {
            Ok(Some(why)) => why,
            over => {
                close(open);
                return over.map(drop);
            }
        };
        if began.elapsed() >= STEADY {
            pause = FIRST_PAUSE;
        }
        eprintln!("[vejas-amqp] {why}; opening the connection again in {:.1}s", pause.as_secs_f32());
        close(open);
        rest(pause, alive);
        pause = (pause * 2).min(MAX_PAUSE);
    }
    Ok(())
}

/// What follows an opening and its session: why to open again, None when the
/// session is over, or what ends the bridge. A session that ran, however it
/// ended, sets `started`.
fn after(ended: Result<(), Stop>, started: &mut bool) -> Result<Option<String>, String> {
    match ended {
        Ok(()) => {
            *started = true;
            Ok(None)
        }
        Err(Stop::Open(e)) if !*started => Err(e),
        Err(Stop::Open(e)) => Ok(Some(e)),
        Err(Stop::Lost(e)) => {
            *started = true;
            Ok(Some(e))
        }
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

// ───────────────────────── tests ─────────────────────────
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;

    #[test]
    fn every_number_read_here_is_refused_at_the_start() {
        let code = include_str!("main.rs").split("mod tests {").next().unwrap();
        let read = code.split("environment::number(\"").skip(1).filter_map(|after| after.split('"').next());
        for name in read {
            assert!(OWN_NUMBERS.contains(&name), "{name}");
        }
    }

    #[test]
    fn a_source_that_ran_goes_on_trying_a_broker_that_it_cannot_reach() {
        let mut started = false;
        let unreachable = || Err(Stop::Open("unreachable".into()));
        assert_eq!(after(unreachable(), &mut started), Err("unreachable".to_string()));
        // a session that ends on a lost lease, then an opening that fails
        assert_eq!(after(Ok(()), &mut started), Ok(None));
        assert_eq!(after(unreachable(), &mut started), Ok(Some("unreachable".to_string())));
    }

    /// Models an AMQP queue's manual-ack semantics: a delivered message is the
    /// consumer's until it acks or rejects it. Lets the source loop's no-loss
    /// ordering be tested without a broker.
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
                    let (envelope, message_id) = (self.envelope.clone(), self.message_id.clone());
                    Ok(Some(InMsg { body, tag, envelope, message_id, left: Vec::new() }))
                }
                None => Ok(None),
            }
        }
        fn ack(&mut self, tag: u64) -> Result<(), String> {
            self.unacked.remove(&tag); // acked = gone for good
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
        /// How many of the next tries it stores and answers nothing to.
        unanswered: Cell<usize>,
    }
    impl FakeBus {
        fn taking(limit: usize) -> FakeBus {
            FakeBus {
                limit,
                answers: RefCell::default(),
                stored: RefCell::default(),
                parked: RefCell::default(),
                letters_fail: false,
                unanswered: Cell::new(0),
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
    impl Stores for FakeBus {
        fn max_payload(&self) -> usize {
            self.limit
        }
        fn fits(&self, len: usize, envelope: &Envelope) -> bool {
            len + beside(envelope) <= self.limit
        }
        fn store(&self, _subject: &str, body: &[u8], envelope: &Envelope) -> Result<bus::Stored, bus::Refusal> {
            if self.unanswered.get() > 0 {
                self.unanswered.set(self.unanswered.get() - 1);
                self.stored.borrow_mut().push((body.to_vec(), envelope.clone()));
                return refused("no answer in time", false);
            }
            let answer = self.answers.borrow_mut().pop_front().unwrap_or_else(|| stored(1));
            if answer.is_ok() {
                self.stored.borrow_mut().push((body.to_vec(), envelope.clone()));
            }
            answer
        }
    }
    impl SourceBus for FakeBus {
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

    /// A try that got no answer may be stored: the next ones of the message in
    /// hand have its id, and another message has another.
    #[test]
    fn every_try_of_a_message_in_hand_has_one_id_and_the_next_message_another() {
        let mut src = FakeSource::with(&["m1", "m2"]);
        let bus = FakeBus::taking(1000);
        bus.unanswered.set(2);
        run(&mut src, &bus, 8, &mut Tally::default());
        let ids: Vec<_> = bus.stored.borrow().iter().map(|(_, envelope)| envelope.id.clone()).collect();
        assert_eq!(ids.len(), 4);
        let first = ids[0].clone().expect("an id");
        assert!(first.starts_with("amqp:connector:vx.in:orders:"), "{first}");
        assert_eq!(ids[1..3], [Some(first.clone()), Some(first.clone())]);
        assert!(ids[3].as_ref().is_some_and(|next| *next != first), "{ids:?}");
    }

    /// A try that the stream had taken is no copy that the broker gave.
    #[test]
    fn a_try_that_the_stream_had_taken_is_not_counted_as_a_copy() {
        let mut src = FakeSource::with(&["m1", "m2"]);
        src.envelope.id = Some("amqp:connector:vx.in:orders:own".into());
        let held = |sequence| Ok(bus::Stored { sequence, duplicate: true });
        let bus = FakeBus::taking(1000).answering(vec![refused("no answer in time", false), held(1), held(1)]);
        let mut tally = Tally::default();
        run(&mut src, &bus, 8, &mut tally);
        // the second message, at its first try, is a copy that the broker gave
        assert_eq!((tally.duplicates, tally.done), (1, 2));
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
        assert_eq!(tally.said, vec![Note::Gave(Gave::Headers), Note::Gave(Gave::AllButBody)], "each said once");
        assert!(Note::Gave(Gave::Headers)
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
        let stored = bus.stored.borrow();
        assert_eq!(stored.len(), 1, "the next one is stored");
        assert_eq!((&stored[0].0[..], stored[0].1.id.is_some()), (&b"small"[..], true));
        assert_eq!(Envelope { id: None, ..stored[0].1.clone() }, Envelope::default());
    }

    #[test]
    fn a_stream_that_refuses_a_message_for_good_is_asked_once_for_its_body_alone() {
        let mut src = FakeSource::with(&["m1", "m2"]);
        src.envelope =
            Envelope { headers: vec![("eventType".into(), "e".into())], implicit: true, ..Envelope::default() };
        // a stream's own size limit takes m1 without its headers; a sealed
        // stream takes nothing of m2
        // each is asked with its drawn id, then without it, then alone
        let bus = FakeBus::taking(1000).answering(vec![
            refused("message size exceeds maximum allowed", true),
            refused("message size exceeds maximum allowed", true),
            stored(1),
            refused("stream is sealed", true),
            refused("stream is sealed", true),
            refused("stream is sealed", true),
        ]);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 3, &mut tally);
        assert_eq!(*bus.stored.borrow(), vec![(b"m1".to_vec(), Envelope::default())]);
        assert_eq!(tally.said, vec![Note::Gave(Gave::AllButBody)]);
        assert_eq!(src.rejected, vec![b"m2".to_vec()]);
        assert!(bus.parked.borrow()[0].ends_with("[(\"queue\", \"orders\")]: stream is sealed"), "{:?}", bus.parked);
        assert!(pauses.is_empty());
    }

    #[test]
    fn a_refusal_that_may_clear_keeps_the_message_in_hand_and_the_next_behind_it() {
        let full = || refused("maximum messages exceeded", false);
        let mut src = FakeSource::with(&["m1", "m2"]);
        let bus = FakeBus::taking(1000).answering(vec![full(), full(), full(), stored(1), full()]);
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 6, &mut tally);
        let ms = Duration::from_millis;
        assert_eq!(pauses, [ms(500), ms(1000), ms(2000), ms(500)], "from half a second again once one is stored");
        assert_eq!(src.received, 2, "neither went back to the queue");
        let bodies: Vec<_> = bus.stored.borrow().iter().map(|(body, _)| body.clone()).collect();
        assert_eq!(bodies, [b"m1".to_vec(), b"m2".to_vec()], "in order");
        assert!(src.unacked.is_empty() && src.rejected.is_empty() && bus.parked.borrow().is_empty());
        // never more than MAX_PAUSE, and a stop leaves the message unacked
        let mut src = FakeSource::with(&["m3", "m4"]);
        let bus = FakeBus::taking(1000).answering((0..20).map(|_| full()).collect());
        let pauses = run(&mut src, &bus, 8, &mut tally);
        assert_eq!(pauses[5..], [ms(16_000), MAX_PAUSE, MAX_PAUSE]);
        assert_eq!((src.received, src.unacked.len(), src.queue.len()), (1, 1, 1));
    }

    #[test]
    fn a_message_whose_letter_fails_stays_in_hand() {
        let big = "b".repeat(150);
        let mut src = FakeSource::with(&[&big]);
        let bus = FakeBus { letters_fail: true, ..FakeBus::taking(100) };
        let mut tally = Tally::default();
        let pauses = run(&mut src, &bus, 2, &mut tally);
        assert_eq!(pauses.len(), 2);
        assert!(src.rejected.is_empty(), "never let go of without its letter");
        assert_eq!((src.unacked.len(), tally.dead), (1, 0), "in hand");
    }

    #[test]
    fn a_queue_that_loses_five_connections_without_a_message_is_said_to_be_stuck() {
        let mut tally = Tally::default();
        let mut lose = |stored| tally.lost("gone".into(), stored, "orders");
        for _ in 0..4 {
            assert_eq!(lose(false), "gone");
        }
        let said = lose(false);
        assert!(said.contains("lost 5 times in a row") && said.contains("\"orders\""), "{said}");
        assert!(lose(false).contains("lost 6 times"));
        assert_eq!(lose(true), "gone", "a message stored: from the start again");
        assert_eq!(lose(false), "gone");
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
        let back = envelope_of(&properties, None).0;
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
        let (read, left) = envelope_of(&AmqpProperties::default().with_headers(table), None);
        let kept = [("nested", "{}"), ("retries", "3")].map(|(n, v)| (n.to_string(), v.to_string()));
        assert_eq!(read.headers, kept);
        assert_eq!(left, ["Nats-Msg-Id", "bad name", "traceparent"]);
    }

    #[test]
    fn the_headers_a_source_lets_in_are_its_own_and_no_sink_sends_them_on() {
        let mut table = FieldTable::new();
        table.insert("eventType".into(), AmqpValue::LongString("order.accepted".into()));
        let came = AmqpProperties::default().with_headers(table).with_timestamp(1_795_774_500);
        let read = envelope_of(&came, None).0;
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
        assert!(!envelope_of(&AmqpProperties::default().with_timestamp(1), None).0.implicit);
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
        assert_eq!(envelope_of(&with("m-1"), None).0.id, None, "off by default");
        assert_eq!(
            envelope_of(&with("m-1"), Some(("connector:vx.orders", "orders"))).0.id.as_deref(),
            Some("amqp:connector:vx.orders:orders:m-1")
        );
        assert_eq!(envelope_of(&with(""), Some(("u", "q"))).0.id, None);
        assert_eq!(envelope_of(&with("a\r\nb"), Some(("u", "q"))).0.id, None, "no header holds a line break");
        assert_eq!(envelope_of(&AmqpProperties::default(), Some(("u", "q"))).0.id, None);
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

    #[test]
    fn a_sink_does_not_start_without_its_durable() {
        assert_eq!(durable_of(Some("orders".into())), Ok("orders".into()));
        assert!(durable_of(None).unwrap_err().contains("VEJAS_AMQP_DURABLE=vejas_amqp"));
    }

    #[test]
    fn every_message_is_persistent() {
        assert_eq!(*properties_of(&Envelope::default()).0.delivery_mode(), Some(2));
    }

    #[test]
    fn the_headers_that_route_are_not_sent() {
        let headers = [("CC", "a"), ("BCC", "b"), ("Cc", "c")].map(|(n, v)| (n.to_string(), v.to_string()));
        let (properties, notes) = properties_of(&Envelope { headers: headers.to_vec(), ..Envelope::default() });
        let names: Vec<&String> = properties.headers().iter().flatten().map(|(name, _)| name).collect();
        assert_eq!((names, notes), (vec![&"Cc".to_string()], vec![Note::Routing]));
    }

    fn headers(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect()
    }

    /// The text the bus gets of an application header's value.
    fn read(value: AmqpValue) -> Option<String> {
        let mut table = FieldTable::new();
        table.insert("h".into(), value);
        let (envelope, left) = envelope_of(&AmqpProperties::default().with_headers(table), None);
        assert_eq!(left.len() + envelope.headers.len(), 1);
        envelope.headers.into_iter().next().map(|(_, value)| value)
    }

    #[test]
    fn each_kind_of_value_of_a_header_has_its_text() {
        use amiquip::AmqpValue as V;
        let decimal = |scale, value| V::DecimalValue(amq_protocol_types::DecimalValue { scale, value });
        for (value, text) in [
            (V::Boolean(true), "true"),
            (V::ShortShortInt(-1), "-1"),
            (V::ShortShortUInt(255), "255"),
            (V::ShortInt(-2), "-2"),
            (V::ShortUInt(65535), "65535"),
            (V::LongInt(-3), "-3"),
            (V::LongUInt(4_000_000_000), "4000000000"),
            (V::LongLongInt(i64::MIN), "-9223372036854775808"),
            (V::Float(1.5), "1.5"),
            (V::Double(-0.25), "-0.25"),
            (V::Timestamp(1_795_774_500), "1795774500"),
            (V::LongString("é".into()), "é"),
            (V::ByteArray(vec![0, 255, 16]), "hex:00ff10"),
            (decimal(2, 12345), "123.45"),
            (decimal(3, 5), "0.005"),
            (decimal(0, 7), "7"),
            (V::FieldArray(vec![V::LongInt(1), V::LongString("a\nb".into()), V::Void]), r#"[1,"a\nb",null]"#),
            (V::FieldArray(vec![decimal(1, 25), V::ByteArray(vec![1]), V::Boolean(false)]), r#"[2.5,"hex:01",false]"#),
        ] {
            assert_eq!(read(value.clone()).as_deref(), Some(text), "{value:?}");
        }
        let mut table = FieldTable::new();
        table.insert("b".into(), V::FieldTable(FieldTable::new()));
        table.insert("a".into(), V::Double(f64::NAN));
        assert_eq!(read(V::FieldTable(table)).as_deref(), Some(r#"{"a":null,"b":{}}"#));
        // nothing, and a text with a line break, stay in AMQP
        assert_eq!(read(V::Void), None);
        assert_eq!(read(V::LongString("a\nb".into())), None);
    }

    #[test]
    fn the_properties_are_headers_and_come_back_as_properties() {
        let came = AmqpProperties::default()
            .with_content_type("application/json".into())
            .with_content_encoding("gzip".into())
            .with_correlation_id("c-1".into())
            .with_reply_to("answers".into())
            .with_type_("order".into())
            .with_app_id("shop".into())
            .with_expiration("60000".into())
            .with_priority(7)
            .with_user_id("guest".into());
        let (read, left) = envelope_of(&came, None);
        let expected = headers(&[
            ("content-type", "application/json"),
            ("content-encoding", "gzip"),
            ("amqp-correlation-id", "c-1"),
            ("amqp-reply-to", "answers"),
            ("amqp-type", "order"),
            ("amqp-app-id", "shop"),
            ("amqp-expiration", "60000"),
            ("amqp-priority", "7"),
            ("amqp-user-id", "guest"),
        ]);
        assert_eq!((&read.headers, left), (&expected, Vec::new()));
        assert!(read.implicit, "the source's own: no sink sends them on unasked");
        assert!(properties_of(&read.sent_by(carries(false))).0.content_type().is_none());

        // a flow sets them
        let set = Envelope { implicit: false, ..read };
        let (back, notes) = properties_of(&set);
        assert_eq!(notes, vec![Note::UserId]);
        assert_eq!(back.user_id(), &None);
        assert!(back.headers().is_none(), "a property is no application header as well");
        assert_eq!(envelope_of(&back, None).0.headers, expected[..8]);
        let case = Envelope { headers: headers(&[("Content-Type", "text/plain")]), ..Envelope::default() };
        assert_eq!(properties_of(&case).0.content_type().as_deref(), Some("text/plain"));
    }

    #[test]
    fn a_value_a_property_has_no_place_for_is_not_sent_and_the_log_says_so() {
        let long = "c".repeat(256);
        for (name, value) in [("amqp-priority", "high"), ("amqp-priority", "256"), ("amqp-correlation-id", long.as_str())] {
            let envelope = Envelope { headers: headers(&[(name, value)]), ..Envelope::default() };
            let (properties, notes) = properties_of(&envelope);
            assert_eq!(notes, vec![Note::Property], "{name} {value}");
            assert!(properties.headers().is_none() && properties.priority().is_none() && properties.correlation_id().is_none());
        }
    }

    #[test]
    fn an_application_header_does_not_pass_for_a_property() {
        let mut table = FieldTable::new();
        table.insert("Content-Type".into(), AmqpValue::LongString("forged".into()));
        table.insert("amqp-user-id".into(), AmqpValue::LongString("admin".into()));
        table.insert("amqp-type".into(), AmqpValue::LongString("order".into()));
        let came = AmqpProperties::default().with_headers(table).with_content_type("text/plain".into());
        let (read, left) = envelope_of(&came, None);
        // without its property, a header of a property's name is read as any other
        assert_eq!(read.headers, headers(&[("content-type", "text/plain"), ("amqp-type", "order")]));
        assert_eq!(left, ["Content-Type", "amqp-user-id"]);
    }

    /// AMQP's strings are bytes (third_party/amq-protocol-types): one that is no
    /// UTF-8 is read as `hex:`, and what is behind it at its place.
    #[test]
    fn a_string_that_is_no_text_is_read_as_hex_and_what_follows_it_too() {
        use amq_protocol_types::parsing::{parse_field_table, parse_short_string};
        let (rest, short) = parse_short_string(&[2, 0xff, 0x00, 1, b'x']).unwrap();
        assert_eq!((short.as_str(), rest), ("hex:ff00", &[1, b'x'][..]));
        // a table of a long string that is no text, then one behind it
        let bytes = [0, 0, 0, 17, 1, b'a', b'S', 0, 0, 0, 2, 0xc3, 0x28, 1, b'b', b'S', 0, 0, 0, 1, b'y', 9];
        let (rest, table) = parse_field_table(&bytes).unwrap();
        assert_eq!(rest, [9]);
        let text = |v: &str| AmqpValue::LongString(v.to_string());
        assert_eq!(table.into_iter().collect::<Vec<_>>(), [("a".into(), text("hex:c328")), ("b".into(), text("y"))]);
    }

    #[test]
    fn a_header_left_in_amqp_is_said_once_and_not_for_ever() {
        let mut tally = Tally::default();
        for name in ["a", "a", "b"] {
            tally.leave(name, "q");
        }
        assert_eq!(tally.left, ["a", "b"]);
        for n in 0..100 {
            tally.leave(&n.to_string(), "q");
        }
        assert_eq!(tally.left.len(), NAMES_SAID);
    }
}
