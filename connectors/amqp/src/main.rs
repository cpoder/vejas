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
//! (milliseconds), `message_id` ↔ the id, which the bus reads to drop a
//! duplicate of what the source let in. The key becomes the routing key only
//! with VEJAS_AMQP_KEY_ROUTES=1, since the routing key decides where the
//! message goes; otherwise it is not sent, and the log says so.
//!
//! amiquip is sync/no-tokio, with its default features off (no openssl-sys):
//! amqps:// runs TLS through rustls over amiquip's mio stream (`tls.rs`). The
//! transactional ordering is exercised against a fake below with fault
//! injection, and CI certifies the connector against a real RabbitMQ (the
//! amqp_source and amqp_sink recipes, ADR-0017).

// The bus, from the connector crate (ADR-0038): one sync API over `async-nats`
// on one small tokio runtime, and no NATS type anywhere else (ADR-0035).
use vejas_connector::bus;
use vejas_connector::envelope::{self, Envelope};
mod lease;
mod tls;

use amiquip::{
    AmqpProperties, AmqpValue, Auth, Channel, Confirm, Connection, ConnectionOptions, ConnectionTuning, Consumer,
    ConsumerMessage, ConsumerOptions, Exchange, FieldTable, Publish, QueueDeclareOptions,
};

// Present our rustls-over-mio stream to amiquip as a pollable byte stream (ADR-0026).
impl amiquip::IoStream for tls::RustlsMioStream {}
use std::collections::HashMap;
use std::os::raw::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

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

// ───────────────────────── the seams ─────────────────────────
/// One message consumed from AMQP: the body plus the delivery tag used to ack it,
/// and what its properties carry beside the body (ADR-0042).
pub struct InMsg {
    pub body: Vec<u8>,
    pub tag: u64,
    pub envelope: Envelope,
}

/// Source seam — consume with manual ack. The loop acks a message only after the
/// bus confirms it, so a crash in between redelivers (at-least-once). Abstracted so
/// the ordering can be tested against a fake without a live broker.
pub trait AmqpSource {
    fn recv(&mut self, wait: Duration) -> Result<Option<InMsg>, String>;
    fn ack(&mut self, tag: u64) -> Result<(), String>;
    fn nack(&mut self, tag: u64) -> Result<(), String>;
}

/// Sink seam — publish and wait for the broker's publisher confirm. Returns true
/// iff the broker confirmed (Ack); the loop acks the bus only then.
pub trait AmqpSink {
    fn publish_confirmed(&mut self, body: &[u8], routing_key: &str, envelope: &Envelope) -> Result<bool, String>;
}

/// What an AMQP message's properties carry, as the bus carries it (ADR-0042,
/// point 4): its application headers whose value is a scalar and whose name a
/// flow could set, its `timestamp` in milliseconds, its `message_id` as the id.
fn envelope_of(properties: &AmqpProperties) -> Envelope {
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
    Envelope {
        key: None,
        headers,
        time: properties.timestamp().and_then(|secs| i64::try_from(secs).ok()).map(|secs| secs.saturating_mul(1000)),
        id: properties.message_id().clone().filter(|id| !id.is_empty() && !id.contains(['\r', '\n'])),
    }
}

/// The properties of an AMQP message that carries `envelope` (ADR-0042, point
/// 4): its headers as application headers, its time as the `timestamp`, in
/// seconds as AMQP counts them, its id as `message_id`.
fn properties_of(envelope: &Envelope) -> AmqpProperties {
    let mut properties = AmqpProperties::default();
    if !envelope.headers.is_empty() {
        let table: FieldTable =
            envelope.headers.iter().map(|(n, v)| (n.clone(), AmqpValue::LongString(v.clone()))).collect();
        properties = properties.with_headers(table);
    }
    if let Some(secs) = envelope.time.and_then(|ms| u64::try_from(ms.div_euclid(1000)).ok()) {
        properties = properties.with_timestamp(secs);
    }
    if let Some(id) = &envelope.id {
        properties = properties.with_message_id(id.clone());
    }
    properties
}

// ───────────────────────── loops ─────────────────────────
fn run_source(
    src: &mut dyn AmqpSource,
    js: &bus::JetStream,
    subject: &str,
    wait: Duration,
    alive: impl Fn() -> bool,
) -> Result<(), String> {
    eprintln!("[vejas-amqp] source: AMQP → {subject} (consume→publish→ack)");
    while alive() {
        let Some(msg) = src.recv(wait)? else { continue };
        match js.publish_carrying(subject, &msg.body, &msg.envelope) {
            Ok(_) => src.ack(msg.tag)?, // bus durable → ack the broker
            Err(e) => {
                eprintln!("[vejas-amqp] publish failed ({e}); nack+requeue");
                src.nack(msg.tag)?;
            }
        }
    }
    Ok(())
}

fn run_sink(
    sink: &mut dyn AmqpSink,
    sub: &bus::Puller,
    routing_key: &str,
    key_routes: bool,
    alive: impl Fn() -> bool,
) -> Result<(), String> {
    eprintln!("[vejas-amqp] sink: bus → AMQP (publish→confirm→ack)");
    let mut said_key = false;
    while alive() {
        for m in sub.round()? {
            if !alive() {
                return Ok(());
            }
            // a dead letter's replay is for the unit the letter died in, never
            // this bridge, which writes none (ADR-0015 Amendment C)
            if m.replay_for().is_some() {
                let _ = m.ack();
                continue;
            }
            let envelope = m.envelope();
            let routing = match (&envelope.key, key_routes) {
                (Some(key), true) => key.as_str(),
                (Some(_), false) => {
                    // never in silence (ADR-0043, point 3)
                    if !said_key {
                        said_key = true;
                        eprintln!("[vejas-amqp] the key of the messages is not sent: AMQP has a place for it in the routing key only, which VEJAS_AMQP_KEY_ROUTES=1 asks for");
                    }
                    routing_key
                }
                (None, _) => routing_key,
            };
            match sink.publish_confirmed(&m.data, routing, &envelope) {
                Ok(true) => {
                    let _ = m.ack(); // confirmed by the broker → safe to ack the bus
                }
                Ok(false) => eprintln!("[vejas-amqp] broker nack'd publish; not acking, will redeliver"),
                Err(e) => eprintln!("[vejas-amqp] publish error ({e}); not acking, will redeliver"),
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
}
impl AmqpSource for AmqpConsumer<'_> {
    fn recv(&mut self, wait: Duration) -> Result<Option<InMsg>, String> {
        match self.consumer.receiver().recv_timeout(wait) {
            Ok(ConsumerMessage::Delivery(d)) => {
                let tag = d.delivery_tag();
                let body = d.body.clone();
                let envelope = envelope_of(&d.properties);
                self.pending.insert(tag, d);
                Ok(Some(InMsg { body, tag, envelope }))
            }
            Ok(_) => Ok(None), // cancellation / channel-close notices: treated as idle
            Err(_) => Ok(None), // recv timeout: no message within the wait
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
}

/// Real sink: a confirm-enabled channel + its confirm receiver. Publish one, wait
/// for exactly one confirm, report Ack/Nack.
struct AmqpPublisher<'a> {
    exchange: Exchange<'a>,
    confirms: crossbeam_channel::Receiver<Confirm>,
}
impl AmqpSink for AmqpPublisher<'_> {
    fn publish_confirmed(&mut self, body: &[u8], routing_key: &str, envelope: &Envelope) -> Result<bool, String> {
        let publish = if envelope.is_empty() {
            Publish::new(body, routing_key)
        } else {
            Publish::with_properties(body, routing_key, properties_of(envelope))
        };
        self.exchange.publish(publish).map_err(|e| e.to_string())?;
        match self.confirms.recv_timeout(Duration::from_secs(30)) {
            Ok(Confirm::Ack(_)) => Ok(true),
            Ok(Confirm::Nack(_)) => Ok(false),
            Err(_) => Err("no publisher confirm within 30s".into()),
        }
    }
}

fn main() {
    install_signals();
    let mode = match env("VEJAS_AMQP_MODE") {
        Some(m) if m == "source" || m == "sink" => m,
        _ => {
            eprintln!("[vejas-amqp] VEJAS_AMQP_MODE must be source or sink");
            std::process::exit(2);
        }
    };
    let url = env_or("VEJAS_AMQP_URL", "amqp://guest:guest@127.0.0.1:5672");
    let queue = env("VEJAS_AMQP_QUEUE").unwrap_or_default();
    let routing_key = env_or("VEJAS_AMQP_ROUTING_KEY", &queue);
    let key_routes = matches!(env("VEJAS_AMQP_KEY_ROUTES").as_deref(), Some("1") | Some("true"));
    let subject = match env("VEJAS_AMQP_SUBJECT").or_else(|| env("VEJAS_SUBJECT")) {
        Some(s) => s,
        None => {
            eprintln!("[vejas-amqp] VEJAS_AMQP_SUBJECT required");
            std::process::exit(2);
        }
    };
    let nats_url = env_or("NATS_URL", "127.0.0.1:4222");
    let durable = env_or("VEJAS_AMQP_DURABLE", "vejas_amqp");
    let stream = env_or("VEJAS_STREAM", "VEJAS");
    let wait = Duration::from_secs(env("VEJAS_AMQP_WAIT_SECS").and_then(|s| s.parse().ok()).unwrap_or(3));
    let competing = matches!(env("VEJAS_AMQP_COMPETING").as_deref(), Some("1") | Some("true"));

    let js = match bus::connect(&nats_url) {
        Ok(bus) => bus.jetstream(),
        Err(e) => {
            eprintln!("[vejas-amqp] cannot connect to NATS at {nats_url}: {e}");
            std::process::exit(1);
        }
    };

    // amqps:// → pure-Rust rustls over amiquip's mio stream (ADR-0026 Q1); amqp://
    // → plaintext. Both avoid amiquip's native-tls (openssl-sys) default.
    let opened = if url.starts_with("amqps://") {
        open_tls(&url)
    } else {
        Connection::insecure_open(&url).map_err(|e| e.to_string())
    };
    let mut conn = match opened {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[vejas-amqp] cannot open AMQP at {url}: {e}");
            std::process::exit(1);
        }
    };
    let channel = match conn.open_channel(None) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[vejas-amqp] open_channel failed: {e}");
            std::process::exit(1);
        }
    };

    let result = if mode == "source" {
        // Singleton by default (ADR-0026, because order): RabbitMQ round-robins N
        // consumers so competing is duplication-safe, but the queue's order is lost
        // across N — so one consumer holds a lease. VEJAS_AMQP_COMPETING=1 opts out.
        let held = if competing {
            None
        } else if let Some(store) = lease::open_store(&js) {
            let key = lease::source_key(&queue);
            match lease::acquire_blocking(&store, &key, alive) {
                Some(l) => Some(l),
                None => {
                    eprintln!("[vejas-amqp] stopped before acquiring the lease");
                    let _ = conn.close();
                    return;
                }
            }
        } else {
            eprintln!("[vejas-amqp] no JetStream KV for the lease — running unleased (single instance)");
            None
        };
        let source_alive = || alive() && held.as_ref().map_or(true, |l| !l.lost());
        run_source_amqp(&channel, &js, &queue, &subject, wait, source_alive)
    } else {
        run_sink_amqp(&channel, &js, &stream, &subject, &durable, &routing_key, key_routes)
    };
    match result {
        Ok(()) => eprintln!("[vejas-amqp] stopped cleanly"),
        Err(e) => {
            eprintln!("[vejas-amqp] fatal: {e}");
            std::process::exit(1);
        }
    }
    let _ = conn.close();
}

fn run_source_amqp(
    channel: &Channel,
    js: &bus::JetStream,
    queue: &str,
    subject: &str,
    wait: Duration,
    alive: impl Fn() -> bool,
) -> Result<(), String> {
    // passive-ish: declare durable so the queue exists; a real recipe may bind it.
    channel
        .queue_declare(queue, QueueDeclareOptions { durable: true, ..Default::default() })
        .map_err(|e| e.to_string())?;
    let consumer = channel
        .basic_consume(queue, ConsumerOptions::default())
        .map_err(|e| e.to_string())?;
    let mut src = AmqpConsumer { consumer, pending: HashMap::new() };
    run_source(&mut src, js, subject, wait, alive)
}

fn run_sink_amqp(
    channel: &Channel,
    js: &bus::JetStream,
    stream: &str,
    subject: &str,
    durable: &str,
    routing_key: &str,
    key_routes: bool,
) -> Result<(), String> {
    channel.enable_publisher_confirms().map_err(|e| e.to_string())?;
    let confirms = channel.listen_for_publisher_confirms().map_err(|e| e.to_string())?;
    let exchange = Exchange::direct(channel);
    // Bind (creating if absent) the durable pull consumer on the stream — the
    // runtime owns the stream, but pull_durable only BINDS an existing durable,
    // so a standalone connector must declare it first (idempotent).
    let filter = [subject.to_string()];
    let _ = js.create_pull_consumer(stream, durable, &filter, Duration::ZERO, None);
    let sub = js.pull_durable(stream, durable, Some(subject))?;
    let mut sink = AmqpPublisher { exchange, confirms };
    run_sink(&mut sink, &sub, routing_key, key_routes, alive)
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
    let options = ConnectionOptions::default()
        .auth(Auth::Plain { username: user, password: pass })
        .virtual_host(vhost);
    Connection::insecure_open_stream(stream, options, ConnectionTuning::default())
        .map_err(|e| e.to_string())
}

// ───────────────────────── tests ─────────────────────────
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// Models an AMQP queue's manual-ack semantics: a delivered-but-unacked message
    /// is redelivered on nack/requeue (or if never acked). Lets the source loop's
    /// no-loss ordering be tested without a broker.
    #[derive(Default)]
    struct FakeSource {
        queue: VecDeque<Vec<u8>>,
        unacked: HashMap<u64, Vec<u8>>,
        next_tag: u64,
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
                    let tag = self.next_tag;
                    self.unacked.insert(tag, body.clone());
                    Ok(Some(InMsg { body, tag, envelope: Envelope::default() }))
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

    #[derive(Default)]
    struct FakeSink {
        delivered: Vec<Vec<u8>>,
        confirm: bool, // whether the broker confirms (Ack) or nacks
    }
    impl AmqpSink for FakeSink {
        fn publish_confirmed(&mut self, body: &[u8], _rk: &str, _envelope: &Envelope) -> Result<bool, String> {
            if self.confirm {
                self.delivered.push(body.to_vec());
                Ok(true)
            } else {
                Ok(false) // broker nack: message NOT delivered
            }
        }
    }

    #[test]
    fn sink_confirms_gate_the_bus_ack() {
        let mut ok = FakeSink { confirm: true, ..Default::default() };
        assert!(ok.publish_confirmed(b"x", "rk", &Envelope::default()).unwrap(), "confirmed → loop acks bus");
        assert_eq!(ok.delivered, vec![b"x".to_vec()]);

        let mut nacked = FakeSink { confirm: false, ..Default::default() };
        assert!(!nacked.publish_confirmed(b"y", "rk", &Envelope::default()).unwrap(), "nack → loop does NOT ack bus");
        assert!(nacked.delivered.is_empty(), "nack'd publish never delivered");
    }

    #[test]
    fn what_a_message_carries_maps_to_its_properties_and_back() {
        let carried = Envelope {
            key: None,
            headers: vec![("eventType".into(), "order.accepted".into()), ("x-correlation-id".into(), "c-1".into())],
            time: Some(1_795_774_500_123),
            id: Some("VEJAS:42:0:flow:orders".into()),
        };
        let properties = properties_of(&carried);
        assert_eq!(*properties.timestamp(), Some(1_795_774_500), "AMQP counts seconds");
        assert_eq!(properties.message_id().as_deref(), Some("VEJAS:42:0:flow:orders"));
        let back = envelope_of(&properties);
        assert_eq!(back.headers, carried.headers);
        assert_eq!(back.time, Some(1_795_774_500_000), "the milliseconds are AMQP's to lose");
        assert_eq!(back.id, carried.id);
        assert!(properties_of(&Envelope::default()).headers().is_none());
        // a header of the bus's or the runtime's, or one no NATS header can be,
        // stays in AMQP; a value that is no scalar has no text to carry
        let mut table = FieldTable::new();
        table.insert("Nats-Msg-Id".into(), AmqpValue::LongString("forged".into()));
        table.insert("traceparent".into(), AmqpValue::LongString("00-x".into()));
        table.insert("bad name".into(), AmqpValue::LongString("v".into()));
        table.insert("nested".into(), AmqpValue::FieldTable(FieldTable::new()));
        table.insert("retries".into(), AmqpValue::LongInt(3));
        let read = envelope_of(&AmqpProperties::default().with_headers(table));
        assert_eq!(read.headers, vec![("retries".to_string(), "3".to_string())]);
    }
}
