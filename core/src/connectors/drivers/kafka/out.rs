//! kafka-out: the runtime writes a subject's messages to a Kafka topic
//! itself (ADR-0044, step 4), on the patched rskafka in `third_party/rskafka`.
//!
//! **The loop.** The sink consumes its subject through the durable pull
//! consumer its instances share (ADR-0020), in batches of BATCH messages at
//! most (`Ctx::consume_batches`), and acks a message once the broker has
//! answered for its record. Every request asks for the acks of all in-sync
//! replicas (acks=all). A crash between the answer and the ack produces the
//! records again on redelivery, each with its emit's id in `Vejas-Emit-Id`,
//! for a consumer to drop the copy. There is no idempotent producer, so a
//! retry can write a request again too: each try of a held request that the
//! broker had appended before it refused or timed out (`RequestTimedOut`,
//! `NotEnoughReplicasAfterAppend`, a leader that changed, no answer within
//! 45 s) is one more copy, with no fixed count. A try given up after 45 s
//! can still be appended after the next request (Amendment C).
//!
//! **Threads.** A unit runs on its supervisor's thread, which drives a
//! current-thread tokio runtime of its own with `block_on`, between the bus
//! calls of the sink loop: rskafka is async, the bus waits on a runtime of
//! its own (rule 1 of kafka-in). A batch's partitions are written at once,
//! each with its own connection to its leader.
//!
//! **Order** (point 3). One produce request at a time per partition. A
//! refusal that may clear (no leader, a timeout, a broken connection) holds
//! the partition: its request is tried again, with a pause that doubles from
//! 200 ms up to 5 s, before the requests after it, and the sink takes no more
//! messages meanwhile; the sink loop keeps the batch's messages in progress
//! on the bus. Past two seconds the hold is seen as any sink's is, and a
//! person can end it (ADR-0040): a release makes a dead letter of the first
//! message held, and the batch's others go back to the bus, to come first.
//! A key's records keep their order within an instance while
//! it runs: after a crash, what was not written comes back after the ack
//! wait, behind newer records. Two instances share the subject's messages,
//! so a key's records may interleave between them.
//!
//! **Partitions** (point 5). A keyed message goes where the Java client's
//! default partitioner puts its key: murmur2 of the key's bytes, made
//! positive, modulo the partition count. The keyless messages of a batch
//! all go to one partition, the next one in turn for the next batch. The
//! topic's metadata is read again every 30 s, before a batch: a partition
//! added is written from then on, and a topic gone stops the unit.
//!
//! **Refusals.** A record the broker refuses for good (too large, an
//! invalid record or timestamp) is a dead letter with the broker's reason,
//! and its message is acked; the log line carries no payload. A request of
//! several records refused that way is split in two, in order, until the
//! record it is about stands alone: the others are written. A login the
//! broker refuses stops the unit, its batch given back to the bus. No topic
//! is created: a missing one stops the unit with the reason, and its
//! supervisor starts it again after 1 s, then 2, up to 30, as kafka-in.
//!
//! **A stop.** Once the unit is told to stop, no request is begun, and those
//! in flight are waited for until the broker answers: each message is settled
//! by its answer, and the others go back to the bus, first to last. The wait is
//! VEJAS_STOP_SECS, less what the process takes to leave; past it the messages
//! with no answer go back too, and may be written twice.
//!
//! **Memory, per unit.** A batch is BATCH messages at most, and its rounds
//! stop taking more once its payloads reach 16 MiB: the batch holds at most
//! 16 MiB plus one round, 4 MiB or one larger message. Its records are
//! a copy of it, and each request in flight copies its records once more,
//! 1 MB of them at most unless one record is larger alone.

use crate::connectors::manifest::Rule;
use std::any::Any;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use rskafka::chrono::{DateTime, Utc};
use rskafka::client::error::{Error as KafkaError, ProtocolError};
use rskafka::client::partition::{Compression, PartitionClient, UnknownTopicHandling};
use rskafka::client::Client;
use rskafka::record::Record;
use vejas_connector::envelope::{Carries, Envelope};
use vejas_connector::hold::{self, Hold, Holder, InHand, On, Woken};
use vejas_connector::trace;
use vejas_connector::{Failed, Settled, Taken, UntilTold};
use vejas_connector::span::now_nanos;

use super::connection::Connection;
use super::partition::refused_login;
use super::{bounded, parts_of, topic_of, topic_parts, unanswered, unmade, START_BOUND};
use crate::connectors::Ctx;
use crate::metrics;
use crate::units::{stop_wait, Owing};

/// The messages of a batch, unless BATCH says.
pub(super) const BATCH: usize = 500;
/// A batch takes no more rounds once its payloads reach this.
const BATCH_BYTES: usize = 16 << 20;
/// A request's records are this many bytes of key, value and headers at
/// most, under the broker's default max.message.bytes (1 MiB and 12 bytes)
/// with room for the batch's framing. A record larger alone goes alone,
/// and the broker says whether the topic takes it.
pub(super) const REQUEST_BYTES: usize = 1_000_000;
/// A produce with no answer by then is given up, and the partition opens a
/// new connection: the broker waits 30 s at most for the replicas' acks,
/// and the client has no timeout of its own on a request.
const PRODUCE_BOUND: Duration = Duration::from_secs(45);
/// How often the topic's metadata is read again, before a batch, and how
/// long a reading may take.
const METADATA_EVERY: Duration = Duration::from_secs(30);
const METADATA_BOUND: Duration = Duration::from_secs(10);
/// What is left of VEJAS_STOP_SECS for the unit to give back and say what had
/// no answer, before the process leaves.
const LEFT_AFTER_ANSWERS: Duration = Duration::from_millis(300);
const PAUSE_FIRST: Duration = Duration::from_millis(200);
const PAUSE_MOST: Duration = Duration::from_secs(5);
/// A hold is said in the log once a minute at most.
const SAY_EVERY: Duration = Duration::from_secs(60);
/// How long after its first sending a batch that fails is said to be held, in
/// the sink's state and on the bus: what the tries in hand of another sink
/// last. A partition's new leader takes less, most often.
const HELD_AFTER: Duration = Duration::from_secs(2);
/// The largest response the client reads: produce and metadata answers.
const FRAME_BYTES: usize = 8 << 20;
/// The header that carries the emit's id (point 5).
pub(super) const EMIT_ID: &str = "Vejas-Emit-Id";

/// SUBJECT, which the sink consumes.
fn subject_of(config: &crate::connectors::Config) -> Result<String, String> {
    let subject = config.need("SUBJECT")?;
    if subject.is_empty() || subject.contains([' ', '\t', '\r', '\n']) || subject.split('.').any(str::is_empty) {
        return Err(format!("SUBJECT {subject:?} is no subject to consume"));
    }
    Ok(subject)
}

fn holds_its_batch(config: &crate::connectors::Config) -> Result<(), String> {
    match hold::holds(config)? {
        true => Ok(()),
        false => Err("kafka-out holds its batch while the cluster does not take it, and has no WHEN_DOWN = \"dead-letter\"".into()),
    }
}

pub(in crate::connectors::drivers) const RULES: &[Rule] = &[
    Rule { reads: &["TOPIC"], of: |config| super::topic_of(config).map(drop) },
    Rule { reads: &["SUBJECT"], of: |config| subject_of(config).map(drop) },
    Rule { reads: &["WHEN_DOWN"], of: holds_its_batch },
];

/// A unit's manifest, checked.
pub(super) struct OutSettings {
    pub topic: String,
    pub subject: String,
    pub compression: Compression,
    pub compression_name: &'static str,
    pub batch: usize,
    pub connection: Connection,
}

impl OutSettings {
    pub fn read(ctx: &Ctx) -> Result<OutSettings, String> {
        let config = &ctx.config;
        let topic = topic_of(config)?;
        let subject = subject_of(config)?;
        holds_its_batch(config)?;
        let (compression, compression_name) = match config.need("COMPRESSION")?.as_str() {
            "none" => (Compression::NoCompression, "none"),
            "gzip" => (Compression::Gzip, "gzip"),
            "snappy" => (Compression::Snappy, "snappy"),
            "zstd" => (Compression::Zstd, "zstd"),
            _ => (Compression::Lz4, "lz4"),
        };
        // the bus's default bound on what a consumer has delivered and not
        // acked, across the instances that share it, is 1000: BATCH's most
        let batch = config.whole("BATCH")? as usize;
        Ok(OutSettings {
            topic,
            subject: ctx.filter(&subject)?,
            compression,
            compression_name,
            batch,
            connection: Connection::read(config)?,
        })
    }
}

pub(super) fn run(ctx: &Ctx) -> Result<(), String> {
    let settings = OutSettings::read(ctx)?;
    let sends = ctx.sends(Carries::ALL, Carries::ALL)?;
    metrics::kafka_run(&ctx.name, true, &settings.topic);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let alive = || ctx.alive();
    let brokers = settings.connection.shown();
    let made = settings.connection.client(&ctx.name, FRAME_BYTES, 1 << 20);
    let Some(made) = bounded(&alive, &rt, START_BOUND, made, || unanswered(&brokers))? else {
        return Ok(());
    };
    let client = match made {
        Ok(client) => client,
        Err(e) => {
            let (why, refused) = unmade(&brokers, &e);
            if refused {
                metrics::kafka(&ctx.name, |k| k.auth_errors += 1);
            }
            return Err(why);
        }
    };
    let Some((parts, _)) = topic_parts(&alive, &rt, &client, &settings.topic, &brokers, "kafka-out")? else { return Ok(()) };
    metrics::kafka(&ctx.name, |k| k.parts = parts);
    eprintln!(
        "[{}] kafka-out {} -> {} topic {}: {parts} partitions, {} compression, batches of {} messages at most",
        ctx.name, settings.subject, brokers, settings.topic, settings.compression_name, settings.batch
    );
    let mut writer = Writer {
        name: ctx.name.clone(),
        topic: settings.topic.clone(),
        brokers,
        compression: settings.compression,
        client,
        clients: RefCell::default(),
        parts,
        // the keyless messages start on a partition of the clock's: two
        // instances that start together do not begin on the same one
        turn: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| u64::from(d.subsec_nanos())),
        metadata_at: Instant::now(),
        said: None,
    };
    let (js, says) = (ctx.jetstream()?, format!("[{}]", ctx.name));
    let stops = || !ctx.alive();
    let ran = ctx.consume_batches(&settings.subject, sends, settings.batch, BATCH_BYTES, |taken, alive, kept, until_told, read| {
        let holder = ctx.holder(&js, read, &says, alive);
        writer.deliver(&rt, &holder, ctx.service(), taken, &Stopping { told: &stops, kept, until_told: RefCell::new(until_told) })
    });
    drop(writer);
    rt.shutdown_timeout(Duration::from_secs(1));
    metrics::kafka(&ctx.name, |k| k.parts = 0);
    ran
}

/// What the probe says: the cluster reached, logged in, and the topic's
/// metadata read. It writes nothing.
pub(super) fn probe(ctx: &Ctx) -> Result<String, String> {
    let settings = OutSettings::read(ctx)?;
    ctx.sends(Carries::ALL, Carries::ALL)?;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let alive = || ctx.alive();
    let brokers = settings.connection.shown();
    // a client of its own: a unit that runs keeps its connections
    let holder = format!("{}:probe", ctx.name);
    let made = settings.connection.client(&holder, FRAME_BYTES, 1 << 20);
    let client = match bounded(&alive, &rt, START_BOUND, made, || unanswered(&brokers))? {
        None => return Err("the probe was stopped".into()),
        Some(Ok(client)) => client,
        Some(Err(e)) => return Err(unmade(&brokers, &e).0),
    };
    let Some((parts, _)) = topic_parts(&alive, &rt, &client, &settings.topic, &brokers, "kafka-out")? else {
        return Err("the probe was stopped".into());
    };
    let counted = if parts == 1 { "1 partition".to_string() } else { format!("{parts} partitions") };
    Ok(format!(
        "{brokers}: topic {}, {counted}. kafka-out writes with acks=all and {} compression; the probe wrote nothing",
        settings.topic, settings.compression_name
    ))
}

/// What a delivery needs to end well when the unit is told to stop.
struct Stopping<'a> {
    told: &'a dyn Fn() -> bool,
    kept: &'a InHand,
    until_told: RefCell<&'a mut UntilTold>,
}

impl Stopping<'_> {
    /// Requests are about to go out: from now until the bus is told what
    /// became of them, a stop gives nothing back under them, and the process
    /// waits for the unit.
    fn requests_go_out(&self, unit: &str) {
        self.until_told.borrow_mut().get_or_insert_with(|| Box::new((self.kept.busy(), Owing::new(unit))) as Box<dyn Any>);
    }
}

/// A unit's state between batches.
struct Writer {
    name: String,
    topic: String,
    brokers: String,
    compression: Compression,
    client: Client,
    /// Each partition's client, with its connection to the leader, made
    /// when the partition is first written.
    clients: RefCell<HashMap<i32, Arc<PartitionClient>>>,
    parts: u32,
    /// The keyless messages' partition is this, modulo the count; it moves
    /// on after each batch that has some.
    turn: u64,
    metadata_at: Instant,
    said: Option<Instant>,
}

impl Writer {
    fn say(&mut self, what: &str) {
        let now = Instant::now();
        if self.said.is_none_or(|said| now.duration_since(said) >= SAY_EVERY) {
            self.said = Some(now);
            eprintln!("[{}] kafka-out {}: {what}", self.name, self.topic);
        }
    }

    /// The topic's partitions, read again: a partition added is written
    /// from now on. An error when the topic is gone; a reading that fails
    /// keeps the count, and is said.
    fn read_parts(&mut self, rt: &tokio::runtime::Runtime, alive: &dyn Fn() -> bool) -> Result<(), String> {
        self.metadata_at = Instant::now();
        let read = bounded(alive, rt, METADATA_BOUND, self.client.describe_topic(&self.topic), || {
            format!("its metadata was not read within {}s", METADATA_BOUND.as_secs())
        });
        match read {
            Ok(None) => {}
            Err(late) => self.say(&late),
            Ok(Some(Ok(Some(t)))) => match parts_of(&self.topic, &t.partitions, "kafka-out").map(|now| parts_now(&self.topic, self.parts, now)) {
                Ok(Ok(Some(parts))) => {
                    eprintln!("[{}] kafka-out topic {}: {parts} partitions now, {} before", self.name, self.topic, self.parts);
                    self.parts = parts;
                    metrics::kafka(&self.name, |k| k.parts = parts);
                }
                Ok(Ok(None)) => {}
                Ok(Err(fewer)) => return Err(fewer),
                Err(e) => self.say(&format!("{e}; the partitions stay as they were")),
            },
            Ok(Some(Ok(None))) => {
                return Err(format!(
                    "topic {} is gone from the cluster: kafka-out creates no topic, and starts again once it is back",
                    self.topic
                ))
            }
            Ok(Some(Err(e))) => match refused_login(&e) {
                Some(reason) => {
                    metrics::kafka(&self.name, |k| k.auth_errors += 1);
                    return Err(format!("{} refused the login: {reason}", self.brokers));
                }
                None => self.say(&format!("its metadata cannot be read: {e}")),
            },
        }
        Ok(())
    }

    /// One batch to the topic: each message's outcome, in order, and an
    /// error when the unit cannot go on.
    fn deliver(
        &mut self,
        rt: &tokio::runtime::Runtime,
        holder: &Holder,
        service: &str,
        taken: &[Taken],
        stopping: &Stopping,
    ) -> (Vec<Settled>, Result<(), String>) {
        let alive = holder.alive;
        let left = |n: usize| (0..n).map(|_| Settled::Left).collect::<Vec<_>>();
        if self.metadata_at.elapsed() >= METADATA_EVERY {
            if let Err(e) = self.read_parts(rt, alive) {
                return (left(taken.len()), Err(e));
            }
        }
        let mut batch = Batch::of(taken, Utc::now(), self.parts, self.turn);
        if batch.keyless {
            self.turn = self.turn.wrapping_add(1);
        }
        let began = Instant::now();
        let mut pause = PAUSE_FIRST;
        let mut hold: Option<Hold> = None;
        let mut transition = "stopped";
        let ended = loop {
            let producer = Partitions { client: &self.client, topic: &self.topic, compression: self.compression, clients: &self.clients };
            stopping.requests_go_out(&self.name);
            let bound = stop_wait().saturating_sub(LEFT_AFTER_ANSWERS);
            let sending = send(&producer, alive, &mut batch.lanes, &batch.records, &batch.untimed);
            let given_up = rt.block_on(until_stopped(alive, stopping.told, bound, sending));
            if given_up && (stopping.told)() {
                if let Some(said) = unanswered_line(batch.in_flight(), bound) {
                    eprintln!("[{}] kafka-out {}: {said}", self.name, self.topic);
                }
            }
            let round = batch.settle_round();
            metrics::kafka(&self.name, |k| {
                k.records_out += round.records;
                k.bytes_out += round.bytes;
                k.produce_errors += round.errors;
                k.refused += round.refused;
            });
            if let Some(reason) = round.login {
                metrics::kafka(&self.name, |k| k.auth_errors += 1);
                break Err(format!("{} refused the login: {reason}", self.brokers));
            }
            // a batch a stop cut short holds nothing
            if given_up || !alive() {
                break Ok(());
            }
            let Some(first) = batch.held() else {
                transition = "resumed";
                break Ok(());
            };
            let held: Vec<String> = round.held.iter().map(|(part, why)| format!("partition {part}: {why}")).collect();
            let held = held.join("; ");
            self.say(&format!(
                "holds {} messages, tried again in {} ms, before any other is taken: {held}",
                batch.unsent(),
                pause.as_millis()
            ));
            if round.unknown {
                if let Err(e) = self.read_parts(rt, alive) {
                    break Err(e);
                }
            }
            let on = On { subject: taken[first].subject.to_string(), stream_seq: taken[first].stream_seq, trace: taken[first].trace.clone() };
            let hold = match &mut hold {
                None => hold.insert(Hold::of(holder, Some(service), &held, None, on)),
                Some(hold) => {
                    hold.state.tries += 1;
                    hold.state.probes += u64::from(hold.said());
                    hold.state.last_error = held.clone();
                    hold.state.on = on;
                    hold
                }
            };
            if !hold.said() && began.elapsed() >= HELD_AFTER {
                hold.say();
                let t = &taken[first];
                let why = format!("{held}, held while {service} is down");
                vejas_connector::held_hop(holder.host, holder.name, t.trace, t.subject, t.data, t.delivery.clone(), t.envelope, why);
            }
            if hold.said() {
                hold.show(pause, batch.unsent().saturating_sub(1) as u64);
            }
            match hold.wait(pause, &mut |_| false) {
                Woken::Stop => break Ok(()),
                Woken::Release => {
                    // the others go back to the bus, to come first
                    batch.released = Some((first, held));
                    transition = "released";
                    break Ok(());
                }
                Woken::Due | Woken::ProbeNow => {}
            }
            pause = (pause * 2).min(PAUSE_MOST);
        };
        if let Some(mut hold) = hold {
            hold.over(transition);
        }
        for (message, time) in taken.iter().zip(&batch.times) {
            message.request.set(*time);
        }
        (batch.outcomes(&self.topic), ended)
    }
}

/// `work`, the requests of a batch, looked at every 100 ms: false once it is
/// done. It is given up `bound` after the unit is `told` to stop, and at once
/// when what it has in hand is its own no more (`alive`). What `work` did
/// before stays done.
async fn until_stopped(alive: &dyn Fn() -> bool, told: &dyn Fn() -> bool, bound: Duration, work: impl Future<Output = ()>) -> bool {
    tokio::pin!(work);
    let mut since: Option<Instant> = None;
    loop {
        tokio::select! {
            _ = &mut work => return false,
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                let given_up = match told() {
                    true => since.get_or_insert_with(Instant::now).elapsed() >= bound,
                    false => !alive(),
                };
                if given_up {
                    return true;
                }
            }
        }
    }
}

/// What the log says of the messages a stop left with no answer.
fn unanswered_line(messages: usize, bound: Duration) -> Option<String> {
    (messages > 0).then(|| {
        format!(
            "{messages} message(s) had no answer from the broker {:.1} s after the stop (VEJAS_STOP_SECS): given back to the bus, they may be written twice",
            bound.as_secs_f64()
        )
    })
}

// ───────────────────────── the mapping ─────────────────────────

/// Kafka's murmur2 of `data`, as the Java client computes it
/// (`org.apache.kafka.common.utils.Utils.murmur2`).
pub(super) fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let mut h: u32 = SEED ^ data.len() as u32;
    let mut words = data.chunks_exact(4);
    for word in &mut words {
        let mut k = u32::from_le_bytes([word[0], word[1], word[2], word[3]]);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    let rest = words.remainder();
    if !rest.is_empty() {
        for (i, byte) in rest.iter().enumerate().rev() {
            h ^= u32::from(*byte) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}

/// The partition of a key, as the Java client's default partitioner gives
/// it (`BuiltInPartitioner.partitionForKey`): murmur2 made positive by its
/// top bit cleared, modulo the partitions.
pub(super) fn partition_for_key(key: &[u8], parts: u32) -> i32 {
    ((murmur2(key) & 0x7fff_ffff) as u32 % parts.max(1)) as i32
}

/// A header as a record carries it: the sink writes none with a null value.
fn header(name: &str, value: &str) -> (Vec<u8>, Option<Vec<u8>>) {
    (name.as_bytes().to_vec(), Some(value.as_bytes().to_vec()))
}

/// A message as a Kafka record (point 5): the payload as the value, the key
/// as the key, the headers in order, the time as the timestamp, or the time
/// of the produce when it has none (true then), the emit's id in
/// `Vejas-Emit-Id`, and the trace in `traceparent` and `tracestate`. An
/// error when its time is none a record can carry: a dead letter.
pub(super) fn record_of(
    data: &[u8],
    envelope: &Envelope,
    own: &[(String, String)],
    trace: &trace::Context,
    now: DateTime<Utc>,
) -> Result<(Record, bool), String> {
    let (timestamp, untimed) = match envelope.time {
        None => (now, true),
        Some(ms) if ms < 0 => {
            return Err(format!(
                "the message's time {ms} is before 1970: a Kafka record's timestamp is not negative, and the Java producer refuses one"
            ))
        }
        Some(ms) => (DateTime::from_timestamp_millis(ms).ok_or_else(|| format!("the message's time {ms} is no time a Kafka record can carry"))?, false),
    };
    let mut headers: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::with_capacity(own.len() + 3);
    headers.extend(own.iter().map(|(name, value)| header(name, value)));
    if let Some(id) = &envelope.id {
        headers.push(header(EMIT_ID, id));
    }
    headers.push(header("traceparent", &trace.traceparent()));
    if let Some(state) = &trace.state {
        headers.push(header("tracestate", state));
    }
    let record = Record { key: envelope.key.as_ref().map(|k| k.as_bytes().to_vec()), value: Some(data.to_vec()), headers, timestamp };
    Ok((record, untimed))
}

// ───────────────────────── a batch ─────────────────────────

/// Why the broker did not take a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Refused {
    /// For good: a request of several records is split in two; a record
    /// alone is a dead letter.
    Lasting(String),
    /// It may clear: the partition holds, and tries again.
    Again(String),
    /// The partition's topic or the partition itself is not known to the
    /// broker: it may clear (metadata not there yet), and the topic's
    /// metadata is read again, which stops the unit when the topic is gone.
    Unknown(String),
    /// The broker refused the login: the unit stops.
    Login(String),
}

/// The partitions' count the metadata gives now, against the one the unit
/// writes with: more is the topic grown, written to from the next batch.
/// Fewer is the topic deleted and made again, since a topic's partitions
/// never become fewer: the unit stops, gives back what it holds, and starts
/// again on the new count.
pub(super) fn parts_now(topic: &str, before: u32, now: u32) -> Result<Option<u32>, String> {
    match now.cmp(&before) {
        std::cmp::Ordering::Greater => Ok(Some(now)),
        std::cmp::Ordering::Equal => Ok(None),
        std::cmp::Ordering::Less => Err(format!(
            "topic {topic} went from {before} partitions to {now}: a topic's partitions never become fewer, so it was deleted and made again; kafka-out starts again on its {now}"
        )),
    }
}

/// What a refusal of the broker means for a request.
pub(super) fn refusal(e: &KafkaError) -> Refused {
    if let Some(reason) = refused_login(e) {
        return Refused::Login(reason);
    }
    match e {
        KafkaError::ServerError { protocol_error, .. } => match protocol_error {
            ProtocolError::MessageTooLarge
            | ProtocolError::RecordListTooLarge
            | ProtocolError::InvalidRecord
            | ProtocolError::InvalidTimestamp
            | ProtocolError::CorruptMessage => Refused::Lasting(format!("{protocol_error:?}")),
            ProtocolError::UnknownTopicOrPartition => Refused::Unknown(e.to_string()),
            _ => Refused::Again(e.to_string()),
        },
        // a partition the metadata no longer lists: the topic changed under
        // the unit, and the metadata is read again
        KafkaError::InvalidResponse(why) if why.starts_with("Could not find metadata for partition") => Refused::Unknown(e.to_string()),
        _ => Refused::Again(e.to_string()),
    }
}

/// What produces a partition's records: the unit's partition clients, or a
/// fake in the tests.
pub(super) trait Produce {
    /// The offsets the broker gave `records`, written to `part`, or why not.
    fn produce(&self, part: i32, records: Vec<Record>) -> impl Future<Output = Result<Vec<i64>, Refused>>;
}

/// The unit's partition clients.
struct Partitions<'a> {
    client: &'a Client,
    topic: &'a str,
    compression: Compression,
    clients: &'a RefCell<HashMap<i32, Arc<PartitionClient>>>,
}

impl Produce for Partitions<'_> {
    async fn produce(&self, part: i32, records: Vec<Record>) -> Result<Vec<i64>, Refused> {
        let known = self.clients.borrow().get(&part).cloned();
        let client = match known {
            Some(client) => client,
            None => {
                let made = tokio::time::timeout(
                    PRODUCE_BOUND,
                    self.client.partition_client(self.topic.to_string(), part, UnknownTopicHandling::Error),
                )
                .await;
                match made {
                    Ok(Ok(client)) => {
                        let client = Arc::new(client);
                        self.clients.borrow_mut().insert(part, client.clone());
                        client
                    }
                    Ok(Err(e)) => return Err(refusal(&e)),
                    Err(_) => return Err(Refused::Again(format!("no connection to its leader within {}s", PRODUCE_BOUND.as_secs()))),
                }
            }
        };
        match tokio::time::timeout(PRODUCE_BOUND, client.produce(records, self.compression)).await {
            Ok(Ok(offsets)) => Ok(offsets),
            Ok(Err(e)) => {
                let refused = refusal(&e);
                if !matches!(refused, Refused::Lasting(_)) {
                    // a new connection for the next try: the leader may have moved
                    self.clients.borrow_mut().remove(&part);
                }
                Err(refused)
            }
            Err(_) => {
                self.clients.borrow_mut().remove(&part);
                Err(Refused::Again(format!("no answer within {}s: the partition opens a new connection", PRODUCE_BOUND.as_secs())))
            }
        }
    }
}

/// One partition's part of a batch: its requests, sent one at a time, in
/// order, and what came of them.
#[derive(Debug, Default)]
pub(super) struct Lane {
    pub part: i32,
    /// The requests to send, in order: each the indices of its messages.
    pub queue: VecDeque<Vec<usize>>,
    /// The messages written, with their offsets, and those refused for good,
    /// with the broker's reason, since the batch's last settling.
    pub sent: Vec<(usize, i64)>,
    pub refused: Vec<(usize, String)>,
    /// Requests that failed since the last settling.
    pub errors: u64,
    /// When the request of each message settled since the last settling went
    /// out, and how long its answer took.
    pub timed: Vec<(usize, (u128, Duration))>,
    /// Why it holds: its first request failed in a way that may clear.
    pub held: Option<Refused>,
    /// The messages of the request that waits for its answer.
    pub in_flight: usize,
}

/// Each lane's requests, the lanes at once, one request at a time in each.
/// A lane stops at a refusal that may clear, or at a refused login, and begins
/// no request once `alive` says no.
pub(super) async fn send<P: Produce>(producer: &P, alive: &dyn Fn() -> bool, lanes: &mut [Lane], records: &[Record], untimed: &[bool]) {
    let running: Vec<Pin<Box<dyn Future<Output = ()> + '_>>> = lanes
        .iter_mut()
        .filter(|lane| !lane.queue.is_empty())
        .map(|lane| Box::pin(run_lane(producer, alive, lane, records, untimed)) as Pin<Box<dyn Future<Output = ()> + '_>>)
        .collect();
    all(running).await
}

async fn run_lane<P: Produce>(producer: &P, alive: &dyn Fn() -> bool, lane: &mut Lane, records: &[Record], untimed: &[bool]) {
    lane.held = None;
    while let Some(request) = lane.queue.front().filter(|_| alive()) {
        // a record with no time takes the time of this try (point 5), so a
        // hold does not age it
        let now = Utc::now();
        let chosen: Vec<Record> = request
            .iter()
            .map(|&i| {
                let mut record = records[i].clone();
                if untimed[i] {
                    record.timestamp = now;
                }
                record
            })
            .collect();
        lane.in_flight = request.len();
        let (sent_at, began) = (now_nanos(), Instant::now());
        let answer = producer.produce(lane.part, chosen).await;
        let request_time = (sent_at, began.elapsed());
        lane.in_flight = 0;
        match answer {
            Ok(offsets) => {
                let request = lane.queue.pop_front().expect("the request answered");
                lane.timed.extend(request.iter().map(|&i| (i, request_time)));
                lane.sent.extend(request.into_iter().zip(offsets));
            }
            Err(Refused::Lasting(why)) => {
                lane.errors += 1;
                let request = lane.queue.pop_front().expect("the request refused");
                if let [one] = request[..] {
                    lane.timed.push((one, request_time));
                    lane.refused.push((one, why));
                } else {
                    // split in two, in order, until the record it is about stands alone
                    let (first, second) = request.split_at(request.len() / 2);
                    lane.queue.push_front(second.to_vec());
                    lane.queue.push_front(first.to_vec());
                }
            }
            Err(held) => {
                lane.errors += 1;
                lane.held = Some(held);
                return;
            }
        }
    }
}

/// Every future to its end, polled in turn on this thread.
async fn all(mut futures: Vec<Pin<Box<dyn Future<Output = ()> + '_>>>) {
    std::future::poll_fn(|cx| {
        futures.retain_mut(|future| future.as_mut().poll(cx).is_pending());
        if futures.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}

/// A batch on its way: its records, its lanes, and each message's outcome.
pub(super) struct Batch {
    pub records: Vec<Record>,
    pub lanes: Vec<Lane>,
    /// Each message's outcome once known, and whether it had no time.
    done: Vec<Option<Result<(i32, i64), String>>>,
    untimed: Vec<bool>,
    sizes: Vec<usize>,
    /// Each message's request, once one settled it ([`Taken::request`]).
    times: Vec<Option<(u128, Duration)>>,
    /// The batch has keyless messages, put on the turn's partition.
    pub keyless: bool,
    /// The message a person let go of, and why it was held.
    pub released: Option<(usize, String)>,
}

/// What one sending of a batch's lanes came to.
#[derive(Debug, Default)]
pub(super) struct Round {
    pub records: u64,
    pub bytes: u64,
    pub errors: u64,
    pub refused: u64,
    /// The lanes that hold, and why.
    pub held: Vec<(i32, String)>,
    /// A lane holds because the broker does not know the partition.
    pub unknown: bool,
    pub login: Option<String>,
}

impl Batch {
    /// The batch's records, each on its partition: a key's, or the turn's
    /// for the keyless messages; each partition's requests of REQUEST_BYTES
    /// at most.
    pub fn of(taken: &[Taken], now: DateTime<Utc>, parts: u32, turn: u64) -> Batch {
        let n = taken.len();
        let mut batch = Batch {
            records: Vec::with_capacity(n),
            lanes: Vec::new(),
            done: (0..n).map(|_| None).collect(),
            untimed: vec![false; n],
            sizes: vec![0; n],
            times: vec![None; n],
            keyless: false,
            released: None,
        };
        let keyless_part = (turn % u64::from(parts.max(1))) as i32;
        let mut lanes: BTreeMap<i32, (Lane, usize)> = BTreeMap::new();
        for (i, t) in taken.iter().enumerate() {
            let (record, untimed) = match record_of(t.data, t.envelope, t.headers, t.trace, now) {
                Ok(made) => made,
                Err(why) => {
                    batch.done[i] = Some(Err(why));
                    // never sent: its hop took no time
                    batch.times[i] = Some((now_nanos(), Duration::ZERO));
                    // a placeholder: no request names it
                    batch.records.push(Record { key: None, value: None, headers: Vec::new(), timestamp: now });
                    continue;
                }
            };
            let part = match &record.key {
                Some(key) => partition_for_key(key, parts),
                None => {
                    batch.keyless = true;
                    keyless_part
                }
            };
            let size = record.approximate_size();
            let (lane, bytes) = lanes.entry(part).or_insert_with(|| (Lane { part, ..Lane::default() }, 0));
            match lane.queue.back_mut() {
                Some(request) if *bytes + size <= REQUEST_BYTES => {
                    request.push(i);
                    *bytes += size;
                }
                _ => {
                    lane.queue.push_back(vec![i]);
                    *bytes = size;
                }
            }
            batch.untimed[i] = untimed;
            batch.sizes[i] = size;
            batch.records.push(record);
        }
        batch.lanes = lanes.into_values().map(|(lane, _)| lane).collect();
        batch
    }

    /// What the lanes did since the last settling, taken into the outcomes.
    pub fn settle_round(&mut self) -> Round {
        let mut round = Round::default();
        for lane in &mut self.lanes {
            for (i, time) in lane.timed.drain(..) {
                self.times[i] = Some(time);
            }
            for (i, offset) in lane.sent.drain(..) {
                round.records += 1;
                round.bytes += self.sizes[i] as u64;
                self.done[i] = Some(Ok((lane.part, offset)));
            }
            for (i, why) in lane.refused.drain(..) {
                round.refused += 1;
                let size = self.sizes[i];
                self.done[i] = Some(Err(format!(
                    "partition {} refused the record for good ({size} bytes of key, value and headers): {why}",
                    lane.part
                )));
            }
            round.errors += std::mem::take(&mut lane.errors);
            match &lane.held {
                Some(Refused::Login(reason)) => round.login = Some(reason.clone()),
                Some(Refused::Again(why)) => round.held.push((lane.part, why.clone())),
                Some(Refused::Unknown(why)) => {
                    round.unknown = true;
                    round.held.push((lane.part, why.clone()));
                }
                Some(Refused::Lasting(_)) | None => {}
            }
        }
        round
    }

    /// The message the batch holds on: the first of those a partition holds.
    pub fn held(&self) -> Option<usize> {
        self.lanes.iter().filter(|lane| lane.held.is_some()).filter_map(|lane| lane.queue.front()?.first().copied()).min()
    }

    /// The messages of the requests that have no answer.
    pub fn in_flight(&self) -> usize {
        self.lanes.iter().map(|lane| lane.in_flight).sum()
    }

    /// The messages not settled yet.
    pub fn unsent(&self) -> usize {
        self.done.iter().filter(|d| d.is_none()).count()
    }

    /// Each message's outcome: written, with its partition and offset for
    /// its hop; refused for good, or released, a dead letter; else left to
    /// the bus.
    pub fn outcomes(mut self, topic: &str) -> Vec<Settled> {
        let released = self.released.take();
        self.done
            .into_iter()
            .zip(self.untimed)
            .enumerate()
            .map(|(i, (done, untimed))| match done {
                Some(Ok((part, offset))) => {
                    let mut answer = format!("{topic}/{part}@{offset}");
                    if untimed {
                        answer.push_str(" · no time: the time of the produce");
                    }
                    Settled::Sent(Some(answer))
                }
                Some(Err(why)) => Settled::Failed(Failed::Lasting(why)),
                None => match &released {
                    Some((held, why)) if *held == i => Settled::Released(why.clone()),
                    _ => Settled::Left,
                },
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::{json, Map, Value};

    use super::*;
    use super::super::KAFKA_OUT;

    fn ctx(pairs: &[(&str, Value)]) -> Result<Ctx, String> {
        let mut m = Map::new();
        m.insert("BROKERS".into(), json!("127.0.0.1:9092"));
        m.insert("TOPIC".into(), json!("orders"));
        m.insert("SUBJECT".into(), json!("orders.out"));
        for (k, v) in pairs {
            m.insert(k.to_string(), v.clone());
        }
        let config = vejas_connector::settings::read("kafka-out", &KAFKA_OUT, m, &Default::default())?;
        Ok(Ctx {
            name: "connector:orders_out".into(),
            place: "connector:orders_out".into(),
            nats_url: String::new(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config,
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        })
    }

    #[test]
    fn the_manifest_is_read_and_checked() {
        let s = OutSettings::read(&ctx(&[]).unwrap()).unwrap();
        assert_eq!((s.topic.as_str(), s.subject.as_str(), s.compression_name, s.batch), ("orders", "vx.orders.out", "lz4", 500));
        let s = OutSettings::read(&ctx(&[("COMPRESSION", json!("ZSTD")), ("BATCH", json!(1000)), ("SUBJECT", json!("vx.orders.>"))]).unwrap()).unwrap();
        assert_eq!((s.compression_name, s.batch, s.subject.as_str()), ("zstd", 1000, "vx.orders.>"));
        let refused = |pairs: &[(&str, Value)]| ctx(pairs).and_then(|ctx| OutSettings::read(&ctx)).err().unwrap_or_else(|| panic!("{pairs:?} was taken"));
        assert!(refused(&[("TOPIC", json!("a topic"))]).contains("no Kafka topic name"));
        assert!(refused(&[("SUBJECT", json!("vx..out"))]).contains("no subject"));
        assert!(refused(&[("COMPRESSION", json!("brotli"))]).starts_with("COMPRESSION is none, gzip, lz4, snappy or zstd"));
        for batch in [json!(0), json!(1001), json!("ten")] {
            assert!(refused(&[("BATCH", batch.clone())]).starts_with("BATCH is a whole number, 1 to 1000"), "{batch}");
        }
        assert!(refused(&[("SASL_MECHANISM", json!("PLAIN"))]).contains("goes with SECURITY"));
    }

    // The Java client computed these (kafka-clients 4.4.0, Utils.murmur2 and
    // BuiltInPartitioner.partitionForKey): the first six are the vectors of
    // its own UtilsTest, and the rest cover each tail length, an empty key,
    // a key of two-byte characters, and every byte value.
    #[test]
    fn murmur2_and_the_partition_are_the_java_clients() {
        let vectors: [(&[u8], i32, [i32; 3]); 15] = [
            (b"21", -973932308, [0, 3, 40]),
            (b"foobar", -790332482, [0, 0, 66]),
            (b"a-little-bit-long-string", -985981536, [2, 1, 12]),
            (b"a-little-bit-longer-string", -1486304829, [2, 0, 19]),
            (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971, [2, 3, 77]),
            (b"abc", 479470107, [0, 4, 7]),
            (b"", 275646681, [0, 2, 81]),
            (b"a", -1563381124, [1, 5, 24]),
            (b"ab", 316155434, [2, 0, 34]),
            (b"abcd", -1323649548, [2, 5, 0]),
            (b"abcde", 461995741, [1, 4, 41]),
            (b"k0", -704538303, [2, 2, 45]),
            (b"order-1001", 297523878, [0, 1, 78]),
            ("Zoë".as_bytes(), -1306457314, [1, 1, 34]),
            (b"srv-0", -107556484, [1, 2, 64]),
        ];
        for (key, hash, parts) in vectors {
            assert_eq!(murmur2(key), hash, "{:?}", String::from_utf8_lossy(key));
            let got = [3, 7, 100].map(|n| partition_for_key(key, n));
            assert_eq!(got, parts, "{:?}", String::from_utf8_lossy(key));
        }
        let every: Vec<u8> = (0..=255).collect();
        assert_eq!(murmur2(&every), -1948347274);
    }

    fn context() -> trace::Context {
        trace::Context::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", Some("vendor=1")).unwrap()
    }

    // Point 5, row by row.
    #[test]
    fn a_message_becomes_a_record_as_point_5_says() {
        let now = DateTime::from_timestamp_millis(1_800_000_000_000).unwrap();
        let envelope = Envelope {
            key: Some("k-1".into()),
            headers: vec![("eventType".into(), "login".into()), ("eventType".into(), "audit".into()), ("src".into(), "e2e".into())],
            time: Some(1_764_000_000_123),
            id: Some("emit-7".into()),
            ..Envelope::default()
        };
        let (record, untimed) = record_of(b"{\"n\":1}", &envelope, &envelope.headers, &context(), now).unwrap();
        assert!(!untimed);
        assert_eq!(record.value.as_deref(), Some(&b"{\"n\":1}"[..]));
        assert_eq!(record.key.as_deref(), Some(&b"k-1"[..]));
        assert_eq!(record.timestamp.timestamp_millis(), 1_764_000_000_123);
        let headers: Vec<(&str, &str)> = record.headers.iter().map(|(n, v)| (std::str::from_utf8(n).unwrap(), std::str::from_utf8(v.as_deref().unwrap()).unwrap())).collect();
        assert_eq!(
            headers,
            [
                ("eventType", "login"),
                ("eventType", "audit"),
                ("src", "e2e"),
                ("Vejas-Emit-Id", "emit-7"),
                ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
                ("tracestate", "vendor=1"),
            ]
        );
        // no key, no time, no id, no tracestate: no key, the time of the
        // produce (said), no id header
        let bare = trace::Context::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00", None).unwrap();
        let (record, untimed) = record_of(b"", &Envelope::default(), &[], &bare, now).unwrap();
        assert!(untimed);
        assert_eq!((record.key, record.value.as_deref(), record.timestamp), (None, Some(&b""[..]), now));
        let names: Vec<&str> = record.headers.iter().map(|(n, _)| std::str::from_utf8(n).unwrap()).collect();
        assert_eq!(names, ["traceparent"]);
        // a time no record can carry
        let before = Envelope { time: Some(-5), ..Envelope::default() };
        assert!(record_of(b"x", &before, &[], &bare, now).unwrap_err().contains("before 1970"));
        let far = Envelope { time: Some(i64::MAX), ..Envelope::default() };
        assert!(record_of(b"x", &far, &[], &bare, now).unwrap_err().contains("no time a Kafka record can carry"));
    }

    // What each answer of the broker means for a request.
    #[test]
    fn a_refusal_is_for_good_or_may_clear() {
        use rskafka::client::error::RequestContext;
        let server = |protocol_error| KafkaError::ServerError {
            protocol_error,
            error_message: None,
            request: RequestContext::Partition("t".into(), 0),
            response: None,
            is_virtual: false,
        };
        for lasting in [
            ProtocolError::MessageTooLarge,
            ProtocolError::RecordListTooLarge,
            ProtocolError::InvalidRecord,
            ProtocolError::InvalidTimestamp,
            ProtocolError::CorruptMessage,
        ] {
            assert!(matches!(refusal(&server(lasting)), Refused::Lasting(_)), "{lasting:?}");
        }
        for again in [
            ProtocolError::NotLeaderOrFollower,
            ProtocolError::LeaderNotAvailable,
            ProtocolError::RequestTimedOut,
            ProtocolError::NotEnoughReplicas,
            ProtocolError::NotEnoughReplicasAfterAppend,
            ProtocolError::TopicAuthorizationFailed,
        ] {
            assert!(matches!(refusal(&server(again)), Refused::Again(_)), "{again:?}");
        }
        assert!(matches!(refusal(&server(ProtocolError::UnknownTopicOrPartition)), Refused::Unknown(_)));
        use rskafka::{ConnectionError, SaslError};
        let login = KafkaError::Connection(ConnectionError::SaslFailed(SaslError::Mechanism("the server's proof is wrong".into())));
        assert!(matches!(refusal(&login), Refused::Login(_)));
    }

    /// A broker in memory: it records each request, and answers as `answer`
    /// says for the request's partition, records and try.
    struct Fake<F: Fn(i32, &[Record], u32) -> Result<(), Refused>> {
        answer: F,
        requests: RefCell<Vec<(i32, Vec<String>)>>,
        tries: RefCell<HashMap<i32, u32>>,
        logs: RefCell<HashMap<i32, i64>>,
        /// Requests of a partition in flight at once, at most.
        inflight: RefCell<HashMap<i32, u32>>,
        most_inflight: Cell<u32>,
    }

    impl<F: Fn(i32, &[Record], u32) -> Result<(), Refused>> Fake<F> {
        fn new(answer: F) -> Self {
            Fake {
                answer,
                requests: RefCell::default(),
                tries: RefCell::default(),
                logs: RefCell::default(),
                inflight: RefCell::default(),
                most_inflight: Cell::new(0),
            }
        }
    }

    impl<F: Fn(i32, &[Record], u32) -> Result<(), Refused>> Produce for Fake<F> {
        async fn produce(&self, part: i32, records: Vec<Record>) -> Result<Vec<i64>, Refused> {
            let values: Vec<String> =
                records.iter().map(|r| String::from_utf8_lossy(r.value.as_deref().unwrap_or_default()).trim_end().to_string()).collect();
            self.requests.borrow_mut().push((part, values));
            let now = {
                let mut inflight = self.inflight.borrow_mut();
                let n = inflight.entry(part).or_default();
                *n += 1;
                *n
            };
            self.most_inflight.set(self.most_inflight.get().max(now));
            // the answer comes after the other partitions' requests went out
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            *self.inflight.borrow_mut().get_mut(&part).unwrap() -= 1;
            let try_ = {
                let mut tries = self.tries.borrow_mut();
                let t = tries.entry(part).or_default();
                *t += 1;
                *t
            };
            (self.answer)(part, &records, try_)?;
            let mut logs = self.logs.borrow_mut();
            let next = logs.entry(part).or_default();
            let first = *next;
            *next += records.len() as i64;
            Ok((first..*next).collect())
        }
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    }

    /// Messages with these keys (None: keyless) and values "0", "1"...
    fn taken_of(keys: &[Option<&str>], sizes: &[usize]) -> (Vec<Envelope>, Vec<Vec<u8>>, trace::Context) {
        let envelopes = keys.iter().map(|k| Envelope { key: k.map(str::to_string), time: Some(1_000), ..Envelope::default() }).collect();
        let data = (0..keys.len())
            .map(|i| {
                let mut v = i.to_string().into_bytes();
                if let Some(size) = sizes.get(i).filter(|s| **s > 0) {
                    v.resize(*size, b' ');
                }
                v
            })
            .collect();
        (envelopes, data, context())
    }

    fn batch_of(envelopes: &[Envelope], data: &[Vec<u8>], trace: &trace::Context, parts: u32, turn: u64) -> Batch {
        let taken: Vec<Taken> = envelopes.iter().zip(data).map(|(e, d)| Taken { data: d, subject: "vx.orders.out", stream_seq: None, envelope: e, headers: &e.headers, trace, delivery: None, request: Default::default() }).collect();
        Batch::of(&taken, DateTime::from_timestamp_millis(5_000).unwrap(), parts, turn)
    }

    fn values(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    // A keyed message goes to its key's partition, the keyless ones of a
    // batch to the turn's; each partition's requests are 1 MB at most, and
    // a record larger alone goes alone.
    #[test]
    fn each_message_goes_to_its_partition_in_requests_of_a_megabyte() {
        // "21" goes to 0 of 3, "a" to 1, "ab" to 2 (the Java client's)
        let (e, d, t) = taken_of(&[Some("21"), None, Some("a"), Some("ab"), None, Some("21")], &[]);
        let batch = batch_of(&e, &d, &t, 3, 7);
        let lanes: Vec<(i32, Vec<Vec<usize>>)> = batch.lanes.iter().map(|l| (l.part, l.queue.iter().cloned().collect())).collect();
        // keyless: turn 7 of 3 partitions is partition 1
        assert_eq!(lanes, [(0, vec![vec![0, 5]]), (1, vec![vec![1, 2, 4]]), (2, vec![vec![3]])]);
        assert!(batch.keyless);
        let (e, d, t) = taken_of(&[Some("21"), Some("21"), Some("21"), Some("21")], &[600_000, 300_000, 1_200_000, 10]);
        let batch = batch_of(&e, &d, &t, 3, 0);
        let lanes: Vec<Vec<usize>> = batch.lanes[0].queue.iter().cloned().collect();
        assert_eq!(lanes, [vec![0, 1], vec![2], vec![3]]);
        assert!(!batch.keyless);
    }

    // The order (point 3): one request at a time in each partition, the
    // partitions at once; a refusal that may clear holds the partition at
    // its request, which goes again before the next one; nothing is said
    // written before the broker answered for it.
    #[test]
    fn a_partition_holds_its_request_and_sends_it_again_before_the_next() {
        let keys = [Some("21"), Some("21"), Some("21"), Some("21"), Some("21"), Some("a"), Some("a")];
        let (e, d, t) = taken_of(&keys, &[400_000, 400_000, 400_000, 400_000, 400_000, 0, 0]);
        let mut batch = batch_of(&e, &d, &t, 3, 0);
        // partition 0's second request of three fails once, as a leader that moved
        let fake = Fake::new(|part, _, try_| if part == 0 && try_ == 2 { Err(Refused::Again("NotLeaderOrFollower".into())) } else { Ok(()) });
        let rt = rt();
        rt.block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        let round = batch.settle_round();
        assert_eq!(round.held, [(0, "NotLeaderOrFollower".to_string())]);
        assert_eq!((round.records, round.errors), (4, 1), "the first request of each partition is written");
        assert_eq!(batch.unsent(), 3);
        // the hold: nothing after the request held went out
        assert_eq!(*fake.requests.borrow(), [(0, values(&["0", "1"])), (1, values(&["5", "6"])), (0, values(&["2", "3"]))]);
        rt.block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        let round = batch.settle_round();
        assert!(round.held.is_empty() && round.records == 3, "{round:?}");
        let requests = fake.requests.borrow().clone();
        assert_eq!(
            requests,
            [(0, values(&["0", "1"])), (1, values(&["5", "6"])), (0, values(&["2", "3"])), (0, values(&["2", "3"])), (0, values(&["4"]))]
        );
        assert_eq!(fake.most_inflight.get(), 1, "one request at a time in a partition");
        let outcomes = batch.outcomes("orders");
        let at = ["orders/0@0", "orders/0@1", "orders/0@2", "orders/0@3", "orders/0@4", "orders/1@0", "orders/1@1"];
        assert_eq!(outcomes, at.map(|a| Settled::Sent(Some(a.to_string()))));
    }

    // A request refused for good is split in two, in order, until the
    // record it is about stands alone: that one is a dead letter, the
    // others are written, in their order.
    #[test]
    fn a_record_refused_for_good_is_found_and_the_others_are_written() {
        let keys = [Some("21"); 6];
        let (e, d, t) = taken_of(&keys, &[]);
        let mut batch = batch_of(&e, &d, &t, 3, 0);
        let fake = Fake::new(|_, records: &[Record], _| {
            if records.iter().any(|r| r.value.as_deref() == Some(&b"4"[..])) {
                Err(Refused::Lasting("MessageTooLarge".into()))
            } else {
                Ok(())
            }
        });
        rt().block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        let round = batch.settle_round();
        assert_eq!((round.records, round.refused, round.held.len()), (5, 1, 0));
        let written: Vec<Vec<String>> =
            fake.requests.borrow().iter().map(|(_, v)| v.clone()).filter(|v| !v.contains(&"4".to_string())).collect();
        assert_eq!(written, [values(&["0", "1", "2"]), values(&["3"]), values(&["5"])]);
        let outcomes = batch.outcomes("orders");
        assert_eq!(outcomes[3], Settled::Sent(Some("orders/0@3".into())));
        match &outcomes[4] {
            Settled::Failed(Failed::Lasting(why)) => {
                assert!(why.starts_with("partition 0 refused the record for good (") && why.ends_with("bytes of key, value and headers): MessageTooLarge"), "{why}")
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(outcomes[5], Settled::Sent(Some("orders/0@4".into())));
    }

    // A refused login stops the lane; a partition the broker does not know
    // holds it, and says so for the metadata to be read again.
    #[test]
    fn a_refused_login_and_an_unknown_partition_are_told_apart() {
        let (e, d, t) = taken_of(&[Some("21"), Some("a")], &[]);
        let mut batch = batch_of(&e, &d, &t, 3, 0);
        let fake = Fake::new(|part, _, _| {
            if part == 0 {
                Err(Refused::Login("Sasl handshake failed".into()))
            } else {
                Err(Refused::Unknown("UnknownTopicOrPartition".into()))
            }
        });
        rt().block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        let round = batch.settle_round();
        assert_eq!(round.login.as_deref(), Some("Sasl handshake failed"));
        assert!(round.unknown && round.held == [(1, "UnknownTopicOrPartition".to_string())], "{round:?}");
        assert_eq!(batch.outcomes("t"), [Settled::Left, Settled::Left]);
    }

    // A message whose time no record carries is a dead letter at once, and
    // the hop of one with no time says the time is the produce's.
    #[test]
    fn a_message_with_no_time_says_so_and_one_with_a_wrong_time_is_refused() {
        let envelopes = vec![
            Envelope::default(),
            Envelope { time: Some(-1), ..Envelope::default() },
            Envelope { time: Some(7), ..Envelope::default() },
        ];
        let data = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
        let trace = context();
        let mut batch = batch_of(&envelopes, &data, &trace, 1, 0);
        let fake = Fake::new(|_, _, _| Ok(()));
        rt().block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        batch.settle_round();
        let outcomes = batch.outcomes("t");
        assert_eq!(outcomes[0], Settled::Sent(Some("t/0@0 · no time: the time of the produce".into())));
        assert!(matches!(&outcomes[1], Settled::Failed(Failed::Lasting(why)) if why.contains("before 1970")), "{:?}", outcomes[1]);
        assert_eq!(outcomes[2], Settled::Sent(Some("t/0@1".into())));
        assert_eq!(*fake.requests.borrow(), [(0, values(&["a", "c"]))]);
    }

    // A record with no time takes the time of each try (point 5): a hold
    // does not age it. One with a time keeps it.
    #[test]
    fn a_record_with_no_time_takes_the_time_of_each_try() {
        let envelopes = vec![Envelope::default(), Envelope { time: Some(7), ..Envelope::default() }];
        let data = vec![b"a".to_vec(), b"c".to_vec()];
        let trace = context();
        let mut batch = batch_of(&envelopes, &data, &trace, 1, 0);
        let times = RefCell::new(Vec::new());
        let fake = Fake::new(|_, records: &[Record], try_| {
            times.borrow_mut().push((records[0].timestamp.timestamp_millis(), records[1].timestamp.timestamp_millis()));
            if try_ == 1 {
                Err(Refused::Again("RequestTimedOut".into()))
            } else {
                Ok(())
            }
        });
        let rt = rt();
        let before = Utc::now().timestamp_millis();
        rt.block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        batch.settle_round();
        std::thread::sleep(Duration::from_millis(5));
        rt.block_on(send(&fake, &|| true, &mut batch.lanes, &batch.records, &batch.untimed));
        batch.settle_round();
        let times = times.borrow().clone();
        assert_eq!(times.len(), 2, "{times:?}");
        assert!(times[0].0 >= before && times[1].0 >= times[0].0 + 5, "each try its own time: {times:?}");
        assert_eq!((times[0].1, times[1].1), (7, 7), "a message's own time stays");
    }

    /// A broker that answers after `after`, or never (None), and a unit that
    /// is told to stop 30 ms after the first request begins.
    struct Stop {
        after: Option<Duration>,
        told: Cell<bool>,
        begun: Cell<u32>,
    }

    impl Produce for Stop {
        async fn produce(&self, _: i32, records: Vec<Record>) -> Result<Vec<i64>, Refused> {
            self.begun.set(self.begun.get() + 1);
            tokio::time::sleep(Duration::from_millis(30)).await;
            self.told.set(true);
            match self.after {
                Some(after) => tokio::time::sleep(after).await,
                None => std::future::pending().await,
            }
            Ok((0..records.len() as i64).collect())
        }
    }

    /// Two requests of one partition, sent to `broker` with 500 ms for the
    /// answers: whether they were given up, the batch and the time it took.
    fn stopped(broker: &Stop) -> (bool, Batch, Duration) {
        let (envelopes, data, trace) = taken_of(&[Some("k"), Some("k")], &[REQUEST_BYTES, REQUEST_BYTES]);
        let mut batch = batch_of(&envelopes, &data, &trace, 1, 0);
        let alive = || !broker.told.get();
        let began = Instant::now();
        let given_up = rt().block_on(until_stopped(
            &alive,
            &|| broker.told.get(),
            Duration::from_millis(500),
            send(broker, &alive, &mut batch.lanes, &batch.records, &batch.untimed),
        ));
        (given_up, batch, began.elapsed())
    }

    #[test]
    fn a_stop_waits_for_the_request_in_flight_and_begins_no_other() {
        let broker = Stop { after: Some(Duration::from_millis(200)), told: Cell::new(false), begun: Cell::new(0) };
        let (given_up, mut batch, _) = stopped(&broker);
        assert!(!given_up);
        assert_eq!(broker.begun.get(), 1);
        assert_eq!(batch.settle_round().records, 1);
        assert_eq!((batch.in_flight(), batch.unsent(), batch.held()), (0, 1, None));
        assert!(matches!(&batch.outcomes("t")[..], [Settled::Sent(_), Settled::Left]));
    }

    #[test]
    fn a_stop_gives_up_a_request_with_no_answer_at_its_bound() {
        let broker = Stop { after: None, told: Cell::new(false), begun: Cell::new(0) };
        let (given_up, mut batch, took) = stopped(&broker);
        assert!(given_up && took >= Duration::from_millis(500) && took < Duration::from_secs(3), "{took:?}");
        assert_eq!(broker.begun.get(), 1);
        assert_eq!(batch.settle_round().records, 0);
        assert_eq!(batch.in_flight(), 1, "the request that waits, not the one behind it");
        assert!(matches!(&batch.outcomes("t")[..], [Settled::Left, Settled::Left]));
        assert!(unanswered_line(1, Duration::from_millis(4700)).unwrap().starts_with("1 message(s) had no answer"));
        assert_eq!(unanswered_line(0, Duration::from_secs(1)), None);
    }

    #[test]
    fn what_is_in_hand_and_no_longer_the_units_is_not_waited_for() {
        let began = Instant::now();
        let given_up = rt().block_on(until_stopped(&|| false, &|| false, Duration::from_secs(60), std::future::pending()));
        assert!(given_up && began.elapsed() < Duration::from_secs(5));
    }

    // A topic made again with fewer partitions stops the unit; one that grew
    // is written to from the next batch. A partition the metadata no longer
    // lists reads the metadata again.
    #[test]
    fn fewer_partitions_stop_the_unit_and_more_are_taken() {
        assert_eq!(parts_now("t", 3, 6), Ok(Some(6)));
        assert_eq!(parts_now("t", 3, 3), Ok(None));
        let fewer = parts_now("t", 6, 3).unwrap_err();
        assert!(fewer.contains("went from 6 partitions to 3") && fewer.contains("deleted and made again"), "{fewer}");
        let missing = KafkaError::InvalidResponse("Could not find metadata for partition 4 in topic \"t\"".into());
        assert!(matches!(refusal(&missing), Refused::Unknown(_)));
        assert!(matches!(refusal(&KafkaError::InvalidResponse("Expected a single topic in response, got 2".into())), Refused::Again(_)));
    }
}
