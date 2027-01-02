//! kafka-in: the runtime reads a Kafka topic onto the bus itself (ADR-0044,
//! step 3), on the patched rskafka in `third_party/rskafka`.
//!
//! **Threads.** A unit runs on its supervisor's thread, which drives a
//! current-thread tokio runtime of its own with `block_on`. Every 200 ms it
//! takes a step, outside the runtime: it reads the share of the topic's
//! partitions (`lease::Share`), starts a task for each partition this
//! instance holds and stops each one it no longer holds, tells the share how
//! each one's fetches go, and commits and releases what stopped. Between two
//! steps the runtime runs the tasks: one per partition held, each with its
//! own connection to its leader, and one that reads the topic's metadata
//! every 30 s. A task waits on the network only; the decode, the publish,
//! the dead letters, the hops and the commit run in `spawn_blocking`, since
//! the bus and the lease module wait on runtimes of their own and are never
//! called from async code.
//!
//! **The start.** Each step of it (the cluster's connection and metadata,
//! the topic's metadata, a partition's latest offset) has 30 s, its error
//! naming the brokers, and gives way to a stop within a step. The client
//! passes over a broker that does not finish its connection, handshake and
//! login within 10 s, by its address. The metadata's partitions must be 0
//! to n-1, 10,000 at most.
//!
//! **One partition.** A fetch waits 500 ms at most for one record or more
//! and takes at most FETCH_MAX_BYTES of batches. A permit of the process's
//! decodes semaphore (VEJAS_KAFKA_DECODES, 2 by default) is held from the
//! decode to the last confirm. The records are published in chunks of 1,024
//! records or 4 MiB, each confirmed by the stream. A commit is a fence, a
//! renewal of the partition's lease that must say it still holds, then the
//! next offset written to VEJAS_OFFSETS, at most once a second and only when
//! it moved; and when the partition stops. No commit follows a lost lease.
//!
//! **A batch it cannot read** (`publish.rs`, rule 4, amendment B of the
//! ADR). The client reads past it, its length field framing it, and the
//! skip goes up to the first batch read after it, whose CRC holds: the
//! letter gives those offsets exactly. Met again behind the cursor, as a
//! broker that finds a batch by the last offset its header claims sends it,
//! it is passed over. A batch the partition has no letter of gets one from
//! the cursor, even one that starts before it. With nothing readable after
//! it, the partition fetches again at the frame cap; then it skips by its
//! header's last offset, when below the high watermark, the letter saying
//! the last offset is unknown and every offset past the first counted lost.
//! A batch whose offsets a log cannot have holds the partition,
//! dead-lettered once, and so does a first batch whose length field goes
//! past the response; one at the high watermark that starts at the cursor
//! is one the log took while the broker read, left for the next fetch.
//! Nothing at or past the high watermark is stored or committed. A batch
//! dead-lettered and met again with nothing readable after it, even at the
//! frame cap, stops the partition: it says so once a minute, with the key to
//! move in VEJAS_OFFSETS, and the pause between its tries doubles, up to
//! 5 s.
//!
//! **Order.** A refusal that may clear (a full stream, no leader) holds the
//! partition at that record, and it is sent again with what follows it. The
//! records after it in its chunk may be stored already: they are then on the
//! bus before it, and dropped as copies when they are sent again. The driver
//! counts them, `vejas_kafka_out_of_order_total`; a chunk the bus did not
//! confirm as a whole may have stored some of its records, which no answer
//! names, and those are not counted.
//!
//! **Memory, per instance.** The worst case:
//!
//! ```text
//! M ≤ C + (H + U)·R + N·(B + S + max(P + 4 MiB, 2K + m))
//! ```
//!
//! - `H` partitions held across the instance's kafka-in units, `U` units.
//! - `R` one fetch response. FETCH_MAX_BYTES (`F`) bounds it, but the
//!   first batch comes whole (KIP-74), up to the topic's max.message.bytes.
//!   Whatever the broker sends, the client reads no frame past its cap,
//!   which the driver sets to `F + B + 1 MiB`: a first batch past it could
//!   not be decoded within `B` either, and its partition stops on an error
//!   that names VEJAS_KAFKA_DECODE_BYTES. Each partition holds its response;
//!   each unit parses one at a time, while it holds the frame and its copy.
//! - `N` the decodes semaphore's permits, `B` the decode budget
//!   (VEJAS_KAFKA_DECODE_BYTES, a power of two, 32 MiB by default).
//! - `S` the batches' own structs, which the budget leaves out: 80 bytes per
//!   batch, at least 61 bytes of `R` each, so `S ≤ 1.32·R`.
//! - `P` zstd's history, at most `B` when `B` is a power of two (the client
//!   writes a frame's window down to the budget left), and 4 MiB of zstd
//!   tables. LZ4's buffers, 12 MiB with linked blocks of 4 MiB, and
//!   snappy's, at most what the budget has left, fit under it. The decoders
//!   are gone before a record is handed out.
//! - `K` a chunk, 4 MiB, held by the bus client and copied into its buffer
//!   while it sends; `m` the bus's largest message, past which a record is
//!   refused before it is held.
//! - `C` the process.
//!
//! With the defaults (`B` = 32 MiB, `N` = 2, `F` = 1 MiB, `m` = 1 MiB) and
//! each response at `F`: `M ≤ C + (H + U)·1 MiB + 2·(32 + 1.3 + 36) MiB`,
//! that is `C + (H + U) MiB + 139 MiB`. At the frame cap, 34 MiB a response,
//! the `(H + U)·R` term is 34 MiB a partition, and `S` 45 MiB a permit.

mod connection;
mod log;
mod mapping;
#[cfg(test)]
mod memory;
mod out;
mod partition;
mod probe;
mod publish;

use crate::connectors::manifest::Rule;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use rskafka::client::Client;
use serde_json::{json, Value};
use tokio::sync::{watch, Semaphore};
use vejas_connector::lease::{self, Held, Share};
use vejas_connector::{bus, carry, environment, names, HopEvent, Host};

use std::sync::LazyLock;
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind, Setting};
use connection::CONNECTION;
use crate::connectors::http_client::PROBE;
use crate::connectors::{places, Ctx, Driver};
use crate::metrics;

use connection::Connection;
use log::{Log, Other, Record};
use log::Commit;
use partition::{Exit, Fenced, FirstStart, Health};

/// The decode budget of one fetch, unless VEJAS_KAFKA_DECODE_BYTES says.
const DECODE_BYTES: usize = 32 << 20;
/// How many fetches decode at once in the instance, unless
/// VEJAS_KAFKA_DECODES says.
const DECODES: usize = 2;
const FETCH_MAX_BYTES: u64 = 1 << 20;
/// How often the unit takes its step.
const STEP: Duration = Duration::from_millis(200);
/// How often the topic's metadata is read, for new partitions.
const METADATA_EVERY: Duration = Duration::from_secs(30);
/// How long a stopping unit waits for its tasks.
const STOP_WAIT: Duration = Duration::from_secs(5);
/// The most a step of the start may take: the cluster's connection and its
/// metadata, the topic's metadata, a partition's latest offset. A broker that
/// takes the connection and never answers held the start for good, a stop
/// unheard (the review of #96).
const START_BOUND: Duration = Duration::from_secs(30);
/// The most one broker's connection, handshake and login may take before the
/// next broker is tried.
const CONNECT_BOUND: Duration = Duration::from_secs(10);
/// The most partitions a topic kafka-in reads may have: the share walks
/// each.
const MAX_PARTS: usize = 10_000;

/// VEJAS_KAFKA_DECODE_BYTES: what the records of one fetch may take once
/// decoded. A power of two: zstd's window takes the next one, and a budget
/// just above a power of two takes close to three times itself.
pub fn decode_bytes() -> Result<usize, String> {
    let set = environment::set_as("VEJAS_KAFKA_DECODE_BYTES");
    let Some(value) = environment::given(set.as_deref()) else { return Ok(DECODE_BYTES) };
    let n: usize = value
        .parse()
        .map_err(|_| format!("VEJAS_KAFKA_DECODE_BYTES = {value:?} is no number of bytes"))?;
    if !n.is_power_of_two() || n < 1 << 20 {
        return Err(format!(
            "VEJAS_KAFKA_DECODE_BYTES = {n} is not a power of two of 1 MiB or more: zstd's window takes the next power of two, so a fetch decoded within a budget just above one takes close to three times it (ADR-0044)"
        ));
    }
    Ok(n)
}

/// VEJAS_KAFKA_DECODES: how many fetches decode at once in the instance,
/// across its partitions and units.
fn decode_permits() -> Result<usize, String> {
    let set = environment::set_as("VEJAS_KAFKA_DECODES");
    let Some(value) = environment::given(set.as_deref()) else { return Ok(DECODES) };
    match value.parse::<usize>() {
        Ok(n @ 1..=64) => Ok(n),
        _ => Err(format!("VEJAS_KAFKA_DECODES = {value:?} is not a count from 1 to 64")),
    }
}

/// The instance's kafka-in settings, checked when the runtime starts: it
/// refuses to start on a wrong one, and says why.
pub fn check_instance() -> Result<(), String> {
    decode_bytes()?;
    decode_permits()?;
    Ok(())
}

/// The decodes semaphore, one for the process.
fn decodes() -> Arc<Semaphore> {
    static DECODING: OnceLock<Arc<Semaphore>> = OnceLock::new();
    DECODING.get_or_init(|| Arc::new(Semaphore::new(decode_permits().unwrap_or(DECODES)))).clone()
}

pub(super) struct KafkaIn;

static KAFKA_IN: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("TOPIC", "the topic it reads"),
        needed("SUBJECT", "where it publishes each record"),
        setting(
            "START",
            Kind::OneOf { among: &["earliest", "latest"], default: Some("earliest") },
            "where the unit's first start reads from",
        ),
        text("TIME_FIELD", "a top-level field of the records' JSON values that gives their time; the record's time when unset"),
        whole("FETCH_MAX_BYTES", 1024, 64 << 20, FETCH_MAX_BYTES, "the most bytes of batches one fetch takes"),
    ];
    joined(&[&own, CONNECTION])
});

static KAFKA_OUT: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("TOPIC", "the topic it writes"),
        needed("SUBJECT", "what it consumes"),
        setting(
            "COMPRESSION",
            Kind::OneOf { among: &["none", "gzip", "lz4", "snappy", "zstd"], default: Some("lz4") },
            "how the batches are compressed",
        ),
        whole("BATCH", 1, 1000, out::BATCH as u64, "the most messages of a batch"),
    ];
    joined(&[&own, CONNECTION, PROBE, HOLD])
});

impl Driver for KafkaIn {
    fn kind(&self) -> &'static str {
        // not a singleton: its instances share the topic's partitions
        "source:kafka"
    }
    fn about(&self) -> &'static str {
        "Reads a Kafka topic onto SUBJECT (ADR-0044), its partitions shared among the instances that run it; offsets are kept in <stream>_OFFSETS and committed after the stream confirmed each record. Kerberos: kcat and the exec drivers."
    }
    fn settings(&self) -> &'static [Setting] {
        &KAFKA_IN
    }
    fn keeps(&self) -> bool {
        true
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        run(ctx)
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        probe::probe(ctx)
    }
}

pub(super) struct KafkaOut;

impl Driver for KafkaOut {
    fn kind(&self) -> &'static str {
        // not a singleton: its instances share the subject's messages
        "sink:kafka"
    }
    fn about(&self) -> &'static str {
        "Writes the messages of SUBJECT to a Kafka topic (ADR-0044) in batches, each acked once the broker answered with acks=all; a record the broker refuses for good is dead-lettered. No topic is created. Kerberos: kcat and the exec drivers."
    }
    fn settings(&self) -> &'static [Setting] {
        &KAFKA_OUT
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        out::run(ctx)
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        out::probe(ctx)
    }
    fn carries(&self) -> vejas_connector::envelope::Carries {
        // the four parts of ADR-0043's table: no flow is refused for it
        vejas_connector::envelope::Carries::ALL
    }
}

/// TOPIC, checked: a Kafka topic's name.
fn topic_of(config: &crate::connectors::Config) -> Result<String, String> {
    let topic = config.need("TOPIC")?;
    if topic.is_empty() || topic.len() > 249 || !topic.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)) {
        return Err(format!("TOPIC {topic:?} is no Kafka topic name: 1 to 249 letters, digits, '.', '_' or '-'"));
    }
    Ok(topic)
}

/// SUBJECT, which a record is published to.
fn subject_of(config: &crate::connectors::Config) -> Result<String, String> {
    let subject = config.need("SUBJECT")?;
    if subject.is_empty() || subject.contains([' ', '\t', '\r', '\n', '*', '>']) || subject.split('.').any(str::is_empty) {
        return Err(format!("SUBJECT {subject:?} is no subject to publish to"));
    }
    Ok(subject)
}

fn time_field_of(config: &crate::connectors::Config) -> Result<Option<String>, String> {
    match config.str("TIME_FIELD") {
        Some(field) if field.is_empty() => Err("TIME_FIELD names a top-level field of the records' JSON values".into()),
        field => Ok(field),
    }
}

pub(super) use connection::RULES as CONNECTION_RULES;
pub(super) use out::RULES as OUT_RULES;

pub(super) const IN_RULES: &[Rule] = &[
    Rule { reads: &["TOPIC"], of: |config| topic_of(config).map(drop) },
    Rule { reads: &["SUBJECT"], of: |config| subject_of(config).map(drop) },
    Rule { reads: &["TIME_FIELD"], of: |config| time_field_of(config).map(drop) },
];

/// A unit's manifest, checked.
pub(super) struct Settings {
    pub topic: String,
    pub subject: String,
    pub start_latest: bool,
    pub time_field: Option<String>,
    pub fetch_max_bytes: i32,
    pub connection: Connection,
}

impl Settings {
    fn read(ctx: &Ctx) -> Result<Settings, String> {
        let config = &ctx.config;
        let topic = topic_of(config)?;
        let subject = subject_of(config)?;
        let start_latest = config.str("START").as_deref() == Some("latest");
        let time_field = time_field_of(config)?;
        let fetch_max_bytes = config.whole("FETCH_MAX_BYTES")?;
        Ok(Settings {
            topic,
            subject: ctx.subject(&subject)?,
            start_latest,
            time_field,
            fetch_max_bytes: fetch_max_bytes as i32,
            connection: Connection::read(config)?,
        })
    }
}

/// What a unit's tasks share.
struct Unit {
    pub name: String,
    /// What it keeps is under this name ([`Ctx::place`]).
    pub place: String,
    pub subject: String,
    pub subj_root: String,
    pub settings: Settings,
    pub client: Client,
    pub bus: bus::Bus,
    pub js: bus::JetStream,
    pub offsets: bus::Kv,
    pub share: Share,
    pub host: Arc<dyn Host>,
    pub first: FirstStart,
    /// When the record of the first start that the run read was written.
    first_stored: SystemTime,
    /// The log the run reads, as the broker named it at its start: its
    /// commits carry it, and another one ends the run.
    pub log: Log,
    pub decode_bytes: usize,
    /// `kafka.<unit>.<topic>`, escaped: the unit's keys in VEJAS_OFFSETS.
    keys: String,
}

impl Unit {
    /// The most a fetch asks for: the frame cap less the 1 MiB it keeps for
    /// the response around the records (rule 4).
    pub fn cap_bytes(&self) -> i32 {
        i32::try_from(self.settings.fetch_max_bytes as usize + self.decode_bytes).unwrap_or(i32::MAX)
    }

    /// Where the record of the unit's first start is kept.
    fn start_key(&self) -> String {
        format!("{}.start", self.keys)
    }

    /// Where a partition's next offset is kept.
    pub fn offset_key(&self, part: u32) -> String {
        offset_key_of(&self.keys, part)
    }

    /// Every commit of a partition's offset: the lease renewed first, and
    /// nothing written when it is lost (rule 2). It waits on the bus, so it
    /// runs on the unit's thread or in `spawn_blocking` (rule 1).
    pub fn commit(&self, held: Held, next: i64) -> Fenced {
        let fenced = partition::fence_then_put(
            || self.share.renew(held),
            || self.offsets.put_with(&self.offset_key(held.part), next.to_string(), &[(log::HEADER, &self.log.written())]).map(drop),
        );
        if fenced == Fenced::Lost {
            eprintln!(
                "[{}] kafka-in {}/{}: the lease is lost, so offset {next} is not committed; the instance that holds the partition now reads on from its own commit",
                self.name, self.settings.topic, held.part
            );
        }
        fenced
    }
}

/// A name as one token of a key: what is not a letter, a digit, `_` or `-`
/// is written `=XX`, so that two names never share keys.
pub(in crate::connectors) fn token(name: &str) -> String {
    let mut token = String::with_capacity(name.len());
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            token.push(byte as char);
        } else {
            token.push_str(&format!("={byte:02X}"));
        }
    }
    token
}

/// `kafka.<unit>.<topic>`, escaped: a unit's keys in VEJAS_OFFSETS.
fn keys_of(unit: &str, topic: &str) -> String {
    format!("kafka.{}.{}", token(unit), token(topic))
}

/// The key of a partition's next offset, among a unit's `keys`.
fn offset_key_of(keys: &str, part: u32) -> String {
    format!("{keys}.{part}")
}

/// What a start says when the cluster gives no answer within its bound.
fn unanswered(brokers: &str) -> String {
    format!("no answer from {brokers} within {}s: the connection, its handshake, its login or the cluster's metadata", START_BOUND.as_secs())
}

/// Why the cluster's connection was not made, and whether it is because the
/// broker refused the login.
fn unmade(brokers: &str, e: &rskafka::client::error::Error) -> (String, bool) {
    match partition::refused_login(e) {
        Some(reason) => (format!("{brokers} refused the login: {reason}"), true),
        None => (format!("no connection to {brokers}: {e}"), false),
    }
}

fn open_offsets(js: &bus::JetStream) -> Result<bus::Kv, String> {
    js.try_key_value(&bus::KvConfig { bucket: names::here().offsets.clone(), history: 1, ..Default::default() })
}

fn run(ctx: &Ctx) -> Result<(), String> {
    let bucket = &names::here().offsets;
    let settings = Settings::read(ctx)?;
    metrics::kafka_run(&ctx.name, false, &settings.topic);
    let decode_bytes = decode_bytes()?;
    let frame_bytes = settings.fetch_max_bytes as usize + decode_bytes + (1 << 20);
    let bus = bus::connect(&ctx.nats_url)?;
    let js = ctx.jetstream()?;
    // no unleased mode, no offset without its store (decision 7)
    let offsets = open_offsets(&js).map_err(|e| format!("kafka-in keeps its offsets in {bucket}, which cannot be opened: {e}"))?;
    carry::kv(&bus.jetstream(), &offsets, bucket)?;
    let bucket = lease::Bucket::open(&js, "vejas")
        .map_err(|e| format!("kafka-in shares the topic's partitions under leases, and their bucket cannot be opened: {e}"))?;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let alive = || ctx.alive();
    let brokers = settings.connection.shown();
    let made = settings.connection.client(&ctx.name, frame_bytes, decode_bytes);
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
    let Some((parts, log)) = topic_parts(&alive, &rt, &client, &settings.topic, &brokers, "kafka-in")? else { return Ok(()) };
    // a broker gave the topic
    ctx.host.works(&ctx.name);
    let keys = keys_of(&ctx.place, &settings.topic);
    let first_start = FirstStarts { ctx, rt: &rt, client: &client, offsets: &offsets, key: format!("{keys}.start"), settings: &settings, log: &log, parts };
    let Some((first, first_stored)) = first_start.take()? else { return Ok(()) };
    let share = Share::join(&bucket, &ctx.place, "vejas");
    share.set_parts(parts);
    eprintln!(
        "[{}] kafka-in {} topic {} -> {}: {parts} partitions",
        ctx.name,
        settings.connection.shown(),
        settings.topic,
        settings.subject
    );
    let unit = Arc::new(Unit {
        name: ctx.name.clone(),
        place: ctx.place.clone(),
        subject: settings.subject.clone(),
        subj_root: ctx.subj_root.clone(),
        settings,
        client,
        bus,
        js,
        offsets,
        share,
        host: ctx.host.clone(),
        first,
        first_stored,
        log,
        decode_bytes,
        keys,
    });
    let ran = steps(ctx, &rt, &unit, parts);
    rt.shutdown_timeout(Duration::from_secs(1));
    metrics::kafka(&ctx.name, |k| {
        k.held = 0;
        k.lag.clear();
        k.parts = 0;
        k.holders = None;
    });
    // the last reference: the share is dropped here, on this thread, which
    // releases what it still holds
    drop(unit);
    ran
}

/// `step` on the unit's runtime, within `bound`, giving way to a stop: the
/// unit's `alive` is looked at every STEP. `None` when the unit stopped, an
/// error, `late`'s, when the bound passed.
fn bounded<T>(
    alive: &dyn Fn() -> bool,
    rt: &tokio::runtime::Runtime,
    bound: Duration,
    step: impl std::future::Future<Output = T>,
    late: impl FnOnce() -> String,
) -> Result<Option<T>, String> {
    rt.block_on(async {
        tokio::pin!(step);
        let until = tokio::time::Instant::now() + bound;
        loop {
            if !alive() {
                return Ok(None);
            }
            let now = tokio::time::Instant::now();
            if now >= until {
                return Err(late());
            }
            tokio::select! {
                done = &mut step => return Ok(Some(done)),
                _ = tokio::time::sleep(STEP.min(until - now)) => {}
            }
        }
    })
}

/// How many partitions the topic has, and its log's name; an error when it has none or is not
/// there: neither `driver` creates a topic (decision 1). `None` when the
/// unit stopped.
fn topic_parts(
    alive: &dyn Fn() -> bool,
    rt: &tokio::runtime::Runtime,
    client: &Client,
    topic: &str,
    brokers: &str,
    driver: &str,
) -> Result<Option<(u32, Log)>, String> {
    let read = bounded(alive, rt, START_BOUND, client.describe_topic(topic), || {
        format!("the metadata of topic {topic} had no answer from {brokers} within {}s", START_BOUND.as_secs())
    })?;
    match read {
        None => Ok(None),
        Some(Ok(Some(t))) => parts_of(topic, &t.partitions, driver).map(|parts| Some((parts, Log::of(&t)))),
        Some(Ok(None)) => Err(format!("topic {topic} does not exist: {driver} creates no topic, and starts once it is there")),
        Some(Err(e)) => Err(format!("the metadata of topic {topic} cannot be read: {e}")),
    }
}

/// The partitions' count, from the indices the metadata lists: 0 to n-1,
/// and at most MAX_PARTS. Any other list is a broker's error, refused: the
/// share would walk up to the largest index, 2^31 of them at most.
fn parts_of(topic: &str, partitions: &std::collections::BTreeSet<i32>, driver: &str) -> Result<u32, String> {
    let n = partitions.len();
    let (Some(first), Some(last)) = (partitions.first(), partitions.last()) else {
        return Err(format!("topic {topic} has no partition"));
    };
    if n > MAX_PARTS {
        return Err(format!("topic {topic} has {n} partitions: {driver} takes a topic of {MAX_PARTS} at most"));
    }
    // distinct indices, as many as the count: 0 to n-1 when the first is 0
    // and the last n-1
    if *first != 0 || usize::try_from(*last).ok() != Some(n - 1) {
        return Err(format!(
            "the metadata of topic {topic} lists {n} partitions from {first} to {last}, where a topic has 0 to {}: the broker's metadata is not one {driver} can follow",
            n - 1
        ));
    }
    Ok(n as u32)
}

/// The unit's first start, kept as `<keys>.start` (decision 4): made with a
/// create at the very first start, by whichever instance comes first, and
/// read at every start after. For START=latest it holds the offsets resolved
/// then, so that a crash between a first lease and its first commit does not
/// make `latest` a later moment, skipping records in silence. It names its
/// log: a record of another one is replaced, by compare-and-set, once for all
/// the instances.
struct FirstStarts<'a> {
    ctx: &'a Ctx,
    rt: &'a tokio::runtime::Runtime,
    client: &'a Client,
    offsets: &'a bus::Kv,
    key: String,
    settings: &'a Settings,
    log: &'a Log,
    parts: u32,
}

impl FirstStarts<'_> {
    /// The record, with the time of its write. None when the unit stopped.
    fn take(&self) -> Result<Option<(FirstStart, SystemTime)>, String> {
        let key = &self.key;
        // another instance may write it between this one's read and write
        let mut last = String::new();
        for _ in 0..10 {
            let Some(kept) = self.offsets.entry(key)? else {
                let Some(latest) = self.latest(self.settings.start_latest)? else { return Ok(None) };
                let first = FirstStart { parts: self.parts, latest };
                match self.offsets.create(key, self.written(&first, self.log)) {
                    // read back below, for the time of its write
                    Ok(_) => self.say_first(&first),
                    Err(e) => last = e,
                }
                continue;
            };
            let kept_json: Value = serde_json::from_slice(&kept.value).map_err(|e| format!("{key} in {} is unreadable: {e}", names::here().offsets))?;
            let latest = kept_json["latest"]
                .as_object()
                .map(|o| o.iter().filter_map(|(p, at)| Some((p.parse().ok()?, at.as_i64()?))).collect())
                .unwrap_or_default();
            let first = FirstStart { parts: kept_json["parts"].as_u64().unwrap_or(0) as u32, latest };
            match log::record(kept_json["log"].as_str().map(Log::read).as_ref(), self.log) {
                Record::Stands => return Ok(Some((first, kept.stored))),
                Record::Named(log) => {
                    let Err(e) = self.offsets.update(key, self.written(&first, &log), kept.revision) else { continue };
                    // no write of someone else: the bus takes none, and the
                    // record reads; the name comes at a later start
                    if self.offsets.entry(key)?.is_some_and(|now| now.revision == kept.revision) {
                        eprintln!("[{}] kafka-in: {key} keeps no name of its log for now: {e}", self.ctx.name);
                        return Ok(Some((first, kept.stored)));
                    }
                    last = e;
                }
                Record::Replaced(was, other) => {
                    // a topic made again is read whole; on another cluster
                    // START decides, at the offsets of this moment
                    let resolve = other == Other::Cluster && self.settings.start_latest;
                    let Some(latest) = self.latest(resolve)? else { return Ok(None) };
                    let first = FirstStart { parts: self.parts, latest };
                    match self.offsets.update(key, self.written(&first, self.log), kept.revision) {
                        Ok(_) => self.say_changed(&was, other),
                        Err(e) => last = e,
                    }
                }
            }
        }
        Err(format!("{key} in {} can be neither made nor read: {last}", names::here().offsets))
    }

    fn written(&self, first: &FirstStart, log: &Log) -> String {
        let latest: serde_json::Map<String, Value> = first.latest.iter().map(|(p, at)| (p.to_string(), json!(at))).collect();
        let start = if self.settings.start_latest { "latest" } else { "earliest" };
        json!({"parts": first.parts, "start": start, "latest": latest, "log": log.written()}).to_string()
    }

    /// Each partition's latest offset when `wanted`, else none; None when the
    /// unit stopped.
    fn latest(&self, wanted: bool) -> Result<Option<BTreeMap<u32, i64>>, String> {
        let mut offsets = BTreeMap::new();
        let topic = &self.settings.topic;
        for part in 0..if wanted { self.parts } else { 0 } {
            let latest = async {
                let client = self.client.partition_client(topic.clone(), part as i32, UnknownTopicHandling::Retry).await?;
                client.get_offset(OffsetAt::Latest).await
            };
            let Some(at) = bounded(&|| self.ctx.alive(), self.rt, START_BOUND, latest, || {
                format!("the latest offset of {topic}/{part} had no answer within {}s: its leader does not answer", START_BOUND.as_secs())
            })?
            else {
                return Ok(None);
            };
            let at = at.map_err(|e| format!("the latest offset of {topic}/{part} cannot be read: {e}"))?;
            offsets.insert(part, at);
        }
        Ok(Some(offsets))
    }

    /// What a first start reads, said once a topic: by the instance whose
    /// write made the record.
    fn say_first(&self, first: &FirstStart) {
        let topic = &self.settings.topic;
        let from = if self.settings.start_latest {
            // the count is told when the broker gives the log's starts
            let asked = bounded(&|| self.ctx.alive(), self.rt, START_BOUND, probe::ranges(self.client, topic, self.parts), String::new);
            let unread = match asked {
                Ok(Some(Ok(ranges))) => {
                    let below = |(part, (earliest, _)): (u32, &(i64, i64))| Some((first.latest.get(&part)? - earliest).max(0));
                    let count: i64 = (0..).zip(&ranges).filter_map(below).sum();
                    format!(", {count} earlier records are not read")
                }
                _ => String::new(),
            };
            format!("from now on (START = \"latest\"){unread}")
        } else {
            "from the earliest record".to_string()
        };
        eprintln!("[{}] first start on topic {topic}: {from}", self.ctx.name);
    }

    /// The event `log_changed`, of the instance whose write replaced the
    /// record.
    fn say_changed(&self, was: &Log, other: Other) {
        let topic = &self.settings.topic;
        let does = match other {
            Other::Topic => "the topic was made again, and every partition is read from its earliest record".to_string(),
            Other::Cluster => format!(
                "BROKERS names another cluster, and this is a first start on it, at START={}",
                if self.settings.start_latest { "latest" } else { "earliest" }
            ),
        };
        let said = format!("log_changed: {topic} was {}, and is {}: {does}", was.said(), self.log.said());
        eprintln!("[{}] kafka-in {said}", self.ctx.name);
        self.ctx.host.hop(HopEvent { unit: &self.ctx.name, subject: &self.settings.subject, error: Some(said), ..HopEvent::default() });
    }
}

/// A partition's task, as the step sees it.
struct Running {
    held: Held,
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<Exit>,
    health: Arc<Health>,
}

/// The unit's steps, until it stops or fails.
fn steps(ctx: &Ctx, rt: &tokio::runtime::Runtime, unit: &Arc<Unit>, mut parts: u32) -> Result<(), String> {
    let mut tasks: HashMap<u32, Running> = HashMap::new();
    let seen = Arc::new(AtomicU32::new(parts));
    let fatal: Arc<Mutex<Option<String>>> = Arc::default();
    let (metadata_stop, stopped) = watch::channel(false);
    // what the run keeps of what its unit keeps on the bus
    let kept: Arc<Kept> = Arc::default();
    rt.spawn(watch_topic(unit.clone(), kept.clone(), seen.clone(), fatal.clone(), stopped));
    // what the unit says of the partitions it cannot read, and of those whose
    // offset it cannot commit
    let (mut said, mut said_commits) = (None, None);
    let ran = loop {
        if !ctx.alive() {
            break Ok(());
        }
        if let Some(e) = fatal.lock().unwrap().take() {
            break Err(e);
        }
        let now = seen.load(Ordering::Relaxed);
        if now != parts {
            eprintln!("[{}] kafka-in topic {}: {now} partitions now, {parts} before", unit.name, unit.settings.topic);
            parts = now;
            unit.share.set_parts(parts);
        }
        let running = unit.share.running();
        for task in tasks.values() {
            if running.contains(&task.held) {
                match task.health.read() {
                    Some(true) => unit.share.failed(task.held),
                    Some(false) => unit.share.worked(task.held),
                    None => {}
                }
            } else {
                let _ = task.stop.send(true);
            }
        }
        for (part, task) in &tasks {
            kept.note(*part, &task.health);
        }
        let ended: Vec<u32> = tasks.iter().filter(|(_, t)| t.join.is_finished()).map(|(part, _)| *part).collect();
        let mut refused = None;
        for part in ended {
            let task = tasks.remove(&part).expect("a task that ended");
            let exit = rt.block_on(task.join).unwrap_or(Exit::Stopped { next: None, committed: None });
            kept.note(part, &task.health);
            match exit {
                Exit::Refused(reason) => refused = Some(reason),
                // the run ends, and the next one reads the log in front
                Exit::Changed(reason) => *fatal.lock().unwrap() = Some(reason),
                exit => settle(unit, task.held, exit),
            }
            if !running.contains(&task.held) {
                unit.share.release(task.held);
            }
            metrics::kafka(&unit.name, |k| {
                k.lag.remove(&part);
            });
        }
        if let Some(reason) = refused {
            metrics::kafka(&unit.name, |k| k.auth_errors += 1);
            break Err(format!("{} refused the login: {reason}", unit.settings.connection.shown()));
        }
        for held in running.iter().copied() {
            if !tasks.contains_key(&held.part) {
                let (stop, told) = watch::channel(false);
                let health = Arc::new(Health::default());
                // should it find no commit, as on a bus that came back empty
                let was = kept.positions().get(&held.part).copied().filter(|_| unit.settings.start_latest);
                let join = rt.spawn(partition::run(unit.clone(), held, was, told, health.clone()));
                tasks.insert(held.part, Running { held, stop, join, health });
            }
        }
        // of the partitions whose lease it keeps
        let kept = || tasks.iter().filter(|(_, task)| running.contains(&task.held)).map(|(part, task)| (*part, &*task.health));
        let now = Instant::now();
        let unread = partition::not_read(kept(), now);
        if unread != said {
            unit.host.trouble(&unit.name, "partitions", unread.as_deref());
            said = unread;
        }
        let uncommitted = partition::not_committed(kept(), now);
        if uncommitted != said_commits {
            unit.host.trouble(&unit.name, "commits", uncommitted.as_deref());
            said_commits = uncommitted;
        }
        let holders = unit.share.holders();
        metrics::kafka(&unit.name, |k| {
            k.held = tasks.len() as u64;
            k.parts = parts;
            k.holders = holders;
        });
        // the sleep is made inside the runtime, whose timer it needs
        rt.block_on(async { tokio::time::sleep(STEP).await });
    };
    if said.is_some() {
        unit.host.trouble(&unit.name, "partitions", None);
    }
    if said_commits.is_some() {
        unit.host.trouble(&unit.name, "commits", None);
    }
    // stop: every task, each committed behind its fence
    let _ = metadata_stop.send(true);
    for task in tasks.values() {
        let _ = task.stop.send(true);
    }
    // one deadline for all: a task inside a publish stops when it returns
    let until = tokio::time::Instant::now() + STOP_WAIT;
    let exits = rt.block_on(async {
        let mut exits = Vec::new();
        for (part, task) in tasks.drain() {
            let exit = tokio::time::timeout_at(until, task.join).await;
            kept.note(part, &task.health);
            exits.push((task.held, exit));
        }
        exits
    });
    for (held, exit) in exits {
        if let Ok(Ok(exit)) = exit {
            settle(unit, held, exit);
        }
    }
    // the look of every 30 s may not have come since the loss that ends the run
    let gone = kept.gone.load(Ordering::Relaxed)
        || (ran.is_err() && record_gone(&unit.js, &unit.offsets, &unit.start_key(), unit.first_stored, &unit.log));
    let known = kept.positions().clone();
    offsets_lost(unit, &known, gone, ran)
}

/// What a run knows of what its unit keeps on the bus: its thread and the
/// look of every 30 s share it.
#[derive(Default)]
struct Kept {
    /// Where each partition was, should the offsets be lost: as its task was
    /// last, or, of one that this run does not hold, as its commit said at
    /// the last look.
    positions: Mutex<BTreeMap<u32, i64>>,
    /// The look found the record of the run's first start gone.
    gone: AtomicBool,
}

impl Kept {
    fn positions(&self) -> std::sync::MutexGuard<'_, BTreeMap<u32, i64>> {
        self.positions.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn note(&self, part: u32, health: &Health) {
        if let Some(next) = health.position() {
            self.positions().insert(part, next);
        }
    }
}

/// Whether the record of the run's first start is no longer the write that the
/// run read at its start: one that is gone, or another write of it, says that
/// what the unit kept on the bus is gone, whoever made the bucket again. A
/// record of another log is the topic's change, which ends the run by itself.
/// False when the bus cannot say.
fn record_gone(js: &bus::JetStream, offsets: &bus::Kv, key: &str, stored: SystemTime, log: &Log) -> bool {
    match offsets.entry(key) {
        Ok(Some(now)) => {
            let named: Option<Value> = serde_json::from_slice(&now.value).ok();
            let named = named.as_ref().and_then(|kept| kept["log"].as_str()).map(Log::read);
            now.stored != stored && !matches!(log::record(named.as_ref(), log), Record::Replaced(..))
        }
        Ok(None) => true,
        Err(_) => matches!(js.stream_state_if_any(&format!("KV_{}", names::here().offsets)), Ok(None)),
    }
}

/// What the commits of `parts` say, among a unit's `keys`: nothing of a
/// partition with none, or with one of another log. The first that cannot be
/// read ends it.
fn commits_of(offsets: &bus::Kv, keys: &str, parts: &[u32], log: &Log) -> Vec<(u32, i64)> {
    let mut commits = Vec::new();
    for &part in parts {
        let Ok(written) = offsets.last_with(&offset_key_of(keys, part), log::HEADER) else { break };
        match log::commit_of(written.as_ref().map(|(value, named)| (&value[..], named.as_deref()))) {
            Commit::At(next, named) if named.as_ref().is_none_or(|named| named.other(log).is_none()) => commits.push((part, next)),
            _ => {}
        }
    }
    commits
}

/// The look of every 30 s at what the unit keeps on the bus: why the run ends,
/// when it does. Under `latest` it keeps where the partitions in `others`,
/// which the run does not hold, are committed.
#[allow(clippy::too_many_arguments)]
fn look(js: &bus::JetStream, offsets: &bus::Kv, keys: &str, stored: SystemTime, log: &Log, latest: bool, others: &[u32], kept: &Kept) -> Option<String> {
    let others = if latest { others } else { &[] };
    // read before the record is looked at: what a new bucket holds is not taken
    let commits = commits_of(offsets, keys, others, log);
    if record_gone(js, offsets, &format!("{keys}.start"), stored, log) {
        kept.gone.store(true, Ordering::Relaxed);
        return Some(format!("what the unit kept in {} is gone from the bus: the unit starts again", names::here().offsets));
    }
    kept.positions().extend(commits);
    // the next run opens its buckets, which makes them
    bucket_gone(js).map(|bucket| format!("the bucket {bucket} is gone from the bus: the unit starts again and makes it"))
}

/// How a run ends when what its unit kept on the bus is `gone`. Under
/// START=latest the next run would take a first start past what came
/// meanwhile, so the positions this one knew are written first. Under
/// `earliest` the next run reads the topic again: the bus lost what it held.
fn offsets_lost(unit: &Unit, known: &BTreeMap<u32, i64>, gone: bool, ran: Result<(), String>) -> Result<(), String> {
    let bucket = &names::here().offsets;
    if !gone {
        return ran;
    }
    places::FILES.again(&unit.js);
    let latest = unit.settings.start_latest;
    let written = match latest {
        false => Ok(()),
        true => open_offsets(&unit.js).and_then(|offsets| {
            let log = unit.log.written();
            keep_positions(latest, known, |part, next| {
                let key = unit.offset_key(part);
                match offsets.write_with(&key, Some(next.to_string().as_bytes()), 0, &[(log::HEADER, &log)]) {
                    Ok(_) => Ok(()),
                    // a commit that is there stays
                    Err(_) if offsets.entry(&key)?.is_some() => Ok(()),
                    Err(e) => Err(e.error),
                }
            })
        }),
    };
    let does = match written {
        Ok(()) if latest => "goes on where it was".to_string(),
        Ok(()) => "reads the topic from its first record".to_string(),
        Err(e) => format!("takes a first start, since where it was cannot be written: {e}"),
    };
    let said = format!("what the unit kept in {bucket} is gone from the bus: the unit starts again, and {does}");
    eprintln!("[{}] kafka-in {}: {said}", unit.name, unit.settings.topic);
    unit.host.hop(HopEvent { unit: &unit.name, subject: &unit.subject, error: Some(format!("offsets_lost: {said}")), ..HopEvent::default() });
    ran.map_err(|_| said)
}

/// Under START=latest, each position through `create`, which leaves what is
/// there; the first one that fails ends it.
fn keep_positions(latest: bool, known: &BTreeMap<u32, i64>, mut create: impl FnMut(u32, i64) -> Result<(), String>) -> Result<(), String> {
    known.iter().filter(|_| latest).try_for_each(|(part, next)| create(*part, *next))
}

/// What a stopped task leaves: its offset, committed behind the fence when
/// it moved (rule 2).
fn settle(unit: &Unit, held: Held, exit: Exit) {
    if let Exit::Stopped { next: Some(next), committed } = exit {
        if committed != Some(next) {
            if let Fenced::Failed(e) = unit.commit(held, next) {
                eprintln!("[{}] kafka-in {}/{}: the commit of offset {next} failed: {e}", unit.name, unit.settings.topic, held.part);
            }
        }
    }
}

/// The first of the unit's buckets that the server says it has no more: a
/// bus that came back empty lost them. None when it cannot say.
fn bucket_gone(js: &bus::JetStream) -> Option<&'static str> {
    let names = names::here();
    [&names.leases, &names.offsets].into_iter().find(|bucket| matches!(js.stream_state_if_any(&format!("KV_{bucket}")), Ok(None))).map(String::as_str)
}

/// Why a run ends when the broker names another log than the one it reads.
fn another_log(topic: &str, read: &Log, now: &Log) -> String {
    format!("topic {topic} is another log now: it was {}, and is {}; the unit starts again", read.said(), now.said())
}

/// Every 30 s, what the unit keeps on the bus ([`look`]) and the topic's
/// metadata: a partition added, or the topic gone, which stops the unit.
async fn watch_topic(unit: Arc<Unit>, kept: Arc<Kept>, seen: Arc<AtomicU32>, fatal: Arc<Mutex<Option<String>>>, mut stop: watch::Receiver<bool>) {
    let topic = &unit.settings.topic;
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = tokio::time::sleep(METADATA_EVERY) => {}
        }
        let (looking, found, parts) = (unit.clone(), kept.clone(), seen.load(Ordering::Relaxed));
        let looked = tokio::task::spawn_blocking(move || {
            let held = looking.share.running();
            let others: Vec<u32> = (0..parts).filter(|part| held.iter().all(|held| held.part != *part)).collect();
            let (unit, latest) = (&looking, looking.settings.start_latest);
            look(&unit.js, &unit.offsets, &unit.keys, unit.first_stored, &unit.log, latest, &others, &found)
        });
        if let Ok(Some(why)) = looked.await {
            *fatal.lock().unwrap() = Some(why);
            return;
        }
        match tokio::time::timeout(partition::FETCH_BOUND, unit.client.describe_topic(topic)).await {
            Ok(Ok(Some(t))) if unit.log.other(&Log::of(&t)).is_some() => {
                *fatal.lock().unwrap() = Some(another_log(topic, &unit.log, &Log::of(&t)));
                return;
            }
            Ok(Ok(Some(t))) => match parts_of(topic, &t.partitions, "kafka-in") {
                Ok(parts) => {
                    seen.fetch_max(parts, Ordering::Relaxed);
                }
                // the partitions it reads go on; the next reading may be right
                Err(e) => eprintln!("[{}] kafka-in: {e}; the partitions stay as they were", unit.name),
            },
            Ok(Ok(None)) => {
                *fatal.lock().unwrap() =
                    Some(format!("topic {topic} is gone from the cluster: kafka-in creates no topic, and starts again once it is back"));
                return;
            }
            Ok(Err(e)) => match partition::refused_login(&e) {
                Some(reason) => {
                    *fatal.lock().unwrap() = Some(format!("the broker refused the login: {reason}"));
                    return;
                }
                None => eprintln!("[{}] kafka-in topic {topic}: its metadata cannot be read: {e}", unit.name),
            },
            Err(_) => eprintln!("[{}] kafka-in topic {topic}: its metadata was not read within 30s", unit.name),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Map;

    use super::*;

    fn ctx(pairs: &[(&str, Value)]) -> Result<Ctx, String> {
        let mut m = Map::new();
        m.insert("BROKERS".into(), json!("127.0.0.1:9092"));
        m.insert("TOPIC".into(), json!("orders"));
        m.insert("SUBJECT".into(), json!("kafka.orders"));
        for (k, v) in pairs {
            m.insert(k.to_string(), v.clone());
        }
        let config = vejas_connector::settings::read("kafka-in", &KAFKA_IN, m, &Default::default())?;
        Ok(Ctx {
            name: "connector:orders_in".into(),
            place: "connector:orders_in".into(),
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
    fn the_positions_a_run_knew_are_written_where_no_commit_is() {
        let known = BTreeMap::from([(0, 7), (1, 9)]);
        let mut kept = BTreeMap::from([(1u32, 3i64)]);
        let mut create = |part, next| {
            kept.entry(part).or_insert(next);
            Ok(())
        };
        keep_positions(false, &known, &mut create).unwrap();
        keep_positions(true, &known, &mut create).unwrap();
        assert_eq!(kept, BTreeMap::from([(0, 7), (1, 3)]));
        let mut none = BTreeMap::new();
        keep_positions(false, &known, |part, next| Ok(_ = none.insert(part, next))).unwrap();
        assert!(none.is_empty());
        assert_eq!(keep_positions(true, &known, |part, _| Err(format!("no write for {part}"))), Err("no write for 0".into()));
    }

    #[test]
    fn the_manifest_is_read_and_checked() {
        let s = Settings::read(&ctx(&[]).unwrap()).unwrap();
        assert_eq!((s.topic.as_str(), s.subject.as_str()), ("orders", "vx.kafka.orders"));
        assert!(!s.start_latest && s.time_field.is_none());
        assert_eq!(s.fetch_max_bytes, 1 << 20);
        let s = Settings::read(&ctx(&[("START", json!("LATEST")), ("TIME_FIELD", json!("@timestamp")), ("FETCH_MAX_BYTES", json!(4096))]).unwrap()).unwrap();
        assert!(s.start_latest);
        assert_eq!(s.time_field.as_deref(), Some("@timestamp"));
        assert_eq!(s.fetch_max_bytes, 4096);
        let refused = |pairs: &[(&str, Value)]| ctx(pairs).and_then(|ctx| Settings::read(&ctx)).err().unwrap_or_else(|| panic!("{pairs:?} was taken"));
        assert!(refused(&[("TOPIC", json!("a topic"))]).contains("no Kafka topic name"));
        assert!(refused(&[("SUBJECT", json!("vx.>"))]).contains("no subject"));
        assert!(refused(&[("START", json!("now"))]).starts_with("START is earliest or latest"));
        assert!(refused(&[("FETCH_MAX_BYTES", json!(10))]).starts_with("FETCH_MAX_BYTES"));
        assert!(refused(&[("TIME_FIELD", json!(""))]).starts_with("TIME_FIELD"));
    }

    /// A broker that takes the connection and never answers: its address.
    fn black_hole() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for conn in listener.incoming().flatten() {
                held.push(conn);
            }
        });
        at
    }

    // The review of #96: a broker that took the connection and never
    // answered held the start for good, and a stop went unheard. The start's
    // steps have a bound, which names the brokers, and give way to a stop.
    #[test]
    fn a_broker_that_never_answers_ends_the_start_and_a_stop_is_heard() {
        let hole = black_hole();
        let settings = Settings::read(&ctx(&[("BROKERS", json!(hole.clone()))]).unwrap()).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let brokers = settings.connection.shown();
        let late = || format!("no answer from {brokers}");
        let started = std::time::Instant::now();
        let made = bounded(&|| true, &rt, Duration::from_millis(1500), settings.connection.client("t", 2 << 20, 1 << 20), late);
        let waited = started.elapsed();
        assert_eq!(made.err().as_deref(), Some(format!("no answer from {hole} (Plaintext)").as_str()));
        assert!(waited >= Duration::from_millis(1500) && waited < Duration::from_secs(5), "{waited:?}");
        // a stop, half a second in: heard within a step
        let started = std::time::Instant::now();
        let alive = || started.elapsed() < Duration::from_millis(500);
        let made = bounded(&alive, &rt, START_BOUND, settings.connection.client("t", 2 << 20, 1 << 20), late);
        let waited = started.elapsed();
        assert!(matches!(made, Ok(None)), "the stop ends the start");
        assert!(waited < Duration::from_millis(500) + 2 * STEP, "{waited:?}");
    }

    // The review of #96: the share walked every index up to the largest the
    // metadata named, 2^31 at most.
    #[test]
    fn the_metadatas_partitions_are_checked() {
        let parts = |list: &[i32]| parts_of("t", &list.iter().copied().collect(), "kafka-in");
        assert_eq!(parts(&[0, 1, 2]), Ok(3));
        assert_eq!(parts(&[0]), Ok(1));
        assert_eq!(parts(&[]).unwrap_err(), "topic t has no partition");
        for odd in [&[1, 2][..], &[0, 2], &[0, i32::MAX], &[-1, 0], &[i32::MIN, 0, 1]] {
            let e = parts(odd).unwrap_err();
            assert!(e.contains("not one kafka-in can follow"), "{odd:?}: {e}");
        }
        let many: Vec<i32> = (0..=MAX_PARTS as i32).collect();
        assert!(parts(&many).unwrap_err().contains("10000 at most"));
        let most: Vec<i32> = (0..MAX_PARTS as i32).collect();
        assert_eq!(parts(&most), Ok(MAX_PARTS as u32));
    }

    #[test]
    fn keys_carry_the_unit_and_the_topic_escaped() {
        assert_eq!(token("connector:orders_in"), "connector=3Aorders_in");
        assert_eq!(token("security.events"), "security=2Eevents");
        assert_ne!(token("a.b"), token("a_b"));
    }

    #[test]
    fn the_decode_budget_is_a_power_of_two() {
        // the setting is read from the environment: one test sets it at a time
        static ONE: Mutex<()> = Mutex::new(());
        let _one = ONE.lock().unwrap();
        let set = |v: Option<&str>| match v {
            Some(v) => unsafe { std::env::set_var("VEJAS_KAFKA_DECODE_BYTES", v) },
            None => unsafe { std::env::remove_var("VEJAS_KAFKA_DECODE_BYTES") },
        };
        for unset in [None, Some(""), Some(" ")] {
            set(unset);
            assert_eq!(decode_bytes(), Ok(32 << 20), "{unset:?}");
        }
        set(Some("67108864"));
        assert_eq!(decode_bytes(), Ok(64 << 20));
        set(Some("50000000"));
        let e = decode_bytes().unwrap_err();
        assert!(e.contains("not a power of two") && e.contains("50000000"), "{e}");
        set(Some("1024"));
        assert!(decode_bytes().is_err());
        set(Some("lots"));
        assert!(decode_bytes().unwrap_err().contains("no number"));
        set(None);
        assert!(check_instance().is_ok());
    }

    fn offsets_on(js: &bus::JetStream) -> bus::Kv {
        open_offsets(js).unwrap()
    }

    fn start_written(offsets: &bus::Kv, log: &Log) -> SystemTime {
        offsets.put("k.start", json!({"parts": 3, "latest": {}, "log": log.written()}).to_string()).unwrap();
        offsets.entry("k.start").unwrap().unwrap().stored
    }

    // The record of a run's first start says whether what the unit kept on the
    // bus is still there, whoever makes the bucket again.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_first_start_that_is_gone_or_written_again_says_what_was_kept_is_gone() {
        let server = crate::flows::hold::tests::Server::start();
        let js = server.js.clone();
        let bucket = format!("KV_{}", names::here().offsets);
        let log = Log::read("c/0000000000000000000000000000000a");
        let offsets = offsets_on(&js);
        let stored = start_written(&offsets, &log);
        let gone = || record_gone(&js, &offsets, "k.start", stored, &log);
        assert!(!gone(), "the record is the one the run read");
        js.delete_stream(&bucket).unwrap();
        assert!(gone(), "no bucket");
        let offsets_again = offsets_on(&js);
        assert!(gone(), "a bucket that somebody else made, with no record");
        // the same revision as the former record, written at another time
        start_written(&offsets_again, &log);
        assert!(gone(), "another write of the record");
        start_written(&offsets_again, &Log::read("c/0000000000000000000000000000000b"));
        assert!(!gone(), "a record of another log: the topic's change");
        drop(server);
        assert!(!gone(), "a bus that cannot say");
    }

    // The look keeps where the partitions that the run does not hold are, and
    // under `latest` only; what a bucket made again holds replaces none of it.
    #[test]
    #[ignore = "starts a nats-server"]
    fn the_look_keeps_the_others_commits_and_sees_what_is_gone() {
        let server = crate::flows::hold::tests::Server::start();
        let js = server.js.clone();
        let log = Log::read("c/0000000000000000000000000000000a");
        lease::Bucket::open(&js, "vejas").unwrap();
        let offsets = offsets_on(&js);
        let stored = start_written(&offsets, &log);
        offsets.put("k.1", "70").unwrap();
        offsets.put_with("k.2", "80", &[(log::HEADER, "c/0000000000000000000000000000000b")]).unwrap();
        let kept = Kept::default();
        kept.positions().insert(0, 5);
        let look_at = |latest| look(&js, &offsets, "k", stored, &log, latest, &[1, 2], &kept);
        assert_eq!(look_at(false), None);
        assert_eq!(*kept.positions(), BTreeMap::from([(0, 5)]));
        assert_eq!(look_at(true), None);
        assert_eq!(*kept.positions(), BTreeMap::from([(0, 5), (1, 70)]), "not the commit of another log");
        assert!(!kept.gone.load(Ordering::Relaxed));
        js.delete_stream(&format!("KV_{}", names::here().offsets)).unwrap();
        offsets_on(&js).put("k.1", "900").unwrap();
        let why = look_at(true).expect("the run ends");
        assert!(why.contains("is gone from the bus"), "{why}");
        assert!(kept.gone.load(Ordering::Relaxed));
        assert_eq!(*kept.positions(), BTreeMap::from([(0, 5), (1, 70)]));
    }
}
