//! The trace record (ADR-0034, lot B): each hop the sampler keeps, and each hop
//! that fails, written to the JetStream stream `VEJAS_TRACES` under the subject
//! `vxtrace.<trace id>`. One filtered read returns a whole trace with no tracing
//! backend and no index outside NATS; the panel, `GET /traces/<id>` and the
//! `vejas_trace` MCP tool all read it there.
//!
//! A record is the hop's span, the very one the OTLP exporter sends, plus what a
//! span has no room for: the subjects the hop published to, the payload it
//! received, and what a sink's downstream or an API flow answered.
//!
//! What a record must not carry is scrubbed on this module's thread, never on
//! the hot path. The values of credential-named keys are masked (the panel's
//! mask, `secrets::SECRET_KEY_PATTERN`): in JSON, JSON held in a string read as
//! JSON too, and in text that names a key and gives its value (`key=value`,
//! `"key": value` escaped or not, `'key': value`, `Key: value`, `<key>value`,
//! `--key value`, a URL's userinfo), as it is and once its escapes are read
//! (JSON's, `%XX`, XML's entities). Every value a secret store handed out in
//! this process is taken out of any string, key or number, as it is or once the
//! text's escapes are read; a short word or number (`is_plain`) where it stands
//! alone, and never out of a key. Where a value ends is found on the original
//! text and every cut is made in one pass, so one never hides another from the
//! scrub.
//!
//! The hot path hands the span over a queue bounded in count and in bytes, and
//! goes on. This thread writes each record straight to JSON text, publishes
//! what has gathered once per tick on a NATS connection of its own, and has the
//! stream acknowledge the last record of each tick, which confirms the ones
//! before it. A full queue or a record the stream did not take is lost and
//! counted: a trace never costs a message.
//!
//! What it costs the NATS server is one subject per trace kept, measured at 200
//! to 450 bytes of memory (bench/README.md); the retention limits bound it.

use crate::bus;
use crate::events::HIDDEN_MAX;
use crate::metrics::{self, json_string, Attr, Span};
use crate::vjs::{Step, Steps, What};
use aho_corasick::AhoCorasick;
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::{json, Value};
use vejas_connector::environment;
use vejas_connector::names::{self, Record};
use vejas_connector::Envelope;
use std::borrow::Cow;
use std::cell::OnceCell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

/// The record this runtime reads and writes. A public runtime's (ADR-0041)
/// is a stream of its own, so that it never reads a hop a private runtime
/// wrote, before or beside it.
fn kind() -> Record {
    if crate::public::on() { Record::PublicTraces } else { Record::Traces }
}

/// The root of this runtime's record's subjects.
fn subjects_root() -> &'static str {
    let here = names::here();
    if crate::public::on() { &here.traces_public_root } else { &here.traces_root }
}

/// A hop a public page may be shown: one the public renderer wrote, which
/// it marks. A second barrier after the stream of its own.
fn shown_to_the_public(hop: &Value) -> bool {
    kept_for(crate::public::on(), hop)
}

fn kept_for(public: bool, hop: &Value) -> bool {
    !public || hop["public"] == Value::Bool(true)
}

/// A hop read back, masked with the values known now: what it was written
/// with may not have known them all. `scrub` reads no rule on names again
/// ([`Shown::again`]). Ids, versions and numbers of its own stay as they are.
fn masked_now(hop: &mut Value, scrub: &Shown) {
    let Some(fields) = hop.as_object_mut() else { return };
    let name = |v: &mut Value| {
        if let Value::String(s) = v {
            *s = scrub.name(s);
        }
    };
    for (field, value) in fields.iter_mut() {
        match (field.as_str(), value) {
            ("trace_id" | "span_id" | "parent_span_id" | "version" | "kind" | "services" | "public", _) => {}
            ("unit" | "subject", value) => name(value),
            ("emits", Value::Array(emits)) => emits.iter_mut().for_each(name),
            ("error" | "answer", Value::String(s)) => *s = scrub.error(s),
            ("steps", Value::Array(steps)) => {
                for step in steps.iter_mut().filter_map(Value::as_object_mut) {
                    step.get_mut("emit").into_iter().for_each(name);
                }
            }
            ("attributes", Value::Object(attributes)) => {
                for value in attributes.values_mut() {
                    name(value);
                }
            }
            // a payload past what a record keeps: the start of its text
            ("input", Value::Object(input)) if input.get("truncated") == Some(&Value::Bool(true)) => {
                if let Some(Value::String(preview)) = input.get_mut("preview") {
                    *preview = scrub.text(preview, true);
                }
            }
            (_, value @ (Value::String(_) | Value::Object(_) | Value::Array(_))) => *value = scrub.json(value),
            _ => {}
        }
    }
}

const QUEUE: usize = 4096;
/// The bytes the queue may hold, whatever its count: a NATS that stalls costs
/// this much memory at most, then hops are dropped and counted.
const QUEUE_BYTES: usize = 32 * 1024 * 1024;
/// While records are waiting, the thread publishes them once per tick; idle, it
/// blocks for the next one. Waking it per record cost the exporter ~20 µs an
/// event (bench/README.md, finding #9), so the hot path never does.
const TICK: Duration = Duration::from_millis(25);
const IDLE_WAIT: Duration = Duration::from_millis(250);
/// How long a stream that is not there waits before it is asked for again.
const RETRY: Duration = Duration::from_secs(5);
/// A payload or an answer over this size is kept as its size and the start of
/// its scrubbed text; the hot path copies no more of it than this.
pub(crate) const INPUT_MAX: usize = 16 * 1024;
const PREVIEW_MAX: usize = 2048;
/// Errors and answers longer than this are cut, once scrubbed.
const TEXT_MAX: usize = 2048;
/// A subject as a record writes it, at most, once scrubbed: one built from an
/// event can be long, and a run's steps can name 256 of them.
const SUBJECT_MAX: usize = 256;


/// The subjects a record names, each scrubbed once and copied from where it
/// was first written: a hop names its own subject twice, and a loop emits to
/// the same one over and over. The first 16 distinct subjects are kept.
/// `out` only grows while they are written, so a place in it stays good.
#[derive(Default)]
struct Subjects<'a> {
    written: Vec<(&'a str, std::ops::Range<usize>)>,
}

impl<'a> Subjects<'a> {
    fn write(&mut self, out: &mut String, subject: &'a str, scrub: &Scrub) {
        if let Some((_, at)) = self.written.iter().find(|(s, _)| *s == subject) {
            out.extend_from_within(at.clone());
            return;
        }
        let start = out.len();
        write_subject(out, subject, scrub);
        if self.written.len() < 16 {
            self.written.push((subject, start..out.len()));
        }
    }

    /// A subject held in an attribute.
    fn write_attr(&mut self, out: &mut String, value: &'a Attr, scrub: &Scrub) {
        match value {
            Attr::Str(s) => self.write(out, s, scrub),
            other => scrub.write_attr(out, other),
        }
    }
}
/// The distinct subjects a record lists, at most; `vejas.emits` keeps the count.
/// A fan-out of thousands would otherwise make a record too big to publish.
const EMITS_MAX: usize = 100;
/// What one view of a trace reads of it at most, hops and time: the trace's
/// own messages, so a long one costs its own size.
const READ_MAX: u64 = 50_000;
const READ_WITHIN: Duration = Duration::from_secs(5);
/// A hop's record at most: past it, parts are left out ([`CUT_ORDER`]).
const HOP_MAX: usize = 256 * 1024;
/// How many of the latest hops a search looks through, at most.
pub const SEARCH_WINDOW: u64 = 50_000;
pub(crate) const MASKED: &str = "<masked>";
pub(crate) const TAKEN_OUT: &str = "<secret>";

static TX: OnceLock<Option<SyncSender<(Span, Extras)>>> = OnceLock::new();
static PAYLOADS: AtomicBool = AtomicBool::new(true);
static QUEUED: AtomicUsize = AtomicUsize::new(0);
static KEPT: AtomicU64 = AtomicU64::new(0);
static DROPPED_QUEUE: AtomicU64 = AtomicU64::new(0);
static DROPPED_RENDER: AtomicU64 = AtomicU64::new(0);
static DROPPED_PUBLISH: AtomicU64 = AtomicU64::new(0);
static FLUSH_ASKED: AtomicU64 = AtomicU64::new(0);
static FLUSH_DONE: AtomicU64 = AtomicU64::new(0);

/// What a hop adds to its span in the record.
#[derive(Default)]
pub struct Extras {
    emits: Vec<String>,
    input: Option<Kept>,
    answer: Option<Kept>,
    steps: Option<Steps>,
    options: Option<EmitOptions>,
    envelope: Option<Envelope>,
}

/// What a run's emits carried beside their payloads (ADR-0042, ADR-0043): the
/// options of those that set some, each with its place among the run's emits,
/// and what their ids start with. Moved from the run as it is: the record's
/// thread writes it out.
pub struct EmitOptions {
    /// `<stream>:<sequence>`: the id of the emit at `n` is
    /// `<ids>:<number>:<unit>:<hash>`, its hash at `hashes[n]`.
    pub ids: Option<String>,
    /// The unit that the ids name, when it is not the span's: the place of a
    /// renamed detect unit (ADR-0047).
    pub unit: Option<String>,
    /// Each emit's number in its id, for a detect unit's alerts; none for a
    /// flow's emits, whose number is their place `n`.
    pub numbers: Vec<usize>,
    /// Each emit's hash of what it published (ADR-0043), in order, when the
    /// run's emits have ids.
    pub hashes: Vec<u64>,
    /// The places of the emits the stream dropped for a duplicate of one it
    /// holds (ADR-0043): their copy is the first's.
    pub duplicates: Vec<usize>,
    /// How many emits the run made.
    pub count: usize,
    pub options: Vec<(usize, Envelope)>,
}

/// A payload or an answer as the hot path hands it over: its first
/// `INPUT_MAX` bytes, and how long it was.
struct Kept {
    bytes: Vec<u8>,
    len: usize,
}

impl Kept {
    fn copy(bytes: &[u8]) -> Kept {
        Kept {
            bytes: bytes[..bytes.len().min(INPUT_MAX)].to_vec(),
            len: bytes.len(),
        }
    }

    fn owned(mut bytes: Vec<u8>) -> Kept {
        let len = bytes.len();
        if len > INPUT_MAX {
            bytes.truncate(INPUT_MAX);
            bytes.shrink_to_fit();
        }
        Kept { bytes, len }
    }

    /// Is this all of it?
    fn whole(&self) -> bool {
        self.bytes.len() == self.len
    }
}

impl Extras {
    pub fn new() -> Extras {
        Extras::default()
    }

    /// The subjects the hop published to.
    pub fn emits(mut self, subjects: Vec<String>) -> Extras {
        self.emits = subjects;
        self
    }

    /// The payload the hop received or let in. Copied, `INPUT_MAX` bytes at
    /// most, only when the record keeps payloads.
    pub fn input(mut self, bytes: &[u8]) -> Extras {
        if payloads() {
            self.input = Some(Kept::copy(bytes));
        }
        self
    }

    /// The same, for a payload the hop holds already decoded.
    pub fn input_value(mut self, value: &Value) -> Extras {
        if payloads() {
            self.input = serde_json::to_vec(value).ok().map(Kept::owned);
        }
        self
    }

    /// What a sink's downstream or an API flow answered, whole: the record
    /// scrubs it like a payload, then keeps `TEXT_MAX` bytes of it.
    pub fn answer(mut self, answer: Option<&str>) -> Extras {
        if payloads() {
            self.answer = answer.map(|a| Kept::copy(a.as_bytes()));
        }
        self
    }

    /// The statements the hop's run went through (ADR-0034, point 8). They
    /// say which lines ran, never the data, so they stay when payloads are off.
    pub fn steps(mut self, steps: Option<Steps>) -> Extras {
        self.steps = steps.filter(|s| !s.is_empty());
        self
    }

    /// What the hop's emits carried beside their payloads (ADR-0042): shown
    /// with each emit's id, masked as the payload is.
    pub fn options(mut self, options: Option<EmitOptions>) -> Extras {
        self.options = options.filter(|o| o.count > 0 && (o.ids.is_some() || !o.options.is_empty()));
        self
    }

    /// The key, headers, time and id of the message the hop ran or sent on
    /// (ADR-0042, point 5), masked as the payload is.
    pub fn envelope(mut self, envelope: Option<Envelope>) -> Extras {
        self.envelope = envelope.filter(|e| !e.is_empty());
        self
    }

    /// What it weighs in the queue, near enough.
    fn weight(&self) -> usize {
        let kept = |k: &Option<Kept>| k.as_ref().map_or(0, |k| k.bytes.len());
        let steps = self.steps.as_ref().map_or(0, |s| {
            let emitted = |step: &Step| match &step.what {
                What::Emit(_, subject) => subject.len(),
                _ => 0,
            };
            (s.len() + s.services().len()) * 64 + s.head().iter().chain(s.tail()).map(emitted).sum::<usize>()
        });
        let carried = |e: &Envelope| {
            64 + e.key.as_ref().map_or(0, String::len) + e.headers.iter().map(|(n, v)| n.len() + v.len() + 8).sum::<usize>()
        };
        let options = self.options.as_ref().map_or(0, |o| {
            o.options.iter().map(|(_, e)| carried(e)).sum::<usize>() + if o.ids.is_some() { o.count.min(EMITS_MAX) * 48 } else { 0 }
        });
        256 + self.emits.iter().map(|s| s.len() + 24).sum::<usize>()
            + kept(&self.input)
            + kept(&self.answer)
            + steps
            + options
            + self.envelope.as_ref().map_or(0, carried)
    }
}

/// What a hop weighs in the queue: its error waits there with it, and an
/// `exec` sink's is the child's whole stderr.
fn queued_weight(span: &Span, extras: &Extras) -> usize {
    extras.weight() + span.error.as_ref().map_or(0, String::len)
}

/// What the environment asks of the record.
#[derive(Debug, PartialEq)]
struct Config {
    payloads: bool,
    max_hops: i64,
    max_bytes: i64,
    max_age: Duration,
}

/// On unless told otherwise, and said so when the value is neither.
pub(crate) fn switch(name: &str, value: Option<String>) -> bool {
    let Some(value) = value else { return true };
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "on" | "1" | "true" | "yes" => true,
        "off" | "0" | "false" | "no" => false,
        _ => {
            eprintln!("[vejas] {name}={value:?} is neither on nor off; on");
            true
        }
    }
}

fn config(get: impl Fn(&str) -> Option<String>) -> Option<Config> {
    if !switch("VEJAS_TRACES", get("VEJAS_TRACES")) {
        return None;
    }
    let number = |name: &str| environment::number_of(name, get(name).as_deref());
    Some(Config {
        payloads: switch("VEJAS_TRACES_PAYLOADS", get("VEJAS_TRACES_PAYLOADS")),
        max_hops: number("VEJAS_TRACES_MAX_HOPS") as i64,
        max_bytes: number("VEJAS_TRACES_MAX_BYTES") as i64,
        max_age: Duration::from_secs(number("VEJAS_TRACES_MAX_AGE_SECS")),
    })
}

/// The record of a public runtime (ADR-0041) keeps no payload, whatever
/// `VEJAS_TRACES_PAYLOADS` says: strangers read its traces, and the masks
/// (ADR-0017) catch a credential by its name, not every value a message carries.
fn for_the_public(mut config: Config) -> Config {
    if config.payloads {
        eprintln!("[vejas] public mode (VEJAS_PUBLIC): the trace record keeps no payload");
    }
    config.payloads = false;
    config
}

fn stream(config: &Config) -> bus::StreamConfig {
    bus::StreamConfig {
        subjects: vec![format!("{}.>", subjects_root())],
        max_msgs: config.max_hops,
        max_bytes: config.max_bytes,
        max_age: config.max_age,
        discard: bus::Discard::Old,
        ..Default::default()
    }
}

/// Start the record, unless `VEJAS_TRACES=off`. Called once, before any unit
/// starts. Its thread opens a NATS connection of its own and retries until
/// NATS answers; the hops that end meanwhile wait in the queue.
pub fn init(url: &str) {
    let Some(config) = config(|name| std::env::var(name).ok()) else {
        let _ = TX.set(None);
        eprintln!("[vejas] trace record off (VEJAS_TRACES=off)");
        return;
    };
    let config = if crate::public::on() { for_the_public(config) } else { config };
    PAYLOADS.store(config.payloads, Ordering::Relaxed);
    let kept = format!(
        "the last {} hops, {} MB, {} h at most{}",
        config.max_hops,
        config.max_bytes / (1024 * 1024),
        config.max_age.as_secs() / 3600,
        if config.payloads { "" } else { ", without payloads" },
    );
    let (tx, rx) = sync_channel(QUEUE);
    let url = url.to_string();
    let started = std::thread::Builder::new()
        .name("vejas-record".into())
        .spawn(move || run(&url, &config, &kept, rx));
    match started {
        Ok(_) => {
            let _ = TX.set(Some(tx));
        }
        Err(e) => {
            let _ = TX.set(None);
            eprintln!("[vejas] trace record off: no thread for it ({e})");
        }
    }
}

/// Whether a hop the sampler dropped is kept all the same, as a failed one
/// is: the attributes `settle` and the api path set when the stream dropped
/// an emit of the run as a duplicate, or a mark was not written.
fn kept_unsampled(span: &Span) -> bool {
    span.attrs.iter().any(|(key, _)| matches!(*key, "vejas.emit.duplicates" | "vejas.remember.error"))
}

/// Is the record on? Call sites test this, with the exporter, before building
/// a hop's span.
pub fn on() -> bool {
    matches!(TX.get(), Some(Some(_)))
}

/// Does the record keep payloads? With `VEJAS_TRACES_PAYLOADS=off` it keeps
/// what each hop did, and its error, but not the data it did it to.
pub fn payloads() -> bool {
    on() && PAYLOADS.load(Ordering::Relaxed)
}

/// The end of a hop: its span to the OTLP exporter and its record to the
/// stream, each when configured. A hop the sampler dropped goes to neither,
/// unless it failed or has to be seen as a failure is: an emit the stream
/// dropped as a duplicate (ADR-0043), a mark that was not written (ADR-0039).
pub fn end(span: Span, extras: Extras) {
    if !span.sampled && span.error.is_none() && !kept_unsampled(&span) {
        return;
    }
    // one the record does not take is counted, or the record is off
    let _ = keep(span, extras);
}

/// The record of a hop whose answer waits for it (ADR-0045): the sampler has
/// no say on the record, and keeps its own on the exporter (`metrics::span`).
/// Err says why the record did not take the hop.
pub fn keep(span: Span, extras: Extras) -> Result<(), &'static str> {
    let Some(Some(tx)) = TX.get() else {
        metrics::span(span);
        return Err("it is off");
    };
    let kept = if metrics::tracing() {
        let copy = span.clone();
        metrics::span(span);
        copy
    } else {
        span
    };
    queue(tx, kept, extras)
}

fn queue(tx: &SyncSender<(Span, Extras)>, span: Span, extras: Extras) -> Result<(), &'static str> {
    let weight = queued_weight(&span, &extras);
    let full = QUEUED.fetch_add(weight, Ordering::Relaxed) + weight > QUEUE_BYTES;
    if full || tx.try_send((span, extras)).is_err() {
        QUEUED.fetch_sub(weight, Ordering::Relaxed);
        DROPPED_QUEUE.fetch_add(1, Ordering::Relaxed);
        return Err("its queue is full");
    }
    Ok(())
}

/// Publish what the queue holds, waiting at most `within`. The runtime calls it
/// once its units have stopped, so the last hops of a graceful stop are kept
/// like the others.
pub fn flush(within: Duration) {
    if !on() {
        return;
    }
    let asked = FLUSH_ASKED.fetch_add(1, Ordering::SeqCst) + 1;
    let deadline = Instant::now() + within;
    while FLUSH_DONE.load(Ordering::SeqCst) < asked && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Records the stream acknowledged, records lost because the queue was full,
/// records the stream did not take, records that could not be written: for
/// `GET /metrics`.
pub fn counters() -> (u64, u64, u64, u64) {
    (
        KEPT.load(Ordering::Relaxed),
        DROPPED_QUEUE.load(Ordering::Relaxed),
        DROPPED_PUBLISH.load(Ordering::Relaxed),
        DROPPED_RENDER.load(Ordering::Relaxed),
    )
}

/// `kept`: what the stream keeps, said with its name once the bus says which
/// it is.
fn run(url: &str, config: &Config, kept: &str, rx: Receiver<(Span, Extras)>) {
    let mut said = false;
    let nc = loop {
        match bus::connect_own(url) {
            Ok(nc) => break nc,
            Err(e) => {
                if !said {
                    eprintln!("[vejas] trace record: NATS not reachable yet ({e}), retrying");
                    said = true;
                }
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    };
    let js = nc.jetstream();
    let mut wanted = stream(config);
    match names::stream_of(&js, kind()) {
        Ok(name) => eprintln!("[vejas] trace record -> stream {name}: {kept}"),
        Err(e) => eprintln!("[vejas] trace record: the bus does not say which stream is its own yet ({e}), retrying"),
    }
    let mut ready = ensure(&js, &mut wanted, true);
    let mut retry_at = Instant::now() + RETRY;
    let mut losing = false;
    let mut scrub = Scrub::new();
    let mut batch = nc.batch();
    let mut pending: Vec<(Span, Extras)> = Vec::new();
    loop {
        let flush = FLUSH_ASKED.load(Ordering::SeqCst);
        if pending.is_empty() && flush <= FLUSH_DONE.load(Ordering::SeqCst) {
            match rx.recv_timeout(IDLE_WAIT) {
                Ok(r) => pending.push(r),
                Err(RecvTimeoutError::Timeout) if ready => continue,
                // Ask for the stream all the same: a tool that asks for its record to be
                // kept runs nothing meanwhile, and so nothing else may come.
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        while let Ok(r) = rx.try_recv() {
            pending.push(r);
        }
        if !ready && Instant::now() >= retry_at {
            ready = ensure(&js, &mut wanted, false);
            retry_at = Instant::now() + RETRY;
        }
        if !pending.is_empty() {
            if ready {
                scrub.refresh();
                match publish(&js, &mut batch, &scrub, &mut pending) {
                    Ok(()) => losing = false,
                    Err(e) => {
                        if !losing {
                            eprintln!("[vejas] trace record: the stream did not take the last records ({e})");
                            losing = true;
                        }
                        // gone (a NATS restarted without its store, a stream
                        // removed by hand) or down: ask for it now, then every RETRY
                        ready = ensure(&js, &mut wanted, false);
                        retry_at = Instant::now() + RETRY;
                    }
                }
            } else {
                // No stream to take them: a publish would vanish unseen.
                for (span, extras) in pending.drain(..) {
                    QUEUED.fetch_sub(queued_weight(&span, &extras), Ordering::Relaxed);
                    DROPPED_PUBLISH.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if flush > FLUSH_DONE.load(Ordering::SeqCst) {
            FLUSH_DONE.store(flush, Ordering::SeqCst);
        }
        std::thread::sleep(TICK);
    }
}

/// Publish the records of one tick: core publishes behind one barrier, then
/// the last one, which the stream acknowledges. Sent after the others on the
/// same connection, its ack confirms them, and that the stream is there at all.
fn publish(
    js: &bus::JetStream,
    batch: &mut bus::Batch,
    scrub: &Scrub,
    pending: &mut Vec<(Span, Extras)>,
) -> Result<(), String> {
    let mut held = 0u64;
    let mut last: Option<(String, Vec<u8>)> = None;
    for (span, extras) in pending.drain(..) {
        QUEUED.fetch_sub(queued_weight(&span, &extras), Ordering::Relaxed);
        // one that cannot be written is lost alone, and counted
        let Some(line) = metrics::rendered(&DROPPED_RENDER, || render(&span, &extras, scrub)) else { continue };
        let record = (format!("{}.{:032x}", subjects_root(), span.trace_id), line.into_bytes());
        if let Some((subject, bytes)) = last.replace(record) {
            match batch.publish(&subject, bytes) {
                Ok(()) => held += 1,
                Err(_) => {
                    DROPPED_PUBLISH.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
    let Some((subject, bytes)) = last else { return Ok(()) };
    let sent = batch.confirm().is_ok();
    let last = js.publish_or_unheard(&subject, &bytes);
    let (kept, dropped) = counted(held, sent, last.as_ref().map_err(|(_, unheard)| *unheard));
    KEPT.fetch_add(kept, Ordering::Relaxed);
    DROPPED_PUBLISH.fetch_add(dropped, Ordering::Relaxed);
    last.map_err(|(e, _)| e)
}

/// The records of a batch kept and dropped: `held` went before the barrier,
/// which `sent` says held, and `last` is the stream's word on the one after
/// them, an error saying whether no answer came. That answer alone missing
/// loses none of the others from the count.
fn counted(held: u64, sent: bool, last: Result<&(), bool>) -> (u64, u64) {
    match last {
        Ok(()) if sent => (held + 1, 0),
        Ok(()) => (1, held),
        Err(true) if sent => (held, 1),
        Err(_) => (0, held + 1),
    }
}

/// Is the stream there, with the limits asked for? Says why not when asked to.
fn ensure(js: &bus::JetStream, wanted: &mut bus::StreamConfig, say: bool) -> bool {
    match names::stream_of(js, kind()) {
        Ok(name) => wanted.name = name.to_string(),
        Err(e) => {
            if say {
                eprintln!("[vejas] trace record: its stream: {e}");
            }
            return false;
        }
    }
    let made = match js.put_stream(wanted) {
        Ok(()) => None,
        Err(e) => {
            let there = js.stream_state(&wanted.name).is_ok();
            let why = format!(
                "stream {}: {e} (it asks for {} MB, as VEJAS_TRACES_MAX_BYTES says)",
                wanted.name,
                wanted.max_bytes / (1024 * 1024)
            );
            if say {
                let lost = if there { "" } else { "; the trace record is not kept" };
                eprintln!("[vejas] trace record: {why}{lost}");
            }
            (!there).then_some(why)
        }
    };
    let ready = made.is_none();
    *NOT_KEPT.lock().unwrap_or_else(PoisonError::into_inner) = made;
    ready
}

/// A key and what separates it from its value, in the shapes a text gives
/// them. Where the value ends is read in code, from where the match ends, so
/// a long one is never half masked. Leftmost first: a URL's scheme before the
/// `Key:` it also looks like.
const PAIRS: &str = concat!(
    // scheme://, then the userinfo when there is one, read in code
    r"(?P<url>[A-Za-z][A-Za-z0-9+.\-]*://)",
    // "key": value, "key" => value or "key" = value: JSON that was cut or does
    // not parse, or JSON escaped once or more inside a string of it; a Ruby
    // hash; HCL
    r#"|(?P<jq>\\*)"(?P<json>(?:[^"\\\r\n]|\\u[[:xdigit:]]{4})+)(?P<jq2>\\*)"\s*(?::|=>|=)\s*"#,
    // 'key': value, a Python dict
    r#"|'(?P<sq>[^'\\\r\n]+)'\s*(?::|=>)\s*"#,
    // ["key"]=> value: PHP's var_dump, a property's visibility after the key
    r#"|\["(?P<vd>[^"\\\r\n]+)"(?::[^\]\r\n]*)?\]=>\s*"#,
    // key=value or key => value: a query, a form, an XML attribute, a PHP array
    // --key value: a command line
    r"|--(?P<flag>[A-Za-z0-9][A-Za-z0-9_\-]*)[ \t]+",
    r"|(?P<eq>[A-Za-z0-9_.%\-\[\]]+)[ \t]*(?:=>|=)[ \t]*",
    // Key: value: a header, YAML
    r"|(?P<colon>[A-Za-z0-9_\-]+)[ \t]*:[ \t]*",
    // <key>value, a namespace prefix allowed
    r"|<(?P<xp>[A-Za-z0-9_.\-]+:)?(?P<xml>[A-Za-z0-9_.\-]+)(?:\s[^<>]*)?>",
);

#[derive(Clone, Copy, PartialEq)]
enum Form {
    Url,
    Json,
    Single,
    VarDump,
    Flag,
    Eq,
    Colon,
    Xml,
}

/// JSON held in a string is read as JSON this many strings deep, and a text's
/// escapes this many levels deep.
const NEST_MAX: u8 = 6;
/// Arrays and objects deeper than this are kept as text: a record holds the
/// payload one level down, and every reader stops at 128.
const DEPTH_MAX: u16 = 100;
/// A text cut before the record saw it loses a value handed out that it ends
/// in the start of, from this many bytes of it.
pub(crate) const PREFIX_MIN: usize = 4;

/// What marks where a text was cut inside a longer one: an error's brief of a
/// value, the call it names, the start of an answer it quotes. What comes
/// after it is not what came after the cut.
const CUT_MARK: &str = "…";

/// The most bytes an escape cut short can take before a cut: an `&` and the
/// start of an entity's name.
const CUT_ESCAPE_MOST: usize = 1 + ENTITY_MOST;

/// How many values one may hold for its older forms to be each set of them
/// taken out (`Scrub::learn_older_forms`).
const OLDER_HELD_MAX: usize = 3;

/// How many times a text masked again (`Shown::again`) is read at most. A
/// pass that takes out a value may leave a value that holds it as older masks
/// left it, which the next pass finds: values held in values, three deep.
const AGAIN_PASSES: usize = 4;

/// Where a value stands after a credential's key, in the places the rules on
/// names read one (`PAIRS`): what comes before it and after it, and the bytes
/// it must hold for the rule to end it inside of itself. A value that holds
/// one, an `&` after `key=`, a `:` or an `@` in a URL's user info, is masked
/// up to there, and what follows stays as it was (`Scrub::learn_older_forms`).
const AROUND: [(&str, &str, &[u8]); 8] = [
    // key=value: a query, a form, a connection string (`eq_end`)
    ("password=", "", b"&;,\"'<>\r\n \t"),
    // Key: value: a header, YAML (`colon_value`)
    ("password: ", "", b"\r\n\"'"),
    // "key": "value", in JSON that does not parse (`json_end`)
    ("\"password\": \"", "\"", b"\""),
    // 'key': value, a Python dict (`loose_end`)
    ("'password': ", "", b",}])\"' \t\r\n\x0c"),
    // --key value: a command line, quoted in an error that says how it ended
    ("--password ", ": exit 2", b"\"' \t\r\n\x0c"),
    // <key>value, an element left open (`xml_end`)
    ("<password>", "", b"<"),
    // a URL's user info, the whole of it, and its password with the host in
    // it (`userinfo`): a value that runs from the user to the host is found
    // as both
    ("https://", "@h/", b":"),
    ("https://u:", "/x", b"@"),
];

/// Does a form older masks left of a value show `PREFIX_MIN` bytes of it or
/// more, besides the marks they wrote in it (`Scrub::learn_older_forms`)?
/// One that shows less, a mark and the byte a rule stopped at, is in texts
/// that hold no part of the value: found in them, it would take that byte
/// out. What it leaves shown is no more than the start the masks leave of a
/// value before a cut.
fn shows_enough(form: &[u8]) -> bool {
    let marks = |mark: &str| form.windows(mark.len()).filter(|w| *w == mark.as_bytes()).count() * mark.len();
    form.len().saturating_sub(marks(MASKED) + marks(TAKEN_OUT)) >= PREFIX_MIN
}

/// A word or a number of fewer characters than this is plain (`is_plain`).
const PLAIN_BELOW: usize = 12;

/// Is a value a word or a number that any text may hold for reasons of its
/// own: letters of one case, a capital first or not (`user`, `PROD`,
/// `Production`), or digits (`5432`), fewer than `PLAIN_BELOW` of them? Such
/// a one is taken out where it stands alone (`stands_alone`), and stays in a
/// longer word or number, and in a key. Any other value is taken out wherever
/// it is found.
fn is_plain(bytes: &[u8]) -> bool {
    is_word(bytes) || (1..PLAIN_BELOW).contains(&bytes.len()) && bytes.iter().all(u8::is_ascii_digit)
}

/// A plain value of letters.
fn is_word(bytes: &[u8]) -> bool {
    let Some((first, rest)) = bytes.split_first() else { return false };
    bytes.len() < PLAIN_BELOW
        && (first.is_ascii_alphabetic() && rest.iter().all(u8::is_ascii_lowercase)
            || bytes.iter().all(u8::is_ascii_uppercase))
}

/// Does the plain value at `start..end` of `bytes` stand alone in them?
fn stands_alone(bytes: &[u8], start: usize, end: usize) -> bool {
    begins_alone(bytes, start) && ends_alone(bytes, start, end)
}

/// Does nothing run into the word or the number that starts at `start`: no
/// letter and no digit right before it, nor, before a number, a `.` or a `,`
/// after a digit, which make it the end of a longer one (`1.5432`)?
fn begins_alone(bytes: &[u8], start: usize) -> bool {
    let before = &bytes[..start];
    match before {
        [.., digit, b'.' | b','] if digit.is_ascii_digit() => !bytes[start].is_ascii_digit(),
        _ => !ends_in_word(before) || ends_in_colour_code(before) || ends_in_option_letter(before),
    }
}

/// The same after the one at `start..end`: `5432` in `5432.50` is the start
/// of a longer number, in `port 5432.` a number.
fn ends_alone(bytes: &[u8], start: usize, end: usize) -> bool {
    let after = &bytes[end..];
    match after {
        [b'.' | b',', digit, ..] if digit.is_ascii_digit() => !bytes[start].is_ascii_digit(),
        _ => !begins_in_word(after),
    }
}

/// Is the character that ends `bytes` a letter or a digit, of any alphabet?
/// Bytes that are no character are neither, and the mark of a cut is neither.
fn ends_in_word(bytes: &[u8]) -> bool {
    match bytes.last() {
        Some(last) if last.is_ascii() => last.is_ascii_alphanumeric(),
        Some(_) => (2..=4.min(bytes.len()))
            .find_map(|n| std::str::from_utf8(&bytes[bytes.len() - n..]).ok())
            .is_some_and(|c| c.chars().all(char::is_alphanumeric)),
        None => false,
    }
}

/// The same for the character that begins them.
fn begins_in_word(bytes: &[u8]) -> bool {
    match bytes.first() {
        Some(first) if first.is_ascii() => first.is_ascii_alphanumeric(),
        Some(_) => (2..=4.min(bytes.len()))
            .find_map(|n| std::str::from_utf8(&bytes[..n]).ok())
            .is_some_and(|c| c.chars().all(char::is_alphanumeric)),
        None => false,
    }
}

/// Do `bytes` end in a terminal's colour code (`[33m`)? The `m` is no letter
/// of the word that follows.
fn ends_in_colour_code(bytes: &[u8]) -> bool {
    let Some(code) = bytes.strip_suffix(b"m") else { return false };
    let digits = code.iter().rev().take_while(|&&b| b.is_ascii_digit() || b == b';').count();
    code[..code.len() - digits].ends_with(b"[")
}

/// Do `bytes` end in an option of one letter (`-p`), its value glued to it?
fn ends_in_option_letter(bytes: &[u8]) -> bool {
    let [before @ .., b'-', letter] = bytes else { return false };
    letter.is_ascii_alphabetic() && before.last().is_none_or(|&b| b.is_ascii_whitespace() || matches!(b, b'"' | b'\''))
}

/// How a longer value holds another, as bits: what masks took out of the
/// longer one depends on it (`TAKEN`). A plain one, and where it stands:
const PLAIN: u8 = 1;
const AT_THE_START: u8 = 2;
const AT_THE_END: u8 = 4;
const IN_A_WORD: u8 = 8;
/// in a reading of the longer one, not in the longer one as it is;
const READ: u8 = 16;
/// and by a form learned of it (`read_forms`), not as it is.
const LEARNED: u8 = 32;

fn place_in(longer: &[u8], start: usize, end: usize) -> u8 {
    let place = PLAIN | u8::from(start == 0) * AT_THE_START | u8::from(end == longer.len()) * AT_THE_END;
    if stands_alone(longer, start, end) { place } else { PLAIN | IN_A_WORD }
}

/// What masks took out of a longer value: no plain one in a key; the plain
/// ones where a word of the text ran into the longer one at both ends, at one
/// or at none; and each value wherever it is, by masks that knew neither a
/// plain value nor a learned form, in a reading or only as it is.
const TAKEN: [u8; 7] = [
    READ | LEARNED,
    READ | LEARNED | PLAIN,
    READ | LEARNED | PLAIN | AT_THE_START,
    READ | LEARNED | PLAIN | AT_THE_END,
    READ | LEARNED | PLAIN | AT_THE_START | AT_THE_END,
    READ | PLAIN | AT_THE_START | AT_THE_END | IN_A_WORD,
    PLAIN | AT_THE_START | AT_THE_END | IN_A_WORD,
];

#[cfg(test)]
thread_local! {
    /// The passes over the pairs of a text (`Scrub::pair_cuts`), counted
    /// for the tests.
    static PAIR_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The searches for what closes a `<secret>` (`last_closer`), counted
    /// as `PAIR_PASSES` are.
    static CLOSER_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The places read for the start of a value a text ends in
    /// (`Scrub::start_at_end`), counted for the tests.
    static PLACES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What JSON masked before may hold that masks it now, whatever the value
/// (`Scrub::may_hold`): an escape a reading reads (`escape_at`) as JSON
/// writes it in a string, and a key that says its value is in base64
/// (`names_base64`). JSON doubles a backslash, so one that starts an escape
/// is two, then what the escape reads; a quote or a line break is written
/// with one, and reads as itself. A `%` and two hex digits, or an entity,
/// are written as they are. A `%` or an `&` that starts none reads as
/// itself, and one a cut text ends inside of hides nothing behind it.
fn may_hide() -> &'static regex::Regex {
    static MAY_HIDE: OnceLock<regex::Regex> = OnceLock::new();
    MAY_HIDE.get_or_init(|| {
        regex::Regex::new(concat!(
            r"\\\\[\\/'bfnrtu]",
            r"|%[0-9A-Fa-f]{2}",
            r"|&(?:[A-Za-z]{1,17}|#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,7});",
            r"|(?i:base64|contentbytes)",
        ))
        .expect("the escapes as JSON writes them are a valid pattern")
    })
}

/// The floats a text writes, as JSON or in a text: a run of digits with a
/// point or an exponent, read as JSON reads one.
fn floats_in(text: &str) -> impl Iterator<Item = f64> + '_ {
    text.as_bytes()
        .split(|b| !matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
        .filter(|run| run.iter().any(u8::is_ascii_digit) && run.iter().any(|b| matches!(b, b'.' | b'e' | b'E')))
        .filter_map(|run| std::str::from_utf8(run).ok()?.parse::<f64>().ok())
}
/// Past this many credentials in one text, the rest of it is masked.
const CREDENTIALS_MAX: usize = 64;

/// What a record must not carry, and how it is taken out.
#[derive(Clone)]
struct Scrub {
    /// Credential-named keys: the panel's mask (ADR-0017).
    keys: regex::Regex,
    pairs: regex::Regex,
    /// Whether the rules on names are read: off for a text these masks
    /// wrote (`Shown::again`).
    names: bool,
    vault: Arc<Vault>,
    generation: Option<u64>,
    /// On a public runtime (ADR-0041), the subjects its code declares: the
    /// record then keeps no text an event made, only what the code says.
    public: Option<Declared>,
    declared_at: Option<Instant>,
    /// The first `PREFIX_MIN` bytes of each value, or the whole of a
    /// shorter one, as it is and as JSON writes it in a string, found in
    /// one pass: made when a text masked before is first asked about
    /// (`Scrub::may_hold`).
    heads: OnceLock<Option<AhoCorasick>>,
}

/// How often a public record reads again the subjects the code declares.
const DECLARED_EVERY: Duration = Duration::from_secs(5);
/// What a public record writes for a subject the code computed.
const COMPUTED: &str = "<computed>";

type DeclaredFrom = Box<dyn Fn() -> Vec<String> + Send + Sync>;
static DECLARED_FROM: OnceLock<DeclaredFrom> = OnceLock::new();

/// Where a public runtime's record learns the subjects its deployed code
/// declares: the sources, the literal emits, the connectors' subjects.
pub fn declare_subjects(from: impl Fn() -> Vec<String> + Send + Sync + 'static) {
    let _ = DECLARED_FROM.set(Box::new(from));
}

/// The subjects the code declares, as written: exact ones and wildcards.
#[derive(Default, Clone)]
struct Declared {
    exact: HashSet<String>,
    patterns: Vec<String>,
}

impl Declared {
    fn of(subjects: Vec<String>) -> Declared {
        let mut d = Declared::default();
        for s in subjects {
            if s.split('.').any(|t| t == "*" || t == ">") {
                d.patterns.push(s);
            } else {
                d.exact.insert(s);
            }
        }
        // the narrowest pattern first: `vx.a.*` says more than `vx.>`
        d.patterns.sort_by_key(|p| Reverse(p.len()));
        d.patterns.dedup();
        d
    }

    /// A subject as a public record writes it: as the code declares it, the
    /// wildcard it falls under, or `<computed>`. Never a text an event made.
    fn shown<'s>(&'s self, subject: &str) -> &'s str {
        if let Some(s) = self.exact.get(subject) {
            return s;
        }
        self.patterns.iter().find(|p| subject_matches(p, subject)).map_or(COMPUTED, String::as_str)
    }
}

/// Does a NATS subject fall under a pattern: `*` one token, `>` the rest.
fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut tokens = subject.split('.');
    for p in pattern.split('.') {
        match (p, tokens.next()) {
            (">", Some(_)) => return true,
            ("*", Some(_)) => {}
            (p, Some(t)) if p == t => {}
            _ => return false,
        }
    }
    tokens.next().is_none()
}

/// An error as a public record keeps it: its kind, from a closed list, never
/// the text it quotes. Errors are texts built from the data they met (a
/// subject, an answer's excerpt, a process's stderr); the line a run stopped
/// on is in its steps.
fn public_error(error: &str) -> String {
    let status = error
        .strip_prefix("HTTP ")
        .and_then(|rest| rest.get(..3))
        .filter(|code| code.bytes().all(|b| b.is_ascii_digit()) && !error[8..].starts_with(|c: char| c.is_ascii_digit()));
    if let Some(code) = status {
        return format!("HTTP {code}");
    }
    let lower = error.to_ascii_lowercase();
    if lower.contains("timed out") || lower.contains("timeout") {
        return "timed out".into();
    }
    "failed".into()
}

/// The attributes a public record keeps as text: the runtime writes them
/// from its own state. Any other text attribute may carry an event's data.
const PUBLIC_TEXT_ATTRS: &[&str] = &[
    "code.file.path",
    "code.function.name",
    "http.request.method",
    "messaging.message.id",
    "vejas.hold.service",
    "vejas.received",
    "vejas.replay_of",
    "vejas.unit",
];

/// The attribute that holds a hop's subject.
const SUBJECT_ATTR: &str = "messaging.destination.name";
const UNIT_ATTR: &str = "vejas.unit";

/// Does a record keep this attribute? A public one keeps no text an event may
/// have made: of the text attributes, the subject, shown as the code declares
/// it, and those the runtime writes from its own state.
fn keeps(scrub: &Scrub, key: &str, value: &Attr) -> bool {
    scrub.public.is_none() || !matches!(value, Attr::Str(_)) || key == SUBJECT_ATTR || PUBLIC_TEXT_ATTRS.contains(&key)
}

/// A subject as a record writes it: as the code declares it on a public
/// runtime, masked, and cut at `SUBJECT_MAX`.
fn write_subject(out: &mut String, subject: &str, scrub: &Scrub) {
    let shown = scrub.public.as_ref().map_or(subject, |d| d.shown(subject));
    if !reads_as_text(shown.as_bytes(), false) {
        return json_string(out, MASKED);
    }
    scrub.write_name(out, shown, SUBJECT_MAX);
}

/// The values the secret stores handed out, found in one pass however many,
/// in a text as it is and as it reads once its escapes are read.
enum Vault {
    Empty,
    Values {
        finder: AhoCorasick,
        /// The finder's patterns, by index: the values, then what each of
        /// them reads as (`read_forms`).
        patterns: Vec<Pattern>,
        longest: usize,
        /// The patterns by their first bytes: does a text end with the start of one?
        starts: HashMap<[u8; PREFIX_MIN], Vec<usize>>,
        /// The patterns that read as numbers, by the bits of the float JSON
        /// reads them as: a number too long for an integer arrives as one.
        numbers: HashSet<u64>,
        /// Whether one of them is a JSON document (`Pattern::document`).
        documents: bool,
        /// Whether one of them holds `CUT_MARK`: the start of one before a
        /// mark may then run across the marks before it.
        holds_mark: bool,
    },
    /// They could not be indexed: every string is kept out, whole.
    Unusable,
}

/// What the finder looks for: a value, or a form learned of one.
struct Pattern {
    bytes: Vec<u8>,
    /// The value it is or comes from, by index.
    of: usize,
    /// Whether the value, or this form of it, is a JSON document itself (an
    /// object or an array): a record must not keep one forwarded as JSON.
    document: bool,
    /// Whether it is found as a credential's value is, masked: a value as
    /// older masks left it, its credential pairs masked
    /// (`Scrub::learn_older_forms`).
    masked: bool,
    /// See `is_plain`: by its own characters, whatever the value.
    plain: bool,
}

/// Where `start..end` of a reading is in the text it is read in, by its
/// `spans`; the text itself has none.
fn in_text(spans: Option<&[(usize, usize)]>, start: usize, end: usize) -> (usize, usize) {
    spans.map_or((start, end), |s| (s[start].0, s[end - 1].1))
}

/// `bytes` without the white space at their ends, as `str::trim` takes it.
fn trimmed(bytes: &[u8]) -> &[u8] {
    std::str::from_utf8(bytes).map_or_else(|_| bytes.trim_ascii(), |text| text.trim().as_bytes())
}

/// What a value is also found as. One that holds escapes of its own: each of
/// its `readings`, since a text gives a value so once its own escapes are
/// read, and those of the value are read with them. One with white space at
/// an end, or whose reading has: without it, as `trim()` leaves it in a flow.
/// And a `+` for each space, as a form writes one, in the value and in each.
/// A value with no escape, no space and no white space at an end has none.
fn read_forms(value: &[u8]) -> Vec<Vec<u8>> {
    if !value.iter().any(|b| matches!(b, b'%' | b'\\' | b'&' | b' ')) && trimmed(value).len() == value.len() {
        return Vec::new();
    }
    // a value is never cut: an escape that its end leaves open stays in it,
    // and a text that ends there reads without it
    let mut forms: Vec<Vec<u8>> = readings(value).into_iter().map(|view| view.bytes).collect();
    for view in readings_of(value, true) {
        if !forms.contains(&view.bytes) {
            forms.push(view.bytes);
        }
    }
    let bare: Vec<Vec<u8>> = std::iter::once(value)
        .chain(forms.iter().map(Vec::as_slice))
        .filter(|form| trimmed(form).len() < form.len())
        .map(|form| trimmed(form).to_vec())
        .collect();
    forms.extend(bare);
    let spaced = std::iter::once(value).chain(forms.iter().map(Vec::as_slice)).filter(|form| form.contains(&b' '));
    let plus: Vec<Vec<u8>> = spaced.map(|form| form.iter().map(|&b| if b == b' ' { b'+' } else { b }).collect()).collect();
    forms.extend(plus);
    forms.retain(|form| shows_enough(form));
    forms
}

impl Vault {
    fn of(values: &[String]) -> Vault {
        Vault::with_masked(values, &HashSet::new())
    }

    /// As `of`, those in `masked` found as a credential's value is.
    fn with_masked(values: &[String], masked: &HashSet<String>) -> Vault {
        if values.is_empty() {
            return Vault::Empty;
        }
        let mut seen: HashSet<Cow<[u8]>> = HashSet::new();
        let mut patterns: Vec<Pattern> = values
            .iter()
            .filter(|v| seen.insert(Cow::Borrowed(v.as_bytes())))
            .enumerate()
            .map(|(of, v)| Pattern {
                bytes: v.as_bytes().to_vec(),
                of,
                document: is_document(v),
                masked: masked.contains(v),
                plain: is_plain(v.as_bytes()),
            })
            .collect();
        for of in 0..patterns.len() {
            let (document, masked) = (patterns[of].document, patterns[of].masked);
            for bytes in read_forms(&patterns[of].bytes) {
                if seen.insert(Cow::Owned(bytes.clone())) {
                    let (document, plain) = (document || is_document(&String::from_utf8_lossy(&bytes)), is_plain(&bytes));
                    patterns.push(Pattern { bytes, of, document, masked, plain });
                }
            }
        }
        let mut starts: HashMap<[u8; PREFIX_MIN], Vec<usize>> = HashMap::new();
        for (i, pattern) in patterns.iter().enumerate() {
            if let Some(head) = pattern.bytes.first_chunk::<PREFIX_MIN>() {
                starts.entry(*head).or_default().push(i);
            }
        }
        // read as JSON reads it: its float parsing is not Rust's, to the last bit
        let numbers = patterns
            .iter()
            .filter(|p| p.bytes.iter().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'+' | b'.' | b'e' | b'E')))
            .filter_map(|p| std::str::from_utf8(&p.bytes).ok())
            .flat_map(|v| [serde_json::from_str::<f64>(v).ok(), v.parse::<f64>().ok()])
            .flatten()
            .map(f64::to_bits)
            .collect();
        // the automaton a full table would take grows with each long value
        let finder = AhoCorasick::builder()
            .kind(Some(aho_corasick::AhoCorasickKind::ContiguousNFA))
            .build(patterns.iter().map(|p| &p.bytes));
        match finder {
            Ok(finder) => Vault::Values {
                finder,
                longest: patterns.iter().map(|p| p.bytes.len()).max().unwrap_or(0),
                documents: patterns.iter().any(|p| p.document),
                holds_mark: patterns.iter().any(|p| String::from_utf8_lossy(&p.bytes).contains(CUT_MARK)),
                patterns,
                starts,
                numbers,
            },
            Err(e) => {
                // as it is: every text is masked from here on, and the
                // index's error names sizes alone
                vejas_connector::said::unmasked(format_args!(
                    "[vejas] trace record: cannot index the values the secret stores handed out ({e}); \
                     records keep every string out"
                ));
                Vault::Unusable
            }
        }
    }

    /// Where its values are in `text`, as it is and in each of `views`, its
    /// readings: a cut from the first byte each was read from to the last
    /// (see `Scrub::vault_cuts`). A plain one is found where it stands alone
    /// in what it is read in, and nowhere in a `key`.
    fn cuts(&self, text: &str, views: &[View], key: bool, with: With, cuts: &mut Vec<Cut>) {
        let Vault::Values { finder, patterns, .. } = self else { return };
        let whole = Cut { start: 0, end: text.len(), with };
        let before = cuts.len();
        let read = std::iter::once((text.as_bytes(), None)).chain(views.iter().map(|v| (&v.bytes[..], Some(&v.spans[..]))));
        for (bytes, spans) in read {
            let Ok(found) = finder.try_find_overlapping_iter(bytes) else {
                cuts.truncate(before);
                cuts.push(whole);
                return;
            };
            let (mark, most) = (cuts.len(), 4 * bytes.len() + 64);
            for m in found {
                let pattern = &patterns[m.pattern().as_usize()];
                if pattern.plain && (key || !stands_alone(bytes, m.start(), m.end())) {
                    continue;
                }
                if cuts.len() - mark >= most {
                    cuts.truncate(before);
                    cuts.push(whole);
                    return;
                }
                let (start, end) = in_text(spans, m.start(), m.end());
                let with = if pattern.masked { With::Masked } else { with };
                cuts.push(Cut { start, end, with });
            }
        }
    }
}

/// Values a text is searched for as the record searches it for the values the
/// secret stores handed out: the credentials a request carries in its URL,
/// which the system it calls may echo in its answer, in any form.
pub struct Values(Vault);

impl Values {
    pub fn of(values: &[String]) -> Values {
        Values(Vault::of(values))
    }

    pub fn is_empty(&self) -> bool {
        matches!(self.0, Vault::Empty)
    }

    /// The length of the longest of them.
    pub fn longest(&self) -> usize {
        match &self.0 {
            Vault::Values { longest, .. } => *longest,
            _ => 0,
        }
    }

    /// Where they are in `text`: as they are, and once its escapes are read,
    /// one level after the other (JSON's, a URL's `%XX`, the entities of HTML
    /// and XML), so that `AB\/CD`, `AB%2FCD` and `AB&#x2F;CD` are all found
    /// as `AB/CD`. One read from escapes spans them whole. Byte ranges of
    /// `text` on its character boundaries, sorted; values that could not be
    /// indexed find the whole text.
    pub fn found_in(&self, text: &str) -> Vec<(usize, usize)> {
        let mut cuts = Vec::new();
        match &self.0 {
            Vault::Empty => {}
            Vault::Unusable => cuts.push(Cut { start: 0, end: text.len(), with: With::Masked }),
            vault @ Vault::Values { .. } => vault.cuts(text, &readings(text.as_bytes()), false, With::Masked, &mut cuts),
        }
        let mut found: Vec<(usize, usize)> =
            cuts.iter().map(|c| (floor_boundary(text, c.start), ceil_boundary(text, c.end))).collect();
        found.sort_unstable();
        found
    }
}

/// A text as it reads once one level of its escapes is read.
struct View {
    bytes: Vec<u8>,
    /// Where what each byte was read from starts and ends in the original text.
    spans: Vec<(usize, usize)>,
}

/// What starts at a byte that can start an escape.
enum Escape {
    /// No escape: the byte is kept as it is.
    Not,
    /// An escape `len` bytes long, that reads as the first `n` of `reads`.
    Reads { len: usize, reads: [u8; 4], n: usize },
    /// An escape the text was cut inside of.
    Cut,
}

impl Escape {
    fn byte(len: usize, b: u8) -> Escape {
        Escape::Reads { len, reads: [b, 0, 0, 0], n: 1 }
    }

    fn char(len: usize, code: u32) -> Escape {
        match char::from_u32(code) {
            Some(c) => {
                let mut reads = [0; 4];
                let n = c.encode_utf8(&mut reads).len();
                Escape::Reads { len, reads, n }
            }
            None => Escape::Not,
        }
    }
}

enum Hex {
    Value(u32),
    /// The text ends before the digits do, with digits up to its end.
    Short,
    Not,
}

/// The value of the `n` hex digits at `from` in `s`, in either case.
fn hex_at(s: &[u8], from: usize, n: usize) -> Hex {
    let digits = s.get(from..).unwrap_or(&[]);
    let have = digits.iter().take(n).take_while(|b| b.is_ascii_hexdigit()).count();
    if have == n {
        Hex::Value(digits[..n].iter().fold(0, |value, &d| value * 16 + (d as char).to_digit(16).unwrap_or(0)))
    } else if have == digits.len() {
        Hex::Short
    } else {
        Hex::Not
    }
}

/// The escape at `i`, where a `\`, a `%` or a `&` is: JSON's (`\"`, `\\`,
/// `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, and a `\u` with four hex digits, a
/// surrogate pair read as one character) and `\'`, a URL's `%` with two hex
/// digits, or an entity of XML or HTML.
fn escape_at(bytes: &[u8], i: usize) -> Escape {
    let rest = &bytes[i + 1..];
    match bytes[i] {
        b'\\' => match rest.first() {
            None => Escape::Cut,
            // and \' as JavaScript, Python and PHP write it
            Some(&b @ (b'"' | b'\\' | b'/' | b'\'')) => Escape::byte(2, b),
            Some(b'b') => Escape::byte(2, 8),
            Some(b'f') => Escape::byte(2, 12),
            Some(b'n') => Escape::byte(2, b'\n'),
            Some(b'r') => Escape::byte(2, b'\r'),
            Some(b't') => Escape::byte(2, b'\t'),
            Some(b'u') => match hex_at(rest, 1, 4) {
                Hex::Short => Escape::Cut,
                Hex::Not => Escape::Not,
                Hex::Value(high @ 0xD800..=0xDBFF) => {
                    // the low half of the pair must follow
                    let low = &rest[5..];
                    match (low.first(), low.get(1), hex_at(low, 2, 4)) {
                        (None, ..) | (Some(b'\\'), None, _) | (Some(b'\\'), Some(b'u'), Hex::Short) => Escape::Cut,
                        (Some(b'\\'), Some(b'u'), Hex::Value(low @ 0xDC00..=0xDFFF)) => {
                            Escape::char(12, 0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))
                        }
                        _ => Escape::Not,
                    }
                }
                // a lone low half is no character: kept as it is
                Hex::Value(code) => Escape::char(6, code),
            },
            Some(_) => Escape::Not,
        },
        b'%' => match hex_at(rest, 0, 2) {
            Hex::Value(b) => Escape::byte(3, b as u8),
            Hex::Short => Escape::Cut,
            Hex::Not => Escape::Not,
        },
        b'&' => entity(rest),
        _ => Escape::Not,
    }
}

/// The entities `entity` reads by name: those XML defines, and those HTML5
/// names for a sign of ASCII (`&sol;`, `&plus;`, as PHP's `htmlentities`
/// writes them). In byte order, since they are searched in halves: a form or
/// a page has an `&` every few bytes.
const ENTITIES: [(&[u8], u8); 45] = [
    (b"AMP", b'&'),
    (b"DiacriticalGrave", b'`'),
    (b"GT", b'>'),
    (b"Hat", b'^'),
    (b"LT", b'<'),
    (b"NewLine", b'\n'),
    (b"QUOT", b'"'),
    (b"Tab", b'\t'),
    (b"UnderBar", b'_'),
    (b"VerticalLine", b'|'),
    (b"amp", b'&'),
    (b"apos", b'\''),
    (b"ast", b'*'),
    (b"bsol", b'\\'),
    (b"colon", b':'),
    (b"comma", b','),
    (b"commat", b'@'),
    (b"dollar", b'$'),
    (b"equals", b'='),
    (b"excl", b'!'),
    (b"grave", b'`'),
    (b"gt", b'>'),
    (b"lbrace", b'{'),
    (b"lbrack", b'['),
    (b"lcub", b'{'),
    (b"lowbar", b'_'),
    (b"lpar", b'('),
    (b"lsqb", b'['),
    (b"lt", b'<'),
    (b"midast", b'*'),
    (b"num", b'#'),
    (b"percnt", b'%'),
    (b"period", b'.'),
    (b"plus", b'+'),
    (b"quest", b'?'),
    (b"quot", b'"'),
    (b"rbrace", b'}'),
    (b"rbrack", b']'),
    (b"rcub", b'}'),
    (b"rpar", b')'),
    (b"rsqb", b']'),
    (b"semi", b';'),
    (b"sol", b'/'),
    (b"verbar", b'|'),
    (b"vert", b'|'),
];

/// The longest name of [`ENTITIES`].
const ENTITY_MOST: usize = 16;

/// An entity of XML or HTML, from right after its `&`: one of [`ENTITIES`],
/// or a character's number.
fn entity(rest: &[u8]) -> Escape {
    let len = rest.iter().take(ENTITY_MOST + 1).take_while(|b| b.is_ascii_alphabetic()).count();
    match rest.get(len) {
        Some(b';') if len > 0 => {
            let name = &rest[..len];
            return match ENTITIES.binary_search_by(|(entity, _)| entity.cmp(&name)) {
                Ok(i) => Escape::byte(len + 2, ENTITIES[i].1),
                Err(_) => Escape::Not,
            };
        }
        // the text ends in what may be one
        None if ENTITIES.iter().any(|(entity, _)| entity.starts_with(rest)) => return Escape::Cut,
        _ => {}
    }
    if rest.first() != Some(&b'#') {
        return Escape::Not;
    }
    let (radix, from) = match rest.get(1) {
        Some(b'x' | b'X') => (16, 2),
        _ => (10, 1),
    };
    let digits = &rest[from..];
    let count = digits.iter().take_while(|b| (**b as char).is_digit(radix)).count();
    match digits.get(count) {
        None => Escape::Cut,
        Some(b';') if (1..=7).contains(&count) => {
            let code = digits[..count].iter().fold(0, |value, &d| value * radix + (d as char).to_digit(radix).unwrap_or(0));
            Escape::char(1 + from + count + 1, code)
        }
        Some(_) => Escape::Not,
    }
}

/// `bytes` with one level of escapes read, the bytes around them kept, and an
/// escape the text was cut inside of left out. `spans` places `bytes` in the
/// original text: none for the text itself. None when there is nothing to read.
fn read_escapes(bytes: &[u8], spans: Option<&[(usize, usize)]>, whole: bool, percent: bool) -> Option<View> {
    let escape = |i: usize| match bytes[i] {
        b'%' if !percent => Escape::Not,
        b'\\' | b'%' | b'&' => match escape_at(bytes, i) {
            Escape::Cut if whole => Escape::Not,
            escape => escape,
        },
        _ => Escape::Not,
    };
    let first = (0..bytes.len()).find(|&i| !matches!(escape(i), Escape::Not))?;
    let place = |from: usize, to: usize| match spans {
        None => (from, to),
        Some(s) => (s[from].0, s[to - 1].1),
    };
    let mut view = View { bytes: Vec::with_capacity(bytes.len()), spans: Vec::with_capacity(bytes.len()) };
    view.bytes.extend_from_slice(&bytes[..first]);
    view.spans.extend((0..first).map(|i| place(i, i + 1)));
    let mut i = first;
    while i < bytes.len() {
        match escape(i) {
            Escape::Not => {
                view.bytes.push(bytes[i]);
                view.spans.push(place(i, i + 1));
                i += 1;
            }
            Escape::Reads { len, reads, n } => {
                let span = place(i, i + len);
                view.bytes.extend_from_slice(&reads[..n]);
                view.spans.extend(std::iter::repeat_n(span, n));
                i += len;
            }
            Escape::Cut => break,
        }
    }
    Some(view)
}

/// A reading's bytes as a text of the same length: a byte that is no part of
/// a character reads as `?`, so the places in it stay the reading's.
fn same_length_text(mut bytes: Vec<u8>) -> String {
    let mut from = 0;
    while let Err(e) = std::str::from_utf8(&bytes[from..]) {
        let bad = from + e.valid_up_to();
        let n = e.error_len().unwrap_or(bytes.len() - bad);
        bytes[bad..bad + n].fill(b'?');
        from = bad + n;
    }
    String::from_utf8(bytes).unwrap_or_default()
}

/// How a text reads once its escapes are read, one level after the other,
/// down to `NEST_MAX`: JSON escaped in a string of JSON, a URL percent-encoded
/// in a query. The text itself is not among them.
fn readings(text: &[u8]) -> Vec<View> {
    readings_of(text, false)
}

/// The same for a `whole` text, which nothing cut: an escape that its end
/// leaves open is kept as it is.
fn readings_of(text: &[u8], whole: bool) -> Vec<View> {
    let mut views: Vec<View> = Vec::new();
    while views.len() < usize::from(NEST_MAX) {
        let next = match views.last() {
            None => read_escapes(text, None, whole, true),
            Some(view) => read_escapes(&view.bytes, Some(&view.spans), whole, true),
        };
        let Some(next) = next else { break };
        views.push(next);
    }
    // A `%` and one hex digit right before a value that begins with another
    // read as one byte, and the value loses its first: where other escapes
    // are too, they are also read alone.
    if percent_and_other(text) {
        views.extend(read_escapes(text, None, whole, false));
    }
    views
}

/// Does `text` hold a `%XX`, and an escape of another kind?
fn percent_and_other(text: &[u8]) -> bool {
    let reads = |kind: u8| {
        text.iter().enumerate().any(|(i, &b)| b == kind && matches!(escape_at(text, i), Escape::Reads { .. }))
    };
    reads(b'%') && (reads(b'\\') || reads(b'&'))
}

/// A form key as it reads, its `%XX` decoded.
fn percent_decoded(key: &str) -> Cow<'_, str> {
    if !key.contains('%') {
        return Cow::Borrowed(key);
    }
    let hex = |b: Option<&u8>| b.and_then(|&b| (b as char).to_digit(16));
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match (bytes[i], hex(bytes.get(i + 1)), hex(bytes.get(i + 2))) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (b, _, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    Cow::Owned(String::from_utf8_lossy(&out).into_owned())
}

/// A JSON key as it reads, its escapes decoded.
fn unescaped(key: &str) -> Cow<'_, str> {
    if !key.contains('\\') {
        return Cow::Borrowed(key);
    }
    serde_json::from_str::<String>(&format!("\"{key}\"")).map_or(Cow::Borrowed(key), Cow::Owned)
}

/// Where a text is cut, and what goes in its place.
#[derive(Clone, Copy)]
struct Cut {
    start: usize,
    end: usize,
    with: With,
}

#[derive(Clone, Copy, PartialEq)]
enum With {
    /// A value handed out.
    Secret,
    /// A credential's value.
    Masked,
    /// A credential's value that was a quoted string: masked inside the same
    /// quote, with as many backslashes before each as it had.
    Quoted(usize, u8),
}

/// `text` with each cut replaced, overlapping cuts as one: masked when a
/// credential's value is among them, taken out otherwise.
fn apply(text: &str, mut cuts: Vec<Cut>) -> String {
    for c in &mut cuts {
        c.start = floor_boundary(text, c.start);
        c.end = ceil_boundary(text, c.end);
    }
    cuts.sort_unstable_by_key(|c| (c.start, Reverse(c.end)));
    let mut out = String::with_capacity(text.len());
    let (mut from, mut i) = (0, 0);
    while i < cuts.len() {
        let (first, from_here) = (cuts[i], i);
        let mut end = first.end;
        i += 1;
        while i < cuts.len() && cuts[i].start < end {
            end = end.max(cuts[i].end);
            i += 1;
        }
        let group = &cuts[from_here..i];
        out.push_str(&text[from..first.start]);
        let quoted = group.iter().find_map(|c| match c.with {
            With::Quoted(slashes, quote) if c.start == first.start && c.end == end => Some((slashes, quote)),
            _ => None,
        });
        match quoted {
            Some((slashes, quote)) => {
                let mark = |out: &mut String| {
                    out.extend(std::iter::repeat_n('\\', slashes));
                    out.push(quote as char);
                };
                mark(&mut out);
                out.push_str(MASKED);
                mark(&mut out);
            }
            None if group.iter().any(|c| c.with != With::Secret) => out.push_str(MASKED),
            None => out.push_str(TAKEN_OUT),
        }
        from = end;
    }
    out.push_str(&text[from..]);
    out
}

impl Scrub {
    fn new() -> Scrub {
        Scrub {
            keys: regex::RegexBuilder::new(crate::secrets::SECRET_KEY_PATTERN)
                .case_insensitive(true)
                .build()
                .expect("SECRET_KEY_PATTERN is a valid pattern"),
            pairs: regex::Regex::new(PAIRS).expect("PAIRS is a valid pattern"),
            names: true,
            vault: Arc::new(Vault::Empty),
            generation: None,
            public: None,
            declared_at: None,
            heads: OnceLock::new(),
        }
    }

    /// Learn the values the stores handed out since the last call. Called
    /// after the queue is drained: a value handed out before a hop ended is
    /// known before its record is written.
    fn refresh(&mut self) {
        let generation = crate::secrets::handed_out_generation();
        if self.generation != Some(generation) {
            self.generation = Some(generation);
            self.vault = Arc::new(Vault::of(&crate::secrets::handed_out()));
        }
        if crate::public::on() && self.declared_at.is_none_or(|at| at.elapsed() >= DECLARED_EVERY) {
            self.declared_at = Some(Instant::now());
            self.public = Some(Declared::of(DECLARED_FROM.get().map(|from| from()).unwrap_or_default()));
        }
    }

    fn hides(&self, key: &str) -> bool {
        self.names && self.keys.is_match(&crate::secrets::key_as_read(key))
    }

    /// Does the value of a pair's name, `"Authorization"` in
    /// `{"name":"Authorization","value":"Bearer …"}`, name a credential? Only
    /// a name shaped like a key counts: one word, no space, as a header or an
    /// environment variable is, so a product called "Secret Santa" keeps its
    /// price.
    fn names_credential(&self, name: &str) -> bool {
        key_shaped(name) && self.hides(name)
    }

    /// Is `name`, under a key `headers`, a header's that carries a credential:
    /// `Set-Cookie`, `X-Session-Id`?
    fn names_header(&self, name: &str) -> bool {
        self.names && key_shaped(name) && crate::secrets::header_carries_credential(name)
    }

    /// Does a JSON text hold, as it is, a value handed out that is a JSON
    /// document itself? Read as JSON, the text would give it in pieces, none of
    /// them a value handed out: it is scrubbed as a text instead.
    fn spans_json(&self, json: &[u8]) -> bool {
        let Vault::Values { finder, patterns, documents: true, .. } = &*self.vault else { return false };
        finder
            .try_find_overlapping_iter(json)
            .map_or(true, |mut found| found.any(|m| patterns[m.pattern().as_usize()].document))
    }

    /// Whether `text`, the JSON these masks wrote before they knew all
    /// their values, may hold one they mask now: as it is or as older masks
    /// left it (`learn_older_forms`), the start of one, which a cut text
    /// loses, behind an escape a reading reads, in base64 under a key that
    /// says so, or as a float a value reads as. Masked again, a text that
    /// may not would come out as it is.
    fn may_hold(&self, text: &str) -> bool {
        let Vault::Values { patterns, numbers, .. } = &*self.vault else {
            return matches!(*self.vault, Vault::Unusable);
        };
        // a value starts as it does, or, in a string, as JSON writes it; a
        // form older masks left of one (`learn_older_forms`) is found by what
        // follows what they wrote first, which any masked text may hold
        let heads = self.heads.get_or_init(|| {
            let heads = patterns.iter().flat_map(|p| {
                let mut after = &p.bytes[..];
                while let Some(rest) = after.strip_prefix(MASKED.as_bytes()).or_else(|| after.strip_prefix(TAKEN_OUT.as_bytes())) {
                    after = rest;
                }
                let v = if after.is_empty() { &p.bytes[..] } else { after };
                let written = serde_json::to_string(&String::from_utf8_lossy(v)).unwrap_or_default();
                let written = written.get(1..written.len().saturating_sub(1)).unwrap_or_default();
                [v, written.as_bytes()].map(|v| v[..v.len().min(PREFIX_MIN)].to_vec())
            });
            AhoCorasick::new(heads).ok()
        });
        heads.as_ref().is_none_or(|heads| heads.is_match(text))
            || may_hide().is_match(text)
            || (!numbers.is_empty() && floats_in(text).any(|f| numbers.contains(&f.to_bits())))
    }

    /// Each value as older masks may have left it, in a text masked before
    /// it was handed out, joins the values: with the values it holds taken
    /// out, each set of them, or all of them when it holds more than
    /// `OLDER_HELD_MAX`, and its credential pairs masked or not; and as a
    /// rule on names leaves it after a credential's key, where it masks it
    /// in part (`forms_around`), with the values it holds taken out or not.
    /// A text masked again finds the value so, and takes it out whole:
    /// masked, as a first mask shows a value with a credential's in it, when
    /// a rule masked it or its credential pairs. A form that shows less of
    /// the value than `PREFIX_MIN` bytes is not learned (`shows_enough`).
    fn learn_older_forms(&mut self) {
        let Vault::Values { finder, patterns, .. } = &*self.vault else { return };
        let (mut values, mut forms, mut masked) = (Vec::new(), Vec::new(), HashSet::new());
        for (i, pattern) in patterns.iter().enumerate().take_while(|&(i, p)| p.of == i) {
            let Ok(value) = std::str::from_utf8(&pattern.bytes) else { continue };
            values.push(value.to_string());
            let views = readings(value.as_bytes());
            let read = std::iter::once((value.as_bytes(), None)).chain(views.iter().map(|v| (&v.bytes[..], Some(&v.spans[..]))));
            let mut inner: Vec<(usize, u8, Cut)> = Vec::new();
            for (bytes, spans) in read {
                for m in finder.try_find_overlapping_iter(bytes).into_iter().flatten() {
                    let found = m.pattern().as_usize();
                    let held = &patterns[found];
                    if held.of == i {
                        continue;
                    }
                    let place = if held.plain { place_in(bytes, m.start(), m.end()) } else { 0 };
                    let how = u8::from(spans.is_some()) * READ | u8::from(held.of != found) * LEARNED;
                    let (start, end) = in_text(spans, m.start(), m.end());
                    inner.push((held.of, place | how, Cut { start, end, with: With::Secret }));
                }
            }
            let mut held: Vec<usize> = inner.iter().map(|&(held, ..)| held).collect();
            held.sort_unstable();
            held.dedup();
            // the values of a set, held in one of these ways
            let taken = |set: &[usize], places: u8| -> Vec<Cut> {
                inner.iter().filter(|(v, place, _)| set.contains(v) && place & !places == 0).map(|&(.., cut)| cut).collect()
            };
            // masks that took the same of it left it the same
            let mut ways: Vec<u8> = inner.iter().map(|&(_, place, _)| place).collect();
            ways.sort_unstable();
            ways.dedup();
            let mut left = HashSet::new();
            let places: Vec<u8> = TAKEN
                .into_iter()
                .filter(|places| left.insert(ways.iter().map(|way| way & !places == 0).collect::<Vec<bool>>()))
                .collect();
            let mut around = self.forms_around(value, &[]);
            if !inner.is_empty() {
                for &places in &places {
                    around.extend(self.forms_around(value, &taken(&held, places)));
                }
            }
            for form in around {
                masked.insert(form.clone());
                forms.push(form);
            }
            let mut pairs = Vec::new();
            self.pair_cuts(value, false, &|_| false, &mut pairs);
            if inner.is_empty() && pairs.is_empty() {
                continue;
            }
            let sets: Vec<Vec<usize>> = if held.len() <= OLDER_HELD_MAX {
                (0..1usize << held.len())
                    .map(|bits| held.iter().enumerate().filter(|&(j, _)| bits >> j & 1 == 1).map(|(_, &p)| p).collect())
                    .collect()
            } else {
                vec![held]
            };
            for (set, &places) in sets.iter().flat_map(|set| places.iter().map(move |places| (set, places))) {
                let taken = taken(set, places);
                if !taken.is_empty() {
                    forms.push(apply(value, taken.clone()));
                }
                if !pairs.is_empty() {
                    let form = apply(value, [taken, pairs.clone()].concat());
                    masked.insert(form.clone());
                    forms.push(form);
                }
            }
        }
        forms.retain(|form| shows_enough(form.as_bytes()));
        if !forms.is_empty() {
            values.extend(forms);
            self.vault = Arc::new(Vault::with_masked(&values, &masked));
        }
    }

    /// What the rules on names leave of `value` in each place `AROUND` gives
    /// one, the values it holds at `taken` taken out: each that masks it in
    /// part, and leaves the rest of it shown. A place where the value holds
    /// none of the bytes that end one is not read.
    fn forms_around(&self, value: &str, taken: &[Cut]) -> Vec<String> {
        let mut forms: Vec<String> = Vec::new();
        for (before, after, ends) in AROUND {
            if !value.bytes().any(|b| ends.contains(&b)) {
                continue;
            }
            let text = [before, value, after].concat();
            let mut cuts = Vec::new();
            self.pair_cuts(&text, false, &|_| false, &mut cuts);
            if cuts.is_empty() {
                continue;
            }
            let at = before.len();
            cuts.extend(taken.iter().map(|c| Cut { start: c.start + at, end: c.end + at, with: c.with }));
            let shown = apply(&text, cuts);
            let Some(form) = shown.strip_prefix(before).and_then(|s| s.strip_suffix(after)) else { continue };
            if form != MASKED && form != value && !forms.iter().any(|f| f == form) {
                forms.push(form.to_string());
            }
        }
        forms
    }

    /// Does a number of JSON, as it is written, hold a value handed out? A
    /// plain one stands alone in it: it is the number, whatever its sign.
    fn holds_secret(&self, number: &str) -> bool {
        match &*self.vault {
            Vault::Empty => false,
            Vault::Unusable => true,
            Vault::Values { finder, .. } => {
                let mut cuts = Vec::new();
                if finder.is_match(number) {
                    self.vault_cuts(number, &[], false, &mut cuts);
                }
                !cuts.is_empty()
            }
        }
    }

    /// Where the values handed out are in `text`, as it is and as it reads
    /// once its escapes are read, overlapping ones included; in a `key`, none
    /// that is plain. Values nested in one another (aaaa, aaaaa, ...) over a
    /// run of the same byte would match at every position many times: past
    /// four matches a byte, the whole text goes, which is about what they
    /// cover anyway.
    fn vault_cuts(&self, text: &str, views: &[View], key: bool, cuts: &mut Vec<Cut>) {
        self.vault.cuts(text, views, key, With::Secret, cuts);
    }

    /// Where `bytes`, from `from` on, end in the start of a value handed out,
    /// `PREFIX_MIN` bytes of it or more: the first place one starts, so that
    /// the longest start goes. A plain value starts where a word or a number
    /// does (`begins_alone`), and nowhere in a `key`. The first word of a
    /// value is no start of it: letters alone (`is_word`) that begin alone,
    /// where the value goes on with neither a letter nor a digit (`write` of
    /// `write-…`, `Bearer` of `Bearer …`), stay, since any text may end so.
    /// Not when the text goes on `past` these bytes with an escape that was
    /// cut: that is more of the value than its word.
    fn start_at_end(&self, bytes: &[u8], from: usize, key: bool, past: bool) -> Option<usize> {
        let Vault::Values { patterns, starts, longest, .. } = &*self.vault else { return None };
        (from.max(bytes.len().saturating_sub(longest.saturating_sub(1)))..bytes.len()).find(|&i| {
            #[cfg(test)]
            PLACES_READ.with(|n| n.set(n.get() + 1));
            let Some(ids) = bytes.get(i..i + PREFIX_MIN).and_then(|head| starts.get(head)) else { return false };
            let tail = &bytes[i..];
            let word = !past && is_word(tail) && begins_alone(bytes, i);
            let goes_on = |next: u8| next.is_ascii_alphanumeric() || !next.is_ascii();
            ids.iter().map(|&id| &patterns[id]).any(|p| {
                p.bytes.len() > tail.len()
                    && p.bytes.starts_with(tail)
                    && (!word || goes_on(p.bytes[tail.len()]))
                    && (!p.plain || !key && begins_alone(bytes, i))
            })
        })
    }

    /// Where a text was cut inside it, at each `CUT_MARK`: the start of a
    /// value handed out that ends right before one, `PREFIX_MIN` bytes of it
    /// or more, as it is or once its escapes are read, goes, as it goes at the
    /// end of a cut text (`vault_start_at_end`). So does an escape the cut
    /// stopped inside of, and a character it cut in two. What lies between
    /// two marks is read once, unless a value holds a mark itself.
    fn mark_cuts(&self, text: &str, views: &[View], key: bool, cuts: &mut Vec<Cut>) {
        let Vault::Values { holds_mark, .. } = &*self.vault else { return };
        static MARKS: OnceLock<AhoCorasick> = OnceLock::new();
        let marks = MARKS.get_or_init(|| AhoCorasick::new([CUT_MARK]).expect("one mark is a valid pattern"));
        // a character cut in two, as a lossy reading writes it
        const CUT_CHAR: [u8; 3] = [0xEF, 0xBF, 0xBD];
        let read = std::iter::once((text.as_bytes(), None)).chain(views.iter().map(|v| (&v.bytes[..], Some(&v.spans[..]))));
        for (bytes, spans) in read {
            let mut after = 0;
            for found in marks.find_iter(bytes) {
                let mark = found.start();
                let from = if *holds_mark { 0 } else { after };
                after = found.end();
                let mut end = mark;
                while end >= from + CUT_CHAR.len() && bytes[end - CUT_CHAR.len()..end] == CUT_CHAR {
                    end -= CUT_CHAR.len();
                }
                let before = &bytes[..end];
                let escape = (end.saturating_sub(CUT_ESCAPE_MOST).max(from)..end)
                    .find(|&i| matches!(bytes[i], b'\\' | b'%' | b'&') && matches!(escape_at(before, i), Escape::Cut));
                let start = [Some(end), escape]
                    .into_iter()
                    .flatten()
                    .filter_map(|at| self.start_at_end(&bytes[..at], from, key, at < end))
                    .min();
                if let Some(start) = start {
                    let place = |i: usize| spans.map_or(i, |s: &[(usize, usize)]| s[i].0);
                    cuts.push(Cut { start: place(start), end: place(mark), with: With::Secret });
                }
            }
        }
    }

    /// Where a text that ends in the start of a value handed out, `PREFIX_MIN`
    /// bytes of it or more, as it is or once its escapes are read, is to end;
    /// the text's length when it does not. A value found whole loses no part
    /// of itself to that cut: one that ends the text and holds the start stays,
    /// to be taken out as a value, and one that stands over the start goes
    /// whole with it. In a text read as JSON it always goes with the cut: the
    /// strings of the JSON may split it, and no part would be found.
    fn vault_start_at_end(&self, text: &str) -> usize {
        self.vault_start_before(text, false)
    }

    /// The same for a text that goes on `past` its end with an escape that was
    /// cut (`start_at_end`).
    fn vault_start_before(&self, text: &str, past: bool) -> usize {
        if !matches!(*self.vault, Vault::Values { .. }) {
            return text.len();
        }
        let start_in = |bytes: &[u8], past| self.start_at_end(bytes, 0, false, past);
        // a cut inside a character left U+FFFD: what is before it may start a value
        let probe = text.trim_end_matches('\u{FFFD}');
        let mut at = start_in(probe.as_bytes(), past).unwrap_or(text.len());
        let views = readings(probe.as_bytes());
        for view in &views {
            // a reading stops at an escape the end of the text leaves open
            let short = view.spans.last().is_some_and(|span| span.1 < probe.len());
            if let Some(i) = start_in(&view.bytes, past || short) {
                at = at.min(view.spans[i].0);
            }
        }
        // no start: the values are not looked for
        if at >= probe.len() {
            return floor_boundary(text, at);
        }
        let mut whole = Vec::new();
        self.vault_cuts(probe, &views, false, &mut whole);
        if !opens_json(text) && whole.iter().any(|c| c.start <= at && c.end == probe.len()) {
            return text.len();
        }
        // from the last to the first: each one that stands over `at` moves it back
        whole.sort_unstable_by_key(|c| Reverse(c.start));
        for c in &whole {
            if c.start < at && at < c.end {
                at = c.start;
            }
        }
        floor_boundary(text, at)
    }

    /// Where the values of the credential-named keys `text` gives are, and
    /// what replaces each. After a key, the search goes on into its value: a
    /// URL's query, a header line, an XML tag's attributes, and inside a
    /// value already found, since where a header's value ends is a guess and
    /// may run into the next credential's. Overlapping cuts are made as one.
    /// A `cut` text may stop inside a value. `is_mark` says whether the bare
    /// `<secret>` that starts at a byte of `text` is the masks' own mark: it
    /// is text then, and what follows it is no value of its.
    fn pair_cuts(&self, text: &str, cut: bool, is_mark: &dyn Fn(usize) -> bool, cuts: &mut Vec<Cut>) {
        let bytes = text.as_bytes();
        // a text these masks wrote has its pairs masked: the rules on names
        // do not move, and with the names off only a URL's user info is cut
        if !self.names || !bytes.iter().any(|b| matches!(b, b':' | b'=' | b'<')) {
            return;
        }
        #[cfg(test)]
        PAIR_PASSES.with(|n| n.set(n.get() + 1));
        let (mut at, mut found_so_far) = (0, 0);
        while at < bytes.len() {
            let Some(caps) = self.pairs.captures_at(text, at) else { break };
            let whole = caps.get(0).expect("group 0 is the match");
            let (form, key) = [
                ("url", Form::Url),
                ("json", Form::Json),
                ("sq", Form::Single),
                ("vd", Form::VarDump),
                ("flag", Form::Flag),
                ("eq", Form::Eq),
                ("colon", Form::Colon),
                ("xml", Form::Xml),
            ]
            .into_iter()
            .find_map(|(name, form)| caps.name(name).map(|m| (form, m)))
            .expect("one alternative matched");
            // a shadow run's placeholder reads as a `secret:` pair: it names a
            // reference and holds no value. An element is still read as one.
            if form == Form::Colon {
                if let Some(end) = key.start().checked_sub(1).and_then(|o| placeholder_end(bytes, o)) {
                    at = end;
                    continue;
                }
            }
            let value = whole.end();
            let found = match form {
                Form::Url => userinfo(bytes, value).map(|(start, end)| Cut { start, end, with: With::Masked }),
                Form::Json => {
                    let open = caps.name("jq").map_or(0, |m| m.len());
                    let close = caps.name("jq2").map_or(0, |m| m.len());
                    // as many backslashes on each side, as many as escaping gives
                    let level = (open == close && (open + 1).is_power_of_two()).then(|| (open + 1).trailing_zeros());
                    level
                        .filter(|_| self.hides(&unescaped(key.as_str())))
                        .map(|level| Cut { start: value, end: json_end(bytes, value, level), with: With::Quoted(open, b'"') })
                        .filter(|c| &bytes[c.start..c.end] != b"null")
                }
                Form::Single => self.hides(key.as_str()).then(|| {
                    let with = match bytes.get(value) {
                        Some(&quote @ (b'"' | b'\'')) => With::Quoted(0, quote),
                        _ => With::Masked,
                    };
                    let end = var_dump_end(bytes, value).unwrap_or_else(|| loose_end(bytes, value));
                    Cut { start: value, end, with }
                }),
                Form::VarDump => self.hides(key.as_str()).then(|| Cut {
                    start: value,
                    end: var_dump_end(bytes, value).unwrap_or_else(|| loose_end(bytes, value)),
                    with: With::Masked,
                }),
                Form::Flag => self.hides(key.as_str()).then(|| {
                    let end = match bytes.get(value) {
                        Some(b'"' | b'\'') => quoted_end(bytes, value),
                        _ => value + bytes[value..].iter().take_while(|b| !b.is_ascii_whitespace()).count(),
                    };
                    Cut { start: value, end, with: With::Masked }
                }),
                Form::Eq => self
                    .hides(&percent_decoded(key.as_str()))
                    .then(|| Cut { start: value, end: eq_end(bytes, value), with: With::Masked }),
                Form::Colon => self
                    .hides(key.as_str())
                    .then(|| colon_value(bytes, value))
                    .flatten()
                    .map(|(start, end)| Cut { start, end, with: With::Masked }),
                Form::Xml => {
                    let empty = text[..value].ends_with("/>");
                    let mark = whole.as_str() == TAKEN_OUT && is_mark(whole.start());
                    (!empty && !mark && self.hides(key.as_str())).then(|| {
                        let name = &text[caps.name("xp").map_or(key.start(), |p| p.start())..key.end()];
                        Cut { start: value, end: xml_end(text, value, name, cut), with: With::Masked }
                    })
                }
            };
            if let Some(c) = found {
                // where each value ends is read from its start, empty or not:
                // so many would cost the square of the text
                found_so_far += 1;
                if found_so_far > CREDENTIALS_MAX {
                    // the rest of the text, when there is any: a value that
                    // starts where the text ends has nothing to mask
                    if c.start < bytes.len() {
                        cuts.push(Cut { start: c.start, end: bytes.len(), with: With::Masked });
                    }
                    return;
                }
                if c.end > c.start {
                    cuts.push(c);
                }
            }
            at = key.end().max(whole.start() + 1);
        }
    }

    /// `text` scrubbed: the values handed out taken out, the values of the
    /// credential-named keys it gives masked. A `cut` text is the start of a
    /// longer one: when it ends in the start of a value handed out, that goes,
    /// as it goes where a text says it was cut inside (`mark_cuts`). A text
    /// masked again (`Shown::again`) is read again while a pass changes it,
    /// `AGAIN_PASSES` times at most: a value a pass takes out may leave a
    /// value that holds it as older masks left it.
    fn scrubbed<'t>(&self, text: &'t str, cut: bool) -> Cow<'t, str> {
        self.scrubbed_as(text, cut, false)
    }

    /// The same, for a text or for the `key` of an object, where no plain
    /// value is looked for.
    fn scrubbed_as<'t>(&self, text: &'t str, cut: bool, key: bool) -> Cow<'t, str> {
        let mut shown = self.scrubbed_once(text, cut, key);
        if !self.names {
            for _ in 1..AGAIN_PASSES {
                let next = match self.scrubbed_once(&shown, false, key) {
                    Cow::Owned(next) if next != *shown => next,
                    _ => break,
                };
                shown = Cow::Owned(next);
            }
        }
        shown
    }

    /// One pass of `scrubbed_as`.
    fn scrubbed_once<'t>(&self, text: &'t str, cut: bool, key: bool) -> Cow<'t, str> {
        let text = if cut { &text[..self.vault_start_at_end(text)] } else { text };
        let views = readings(text.as_bytes());
        let mut cuts = Vec::new();
        self.vault_cuts(text, &views, key, &mut cuts);
        self.mark_cuts(text, &views, key, &mut cuts);
        let is_mark = mark_reader(text, cut, &views);
        self.pair_cuts(text, cut, &is_mark, &mut cuts);
        // a key escaped (an entity, %XX, a JSON string) is a key all the same:
        // what a reading masks covers the escapes it was read from
        for view in &views {
            let read = same_length_text(view.bytes.clone());
            let mut found = Vec::new();
            let in_text = |i: usize| view.spans.get(i).is_some_and(|&(at, _)| is_mark(at));
            self.pair_cuts(&read, cut, &in_text, &mut found);
            for c in found {
                // a cut of the reading covers the bytes it was read from; one
                // that starts where the reading ends covers none
                let Some(&(start, _)) = view.spans.get(c.start) else { continue };
                let end = match c.end.checked_sub(1).and_then(|last| view.spans.get(last)) {
                    Some(&(_, end)) if c.end < view.spans.len() => end,
                    _ => text.len(),
                };
                cuts.push(Cut { start, end, with: With::Masked });
            }
        }
        if cuts.is_empty() {
            Cow::Borrowed(text)
        } else {
            Cow::Owned(apply(text, cuts))
        }
    }

    /// A text as a JSON string, at most `max` bytes once scrubbed: masked
    /// whole when it reads as no text (`reads_as_text`), as UTF-16 does,
    /// whose NULs keep every mask from reading it.
    fn write_text(&self, out: &mut String, text: &str, cut: bool, max: usize) {
        if !reads_as_text(text.as_bytes(), cut) {
            return json_string(out, MASKED);
        }
        self.write_text_in(out, text, cut, max, 0);
    }

    /// The same, for a text `nest` JSON documents deep: one that is JSON
    /// itself is read and scrubbed as JSON, until `NEST_MAX`.
    fn write_text_in(&self, out: &mut String, text: &str, cut: bool, max: usize, nest: u8) {
        self.write_text_as(out, text, cut, cut, max, nest);
    }

    /// The same, `drop` saying what becomes of the key, the number or the
    /// literal a JSON text stops in: a text cut here loses it, since it may be
    /// cut short however it reads; one that came cut keeps it, scrubbed as a
    /// text, and so does what the end of its last string holds.
    fn write_text_as(&self, out: &mut String, text: &str, cut: bool, drop: bool, max: usize, nest: u8) {
        if matches!(*self.vault, Vault::Unusable) {
            json_string(out, TAKEN_OUT);
            return;
        }
        let first = text.trim_start().as_bytes().first().copied();
        if nest < NEST_MAX && opens_json(text) && !self.spans_json(text.as_bytes()) {
            let text = if cut { &text[..self.vault_start_at_end(text)] } else { text };
            let whole = made_whole(text, !drop);
            let complete = match &whole {
                Some(w) => w.closers.is_empty() && w.string.is_none() && w.keep == text.len(),
                None => !cut && first == Some(b'"'),
            };
            if complete {
                let mut json = String::with_capacity(text.len() + 16);
                if scrubbed_json(text.as_bytes(), &mut json, self, nest + 1) {
                    json_string(out, &clip(&json, max));
                    return;
                }
            } else if let Some(w) = whole {
                // JSON that stops before its end: read as JSON as far as it
                // goes, so that a pair is masked in it as in the whole. When
                // what it ends on is no value there (`[{…} 12`), it is read
                // again without it.
                let again = || made_whole(text, false).and_then(|w| self.cut_json(text, &w, cut, drop, nest));
                if let Some(json) = self.cut_json(text, &w, cut, drop, nest).or_else(|| if drop { None } else { again() }) {
                    json_string(out, &clip(&json, max));
                    return;
                }
            }
        }
        json_string(out, &clip(&self.scrubbed(text, cut), max));
    }

    /// `text`, JSON that stops before its end, as `made_whole` closes it:
    /// scrubbed as JSON and given back without what closed it. The string it
    /// stops in is read apart, as a text cut short; when it is the name of a
    /// pair, the pair rule reads that name first. Unless `drop`, what the
    /// closing left out follows, scrubbed as a text. None when it does not
    /// read as JSON.
    fn cut_json(&self, text: &str, w: &Whole, cut: bool, drop: bool, nest: u8) -> Option<String> {
        // the string it stops in, as the text has it and as it reads
        let (raw, content) = match w.string {
            Some(start) => {
                let raw = &text[start..w.keep];
                (raw, serde_json::from_str::<String>(&format!("\"{raw}\"")).ok())
            }
            None => ("", None),
        };
        // a pair's name stays in the string, for the pair rule to mask the
        // value before it by (its key read as the JSON reader reads it,
        // escapes and all); any other string is left empty, read apart below
        let names_pair = content.is_some()
            && w.key.is_some_and(|(s, e)| {
                let key = serde_json::from_str::<String>(&format!("\"{}\"", &text[s..e])).unwrap_or_default();
                PAIR_NAMES.iter().any(|n| key.eq_ignore_ascii_case(n))
            });
        let placed = if names_pair { raw } else { "" };
        let head = &text[..w.string.unwrap_or(w.keep)];
        let quote = if w.string.is_some() { "\"" } else { "" };
        let whole = [head, placed, quote, &w.closers].concat();
        let mut json = String::with_capacity(whole.len() + 16);
        if self.spans_json(whole.as_bytes()) || !scrubbed_json(whole.as_bytes(), &mut json, self, nest + 1) {
            return None;
        }
        // what closed it is not shown, unless a mask took it in
        let Some(body) = json.strip_suffix(w.closers.as_str()) else { return Some(json) };
        json.truncate(body.len());
        if w.string.is_some() {
            // the string as it was placed, which no mask took in, is read
            // apart; one a mask took in shows as the mask, in its quotes, and
            // what it stops in goes with it
            let mut held = String::new();
            json_string(&mut held, if names_pair { content.as_deref().unwrap_or_default() } else { "" });
            if !json.ends_with(&held) {
                return Some(json);
            }
            // its opening quote stays, and it stays open
            json.truncate(json.len() - held.len() + 1);
            let base64 = w.key.is_some_and(|(s, e)| names_base64(&text[s..e]));
            match &content {
                Some(content) if base64 && self.hides_in_base64(content, true, nest + 1) => json.push_str(MASKED),
                Some(content) => {
                    // the escape it stops in is no part of `content`
                    let rest = text.as_bytes();
                    let stops = rest.get(w.keep) == Some(&b'\\') && matches!(escape_at(rest, w.keep), Escape::Cut);
                    let content = if stops { &content[..self.vault_start_before(content, true)] } else { content };
                    let mut read = String::with_capacity(content.len() + 16);
                    self.write_text_as(&mut read, content, true, drop, usize::MAX, nest + 1);
                    json.push_str(&read[1..read.len() - 1]);
                }
                // escapes that do not read: kept as they are, scrubbed as a text
                None => json.push_str(&self.scrubbed(raw, true)),
            }
        }
        if !drop {
            json.push_str(&self.scrubbed(&text[w.keep..], cut));
        }
        Some(json)
    }

    /// An error, as text. One past `INPUT_MAX` is cut there. One that ends in
    /// the start of a value handed out loses it: a connector quotes the start
    /// of a downstream's answer in its errors, cut wherever it fell.
    fn write_error(&self, out: &mut String, error: &str) {
        if error.len() > INPUT_MAX {
            let cut = &error[..floor_boundary(error, INPUT_MAX)];
            return self.write_text_in(out, cut, true, TEXT_MAX, 0);
        }
        self.write_text_in(out, &error[..self.vault_start_at_end(error)], false, TEXT_MAX, 0);
    }

    /// A name (an object key, a subject, a unit's name): scrubbed as a
    /// text, never read as JSON, and a plain value stays in it. The word there
    /// says which field, subject or unit it is, and two would become one.
    fn write_name(&self, out: &mut String, name: &str, max: usize) {
        match *self.vault {
            Vault::Unusable => json_string(out, TAKEN_OUT),
            _ => json_string(out, &clip(&self.scrubbed_as(name, false, true), max)),
        }
    }

    /// Whether a value in base64, under a key that says it is one
    /// (`names_base64`), hides what a mask hides: its bytes are read as a
    /// text and masked as a text is. Bytes that read as no text
    /// (`reads_as_text`), EBCDIC, UTF-16 or compressed, are hidden whole: no
    /// mask finds a credential in them, and base64 keeps them exact.
    /// Whitespace, as MIME, PEM or a fold writes it, and padding, as chunks
    /// joined keep it, are read past; a last character alone, where a value
    /// was cut, is left out. A `cut` value, the start of a longer one as a
    /// preview shows it, is read as cut, so that the start of a value handed
    /// out it ends in hides it. A value that does not decode is no base64,
    /// and fewer bytes than a credential's start (`none`, `TODO`) hide
    /// nothing. A data URI (`data:…,`) is read past its head.
    fn hides_in_base64(&self, value: &str, cut: bool, nest: u8) -> bool {
        use base64::engine::{DecodePaddingMode, Engine as _, GeneralPurpose, GeneralPurposeConfig};
        const READ: GeneralPurposeConfig = GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true);
        const STANDARD: GeneralPurpose = GeneralPurpose::new(&base64::alphabet::STANDARD, READ);
        const URL_SAFE: GeneralPurpose = GeneralPurpose::new(&base64::alphabet::URL_SAFE, READ);
        let decoded = |b: &[u8]| STANDARD.decode(b).or_else(|_| URL_SAFE.decode(b)).ok();
        let uri = value.get(..5).is_some_and(|head| head.eq_ignore_ascii_case("data:"));
        let value = if uri { value.split_once(',').map_or(value, |(_, data)| data) } else { value };
        let bare: Vec<u8> = value.bytes().filter(|b| !b.is_ascii_whitespace() && *b != b'=').collect();
        let Some(bytes) = decoded(&bare[..bare.len() - usize::from(bare.len() % 4 == 1)]) else {
            return false;
        };
        if bytes.len() < PREFIX_MIN {
            return false;
        }
        if !reads_as_text(&bytes, cut) {
            return true;
        }
        let text = String::from_utf8_lossy(&bytes);
        if cut && self.vault_start_at_end(&text) < text.len() {
            return true;
        }
        let mut read = String::new();
        self.write_text_in(&mut read, &text, cut, usize::MAX, nest);
        let marks = |s: &str| s.matches(MASKED).count() + s.matches(TAKEN_OUT).count();
        marks(&read) > marks(&text)
    }

    /// A number, unless it holds a value handed out: then TAKEN_OUT, as a string.
    fn write_number(&self, out: &mut String, number: fmt::Arguments) {
        let mark = out.len();
        let _ = out.write_fmt(number);
        if self.holds_secret(&out[mark..]) {
            out.truncate(mark);
            json_string(out, TAKEN_OUT);
        }
    }

    /// A float, which a number too long for an integer is read as: its digits
    /// change on the way, so it is compared as a number too.
    fn write_float(&self, out: &mut String, v: f64) {
        if let Vault::Values { numbers, .. } = &*self.vault {
            if numbers.contains(&v.to_bits()) {
                json_string(out, TAKEN_OUT);
                return;
            }
        }
        match serde_json::Number::from_f64(v) {
            Some(n) => self.write_number(out, format_args!("{n}")),
            None => out.push_str("null"),
        }
    }

    fn write_attr(&self, out: &mut String, value: &Attr) {
        match value {
            Attr::Str(s) => self.write_text(out, s, false, usize::MAX),
            Attr::Static(s) => json_string(out, s),
            // the runtime's own: a file under the root, a content hash
            Attr::Computed(s) => json_string(out, s),
            Attr::Int(i) => {
                let _ = write!(out, "{i}");
            }
            Attr::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        }
    }
}

/// The password of a URL's userinfo, from right after `scheme://`, or the
/// whole userinfo when it has no password (a token often stands there alone).
/// The userinfo ends at the authority's last `@`, since a password may hold
/// `@`, `#` or `'` written as they are.
fn userinfo(bytes: &[u8], from: usize) -> Option<(usize, usize)> {
    let stop = |b: u8| {
        b.is_ascii_whitespace()
            || matches!(b, b'/' | b'?' | b'"' | b'<' | b'>' | b'\\' | b'{' | b'}' | b'[' | b']' | b'`' | b'|' | b'^')
    };
    let end = bytes[from..].iter().position(|&b| stop(b)).map_or(bytes.len(), |i| from + i);
    let Some(at) = bytes[from..end].iter().rposition(|&b| b == b'@').map(|i| from + i) else {
        // a text cut inside a password, `postgres://app:pa`, and not a port
        let colon = from + bytes[from..end].iter().position(|&b| b == b':')?;
        let rest = &bytes[colon + 1..end];
        let password = end == bytes.len() && !rest.is_empty() && !rest.iter().all(u8::is_ascii_digit);
        return password.then_some((colon + 1, end));
    };
    match bytes[from..at].iter().position(|&b| b == b':') {
        Some(colon) => (from + colon + 1 < at).then_some((from + colon + 1, at)),
        None => (at > from).then_some((from, at)),
    }
}

/// The backslashes right before `i`.
fn backslashes_before(bytes: &[u8], i: usize) -> usize {
    bytes[..i].iter().rev().take_while(|&&b| b == b'\\').count()
}

/// How many times the quote at `i` was escaped as JSON: 0 for a quote of the
/// text itself, 1 for one inside a string of it, and so on. Escaping a text
/// puts a backslash before each quote and doubles the backslashes already
/// there, so a quote escaped n times has 2^n - 1 backslashes before it, plus
/// an even number from the text inside.
fn quote_level(bytes: &[u8], i: usize) -> u32 {
    (backslashes_before(bytes, i) as u64).trailing_ones()
}

/// A JSON text that may stop anywhere, made whole to be read as JSON.
struct Whole {
    /// How much of the text is kept.
    keep: usize,
    /// What closes the arrays and objects it leaves open, the innermost first.
    closers: String,
    /// Where the string it stops in starts, past its quote, when it stops in
    /// one that is a value: that string is read apart, as a text cut short.
    string: Option<usize>,
    /// The key that string is the value of, in an object: where its text
    /// starts and ends, inside its quotes.
    key: Option<(usize, usize)>,
}

/// `text`, JSON that may stop anywhere, made whole. It closes after a value,
/// after the `[` or `{` that opens one, and inside a string that is a value;
/// a key, a number or a literal it stops in goes, with what led to it since
/// the last value. When the text `ends_here`, it was not cut there: a number
/// or a literal that runs to its end and reads as one is a value. None when
/// it is not an array or an object as far as it goes, or holds more than one.
fn made_whole(text: &str, ends_here: bool) -> Option<Whole> {
    let close = |open: &[u8]| open.iter().rev().copied().map(char::from).collect::<String>();
    let bytes = text.as_bytes();
    let mut at = bytes.iter().take_while(|b| b.is_ascii_whitespace()).count();
    if !matches!(bytes.get(at), Some(b'{' | b'[')) {
        return None;
    }
    // the closer of each array and object open, the outermost first
    let mut open: Vec<u8> = Vec::new();
    let mut key_next = false;
    // the last key read, which the string it stops in is the value of
    let mut key = None;
    // where the text can stop and be closed, and how many are open there
    let mut safe = (at, 0);
    while at < bytes.len() {
        match bytes[at] {
            b'{' | b'[' => {
                key_next = bytes[at] == b'{';
                open.push(if key_next { b'}' } else { b']' });
                at += 1;
                safe = (at, open.len());
            }
            close @ (b'}' | b']') => {
                if open.pop() != Some(close) {
                    return None;
                }
                at += 1;
                if open.is_empty() {
                    let rest_blank = bytes[at..].iter().all(u8::is_ascii_whitespace);
                    return rest_blank.then(|| Whole { keep: bytes.len(), closers: String::new(), string: None, key: None });
                }
                safe = (at, open.len());
            }
            b',' => {
                key_next = open.last() == Some(&b'}');
                at += 1;
            }
            b':' => {
                key_next = false;
                at += 1;
            }
            b'"' => match string_at(bytes, at) {
                Ok(end) => {
                    if key_next {
                        key = Some((at + 1, end - 1));
                    } else {
                        safe = (end, open.len());
                    }
                    at = end;
                }
                Err(keep) if !key_next => {
                    let key = key.filter(|_| open.last() == Some(&b'}'));
                    return Some(Whole { keep, closers: close(&open), string: Some(at + 1), key });
                }
                Err(_) => break,
            },
            b if b.is_ascii_whitespace() => at += 1,
            _ => {
                // a number or a literal, which may be cut short however it reads
                let len = bytes[at..]
                    .iter()
                    .take_while(|b| !matches!(b, b',' | b'}' | b']' | b':' | b'"') && !b.is_ascii_whitespace())
                    .count();
                let scalar = || {
                    serde_json::from_slice::<Value>(&bytes[at..at + len])
                        .is_ok_and(|v| matches!(v, Value::Number(_) | Value::Bool(_) | Value::Null))
                };
                if at + len == bytes.len() && !(ends_here && scalar()) {
                    // a number a producer cut after its dot or its exponent:
                    // its digits are the value, the rest follows as a text
                    let digits = std::str::from_utf8(&bytes[at..]).unwrap_or("").trim_end_matches(['.', 'e', 'E', '+', '-']);
                    if ends_here && serde_json::from_str::<Value>(digits).is_ok_and(|v| v.is_number()) {
                        safe = (at + digits.len(), open.len());
                    }
                    break;
                }
                at += len;
                safe = (at, open.len());
            }
        }
    }
    let (keep, depth) = safe;
    Some(Whole { keep, closers: close(&open[..depth]), string: None, key: None })
}

/// The JSON string that opens at `at`: Ok(where it ends, past its quote), or,
/// when the text stops in it, Err(where it can be closed): before an escape
/// left unfinished, or the first half of a character a pair of escapes gives.
fn string_at(bytes: &[u8], at: usize) -> Result<usize, usize> {
    let mut i = at + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Ok(i + 1),
            b'\\' => {
                let len = if bytes.get(i + 1) == Some(&b'u') { 6 } else { 2 };
                let high = len == 6
                    && matches!(bytes.get(i + 2), Some(b'd' | b'D'))
                    && matches!(bytes.get(i + 3), Some(b'8' | b'9' | b'a' | b'b' | b'A' | b'B'));
                if i + len > bytes.len() || (high && i + 2 * len > bytes.len()) {
                    return Err(i);
                }
                i += len;
            }
            _ => i += 1,
        }
    }
    Err(bytes.len())
}

/// Where the JSON value at `at` ends, in JSON escaped `level` times, in a text
/// that may stop before it does. A quote of a lower level ends it too: the
/// string around it closed first.
fn json_end(bytes: &[u8], at: usize, level: u32) -> usize {
    let lead = (1usize << level.min(16)) - 1;
    // from the quote that opens a string, past the one that closes it
    let string_end = |open: usize| -> usize {
        let mut i = open + 1;
        while let Some(off) = bytes[i..].iter().position(|&b| b == b'"') {
            let q = i + off;
            let found = quote_level(bytes, q);
            if found == level {
                return q + 1;
            }
            if found < level {
                return q - backslashes_before(bytes, q);
            }
            i = q + 1;
        }
        bytes.len()
    };
    let opens_string = bytes.get(at + lead) == Some(&b'"') && bytes[at..at + lead].iter().all(|&b| b == b'\\');
    if opens_string {
        return string_end(at + lead);
    }
    match bytes.get(at) {
        None => at,
        Some(b'{' | b'[') => {
            let (mut depth, mut i) = (0usize, at);
            while i < bytes.len() {
                match bytes[i] {
                    b'"' => {
                        let found = quote_level(bytes, i);
                        if found == level {
                            i = string_end(i);
                            continue;
                        }
                        if found < level {
                            return i - backslashes_before(bytes, i);
                        }
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return i + 1;
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            bytes.len()
        }
        Some(_) => bytes[at..]
            .iter()
            .position(|&b| matches!(b, b',' | b'}' | b']' | b'"' | b'\\') || b.is_ascii_whitespace())
            .map_or(bytes.len(), |i| at + i),
    }
}

/// The end of a string opened by the quote at `open`, a backslash escaping
/// the byte after it; the text's end if it does not close.
fn quoted_end(bytes: &[u8], open: usize) -> usize {
    let quote = bytes[open];
    let mut i = open + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b if b == quote => return i + 1,
            _ => i += 1,
        }
    }
    bytes.len()
}

/// The end of the value at `at` after a Python or a Ruby key: a quoted string,
/// a bracketed value with its strings skipped, or a word.
fn loose_end(bytes: &[u8], at: usize) -> usize {
    // a Python string with a prefix: b'…', r"…", rb'…'
    let prefix = bytes[at.min(bytes.len())..]
        .iter()
        .take(2)
        .take_while(|b| matches!(b, b'b' | b'B' | b'r' | b'R' | b'u' | b'U' | b'f' | b'F'))
        .count();
    if prefix > 0 && matches!(bytes.get(at + prefix), Some(b'"' | b'\'')) {
        return quoted_end(bytes, at + prefix);
    }
    match bytes.get(at) {
        None => at,
        Some(b'"' | b'\'') => quoted_end(bytes, at),
        Some(b'{' | b'[' | b'(') => {
            let (mut depth, mut i) = (0usize, at);
            while i < bytes.len() {
                match bytes[i] {
                    b'"' | b'\'' => {
                        i = quoted_end(bytes, i);
                        continue;
                    }
                    b'{' | b'[' | b'(' => depth += 1,
                    b'}' | b']' | b')' => {
                        depth -= 1;
                        if depth == 0 {
                            return i + 1;
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            bytes.len()
        }
        Some(_) => bytes[at..]
            .iter()
            .position(|&b| matches!(b, b',' | b'}' | b']' | b')') || b.is_ascii_whitespace())
            .map_or(bytes.len(), |i| at + i),
    }
}

/// The end of a value after `key=`: a quoted string, or words up to a
/// separator (`&`, `;`, `,`, a quote, an angle bracket, the line's end). A
/// space ends it only before the next key (`word=` or `word:`) or a closing
/// bracket: a connection string gives `Password=my pass;`, a header
/// `Authorization=Bearer abc`, PHP's print_r `[password] => abc )`.
fn eq_end(bytes: &[u8], at: usize) -> usize {
    if matches!(bytes.get(at), Some(b'"' | b'\'')) {
        return quoted_end(bytes, at);
    }
    let stop = |b: u8| matches!(b, b'&' | b';' | b',' | b'"' | b'\'' | b'<' | b'>' | b'\r' | b'\n');
    let blank = |b: u8| matches!(b, b' ' | b'\t');
    let mut end = at;
    loop {
        end += bytes[end..].iter().take_while(|&&b| !stop(b) && !blank(b)).count();
        let next = end + bytes[end..].iter().take_while(|&&b| blank(b)).count();
        if next == end || next == bytes.len() || stop(bytes[next]) || matches!(bytes[next], b')' | b']' | b'}') {
            return end;
        }
        let word = next + bytes[next..].iter().take_while(|&&b| !stop(b) && !blank(b) && !matches!(b, b'=' | b':')).count();
        if word == next || matches!(bytes.get(word), Some(b'=' | b':')) {
            return end;
        }
        end = word;
    }
}

/// Where the placeholder starting at `at` ends: `<secret:path/key>`, what a
/// shadow run makes of `secret("path/key")` (secrets.rs, `RedactedStore`). A
/// reference with other characters, or one cut short, is read as any text.
fn placeholder_end(bytes: &[u8], at: usize) -> Option<usize> {
    let rest = bytes.get(at..)?.strip_prefix(b"<secret:")?;
    let n = rest.iter().take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b'-')).count();
    (n > 0 && rest.get(n) == Some(&b'>')).then_some(at + b"<secret:".len() + n + 1)
}

/// Where the value after `Key:` starts and ends: the line, a quoted string, or
/// the next line when this one is left empty and that one is indented (YAML).
/// A quote that closes a JSON string around the text ends the line: one
/// followed by `}`, `]`, the end, or a comma and the next key's quote. None
/// when there is no value.
fn colon_value(bytes: &[u8], at: usize) -> Option<(usize, usize)> {
    let line_end = |from: usize| {
        bytes[from..].iter().position(|&b| matches!(b, b'\r' | b'\n')).map_or(bytes.len(), |i| from + i)
    };
    match bytes.get(at)? {
        b'"' | b'\'' => Some((at, quoted_end(bytes, at))),
        b'\r' | b'\n' => {
            let next = at + bytes[at..].iter().take_while(|&&b| matches!(b, b'\r' | b'\n')).count();
            let start = next + bytes[next..].iter().take_while(|&&b| matches!(b, b' ' | b'\t')).count();
            (start > next && start < bytes.len()).then(|| (start, line_end(start)))
        }
        b'|' | b'>' if block_header(&bytes[at..line_end(at)]) => {
            // a YAML block scalar: the lines after it, blank or indented deeper than the key's
            let line_start = bytes[..at].iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
            let indent = |i: usize| bytes[i..].iter().take_while(|&&b| matches!(b, b' ' | b'\t')).count();
            let key_indent = indent(line_start);
            let (mut end, mut i) = (line_end(at), line_end(at));
            while i < bytes.len() {
                let next = i + if bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n') { 2 } else { 1 };
                let e = line_end(next);
                let blank = next + indent(next) == e;
                if !blank && indent(next) <= key_indent {
                    break;
                }
                end = e;
                i = e;
            }
            Some((at, end))
        }
        _ => {
            let end = line_end(at);
            let after = |i: usize| bytes[i..].iter().position(|&b| !matches!(b, b' ' | b'\t')).map(|n| i + n);
            let closes = |q: usize| match after(q + 1) {
                None => true,
                Some(n) => match bytes[n] {
                    b'}' | b']' => true,
                    b',' => after(n + 1).is_some_and(|k| {
                        let quote = k + bytes[k..].iter().take_while(|&&b| b == b'\\').count();
                        bytes.get(quote) == Some(&b'"')
                    }),
                    _ => false,
                },
            };
            Some((
                at,
                match (at..end).find(|&i| bytes[i] == b'"' && closes(i)) {
                    Some(q) => q - backslashes_before(bytes, q),
                    None => end,
                },
            ))
        }
    }
}

/// The end of a value as PHP's var_dump writes it, at `at`: `string(7) "…"`
/// (seven bytes, whatever they are), `int(5)`, or an `array(1) {` or an
/// `object(C)#1 (1) {` up to the `}` indented as the line it starts on.
fn var_dump_end(bytes: &[u8], at: usize) -> Option<usize> {
    let rest = &bytes[at..];
    let open = rest.iter().take(8).position(|&b| b == b'(')?;
    let kind = &rest[..open];
    if !matches!(kind, b"string" | b"int" | b"float" | b"bool" | b"array" | b"object" | b"enum") {
        return None;
    }
    let close = open + rest[open..].iter().position(|&b| b == b')')?;
    let line = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
    if kind == b"string" {
        let n: usize = std::str::from_utf8(&rest[open + 1..close]).ok()?.parse().ok()?;
        // `) "`, n bytes, `"`
        return Some(at + close.saturating_add(3).saturating_add(n).saturating_add(1).min(rest.len()));
    }
    if !rest[..line].trim_ascii_end().ends_with(b"{") {
        return Some(at + line);
    }
    let line_start = bytes[..at].iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    let indent = bytes[line_start..].iter().take_while(|&&b| b == b' ').count();
    let mut closing = vec![b'\n'];
    closing.extend(std::iter::repeat_n(b' ', indent));
    closing.push(b'}');
    Some(rest.windows(closing.len()).position(|w| w == &closing[..]).map_or(bytes.len(), |i| at + i + closing.len()))
}

/// Is `value` a JSON object or array, such as a service account's key file?
fn is_document(value: &str) -> bool {
    matches!(value.trim_start().as_bytes().first(), Some(b'{' | b'['))
        && serde_json::from_str::<IgnoredAny>(value).is_ok()
}

/// `|`, `>`, `|-`, `>+2`… and nothing else on the line but a comment.
fn block_header(line: &[u8]) -> bool {
    let rest = &line[1..];
    let marks = rest.iter().take_while(|b| matches!(b, b'-' | b'+' | b'0'..=b'9')).count();
    let rest = &rest[marks..];
    let rest = &rest[rest.iter().take_while(|&&b| matches!(b, b' ' | b'\t')).count()..];
    marks <= 2 && (rest.is_empty() || rest[0] == b'#')
}

/// The end of the value of the XML element `name` whose start tag ends at
/// `at`: up to its end tag, CDATA and child elements included. Without one,
/// the rest of a text that was cut, or up to the next tag.
fn xml_end(text: &str, at: usize, name: &str, cut: bool) -> usize {
    let bytes = text.as_bytes();
    let mut i = at;
    while let Some(off) = text[i..].find("</") {
        let tag = i + off + 2;
        if text[tag..].starts_with(name)
            && matches!(bytes.get(tag + name.len()), Some(b'>' | b' ' | b'\t' | b'\r' | b'\n'))
        {
            return i + off;
        }
        i = tag;
    }
    if cut {
        return bytes.len();
    }
    if text[at..].starts_with("<![CDATA[") {
        return text[at..].find("]]>").map_or(bytes.len(), |n| at + n + 3);
    }
    text[at..].find('<').map_or(bytes.len(), |n| at + n)
}

/// Where the last thing that may close a bare `<secret>` of `text` starts: an
/// end tag of the name, in any case, or the mark of a cut, as written or in
/// one of the `views` of the text.
fn last_closer(text: &str, views: &[View]) -> Option<usize> {
    #[cfg(test)]
    CLOSER_READS.with(|n| n.set(n.get() + 1));
    let last = |bytes: &[u8]| {
        let tag = bytes.windows(8).rposition(|w| w.eq_ignore_ascii_case(b"</secret"));
        let cut = bytes.windows(CUT_MARK.len()).rposition(|w| w == CUT_MARK.as_bytes());
        tag.max(cut)
    };
    let in_views = views.iter().filter_map(|v| last(&v.bytes).map(|i| v.spans[i].0));
    in_views.chain(last(text.as_bytes())).max()
}

/// Whether the bare `<secret>` that starts at a byte of `text` is the mark
/// these masks write, and no element's tag: nothing closes it (`last_closer`),
/// the text was not cut, what follows it is not the rest of a text that a
/// sender cut inside an element (`runs_on`, and no white space but what ends
/// the text), and no element stands in the text. Each thing a whole text is read for is read once, and only when a
/// mark asks for it.
fn mark_reader<'a>(text: &'a str, cut: bool, views: &'a [View]) -> impl Fn(usize) -> bool + 'a {
    let closer = OnceCell::new();
    let blank = OnceCell::new();
    let element = OnceCell::new();
    move |at: usize| {
        !cut && text[at..].starts_with(TAKEN_OUT)
            && closer.get_or_init(|| last_closer(text, views)).is_none_or(|c| c < at)
            && !(runs_on(&text[at + TAKEN_OUT.len()..])
                && blank.get_or_init(|| text.trim_end().rfind(char::is_whitespace)).is_none_or(|b| b < at + TAKEN_OUT.len()))
            && !*element.get_or_init(|| holds_element(text))
    }
}

/// Does what follows a tag begin as the value of an element does: a letter, a
/// digit, one of `+ - _`, or a `<` that opens none of the masks' marks?
fn runs_on(after: &str) -> bool {
    after.starts_with(|c: char| c.is_alphanumeric() || "+-_<".contains(c)) && !starts_with_mark(after)
}

fn starts_with_mark(text: &str) -> bool {
    [TAKEN_OUT, MASKED, "<masked…>"].iter().any(|mark| text.starts_with(mark))
}

/// Does `text` hold a tag as it is written, the masks' marks apart?
fn holds_element(text: &str) -> bool {
    text.match_indices('<').any(|(at, _)| {
        let tag = &text[at..];
        tag[1..].starts_with(|c: char| c.is_alphabetic() || "/!?".contains(c)) && !starts_with_mark(tag)
    })
}

/// Whether a text begins as JSON does, and is read as JSON if it can be.
fn opens_json(text: &str) -> bool {
    matches!(text.trim_start().as_bytes().first(), Some(b'{' | b'[' | b'"'))
}

fn floor_boundary(text: &str, mut i: usize) -> usize {
    i = i.min(text.len());
    while !text.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn ceil_boundary(text: &str, mut i: usize) -> usize {
    i = i.min(text.len());
    while !text.is_char_boundary(i) {
        i += 1;
    }
    i
}

/// At most `max` bytes of `text`, cut on a character boundary.
fn clip(text: &str, max: usize) -> Cow<'_, str> {
    if text.len() <= max {
        return Cow::Borrowed(text);
    }
    Cow::Owned(format!("{}…", &text[..floor_boundary(text, max)]))
}

/// A JSON value read and written again, scrubbed on the way, with no tree in
/// between. False, and `out` as it was, if `bytes` are not one JSON value or
/// nest deeper than `DEPTH_MAX`. `nest` counts the JSON documents it is
/// inside, as a string of each.
fn scrubbed_json(bytes: &[u8], out: &mut String, scrub: &Scrub, nest: u8) -> bool {
    let mark = out.len();
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let ok = Json { out: &mut *out, scrub, depth: 0, nest, under: Under::Other }.deserialize(&mut de).is_ok() && de.end().is_ok();
    if !ok {
        out.truncate(mark);
    }
    ok
}

struct Json<'a> {
    out: &'a mut String,
    scrub: &'a Scrub,
    depth: u16,
    nest: u8,
    under: Under,
}

/// What a value is to a key `headers`, whatever its case: under it, a name is
/// read as a header's too (`header_carries_credential`).
#[derive(Clone, Copy, PartialEq)]
enum Under {
    Other,
    /// Its value: the names of an object's members are headers'.
    Headers,
    /// An element of its list: the name of a pair is a header's.
    HeaderItem,
}

impl Json<'_> {
    /// For a value inside this array or object.
    fn inner(&mut self) -> Json<'_> {
        Json { out: &mut *self.out, scrub: self.scrub, depth: self.depth + 1, nest: self.nest, under: Under::Other }
    }
}

impl<'de> DeserializeSeed<'de> for Json<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Json<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.out.push_str("null");
        Ok(())
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.out.push_str(if v { "true" } else { "false" });
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.scrub.write_number(self.out, format_args!("{v}"));
        Ok(())
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.scrub.write_number(self.out, format_args!("{v}"));
        Ok(())
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        self.scrub.write_float(self.out, v);
        Ok(())
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.scrub.write_text_in(self.out, v, false, usize::MAX, self.nest);
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        if self.depth >= DEPTH_MAX {
            return Err(de::Error::custom("nested too deep for a record"));
        }
        self.out.push('[');
        let mut comma = false;
        let under = if self.under == Under::Headers { Under::HeaderItem } else { Under::Other };
        while seq.next_element_seed(Element { to: Json { under, ..self.inner() }, comma, base64: false })?.is_some() {
            comma = true;
        }
        self.out.push(']');
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        if self.depth >= DEPTH_MAX {
            return Err(de::Error::custom("nested too deep for a record"));
        }
        self.out.push('{');
        let mut comma = false;
        // A pair, {"name":"Authorization","value":"Bearer …"}, names its
        // credential in a value, not in a key: a header list, an environment
        // list, tags. A `value` is written as it comes, and masked when the
        // object is read whole if its `name` named a credential, in whichever
        // order the two came.
        let mut named = false;
        let mut values = Vec::new();
        while let Some(key) = map.next_key_seed(KeySeed)? {
            if comma {
                self.out.push(',');
            }
            comma = true;
            let key = key.as_str();
            self.scrub.write_name(self.out, key, usize::MAX);
            self.out.push(':');
            if self.scrub.hides(key) || self.under == Under::Headers && self.scrub.names_header(key) {
                map.next_value_seed(Hidden(&mut *self.out))?;
            } else if PAIR_NAMES.iter().any(|name| key.eq_ignore_ascii_case(name)) {
                let header = self.under == Under::HeaderItem;
                named |= map.next_value_seed(Name { to: self.inner(), header })?;
            } else if PAIR_VALUES.iter().any(|value| key.eq_ignore_ascii_case(value)) {
                let from = self.out.len();
                map.next_value_seed(self.inner())?;
                values.push(from..self.out.len());
            } else if names_base64(key) {
                map.next_value_seed(Base64(self.inner()))?;
            } else {
                let under = if key.eq_ignore_ascii_case("headers") { Under::Headers } else { Under::Other };
                map.next_value_seed(Json { under, ..self.inner() })?;
            }
        }
        if named {
            let mut masked = String::new();
            json_string(&mut masked, MASKED);
            // From the last, so that the earlier places stay where they are.
            for place in values.into_iter().rev() {
                if &self.out[place.clone()] != "null" {
                    self.out.replace_range(place, &masked);
                }
            }
        }
        self.out.push('}');
        Ok(())
    }
}

/// Whether a key says its value is bytes in base64: `base64` (a message that
/// is not JSON, ADR-0039), `data_base64` (CloudEvents), `contentBase64`,
/// `base64Content`, and `contentBytes` (Microsoft Graph's attachments).
fn names_base64(key: &str) -> bool {
    let key = key.as_bytes();
    key.len() >= 6 && (key[key.len() - 6..].eq_ignore_ascii_case(b"base64") || key[..6].eq_ignore_ascii_case(b"base64"))
        || key.eq_ignore_ascii_case(b"contentBytes")
}

/// Whether bytes read as a text the masks can read. UTF-8 does, but for its
/// control characters other than the delimiters text formats use
/// (`delimits`): one byte in eight at most, a run of one counted once, as
/// padding is (a record's NULs). Another encoding does when ASCII is ASCII
/// in it and the rest stands apart, as Latin-1's accents do: printable ASCII
/// seven bytes in ten, and no three bytes past ASCII in a row, which the
/// letters of EBCDIC, Cyrillic words and compressed bytes run to, however
/// many spaces pad them. Neither does with four ASCII characters of UTF-16
/// or UTF-32 in a row anywhere in it, behind an ASCII envelope too
/// (`holds_wide_text`). A `cut` text may stop inside a character.
pub(crate) fn reads_as_text(bytes: &[u8], cut: bool) -> bool {
    if bytes.contains(&0) && holds_wide_text(bytes) {
        return false;
    }
    let utf8 = match std::str::from_utf8(bytes) {
        Ok(_) => true,
        Err(e) => cut && e.error_len().is_none(),
    };
    if utf8 {
        let control = |b: u8| b < 0x20 && !delimits(b) || b == 0x7f;
        let controls = bytes.iter().enumerate().filter(|&(i, &b)| control(b) && (i == 0 || bytes[i - 1] != b)).count();
        return controls * 8 <= bytes.len();
    }
    let printable = bytes.iter().filter(|&&b| delimits(b) || (0x20..=0x7e).contains(&b)).count();
    printable * 10 >= bytes.len() * 7 && !bytes.windows(3).any(|three| three.iter().all(|&b| b >= 0x80))
}

/// The control characters a text format delimits with: whitespace, FIX's
/// SOH, the separators FS, GS, RS and US, and the ESC a coloured log writes.
fn delimits(b: u8) -> bool {
    matches!(b, b'\t' | b'\n' | b'\r' | 0x01 | 0x1b..=0x1f)
}

/// Whether bytes hold four ASCII characters in a row of UTF-16 or UTF-32, in
/// either byte order and at any offset: each a printable byte beside one
/// NUL, or three. NULs that pad come in runs, and do not.
fn holds_wide_text(bytes: &[u8]) -> bool {
    [2, 4].into_iter().any(|width: usize| {
        (0..width).any(|phase| {
            let mut row = 0;
            bytes.get(phase..).unwrap_or_default().chunks_exact(width).any(|unit| {
                let wide = unit.iter().filter(|&&b| b == 0).count() == width - 1
                    && [unit[0], unit[width - 1]].iter().any(|b| (0x20..=0x7e).contains(b));
                row = if wide { row + 1 } else { 0 };
                row >= 4
            })
        })
    })
}

/// The value of a key that says it holds bytes in base64 (`names_base64`).
/// No mask reads a credential in base64, so the bytes are read as text and
/// masked as a text is: when the mask finds one in them, or they read as no
/// text, the value is masked whole; when not, it is written as it came. An
/// array holds such values too. A value that is no base64 is a text like
/// another, and one that is no string or array a value like another.
struct Base64<'a>(Json<'a>);

impl<'de> DeserializeSeed<'de> for Base64<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Base64<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        if self.0.scrub.hides_in_base64(v, false, self.0.nest) {
            json_string(self.0.out, MASKED);
            return Ok(());
        }
        self.0.visit_str(v)
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.0.visit_unit()
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.0.visit_bool(v)
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.0.visit_i64(v)
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.0.visit_u64(v)
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        self.0.visit_f64(v)
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        if self.0.depth >= DEPTH_MAX {
            return Err(de::Error::custom("nested too deep for a record"));
        }
        self.0.out.push('[');
        let mut comma = false;
        while seq.next_element_seed(Element { to: self.0.inner(), comma, base64: true })?.is_some() {
            comma = true;
        }
        self.0.out.push(']');
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        self.0.visit_map(map)
    }
}

/// The keys that name the other half of a pair, and the keys of that half
/// (HAR, Kubernetes and ECS environments, AWS tags and parameters, Postman).
const PAIR_NAMES: [&str; 6] = ["name", "key", "header", "field", "parameterkey", "parametername"];
const PAIR_VALUES: [&str; 2] = ["value", "parametervalue"];

/// The longest pair name read as a key: past it, a name is a text.
const PAIR_NAME_MAX: usize = 128;

/// Whether a pair's name is shaped like a key: one word, no space, as a header
/// or an environment variable is, so a product called "Secret Santa" keeps
/// its price.
fn key_shaped(name: &str) -> bool {
    name.len() <= PAIR_NAME_MAX && !name.contains(char::is_whitespace)
}

// The panel's mask by name (ADR-0017), for a text no record goes through: a
// proposal's change (ADR-0024). As the panel does, it reads names only: it
// looks for no value a store handed out.

/// Whether a key reads as a credential's: the panel's `isSecretKey`.
pub fn key_hides(key: &str) -> bool {
    static KEYS: OnceLock<regex::Regex> = OnceLock::new();
    KEYS.get_or_init(|| {
        regex::RegexBuilder::new(crate::secrets::SECRET_KEY_PATTERN)
            .case_insensitive(true)
            .build()
            .expect("SECRET_KEY_PATTERN is a valid pattern")
    })
    .is_match(&crate::secrets::key_as_read(key))
}

/// Whether a path to a value, `auth.pass` or `auth/pass`, names a credential
/// in any of its parts: the panel's `secretPath`.
pub fn path_hides(path: &str) -> bool {
    path.split(['.', '/']).any(key_hides)
}

/// Whether a table names a credential in a pair, `{name: "Authorization",
/// value: …}`: the panel's `pairNamed`.
pub fn pair_named(table: &serde_json::Map<String, Value>) -> bool {
    table.iter().any(|(key, name)| {
        PAIR_NAMES.iter().any(|n| key.eq_ignore_ascii_case(n))
            && name.as_str().is_some_and(|name| key_shaped(name) && key_hides(name))
    })
}

/// Whether a key holds the value of a pair: `value`, `parameterValue`.
pub fn pair_value(key: &str) -> bool {
    PAIR_VALUES.iter().any(|n| key.eq_ignore_ascii_case(n))
}

/// Whether the panel masks anything in a value (`maskDeep`): a key that reads
/// as a credential's, at any depth, or the value of a pair that names one.
pub fn masks_in(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(masks_in),
        Value::Object(table) => {
            let named = pair_named(table);
            table
                .iter()
                .any(|(key, v)| key_hides(key) || (named && !v.is_null() && pair_value(key)) || masks_in(v))
        }
        _ => false,
    }
}

/// The value of a key that names the other half of a pair: written as any value
/// is, and read for whether it names a credential, as a header's name too in
/// a pair of a `headers` list.
struct Name<'a> {
    to: Json<'a>,
    header: bool,
}

impl<'de> DeserializeSeed<'de> for Name<'_> {
    type Value = bool;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Name<'_> {
    type Value = bool;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_unit<E: de::Error>(self) -> Result<bool, E> {
        self.to.visit_unit().map(|()| false)
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<bool, E> {
        self.to.visit_bool(v).map(|()| false)
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<bool, E> {
        self.to.visit_i64(v).map(|()| false)
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<bool, E> {
        self.to.visit_u64(v).map(|()| false)
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<bool, E> {
        self.to.visit_f64(v).map(|()| false)
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<bool, E> {
        let scrub = self.to.scrub;
        let named = scrub.names_credential(v) || self.header && scrub.names_header(v);
        self.to.visit_str(v).map(|()| named)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<bool, A::Error> {
        self.to.visit_seq(seq).map(|()| false)
    }
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<bool, A::Error> {
        self.to.visit_map(map).map(|()| false)
    }
}

/// An element of an array, after a comma unless it is the first; bytes in
/// base64 when the array is under a key that says so.
struct Element<'a> {
    to: Json<'a>,
    comma: bool,
    base64: bool,
}

impl<'de> DeserializeSeed<'de> for Element<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        if self.comma {
            self.to.out.push(',');
        }
        if self.base64 {
            return d.deserialize_any(Base64(self.to));
        }
        d.deserialize_any(self.to)
    }
}

/// An object key, borrowed from the input unless it held an escape.
enum Key<'de> {
    Borrowed(&'de str),
    Owned(String),
}

impl Key<'_> {
    fn as_str(&self) -> &str {
        match self {
            Key::Borrowed(s) => s,
            Key::Owned(s) => s,
        }
    }
}

struct KeySeed;

impl<'de> DeserializeSeed<'de> for KeySeed {
    type Value = Key<'de>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Key<'de>, D::Error> {
        d.deserialize_str(KeySeed)
    }
}

impl<'de> Visitor<'de> for KeySeed {
    type Value = Key<'de>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object key")
    }
    fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Key<'de>, E> {
        Ok(Key::Borrowed(v))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Key<'de>, E> {
        Ok(Key::Owned(v.to_string()))
    }
}

/// The value of a credential-named key: read through, written as MASKED. A
/// null stays null: there is nothing to hide in it.
struct Hidden<'a>(&'a mut String);

impl Hidden<'_> {
    fn masked<E>(self) -> Result<(), E> {
        json_string(self.0, MASKED);
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for Hidden<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Hidden<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.0.push_str("null");
        Ok(())
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        self.masked()
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        self.masked()
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        self.masked()
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        self.masked()
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        self.masked()
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        self.masked()
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        self.masked()
    }
}

/// A payload as the record keeps it, as the value of "input": JSON scrubbed in
/// place, anything else as scrubbed text, or masked whole when its bytes
/// read as no text (`reads_as_text`), and past `INPUT_MAX` only its size and
/// the start of its scrubbed text.
fn payload(out: &mut String, input: &Kept, scrub: &Scrub) {
    if input.whole() {
        if scrub.spans_json(&input.bytes) || !scrubbed_json(&input.bytes, out, scrub, 0) {
            // not JSON, or too deep to keep as JSON: a text
            if !reads_as_text(&input.bytes, false) {
                return json_string(out, MASKED);
            }
            scrub.write_text_in(out, &String::from_utf8_lossy(&input.bytes), false, usize::MAX, NEST_MAX);
        }
        return;
    }
    let _ = write!(out, r#"{{"truncated":true,"bytes":{},"preview":"#, input.len);
    scrub.write_text(out, &String::from_utf8_lossy(&input.bytes), true, PREVIEW_MAX);
    out.push('}');
}

/// What a sink's downstream or an API flow answered, as a text: JSON scrubbed
/// as JSON, at most `TEXT_MAX` bytes once scrubbed.
fn answer(out: &mut String, answer: &Kept, scrub: &Scrub) {
    scrub.write_text(out, &String::from_utf8_lossy(&answer.bytes), !answer.whole(), TEXT_MAX);
}

// ───────────────────────── what other surfaces show ─────────────────────────

/// The record's masks, for what pages and agents are shown of the bus outside
/// it (ADR-0017): the events ring, the dead letters, a unit's last error,
/// shadow replays, the evidence of proposals. An instance of its own,
/// refreshed as the stores hand values out.
static SHOWN: OnceLock<Mutex<Arc<Scrub>>> = OnceLock::new();

/// The masks, ready for one answer.
pub struct Shown(Arc<Scrub>);

/// The masks as they stand: the values the stores handed out so far
/// included. The lock is held to learn of new values, never while an answer
/// is scrubbed, so one long answer does not hold up the others.
pub fn shown() -> Shown {
    let mut scrub = SHOWN.get_or_init(|| Mutex::new(Arc::new(Scrub::new()))).lock().unwrap_or_else(PoisonError::into_inner);
    if scrub.generation != Some(crate::secrets::handed_out_generation()) {
        // under the lock: a line written meanwhile must not ask for the masks
        vejas_connector::said::masking(|| {
            let mut fresh = Scrub::new();
            fresh.refresh();
            fresh.learn_older_forms();
            *scrub = Arc::new(fresh);
        });
    }
    Shown(Arc::clone(&scrub))
}

impl Shown {
    /// A text: JSON scrubbed as JSON, anything else as text. A `cut` one is
    /// the start of a longer text (a preview, the summary of an answer): it
    /// loses the start of a value handed out that it ends in.
    pub fn text(&self, text: &str, cut: bool) -> String {
        shown_text(&self.0, text, cut)
    }

    /// A subject, as the pages show one: a plain value stays in it.
    pub fn name(&self, name: &str) -> String {
        self.0.scrubbed_as(name, false, true).into_owned()
    }

    /// An error, as the record keeps one: it may quote the start of an answer.
    pub fn error(&self, error: &str) -> String {
        shown_error(&self.0, error)
    }

    /// A JSON value, scrubbed as the record scrubs a payload.
    pub fn json(&self, v: &Value) -> Value {
        shown_json(&self.0, v)
    }

    /// A JSON value as `json` shows it, given whole: it is let go once it
    /// is written as text, before what is shown of it is read back, so that
    /// a large value is not held twice.
    pub fn json_owned(&self, v: Value) -> Value {
        let bytes = serde_json::to_vec(&v).unwrap_or_default();
        drop(v);
        shown_json_bytes(&self.0, bytes)
    }

    /// Where `text` holds a value the masks know, as it is or read from its
    /// escapes: sorted byte ranges on character boundaries, none overlapping.
    /// A plain word in a JSON text's key is left, as the record leaves a key.
    pub fn places(&self, text: &str) -> Vec<(usize, usize)> {
        let mut cuts = Vec::new();
        match &*self.0.vault {
            Vault::Empty => {}
            Vault::Unusable => cuts.push(Cut { start: 0, end: text.len(), with: With::Secret }),
            vault => vault.cuts(text, &readings(text.as_bytes()), false, With::Secret, &mut cuts),
        }
        let mut found: Vec<(usize, usize)> =
            cuts.iter().map(|c| (floor_boundary(text, c.start), ceil_boundary(text, c.end))).collect();
        found.retain(|&(start, end)| {
            let after = text[end..].strip_prefix('"').is_some_and(|rest| rest.trim_start().starts_with(':'));
            !(after && is_plain(&text.as_bytes()[start..end]))
        });
        found.sort_unstable();
        found.dedup_by(|next, kept| {
            let overlaps = next.0 < kept.1;
            if overlaps {
                kept.1 = kept.1.max(next.1);
            }
            overlaps
        });
        found
    }

    /// Which values handed out the masks know: a text masked before this
    /// changed may hold one they know now.
    pub fn generation(&self) -> Option<u64> {
        self.0.generation
    }

    /// Whether a text these masks did not mask may hold a value they mask
    /// (`Scrub::may_hold`): when it may not, masked again it comes out as
    /// it is.
    pub fn may_hold(&self, text: &str) -> bool {
        self.0.may_hold(text)
    }

    /// These masks for what older masks wrote: they take out the values
    /// handed out since, as they are and as the older masks left them, and
    /// read no rule on names. Those do not move from one generation to the
    /// next, and on what they wrote they might read more than they read the
    /// first time.
    pub fn again(&self) -> Shown {
        Shown(Arc::new(Scrub { names: false, ..(*self.0).clone() }))
    }

    /// Masks that know `values` alone, for what the masks of now wrote: what a
    /// dead letter held when it was parked.
    pub fn only(&self, values: &[String]) -> Shown {
        Shown(Arc::new(Scrub {
            keys: self.0.keys.clone(),
            pairs: self.0.pairs.clone(),
            names: false,
            vault: Arc::new(Vault::of(values)),
            generation: None,
            public: None,
            declared_at: None,
            heads: OnceLock::new(),
        }))
    }

    /// What a dead letter kept of its message beside the payload (its key,
    /// headers, time and id, ADR-0042): masked as the record masks an
    /// envelope (`headers_masked`, then as a payload is). A public page is
    /// shown none of its headers and not its key, as its record keeps
    /// neither (ADR-0041).
    pub fn carried(&self, carried: &Value, public: bool) -> Value {
        let mut kept = carried.clone();
        if public {
            if let Some(fields) = kept.as_object_mut() {
                fields.remove("key");
                fields.remove("headers");
                fields.remove("repeats");
                fields.remove("implicit");
            }
        }
        let kept = if self.0.names { headers_masked(kept) } else { kept };
        shown_json(&self.0, &kept)
    }

    /// A text the bus carried, a dead letter's payload: past `INPUT_MAX`,
    /// only its start, as the record keeps a payload. One `cut` to fit the
    /// letter is the start of a longer text, whatever its length.
    pub fn payload(&self, text: &str, cut: bool) -> String {
        if text.len() <= INPUT_MAX && !cut {
            return shown_text(&self.0, text, false);
        }
        let mut shown = shown_text(&self.0, &text[..floor_boundary(text, INPUT_MAX)], true);
        shown.push('…');
        shown
    }

    /// A real event as a shadow run reads it, and the paths of what it does
    /// not see (`event` for the whole). Masked as `json` masks it, with its
    /// flags and nulls put back, so a branch on them goes as it goes live. A
    /// number stays as `json` shows it, since a candidate is any code: masked
    /// when named as a credential (a code often is one, `mfa_token: 482913`),
    /// taken out when it holds a value handed out (a subtraction gives it
    /// back), a plain one when it is the number (`is_plain`).
    ///
    /// The paths named are the first `HIDDEN_MAX` under a top key that
    /// `wanted` takes, the whole event's always.
    pub fn shadow_input(&self, event: &Value, wanted: &dyn Fn(&str) -> bool) -> (Value, Vec<String>) {
        let mut hidden = HiddenPaths { paths: Vec::new(), at: Vec::new(), wanted };
        let read = restored(event, shown_json(&self.0, event), &mut hidden);
        (read, hidden.paths)
    }
}

/// Where `restored` is in a value: a path is written only when it is named.
enum At<'a> {
    Key(&'a str),
    Item(usize),
}

/// The paths `restored` names, `HIDDEN_MAX` at most.
struct HiddenPaths<'a, 'w> {
    paths: Vec<String>,
    at: Vec<At<'a>>,
    wanted: &'w dyn Fn(&str) -> bool,
}

impl HiddenPaths<'_, '_> {
    /// The path to where the walk is, and `key` under it, is hidden.
    fn name(&mut self, key: Option<&str>) {
        if self.paths.len() >= HIDDEN_MAX {
            return;
        }
        let key = key.map(At::Key);
        let at = self.at.iter().chain(key.as_ref());
        let top = match at.clone().next() {
            None => None,
            Some(At::Item(_)) => Some(""),
            // the whole of a field named `event` reads as the event itself
            Some(At::Key("event")) if at.clone().nth(1).is_none() => None,
            Some(At::Key(k)) => k.split(['.', '[']).next(),
        };
        if top.is_some_and(|top| !(self.wanted)(top)) {
            return;
        }
        let mut path = String::new();
        for step in at {
            match step {
                At::Key(k) if path.is_empty() => path.push_str(k),
                At::Key(k) => _ = write!(path, ".{k}"),
                At::Item(i) => _ = write!(path, "[{i}]"),
            }
        }
        self.paths.push(if path.is_empty() { "event".to_string() } else { path });
    }
}

/// `orig` as `shown` masks it, with its flags and nulls put back
/// (`Shown::shadow_input`); the path of each value that still differs goes
/// to `hidden`, `event` for the whole.
fn restored<'a>(orig: &'a Value, shown: Value, hidden: &mut HiddenPaths<'a, '_>) -> Value {
    let read = match (orig, shown) {
        (Value::Object(o), Value::Object(s)) => {
            let read = s.into_iter().map(|(k, sv)| match o.get_key_value(&k) {
                Some((key, ov)) => {
                    hidden.at.push(At::Key(key));
                    let v = restored(ov, sv, hidden);
                    hidden.at.pop();
                    (k, v)
                }
                // a key the scrub changed: what it holds stays as shown
                None => {
                    hidden.name(Some(&k));
                    (k, sv)
                }
            });
            return Value::Object(read.collect());
        }
        (Value::Array(o), Value::Array(s)) if o.len() == s.len() => {
            let read = s.into_iter().zip(o).enumerate();
            let read = read.map(|(i, (sv, ov))| {
                hidden.at.push(At::Item(i));
                let v = restored(ov, sv, hidden);
                hidden.at.pop();
                v
            });
            return Value::Array(read.collect());
        }
        // a flag or a null holds no credential, whatever its name
        (Value::Bool(_) | Value::Null, _) => orig.clone(),
        (_, shown) => shown,
    };
    if read != *orig {
        hidden.name(None);
    }
    read
}

fn shown_text(scrub: &Scrub, text: &str, cut: bool) -> String {
    // a preview marks where it was cut: the text ends before the mark
    let (text, mark) = match text.strip_suffix('…') {
        Some(before) if cut => (before, "…"),
        _ => (text, ""),
    };
    let mut out = String::with_capacity(text.len() + 16);
    scrub.write_text(&mut out, text, cut, usize::MAX);
    let mut shown: String = serde_json::from_str(&out).unwrap_or_else(|_| TAKEN_OUT.to_string());
    shown.push_str(mark);
    shown
}

fn shown_error(scrub: &Scrub, error: &str) -> String {
    let mut out = String::with_capacity(error.len().min(TEXT_MAX) + 16);
    scrub.write_error(&mut out, error);
    serde_json::from_str(&out).unwrap_or_else(|_| TAKEN_OUT.to_string())
}

/// Whole, or nothing of it: when a value handed out is a JSON document that
/// spans it, or it nests too deep to read, `v` is not shown at all.
fn shown_json(scrub: &Scrub, v: &Value) -> Value {
    shown_json_bytes(scrub, serde_json::to_vec(v).unwrap_or_default())
}

/// A value's JSON text as `shown_json` shows the value: the text goes once
/// it is scrubbed.
fn shown_json_bytes(scrub: &Scrub, bytes: Vec<u8>) -> Value {
    let mut out = String::with_capacity(bytes.len() + 64);
    let scrubbed = !scrub.spans_json(&bytes) && scrubbed_json(&bytes, &mut out, scrub, 0);
    drop(bytes);
    if scrubbed {
        if let Ok(shown) = serde_json::from_str(&out) {
            return shown;
        }
    }
    Value::String(TAKEN_OUT.to_string())
}

/// Tests of a connector: the record a hop's span and extras make, as the
/// record writes it, with no secret handed out.
#[cfg(test)]
pub(crate) fn rendered_line(span: &Span, extras: &Extras) -> String {
    render(span, extras, &Scrub::new())
}

/// One record, written straight to JSON text: the span's ids, unit, kind,
/// timing and attributes, then what the hop adds.
/// What a span takes out of the process, to the OTLP exporter (ADR-0034),
/// masked as its record is: masks of the exporter's own, refreshed as the
/// record's are before each batch, so that a span exported is never less
/// masked than its record. Its name, a unit's, goes as the record writes it.
pub struct Exported(Scrub);

impl Default for Exported {
    fn default() -> Exported {
        Exported(Scrub::new())
    }
}

impl Exported {
    /// Learn the values the stores handed out since the last call, and on a
    /// public runtime the subjects its code declares.
    pub fn refresh(&mut self) {
        self.0.refresh();
    }

    /// A span's error: its first `most` characters, the cut marked, masked
    /// as the record masks an error; on a public runtime, its kind only, as
    /// the record keeps it.
    pub fn error(&self, error: &str, most: usize) -> String {
        if self.0.public.is_some() {
            return public_error(error);
        }
        match error.char_indices().nth(most) {
            Some((cut, _)) => shown_error(&self.0, &format!("{}{CUT_MARK}", &error[..cut])),
            None => shown_error(&self.0, error),
        }
    }

    /// An attribute as the record writes it: a text masked, the subject as
    /// the record shows it. None for a text a public record keeps none of.
    pub fn attr<'a>(&self, key: &str, value: &'a Attr) -> Option<Cow<'a, Attr>> {
        if !keeps(&self.0, key, value) {
            return None;
        }
        let Attr::Str(text) = value else { return Some(Cow::Borrowed(value)) };
        let mut out = String::with_capacity(text.len() + 16);
        if key == SUBJECT_ATTR {
            write_subject(&mut out, text, &self.0);
        } else if key == UNIT_ATTR {
            self.0.write_name(&mut out, text, usize::MAX);
        } else {
            self.0.write_attr(&mut out, value);
        }
        let shown: String = serde_json::from_str(&out).unwrap_or_else(|_| TAKEN_OUT.to_string());
        Some(if shown == *text { Cow::Borrowed(value) } else { Cow::Owned(Attr::Str(shown)) })
    }
}

/// What a record past [`HOP_MAX`] leaves out, the first first, until it fits.
const CUT_ORDER: [&str; 5] = ["emit_options", "emits", "envelope", "input", "steps"];

/// One record, [`HOP_MAX`] bytes at most as far as its parts allow: it says
/// in `cut` which were left out.
fn render(span: &Span, extras: &Extras, scrub: &Scrub) -> String {
    let mut out = render_without(span, extras, scrub, &[]);
    let mut cut = 1;
    while out.len() > HOP_MAX && cut <= CUT_ORDER.len() {
        out = render_without(span, extras, scrub, &CUT_ORDER[..cut]);
        cut += 1;
    }
    out
}

fn render_without(span: &Span, extras: &Extras, scrub: &Scrub, cut: &[&str]) -> String {
    let kept = |part: &str| !cut.contains(&part);
    let mut out = String::with_capacity(512 + if cut.is_empty() { extras.weight() } else { 0 });
    let mut subjects = Subjects::default();
    let _ = write!(
        out,
        r#"{{"trace_id":"{:032x}","span_id":"{:016x}","parent_id":"#,
        span.trace_id, span.span_id
    );
    match span.parent {
        Some(p) => {
            let _ = write!(out, r#""{p:016x}""#);
        }
        None => out.push_str("null"),
    }
    out.push_str(r#","unit":"#);
    json_string(&mut out, &span.name);
    out.push_str(r#","kind":"#);
    json_string(&mut out, span.kind.label());
    let _ = write!(
        out,
        r#","start_us":{},"duration_us":{},"ok":{}"#,
        (span.start_nanos / 1_000) as u64,
        (span.end_nanos.saturating_sub(span.start_nanos) / 1_000) as u64,
        span.error.is_none()
    );
    out.push_str(r#","error":"#);
    match &span.error {
        Some(e) if scrub.public.is_some() => json_string(&mut out, &public_error(e)),
        Some(e) => scrub.write_error(&mut out, e),
        None => out.push_str("null"),
    }
    out.push_str(r#","subject":"#);
    match span.attrs.iter().find(|(key, _)| *key == SUBJECT_ATTR) {
        Some((_, value)) => subjects.write_attr(&mut out, value, scrub),
        None => out.push_str("null"),
    }
    out.push_str(r#","emits":["#);
    for (i, subject) in distinct(&extras.emits).enumerate().take(if kept("emits") { EMITS_MAX } else { 0 }) {
        if i > 0 {
            out.push(',');
        }
        subjects.write(&mut out, subject, scrub);
    }
    out.push_str(r#"],"answer":"#);
    match &extras.answer {
        Some(a) => answer(&mut out, a, scrub),
        None => out.push_str("null"),
    }
    out.push_str(r#","attributes":{"#);
    let attrs = span.attrs.iter().filter(|(key, value)| keeps(scrub, key, value));
    for (i, (key, value)) in attrs.enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_string(&mut out, key);
        out.push(':');
        match value {
            _ if *key == SUBJECT_ATTR => subjects.write_attr(&mut out, value, scrub),
            Attr::Str(unit) if *key == UNIT_ATTR => scrub.write_name(&mut out, unit, usize::MAX),
            _ => scrub.write_attr(&mut out, value),
        }
    }
    out.push('}');
    if let Some(steps) = extras.steps.as_ref().filter(|_| kept("steps")) {
        write_steps(&mut out, steps, scrub, &mut subjects);
        write_services(&mut out, steps.services());
    }
    if let Some(input) = extras.input.as_ref().filter(|_| kept("input")) {
        out.push_str(r#","input":"#);
        payload(&mut out, input, scrub);
    }
    // what a key or a header holds is the event's text, which a public
    // record keeps none of (ADR-0041)
    if scrub.public.is_none() {
        if let Some(options) = extras.options.as_ref().filter(|_| kept("emit_options")) {
            write_options(&mut out, options, &span.name, scrub);
        }
        if let Some(envelope) = extras.envelope.as_ref().filter(|e| !e.is_empty() && kept("envelope")) {
            out.push_str(r#","envelope":"#);
            write_shown(&mut out, &headers_masked(envelope.to_kept()), scrub);
        }
    }
    if scrub.public.is_some() {
        out.push_str(r#","public":true"#);
    }
    if !cut.is_empty() {
        let there = |part: &&&str| match **part {
            "emit_options" => extras.options.is_some(),
            "emits" => !extras.emits.is_empty(),
            "envelope" => extras.envelope.is_some(),
            "input" => extras.input.is_some(),
            _ => extras.steps.is_some(),
        };
        out.push_str(r#","cut":["#);
        for (i, part) in cut.iter().filter(there).enumerate() {
            if i > 0 {
                out.push(',');
            }
            json_string(&mut out, part);
        }
        out.push(']');
    }
    out.push('}');
    out
}

/// The options of a run's emits, with their ids (ADR-0042, ADR-0043):
/// `"emit_options":[{"emit":n,"id":…,"duplicate":true,"key":…,"headers":{…},"time":…}]`,
/// for each emit that has an id or options, the first `EMITS_MAX`;
/// `duplicate` when the stream dropped it for one it holds. Masked as a
/// request's headers and a payload are (ADR-0039, ADR-0017): a header whose
/// name reads as a credential's, or a key named as one, shows `<masked>`.
fn write_options(out: &mut String, options: &EmitOptions, unit: &str, scrub: &Scrub) {
    out.push_str(r#","emit_options":["#);
    let unit = options.unit.as_deref().unwrap_or(unit);
    let mut set = options.options.iter().peekable();
    let mut first = true;
    let mut shown = String::new();
    for n in 0..options.count.min(EMITS_MAX) {
        while set.peek().is_some_and(|(i, _)| *i < n) {
            set.next();
        }
        let own = set.peek().filter(|(i, _)| *i == n).map(|(_, e)| e);
        if own.is_none() && options.ids.is_none() {
            continue;
        }
        if !first {
            out.push(',');
        }
        first = false;
        out.push_str(r#"{"emit":"#);
        push_u64(out, n as u64);
        if let Some(ids) = &options.ids {
            out.push_str(r#","id":"#);
            let number = options.numbers.get(n).copied().unwrap_or(n);
            json_string(out, &emit_id(ids, number, unit, options.hashes.get(n).copied().unwrap_or_default()));
        }
        if options.duplicates.contains(&n) {
            out.push_str(r#","duplicate":true"#);
        }
        if let Some(own) = own {
            // the doc's fields, masked as a payload is, after the emit's own
            shown.clear();
            write_shown(&mut shown, &headers_masked(own.to_kept()), scrub);
            match shown.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                Some("") => {}
                Some(fields) => {
                    out.push(',');
                    out.push_str(fields);
                }
                None => {
                    out.push_str(r#","options":"#);
                    out.push_str(&shown);
                }
            }
        }
        out.push('}');
    }
    out.push(']');
}

/// The id of an emit (ADR-0043): its message (`<stream>:<sequence>`,
/// `ids`), its number, the unit, and the hash of what it published (subject,
/// payload, options), 16 hex digits. The number of a flow's emit is its place
/// among the run's, in the order of the script's lines; that of a detect
/// unit's alert is its place among the message's alerts with the same hash. A
/// run that takes another branch at a redelivery publishes other emits, which
/// other ids name: only a true copy is dropped.
pub fn emit_id(ids: &str, number: usize, unit: &str, hash: u64) -> String {
    format!("{ids}:{number}:{unit}:{hash:016x}")
}

/// An envelope's doc ([`Envelope::to_kept`]) with the value of each header
/// whose name reads as a credential's masked, as a request's headers are
/// (ADR-0039): the payload's masks that follow (ADR-0017) read a key's name,
/// and `Cookie` or `X-Session-Id` is none they know.
pub fn headers_masked(mut kept: Value) -> Value {
    if let Some(headers) = kept.get_mut("headers").and_then(Value::as_object_mut) {
        for (name, value) in headers.iter_mut() {
            if crate::secrets::header_carries_credential(name) {
                *value = Value::String(MASKED.into());
            }
        }
    }
    // each value of a name set twice, as a dead letter keeps them
    if let Some(repeats) = kept.get_mut("repeats").and_then(Value::as_array_mut) {
        for pair in repeats.iter_mut().filter_map(Value::as_array_mut) {
            if pair.first().and_then(Value::as_str).is_some_and(crate::secrets::header_carries_credential) {
                pair.iter_mut().skip(1).for_each(|value| *value = Value::String(MASKED.into()));
            }
        }
    }
    kept
}

/// A doc of the runtime's making, written as JSON and masked as a payload is
/// (ADR-0017); one that a value handed out spans is taken out whole.
fn write_shown(out: &mut String, doc: &Value, scrub: &Scrub) {
    let bytes = serde_json::to_vec(doc).unwrap_or_default();
    if scrub.spans_json(&bytes) || !scrubbed_json(&bytes, out, scrub, 0) {
        json_string(out, TAKEN_OUT);
    }
}

/// The statements a run went through, in order: `{"line":n}` for each, with
/// the service it is in when it is not the flow's own, the subject an `emit`
/// sent to, the status a flow's `respond` set, and an invoked service's version
/// where it starts. `{"skipped":n}` stands for the statements that ran
/// between the first ones kept and the last. The statement a failed run
/// ended on, the last step, says `"failed":true`; one that failed and a
/// `catch` took, `"caught":true`.
fn write_steps<'a>(out: &mut String, steps: &'a Steps, scrub: &Scrub, subjects: &mut Subjects<'a>) {
    let failed_at = if steps.failed() { steps.len().checked_sub(1) } else { None };
    let mut one = |out: &mut String, step: &'a Step, at: usize| {
        out.push('{');
        // checked identifiers, `package:service`: no event data reaches them
        if let Some(service) = &step.service {
            out.push_str(r#""service":"#);
            json_string(out, service);
            out.push(',');
        }
        match &step.what {
            What::Line(line) => {
                out.push_str(r#""line":"#);
                push_u64(out, u64::from(*line));
            }
            What::Emit(line, subject) => {
                out.push_str(r#""line":"#);
                push_u64(out, u64::from(*line));
                out.push_str(r#","emit":"#);
                subjects.write(out, subject, scrub);
            }
            What::Respond(line, status) => {
                out.push_str(r#""line":"#);
                push_u64(out, u64::from(*line));
                out.push_str(r#","respond":"#);
                scrub.write_number(out, format_args!("{status}"));
            }
            What::Enter(version) => {
                // a hash of the service's source, computed here
                out.push_str(r#""version":"#);
                json_string(out, version);
            }
            What::Kept(version, age_ms) => {
                out.push_str(r#""version":"#);
                json_string(out, version);
                // an age on the clock, which holds nothing of the event
                out.push_str(r#","kept":{"age_ms":"#);
                push_u64(out, *age_ms);
                out.push('}');
            }
            What::Caught(line) => {
                out.push_str(r#""line":"#);
                push_u64(out, u64::from(*line));
                out.push_str(r#","caught":true"#);
            }
        }
        if failed_at == Some(at) && !matches!(step.what, What::Enter(_) | What::Kept(..)) {
            out.push_str(r#","failed":true"#);
        }
        out.push('}');
    };
    out.push_str(r#","steps":["#);
    let head = steps.head().len();
    for (i, step) in steps.head().iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        one(out, step, i);
    }
    if steps.skipped() > 0 {
        let _ = write!(out, r#",{{"skipped":{}}}"#, steps.skipped());
    }
    for (i, step) in steps.tail().enumerate() {
        out.push(',');
        one(out, step, head + i);
    }
    out.push(']');
}

/// The services a run invoked, each with the version of its source: names
/// the runtime checked and hashes it computed, written as they are.
fn write_services(out: &mut String, services: &[(std::sync::Arc<str>, std::sync::Arc<str>)]) {
    if services.is_empty() {
        return;
    }
    out.push_str(r#","services":{"#);
    for (i, (name, version)) in services.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_string(out, name);
        out.push(':');
        json_string(out, version);
    }
    out.push('}');
}

/// A number, with none of the formatting machinery: a record writes one for
/// each step.
fn push_u64(out: &mut String, mut n: u64) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push_str(std::str::from_utf8(&digits[at..]).unwrap_or("0"));
}

/// The subjects in the order first emitted, each once, `EMITS_MAX` at most.
fn distinct(subjects: &[String]) -> impl Iterator<Item = &String> {
    let small = subjects.len() <= 16;
    let mut seen = HashSet::new();
    subjects
        .iter()
        .enumerate()
        .filter(move |(i, s)| if small { !subjects[..*i].contains(s) } else { seen.insert(s.as_str()) })
        .map(|(_, s)| s)
        .take(EMITS_MAX)
}

/// A trace id as the record's subjects spell it, 32 lowercase hex digits, or
/// None for anything else (the all-zero id included, which no trace has).
pub fn trace_key(id: &str) -> Option<String> {
    let id = id.trim().to_ascii_lowercase();
    let hex = id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit());
    (hex && id.bytes().any(|b| b != b'0')).then_some(id)
}

/// What one view of a trace gives.
pub struct Trace {
    /// The hops shown, in the order they started.
    pub hops: Vec<Value>,
    pub in_record: u64,
    /// Those that failed, shown or not, among the hops read.
    pub failed: u64,
    /// How many hops were read, when the view stopped before the trace's end.
    pub read: Option<u64>,
}

/// What a view of a trace gives at most: hops, and bytes of their records.
#[derive(Clone, Copy)]
pub struct Most {
    pub hops: usize,
    pub bytes: usize,
}

/// Records by when their hop started, then by the order they were read in.
#[derive(Default)]
struct Side {
    records: BTreeMap<(u64, u64), Vec<u8>>,
    bytes: usize,
}

impl Side {
    fn put(&mut self, key: (u64, u64), record: Vec<u8>) {
        self.bytes += record.len();
        self.records.insert(key, record);
    }

    fn out(&mut self, one: Option<((u64, u64), Vec<u8>)>) -> Option<((u64, u64), Vec<u8>)> {
        self.bytes -= one.as_ref().map_or(0, |(_, record)| record.len());
        one
    }

    fn pop_first(&mut self) -> Option<((u64, u64), Vec<u8>)> {
        let one = self.records.pop_first();
        self.out(one)
    }

    fn pop_last(&mut self) -> Option<((u64, u64), Vec<u8>)> {
        let one = self.records.pop_last();
        self.out(one)
    }
}

/// The first and the last of the records put in: what is between them is
/// dropped as it comes.
struct Ends {
    most: Most,
    first: Side,
    last: Side,
}

impl Ends {
    fn new(most: Most) -> Ends {
        Ends { most, first: Side::default(), last: Side::default() }
    }

    fn put(&mut self, key: (u64, u64), record: Vec<u8>) {
        let Most { hops, bytes } = self.most;
        self.first.put(key, record);
        while self.first.records.len() > hops.div_ceil(2) || self.first.bytes > bytes / 2 {
            let Some((key, record)) = self.first.pop_last() else { return };
            self.last.put(key, record);
        }
        while self.last.records.len() > hops / 2 || self.last.bytes > bytes / 2 {
            self.last.pop_first();
        }
    }

    /// Put into `shown` the first and the last of them that `shown` has room
    /// for.
    fn take(self, shown: &mut Side) {
        let Ends { most, first: mut all, last } = self;
        for (key, record) in last.records {
            all.put(key, record);
        }
        for n in 0.. {
            let next = if n % 2 == 0 { all.pop_first() } else { all.pop_last() };
            let Some((key, record)) = next else { return };
            if shown.records.len() == most.hops || shown.bytes + record.len() > most.bytes {
                return;
            }
            shown.put(key, record);
        }
    }
}

/// The hops of a trace as they are read, those that failed kept before the
/// others.
struct Picked {
    hops: u64,
    failed: u64,
    bad: Ends,
    good: Ends,
}

/// What [`Picked`] reads of a record: a record is data anyone on the bus
/// could write, so each field is taken as it comes.
#[derive(Deserialize)]
struct Head {
    ok: Option<Value>,
    start_us: Option<Value>,
    public: Option<Value>,
}

impl Picked {
    fn new(most: Most) -> Picked {
        Picked { hops: 0, failed: 0, bad: Ends::new(most), good: Ends::new(most) }
    }

    fn put(&mut self, record: &[u8], public: bool) {
        let Ok(head) = serde_json::from_slice::<Head>(record) else { return };
        if public && head.public != Some(Value::Bool(true)) {
            return;
        }
        let key = (head.start_us.and_then(|v| v.as_u64()).unwrap_or(0), self.hops);
        self.hops += 1;
        if head.ok == Some(Value::Bool(false)) {
            self.failed += 1;
            self.bad.put(key, record.to_vec());
        } else {
            self.good.put(key, record.to_vec());
        }
    }

    /// The records shown, in the order of their times.
    fn shown(self) -> Vec<Vec<u8>> {
        let mut shown = Side::default();
        self.bad.take(&mut shown);
        self.good.take(&mut shown);
        shown.records.into_values().collect()
    }
}

/// The recorded hops of one trace, `most` at most: those that failed, then
/// the first and the last ones. An unknown id gives none.
pub fn read(js: &bus::JetStream, trace_id: &str, most: Most) -> Result<Trace, String> {
    let key = trace_key(trace_id).ok_or("a trace id is 32 hexadecimal digits")?;
    let name = names::stream_of(js, kind())?;
    let mut picked = Picked::new(most);
    let public = crate::public::on();
    let (read, unread) = of_traces(js, name, std::slice::from_ref(&key), |record| picked.put(record, public))?;
    let (in_record, failed) = (picked.hops + unread, picked.failed);
    let scrub = shown().again();
    let hops = picked.shown().into_iter().filter_map(|record| {
        let mut hop = serde_json::from_slice::<Value>(&record).ok()?;
        masked_now(&mut hop, &scrub);
        Some(hop)
    });
    Ok(Trace { hops: hops.collect(), in_record, failed, read: (unread > 0).then_some(read) })
}

/// Give `put` the records of the traces `keys`, in the order the stream holds
/// them, `READ_MAX` of them and `READ_WITHIN` at most. How many were given,
/// and how many are left behind.
fn of_traces(js: &bus::JetStream, name: &str, keys: &[String], mut put: impl FnMut(&[u8])) -> Result<(u64, u64), String> {
    let (began, mut read, mut unread) = (Instant::now(), 0u64, 0u64);
    // no subject filter at all would read every trace
    if keys.is_empty() {
        return Ok((0, 0));
    }
    for filter in names::here().filters(kind()) {
        let filters: Vec<String> = keys.iter().map(|key| filter.replace('>', key)).collect();
        let sub = js.pull_ephemeral(
            name,
            &bus::EphemeralConfig {
                filters: &filters.iter().map(String::as_str).collect::<Vec<_>>(),
                start: bus::Start::Seq(1),
                inactive_threshold: Duration::from_secs(30),
            },
        )?;
        // how many of them are behind the last one read
        let mut behind = 0;
        loop {
            let round: Vec<bus::Message> = sub.round()?.collect();
            if round.is_empty() {
                break;
            }
            for message in &round {
                behind = message.delivery().map_or(0, |d| d.more);
                read += 1;
                put(&message.data);
            }
            if behind == 0 || read >= READ_MAX || began.elapsed() >= READ_WITHIN {
                break;
            }
        }
        unread += behind;
    }
    Ok((read, unread))
}

/// Why the record is not kept, while its stream cannot be made.
static NOT_KEPT: Mutex<Option<String>> = Mutex::new(None);

pub fn not_kept() -> Option<String> {
    let why = NOT_KEPT.lock().unwrap_or_else(PoisonError::into_inner).clone()?;
    Some(format!("the trace record is not kept: {why}"))
}

/// What a search found.
pub struct Found {
    /// The newest `limit` traces that mention the text.
    pub traces: Vec<Value>,
    /// The traces that mention it, whatever the limit.
    pub found: usize,
    /// The hops read, which are the window only when the stream holds that
    /// many.
    pub searched: u64,
    /// Those of them whose message the record keeps the start of.
    pub cut: u64,
    /// The hops of the traces listed that the judgement did not read.
    pub unread: u64,
}

/// What a record says when it keeps the start of its message ([`payload`]).
const CUT_INPUT: &[u8] = br#""input":{"truncated":true,"bytes":"#;

/// What a search keeps of the hops it reads.
struct Hits<'a> {
    needle: &'a str,
    scrub: Shown,
    /// By trace, the newest hop that mentions the text, with its place.
    found: HashMap<String, (u64, Value)>,
    searched: u64,
    cut: u64,
}

impl<'a> Hits<'a> {
    fn new(needle: &'a str, scrub: Shown) -> Self {
        Hits { needle, scrub, found: HashMap::new(), searched: 0, cut: 0 }
    }

    /// One record, in the order of the stream.
    fn put(&mut self, record: &[u8], seq: u64) {
        self.searched += 1;
        if contains(record, CUT_INPUT) {
            self.cut += 1;
        }
        // JSON escapes a quote or a backslash, so the bytes cannot show those.
        let quick = !self.needle.contains(['"', '\\']);
        if quick && !contains(record, self.needle.as_bytes()) {
            return;
        }
        let Ok(mut hop) = serde_json::from_slice::<Value>(record) else { return };
        masked_now(&mut hop, &self.scrub);
        if !shown_to_the_public(&hop) || !mentions(&hop, self.needle) {
            return;
        }
        let trace = key_of(&hop["trace_id"]).unwrap_or_default();
        // forward through the stream: the later match is the newer one
        self.found.insert(trace, (seq, hop));
    }

    /// The newest `limit` of the hops found, one a trace.
    fn newest(&mut self, limit: usize) -> Vec<Value> {
        let mut hits: Vec<&(u64, Value)> = self.found.values().collect();
        hits.sort_by_key(|(seq, _)| Reverse(*seq));
        hits.into_iter().take(limit).map(|(_, hop)| hop.clone()).collect()
    }
}

/// The key of the trace a record names, however it writes the id.
fn key_of(trace_id: &Value) -> Option<String> {
    trace_id.as_str().and_then(trace_key)
}

/// What the judgement of a trace reads of a hop: a record is data anyone on
/// the bus could write, so each field is taken as it comes.
#[derive(Deserialize, Default)]
#[serde(default)]
struct Tried {
    trace_id: Value,
    span_id: Value,
    unit: Value,
    kind: Value,
    ok: Value,
    error: Value,
    start_us: Value,
    attributes: Value,
    public: Value,
}

/// An event judged from its hops by the panel's rule (`messagesOf`): of each
/// message a unit took, the last attempt decides, and the event failed when
/// that of one did. A call of a service says nothing: the hop that made it
/// does.
#[derive(Default)]
struct Judged {
    messages: HashMap<String, Attempts>,
}

struct Attempts {
    first: u64,
    last: (u64, u64),
    /// The unit and the error of the last attempt, when it failed.
    failed: Option<(Value, Value)>,
}

impl Judged {
    fn put(&mut self, hop: &Tried) {
        if hop.kind == "internal" {
            return;
        }
        // a dead letter's replay is the message that died
        let attrs = &hop.attributes;
        let message = [&attrs["vejas.replay_of"], &attrs["messaging.message.id"]].into_iter().find_map(Value::as_str);
        let key = match message {
            Some(id) => format!("{}|m{id}", hop.unit),
            None => format!("{}|s{}", hop.unit, hop.span_id),
        };
        let at = (hop.start_us.as_u64().unwrap_or(0), attrs["vejas.delivery.attempt"].as_u64().unwrap_or(0));
        let failed = (hop.ok == false).then(|| (hop.unit.clone(), hop.error.clone()));
        let tried = self.messages.entry(key).or_insert(Attempts { first: at.0, last: at, failed: None });
        tried.first = tried.first.min(at.0);
        if at >= tried.last {
            tried.last = at;
            tried.failed = failed;
        }
    }

    /// The unit and the error of the first message that failed.
    fn failed(&self) -> Option<&(Value, Value)> {
        let failed = self.messages.iter().filter(|(_, m)| m.failed.is_some());
        failed.min_by_key(|(key, m)| (m.first, key.as_str())).and_then(|(_, m)| m.failed.as_ref())
    }
}

/// The traces with a hop that mentions `needle` in its payload, subject, unit,
/// emits, error or answer, or in the name of the tool it ran or its caller's
/// trace id, newest first, at most `limit`, each judged from all
/// its hops ([`Judged`]). A scan of the last `window` hops of the stream: an
/// operator's or an agent's question, never the hot path. The ids and the
/// timings of a record are not searched, so a number finds the order that
/// carries it and not a timestamp that happens to.
pub fn search(js: &bus::JetStream, needle: &str, limit: usize, window: u64) -> Result<Found, String> {
    let needle = needle.trim();
    if needle.is_empty() {
        return Err("nothing to search for".into());
    }
    let name = names::stream_of(js, kind())?;
    let state = js.stream_state(name)?;
    let mut hits = Hits::new(needle, shown().again());
    if state.messages == 0 {
        return Ok(Found { traces: Vec::new(), found: 0, searched: 0, cut: 0, unread: 0 });
    }
    let window = window.clamp(1, SEARCH_WINDOW);
    let start = state.last_seq.saturating_sub(window - 1).max(state.first_seq).max(1);
    for filter in names::here().filters(kind()) {
        let sub = js.pull_ephemeral(
            name,
            &bus::EphemeralConfig {
                filters: &[&filter],
                start: bus::Start::Seq(start),
                inactive_threshold: Duration::from_secs(30),
            },
        )?;
        loop {
            let round: Vec<bus::Message> = sub.round()?.collect();
            if round.is_empty() {
                break;
            }
            for m in &round {
                hits.put(&m.data, m.delivery().map(|d| d.stream_seq).unwrap_or(0));
            }
            if hits.searched >= window {
                break;
            }
        }
    }
    // the traces listed, and they alone, are read whole, by their ids
    let listed = hits.newest(limit);
    let mut judged: HashMap<String, Judged> = HashMap::new();
    for hop in &listed {
        let Some(key) = key_of(&hop["trace_id"]) else { continue };
        // judged from this hop at least, however far the reading gets
        if let Ok(tried) = Tried::deserialize(hop) {
            judged.entry(key).or_default().put(&tried);
        }
    }
    // each once: the bus refuses filters that overlap
    let keys: Vec<String> = judged.keys().cloned().collect();
    let public = crate::public::on();
    let (_, unread) = of_traces(js, name, &keys, |record| {
        let Ok(hop) = serde_json::from_slice::<Tried>(record) else { return };
        if public && hop.public != true {
            return;
        }
        if let Some(trace) = key_of(&hop.trace_id).and_then(|key| judged.get_mut(&key)) {
            trace.put(&hop);
        }
    })?;
    let traces = listed
        .iter()
        .map(|hop| {
            let failed = key_of(&hop["trace_id"]).and_then(|key| judged.get(&key)?.failed());
            let failed = failed.map(|(unit, error)| {
                let mut shown = json!({"unit": unit, "error": error});
                masked_now(&mut shown, &hits.scrub);
                shown
            });
            summary(hop, failed)
        })
        .collect();
    Ok(Found { traces, found: hits.found.len(), searched: hits.searched, cut: hits.cut, unread })
}

/// Whether `needle` is in `haystack`, in a time that grows with the two, not
/// with their product.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    memchr::memmem::find(haystack, needle).is_some()
}

fn mentions(hop: &Value, needle: &str) -> bool {
    let text = |v: &Value| v.as_str().is_some_and(|s| s.contains(needle));
    ["unit", "subject", "error", "answer"].iter().any(|k| text(&hop[*k]))
        || ["vejas.tool", "vejas.caller.trace_id"].iter().any(|k| text(&hop["attributes"][*k]))
        || hop["emits"].as_array().is_some_and(|a| a.iter().any(text))
        || match &hop["input"] {
            Value::Null => false,
            Value::String(s) => s.contains(needle),
            other => other.to_string().contains(needle),
        }
}

/// The hop a search found, for a list of traces, with what the whole trace
/// says of its event: `failed` the unit and the error, when one failed.
fn summary(hop: &Value, failed: Option<Value>) -> Value {
    let mut out = json!({
        "trace_id": hop["trace_id"],
        "span_id": hop["span_id"],
        "unit": hop["unit"],
        "subject": hop["subject"],
        "ok": failed.is_none(),
        "error": Value::Null,
        "start_us": hop["start_us"],
    });
    if let Some(mut failed) = failed {
        out["failed"] = failed["unit"].take();
        out["error"] = failed["error"].take();
    }
    out
}

#[cfg(test)]
mod tests {
    /// The test process starts no record; a queue of one stands for a full one.
    #[test]
    fn a_hop_the_record_does_not_take_is_said_and_counted() {
        assert_eq!(keep(span(), Extras::new()), Err("it is off"));
        let (tx, rx) = sync_channel(1);
        let before = counters().1;
        // one the sampler left out is taken like any other
        let unsampled = Span { sampled: false, ..span() };
        assert_eq!(queue(&tx, unsampled, Extras::new()), Ok(()));
        assert_eq!(queue(&tx, span(), Extras::new()), Err("its queue is full"));
        assert!(counters().1 > before);
        assert!(rx.try_recv().is_ok() && rx.try_recv().is_err());
    }

    use super::*;
    use crate::metrics::Kind;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> =
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k: &str| map.get(k).cloned()
    }

    #[test]
    fn a_hop_read_back_is_masked_with_the_values_of_now() {
        let value = "read-back-value-41ad";
        let mut hop = json!({
            "trace_id": "ab".repeat(16), "span_id": "cd".repeat(8), "unit": "flow:a", "start_us": 12,
            "subject": format!("vx.{value}"), "emits": [format!("vx.out.{value}")],
            "error": format!("refused {value}"), "answer": format!("202 {value}"),
            "steps": [{"line": 3, "emit": format!("vx.out.{value}")}],
            "attributes": {"messaging.destination.name": format!("vx.{value}")},
            "input": {"password": "kept-as-written", "note": format!("see {value}")},
        });
        crate::secrets::hand_out(value);
        masked_now(&mut hop, &shown().again());
        assert!(!hop.to_string().contains(value), "{hop}");
        assert_eq!(hop["trace_id"], "ab".repeat(16));
        assert_eq!((hop["start_us"].as_u64(), hop["unit"].as_str()), (Some(12), Some("flow:a")));
        assert_eq!(hop["input"]["password"], "kept-as-written", "no rule on names a second time");
    }

    #[test]
    fn the_record_is_on_by_default_and_bounded() {
        let c = config(env(&[])).unwrap();
        assert_eq!(
            c,
            Config {
                payloads: true,
                max_hops: 100_000,
                max_bytes: 256 * 1024 * 1024,
                max_age: Duration::from_secs(7 * 24 * 3600),
            }
        );
        let s = stream(&c);
        assert_eq!(s.subjects, vec!["vxtrace.>".to_string()]);
        assert_eq!((s.max_msgs, s.max_bytes), (100_000, 256 * 1024 * 1024));
        assert_eq!(s.discard, bus::Discard::Old);
    }

    #[test]
    fn the_environment_turns_it_off_or_tunes_it() {
        assert_eq!(config(env(&[("VEJAS_TRACES", "off")])), None);
        assert_eq!(config(env(&[("VEJAS_TRACES", " FALSE ")])), None);
        let c = config(env(&[
            ("VEJAS_TRACES", "on"),
            ("VEJAS_TRACES_PAYLOADS", "off"),
            ("VEJAS_TRACES_MAX_HOPS", "5000"),
            ("VEJAS_TRACES_MAX_BYTES", "-3"),
            ("VEJAS_TRACES_MAX_AGE_SECS", "3600"),
        ]))
        .unwrap();
        assert!(!c.payloads);
        assert_eq!(c.max_hops, 5000);
        // not a positive number: the default stands
        assert_eq!(c.max_bytes, 256 << 20);
        assert_eq!(c.max_age, Duration::from_secs(3600));
        // a value that is neither on nor off leaves it on
        assert!(config(env(&[("VEJAS_TRACES", "maybe")])).is_some());
    }

    #[test]
    fn an_emits_options_are_shown_with_its_id_and_masked() {
        let options = EmitOptions {
            ids: Some("VEJAS:42".into()), unit: None,
            numbers: vec![],
            hashes: vec![0x1f, 0xab_cdef_0123_4567, 7],
            duplicates: vec![2],
            count: 3,
            options: vec![(
                1,
                Envelope {
                    key: Some("customer-7".into()),
                    headers: vec![
                        ("Authorization".into(), "Bearer s3cr3t-token".into()),
                        ("eventType".into(), "order.accepted".into()),
                        // names the payload's key masks do not know (ADR-0039 reads them)
                        ("Cookie".into(), "session=SESS-111aaa".into()),
                        ("X-Session-Id".into(), "SESS-111aaa".into()),
                        ("Ocp-Apim-Subscription-Key".into(), "APIM-222bbb".into()),
                        ("x-functions-key".into(), "FUNC-333ccc".into()),
                        ("X-Access-Key".into(), "ACC-444ddd".into()),
                    ],
                    time: Some(1_795_774_500_123),
                    ..Envelope::default()
                },
            )],
        };
        let given = Envelope {
            repeats: Vec::new(),
            key: Some("in-key".into()),
            headers: vec![("x-api-key".into(), "k-123".into()), ("x-correlation-id".into(), "c-1".into()), ("X-AuthToken".into(), "camel-999".into())],
            time: None,
            id: Some("VEJAS:41:0:flow:upstream:00000000000000ff".into()),
            implicit: false,
            time_from_field: false,
        };
        let extras = Extras::new().options(Some(options)).envelope(Some(given));
        let r = rendered(&span(), extras, &[]);
        let shown = r["emit_options"].as_array().unwrap();
        assert_eq!(shown.len(), 3, "every emit has its id: {r}");
        assert_eq!(shown[0], json!({"emit": 0, "id": "VEJAS:42:0:flow:orders:000000000000001f"}));
        assert_eq!(shown[1]["key"], "customer-7");
        assert_eq!(shown[1]["time"], 1_795_774_500_123_i64);
        assert_eq!(shown[1]["headers"]["eventType"], "order.accepted");
        for name in ["Authorization", "Cookie", "X-Session-Id", "Ocp-Apim-Subscription-Key", "x-functions-key", "X-Access-Key"] {
            assert_eq!(shown[1]["headers"][name], MASKED, "{name}: {r}");
        }
        assert_eq!(shown[1]["id"], "VEJAS:42:1:flow:orders:00abcdef01234567");
        assert_eq!(shown[2], json!({"emit": 2, "id": "VEJAS:42:2:flow:orders:0000000000000007", "duplicate": true}));
        assert_eq!(r["envelope"]["key"], "in-key");
        assert_eq!(r["envelope"]["headers"]["x-api-key"], MASKED, "{r}");
        assert_eq!(r["envelope"]["headers"]["X-AuthToken"], MASKED, "camelCase reads as snake_case: {r}");
        assert_eq!(r["envelope"]["headers"]["x-correlation-id"], "c-1");
        let text = r.to_string();
        for secret in ["s3cr3t", "k-123", "SESS-111aaa", "APIM-222bbb", "FUNC-333ccc", "ACC-444ddd", "camel-999"] {
            assert!(!text.contains(secret), "{secret}: {text}");
        }
        // a detect unit's alerts say their number, whatever their place
        let alerts = EmitOptions { ids: Some("VEJAS:7".into()), unit: None, numbers: vec![0, 0, 1], hashes: vec![5, 6, 5], duplicates: vec![], count: 3, options: vec![] };
        let r = rendered(&span(), Extras::new().options(Some(alerts)), &[]);
        let ids: Vec<&str> = r["emit_options"].as_array().unwrap().iter().map(|o| o["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["VEJAS:7:0:flow:orders:0000000000000005", "VEJAS:7:0:flow:orders:0000000000000006", "VEJAS:7:1:flow:orders:0000000000000005"]);
        // no ids and no options: nothing to show
        let r = rendered(&span(), Extras::new().options(Some(EmitOptions { ids: None, unit: None, numbers: vec![], hashes: vec![], duplicates: vec![], count: 2, options: vec![] })), &[]);
        assert!(r.get("emit_options").is_none(), "{r}");
        // a public record keeps none of it: a key or a header is the event's text
        let mut sc = scrub(&[]);
        sc.public = Some(Declared::of(vec!["vx.>".into()]));
        let extras = Extras::new()
            .options(Some(EmitOptions {
                ids: Some("VEJAS:1".into()), unit: None,
                numbers: vec![],
                hashes: vec![1],
                duplicates: vec![0],
                count: 1,
                options: vec![(0, Envelope { key: Some("alice".into()), ..Envelope::default() })],
            }))
            .envelope(Some(Envelope { key: Some("alice".into()), ..Envelope::default() }));
        let out = render(&span(), &extras, &sc);
        assert!(!out.contains("alice") && !out.contains("emit_options") && !out.contains("envelope"), "{out}");
    }

    #[test]
    fn a_public_record_keeps_no_text_an_event_made() {
        let mut sc = scrub(&[]);
        sc.public = Some(Declared::of(vec!["vx.leaky.in".into(), "vx.done".into(), "vx.out.*".into(), "vx.>".into()]));
        let mut s = with_error(r#"emit subject must be a string, got {"pan":"4111111111111111"}"#);
        s.name = "flow:leaky".into();
        s.attrs = vec![
            ("vejas.unit", Attr::Str("flow:leaky".into())),
            ("messaging.destination.name", Attr::Str("vx.leaky.in".into())),
            ("vejas.remember.error", Attr::Str("seen: alice-SECRETDATA".into())),
            ("code.file.path", Attr::Str("flows/leaky.vjs".into())),
            ("vejas.delivery.attempt", Attr::Int(1)),
        ];
        let extras = Extras {
            options: None,
            envelope: None,
            emits: vec!["vx.done".into(), "vx.out.alice-SECRETDATA".into(), "elsewhere.alice-SECRETDATA".into()],
            input: None,
            answer: None,
            steps: Some(steps_of(vec![
                (None, What::Emit(3, "vx.out.alice-SECRETDATA".into())),
                (None, What::Emit(4, "nowhere-alice-SECRETDATA".into())),
            ])),
        };
        let out = render(&s, &extras, &sc);
        assert!(!out.contains("SECRETDATA") && !out.contains("4111"), "{out}");
        let r: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(r["error"], "failed");
        assert_eq!(r["subject"], "vx.leaky.in");
        assert_eq!(r["emits"], json!(["vx.done", "vx.out.*", COMPUTED]));
        assert_eq!(r["steps"][0]["emit"], "vx.out.*");
        assert_eq!(r["steps"][1]["emit"], COMPUTED);
        assert_eq!(r["attributes"]["vejas.unit"], "flow:leaky");
        assert_eq!(r["attributes"]["code.file.path"], "flows/leaky.vjs");
        assert_eq!(r["attributes"]["vejas.delivery.attempt"], 1);
        assert_eq!(r["public"], true);
        assert!(r["attributes"].get("vejas.remember.error").is_none(), "{out}");
        // a search reads what the record kept: it finds no data
        assert!(!mentions(&r, "4111111111111111") && !mentions(&r, "alice-SECRETDATA"));
        assert!(mentions(&r, "flow:leaky"));
        // the same hop, private, keeps what it did
        let private = render(&s, &extras, &scrub(&[]));
        assert!(private.contains("alice-SECRETDATA"), "{private}");
        let private: Value = serde_json::from_str(&private).unwrap();
        assert!(private.get("public").is_none(), "a private hop carries no public mark");
    }

    #[test]
    fn a_public_page_is_shown_only_the_hops_the_public_renderer_marked() {
        let marked = json!({"trace_id": "t", "public": true});
        for unmarked in [json!({"trace_id": "t"}), json!({"public": "true"}), json!({"public": 1}), json!(null)] {
            assert!(!kept_for(true, &unmarked), "{unmarked}");
            assert!(kept_for(false, &unmarked), "a private page reads every hop");
        }
        assert!(kept_for(true, &marked));
    }

    #[test]
    fn a_public_error_is_its_kind() {
        for (error, kind) in [
            ("HTTP 503: <html>upstream alice-SECRETDATA</html>", "HTTP 503"),
            ("HTTP 404", "HTTP 404"),
            ("HTTP 5000: x", "failed"),
            ("HTTP x03: y", "failed"),
            ("HEALTH_URL: timeout after 300 ms", "timed out"),
            ("the request timed out: alice", "timed out"),
            ("exec: exit 2: stderr alice-SECRETDATA", "failed"),
            ("emit subject \"vx.é\" is not a valid subject", "failed"),
            ("", "failed"),
        ] {
            assert_eq!(public_error(error), kind, "{error}");
        }
    }

    #[test]
    fn a_subject_falls_under_the_pattern_the_code_declares() {
        assert!(subject_matches("vx.out.*", "vx.out.a"));
        assert!(!subject_matches("vx.out.*", "vx.out.a.b"));
        assert!(!subject_matches("vx.out.*", "vx.out"));
        assert!(subject_matches("vx.>", "vx.a.b"));
        assert!(!subject_matches("vx.>", "vx"));
        assert!(subject_matches("vx.a", "vx.a"));
        assert!(!subject_matches("vx.a", "vx.ab"));
        let d = Declared::of(vec!["vx.>".into(), "vx.a.*".into()]);
        assert_eq!(d.shown("vx.a.b"), "vx.a.*");
        assert_eq!(d.shown("vx.c.d"), "vx.>");
        assert_eq!(d.shown("other"), COMPUTED);
    }

    #[test]
    fn a_public_record_keeps_no_payload_whatever_the_environment_says() {
        for asked in [None, Some("on"), Some("off"), Some("maybe")] {
            let vars: Vec<(&str, &str)> = asked.map(|v| ("VEJAS_TRACES_PAYLOADS", v)).into_iter().collect();
            let c = for_the_public(config(env(&vars)).unwrap());
            assert!(!c.payloads, "{asked:?}");
        }
        // the rest of the record's settings stay
        let c = for_the_public(config(env(&[("VEJAS_TRACES_MAX_HOPS", "5000")])).unwrap());
        assert_eq!(c.max_hops, 5000);
    }

    fn span() -> Span {
        Span {
            name: "flow:orders".into(),
            kind: Kind::Consumer,
            trace_id: 0x4bf92f3577b34da6a3ce929d0e0e4736,
            span_id: 0x00f067aa0ba902b7,
            parent: Some(0x1111111111111111),
            sampled: true,
            start_nanos: 1_764_118_847_112_345_000,
            end_nanos: 1_764_118_847_112_845_000,
            error: None,
            attrs: vec![
                ("vejas.unit", Attr::Str("flow:orders".into())),
                ("messaging.destination.name", Attr::Str("vx.orders.in".into())),
                ("vejas.delivery.attempt", Attr::Int(2)),
                ("vejas.dlq", Attr::Bool(false)),
                ("messaging.system", Attr::Static("nats")),
            ],
        }
    }

    fn scrub(secrets: &[&str]) -> Scrub {
        let mut s = Scrub::new();
        s.vault = Arc::new(Vault::of(&secrets.iter().map(|v| v.to_string()).collect::<Vec<_>>()));
        s
    }

    #[test]
    fn a_text_masked_before_may_hold_a_value_in_each_form_a_rule_reads() {
        use base64::Engine as _;
        let b64 = |text: &str| base64::engine::general_purpose::STANDARD.encode(text);
        // in each, one form alone finds the value: the text does not show
        // it as it is, but for the first
        let cases = [
            ("as it is", "Lit9-value-a7731", r#"{"note":"Lit9-value-a7731"}"#.to_string()),
            ("its start, which a cut text loses", "Hd9-value-e5512", r#"{"preview":"the start Hd9-va"}"#.to_string()),
            ("as JSON writes it in a string", "Q\"t9-value-h", r#"{"note":"Q\"t9-value-h"}"#.to_string()),
            ("behind a JSON escape", "Esc/9-value-b", r#"{"note":"Esc\\/9-value-b"}"#.to_string()),
            ("behind a %XX", "Pct/9-value-c", r#"{"url":"https://x/?t=Pct%2F9-value-c"}"#.to_string()),
            ("behind an entity", "Ent/9-value-d", r#"{"html":"Ent&#x2F;9-value-d"}"#.to_string()),
            ("in base64 under a key that says so", "Bsf-9-value-f", format!(r#"{{"data_base64":"{}"}}"#, b64("t Bsf-9-value-f"))),
            ("in an attachment's bytes", "Cbg-9-value-g", format!(r#"{{"contentBytes":"{}"}}"#, b64("t Cbg-9-value-g"))),
            ("as a float JSON reads it as", "1000000000000000000000003", r#"{"n":1e24}"#.to_string()),
        ];
        for (how, value, text) in &cases {
            assert!(scrub(&[value]).may_hold(text), "{how}: {text}");
            // and a text that holds it in none of them stays as it is: a
            // quote and a line break as JSON writes them, a `%` and an `&`
            // that start no escape, a backslash before no escape
            let none = r#"{"note":"nothing \"here\"\n","url":"https://x/?a=1&b=2 at 50%","path":"C:\\Users","n":[1,2.5]}"#;
            assert!(!scrub(&[value]).may_hold(none), "{how}");
        }
        assert!(Scrub { vault: Arc::new(Vault::Unusable), ..Scrub::new() }.may_hold("{}"), "values that could not be indexed");
        assert!(!Scrub::new().may_hold(r#"{"note":"x\\y%20&amp;"}"#), "no value");
    }

    #[test]
    fn a_value_that_holds_two_others_is_found_with_either_taken_out() {
        let (one, two) = ("Tw1-inner-value-0331", "Tw2-inner-value-0447");
        // what is left of it once both are taken out shows `PREFIX_MIN`
        // bytes of it or more (`shows_enough`)
        let outer = format!("Xx{one}Yy{two}Zz");
        let mut masks = scrub(&[one, two, &outer]);
        masks.learn_older_forms();
        let again = Scrub { names: false, ..masks.clone() };
        // as masks that knew one of the two, or both, left it
        for before in [format!("Xx{TAKEN_OUT}Yy{two}Zz"), format!("Xx{one}Yy{TAKEN_OUT}Zz"), format!("Xx{TAKEN_OUT}Yy{TAKEN_OUT}Zz")] {
            let mut out = String::new();
            again.write_text(&mut out, &before, false, usize::MAX);
            assert_eq!(out, format!("\"{TAKEN_OUT}\""), "{before}");
        }
    }

    #[test]
    fn a_text_masked_again_is_not_read_for_its_pairs() {
        // the rules on names masked it once and do not move: a text these
        // masks wrote is read again for the values handed out since only
        let masks = Scrub::new();
        let again = Scrub { names: false, ..masks.clone() };
        let text = "password=<masked>&token: <masked> https://u:<masked>@h";
        let passes = || PAIR_PASSES.with(|n| n.get());
        let before = passes();
        assert_eq!(again.scrubbed(text, false), text);
        assert_eq!(passes(), before, "a text masked again is read for its pairs");
        masks.scrubbed(text, false);
        assert!(passes() > before, "a text masked once is read for its pairs");
    }

    #[test]
    fn a_value_that_holds_another_is_found_as_older_masks_left_it() {
        let first = "Hk3-first-value-0071";
        let later = format!("conn=db;user=u;Pre-{first}-Post");
        let paired = format!("user=u&password=Pw7-{first}");
        let mut masks = scrub(&[first, &later, &paired]);
        masks.learn_older_forms();
        let again = Scrub { names: false, ..masks.clone() };
        // as masks that knew the first only left them, and as a first mask
        // shows them: taken out, or masked with a credential's value in it
        for (before, shown) in [
            (format!("conn=db;user=u;Pre-{TAKEN_OUT}-Post"), TAKEN_OUT),
            (format!("user=u&password={MASKED}"), MASKED),
        ] {
            assert!(masks.may_hold(&before), "{before}");
            let mut out = String::new();
            again.write_text(&mut out, &before, false, usize::MAX);
            assert_eq!(out, format!("\"{shown}\""), "{before}");
        }
    }

    /// `text` as masks that know `values`, and the forms older masks left of
    /// them, show it when they mask it again (`Shown::again`).
    fn masked_again(values: &[&str], text: &str, cut: bool) -> String {
        let mut masks = scrub(values);
        masks.learn_older_forms();
        Scrub { names: false, ..masks }.scrubbed(text, cut).into_owned()
    }

    #[test]
    fn a_value_an_error_cuts_short_is_masked_whole() {
        let value = "Kb31-brief-value-0031-abcdefghij";
        // as an error names a value (vjs.rs, `brief`): its JSON, cut at 120 bytes
        let head = json!(format!("{}{value}", "A".repeat(100))).to_string()[..120].to_string();
        assert!(head.ends_with("Kb31-brief-value-00"), "{head}");
        let brief = format!("{head}…");
        // at the end of an error, and inside one, the rest of it after
        for error in [format!("cannot read field \"f\" of {brief}"), format!("svc(q: {brief}, n: 1) answers from a system")] {
            let shown = shown_error(&scrub(&[value]), &error);
            assert!(!shown.contains("Kb31") && shown.contains(&format!("{TAKEN_OUT}…")), "{shown}");
        }
    }

    #[test]
    fn a_value_cut_inside_an_escape_goes_from_its_start() {
        let bs = '\\';
        // a quote JSON escapes, cut between its backslash and itself
        let shown = shown_error(&scrub(&["Kq33\"late-escape-0033"]), &format!("got \"AAAA Kq33{bs}…"));
        assert!(!shown.contains("Kq33"), "{shown}");
    }

    #[test]
    fn a_value_cut_short_is_found_as_its_escapes_read() {
        let bs = '\\';
        // its first character escaped, as JSON may write it
        let shown = shown_error(&scrub(&["Ke34-late-escaped-0034"]), &format!("got \"{bs}u004Be34-late-esc…, 1)"));
        assert!(!shown.contains("e34-late"), "{shown}");
    }

    #[test]
    fn a_value_whose_last_character_a_cut_split_goes_from_its_start() {
        // a character cut in two, as a lossy reading writes what is left of it
        let error = format!("HTTP 500: Kw35{}… (attempt 2)", char::REPLACEMENT_CHARACTER);
        let shown = shown_error(&scrub(&["Kw35é-late-wide-0035"]), &error);
        assert!(!shown.contains("Kw35"), "{shown}");
    }

    #[test]
    fn a_value_that_holds_a_cut_mark_is_found_across_it() {
        // cut after the mark it holds: its start runs across that mark
        let shown = shown_error(&scrub(&["Km36…held-mark-0036-tail"]), "got \"Km36…held-mark-0036…");
        assert!(!shown.contains("held-mark"), "{shown}");
    }

    #[test]
    fn what_lies_between_two_cut_marks_is_read_once() {
        // a value as long as a key file, and a text of marks a byte apart
        let long = format!("Kl37-{}", "x".repeat(4000));
        let text = "a…".repeat(4000);
        let before = PLACES_READ.with(|n| n.get());
        assert_eq!(scrub(&[long.as_str()]).scrubbed(&text, false), text);
        let read = PLACES_READ.with(|n| n.get()) - before;
        assert!(read <= text.len(), "{read} places read in a text of {} bytes", text.len());
    }

    #[test]
    fn a_value_a_rule_on_names_masked_in_part_is_found_as_it_left_it() {
        // a value in data before it was handed out, after a credential's key:
        // each rule masked it up to where it ends one, and left the rest
        let cases = [
            ("Kr18&tail-late-0018", "user=bob&password=Kr18&tail-late-0018"),
            // the line, which no other rule ends where it does
            ("Kc19 x;semi\nline-late-0019", "Authorization: Kc19 x;semi\nline-late-0019"),
            ("Kj20&x\"quote-late-0020", "{\"password\": \"Kj20&x\"quote-late-0020\""),
            ("Ks21)paren-late-0021", "{'password': Ks21)paren-late-0021}"),
            ("Kf22,comma flag-late-0022", "run --password Kf22,comma flag-late-0022: exit 2"),
            ("Kx23&y<tag-late-0023", "<password>Kx23&y<tag-late-0023"),
            ("bob:Ku31-late-0031", "https://bob:Ku31-late-0031@host.example/x"),
            ("Ku33-late-0033@host.example", "https://bob:Ku33-late-0033@host.example/x"),
            ("bob:Kh32-late-0032@host.example", "https://bob:Kh32-late-0032@host.example/x"),
        ];
        for (value, data) in cases {
            let kept = Scrub::new().scrubbed(data, false).into_owned();
            assert!(kept.contains(MASKED) && !kept.contains(value), "{data}: {kept}");
            let shown = masked_again(&[value], &kept, false);
            // a user's name in a URL is as short as the start the masks take out
            let part = (0..=value.len() - PREFIX_MIN).map(|i| &value[i..i + PREFIX_MIN]).find(|part| shown.contains(part));
            assert_eq!(part, None, "{data}: {kept} gives {shown}");
        }
    }

    #[test]
    fn a_value_a_rule_masked_in_part_is_found_with_the_values_it_holds_taken_out() {
        let inner = "Kin1-inner-value-0041";
        let value = format!("pre&{inner}-post-0041");
        let kept = scrub(&[inner]).scrubbed(&format!("user=bob&password={value}"), false).into_owned();
        assert_eq!(kept, format!("user=bob&password={MASKED}&{TAKEN_OUT}-post-0041"));
        assert_eq!(masked_again(&[inner, &value], &kept, false), format!("user=bob&password={MASKED}"));
    }

    #[test]
    fn a_masked_text_is_not_read_again_for_a_form_it_does_not_hold() {
        let mut masks = scrub(&["Kr18&tail-late-0018"]);
        masks.learn_older_forms();
        assert!(masks.may_hold(r#"{"q":"user=bob&password=<masked>&tail-late-0018"}"#));
        // a credential masked as any other is, which none of the values was
        assert!(!masks.may_hold(r#"{"q":"user=bob&password=<masked>&n=1"}"#));
    }

    #[test]
    fn a_value_that_holds_four_others_is_found_once_they_are_taken_out() {
        let (a1, a2, a3, a4) = ("Kq1-first-a1-0001", "Kq1-first-a2-0002", "Kq1-first-a3-0003", "Kq1-first-a4-0004");
        let d = format!("X4{a1}Y4{a2}Z4{a3}W4{a4}V4-end");
        // kept by masks that knew two of the four
        let kept = scrub(&[a1, a3]).scrubbed(&d, false).into_owned();
        assert_eq!(kept, format!("X4{TAKEN_OUT}Y4{a2}Z4{TAKEN_OUT}W4{a4}V4-end"));
        assert_eq!(masked_again(&[a1, a2, a3, a4, &d], &kept, false), TAKEN_OUT);
    }

    #[test]
    fn a_cut_text_masked_again_loses_only_the_start_it_ends_in() {
        // it holds the first bytes of the value twice, and ends in its start
        // once: as a first mask shows it
        let value = "Kz37ab12-late-0037";
        assert_eq!(scrub(&[value]).scrubbed("seen Kz37Kz37ab", true), "seen Kz37");
        assert_eq!(masked_again(&[value], "seen Kz37Kz37ab", true), "seen Kz37");
        // and so when a later pass finds what an earlier one left: `d`, the
        // four values it holds taken out
        let (a1, a2, a3, a4) = ("Kq1-first-a1-0001", "Kq1-first-a2-0002", "Kq1-first-a3-0003", "Kq1-first-a4-0004");
        let d = format!("X4{a1}Y4{a2}Z4{a3}W4{a4}V4-end");
        let kept = format!("X4{TAKEN_OUT}Y4{a2}Z4{TAKEN_OUT}W4{a4}V4-end, seen Kz37Kz37ab");
        assert_eq!(masked_again(&[a1, a2, a3, a4, &d, value], &kept, true), format!("{TAKEN_OUT}, seen Kz37"));
    }

    #[test]
    fn a_first_mask_reads_a_text_once() {
        // the masks that record a hop find what they know in one pass: only
        // a text masked again is read again
        let masks = scrub(&["Kp42-one-pass-0042"]);
        let before = PAIR_PASSES.with(|n| n.get());
        let shown = masks.scrubbed("seen Kp42-one-pass-0042, password=abc", false);
        assert_eq!(shown, format!("seen {TAKEN_OUT}, password={MASKED}"));
        assert_eq!(PAIR_PASSES.with(|n| n.get()) - before, 1);
    }

    #[test]
    fn a_value_no_rule_ends_inside_is_not_read_after_a_key() {
        // its forms are learned only where a rule may end it inside of itself
        let mut masks = scrub(&["Kn43-plain-value-0043"]);
        let before = PAIR_PASSES.with(|n| n.get());
        masks.learn_older_forms();
        assert_eq!(PAIR_PASSES.with(|n| n.get()) - before, 0);
    }

    #[test]
    fn a_value_that_ends_where_a_rule_ends_one_leaves_other_texts_whole() {
        // each byte a rule ends a value at, last in a value, and last in one
        // that holds a value the masks know: masked in part, each leaves a
        // mark and that byte
        let mut ends: Vec<u8> = AROUND.iter().flat_map(|&(_, _, ends)| ends.iter().copied()).collect();
        ends.sort_unstable();
        ends.dedup();
        let inner = "Ki50-inner-late-0050";
        let mut values = vec![inner.to_string()];
        for (i, &end) in ends.iter().enumerate() {
            values.push(format!("Ke{i:02}-ends-late{}", char::from(end)));
            values.push(format!("{inner}{}", char::from(end)));
        }
        let mut masks = scrub(&values.iter().map(String::as_str).collect::<Vec<_>>());
        masks.learn_older_forms();
        let shown = Shown(Arc::new(masks));
        let (again, none) = (shown.again(), Shown(Arc::new(Scrub::new())));
        // texts that hold none of them, with that byte after a mark
        let mut texts = vec!["Authorization: <masked>\nHost: x".to_string(), "token=<masked>&page=2".to_string()];
        for &end in &ends {
            for mark in [MASKED, TAKEN_OUT] {
                texts.push(format!("a {mark}{}z", char::from(end)));
            }
        }
        // JSON as the masks write it again, read back: they escape a form
        // feed in full
        let read = |shown: String| serde_json::from_str::<Value>(&shown).unwrap();
        for text in &texts {
            let json = json!({ "t": text });
            // masked again, they keep every byte
            assert_eq!(again.0.scrubbed(text, false), *text);
            assert_eq!(read(again.text(&json.to_string(), false)), json);
            // a first mask shows them as masks that know no value do
            assert_eq!(shown.0.scrubbed(text, false), none.0.scrubbed(text, false), "{text:?}");
            assert_eq!(shown.text(&json.to_string(), false), none.text(&json.to_string(), false), "{text:?}");
            assert_eq!(shown.0.scrubbed(text, false), *text);
            assert_eq!(read(shown.text(&json.to_string(), false)), json);
        }
    }

    /// An exported attribute as JSON, as a record writes it.
    fn exported_attr(exported: &Exported, key: &str, value: &Attr) -> Option<Value> {
        exported.attr(key, value).map(|a| match &*a {
            Attr::Str(t) => json!(t),
            Attr::Static(t) => json!(t),
            Attr::Computed(t) => json!(&**t),
            Attr::Int(i) => json!(i),
            Attr::Bool(b) => json!(b),
        })
    }

    #[test]
    fn what_a_span_takes_out_is_masked_as_its_record_is() {
        let value = "Ko44-late-export-0044";
        let s = Span {
            error: Some(format!("cannot read field \"f\" of \"{value}\", password=hunter2-L44")),
            attrs: vec![
                (SUBJECT_ATTR, Attr::Str(format!("vx.in.{value}"))),
                ("vejas.remember.error", Attr::Str(format!("not written: token={value}x"))),
                ("vejas.emits", Attr::Int(2)),
                ("messaging.system", Attr::Static("nats")),
            ],
            ..span()
        };
        let record: Value = serde_json::from_str(&render(&s, &Extras::new(), &scrub(&[value]))).unwrap();
        assert!(!record.to_string().contains("Ko44") && !record.to_string().contains("hunter2"), "{record}");
        let exported = Exported(scrub(&[value]));
        assert_eq!(json!(exported.error(s.error.as_deref().unwrap(), 1024)), record["error"]);
        for (key, value) in &s.attrs {
            assert_eq!(exported_attr(&exported, key, value).as_ref(), Some(&record["attributes"][*key]), "{key}");
        }
    }

    #[test]
    fn an_error_cut_to_leave_loses_the_start_of_a_value_it_ends_in() {
        let value = "Ko45-late-export-0045-abcdefghij";
        let exported = Exported(scrub(&[value]));
        // the 1,024th character falls inside the value
        let shown = exported.error(&format!("{}{value} and more", "A".repeat(1016)), 1024);
        assert!(shown.ends_with(&format!("A{TAKEN_OUT}…")) && !shown.contains("Ko45"), "{}", &shown[1000..]);
        // one that fits leaves whole, and says nothing of a cut
        assert_eq!(exported.error(&"A".repeat(1024), 1024), "A".repeat(1024));
    }

    #[test]
    fn a_public_runtime_exports_what_its_record_keeps() {
        let mut masks = scrub(&[]);
        masks.public = Some(Declared::of(vec!["vx.orders.in".into()]));
        let exported = Exported(masks);
        // an error's kind, a subject as the code declares it, no text of an event
        assert_eq!(exported.error("HTTP 503: no room for {\"id\": 7731}", 1024), "HTTP 503");
        let subject = |s: &str| exported_attr(&exported, SUBJECT_ATTR, &Attr::Str(s.into()));
        assert_eq!((subject("vx.orders.in"), subject("vx.orders.7731")), (Some(json!("vx.orders.in")), Some(json!(COMPUTED))));
        assert_eq!(exported_attr(&exported, "vejas.remember.error", &Attr::Str("not written: 7731".into())), None);
        assert_eq!(exported_attr(&exported, "vejas.unit", &Attr::Str("flow:orders".into())), Some(json!("flow:orders")));
        assert_eq!(exported_attr(&exported, "vejas.emits", &Attr::Int(3)), Some(json!(3)));
    }

    #[test]
    fn a_span_goes_to_the_collector_through_the_masks() {
        let value = "Ko46-late-export-0046";
        let failed = |attrs: Vec<(&'static str, Attr)>| Span { error: Some(format!("cannot read \"{value}\"")), attrs, ..span() };
        let spans = [
            failed(vec![
                ("vejas.remember.error", Attr::Str(format!("not written: {value}"))),
                ("vejas.unit", Attr::Str("flow:orders".into())),
                (SUBJECT_ATTR, Attr::Str(format!("vx.in.{value}"))),
                ("vejas.emits", Attr::Int(1)),
            ]),
            failed(vec![("vejas.remember.error", Attr::Str("not written".into()))]),
        ];
        let body = metrics::otlp_payload(&[], &spans, &Exported(scrub(&[value])));
        let v: Value = serde_json::from_str(&body).unwrap();
        assert!(!body.contains("Ko46"), "{body}");
        let first = &v["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(first["status"]["message"], format!("cannot read \"{TAKEN_OUT}\""));
        // a public runtime's: what its record leaves out is not sent, and
        // the body is JSON all the same
        let mut masks = scrub(&[value]);
        masks.public = Some(Declared::of(Vec::new()));
        let body = metrics::otlp_payload(&[], &spans, &Exported(masks));
        let v: Value = serde_json::from_str(&body).unwrap_or_else(|e| panic!("{e}: {body}"));
        let keys = |i: usize| -> Vec<String> {
            let attrs = v["resourceSpans"][0]["scopeSpans"][0]["spans"][i]["attributes"].as_array().unwrap();
            attrs.iter().map(|a| a["key"].as_str().unwrap().to_string()).collect()
        };
        assert_eq!(keys(0), ["vejas.unit", SUBJECT_ATTR, "vejas.emits", "error.type", "error.message"]);
        assert_eq!(keys(1), ["error.type", "error.message"]);
        assert_eq!(v["resourceSpans"][0]["scopeSpans"][0]["spans"][1]["status"]["message"], "failed");
    }

    fn rendered(span: &Span, extras: Extras, secrets: &[&str]) -> Value {
        let text = render(span, &extras, &scrub(secrets));
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
    }

    fn with_input(bytes: &[u8]) -> Extras {
        Extras { input: Some(Kept::copy(bytes)), ..Extras::default() }
    }

    fn input_of(bytes: &[u8], secrets: &[&str]) -> Value {
        rendered(&span(), with_input(bytes), secrets)["input"].clone()
    }

    fn text(t: &str, secrets: &[&str], cut: bool) -> String {
        let mut out = String::new();
        scrub(secrets).write_text(&mut out, t, cut, usize::MAX);
        serde_json::from_str(&out).unwrap()
    }

    #[test]
    fn what_other_surfaces_show_is_masked_as_the_record_is() {
        let s = scrub(&["s3cr3t-handed-out"]);
        let letter = json!({"dead_letters": [{
            "unit": "flow:orders", "original_subject": "vx.orders", "attempts": 5,
            "payload": r#"{"id":7,"password":"hunter2","header":{"name":"Authorization","value":"Bearer abc"},"note":"s3cr3t-handed-out"}"#,
            "last_error": "POST failed: token s3cr3t-handed-out refused",
        }]});
        let shown = shown_json(&s, &letter).to_string();
        for leak in ["hunter2", "Bearer abc", "s3cr3t-handed-out"] {
            assert!(!shown.contains(leak), "{leak} in {shown}");
        }
        assert!(shown.contains(r#"\"id\":7"#) && shown.contains("vx.orders"), "the rest stays: {shown}");
        // the shape of the answer is kept: what the panel reads is still there
        let back = shown_json(&s, &letter);
        assert_eq!(back["dead_letters"][0]["attempts"], 5);
        assert_eq!(back["dead_letters"][0]["unit"], "flow:orders");
        // a preview cut in a value handed out loses its start
        let cut = shown_text(&s, r#"{"id":7,"note":"s3cr3t-han"#, true);
        assert!(!cut.contains("s3cr3t-han"), "{cut}");
        assert!(cut.contains(r#""id":7"#), "{cut}");
        // an error that ends in the start of one, too
        let error = shown_error(&s, "downstream said: s3cr3t-hand");
        assert!(!error.contains("s3cr3t-hand"), "{error}");
        // a credential named in a cut preview
        let cut = shown_text(&s, r#"{"user":"bob","password":"hunt"#, true);
        assert!(!cut.contains("hunt") && cut.contains("bob"), "{cut}");
        // a preview marks its cut with an ellipsis: the text ends before it
        let cut = shown_text(&s, r#"{"id":7,"note":"s3cr3t-han…"#, true);
        assert!(!cut.contains("s3cr3t-han") && cut.ends_with('…'), "{cut}");
        // a pair, in a preview whole and in one cut
        for preview in [
            r#"{"header":{"name":"Authorization","value":"Bearer abc"}}"#,
            r#"{"headers":[{"name":"Authorization","value":"Bearer abc"},{"name":"X-Trace","value":"t1"}],"body":"lo…"#,
        ] {
            let shown = shown_text(&s, preview, true);
            assert!(!shown.contains("Bearer abc"), "{shown}");
        }
    }

    #[test]
    fn a_record_is_the_span_and_what_the_hop_adds() {
        let extras = Extras {
            options: None,
            envelope: None,
            emits: vec!["vx.orders.validated".into()],
            input: Some(Kept::copy(br#"{"order":4711}"#)),
            answer: Some(Kept::copy(b"202 accepted")),
            steps: None,
        };
        let r = rendered(&span(), extras, &[]);
        assert_eq!(r["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(r["span_id"], "00f067aa0ba902b7");
        assert_eq!(r["parent_id"], "1111111111111111");
        assert_eq!(r["unit"], "flow:orders");
        assert_eq!(r["kind"], "consumer");
        assert_eq!(r["start_us"], 1_764_118_847_112_345u64);
        assert_eq!(r["duration_us"], 500);
        assert_eq!(r["ok"], true);
        assert_eq!(r["error"], Value::Null);
        assert_eq!(r["subject"], "vx.orders.in");
        assert_eq!(r["emits"], json!(["vx.orders.validated"]));
        assert_eq!(r["answer"], "202 accepted");
        assert_eq!(r["input"], json!({"order": 4711}));
        assert_eq!(r["attributes"]["vejas.delivery.attempt"], 2);
        assert_eq!(r["attributes"]["vejas.dlq"], false);
        assert_eq!(r["attributes"]["messaging.system"], "nats");
        // a hop that received nothing has no input at all
        assert!(rendered(&span(), Extras::new(), &[]).get("input").is_none());
        // a root hop has no parent
        let mut root = span();
        root.parent = None;
        assert_eq!(rendered(&root, Extras::new(), &[])["parent_id"], Value::Null);
    }

    /// A JSON escape spelled out: a backslash, a u, four hex digits.
    fn esc(hex: &str) -> String {
        format!("{}u{hex}", '\\')
    }

    #[test]
    fn the_json_written_back_is_the_json_read() {
        let input = format!(
            r#" {{"s":"quote \" backslash \\ tab \t nl \n ctl {} {} {}{} {}",
            "n":[0,-1,18446744073709551615,-9223372036854775808,1.5,-0.0,1e300,2.5E-7,123456789012345678901234567890],
            "b":[true,false,null],"e":{{}},"a":[],"nested":{{"x":[{{"y":[[]]}}]}},"k{}y":"v"}} "#,
            esc("0001"),
            esc("00e9"),
            esc("d83d"),
            esc("de00"),
            esc("2028"),
            esc("00e9")
        );
        let expected: Value = serde_json::from_str(&input).unwrap();
        assert_eq!(input_of(input.as_bytes(), &[]), expected);
    }

    #[test]
    fn credentials_are_masked_at_any_depth_and_in_any_shape() {
        let input = format!(
            r#"{{"user":"ana","password":"hunter2","nested":{{"API_KEY":"k-1","list":[{{"x-auth-token":"t"}}]}},
            "secret":{{"a":[1,{{"b":"x"}}]}},"client_secret":[1,2],"token_url":"https://idp","refresh_token":null,
            "pass{}ord":"escaped","after":[true,null,-1.5e3]}}"#,
            esc("0077")
        );
        let i = input_of(input.as_bytes(), &[]);
        assert_eq!(i["user"], "ana");
        assert_eq!(i["password"], MASKED);
        assert_eq!(i["nested"]["API_KEY"], MASKED);
        assert_eq!(i["nested"]["list"][0]["x-auth-token"], MASKED);
        // an object or an array goes whole, and what follows it is read right
        assert_eq!(i["secret"], MASKED);
        assert_eq!(i["client_secret"], MASKED);
        assert_eq!(i["after"], json!([true, null, -1500.0]));
        // config-shaped names pass, as in the panel (ADR-0017)
        assert_eq!(i["token_url"], "https://idp");
        // nothing to hide in a null
        assert_eq!(i["refresh_token"], Value::Null);
        // a key spelled with an escape is read as the name it spells
        assert!(!serde_json::to_string(&i).unwrap().contains("escaped"));
    }

    #[test]
    fn camel_case_names_are_masked_as_snake_case_ones_are() {
        let i = input_of(
            br#"{"accessToken":"at-1","refreshToken":"rt-1","idToken":"jwt","apiKey":"k","XAuthToken":"x",
               "nextPageToken":"p2","maxTokens":512,"tokenUrl":"https://idp","author":"ana","publicKey":"pk"}"#,
            &[],
        );
        for key in ["accessToken", "refreshToken", "idToken", "apiKey", "XAuthToken"] {
            assert_eq!(i[key], MASKED, "{key}");
        }
        // the trade-off decided on 2026-11-26: a pagination token is masked,
        // as next_page_token already was
        assert_eq!(i["nextPageToken"], MASKED);
        assert_eq!(i["maxTokens"], 512);
        assert_eq!(i["tokenUrl"], "https://idp");
        assert_eq!(i["author"], "ana");
        assert_eq!(i["publicKey"], "pk");
        // in a text too: a query string
        let t = input_of(br#"{"url":"https://h/cb?accessToken=at-2&state=s"}"#, &[]);
        assert_eq!(t["url"], "https://h/cb?accessToken=<masked>&state=s");
    }

    #[test]
    fn a_credential_is_no_more_hidden_in_base64_than_in_a_text() {
        use base64::Engine as _;
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        // bytes that are not UTF-8, as a message that is not JSON brings them
        let mut latin1 = br#"{"password":"hunter2-B64","city":""#.to_vec();
        latin1.extend_from_slice(&[0xe9, b'"', b'}']);
        // in the URL alphabet, without its padding, and with MIME's line breaks
        let mut url = br#"{"password":"hunter2-URL","tail":""#.to_vec();
        url.extend_from_slice(&[0xfb, 0xff, b'"', b'}']);
        let url = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&url);
        assert!(url.contains(['-', '_']), "{url}");
        let mime = b64(br#"{"api_key":"k3y-MIME-0001","n":1}"#).as_bytes().chunks(16).map(|c| String::from_utf8_lossy(c).into_owned()).collect::<Vec<_>>().join("\r\n");
        let event = json!({
            "unreadable": {"base64": b64(&latin1), "text": null},
            "file": {"data_base64": b64(b"just bytes")},
            "contentBase64": "not base64, as its commas say",
            "labelBase64": "no base64 here",
            "photoBase64": 12,
            "urlBase64": url,
            "mime_base64": mime,
        });
        let seen = shown().json(&event);
        assert_eq!(seen["unreadable"]["base64"], MASKED);
        assert_eq!((&seen["urlBase64"], &seen["mime_base64"]), (&json!(MASKED), &json!(MASKED)));
        assert_eq!(seen["file"]["data_base64"], b64(b"just bytes"));
        assert_eq!(seen["contentBase64"], "not base64, as its commas say");
        // words that decode once their spaces are read past: masked whole
        assert_eq!(seen["labelBase64"], MASKED);
        assert_eq!(seen["photoBase64"], 12);
        // cut short, as in a preview
        let start = format!(r#"{{"unreadable":{{"base64":"{}"#, &b64(&latin1)[..26]);
        let preview = shown().text(&start, true);
        assert!(!preview.contains(&b64(&latin1)[..16]), "{preview}");
        let a = input_of(serde_json::to_vec(&event).unwrap().as_slice(), &[]);
        assert_eq!(a["unreadable"]["base64"], MASKED, "the record reads it so too");
    }

    #[test]
    fn base64_the_masks_cannot_read_is_masked_whole() {
        use base64::Engine as _;
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        // `password=hunter2-EBC&user=bob` in EBCDIC (cp500), as from IBM MQ
        let ebcdic = [
            0x97, 0x81, 0xa2, 0xa2, 0xa6, 0x96, 0x99, 0x84, 0x7e, 0x88, 0xa4, 0x95, 0xa3, 0x85, 0x99, 0xf2, 0x60, 0xc5, 0xc2, 0xc3, 0x50,
            0xa4, 0xa2, 0x85, 0x99, 0x7e, 0x82, 0x96, 0x82,
        ];
        // UTF-16 with its BOM, and without, which is UTF-8 all the same
        let mut utf16 = vec![0xff, 0xfe];
        let mut utf16le = Vec::new();
        for b in br#"{"password":"hunter2-U16"}"# {
            utf16.extend([*b, 0]);
            utf16le.extend([*b, 0]);
        }
        // bytes as compressed ones are
        let noise: Vec<u8> = (0..64u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
        for bytes in [&ebcdic[..], &utf16, &utf16le, &noise] {
            let seen = shown().json(&json!({"unreadable": {"base64": b64(bytes), "text": null}}));
            assert_eq!(seen["unreadable"]["base64"], MASKED, "{bytes:?}");
        }
        // Latin-1 with its accents reads as a text: kept when it holds none
        let latin1 = b"caf\xe9 cr\xe8me br\xfbl\xe9e, deux";
        assert_eq!(shown().json(&json!({"base64": b64(latin1)}))["base64"], b64(latin1));
        // EBCDIC however many spaces pad it, after an ASCII header too, and
        // UTF-32
        let cp500 = |text: &str| -> Vec<u8> {
            text.bytes()
                .map(|b| match b {
                    b'A'..=b'I' => 0xc1 + (b - b'A'),
                    b'J'..=b'R' => 0xd1 + (b - b'J'),
                    b'S'..=b'Z' => 0xe2 + (b - b'S'),
                    b'0'..=b'9' => 0xf0 + (b - b'0'),
                    b'=' => 0x7e,
                    b'-' => 0x60,
                    _ => 0x40,
                })
                .collect()
        };
        let padded = cp500(&format!("{:<40}{:<60}{:<290}", "CUST0001 DUPONT", "PASSWORD=HUNTER2-EBCPAD", "PARIS"));
        let mut mqrfh2 = b"RFH ".to_vec();
        mqrfh2.extend("<mcd><Msd>jms_text</Msd></mcd>".repeat(4).as_bytes());
        mqrfh2.extend(cp500("PASSWORD=HUNTER2-RFH"));
        let utf32: Vec<u8> = b"password=hunter2-U32".iter().flat_map(|&b| [b, 0, 0, 0]).collect();
        for bytes in [&padded, &mqrfh2, &utf32] {
            assert_eq!(shown().json(&json!({"base64": b64(bytes)}))["base64"], MASKED, "{bytes:?}");
        }
        // a record its NULs pad reads as a text
        let mut nul = b"CUST0001Dupont".to_vec();
        nul.extend([0; 14]);
        nul.extend(b"Paris");
        nul.extend([0; 15]);
        nul.extend(b"000123");
        assert!(reads_as_text(&nul, false) && !reads_as_text(&utf32, false));
        // UTF-16 or UTF-32 behind an ASCII envelope, however short
        let wide = |text: &[u8], width: usize, big: bool| -> Vec<u8> {
            text.iter()
                .flat_map(|&b| {
                    let mut unit = vec![0; width];
                    unit[if big { width - 1 } else { 0 }] = b;
                    unit
                })
                .collect()
        };
        let mut rfh2 = b"RFH \x00\x00\x00\x02\x00\x00\x00\xa8".to_vec();
        rfh2.extend("<mcd><Msd>jms_text</Msd></mcd>".repeat(4).as_bytes());
        rfh2.extend(wide(b"password=hunter2-RFH16", 2, false));
        let mut mime = b"Content-Type: text/plain; charset=utf-16le\r\n".repeat(4);
        mime.extend(wide(b"password=hunter2-MIME16", 2, false));
        let mut be32 = b"ENVELOPE ".repeat(20);
        be32.extend(wide(b"pass", 4, true));
        for bytes in [&rfh2, &mime, &be32] {
            assert!(!reads_as_text(bytes, false), "{bytes:?}");
            assert_eq!(shown().json(&json!({"base64": b64(bytes)}))["base64"], MASKED, "{bytes:?}");
        }
        // the delimiters of FIX, of records, of a coloured log: a text
        let fix = b"8=FIX.4.2\x019=65\x0135=A\x0149=SENDER\x0156=TARGET\x0134=1\x0152=20261127-10:00:00\x0198=0\x01108=30\x0110=062\x01";
        let records = b"id\x1fname\x1fcity\x1e1\x1fDupont\x1fParis\x1e2\x1fMartin\x1fLyon\x1e";
        let log = b"\x1b[31mERROR\x1b[0m \x1b[1mflow\x1b[0m failed";
        for bytes in [&fix[..], &records[..], &log[..]] {
            assert!(reads_as_text(bytes, false), "{bytes:?}");
        }
        assert_eq!(shown().json(&json!({"base64": b64(&nul)}))["base64"], b64(&nul));
        // base64 as producers write it: a space after, a space or a fold
        // inside, cut one past a group, chunks joined with their padding, a
        // data URI in capitals
        let form = b64(b"password=hunter2-FORM&user=bob");
        let written = [
            format!("{form} "),
            format!("{} {}", &form[..20], &form[20..]),
            format!("{}\r\n {}", &form[..20], &form[20..]),
            b64(b"password=hunter2-FORM&user=bob&more=1234567")[..41].to_string(),
            format!("{}{}", b64(b"password=hunte"), b64(b"r2-JOIN&u=b")),
            format!("DATA:TEXT/PLAIN;BASE64,{form}"),
        ];
        for value in written {
            assert_eq!(shown().json(&json!({"data_base64": value}))["data_base64"], MASKED, "{value}");
        }
        // fewer bytes than a credential's start: what a placeholder decodes to
        for placeholder in ["none", "null", "N/A", "TODO"] {
            assert_eq!(shown().json(&json!({"file_base64": placeholder}))["file_base64"], placeholder);
        }
        // an array of them, a key that starts so, Graph's, a data URI
        let event = json!({
            "attachments_base64": [b64(br#"{"api_key":"k3y-ARR-0001"}"#), b64(b"plain")],
            "base64Content": b64(b"password=hunter2-PFX"),
            "contentBytes": b64(b"password=hunter2-GRAPH"),
            "photo_base64": format!("data:text/plain;base64,{}", b64(b"password=hunter2-URI")),
        });
        let seen = shown().json(&event);
        assert_eq!(seen["attachments_base64"], json!([MASKED, b64(b"plain")]));
        assert_eq!((&seen["base64Content"], &seen["contentBytes"], &seen["photo_base64"]), (&json!(MASKED), &json!(MASKED), &json!(MASKED)));
    }

    #[test]
    fn a_payload_or_a_text_that_reads_as_no_text_is_masked_whole() {
        let utf16: Vec<u8> = b"password=hunter2-U16LE&user=bob".iter().flat_map(|&b| [b, 0]).collect();
        let ebcdic = [0x97, 0x81, 0xa2, 0xa2, 0xa6, 0x96, 0x99, 0x84, 0x7e, 0x88, 0xa4, 0x95, 0xa3, 0x85, 0x99, 0xf2];
        assert_eq!(input_of(&utf16, &[]), json!(MASKED));
        assert_eq!(input_of(&ebcdic, &[]), json!(MASKED));
        assert_eq!(input_of(b"caf\xe9 au lait, password=hunter2-L1", &[]), json!("caf\u{fffd} au lait, password=<masked>"));
        let lossy = String::from_utf8_lossy(&utf16).into_owned();
        assert_eq!((shown().text(&lossy, true), shown().payload(&lossy, false)), (MASKED.to_string(), MASKED.to_string()));
        // NULs that pad, as a record's: a text
        let padded = "CUST0001Dupont\0\0\0\0\0\0\0\0Paris\0\0\0\0\0\0\0\0000123";
        assert_eq!(shown().payload(padded, false), padded);
    }

    #[test]
    fn base64_cut_short_hides_the_start_of_a_value_it_ends_in() {
        use base64::Engine as _;
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        let secret = "sk_live_Q7wE9rT2yU4iO6pA8sD0fG";
        let mut bytes = vec![0xff];
        bytes.extend([b'A'; 79]);
        bytes.extend(secret.as_bytes());
        bytes.extend(b" tail");
        let full = b64(&bytes);
        // 2, 3 and 1 characters past a whole group: each still decodes
        for cut in [134, 135, 133, 132] {
            let preview = format!(r#"{{"unreadable":{{"base64":"{}"#, &full[..cut]);
            let out = shown_text(&scrub(&[secret]), &preview, true);
            assert!(out.contains(MASKED) && !out.contains(&full[..40]), "{cut}: {out}");
        }
        // the last group cut short holds one more character: `sk_l`, past the
        // start a text shows
        let mut bytes = vec![0xff];
        bytes.extend([b'A'; 95]);
        bytes.extend(secret.as_bytes());
        let full = b64(&bytes);
        for cut in [134, 135] {
            let preview = format!(r#"{{"unreadable":{{"base64":"{}"#, &full[..cut]);
            let out = shown_text(&scrub(&[secret]), &preview, true);
            assert!(out.contains(MASKED) && !out.contains(&full[..40]), "{cut}: {out}");
        }
        // a credential the mask names, cut in its value
        let mut xml = vec![0xff];
        xml.extend(b"<r>");
        xml.extend([b'x'; 70]);
        xml.extend(b"<password>hunter2-XML-0001</password></r>");
        let full = b64(&xml);
        let preview = format!(r#"{{"unreadable":{{"base64":"{}"#, &full[..130]);
        let out = shown_text(&scrub(&[]), &preview, true);
        assert!(out.contains(MASKED) && !out.contains(&full[..40]), "{out}");
    }

    #[test]
    fn under_headers_a_name_is_read_as_a_headers() {
        let i = input_of(
            br#"{"headers":{"set-cookie":"sid=1","X-Session-Id":"s-1","Accept":"*/*","nested":{"cookie":"deep"}},
               "body":{"HEADERS":[{"value":"sid=2","name":"Cookie"},{"name":"X-Trace","value":"t1"}]},
               "cookie":"oatmeal","pair":{"name":"Cookie","value":"sid=4"},
               "headers2":{"cookie":"kept"},"list":[{"name":"Cookie","value":"sid=5"}]}"#,
            &[],
        );
        let masked = json!({"set-cookie": MASKED, "X-Session-Id": MASKED, "Accept": "*/*", "nested": {"cookie": "deep"}});
        assert_eq!(i["headers"], masked);
        assert_eq!(i["body"]["HEADERS"][0], json!({"value": MASKED, "name": "Cookie"}));
        assert_eq!(i["body"]["HEADERS"][1], json!({"name": "X-Trace", "value": "t1"}));
        // no `headers` just above: the names are a payload's
        assert_eq!(i["cookie"], "oatmeal");
        assert_eq!(i["pair"]["value"], "sid=4");
        assert_eq!(i["headers2"]["cookie"], "kept");
        assert_eq!(i["list"][0]["value"], "sid=5");
        // a JSON document inside a string is read the same way
        let i = input_of(br#"{"body":"{\"headers\":{\"cookie\":\"sid=6\"}}"}"#, &[]);
        assert!(!i["body"].as_str().unwrap().contains("sid=6"), "{i}");

        // a text these masks wrote is not read by name again
        let event = json!({"headers": {"set-cookie": "sid=7"}, "answer": {"headers": [{"name": "Cookie", "value": "sid=8"}]}});
        let again = Scrub { names: false, ..scrub(&[]) };
        assert_eq!(shown_json(&again, &event), event);
    }

    /// A header hidden by its name under `headers` is named to a shadow run
    /// and masked in a dead letter's doc as any hidden value is.
    #[test]
    fn a_header_hidden_under_headers_is_named_to_a_shadow_run_and_masked_in_a_letter() {
        let shown = Shown(Arc::new(scrub(&[])));
        let event = json!({"o": {"headers": {"set-cookie": "sid=1", "x-session-id": null, "Accept": "*/*"}}});
        let (read, hidden) = shown.shadow_input(&event, &|_| true);
        assert_eq!(read["o"]["headers"], json!({"set-cookie": MASKED, "x-session-id": null, "Accept": "*/*"}));
        assert_eq!(hidden, ["o.headers.set-cookie"]);

        let carried = json!({"key": "k", "headers": {"X-Session-Id": "s-1"},
            "meta": {"headers": [{"name": "Cookie", "value": "sid=2"}]}});
        let kept = shown.carried(&carried, false);
        assert_eq!(kept["headers"]["X-Session-Id"], MASKED);
        assert_eq!(kept["meta"]["headers"][0]["value"], MASKED);
    }

    #[test]
    fn a_pair_that_names_a_credential_hides_its_value() {
        let i = input_of(
            br#"{"headers":[{"name":"Authorization","value":"Bearer abc"},{"name":"Accept","value":"*/*"},
               {"value":"sk_live_1","name":"x-api-key"},{"name":"Cookie","value":"sid=1"}],
               "env":[{"name":"DB_PASSWORD","value":{"from":"vault","v":"pw"}},{"name":"DB_HOST","value":"db"},
                      {"name":"API_TOKEN","value":null}],
               "Tags":[{"Key":"clientSecret","Value":"cs"},{"Key":"team","Value":"ops"}],
               "params":[{"ParameterKey":"MasterPassword","ParameterValue":"mp"}],
               "products":[{"name":"Secret Santa kit","value":12.5},{"name":"secret","value":"x","note":"kept"}]}"#,
            &[],
        );
        assert_eq!(i["headers"][0], json!({"name": "Authorization", "value": MASKED}));
        assert_eq!(i["headers"][1], json!({"name": "Accept", "value": "*/*"}));
        // the value first, the name after: masked all the same
        assert_eq!(i["headers"][2], json!({"value": MASKED, "name": "x-api-key"}));
        assert_eq!(i["headers"][3], json!({"name": "Cookie", "value": MASKED}));
        // an object or an array goes whole, and nothing hides in a null
        assert_eq!(i["env"][0]["value"], MASKED);
        assert_eq!(i["env"][1]["value"], "db");
        assert_eq!(i["env"][2]["value"], Value::Null);
        assert_eq!(i["Tags"][0], json!({"Key": "clientSecret", "Value": MASKED}));
        assert_eq!(i["Tags"][1]["Value"], "ops");
        assert_eq!(i["params"][0]["ParameterValue"], MASKED);
        // a name with a space is a text, not a key
        assert_eq!(i["products"][0]["value"], 12.5);
        assert_eq!(i["products"][1], json!({"name": "secret", "value": MASKED, "note": "kept"}));
    }

    #[test]
    fn a_value_from_the_vault_never_reaches_a_record() {
        let secrets = ["s3cr3t-value-long", "s3cr3t", "98765432"];
        let mut s = span();
        s.error = Some("401 for s3cr3t-value-long".into());
        s.attrs.push(("http.url", Attr::Str("https://h/?k=s3cr3t".into())));
        s.attrs[1].1 = Attr::Str("vx.in.s3cr3t".into());
        s.attrs.push(("code.file.path", Attr::Str("flows/orders.vjs".into())));
        let extras = Extras {
            options: None,
            envelope: None,
            emits: vec!["vx.out.s3cr3t".into()],
            input: Some(Kept::copy(
                br#"{"note":"forwarding s3cr3t-value-long","n":["s3cr3t"],"pin":98765432,"s3cr3t":1}"#,
            )),
            answer: Some(Kept::copy(br#"{"echo":"s3cr3t","api_key":"abc"}"#)),
            steps: Some(steps_of(vec![
                (None, What::Line(1)),
                (None, What::Emit(2, "vx.out.s3cr3t".into())),
                (None, What::Emit(2, "vx.out.s3cr3t".into())),
                (Some("default:auth"), What::Enter("0123456789abcdef".into())),
                (Some("default:auth"), What::Respond(3, 401)),
            ])),
        };
        let out = render(&s, &extras, &scrub(&secrets));
        assert!(!out.contains("s3cr3t") && !out.contains("98765432"), "{out}");
        let r: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(r["input"]["note"], "forwarding <secret>");
        assert_eq!(r["input"]["n"][0], "<secret>");
        // a number and a key lose it too
        assert_eq!(r["input"]["pin"], "<secret>");
        assert_eq!(r["input"]["<secret>"], 1);
        assert_eq!(r["error"], "401 for <secret>");
        assert_eq!(r["attributes"]["http.url"], "https://h/?k=<secret>");
        assert_eq!(r["emits"][0], "vx.out.<secret>");
        // the hop's own subject, scrubbed once, written twice
        assert_eq!(r["subject"], "vx.in.<secret>");
        assert_eq!(r["attributes"]["messaging.destination.name"], "vx.in.<secret>");
        assert_eq!(r["attributes"]["code.file.path"], "flows/orders.vjs");
        // a JSON answer is scrubbed like a payload
        let answer: Value = serde_json::from_str(r["answer"].as_str().unwrap()).unwrap();
        assert_eq!(answer, json!({"echo": "<secret>", "api_key": MASKED}));
        // and so do the subjects and statuses the steps name
        assert_eq!(
            r["steps"],
            json!([
                {"line": 1},
                {"line": 2, "emit": "vx.out.<secret>"},
                {"line": 2, "emit": "vx.out.<secret>"},
                {"service": "default:auth", "version": "0123456789abcdef"},
                {"service": "default:auth", "line": 3, "respond": 401},
            ])
        );
    }

    fn steps_of(steps: Vec<(Option<&str>, What)>) -> Steps {
        let mut out = Steps::new();
        for (service, what) in steps {
            out.push(Step { service: service.map(Into::into), what });
        }
        out
    }

    #[test]
    fn a_record_says_which_lines_a_hop_ran() {
        let n = crate::vjs::STEPS_HEAD + crate::vjs::STEPS_TAIL + 10;
        let mut steps: Vec<(Option<&str>, What)> = (1..=n).map(|l| (None, What::Line(l as u32))).collect();
        steps.push((None, What::Emit(n as u32 + 1, format!("vx.{}", "k".repeat(1000)))));
        steps.push((None, What::Respond(n as u32 + 2, 201)));
        let r = rendered(&span(), Extras::new().steps(Some(steps_of(steps))), &[]);
        let kept = r["steps"].as_array().unwrap();
        assert_eq!(kept.len(), crate::vjs::STEPS_HEAD + 1 + crate::vjs::STEPS_TAIL);
        assert_eq!(kept[0], json!({"line": 1}));
        assert_eq!(kept[crate::vjs::STEPS_HEAD], json!({"skipped": 12}));
        assert_eq!(kept.last().unwrap(), &json!({"line": n + 2, "respond": 201}));
        // a long subject is cut once scrubbed
        let long = kept[kept.len() - 2]["emit"].as_str().unwrap();
        assert!(long.starts_with("vx.kkk") && long.ends_with('…'), "{long}");
        assert_eq!(long.len(), SUBJECT_MAX + '…'.len_utf8());
        // the services a run invoked, by name, with their versions
        let mut steps = steps_of(vec![
            (None, What::Line(u32::MAX)),
            (Some("default:auth"), What::Enter("0123456789abcdef".into())),
        ]);
        steps.entered(&"default:auth".into(), &"0123456789abcdef".into());
        steps.entered(&"billing:fmt".into(), &"fedcba9876543210".into());
        let r = rendered(&span(), Extras::new().steps(Some(steps)), &[]);
        assert_eq!(r["steps"][0], json!({"line": u32::MAX}));
        assert_eq!(r["services"], json!({"default:auth": "0123456789abcdef", "billing:fmt": "fedcba9876543210"}));
        for n in [0, 9, 10, 99, 100, u64::from(u32::MAX), u64::MAX] {
            let mut out = String::new();
            push_u64(&mut out, n);
            assert_eq!(out, n.to_string());
        }
        // the statement a failed run ended on, its last step, says so: in the
        // head of a short run or the tail of a long one, never on a start
        let mut steps = steps_of(vec![(None, What::Line(4)), (Some("default:crm"), What::Line(2)), (None, What::Line(6))]);
        steps.set_failed();
        let r = rendered(&span(), Extras::new().steps(Some(steps)), &[]);
        assert_eq!(
            r["steps"],
            json!([{"line": 4}, {"service": "default:crm", "line": 2}, {"line": 6, "failed": true}])
        );
        let n = crate::vjs::STEPS_HEAD + crate::vjs::STEPS_TAIL + 3;
        let mut steps = steps_of((1..=n).map(|l| (None, What::Line(l as u32))).collect());
        steps.set_failed();
        let r = rendered(&span(), Extras::new().steps(Some(steps)), &[]);
        let kept = r["steps"].as_array().unwrap();
        assert_eq!(kept.last().unwrap(), &json!({"line": n, "failed": true}));
        assert_eq!(kept.iter().filter(|st| st.get("failed").is_some()).count(), 1);
        let mut steps = steps_of(vec![(Some("default:crm"), What::Enter("0123456789abcdef".into()))]);
        steps.set_failed();
        let r = rendered(&span(), Extras::new().steps(Some(steps)), &[]);
        assert_eq!(r["steps"], json!([{"service": "default:crm", "version": "0123456789abcdef"}]));
        // a service that answered from what it keeps says how old that was
        let steps = steps_of(vec![(Some("default:crm"), What::Kept("0123456789abcdef".into(), 3200))]);
        let r = rendered(&span(), Extras::new().steps(Some(steps)), &[]);
        assert_eq!(r["steps"], json!([{"service": "default:crm", "version": "0123456789abcdef", "kept": {"age_ms": 3200}}]));
        // no step, no field; steps carry no payload, so payloads off keeps them
        assert!(rendered(&span(), Extras::new().steps(Some(Steps::new())), &[]).get("steps").is_none());
        assert!(rendered(&span(), Extras::new(), &[]).get("steps").is_none());
    }

    #[test]
    fn a_plain_value_is_taken_out_where_it_stands_alone() {
        // a value, a text, what is shown of it
        let texts = [
            // letters of one case, a capital first or not
            ("user", "user", "<secret>"),
            ("user", "the user is gone", "the <secret> is gone"),
            ("user", "username, superuser and users", "username, superuser and users"),
            ("user", "user1 or 2user", "user1 or 2user"),
            ("user", "User or USER", "User or USER"),
            ("user", "user_id, user-agent, \"user\"", "<secret>_id, <secret>-agent, \"<secret>\""),
            ("user", "vx.user.created, v1.user", "vx.<secret>.created, v1.<secret>"),
            ("user", "a+user+b", "a+<secret>+b"),
            ("user", "caféuser or useré", "caféuser or useré"),
            ("user", "é user é", "é <secret> é"),
            ("PROD", "PROD, PRODUCT, eu-PROD-1", "<secret>, PRODUCT, eu-<secret>-1"),
            ("Production", "Production and Productions", "<secret> and Productions"),
            ("Production", "production, preProduction", "production, preProduction"),
            ("abcdefghijk", "xabcdefghijk or abcdefghijk", "xabcdefghijk or <secret>"),
            // digits: a point or a comma with a digit past it is the number's
            ("5432", "port 5432.", "port <secret>."),
            ("5432", "db:5432/orders", "db:<secret>/orders"),
            ("5432", "15432.5 or 5432.50", "15432.5 or 5432.50"),
            ("5432", "0.5432 or 1,5432 or 5432,10", "0.5432 or 1,5432 or 5432,10"),
            ("5432", "5432, 10 or .5432 or -5432", "<secret>, 10 or .<secret> or -<secret>"),
            ("5432", "x5432 or 5432px", "x5432 or 5432px"),
            ("12345678901", "012345678901 or 12345678901", "012345678901 or <secret>"),
            // in what a text reads as, beside what stands there in it
            ("user", "a%20user%20b", "a%20<secret>%20b"),
            ("user", "a%75ser or %75ser", "a%75ser or <secret>"),
            ("user", "user%C3%A9 or %C3%A9user", "<secret>%C3%A9 or %C3%A9user"),
            ("user", "line\\nuser\\tline", "line\\n<secret>\\tline"),
            ("user", "&lt;user&gt; &#117;ser", "&lt;<secret>&gt; <secret>"),
            ("user", "%2575ser, x%2575ser", "<secret>, x%2575ser"),
            ("5432", "%205432 or 1%2C5432", "%20<secret> or 1%2C5432"),
            ("5432", "port%3D%35432", "port%3D<secret>"),
            // where a text says that it was cut, the word ends
            ("user", "got \"user…, user1…", "got \"<secret>…, user1…"),
            ("user", "…user or …user1", "…<secret> or …user1"),
            ("Production", "in Produ…, inProdu…", "in <secret>…, inProdu…"),
            ("Production", "in %50rodu…", "in <secret>…"),
            ("54321", "port 5432…, 15432…, 1.5432…", "port <secret>…, 15432…, 1.5432…"),
            // any other value is taken out wherever it is
            ("hunter2", "xhunter2y", "x<secret>y"),
            ("Xk9fQ2pL", "aXk9fQ2pLb", "a<secret>b"),
            ("eu-west-1", "eu-west-1a", "<secret>a"),
            ("uSer", "xuSery", "x<secret>y"),
            ("USer", "xUSery", "x<secret>y"),
            ("élan", "bélange", "b<secret>ge"),
            ("abcdefghijkl", "xabcdefghijkly", "x<secret>y"),
            ("123456789012", "01234567890123", "0<secret>3"),
            ("54.32", "154.321", "1<secret>1"),
            ("hunter2", "xhunter…", "x<secret>…"),
        ];
        // the same of a text that came cut, where it ends
        let ends = [
            ("Production", "in Produ", "in "),
            ("Production", "inProdu", "inProdu"),
            ("Production", "in Production", "in <secret>"),
            ("Production", "caféProdu", "caféProdu"),
            ("Production", "in%20Produ", "in%20"),
            ("54321", "port 5432", "port "),
            ("54321", "port 15432", "port 15432"),
            ("54321", "port 1.5432", "port 1.5432"),
            ("hunter2", "xhunt", "x"),
        ];
        let texts = texts.into_iter().map(|row| (row, false)).chain(ends.into_iter().map(|row| (row, true)));
        for ((value, given, shown), cut) in texts {
            shown_by_each_path(value, given, shown, cut);
        }
    }

    /// `given` is shown as `shown` by masks that know `value`: as a text, in
    /// a payload, in base64 and masked again, and what decides that a text
    /// need not be read lets it through where a mask changes it.
    fn shown_by_each_path(value: &str, given: &str, shown: &str, cut: bool) {
        use base64::Engine as _;
        let (masks, row) = (scrub(&[value]), format!("{value} in {given}"));
        assert_eq!(text(given, &[value], cut), shown, "{row}");
        assert_eq!(masked_again(&[value], given, cut), shown, "{row}, masked again");
        let changes = shown != given;
        let payload = json!({ "note": given }).to_string();
        assert!(!changes || masks.may_hold(&payload), "{row}: may hold it");
        let encoded = base64::engine::general_purpose::STANDARD.encode(given);
        assert_eq!(masks.hides_in_base64(&encoded, cut, 0), changes, "{row}, in base64");
        if !cut {
            assert_eq!(input_of(payload.as_bytes(), &[value]), json!({ "note": shown }), "{row}, in a payload");
        }
    }

    /// Nothing of the values is shown of `given`, which holds `mark` in them,
    /// on each path that cuts the start of a value off the end of a text.
    fn hidden_at_the_end(values: &[&str], given: &str, mark: &str) {
        use base64::Engine as _;
        let shown = Shown(Arc::new(scrub(values)));
        let cut_json = json!({ "note": given }).to_string();
        let cut_json = cut_json.strip_suffix("\"}").expect("a string last");
        let encoded = base64::engine::general_purpose::STANDARD.encode(given);
        let kept = json!({ "data_base64": encoded }).to_string();
        let cut_key = format!("{{\"a\":1,{}", cut_json.strip_prefix("{\"note\":").expect("the key first"));
        for (path, got) in [
            ("error", shown.error(given)),
            ("a cut text", shown.text(given, true)),
            ("a JSON text cut in a string", shown.text(cut_json, true)),
            ("an object cut in a key", shown.text(&cut_key, true)),
            ("a cut base64 field", shown.text(&kept[..kept.len() - 2], true)),
        ] {
            assert!(!got.contains(mark) && !got.contains(&encoded), "{path}: {given:?} shows {got}");
        }
    }

    #[test]
    fn a_value_that_ends_a_text_is_taken_out_though_its_end_starts_one() {
        let lines = ["-----BEGIN PRIVATE KEY-----", "MIIEvQz71MADEUP", "-----END PRIVATE KEY-----"];
        for pem in [lines.join("\n"), lines.join("\r\n")] {
            let written = pem.replace('\r', "\\r").replace('\n', "\\n");
            for given in [format!("401: the key {pem}"), format!("401: the key {written}"), json!({ "k": pem }).to_string()] {
                hidden_at_the_end(&[&pem], &given, "Qz71");
            }
            assert_eq!(Shown(Arc::new(scrub(&[&pem]))).error(&format!("401: {pem}")), "401: <secret>");
        }
        let hook = "https://hooks.example/T0/Qz72fQ2pL/orders";
        hidden_at_the_end(&[hook, "orders-rw-77"], &format!("502 from {hook}"), "Qz72");
        // a value that stands over the start of another goes whole with it
        let (a, b, c) = ("Qz73a-first-mnop", "mnop-Qz73b-rstu", "rstu-Qz73c-last");
        for given in [format!("k {a}-Q"), format!("k {a}-Qz73b-rstu-Qz"), format!("k {a}-Qz73b-rstu-Qz73c-last")] {
            hidden_at_the_end(&[a, b, c], &given, "Qz73");
        }
        // a value that starts with its own end: whole, twice, one byte short
        let own = "Kw7p-Qz74-Kw7p";
        let short = &own[..own.len() - 1];
        for given in [own.to_string(), format!("{own}{own}"), format!("{own}{short}"), short.to_string()] {
            hidden_at_the_end(&[own], &format!("seen {given}"), "Qz74");
            hidden_at_the_end(&[own], &format!("seen {given}\u{FFFD}"), "Qz74");
        }
        assert_eq!(Shown(Arc::new(scrub(&[own]))).error(&format!("seen {own}")), "seen <secret>");
        // a quote of the value closes the string of a JSON text it is written in
        let quoting = "Qz75\"XEED-Qz75";
        hidden_at_the_end(&[quoting], &format!("{{\"note\":\"{quoting}"), "XEED");
    }

    #[test]
    fn a_value_is_found_without_the_white_space_at_its_ends() {
        let token = "Qz81-made-up-token";
        for value in [format!("{token}\n"), format!("{token}\r\n"), format!("  {token}  "), format!("\u{a0}{token}\u{a0}"), format!("{token}%0A")] {
            shown_by_each_path(&value, &format!("sent {token} on"), "sent <secret> on", false);
            hidden_at_the_end(&[&value], &format!("401: {token}"), "Qz81");
        }
        let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQz82MADEUP\n-----END PRIVATE KEY-----";
        let kept = format!("{pem}\n");
        shown_by_each_path(&kept, &format!("key {pem} refused"), "key <secret> refused", false);
        hidden_at_the_end(&[&kept], &format!("401: the key {pem}"), "Qz82");
        // too little is left of it without its blanks
        assert!(read_forms(b"  ok ").iter().all(|form| form != b"ok"));
        // one that is plain without them is taken out where it stands alone
        shown_by_each_path("user\n", "user of users", "<secret> of users", false);
        // and one with none at its ends learns nothing more
        assert!(read_forms(token.as_bytes()).is_empty());
    }

    #[test]
    fn what_a_plain_value_may_stand_beside() {
        // a reader sees the value there as a word of its own
        let alone = [
            "the password is \"hunter\"",
            "the password is “hunter”",
            "password ‘hunter’ refused",
            "mot de passe «hunter» refusé",
            "mot de passe « hunter » refusé",
            "mot de passe «\u{a0}hunter\u{a0}» refusé",
            "mot de passe :\u{a0}hunter",
            "Kennwort „hunter“ abgelehnt",
            "密码：hunter",
            "hunter，错误",
            "密码是 hunter。",
            "login failed—hunter",
            "login–hunter",
            "app→hunter",
            "•hunter",
            "app·hunter",
            "…hunter",
            "hunter…",
            "✗hunter",
            "pw\u{200b}hunter",
            "\u{feff}hunter",
            "\u{fffd}hunter\u{fffd}",
            "€54321",
            "54321°",
            "§54321",
            "password \\u201chunter\\u201d",
            "password&nbsp;hunter",
            "password&#160;hunter",
            "password%C2%A0hunter",
            "&laquo;hunter&raquo;",
            "\u{1b}[33mhunter\u{1b}[0m",
            "\\u001b[33mhunter\\u001b[0m",
            "\\x1b[33mhunter\\x1b[0m",
            "\\e[33mhunter\\e[0m",
            "mysql -uapp -phunter -h db",
            "--pass=hunter",
            "pw=\\'hunter\\'",
            "app\\thunter\\tx",
            "app\\nhunter\\nx",
            "b'hunter'",
            "app_hunter_db",
            "postgres://hunter@db/x",
            "postgres://app:hunter@db/x",
            "app:hunter",
            "connect db.internal:54321: refused",
            "#54321",
            "-54321",
            "+54321",
            "port 54321.",
            "port 54321, then",
            "hunter\u{301}",
            "🔑hunter",
        ];
        for given in alone {
            let shown = Shown(Arc::new(scrub(&["hunter", "54321"]))).text(given, false);
            assert!(!shown.contains("hunter") && !shown.contains("54321"), "{given:?} is shown as {shown:?}");
        }
        // it is part of another word or number there, or of an escape that
        // no reading knows
        let part = [
            "app\\0hunter\\0",
            "app\\x00hunter\\x00",
            "app\\000hunter\\000",
            "app\\vhunter",
            "app\\ahunter",
            "password=3Dhunter=0A",
            "app^Mhunter^M",
            "(pw=\\2ahunter)",
            "password HUNTER",
            "port54321",
            "54321ms",
            "54,321 and 54.321",
            "54321.5",
            "54321,5",
            "54321e3",
            "154321",
            "٣54321",
            "1,54321,2",
            "1.54321.2",
            "hunters",
            "éhunter",
            "密hunter",
            "54321ᵉ",
        ];
        for given in part {
            let shown = Shown(Arc::new(scrub(&["hunter", "54321"]))).text(given, false);
            assert!(!shown.contains("<secret>"), "{given:?} is shown as {shown:?}");
        }
    }

    #[test]
    fn an_element_that_its_sender_cut_keeps_no_value() {
        let (made, other) = ("Zq7-made-up", "Kp61-other-0061");
        let conf = "<conf><user>ann</user><secret>";
        for given in [
            format!("<secret>{made}</secret>"),
            format!("<secret><![CDATA[{made}]]>"),
            format!("  <secret>{made}"),
            format!("{conf}{}...", &made[..8]),
            format!("{conf}{made}"),
            format!("<conf><secret>{made} [truncated]"),
            format!("<conf><secret>{made}</conf>"),
            format!("<conf><secret>{made}<user>ann</user></conf>"),
            format!("<conf>\n<secret>{made}\n<user>ann\n</conf>"),
            format!("\\u003csecret\\u003e{made}"),
        ] {
            let got = text(&given, &[other], false);
            assert!(!got.contains(&made[..6]), "{given}: {got}");
        }
    }

    #[test]
    fn a_plain_value_stays_in_a_subject_and_a_units_name() {
        let extras = Extras { emits: vec!["vx.orders.out".into(), "vx.Kq77-token-value.in".into()], ..Extras::default() };
        let record = rendered(&span(), extras, &["orders", "Kq77-token-value"]);
        assert_eq!(record["subject"], "vx.orders.in");
        assert_eq!(record["emits"], json!(["vx.orders.out", "vx.<secret>.in"]));
        assert_eq!(record["attributes"]["vejas.unit"], "flow:orders");
        let shown = Shown(Arc::new(scrub(&["orders", "Kq77-token-value"])));
        assert_eq!(shown.name("vx.orders.in"), "vx.orders.in");
        assert_eq!(shown.name("vx.Kq77-token-value.in"), "vx.<secret>.in");
    }

    #[test]
    fn a_value_that_ends_inside_an_escape_loses_no_end() {
        for end in ["%", "%4", "&b", "&amp;m", "\\u00"] {
            let value = format!("Qz83\\nbK&#39;UjXP{end}");
            let written = json!(value).to_string();
            shown_by_each_path(&value, &format!("say {written} to"), "say \"<secret>\" to", false);
        }
    }

    #[test]
    fn the_mark_of_the_masks_is_read_as_text() {
        let value = "Kp61-secret-mark-0061";
        let reason = "the key <secret> is refused: the account 4711 may not write";
        for given in [
            reason,
            "<secret>",
            "a <secret>, then <secret> and more",
            "&lt;/secret&gt; reads before <secret> opens",
            "could not reach <secret>-db.internal: timed out after 30 s",
            "keys <secret><secret> are refused: ask ann",
            "https://h/<secret>/orders",
            "'<secret>'",
            "<secret>@host",
            "<masked> and <secret>: expired",
        ] {
            shown_by_each_path(value, given, given, false);
        }
        shown_by_each_path(value, &format!("the key {value} is refused: {reason}"), &format!("the key <secret> is refused: {reason}"), false);
        // an element of that name is masked: one that is closed, cut, or
        // written another way
        let closed = format!("&lt;/secret{}", "&gt;");
        for (given, shown) in [
            ("<secret>hunter2</secret>", "<secret><masked></secret>".to_string()),
            ("<secret>hunter2</SECRET> x", "<secret><masked>".to_string()),
            ("<secret>hunter2…", "<secret><masked>".to_string()),
            ("<secret>hunter2%E2%80%A6", "<secret><masked>".to_string()),
            ("<secret id=\"1\">hunter2", "<secret id=\"1\"><masked>".to_string()),
            ("<ns:secret>hunter2", "<ns:secret><masked>".to_string()),
            ("<Secret>hunter2", "<Secret><masked>".to_string()),
            (&format!("<secret>hunter2{closed}"), format!("<secret><masked>")),
            // one that its sender cut and did not say so: what follows its
            // tag runs to the end of the text
            ("token <secret>hunter2", "token <secret><masked>".to_string()),
            ("<secret>hunter2...", "<secret><masked>".to_string()),
            ("  <secret>hunter2\n", "  <secret><masked>".to_string()),
            ("<secret>hunter2</conf>", "<secret><masked></conf>".to_string()),
            // and one beside another element
            ("<conf><secret>hunter2 [truncated]", "<conf><secret><masked>".to_string()),
            ("<conf>\n<secret>hunter2\n<user>ann\n</conf>", "<conf>\n<secret><masked><user>".to_string()),
            ("</secret> closes before <secret>hunter2 opens", "</secret> closes before <secret><masked>".to_string()),
            ("<?xml?> <secret>hunter2 and more", "<?xml?> <secret><masked>".to_string()),
        ] {
            let got = text(given, &[value], false);
            assert!(!got.contains("hunter2"), "{given}: {got}");
            assert!(got.starts_with(&shown), "{given}: {got}");
        }
        // and one in a text that was cut
        assert_eq!(text("<secret>hunter2", &[value], true), "<secret><masked>");
        // masked twice, the text is the same
        let once = text("a <secret>: hunter2", &[value], false);
        assert_eq!(text(&once, &[value], false), once);
    }

    #[test]
    fn what_closes_a_mark_is_looked_for_once_a_text() {
        let masks = scrub(&["Kp62-many-marks-0062"]);
        let reads = || CLOSER_READS.with(|n| n.get());
        let many = "<secret> and ".repeat(10_000);
        let before = reads();
        assert_eq!(masks.scrubbed(&many, false), many);
        assert_eq!(reads() - before, 1);
        let before = reads();
        masks.scrubbed(&"<name> and ".repeat(100), false);
        assert_eq!(reads() - before, 0);
    }

    #[test]
    fn a_plain_value_is_a_number_of_json_or_is_not_in_it() {
        for (value, given, shown) in [
            ("5432", r#"{"port":5432,"n":-5432}"#, r#"{"port":"<secret>","n":"<secret>"}"#),
            ("5432", r#"{"amount":15432,"n":[54321,5432.5,0.5432]}"#, r#"{"amount":15432,"n":[54321,5432.5,0.5432]}"#),
            ("5432", r#"{"port":5432.0}"#, r#"{"port":"<secret>"}"#),
            ("5432", r#"{"port":"5432"}"#, r#"{"port":"<secret>"}"#),
            ("user", r#"{"n":[1,2.5,null,true]}"#, r#"{"n":[1,2.5,null,true]}"#),
            // any other value is taken out of a number that holds it
            ("123456789012", r#"{"n":91234567890120}"#, r#"{"n":"<secret>"}"#),
            ("54.32", r#"{"n":154.321}"#, r#"{"n":"<secret>"}"#),
        ] {
            let read: Value = serde_json::from_str(shown).unwrap();
            assert_eq!(input_of(given.as_bytes(), &[value]), read, "{value}");
            assert!(shown == given || scrub(&[value]).may_hold(given), "{value} in {given}: may hold it");
        }
    }

    #[test]
    fn a_plain_value_stays_in_a_key() {
        for (value, given, shown) in [
            ("user", r#"{"user":"ann","user_id":7}"#, r#"{"user":"ann","user_id":7}"#),
            ("user", r#"{"a":{"user":"user"}}"#, r#"{"a":{"user":"<secret>"}}"#),
            ("5432", r#"{"5432":5432}"#, r#"{"5432":"<secret>"}"#),
            ("Production", r#"{"in Produ…":1}"#, r#"{"in Produ…":1}"#),
            // two keys that differ stay two
            ("user", r#"{"user-1":1,"user-2":2}"#, r#"{"user-1":1,"user-2":2}"#),
            // any other value is taken out of a key too
            ("hunter2", r#"{"xhunter2":1}"#, r#"{"x<secret>":1}"#),
            ("hunter2", r#"{"xhunt…":1}"#, r#"{"x<secret>…":1}"#),
        ] {
            assert_eq!(input_of(given.as_bytes(), &[value]).to_string(), shown, "{value}");
            // and in the JSON a string holds, or a text that was cut
            let held = json!({ "body": given }).to_string();
            assert_eq!(input_of(held.as_bytes(), &[value])["body"], shown, "{value}, in a string");
        }
        let cut = text(r#"{"user":"user","n":"ab"#, &["user"], true);
        assert_eq!(cut, r#"{"user":"<secret>","n":"ab"#);
    }

    #[test]
    fn overlapping_vault_values_go_as_one() {
        // the short one starts first: replaced alone, it would leave "e-f"
        assert_eq!(text("xa-bcde-fy", &["bcde-f", "a-bcd"], false), "x<secret>y");
        assert_eq!(text("one s3cr3t, two s3cr3t", &["s3cr3t"], false), "one <secret>, two <secret>");
        assert_eq!(text("nothing here", &["s3cr3t"], false), "nothing here");
    }

    #[test]
    fn a_cut_text_loses_what_could_start_a_vault_value() {
        let cut = text("the key is sk_live_ab", &["sk_live_abcdef"], true);
        assert!(!cut.contains("sk_live"), "{cut}");
        // whole, the same text keeps its end: no value is there
        assert_eq!(text("the key is sk_live_ab", &["sk_live_abcdef"], false), "the key is sk_live_ab");
        // the first word of a value is no start of it; more of it, or less
        // than the word, is one
        let values = ["write-made-up-operator-token", "Bearer abcdef0123", "PROD_made-up-key-5"];
        let exported = Exported(scrub(&values));
        for (error, shown) in [
            ("a viewer may not write", "a viewer may not write"),
            ("no PROD", "no PROD"),
            ("expected Bearer", "expected Bearer"),
            ("a viewer may not write-", "a viewer may not "),
            ("sent write-ma", "sent "),
            ("a viewer may not writ", "a viewer may not "),
            ("rewrite", "re"),
            ("expected Bearer ", "expected "),
        ] {
            assert_eq!(exported.error(error, 1024), shown, "{error}");
        }
        // a JSON string that stops inside an escape ends in more than its word
        let value = [r"DOMAIN\made-up-account"];
        let shown = text(r#"{"note":"the DOMAIN\"#, &value, false);
        assert!(!shown.contains("DOMAIN"), "{shown}");
        // and where a text was cut inside it
        for (before, shown) in [("may not write", "may not write"), ("sent write-ma", "sent <secret>")] {
            let cut = |start: &str| format!("{start}{CUT_MARK} and more");
            assert_eq!(text(&cut(before), &values, false), cut(shown));
        }
    }

    #[test]
    fn values_that_cannot_be_indexed_keep_every_string_out() {
        let mut s = scrub(&[]);
        s.vault = Arc::new(Vault::Unusable);
        let mut out = String::new();
        s.write_text(&mut out, "anything at all", false, usize::MAX);
        assert_eq!(out, r#""<secret>""#);
    }

    #[test]
    fn a_text_that_names_a_key_loses_its_value() {
        let t = |s: &str| text(s, &[], false);
        assert_eq!(t("POST https://h/x?api_key=abc123&x=1 failed"), "POST https://h/x?api_key=<masked>&x=1 failed");
        assert_eq!(
            t("grant_type=client_credentials&client_secret=s3&scope=a"),
            "grant_type=client_credentials&client_secret=<masked>&scope=a"
        );
        assert_eq!(t("https://user:pa55word@host/path"), "https://user:<masked>@host/path");
        assert_eq!(t("http://host:8080/path"), "http://host:8080/path");
        assert_eq!(t("Authorization: Bearer abc.def\nnext: line"), "Authorization: <masked>\nnext: line");
        // a value runs over its spaces up to the next key
        assert_eq!(t("Authorization=Bearer abc.def x"), "Authorization=<masked>");
        assert_eq!(t("Authorization=Bearer abc.def user=ana"), "Authorization=<masked> user=ana");
        assert_eq!(t("<wsse:Password>hunter2</wsse:Password>"), "<wsse:Password><masked></wsse:Password>");
        assert_eq!(t(r#"<login password="hunter2" user="ana"/>"#), r#"<login password=<masked> user="ana"/>"#);
        // JSON that was cut: the open value goes to the end
        assert_eq!(t(r#"{"user":"ana","password":"hun"#), r#"{"user":"ana","password":"<masked>""#);
        assert_eq!(t(r#"{"secret":{"a":"b"},"n":1}"#), r#"{"secret":"<masked>","n":1}"#);
        // a key that is no credential is searched inside
        assert_eq!(
            t("token_url=https://idp/?client_secret=x&y=1"),
            "token_url=https://idp/?client_secret=<masked>&y=1"
        );
        assert_eq!(t("no pairs in this text"), "no pairs in this text");
    }

    #[test]
    fn a_string_inside_json_is_scrubbed_as_text() {
        let i = input_of(br#"{"url":"https://h/?api_key=k-1","body":"{\"password\":\"x\"}"}"#, &[]);
        assert_eq!(i["url"], "https://h/?api_key=<masked>");
        assert_eq!(i["body"], r#"{"password":"<masked>"}"#);
    }

    /// One hop as the judgement and the search read it.
    fn hop_of(unit: &str, id: &str, at: u64, attempt: u64, ok: bool) -> Value {
        json!({"trace_id": "a".repeat(32), "span_id": format!("{at:016x}"), "unit": unit, "kind": "consumer",
            "start_us": at, "ok": ok, "error": if ok { Value::Null } else { json!(format!("no at {at}")) },
            "attributes": {"messaging.message.id": id, "vejas.delivery.attempt": attempt}})
    }

    #[test]
    fn an_event_is_judged_from_all_its_hops() {
        let judged = |hops: &[Value]| {
            let mut judged = Judged::default();
            hops.iter().for_each(|hop| judged.put(&Tried::deserialize(hop).unwrap()));
            judged.failed().map(|(unit, error)| (unit.as_str().unwrap().to_string(), error.as_str().unwrap().to_string()))
        };
        let step = |at, attempt, ok| hop_of("flow:two", "7", at, attempt, ok);
        assert_eq!(judged(&[hop_of("flow:one", "3", 1, 1, true), step(2, 1, true)]), None);
        // failed, then went through: whatever the order they are read in
        assert_eq!(judged(&[step(2, 1, false), step(3, 2, true)]), None);
        assert_eq!(judged(&[step(3, 2, true), step(2, 1, false)]), None);
        // two messages of a unit, one failed
        let two = judged(&[hop_of("flow:two", "8", 2, 1, false), hop_of("flow:two", "9", 3, 1, true)]);
        assert_eq!(two, Some(("flow:two".into(), "no at 2".into())));
        // a dead letter: the unit after the one that mentions failed five times
        let mut dead = vec![hop_of("flow:one", "3", 1, 1, true)];
        dead.extend((1..=5).map(|n| step(1 + n, n, false)));
        assert_eq!(judged(&dead), Some(("flow:two".into(), "no at 6".into())));
        // its replay is the message that died
        let mut replay = hop_of("flow:two", "20", 30, 1, true);
        replay["attributes"]["vejas.replay_of"] = json!("7");
        dead.push(replay);
        assert_eq!(judged(&dead), None);
        // a call that the flow caught says nothing
        let mut call = hop_of("flow:one", "", 4, 0, false);
        call["kind"] = json!("internal");
        assert_eq!(judged(&[hop_of("flow:one", "3", 1, 1, true), call]), None);
        // a long trace: every hop counts, the last as the first
        let mut long: Vec<Value> = (0..300).map(|n| hop_of("flow:fan", &n.to_string(), n + 1, 1, true)).collect();
        long.push(hop_of("flow:fan", "150", 400, 2, false));
        assert_eq!(judged(&long), Some(("flow:fan".into(), "no at 400".into())));
    }

    #[test]
    fn a_search_counts_the_events_found_and_the_messages_kept_by_their_start() {
        let big = format!(r#"{{"note":"{}","order":"SHOP-7002"}}"#, "x".repeat(20 * 1024));
        let long = render(&span(), &with_input(big.as_bytes()), &scrub(&[])).into_bytes();
        let hop = |trace: usize| {
            let hop = json!({"trace_id": format!("{trace:032}"), "unit": "flow:o", "input": {"customer": "C-17"}});
            serde_json::to_vec(&hop).unwrap()
        };
        let mut hits = Hits::new("C-17", shown().again());
        hits.put(&long, 1);
        (1..=50).chain([50]).enumerate().for_each(|(seq, trace)| hits.put(&hop(trace), seq as u64 + 2));
        let listed = hits.newest(20);
        assert_eq!((listed.len(), hits.found.len(), hits.searched, hits.cut), (20, 50, 52, 1));
        assert_eq!(listed[0]["trace_id"], format!("{:032}", 50));
        // one trace, however its records write the id
        let mut hits = Hits::new("C-17", shown().again());
        for id in ["ab".repeat(16), "AB".repeat(16)] {
            hits.put(&serde_json::to_vec(&json!({"trace_id": id, "unit": "C-17"})).unwrap(), 1);
        }
        assert_eq!((hits.found.len(), hits.found.keys().next()), (1, Some(&"ab".repeat(16))));
        // what stands past the start of a long message is not found
        let mut hits = Hits::new("SHOP-7002", shown().again());
        hits.put(&long, 1);
        assert_eq!((hits.found.len(), hits.cut), (0, 1));
    }

    #[test]
    fn a_big_payload_keeps_its_size_and_a_masked_preview() {
        let big = format!(r#"{{"api_key":"hunter2","blob":"{}"}}"#, "x".repeat(40_000));
        let kept = Kept::copy(big.as_bytes());
        // the hot path copies no more than it can show
        assert_eq!((kept.bytes.len(), kept.len, kept.whole()), (INPUT_MAX, big.len(), false));
        let i = &rendered(&span(), Extras { input: Some(kept), ..Extras::default() }, &[])["input"];
        assert_eq!(i["truncated"], true);
        assert_eq!(i["bytes"], big.len());
        let preview = i["preview"].as_str().unwrap();
        assert!(preview.len() <= PREVIEW_MAX + "…".len());
        assert!(!preview.contains("hunter2"));
        assert!(preview.contains(MASKED));
    }

    #[test]
    fn a_big_payload_masks_a_pair_in_its_preview() {
        let big = format!(
            r#"{{"headers":[{{"name":"X-Id","value":"7"}},{{"value":"Bearer abc","name":"Authorization"}}],"blob":"{}"}}"#,
            "x".repeat(40_000)
        );
        let i = &rendered(&span(), with_input(big.as_bytes()), &[])["input"];
        let preview = i["preview"].as_str().unwrap();
        assert!(!preview.contains("Bearer abc") && preview.contains(r#""value":"7""#), "{preview}");
    }

    #[test]
    fn a_cut_json_text_is_made_whole_to_be_read_as_json() {
        let whole = |t: &str| {
            made_whole(t, false).map(|w| format!("{}{}{}", &t[..w.keep], if w.string.is_some() { "\"" } else { "" }, w.closers))
        };
        for (cut, made) in [
            (r#"{"a":1,"b":"x"#, r#"{"a":1,"b":"x"}"#),
            (r#"{"a":[1,2,"#, r#"{"a":[1,2]}"#),
            (r#"{"a":1,"pass"#, r#"{"a":1}"#),
            (r#"{"a":1,"b":"#, r#"{"a":1}"#),
            (r#"{"a":1,"b":""#, r#"{"a":1,"b":""}"#),
            (r#"{"a":{"b":tru"#, r#"{"a":{}}"#),
            (r#"{"a":12"#, "{}"),
            (r#" [{"x":"a\"#, r#" [{"x":"a"}]"#),
            (r#"{"x":"a\u00"#, r#"{"x":"a"}"#),
            (r#"{"x":"\ud83d\ude"#, r#"{"x":""}"#),
            (r#"{"x":"\ud83d\ude00"#, r#"{"x":"\ud83d\ude00"}"#),
            (r#"{"a":1}"#, r#"{"a":1}"#),
        ] {
            assert_eq!(whole(cut).as_deref(), Some(made), "{cut}");
        }
        for not_one in [r#"{"a":1} {"b":2}"#, r#"{"a":1]"#, "a=1", r#""text"#, ""] {
            assert_eq!(whole(not_one), None, "{not_one}");
        }
    }

    /// Every cut point of documents with a credential planted in each shape
    /// the scrub reads: no three characters of it are shown (four of a value
    /// handed out, a shorter start of which is no value yet).
    #[test]
    fn no_credential_is_shown_wherever_its_text_is_cut() {
        const VAULT: &str = "VAULTQZXJ3386-handed";
        let s = scrub(&[VAULT]);
        let docs = [
            (r#"{"id":7,"password":"PWQZXJ7731","user":"bob"}"#, "PWQZXJ7731"),
            (r#"{"id":7,"api_key":"AKQZXJ8842","n":1}"#, "AKQZXJ8842"),
            (r#"{"accessToken":"ATQZXJ9953","x":[1,2]}"#, "ATQZXJ9953"),
            (r#"{"pin":1,"password":99887766,"z":1}"#, "99887766"),
            (r#"{"headers":[{"name":"X-Id","value":"7"},{"name":"Authorization","value":"Bearer HVQZXJ1164"}],"b":1}"#, "HVQZXJ1164"),
            (r#"{"note":"VAULTQZXJ3386-handed","id":9}"#, VAULT),
            (r#"{"body":"{\"password\":\"NJQZXJ4497\",\"a\":1}","id":2}"#, "NJQZXJ4497"),
            (r#"{"body":"{\"headers\":[{\"name\":\"Authorization\",\"value\":\"Bearer NHQZXJ5590\"}]}","id":2}"#, "NHQZXJ5590"),
            (r#"{"log":"connect token=TKQZXJ5508 ok","id":3}"#, "TKQZXJ5508"),
            (r#"{"log":"Authorization: Bearer HDQZXJ6619\nnext","id":3}"#, "HDQZXJ6619"),
            (r#"{"dsn":"postgres://app:URQZXJ7720@db:5432/x","id":4}"#, "URQZXJ7720"),
            (r#"{"xml":"<apiKey><value>XKQZXJ8831</value></apiKey>","id":5}"#, "XKQZXJ8831"),
            (r#"{"xml":"<password>XPQZXJ9942</password>","id":5}"#, "XPQZXJ9942"),
            (r#"{"xml":"<secret>\n  <v>XSQZXJ1357</v>\n</secret>","id":5}"#, "XSQZXJ1357"),
            (r#"{"q":"a=1&client_secret=CSQZXJ2468&b=2","id":6}"#, "CSQZXJ2468"),
            (r#"{"env":[{"name":"DB_PASSWORD","value":"EVQZXJ3579"}]}"#, "EVQZXJ3579"),
            (r#"{"tags":[{"Key":"api_key","Value":"TGQZXJ4680"}]}"#, "TGQZXJ4680"),
            // a pair whose value comes first is masked once its name is read
            // whole; cut before, the value cannot be told from any other
            (r#"{"headers":[{"value":"Bearer HWQZXJ2275","name":"Authorization"}],"b":1}"#, "HWQZXJ2275"),
        ];
        let mut leaks = Vec::new();
        for (doc, token) in docs {
            let n = if token == VAULT { PREFIX_MIN } else { 3 };
            let from = if token == "HWQZXJ2275" { doc.find("Authorization\"").unwrap() + 13 } else { 1 };
            for k in (from..=doc.len()).filter(|&k| doc.is_char_boundary(k)) {
                let shown = shown_text(&s, &doc[..k], true);
                if token.as_bytes().windows(n).any(|w| shown.contains(std::str::from_utf8(w).unwrap())) {
                    leaks.push(format!("{}  =>  {shown}", &doc[..k]));
                }
            }
        }
        assert!(leaks.is_empty(), "{} leaks:\n{}", leaks.len(), leaks.join("\n"));
    }

    #[test]
    fn a_value_first_pair_cut_after_its_name_is_masked() {
        for t in [
            r#"{"headers":[{"value":"Bearer HWQZXJ2275","name":"Authorization"#,
            r#"{"headers":[{"value":"Bearer HWQZXJ2275","name":"Auth"#,
            r#"{"tags":[{"Value":"HWQZXJ2275","Key":"api_key"#,
            r#"{"headers":[{"value":"Bearer HWQZXJ2275","n\u0061me":"Authorization"#,
        ] {
            for cut in [true, false] {
                let shown = text(t, &[], cut);
                assert!(!shown.contains("HWQZXJ2275") && shown.ends_with(&t[t.len() - 4..]), "{shown}");
            }
        }
    }

    #[test]
    fn a_whole_text_that_stops_on_a_pairs_value_masks_it() {
        for t in [
            r#"{"env":[{"name":"DB_PASSWORD","value":12345678"#,
            r#"{"env":[{"name":"DB_PASSWORD","value":true,"n":1},{"name":"api_key","value":12345678"#,
            r#"{"a":1,"password":12345678"#,
        ] {
            let shown = text(t, &[], false);
            assert!(!shown.contains("12345678"), "{shown}");
            let shown = shown_json(&scrub(&[]), &serde_json::json!({ "body": t })).to_string();
            assert!(!shown.contains("12345678"), "{shown}");
        }
        // nor one cut after a number's dot or exponent
        for t in [
            r#"{"env":[{"name":"DB_PASSWORD","value":12345678."#,
            r#"{"env":[{"name":"DB_PASSWORD","value":-12345678e"#,
            r#"{"env":[{"name":"DB_PASSWORD","value":1234567.5e-"#,
        ] {
            let shown = text(t, &[], false);
            assert!(!shown.contains("1234"), "{shown}");
        }
        // one that ends on what JSON takes no value at still reads as JSON
        for t in [
            r#"{"env":[{"name":"DB_PASSWORD","value":"QQZXJ-sk-9"}],12"#,
            r#"[{"name":"DB_PASSWORD","value":"QQZXJ-sk-9"} 12"#,
        ] {
            let shown = text(t, &[], false);
            assert!(!shown.contains("QQZXJ") && shown.ends_with("12"), "{shown}");
        }
        // one that ends on what does not read as a value keeps it as a text
        assert_eq!(text(r#"{"a":1,"b":tru"#, &[], false), r#"{"a":1,"b":tru"#);
        assert_eq!(text(r#"{"a":[1,2e"#, &[], false), r#"{"a":[1,2e"#);
    }

    #[test]
    fn a_text_that_came_cut_keeps_its_end_and_its_pairs_masked() {
        let t = r#"{"headers":[{"name":"Authorization","value":"Bearer HVQZXJ1164"}],"amount":12"#;
        let shown = text(t, &[], false);
        assert!(!shown.contains("HVQZXJ1164") && shown.ends_with(r#""amount":12"#), "{shown}");
        let shown = shown_json(&scrub(&[]), &serde_json::json!({ "body": t })).to_string();
        assert!(!shown.contains("HVQZXJ1164"), "{shown}");
        // what its last string holds keeps its end too
        assert_eq!(text(r#"{"note":"[1,2,3"#, &[], false), r#"{"note":"[1,2,3"#);
        assert_eq!(text(r#"{"a":[1,{"b":tru"#, &[], false), r#"{"a":[1,{"b":tru"#);
        // escapes that do not read leave the rest of it read as JSON
        for t in [r#"{"name":"Authorization","value":"Bearer HXQZXJ3375","n":"a\x"#, "{\"name\":\"Authorization\",\"value\":\"Bearer HXQZXJ3375\",\"n\":\"a\tb"] {
            for cut in [true, false] {
                let shown = text(t, &[], cut);
                assert!(!shown.contains("HXQZXJ3375"), "{shown}");
            }
        }
    }

    #[test]
    fn a_shadow_run_reads_what_holds_no_credential() {
        let shown = Shown(Arc::new(scrub(&["8443", "844300000001", "tok-HANDED-7741"])));
        let event = json!({
            "auth_level": 3, "password_expired": true, "auth_type": "basic", "amount": 18443, "port": 8443,
            "auth": {"user": "bob", "mfa": false}, "next_token": null, "note": "tok-HANDED-7741",
            "headers": [{"name": "Authorization", "value": "Bearer x-1"}], "id": 5, "mfa_token": 482913,
            "pair": {"name": "api_key", "value": 77120}, "neg": -8443, "total": 120, "account": 1844300000001u64,
        });
        let (read, hidden) = shown.shadow_input(&event, &|_| true);
        // a number that holds a value handed out gives it back to any code
        // (`account - 1000000000000`): it stays out, and is named. A plain
        // value (`is_plain`) is out where it is the number
        assert_eq!(read, json!({
            "auth_level": MASKED, "password_expired": true, "auth_type": MASKED, "amount": 18443, "port": TAKEN_OUT,
            "auth": MASKED, "next_token": null, "note": TAKEN_OUT,
            "headers": [{"name": "Authorization", "value": MASKED}], "id": 5, "mfa_token": MASKED,
            "pair": {"name": "api_key", "value": MASKED}, "neg": TAKEN_OUT, "total": 120, "account": TAKEN_OUT,
        }));
        let paths = [
            "account", "auth", "auth_level", "auth_type", "headers[0].value", "mfa_token", "neg", "note", "pair.value", "port",
        ];
        assert_eq!(hidden, paths);
        // what it cannot read at all, it does not read
        let mut deep = json!("leaf");
        for _ in 0..120 {
            deep = json!({ "d": deep });
        }
        let (read, hidden) = shown.shadow_input(&deep, &|_| true);
        assert_eq!((read, hidden), (json!(TAKEN_OUT), vec!["event".to_string()]));
    }

    #[test]
    fn a_cut_xml_credential_with_a_child_is_masked() {
        let shown = shown_text(&scrub(&[]), r#"{"id":5,"xml":"<apiKey><value>k-8831"#, true);
        assert!(!shown.contains("8831") && shown.contains(r#""id":5"#), "{shown}");
    }

    #[test]
    fn a_shadow_runs_placeholder_is_shown_as_it_is() {
        let shown = shown();
        for text in ["<secret:demo/key>", "Bearer <secret:demo/key> sent", "a <secret:a/api_key> b <secret:x/y.z>"] {
            assert_eq!(shown.text(text, false), text);
            assert_eq!(shown.json(&json!({"note": text})), json!({"note": text}));
        }
        // a credential's name masks it as any value; a text that only looks
        // like one is read as before
        assert_eq!(shown.json(&json!({"password": "<secret:db/pw>"})), json!({"password": MASKED}));
        assert_eq!(shown.text("password: <secret:db/pw>", false), format!("password: {MASKED}"));
        for text in ["secret: hunter2", "<secret:>", "<secret:pw-77", "<secret:pw-77 sent"] {
            assert!(shown.text(text, false).contains(MASKED), "{text}");
        }
        assert!(shown.text("x <secret:dem", true).contains(MASKED));
        // an element whose prefix is `secret` is no placeholder
        let xml = shown.text("<secret:password>hunter2</secret:password>", false);
        assert!(xml.contains(MASKED) && !xml.contains("hunter2"), "{xml}");
    }

    #[test]
    fn a_whole_text_keeps_its_end() {
        for t in ["[1,2,3", "[WARN", r#"{"a":1,"b":22"#, r#"{"a":"x\"#] {
            assert_eq!(text(t, &[], false), t);
        }
        // one that only lacks its end is read as JSON: nothing of it is lost
        assert_eq!(text(r#"{"a":1,"password":"x"#, &[], false), r#"{"a":1,"password":"<masked>""#);
    }

    #[test]
    fn a_long_answer_is_scrubbed_before_it_is_cut() {
        let long = format!(r#"{{"id":"{}","api_key":"sk_live_1","more":"{}"}}"#, "i".repeat(300), "m".repeat(5000));
        let r = rendered(&span(), Extras { answer: Some(Kept::copy(long.as_bytes())), ..Extras::default() }, &[]);
        let answer = r["answer"].as_str().unwrap();
        assert!(answer.contains(MASKED) && !answer.contains("sk_live_1"), "{answer}");
        assert!(answer.len() <= TEXT_MAX + "…".len());
        // past what the hot path copies, it is scrubbed as text
        let huge = format!(r#"{{"api_key":"sk_live_2","blob":"{}"}}"#, "b".repeat(INPUT_MAX * 2));
        let r = rendered(&span(), Extras { answer: Some(Kept::copy(huge.as_bytes())), ..Extras::default() }, &[]);
        assert!(!r["answer"].as_str().unwrap().contains("sk_live_2"));
    }

    #[test]
    fn a_payload_that_is_not_json_is_kept_as_scrubbed_text() {
        assert_eq!(input_of(b"plain s3cr3t text \xff", &["s3cr3t"]), "plain <secret> text \u{fffd}");
        assert_eq!(input_of(b"user=ana&password=hunter2", &[]), "user=ana&password=<masked>");
        // trailing bytes after a JSON value, or too deep to read: text
        assert_eq!(input_of(br#"{"a":1} x"#, &[]), r#"{"a":1} x"#);
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        assert_eq!(input_of(deep.as_bytes(), &[]), deep.as_str());
    }

    #[test]
    fn a_fan_out_lists_each_subject_once_and_stays_small() {
        let mut emits: Vec<String> = (0..500).map(|i| format!("vx.fan.{i}")).collect();
        emits.insert(1, "vx.fan.0".into());
        let r = rendered(&span(), Extras { emits, ..Extras::default() }, &[]);
        let listed = r["emits"].as_array().unwrap();
        assert_eq!(listed.len(), EMITS_MAX);
        assert_eq!(listed[0], "vx.fan.0");
        assert_eq!(listed[1], "vx.fan.1");
        let few = vec!["vx.a".to_string(), "vx.b".into(), "vx.a".into()];
        let r = rendered(&span(), Extras { emits: few, ..Extras::default() }, &[]);
        assert_eq!(r["emits"], json!(["vx.a", "vx.b"]));
    }

    #[test]
    fn long_texts_are_cut_on_a_character_boundary() {
        let text = "é".repeat(TEXT_MAX);
        let cut = clip(&text, TEXT_MAX);
        assert!(cut.ends_with('…'));
        assert!(cut.len() <= TEXT_MAX + "…".len());
        assert_eq!(clip("short", TEXT_MAX), "short");
    }

    #[test]
    fn only_a_trace_id_reads_a_trace() {
        assert_eq!(
            trace_key(" 4BF92F3577B34DA6A3CE929D0E0E4736 ").as_deref(),
            Some("4bf92f3577b34da6a3ce929d0e0e4736")
        );
        assert_eq!(trace_key("00000000000000000000000000000000"), None);
        assert_eq!(trace_key("4bf92f3577b34da6"), None);
        // a filter wildcard is no trace id
        assert_eq!(trace_key("4bf92f3577b34da6a3ce929d0e0e47>*"), None);
    }

    #[test]
    fn a_search_reads_payloads_and_names_not_ids_or_timings() {
        let hop: Value = rendered(&span(), with_input(br#"{"order":4711}"#), &[]);
        assert!(mentions(&hop, "4711"));
        assert!(mentions(&hop, "orders.in"));
        assert!(mentions(&hop, "flow:orders"));
        // the start time, 1764118847112345, holds "4711" too: not a match
        let mut quiet = hop.clone();
        quiet["input"] = json!({"order": 1});
        assert!(!mentions(&quiet, "4711"));
        assert!(!mentions(&quiet, "4bf92f35"));
        // a tool's run, by its name and its caller's trace; no other attribute
        quiet["attributes"] = json!({"vejas.tool": "flow_look", "vejas.caller.trace_id": "7af7651916cd43dd",
            "vejas.flow.version": "c0ffee"});
        assert!(mentions(&quiet, "flow_look") && mentions(&quiet, "7af76519"));
        assert!(!mentions(&quiet, "c0ffee"));
        assert!(contains(b"abc", b"") && contains(b"abc", b"bc") && !contains(b"abc", b"cd"));
    }

    // ── what a second review found the scrub let through (2026-11-26) ──

    fn with_error(e: &str) -> Span {
        let mut s = span();
        s.error = Some(e.to_string());
        s
    }

    fn with_answer(bytes: &[u8]) -> Extras {
        Extras { answer: Some(Kept::copy(bytes)), ..Extras::default() }
    }

    /// A record, which must be JSON.
    fn record_of(span: &Span, extras: Extras, secrets: &[&str]) -> String {
        let out = render(span, &extras, &scrub(secrets));
        serde_json::from_str::<Value>(&out).unwrap_or_else(|e| panic!("not JSON ({e}): {out}"));
        out
    }

    #[test]
    fn a_url_gives_its_password_and_leaves_the_rest_to_be_read() {
        let t = |s: &str| text(s, &[], false);
        // a URL with no userinfo no longer swallows the key after it
        assert_eq!(
            t("endpoint=https://h&password=K1&next=https://x"),
            "endpoint=https://h&password=<masked>&next=https://x"
        );
        assert_eq!(
            t(r#"{"url":"https://api.example.com","api_key":"K2"#),
            r#"{"url":"https://api.example.com","api_key":"<masked>""#
        );
        let out = record_of(&with_error(r#"HTTP 401: {"issuer":"https://idp.example.com","client_secret":"K3"}"#), Extras::new(), &[]);
        assert!(!out.contains("K3"), "{out}");
        let body = input_of(br#"{"body":"{\"url\":\"https://a.example\",\"api_key\":\"K4\"}"}"#, &[]);
        assert!(!body.to_string().contains("K4"), "{body}");
        // the userinfo ends at the authority's last @, # and @ in a password included
        assert_eq!(t("redis://default:K5#x@redis:6379"), "redis://default:<masked>@redis:6379");
        assert_eq!(t("amqp://user:p@K6@host/vh"), "amqp://user:<masked>@host/vh");
        assert_eq!(
            t("smtp://alice@example.com:K7@smtp.example.com:587"),
            "smtp://alice@example.com:<masked>@smtp.example.com:587"
        );
        // a userinfo with no password is often a token
        assert_eq!(t("git clone https://K8@github.com/o/r.git"), "git clone https://<masked>@github.com/o/r.git");
        assert_eq!(t("http://host:8080/path"), "http://host:8080/path");
    }

    #[test]
    fn json_held_in_a_string_is_read_at_any_depth() {
        // an answer that is a JSON string holding JSON
        let r = rendered(&span(), with_answer(br#""{\"password\":\"K1\"}""#), &[]);
        let answer: String = serde_json::from_str(r["answer"].as_str().unwrap()).unwrap();
        assert_eq!(answer, r#"{"password":"<masked>"}"#);
        // SNS in SQS: JSON in a string in a string
        let i = input_of(br#"{"Body":"{\"Type\":\"Notification\",\"Message\":\"{\\\"password\\\":\\\"K2\\\"}\"}"}"#, &[]);
        assert!(!i.to_string().contains("K2"), "{i}");
        let inner: Value = serde_json::from_str(i["Body"].as_str().unwrap()).unwrap();
        let message: Value = serde_json::from_str(inner["Message"].as_str().unwrap()).unwrap();
        assert_eq!(message["password"], MASKED);
        // in a text, escaped once or twice
        assert_eq!(
            text(r#"HTTP 400: {"echo":"{\"password\":\"K3\"}"}"#, &[], false),
            r#"HTTP 400: {"echo":"{\"password\":\"<masked>\"}"}"#
        );
        let twice = r#"x {"Body":"{\"Message\":\"{\\\"api_key\\\":\\\"K4\\\",\\\"n\\\":1}\"}"}"#;
        let out = text(twice, &[], false);
        assert!(!out.contains("K4") && out.contains(r#"\\\"n\\\":1"#), "{out}");
        // an object under the key, escaped, goes whole
        let out = text(r#"x {"s":"{\"secret\":{\"a\":\"K5\",\"b\":[1]},\"keep\":2}"}"#, &[], false);
        assert_eq!(out, r#"x {"s":"{\"secret\":\"<masked>\",\"keep\":2}"}"#);
    }

    #[test]
    fn other_languages_give_keys_and_values_too() {
        let t = |s: &str| text(s, &[], false);
        assert_eq!(t("{'user': 'ana', 'password': 'K1'}"), "{'user': 'ana', 'password': '<masked>'}");
        let out = record_of(&with_error("exit 1: {'User-Agent': 'x', 'Authorization': 'Bearer K2'}"), Extras::new(), &[]);
        assert!(!out.contains("K2"), "{out}");
        assert_eq!(t(r#"{"password"=>"K3"}"#), r#"{"password"=>"<masked>"}"#);
        assert_eq!(t("Array ( [password] => K4 )"), "Array ( [password] => <masked> )");
        assert_eq!(t("user%5Bpassword%5D=K5&commit=Log+in"), "user%5Bpassword%5D=<masked>&commit=Log+in");
        assert_eq!(t(r#"level=error password="pa\"K6" user=ana"#), "level=error password=<masked> user=ana");
        assert_eq!(t("password = K7"), "password = <masked>");
        assert_eq!(t("authorization=bearer K8"), "authorization=<masked>");
        assert_eq!(t("<login password='K9' user='ana'/>"), "<login password=<masked> user='ana'/>");
    }

    #[test]
    fn an_xml_value_goes_to_its_end_tag() {
        let t = |s: &str| text(s, &[], false);
        assert_eq!(t("<Password><![CDATA[K1]]></Password>"), "<Password><masked></Password>");
        assert_eq!(t("<ClientSecret><Value>K2</Value></ClientSecret>"), "<ClientSecret><masked></ClientSecret>");
        assert_eq!(t(r#"<a:Password xmlns:a="x">K3</a:Password>"#), r#"<a:Password xmlns:a="x"><masked></a:Password>"#);
        // cut before its end tag: the rest goes
        assert_eq!(text("<x><Password>K4 and more", &[], true), "<x><Password><masked>");
    }

    #[test]
    fn a_header_or_a_yaml_key_masks_its_line() {
        let t = |s: &str| text(s, &[], false);
        assert_eq!(t("password:\n  K1\nnext: v"), "password:\n  <masked>\nnext: v");
        assert_eq!(t("Authorization:Bearer K2"), "Authorization:<masked>");
        // Digest: quoted parameters, commas between them
        let out = t(r#"Authorization: Digest username="a", response="K3""#);
        assert!(!out.contains("K3"), "{out}");
        // a header inside a JSON string: its closing quote ends the line
        assert_eq!(
            t(r#"{"note":"Authorization: Bearer K4","x":"keep"#),
            r#"{"note":"Authorization: <masked>","x":"keep"#
        );
        assert_eq!(t("{\"password\":\n  \"K5\"} x"), "{\"password\":\n  \"<masked>\"} x");
    }

    #[test]
    fn a_header_value_that_runs_on_still_leaves_the_next_credential_masked() {
        // the header's value is guessed to end at the quote before "n", inside
        // the value of x-auth: what follows must not escape
        let t = r#"x {"a":"["client_secret: Bearer K1",{"x-auth":{"inner":"K2","n":["K3",1]}}]"}"#;
        let out = text(t, &[], false);
        assert!(!out.contains("K1") && !out.contains("K2") && !out.contains("K3"), "{out}");
    }

    #[test]
    fn a_vault_value_is_found_as_a_text_escapes_it() {
        // escaped by the JSON around it, in a cut preview
        let big = format!(r#"{{"note":"pa\"ss-Word-K1x","blob":"{}"}}"#, "x".repeat(20_000));
        let i = input_of(big.as_bytes(), &["pa\"ss-Word-K1x"]);
        assert!(!i.to_string().contains("ss-Word-K1x"), "{i}");
        let big = format!(r#"{{"cb":"wJalrXUtnFEMI\/K7MDENG\/K2x","blob":"{}"}}"#, "x".repeat(20_000));
        let i = input_of(big.as_bytes(), &["wJalrXUtnFEMI/K7MDENG/K2x"]);
        assert!(!i.to_string().contains("K7MDENG"), "{i}");
        // Go escapes & < >
        let go = format!(r#"x "a{}b{}c-K3x""#, esc("0026"), esc("003c"));
        assert_eq!(text(&go, &["a&b<c-K3x"], false), r#"x "<secret>""#);
        // percent-encoded in a URL
        assert_eq!(text("https://h/?sig=abc%2Bdef%3D-K4x", &["abc+def=-K4x"], false), "https://h/?sig=<secret>");
    }

    #[test]
    fn a_vault_value_is_found_however_a_text_escapes_it() {
        // .NET escapes + and what is not ASCII, in upper case
        let dotnet = format!(r#"x "abc{}def/ghi=K5x""#, esc("002B"));
        assert_eq!(text(&dotnet, &["abc+def/ghi=K5x"], false), r#"x "<secret>""#);
        // Python and PHP escape what is not ASCII
        let python = format!(r#"x "mot-de-pass{}-K6x""#, esc("00e9"));
        assert_eq!(text(&python, &["mot-de-passé-K6x"], false), r#"x "<secret>""#);
        // a character past the first plane, as a surrogate pair
        let pair = format!(r#"x "key-{}{}-K7x""#, esc("d83d"), esc("de00"));
        assert_eq!(text(&pair, &["key-😀-K7x"], false), r#"x "<secret>""#);
        // encodeURIComponent leaves ! as it is
        assert_eq!(text("https://h/?p=pw!K8%2Bx&n=1", &["pw!K8+x"], false), "https://h/?p=<secret>&n=1");
        // a URL in a query, encoded twice
        assert_eq!(
            text("https://h/?next=%2F%3Fsig%3Dabc%252Bdef-K9&n=1", &["abc+def-K9"], false),
            "https://h/?next=%2F%3Fsig%3D<secret>&n=1"
        );
        // entities in XML
        assert_eq!(text("<p>tok&amp;en-K10x</p>", &["tok&en-K10x"], false), "<p><secret></p>");
        assert_eq!(text("<p>tok&#38;en-K11x</p>", &["tok&en-K11x"], false), "<p><secret></p>");
        // escaped three times: JSON in a string in a string, as a text
        let thrice = r#"x {"a":"{\"b\":\"{\\\"c\\\":\\\"pa\\\\\\\"ss-K12x\\\"}\"}"}"#;
        let out = text(thrice, &["pa\"ss-K12x"], false);
        assert!(!out.contains("K12x"), "{out}");
        // a text with nothing to read stays as it is
        let plain = r"C:\Users\new\table AT&T 100% R&D a\";
        assert_eq!(text(plain, &["nothing-here"], false), plain);
    }

    #[test]
    fn a_value_that_holds_escapes_is_found_however_a_text_writes_it() {
        // JSON, with its `/` as PHP writes them, and with the signs .NET and
        // Go escape; a query, a form; XML
        fn json(s: &str) -> String {
            let text = serde_json::to_string(s).unwrap();
            text[1..text.len() - 1].to_string()
        }
        fn signs(s: &str) -> String {
            ["<", ">", "&", "'", "+"].iter().fold(json(s), |t, c| t.replace(c, &esc(&format!("{:04X}", c.as_bytes()[0]))))
        }
        fn query(s: &str) -> String {
            let kept = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
            s.bytes().map(|b| if kept(b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
        }
        fn xml(s: &str) -> String {
            s.replace('&', "&amp;").replace('<', "&lt;").replace('"', "&quot;").replace('\'', "&#39;").replace('\n', "&#xA;")
        }
        let writers: [fn(&str) -> String; 7] =
            [str::to_string, json, |s| json(s).replace('/', "\\/"), signs, query, |s| query(s).replace("%20", "+"), xml];
        for value in [
            "postgres://app:p%40ss-K15@db.internal:5432/app?sslmode=require",
            "https://files.example/in?sv=2024&sig=Zm9v%2BbarK16%3D&se=2027",
            "-----BEGIN KEY-----\nMIIEv/AIB+DANBK17==\n-----END KEY-----\n",
            r"-----BEGIN KEY-----\nMIIEv/AIB+DANBK18==\n-----END KEY-----\n",
            r#"{"type":"account","key":"-----BEGIN-----\nMIIE/K19\n-----END-----\n","id": 7}"#,
            "correct horse battery K20",
            r"DOMAIN\svc_account+K21",
            "aB3$&amp;kL9&lt;K22 é",
        ] {
            for first in &writers {
                for second in &writers {
                    let given = format!("see: {} (end)", second(&first(value)));
                    // masked when a rule on names masks some of it too: the password of a URL
                    let shown = text(&given, &[value], false).replace(MASKED, TAKEN_OUT);
                    assert_eq!(shown, "see: <secret> (end)", "{value} in {given}");
                }
            }
        }
    }

    #[test]
    fn a_value_reads_as_each_text_that_its_escapes_give() {
        let forms = |value: &str| -> Vec<String> {
            read_forms(value.as_bytes()).iter().map(|form| String::from_utf8_lossy(form).into_owned()).collect()
        };
        // one with neither an escape nor a space reads as it is
        for value in ["Xk9fQ2pL", "a+b/c=d", "user", "mot-de-passé"] {
            assert!(forms(value).is_empty(), "{value}");
        }
        assert_eq!(forms("a%2Fb%252Fc"), ["a/b%2Fc", "a/b/c"]);
        assert_eq!(forms("horse battery"), ["horse+battery"]);
        // and without its `%XX`, where other escapes are too
        assert_eq!(forms(r"a%20b\nc d"), ["a b\nc d", "a%20b\nc d", r"a%20b\nc+d", "a+b\nc+d", "a%20b\nc+d"]);
        // a `%` and a digit before a value takes its first character in one
        // reading, and not in this one
        for (written, value) in [(r"ab\/cd-Xq9", "ab/cd-Xq9"), (r"ab\u002Bcd-Xq9", "ab+cd-Xq9"), ("ab&#x35;cd-Xq9", "ab5cd-Xq9")] {
            assert_eq!(text(&format!("LIKE '%4{written}'"), &[value], false), "LIKE '%4<secret>'", "{written}");
        }
        // a form's `%XX` and `&` are one kind of escapes: read once
        assert_eq!(readings(b"a=%2F&b=%41").len(), 1);
        // too little of it to be looked for
        assert!(forms("%41%42%43").is_empty());
        // what a value reads as is plain by its own characters
        assert_eq!(text("%75ser, username and user", &["%75ser"], false), "<secret>, username and <secret>");
        assert_eq!(text("xhunter2", &["hunter%32"], false), "x<secret>");
        // and the start of it goes from the end of a cut text
        assert_eq!(text("got p@ss-K2", &["p%40ss-K23"], true), "got ");
        assert_eq!(text("got p@ss-K2…", &["p%40ss-K23"], false), "got <secret>…");
        // a JSON document that a text reads differently is found as one
        let (document, read) = (r#"{"k":"a%2Fb-K24"}"#, r#"{"k":"a/b-K24"}"#);
        assert_eq!(input_of(read.as_bytes(), &[document]), "<secret>");
        // and so is one that is a document only once it is read
        let escaped = read.replace('"', "\\\"");
        assert_eq!(input_of(read.as_bytes(), &[&escaped]), "<secret>");
        // the fast path tells of it, as it does of the value
        for (value, given) in [("p%40ss-K23", "p@ss-K23"), ("horse battery", "horse+battery"), (r"q\\\/ss-K25", r"q\/ss-K25")] {
            shown_by_each_path(value, given, "<secret>", false);
        }
    }

    #[test]
    fn a_value_that_holds_escapes_is_found_as_older_masks_left_it() {
        // masks that knew the first one left the second one so, in a text
        // that writes the second as it reads
        let (first, second) = ("Kc3-first-value-0091", "a%2Fb;Kc3-first-value-0091;c d");
        for given in ["a%2Fb;<secret>;c d", "a/b;<secret>;c d", "a/b;<secret>;c+d"] {
            assert_eq!(masked_again(&[first, second], given, false), "<secret>", "{given}");
        }
        // one that holds another where it writes an escape: as these masks
        // leave it, and as masks that look for the value alone do
        let (inner, longer) = (r#""tail-K28\n"#, r#"Dq-first\"tail-K28\n"#);
        assert_eq!(text(longer, &[inner], false), "Dq-first<secret>");
        for given in ["Dq-first<secret>", r"Dq-first\<secret>", r"Dq-first\\<secret>"] {
            assert_eq!(masked_again(&[longer, inner], given, false), "<secret>", "{given}");
        }
        let (inner, longer) = ("/inner-K29", "first%2Finner-K29;last");
        assert_eq!(text(longer, &[inner], false), "first<secret>;last");
        assert_eq!(masked_again(&[longer, inner], "first<secret>;last", false), "<secret>");
        // a value is not one of those that it holds as they read
        assert_eq!(masked_again(&["a%2Fb%252Fc-K26", first], "a/b%2Fc-K26", false), "<secret>");
    }

    #[test]
    fn a_text_cut_inside_an_escape_loses_the_start_of_a_vault_value() {
        let value = "abcdef+ghijK13";
        for error in [
            format!(r#"HTTP 400: {{"echo":"abcdef{}"#, &esc("002B")[..4]),
            "HTTP 400: sig=abcdef%2".to_string(),
            "HTTP 400: <p>abcdef&#4".to_string(),
        ] {
            let r = rendered(&with_error(&error), Extras::new(), &[value]);
            assert!(!r["error"].as_str().unwrap().contains("abcdef"), "{error}: {r}");
        }
        let r = rendered(&with_error("HTTP 400: abcde"), Extras::new(), &["xyzwvu-K14"]);
        assert_eq!(r["error"], "HTTP 400: abcde");
    }

    #[test]
    fn each_entity_reads_as_its_sign_and_one_the_text_ends_in_as_cut() {
        assert!(ENTITIES.windows(2).all(|pair| pair[0].0 < pair[1].0), "searched in halves: in byte order");
        let shown = |name: &[u8]| String::from_utf8_lossy(name).into_owned();
        for (name, sign) in ENTITIES {
            let text = [name, b";x"].concat();
            let read = entity(&text);
            assert!(matches!(read, Escape::Reads { len, reads: [b, ..], n: 1 } if len == name.len() + 2 && b == sign), "{}", shown(name));
            assert!(matches!(entity(name), Escape::Cut), "{}", shown(name));
            assert!(matches!(entity(&name[..1]), Escape::Cut), "{}", shown(name));
        }
        assert!(matches!(entity(b""), Escape::Cut));
        for text in [&b"b=2&c=3"[..], b"ampx;", b"Amp;", b"nbsp;", b";", b"DiacriticalGraveX;", b"qz"] {
            assert!(matches!(entity(text), Escape::Not), "{}", shown(text));
        }
    }

    /// A shape down every path a record has: whole, cut, as an error, as an
    /// answer whole and cut, and held in a JSON string.
    fn every_path(shape: &str, secrets: &[&str]) -> Vec<(&'static str, String)> {
        let filler = "f".repeat(INPUT_MAX + 100);
        let in_string = json!({ "body": shape }).to_string();
        let in_string_cut = format!(r#"{{"body":{},"blob":"{filler}"}}"#, Value::String(shape.to_string()));
        vec![
            ("payload", span(), with_input(shape.as_bytes())),
            ("payload cut", span(), with_input(format!("{shape}{filler}").as_bytes())),
            ("error", with_error(&format!("HTTP 500: {shape}")), Extras::new()),
            ("answer", span(), with_answer(shape.as_bytes())),
            ("answer cut", span(), with_answer(format!("{shape}{filler}").as_bytes())),
            ("in a string", span(), with_input(in_string.as_bytes())),
            ("in a string, cut", span(), with_input(in_string_cut.as_bytes())),
            ("in a string, error", with_error(&format!("HTTP 500: {in_string}")), Extras::new()),
        ]
        .into_iter()
        .map(|(path, s, extras)| (path, record_of(&s, extras, secrets)))
        .collect()
    }

    #[test]
    fn a_key_escaped_or_spelled_another_way_still_hides_its_value() {
        let (lt, gt) = (esc("003c"), esc("003e"));
        let go = format!(r#"{{"echo":"{lt}auth{gt}{lt}Password{gt}K04{lt}/Password{gt}{lt}/auth{gt}"}}"#);
        let shapes: Vec<(&str, String, &str)> = vec![
            ("XML in SOAP, as entities", "<ns:request>&lt;Login&gt;&lt;Password&gt;K01&lt;/Password&gt;&lt;/Login&gt;</ns:request>".into(), "K01"),
            ("JSON in an XML attribute", r#"<event body="{&quot;user&quot;:&quot;ana&quot;,&quot;password&quot;:&quot;K02&quot;}"/>"#.into(), "K02"),
            ("a URL escaped by PHP", r#"{"error":"cannot connect","dsn":"mysql:\/\/app:K03@db:3306\/shop"}"#.into(), "K03"),
            ("XML escaped by Go", go, "K04"),
            ("a query in a query", "GET https://app.example/login?return_to=%2Fcb%3Faccess_token%3DK05%26state%3Dx".into(), "K05"),
            ("JSON in a form field", "payload=%7B%22user%22%3A%22ana%22%2C%22password%22%3A%22K06%22%7D".into(), "K06"),
            ("key=\"value\" escaped in JSON", r#"{"message":"PlainLoginModule required username=\"ana\" password=\"K07\";"}"#.into(), "K07"),
            ("container log lines", "{\"log\":\"level=info msg=start\\n\"}\n{\"log\":\"level=error password=\\\"K08\\\" user=ana\\n\"}\n".into(), "K08"),
            ("an XML attribute in a JSON string", r#"{"request":"<login user=\"ana\" password=\"K09\"/>"}"#.into(), "K09"),
            ("a YAML literal block", "db:\n  user: ana\n  password: |\n    K10\n  host: db\n".into(), "K10"),
            ("a YAML folded block", "client_secret: >-\n  K11\nscope: read\n".into(), "K11"),
            ("a Java map", "{user=ana, password=correct horse K12, host=db}".into(), "K12"),
            ("a connection string", "Server=db;User Id=ana;Password=my pass K13;Encrypt=true".into(), "K13"),
            ("a Python bytes repr", "{'user': 'ana', 'password': b'x K14'}".into(), "K14"),
            ("HCL", "environment = {\n  \"DB_PASSWORD\" = \"K15\"\n}".into(), "K15"),
            ("a ' in a URL's password", "postgres://app:x'K16@db:5432/app".into(), "K16"),
            ("a command line", "mysqldump --user ana --password K17 shop: exit 2".into(), "K17"),
            ("PHP var_dump", "array(2) {\n  [\"user\"]=>\n  string(3) \"ana\"\n  [\"password\"]=>\n  string(3) \"K18\"\n}\n".into(), "K18"),
            ("PHP var_dump, a property", "object(Db)#1 (1) {\n  [\"password\":protected]=>\n  string(3) \"K19\"\n}\n".into(), "K19"),
        ];
        for (name, shape, planted) in &shapes {
            for (path, out) in every_path(shape, &[]) {
                assert!(!out.contains(planted), "{name}, {path}: {out}");
            }
        }
        // what is not a credential is left alone
        let r = rendered(&with_error("HTTP 500: mysqldump --user ana shop: exit 2"), Extras::new(), &[]);
        assert_eq!(r["error"], "HTTP 500: mysqldump --user ana shop: exit 2");
    }

    #[test]
    fn a_vault_value_forwarded_whole_or_cut_inside_a_character_is_taken_out() {
        // a service account's key file, one secret, forwarded as JSON
        let sa = r#"{"type":"service_account","project_id":"p1","private_key":"-----BEGIN PRIVATE KEY-----\nMIIEvK31xyz\n-----END PRIVATE KEY-----\n","client_email":"x@p1.iam.gserviceaccount.com"}"#;
        for (path, out) in every_path(&format!(r#"{{"creds":{sa},"n":1}}"#), &[sa]) {
            assert!(!out.contains("MIIEvK31"), "{path}: {out}");
        }
        // \' as JavaScript and Python write it
        for (path, out) in every_path(r#"{'note': 'it\'s K32', "q": "\""}"#, &["it's K32"]) {
            assert!(!out.contains("K32"), "{path}: {out}");
        }
        // a connector's 300-byte cut falls inside a character of the value
        let value = "sk_live_K33é0123456789abcdef";
        let body = format!(r#"{{"echo":"{}{value}"}}"#, "y".repeat(277));
        let cut = String::from_utf8_lossy(&body.as_bytes()[..300]).into_owned();
        let out = record_of(&with_error(&format!("HTTP 400: {cut}")), Extras::new(), &[value]);
        assert!(!out.contains("sk_live_K33"), "{out}");
        // a vault value that is a document does not turn every JSON into text
        let r = rendered(&span(), with_input(br#"{"a":1}"#), &[sa]);
        assert_eq!(r["input"], json!({"a": 1}));
    }

    #[test]
    fn many_credentials_in_one_text_cost_bounded_time() {
        for unit in ["password: ", "password=", r#""secret":{"#, "<Password>", "<Password></x>", "--password "] {
            let shape = unit.repeat(INPUT_MAX / unit.len());
            let started = Instant::now();
            let out = record_of(&with_error(&shape), with_input(shape.as_bytes()), &[]);
            assert!(started.elapsed() < Duration::from_secs(2), "{unit}: {:?}", started.elapsed());
            assert!(out.len() < 4 * INPUT_MAX, "{unit}");
        }
    }

    #[test]
    fn a_vault_value_never_hides_a_key_from_the_mask() {
        assert_eq!(text("client_secret=K1", &["secret"], false), "client_<secret>=<masked>");
        assert_eq!(text("apikey=AC81f2:K2", &["AC81f2"], false), "apikey=<masked>");
        assert_eq!(text("<Password>hunter-0001K3</Password>", &["hunter-0001"], false), "<Password><masked></Password>");
        assert_eq!(text("api_key=sk_live_0001-K4", &["sk_live_0001"], false), "api_key=<masked>");
    }

    #[test]
    fn an_error_cut_upstream_loses_the_start_of_a_vault_value() {
        let value = "sk_live_51HxK5abcdefghijklmnop";
        let body = format!(r#"{{"error":"bad request","echo":"{}{value}"}}"#, "y".repeat(254));
        // http_post keeps the first 300 bytes of a failing answer
        let error = format!("HTTP 400: {}", String::from_utf8_lossy(&body.as_bytes()[..300]));
        let out = record_of(&with_error(&error), Extras::new(), &[value]);
        assert!(!out.contains("sk_live_51Hx"), "{out}");
        // three bytes are no start worth taking out
        let r = rendered(&with_error("ends with abc"), Extras::new(), &["abcdef"]);
        assert_eq!(r["error"], "ends with abc");
    }

    #[test]
    fn keys_and_long_numbers_lose_what_they_carry() {
        let i = input_of(br#"{"amqp://u:K1@broker:5672":"down"}"#, &[]);
        assert_eq!(i, json!({"amqp://u:<masked>@broker:5672": "down"}));
        let i = input_of(br#"{"acct":123456789012345678901234}"#, &["123456789012345678901234"]);
        assert_eq!(i, json!({"acct": "<secret>"}));
    }

    #[test]
    fn every_record_is_json_however_deep_its_payload() {
        for depth in [99usize, 100, 101, 126, 127, 128, 5000] {
            let arrays = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
            let objects = format!(r#"{}{{"password":"K1"}}{}"#, r#"{"a":"#.repeat(depth), "}".repeat(depth));
            for input in [arrays, objects] {
                let out = record_of(&span(), with_input(input.as_bytes()), &[]);
                assert!(!out.contains("K1"), "depth {depth}");
            }
        }
    }

    #[test]
    fn vault_values_nested_in_one_another_cost_bounded_time() {
        let values: Vec<String> = (4..404).map(|k| "a".repeat(k)).collect();
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let started = Instant::now();
        assert_eq!(text(&format!("x{}", "a".repeat(INPUT_MAX)), &refs, false), "<secret>");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        // a few, as a vault holds them, still go one by one
        assert_eq!(text("x aaaa y aaaaa z", &refs[..2], false), "x <secret> y <secret> z");
    }

    #[test]
    fn a_long_error_is_scrubbed_in_bounded_time() {
        let long = "abcd a=".repeat(150_000);
        let started = Instant::now();
        let out = record_of(&with_error(&long), Extras::new(), &["abcd"]);
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert!(!out.contains("abcd"));
        // and it weighs in the queue what it holds
        assert!(queued_weight(&with_error(&long), &Extras::new()) > long.len());
    }

    /// xorshift: the same shapes on every run.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545F4914F6CDD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn chance(&mut self, percent: u64) -> bool {
            self.below(100) < percent
        }
        fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
            xs[self.below(xs.len() as u64) as usize]
        }
    }

    const CREDENTIAL_KEYS: &[&str] = &[
        "password", "passwd", "client_secret", "secret", "api_key", "apiKey", "X-Api-Key", "access_token",
        "refresh_token", "token", "auth", "x-auth", "auth_header", "Authorization", "webhook_url", "DB_PASSWORD",
        "x-auth-token", "Secret",
    ];
    /// Credential names that every text form can carry.
    const CREDENTIAL_WORDS: &[&str] =
        &["password", "client_secret", "api_key", "X-Api-Key", "access_token", "Authorization", "DB_PASSWORD"];
    const PLAIN_KEYS: &[&str] = &[
        "a", "base", "base_url", "body", "cb", "data", "endpoint", "id", "items", "message", "name", "note", "status",
        "token_url", "max_tokens", "url", "user", "zz",
    ];
    const WORDS: &[&str] = &["order", "ok", "alpha", "beta", "x1", "42", "done", "queued", "lorem", "ipsum"];

    /// Payloads with credentials and vault values planted in every shape the
    /// record claims to scrub.
    struct Planter {
        rng: Rng,
        credentials: Vec<String>,
        vault: Vec<String>,
        n: u64,
    }

    impl Planter {
        fn token(&mut self, prefix: &str) -> String {
            self.n += 1;
            format!("{prefix}{}Q{:x}", self.n, self.rng.next() & 0xfffff)
        }
        fn credential(&mut self) -> String {
            let t = self.token("Cr");
            self.credentials.push(t.clone());
            t
        }
        fn vault_text(&mut self) -> String {
            let t = self.token("Vt");
            self.vault.push(t.clone());
            t
        }
        fn vault_number(&mut self) -> u64 {
            // twelve digits: a shorter one is plain, and stays in `[1,<it>]` read as a text
            let v = 700_000_000_000 + self.rng.below(100_000_000_000);
            self.vault.push(v.to_string());
            v
        }
        fn words(&mut self) -> String {
            (0..1 + self.rng.below(3)).map(|_| self.rng.pick(WORDS)).collect::<Vec<_>>().join(" ")
        }
        fn text_value(&mut self) -> String {
            let mut parts = Vec::new();
            for _ in 0..1 + self.rng.below(3) {
                let k = self.rng.pick(CREDENTIAL_WORDS);
                parts.push(match self.rng.below(12) {
                    0 => format!("{k}={}", self.credential()),
                    1 => format!("{k}: Bearer {}", self.credential()),
                    2 => format!("<{k}>{}</{k}>", self.credential()),
                    3 => format!("https://user:{}@host.example/p", self.credential()),
                    4 => format!("https://h.example/p?{k}={}&x=1", self.credential()),
                    5 | 6 => self.vault_text(),
                    7 => "https://origin.example".to_string(),
                    _ => self.words(),
                });
            }
            parts.join(" ")
        }
        fn secret_value(&mut self) -> Value {
            match self.rng.below(5) {
                0 => json!({"inner": self.credential(), "n": [self.credential(), 1]}),
                1 => json!([self.credential(), 5]),
                2 => Value::String(format!("Bearer {}", self.credential())),
                _ => Value::String(self.credential()),
            }
        }
        fn value(&mut self, depth: u32) -> Value {
            match self.rng.below(if depth > 3 { 5 } else { 9 }) {
                0 | 1 => Value::String(self.text_value()),
                2 => Value::String(if self.rng.chance(50) { "https://origin.example".into() } else { self.words() }),
                3 if self.rng.chance(30) => json!(self.vault_number()),
                3 => json!(self.rng.below(100_000)),
                4 => json!(self.rng.chance(50)),
                5 | 6 => self.object(depth + 1),
                7 => Value::Array((0..self.rng.below(4)).map(|_| self.value(depth + 1)).collect()),
                _ => Value::String(self.object(depth + 1).to_string()),
            }
        }
        fn object(&mut self, depth: u32) -> Value {
            let mut m = serde_json::Map::new();
            for _ in 0..1 + self.rng.below(6) {
                if self.rng.chance(30) {
                    let k = self.rng.pick(CREDENTIAL_KEYS);
                    let v = self.secret_value();
                    m.insert(k.to_string(), v);
                } else if self.rng.chance(8) {
                    let k = self.vault_text();
                    let v = self.value(depth);
                    m.insert(k, v);
                } else {
                    let k = self.rng.pick(PLAIN_KEYS);
                    let v = self.value(depth);
                    m.insert(k.to_string(), v);
                }
            }
            Value::Object(m)
        }
    }

    #[test]
    fn no_planted_credential_or_vault_value_survives_any_path() {
        // RECORD_SCRUB_ROUNDS=5000 for a longer run
        let rounds: u64 = std::env::var("RECORD_SCRUB_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(120);
        let filler = "f".repeat(INPUT_MAX + 100);
        for seed in 1..=rounds {
            let mut p = Planter { rng: Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1), credentials: vec![], vault: vec![], n: 0 };
            let doc = p.object(0);
            let compact = doc.to_string();
            let secrets: Vec<&str> = p.vault.iter().map(String::as_str).collect();
            let paths: Vec<(&str, Span, Extras)> = vec![
                ("payload", span(), with_input(compact.as_bytes())),
                ("payload, pretty", span(), with_input(serde_json::to_string_pretty(&doc).unwrap().as_bytes())),
                ("payload, not JSON", span(), with_input(format!("{compact} x").as_bytes())),
                ("payload, cut", span(), with_input(format!("{compact}{filler}").as_bytes())),
                ("payload, in a string", span(), with_input(json!({"body": compact}).to_string().as_bytes())),
                ("error", with_error(&format!("HTTP 500: {compact}")), Extras::new()),
                ("answer", span(), with_answer(compact.as_bytes())),
                ("answer, a JSON string", span(), with_answer(Value::String(compact.clone()).to_string().as_bytes())),
            ];
            for (path, s, extras) in paths {
                let out = record_of(&s, extras, &secrets);
                for planted in p.credentials.iter().chain(&p.vault) {
                    assert!(!out.contains(planted.as_str()), "seed {seed}, {path}: {planted} in {out}");
                }
            }
        }
    }

    #[test]
    fn any_bytes_give_a_record_that_is_json() {
        let mut rng = Rng(0xDEADBEEF);
        let pieces: &[&[u8]] = &[
            b"{", b"}", b"[", b"]", b"\"", b":", b",", b"\\", b"\\\"", b"password", b"api_key", b"=", b"<", b">",
            b"</", b"Password", b"://", b"@", b"\n", b"\r", b"\t", b"\x00", b"\x01", b"\x1f", b"\x7f", b"\xff", b"\xc3",
            b"\xe2\x82", b"\xf0\x9f\x98", b"\xed\xa0\x80", b"\xc3\xa9", b"1e999", b"-0", b"123456789012345678901234567890",
            b"null", b"true", b"s3cr3t-v", b"alue", b" ", b"<![CDATA[", b"]]>", b"Bearer ", b"%5B", b"=>", b"'",
        ];
        let secrets = ["s3cr3t-value", "abcd", "\"quoted\"", "é-secret"];
        let sc = scrub(&secrets);
        for round in 0..300u64 {
            let target = match round % 4 {
                0 => rng.below(64) as usize,
                1 => rng.below(2048) as usize,
                2 => INPUT_MAX - 8 + rng.below(16) as usize,
                _ => INPUT_MAX + rng.below(4096) as usize,
            };
            let mut bytes = Vec::new();
            while bytes.len() < target {
                bytes.extend_from_slice(pieces[rng.below(pieces.len() as u64) as usize]);
            }
            let mut s = span();
            s.error = Some(String::from_utf8_lossy(&bytes).into_owned());
            let lossy = String::from_utf8_lossy(&bytes).into_owned();
            let extras = Extras {
                options: None,
                envelope: None,
                emits: vec![String::from_utf8_lossy(&bytes[..bytes.len().min(40)]).into_owned()],
                input: Some(Kept::copy(&bytes)),
                answer: Some(Kept::copy(&bytes)),
                steps: Some(steps_of(vec![
                    (None, What::Emit(1, lossy.clone())),
                    (Some("default:x"), What::Emit(2, lossy)),
                    (None, What::Respond(3, 500)),
                ])),
            };
            let out = render(&s, &extras, &sc);
            serde_json::from_str::<Value>(&out).unwrap_or_else(|e| panic!("round {round}, not JSON ({e}): {out}"));
            assert!(!out.contains("s3cr3t-value"), "round {round}: {out}");
        }
    }

    /// A text with an escape, so that it is read once more with the escape
    /// read, and past `CREDENTIALS_MAX` credential pairs, the last of which
    /// has an empty value where the text ends.
    fn past_the_credential_bound() -> String {
        format!("%41{} password=", " password=1".repeat(CREDENTIALS_MAX))
    }

    #[test]
    fn past_the_credential_bound_an_empty_last_value_masks_the_rest() {
        let text = past_the_credential_bound();
        let shown = Scrub::new().scrubbed(&text, false).into_owned();
        assert!(shown.contains(MASKED), "{shown}");
        assert!(!shown.contains("password=1 password=1"), "{shown}");
    }

    #[test]
    fn a_payload_past_the_credential_bound_is_recorded() {
        let payload = json!({ "a": past_the_credential_bound() }).to_string();
        let hop = rendered(&span(), with_input(payload.as_bytes()), &[]);
        assert!(hop["input"]["a"].is_string(), "{hop}");
    }

    #[test]
    fn a_text_past_the_credential_bound_is_shown() {
        let shown = Shown(Arc::new(Scrub::new())).text(&past_the_credential_bound(), false);
        assert!(shown.contains(MASKED), "{shown}");
    }

    #[test]
    fn a_shadow_run_names_the_first_hidden_fields_of_those_it_reads() {
        let shown = Shown(Arc::new(Scrub::new()));
        let masked: serde_json::Map<String, Value> =
            (0..1_000).map(|i| (format!("password{i:04}"), json!("Zq8!vR2#kLmP9"))).collect();
        let event = json!({"a": masked, "b": [{"token": "Zq8!vR2#kLmP9"}]});
        let (_, hidden) = shown.shadow_input(&event, &|_| true);
        assert_eq!(hidden.len(), HIDDEN_MAX);
        assert_eq!(hidden[0], "a.password0000");
        // past the first twenty, a field the run reads is still named
        let (_, hidden) = shown.shadow_input(&event, &|top| top == "b");
        assert_eq!(hidden, ["b[0].token"]);
    }

    #[test]
    fn a_hop_that_cannot_be_written_is_lost_alone_and_counted() {
        let lost = AtomicU64::new(0);
        assert_eq!(metrics::rendered(&lost, || 1), Some(1));
        assert_eq!(metrics::rendered(&lost, || -> u8 { panic!("a test's own") }), None);
        assert_eq!(metrics::rendered(&lost, || 2), Some(2));
        assert_eq!(lost.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_long_trace_shows_its_failures_then_its_first_and_last_hops() {
        let mut picked = Picked::new(Most { hops: 10, bytes: 1 << 20 });
        for n in 0..1000u64 {
            // read in an order that is not that of their times
            let at = (n * 7) % 1000;
            picked.put(&serde_json::to_vec(&json!({"start_us": at, "ok": !matches!(at, 500 | 501)})).unwrap(), false);
        }
        picked.put(b"not a record", false);
        assert_eq!((picked.hops, picked.failed), (1000, 2));
        let times: Vec<u64> = picked
            .shown()
            .iter()
            .map(|r| serde_json::from_slice::<Value>(r).unwrap()["start_us"].as_u64().unwrap())
            .collect();
        assert_eq!(times, [0, 1, 2, 3, 500, 501, 996, 997, 998, 999]);
    }

    #[test]
    fn more_failures_than_a_view_holds_show_the_first_and_the_last() {
        let most = Most { hops: 4, bytes: 1 << 20 };
        let mut picked = Picked::new(most);
        for at in 0..100u64 {
            picked.put(&serde_json::to_vec(&json!({"start_us": at, "ok": at < 10})).unwrap(), false);
        }
        assert_eq!((picked.hops, picked.failed, picked.shown().len()), (100, 90, 4));
        let mut few = Picked::new(most);
        few.put(br#"{"start_us":1}"#, false);
        few.put(br#"{"start_us":2,"public":true}"#, true);
        assert_eq!((few.hops, few.shown().len()), (2, 2));
    }

    #[test]
    fn a_view_holds_a_number_of_bytes_too() {
        let record = |at: u64, ok: bool, size: usize| {
            serde_json::to_vec(&json!({"start_us": at, "ok": ok, "input": "x".repeat(size)})).unwrap()
        };
        let times = |picked: Picked| -> Vec<u64> {
            picked.shown().iter().map(|r| serde_json::from_slice::<Value>(r).unwrap()["start_us"].as_u64().unwrap()).collect()
        };
        let most = Most { hops: 100, bytes: 10_000 };
        let mut large = Picked::new(most);
        for at in 0..50 {
            large.put(&record(at, at != 25, 1900), false);
        }
        assert!(large.good.first.bytes + large.good.last.bytes <= most.bytes);
        assert_eq!((large.hops, times(large)), (50, vec![0, 1, 25, 48, 49]));
        // one larger than a whole view leaves the others their place
        let mut one = Picked::new(most);
        for (at, size) in [(1, 10), (2, 20_000), (3, 10)] {
            one.put(&record(at, false, size), false);
        }
        assert_eq!((one.failed, times(one)), (3, vec![1, 3]));
    }

    #[test]
    fn an_emits_id_names_the_unit_that_the_options_give() {
        let shown = |unit: Option<String>| {
            let options = EmitOptions {
                ids: Some("VEJAS:7".into()),
                unit,
                numbers: vec![0],
                hashes: vec![5],
                duplicates: Vec::new(),
                count: 1,
                options: Vec::new(),
            };
            let mut out = String::new();
            write_options(&mut out, &options, "detect:now", &scrub(&[]));
            out
        };
        assert!(shown(Some("detect:was".into())).contains(r#""id":"VEJAS:7:0:detect:was:0000000000000005""#));
        assert!(shown(None).contains(r#""id":"VEJAS:7:0:detect:now:0000000000000005""#));
    }

    #[test]
    fn a_record_past_its_size_leaves_parts_out_and_says_which() {
        let emits: Vec<String> = (0..100).map(|n| format!("vx.out.{n}")).collect();
        let envelope = Envelope { key: Some("k".repeat(9000)), ..Envelope::default() };
        let options = EmitOptions {
            ids: None, unit: None,
            numbers: Vec::new(),
            hashes: Vec::new(),
            duplicates: Vec::new(),
            count: 100,
            options: (0..100).map(|n| (n, envelope.clone())).collect(),
        };
        let extras = Extras::new().emits(emits.clone()).options(Some(options)).input(b"{}");
        let line = render(&span(), &extras, &scrub(&[]));
        assert!(line.len() <= HOP_MAX, "{}", line.len());
        let hop: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(hop["cut"], json!(["emit_options"]));
        assert_eq!(hop["emits"].as_array().map(Vec::len), Some(100));
        assert!(hop.get("emit_options").is_none());
        assert!(rendered(&span(), Extras::new().emits(emits), &[]).get("cut").is_none());
    }

    #[test]
    fn a_missing_last_answer_loses_no_other_record_of_the_count() {
        assert_eq!(counted(9, true, Ok(&())), (10, 0));
        assert_eq!(counted(9, false, Ok(&())), (1, 9));
        assert_eq!(counted(9, true, Err(true)), (9, 1));
        assert_eq!(counted(9, false, Err(true)), (0, 10));
        assert_eq!(counted(9, true, Err(false)), (0, 10));
    }
}
