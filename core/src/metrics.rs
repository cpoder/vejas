//! Observability: a Prometheus `/metrics` exposition and an OTLP/HTTP-JSON span
//! exporter — both hand-rolled so the runtime keeps its single-digit-MB RSS and
//! tiny binary (no `opentelemetry` crate tree). Metrics are pull-scraped; spans
//! are pushed to an OTLP collector ONLY when an endpoint is set
//! (`OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`): no
//! exporter thread and no span built when it is not.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, RecvTimeoutError, SyncSender};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use vejas_connector::environment;

// A hop's span is the connector contract's type (ADR-0038); the exporter
// and the trace record take it from there.
pub use vejas_connector::span::{now_nanos, Attr, Kind, Span};

// Histogram bucket upper bounds (seconds). A flow hop is ms-scale, so the
// buckets crowd the low end; the last (+Inf) is implicit in rendering.
const BUCKETS: [f64; 13] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

#[derive(Default, Clone)]
struct Unit {
    ok: u64,
    err: u64,
    emits: u64,
    dead: u64,
    /// Emits the stream dropped for a duplicate of one it holds (ADR-0043).
    duplicates: u64,
    rejected: u64,
    /// Requests an http-in connector refused for their signature, by
    /// `signature::REASONS`.
    signature_failures: [u64; 4],
    /// Requests an http-in connector answered with a 4xx, by status.
    refused: Vec<(String, u64)>,
    /// Pull rounds the consumer loop made, and messages they returned.
    /// `messages / rounds` is the mean batch: the number that says whether a
    /// unit is paying one pull round-trip per message or per sixty-four.
    fetch_rounds: u64,
    fetch_messages: u64,
    /// Where a round's wall time goes: waiting for the pull, running the flow
    /// over the batch, and the publish-before-ack barrier (flush + acks).
    round_fetch_secs: f64,
    round_process_secs: f64,
    round_barrier_secs: f64,
    buckets: [u64; 13], // per-bucket (non-cumulative) counts
    sum: f64,
    count: u64,
    /// Detect units: snapshots taken, the stream sequence and size of the
    /// latest, the time they took, and restores (a restart that resumed from
    /// a snapshot, with the sequence it resumed at).
    snapshots: u64,
    snapshot_seq: u64,
    snapshot_bytes: u64,
    snapshot_secs: f64,
    last_snapshot_secs: f64,
    restores: u64,
    restore_seq: u64,
    /// A flow that holds its message while a system is down (ADR-0040): the
    /// service it waits on, whether it holds now, and the probes it made.
    held_on: Option<String>,
    held: bool,
    probes: u64,
    /// Detect units: what the engine lost without failing, kind by kind,
    /// summed over every program the unit ran since the process started.
    /// When runs were last said lost, and whether a later loss waits to be.
    detect: bool,
    loss: Losses,
    loss_said: Option<Instant>,
    loss_pending: bool,
    /// Emits of a detect unit's timers, also counted in `emits`.
    timer_emits: u64,
    /// Stream sequences that went before a detect unit read them.
    aged_out: u64,
    /// Times a detect unit read its stream again to have its state back.
    rebuilt: u64,
    /// Panics a detect unit caught, each one followed by a restart.
    panics: u64,
    /// Times a flow or detect unit stopped at a message it failed on twice,
    /// the three before it in a row being dead letters (ADR-0015, Amendment E).
    breaker_trips: u64,
    /// When a wall clock that stepped back was last said on the bus.
    clock_said: Option<Instant>,
    /// A kafka-in or kafka-out unit's counts (ADR-0044, point 6).
    kafka: Option<Box<Kafka>>,
}

/// What a kafka-in unit counts (ADR-0044, point 6): records and bytes read,
/// fetch and login errors, the partitions this instance holds and the lag of
/// each (the high watermark less the commit), records lost to retention,
/// refused by the bus, dropped as copies, batches that could not be read,
/// and records stored out of their order after a refusal that may clear.
/// What a kafka-out unit counts: records and bytes written, produce
/// requests that failed, logins refused, and records the broker refused for
/// good.
#[derive(Clone, Debug, Default)]
pub struct Kafka {
    /// A kafka-out unit's: it writes the topic.
    pub out: bool,
    pub records_out: u64,
    pub bytes_out: u64,
    pub produce_errors: u64,
    pub records_in: u64,
    pub bytes_in: u64,
    pub fetch_errors: u64,
    pub auth_errors: u64,
    pub held: u64,
    pub lost: u64,
    pub refused: u64,
    pub duplicates: u64,
    pub batches_refused: u64,
    pub out_of_order: u64,
    pub outside_log: u64,
    pub lag: std::collections::BTreeMap<u32, i64>,
    /// The unit's place in the topology: its topic, its partitions, and who
    /// holds each one's lease as this instance's view of the leases saw it
    /// (None while the view cannot say).
    pub topic: String,
    pub parts: u32,
    pub holders: Option<std::collections::BTreeMap<u32, String>>,
}

/// Change a kafka-in or kafka-out unit's counts.
pub fn kafka(unit: &str, change: impl FnOnce(&mut Kafka)) {
    let mut map = units();
    change(map.entry(unit.to_string()).or_default().kafka.get_or_insert_with(Default::default));
}

/// A run of a kafka unit starts on fresh counts, of its kind (`out`): a unit
/// changed by a reload may have been of the other one. The refused logins are
/// kept: each ends a run, and they are counted across them.
pub fn kafka_run(unit: &str, out: bool, topic: &str) {
    kafka(unit, |k| *k = Kafka { out, topic: topic.to_string(), auth_errors: k.auth_errors, ..Kafka::default() });
}

/// A kafka-in or kafka-out unit's counts as they stand, for the topology.
pub fn kafka_of(unit: &str) -> Option<Kafka> {
    units().get(unit).and_then(|u| u.kafka.as_deref().cloned())
}

static UNITS: OnceLock<Mutex<HashMap<String, Unit>>> = OnceLock::new();

/// The units' counts, locked. A thread that panicked while it held them
/// leaves them as they were, and the next takes them as they are: a flow
/// counts its panic and writes its dead letter after one.
fn units() -> std::sync::MutexGuard<'static, HashMap<String, Unit>> {
    UNITS.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One processed event: bump the result counter, the emit counter, and the
/// latency histogram. `secs` is the in-process processing time (interpret + emit
/// buffering), not the batch flush wait — the "pure" per-event latency.
pub fn observe(unit: &str, ok: bool, emits: u64, secs: f64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    if ok {
        u.ok += 1;
    } else {
        u.err += 1;
    }
    u.emits += emits;
    u.sum += secs;
    u.count += 1;
    for (i, bound) in BUCKETS.iter().enumerate() {
        if secs <= *bound {
            u.buckets[i] += 1;
        }
    }
}

/// A hop that is no delivery, a source's: it counts as a processed event,
/// with no duration.
pub fn count(unit: &str, ok: bool) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    if ok {
        u.ok += 1;
    } else {
        u.err += 1;
    }
}

/// Emits published by a detect unit's tick: windows that time closed while
/// nothing arrived. They count as emits, not as processed events.
pub fn observe_tick_emits(unit: &str, emits: u64) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().emits += emits;
}

/// Emits published by a detect unit's timers. They count as emits, and
/// apart as `vejas_detect_timer_emits_total`.
pub fn observe_timer_emits(unit: &str, emits: u64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.emits += emits;
    u.timer_emits += emits;
}

/// Whether a wall clock that stepped back behind a unit's timers is said on
/// the bus now: at most once a minute, like a loss.
pub fn clock_step_news(unit: &str) -> bool {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    if u.clock_said.is_some_and(|t| t.elapsed() < LOSS_WARN_EVERY) {
        return false;
    }
    u.clock_said = Some(Instant::now());
    true
}

/// One pull round of the consumer loop and how many messages it returned.
/// Empty rounds count too: they are the idle long-poll cadence.
pub fn observe_fetch(unit: &str, messages: usize) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.fetch_rounds += 1;
    u.fetch_messages += messages as u64;
}

/// The wall-time breakdown of one round: pull wait, batch processing, barrier.
pub fn observe_round(unit: &str, fetch_secs: f64, process_secs: f64, barrier_secs: f64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.round_fetch_secs += fetch_secs;
    u.round_process_secs += process_secs;
    u.round_barrier_secs += barrier_secs;
}

/// A detect unit took a snapshot standing for stream sequence `seq`.
pub fn observe_snapshot(unit: &str, seq: u64, bytes: usize, secs: f64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.snapshots += 1;
    u.snapshot_seq = seq;
    u.snapshot_bytes = bytes as u64;
    u.snapshot_secs += secs;
    u.last_snapshot_secs = secs;
}

/// How long the unit's latest snapshot took to take and store.
pub fn snapshot_seconds(unit: &str) -> Option<f64> {
    units().get(unit).filter(|u| u.snapshots > 0).map(|u| u.last_snapshot_secs)
}

/// A detect unit restored a snapshot and resumed its consumer at `seq`.
pub fn observe_restore(unit: &str, seq: u64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.restores += 1;
    u.restore_seq = seq;
}

/// What a detect unit's engine lost without an error, kind by kind: the
/// engine's own counters (`varpulis_engine::Program::losses`). A `Program`
/// does not reload, so the unit counts `streams_reset` itself, when a start
/// drops a snapshot of another version, or one that cannot be put back and
/// that the stream does not give back either (`detects::rebuild`).
/// Each kind reaches `vejas_detect_losses_total{kind=...}`, `/topology`, the
/// log line and the `losses` event through `LossCounters::iter`, in its
/// order, so a kind a later engine adds is reported without a change here.
pub type Losses = varpulis_engine::LossCounters;

/// The kinds that are counted and not said: an event a filter could not
/// judge, a value an emit or an aggregate left out because its expression
/// had none, and a statement of a function's body that decided without the
/// value it reads. On a source that mixes event shapes all three are the
/// normal course. Every other kind is news, said on the log and the bus, a
/// kind a later engine adds included.
pub const COUNTED_ONLY: [&str; 3] = ["filters_without_value", "values_left_out", "statements_without_value"];

/// Whether a delta holds a loss of a kind that is said.
fn is_news(delta: &Losses) -> bool {
    delta.iter().any(|(kind, n)| n > 0 && !COUNTED_ONLY.contains(&kind))
}

/// How often a unit that keeps losing is reported again.
const LOSS_WARN_EVERY: Duration = Duration::from_secs(60);

/// The unit is a detect unit: it shows its losses, zero or not.
pub fn declare_detect(unit: &str) {
    units().entry(unit.to_string()).or_default().detect = true;
}

/// What a report of losses asks of the caller.
#[derive(Debug, PartialEq)]
pub enum LossNews {
    /// Nothing to say.
    Quiet,
    /// Say these totals now, on the log and the bus.
    Say(Losses),
    /// Runs were lost but were said less than `LOSS_WARN_EVERY` ago: ask
    /// again with `flush_losses` from this instant.
    Later(Instant),
}

fn loss_news(u: &mut Unit) -> LossNews {
    match u.loss_said {
        Some(t) if t.elapsed() < LOSS_WARN_EVERY => {
            u.loss_pending = true;
            LossNews::Later(t + LOSS_WARN_EVERY)
        }
        _ => {
            u.loss_said = Some(Instant::now());
            u.loss_pending = false;
            LossNews::Say(u.loss)
        }
    }
}

/// Add what one program lost since its last report. Several programs of a
/// unit may report at once (a reload overlaps the old and the new): each
/// adds its own delta, so the total only grows. Every kind is news but those
/// of `COUNTED_ONLY`, which are counted, not said, since mixed traffic does
/// that in the normal course.
pub fn add_losses(unit: &str, delta: Losses) -> LossNews {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.detect = true;
    u.loss = u.loss.zip_with(delta, u64::saturating_add);
    if !is_news(&delta) {
        return LossNews::Quiet;
    }
    loss_news(u)
}

/// A loss held back by the rate limit, said once the minute has passed.
pub fn flush_losses(unit: &str) -> LossNews {
    let mut map = units();
    let Some(u) = map.get_mut(unit).filter(|u| u.loss_pending) else {
        return LossNews::Quiet;
    };
    loss_news(u)
}

/// A loss held back by the rate limit, said as the unit ends: nothing asks for
/// it after.
pub fn last_losses(unit: &str) -> LossNews {
    if let Some(u) = units().get_mut(unit).filter(|u| u.loss_pending) {
        u.loss_said = None;
    }
    flush_losses(unit)
}

/// A detect unit's loss totals since the process started, if it is one.
pub fn losses(unit: &str) -> Option<Losses> {
    let map = units();
    let u = map.get(unit).filter(|u| u.detect)?;
    Some(u.loss)
}

/// `sequences` of the bus stream went, by age, by size or by a purge, before
/// a detect unit with state read up to them. The stream counts every
/// subject's: how many were the unit's is not known any more.
pub fn add_aged_out(unit: &str, sequences: u64) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.detect = true;
    u.aged_out = u.aged_out.saturating_add(sequences);
}

/// A detect unit read its stream again, and has its state back.
pub fn inc_rebuilt(unit: &str) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.detect = true;
    u.rebuilt += 1;
}

/// A detect unit caught a panic, and starts again (ADR-0015, Amendment D).
pub fn inc_detect_panic(unit: &str) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.detect = true;
    u.panics += 1;
}

/// A flow caught a panic, and starts again (ADR-0015, Amendment E).
pub fn inc_flow_panic(unit: &str) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().panics += 1;
}

/// A flow or detect unit stopped at a message it failed on twice, the three
/// before it in a row being dead letters with no run passing since the first
/// (ADR-0015, Amendment E): it holds that message.
pub fn inc_breaker_trip(unit: &str) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().breaker_trips += 1;
}

/// A message that was dead-lettered (ADR-0015). Kept separate from `observe`
/// because a poison event is already counted there as an error — this names the
/// subset that exhausted its deliveries and left the bus.
pub fn inc_dead_letter(unit: &str) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().dead += 1;
}

/// Emits of a flow's run, or alerts of a detect unit, that the stream dropped
/// for a duplicate of one it holds, by their id (ADR-0043): a redelivery, or a
/// replay after a snapshot, ran again what was stored.
pub fn inc_emit_duplicates(unit: &str, n: u64) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().duplicates += n;
}

/// A unit holds its message, or no longer: a flow while the system of
/// `service` is down, a sink while its own is (ADR-0040), a flow or a detect
/// unit after dead letters in a row, with `service` empty (ADR-0015,
/// Amendment E).
pub fn set_held(unit: &str, service: &str, held: bool) {
    let mut map = units();
    let u = map.entry(unit.to_string()).or_default();
    u.held_on = Some(service.to_string());
    u.held = held;
}

/// A unit that holds asked `n` times more whether its system is back
/// (ADR-0040).
pub fn add_probes(unit: &str, n: u64) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().probes += n;
}

/// A connection or request refused because a bound was reached, or because the
/// OS would not give a thread: the visible side of keeping the listener alive.
pub fn inc_rejected(unit: &str) {
    let mut map = units();
    map.entry(unit.to_string()).or_default().rejected += 1;
}

static HTTP_REQUESTS_FAILED: AtomicU64 = AtomicU64::new(0);

/// A request of the panel and API server whose handling stopped on an error
/// of the runtime's own: it is answered 500 when it was not answered yet, and
/// the log has a line for it.
pub fn inc_http_failed() {
    HTTP_REQUESTS_FAILED.fetch_add(1, Ordering::Relaxed);
}

/// A request an http-in connector refused, by the status of its answer.
pub fn inc_refused(unit: &str, status: &str) {
    let mut map = units();
    let refused = &mut map.entry(unit.to_string()).or_default().refused;
    match refused.iter_mut().find(|(known, _)| known == status) {
        Some((_, n)) => *n += 1,
        None => refused.push((status.to_string(), 1)),
    }
}

/// A request an http-in connector refused for its signature (ADR-0037), by its
/// reason, one of `signature::REASONS`.
pub fn inc_signature_failure(unit: &str, reason: &str) {
    let Some(at) = crate::signature::REASONS.iter().position(|r| *r == reason) else {
        return;
    };
    let mut map = units();
    map.entry(unit.to_string()).or_default().signature_failures[at] += 1;
}

/// What became of a call on the agent's credential (ADR-0045 point 7), the
/// label of `vejas_agent_calls_total`: served; refused by the door, past the
/// rate, as a batch past its bound, on a route closed to it, or with every
/// request slot it may hold taken, or every place of a canary; or served,
/// and a bound of its code or its runs stopped it.
pub const AGENT_OUTCOMES: [&str; 7] = ["served", "door", "rate", "batch", "closed", "slots", "budget"];

static AGENT_CALLS: [AtomicU64; 7] = [const { AtomicU64::new(0) }; 7];

/// A call on the agent's credential ended so, one of `AGENT_OUTCOMES`.
pub fn inc_agent_call(outcome: &str) {
    if let Some(at) = AGENT_OUTCOMES.iter().position(|o| *o == outcome) {
        AGENT_CALLS[at].fetch_add(1, Ordering::Relaxed);
    }
}

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// What `/metrics` says of a unit of the registry.
pub struct Gauge {
    pub unit: String,
    /// `flow`, `connector` or `detect`.
    pub kind: &'static str,
    pub restarts: u64,
    /// Its word ([`crate::health`]).
    pub health: &'static str,
}

/// Render the full Prometheus text exposition. `gauges` are process-supervision
/// facts pulled live from the registry.
pub fn render(gauges: &[Gauge]) -> String {
    let map = units();
    let mut out = String::with_capacity(4096);

    out.push_str("# HELP vejas_up 1 while the runtime is serving.\n");
    out.push_str("# TYPE vejas_up gauge\nvejas_up 1\n");

    out.push_str("# HELP vejas_runs_held_bytes What the runs hold together, in bytes, counted a MiB at a time.\n");
    out.push_str("# TYPE vejas_runs_held_bytes gauge\n");
    out.push_str(&format!("vejas_runs_held_bytes {}\n", crate::budget::runs_held()));
    out.push_str("# HELP vejas_runs_refused_total Runs refused for what the runs hold together (VEJAS_RUNS_MAX_BYTES).\n");
    out.push_str("# TYPE vejas_runs_refused_total counter\n");
    out.push_str(&format!("vejas_runs_refused_total {}\n", crate::budget::runs_refused()));

    if let Some(end) = crate::tls::certificate_end() {
        out.push_str("# HELP vejas_tls_certificate_end_timestamp_seconds When the certificate served ends.\n");
        out.push_str("# TYPE vejas_tls_certificate_end_timestamp_seconds gauge\n");
        out.push_str(&format!("vejas_tls_certificate_end_timestamp_seconds {end}\n"));
    }

    if let Some(read) = crate::access::api_token_keys_read() {
        out.push_str("# HELP vejas_api_token_keys_read_timestamp_seconds When the identity provider's keys were last read.\n");
        out.push_str("# TYPE vejas_api_token_keys_read_timestamp_seconds gauge\n");
        out.push_str(&format!("vejas_api_token_keys_read_timestamp_seconds {read}\n"));
    }

    out.push_str("# HELP vejas_units Supervised units by kind.\n");
    out.push_str("# TYPE vejas_units gauge\n");
    for kind in ["flow", "connector", "detect"] {
        let n = gauges.iter().filter(|g| g.kind == kind).count();
        out.push_str(&format!("vejas_units{{kind=\"{kind}\"}} {n}\n"));
    }

    out.push_str("# HELP vejas_bus_connected 0 while the connection to the bus is down.\n# TYPE vejas_bus_connected gauge\n");
    out.push_str(&format!("vejas_bus_connected {}\n", u8::from(crate::health::bus_away().is_none())));

    type Said = (&'static str, &'static str, fn(&str) -> bool);
    let said: [Said; 2] = [
        ("vejas_unit_failing", "1 while the unit is failing, held or waiting.", |h| matches!(h, "failing" | "held" | "waiting")),
        ("vejas_unit_up", "0 while the unit is stopped: refused, restarting or ended.", |h| h != "stopped"),
    ];
    for (name, help, is) in said {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
        for g in gauges {
            out.push_str(&format!("{name}{{unit=\"{}\",kind=\"{}\"}} {}\n", esc(&g.unit), g.kind, u8::from(is(g.health))));
        }
    }

    out.push_str("# HELP vejas_flow_restarts Supervisor restarts of a unit since it was (re)loaded.\n");
    out.push_str("# TYPE vejas_flow_restarts gauge\n");
    for Gauge { unit, restarts, .. } in gauges {
        out.push_str(&format!(
            "vejas_flow_restarts{{unit=\"{}\"}} {restarts}\n",
            esc(unit)
        ));
    }

    out.push_str("# HELP vejas_events_processed_total Events a unit processed, by result.\n");
    out.push_str("# TYPE vejas_events_processed_total counter\n");
    for (unit, u) in map.iter() {
        let e = esc(unit);
        out.push_str(&format!(
            "vejas_events_processed_total{{unit=\"{e}\",result=\"ok\"}} {}\n",
            u.ok
        ));
        out.push_str(&format!(
            "vejas_events_processed_total{{unit=\"{e}\",result=\"error\"}} {}\n",
            u.err
        ));
    }

    out.push_str("# HELP vejas_fetch_rounds_total Pull rounds a unit's consumer loop made.\n");
    out.push_str("# TYPE vejas_fetch_rounds_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!(
            "vejas_fetch_rounds_total{{unit=\"{}\"}} {}\n",
            esc(unit),
            u.fetch_rounds
        ));
    }
    out.push_str("# HELP vejas_fetch_messages_total Messages those pull rounds returned.\n");
    out.push_str("# TYPE vejas_fetch_messages_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!(
            "vejas_fetch_messages_total{{unit=\"{}\"}} {}\n",
            esc(unit),
            u.fetch_messages
        ));
    }

    out.push_str("# HELP vejas_snapshots_total Snapshots a detect unit took of its engine state.\n");
    out.push_str("# TYPE vejas_snapshots_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_snapshots_total{{unit=\"{}\"}} {}\n", esc(unit), u.snapshots));
    }
    out.push_str("# HELP vejas_snapshot_seq Stream sequence the unit's latest snapshot stands for: everything up to it is in the state, everything after it replays on restart.\n");
    out.push_str("# TYPE vejas_snapshot_seq gauge\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_snapshot_seq{{unit=\"{}\"}} {}\n", esc(unit), u.snapshot_seq));
    }
    out.push_str("# HELP vejas_snapshot_bytes Size of the unit's latest snapshot.\n");
    out.push_str("# TYPE vejas_snapshot_bytes gauge\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_snapshot_bytes{{unit=\"{}\"}} {}\n", esc(unit), u.snapshot_bytes));
    }
    out.push_str("# HELP vejas_snapshot_seconds_sum Time spent taking and storing snapshots.\n");
    out.push_str("# TYPE vejas_snapshot_seconds_sum counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_snapshot_seconds_sum{{unit=\"{}\"}} {:.6}\n", esc(unit), u.snapshot_secs));
    }
    out.push_str("# HELP vejas_restores_total Restarts that restored a snapshot and resumed the consumer after it.\n");
    out.push_str("# TYPE vejas_restores_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_restores_total{{unit=\"{}\"}} {}\n", esc(unit), u.restores));
    }
    out.push_str("# HELP vejas_restore_seq Stream sequence the unit's last restore resumed at.\n");
    out.push_str("# TYPE vejas_restore_seq gauge\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!("vejas_restore_seq{{unit=\"{}\"}} {}\n", esc(unit), u.restore_seq));
    }
    out.push_str("# HELP vejas_detect_losses_total What a detect unit's engine lost without an error, one series per kind the engine counts: runs never opened at the max_runs cap, runs evicted, events a filter discarded for want of a true/false value, timer periods skipped because the unit fired late, evaluations cut at the call-depth limit, values an emit or an aggregate left out for want of one, events with no usable time, events whose unreadable time took their message's record time, events dropped for coming late, streams a start made begin again without their state, steps a sequence's run did not take because they were stamped before its latest event.\n");
    out.push_str("# TYPE vejas_detect_losses_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.detect) {
        for (kind, n) in u.loss.iter() {
            out.push_str(&format!("vejas_detect_losses_total{{unit=\"{}\",kind=\"{kind}\"}} {n}\n", esc(unit)));
        }
    }

    out.push_str("# HELP vejas_round_seconds_sum Wall time of the consumer loop by phase: fetch (wait for the first message of a round), process, barrier (flush + acks).\n");
    out.push_str("# TYPE vejas_round_seconds_sum counter\n");
    for (unit, u) in map.iter() {
        let e = esc(unit);
        out.push_str(&format!(
            "vejas_round_seconds_sum{{unit=\"{e}\",phase=\"fetch\"}} {}\n",
            u.round_fetch_secs
        ));
        out.push_str(&format!(
            "vejas_round_seconds_sum{{unit=\"{e}\",phase=\"process\"}} {}\n",
            u.round_process_secs
        ));
        out.push_str(&format!(
            "vejas_round_seconds_sum{{unit=\"{e}\",phase=\"barrier\"}} {}\n",
            u.round_barrier_secs
        ));
    }

    out.push_str("# HELP vejas_emits_published_total Messages a unit published to the bus, copies that the stream dropped included: vejas_emit_duplicates_total counts those.\n");
    out.push_str("# TYPE vejas_emits_published_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!(
            "vejas_emits_published_total{{unit=\"{}\"}} {}\n",
            esc(unit),
            u.emits
        ));
    }
    out.push_str("# HELP vejas_detect_timer_emits_total Messages a detect unit's timers published, included in vejas_emits_published_total.\n");
    out.push_str("# TYPE vejas_detect_timer_emits_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.detect) {
        out.push_str(&format!("vejas_detect_timer_emits_total{{unit=\"{}\"}} {}\n", esc(unit), u.timer_emits));
    }
    out.push_str("# HELP vejas_detect_aged_out_total Sequences of the bus stream that went, by age, by size or by a purge, before a detect unit with state read up to them, the most it can have missed: those of every subject, the unit's own or not.\n");
    out.push_str("# TYPE vejas_detect_aged_out_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.detect) {
        out.push_str(&format!("vejas_detect_aged_out_total{{unit=\"{}\"}} {}\n", esc(unit), u.aged_out));
    }
    out.push_str("# HELP vejas_detect_rebuilt_total Times a detect unit had its state back from the bus stream, its snapshot being gone, damaged or refused by the engine.\n");
    out.push_str("# TYPE vejas_detect_rebuilt_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.detect) {
        out.push_str(&format!("vejas_detect_rebuilt_total{{unit=\"{}\"}} {}\n", esc(unit), u.rebuilt));
    }
    out.push_str("# HELP vejas_detect_panics_total Panics a detect unit caught, each one followed by a restart: on a message, which a second one on it makes a dead letter; on the restore of a snapshot, which a second one drops; on a message read again to rebuild the state; or elsewhere.\n");
    out.push_str("# TYPE vejas_detect_panics_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.detect) {
        out.push_str(&format!("vejas_detect_panics_total{{unit=\"{}\"}} {}\n", esc(unit), u.panics));
    }
    out.push_str("# HELP vejas_flow_panics_total Panics a flow caught, each one followed by a restart: on a message, which a second one on it makes a dead letter, or elsewhere.\n");
    out.push_str("# TYPE vejas_flow_panics_total counter\n");
    for (unit, u) in map.iter().filter(|(unit, _)| unit.starts_with("flow:")) {
        out.push_str(&format!("vejas_flow_panics_total{{unit=\"{}\"}} {}\n", esc(unit), u.panics));
    }
    out.push_str("# HELP vejas_breaker_trips_total Times a flow or detect unit stopped at a message it failed on twice, the three before it in a row being dead letters for the same cause with no run passing since: it holds the message until a reload, or a release for a flow.\n");
    out.push_str("# TYPE vejas_breaker_trips_total counter\n");
    for (unit, u) in map.iter().filter(|(unit, u)| unit.starts_with("flow:") || u.detect) {
        out.push_str(&format!("vejas_breaker_trips_total{{unit=\"{}\"}} {}\n", esc(unit), u.breaker_trips));
    }

    out.push_str("# HELP vejas_http_rejected_total Connections or requests refused past a bound, or for want of a thread.\n");
    out.push_str("# TYPE vejas_http_rejected_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.rejected > 0) {
        out.push_str(&format!(
            "vejas_http_rejected_total{{unit=\"{}\"}} {}\n",
            esc(unit),
            u.rejected
        ));
    }
    out.push_str("# HELP vejas_http_requests_failed_total Requests of the panel and API server whose handling stopped on an error of the runtime's own: each is answered 500 when it was not answered yet, and has a line in the log.\n");
    out.push_str("# TYPE vejas_http_requests_failed_total counter\n");
    out.push_str(&format!("vejas_http_requests_failed_total {}\n", HTTP_REQUESTS_FAILED.load(Ordering::Relaxed)));
    out.push_str("# HELP vejas_requests_refused_total Requests an http-in connector refused, by the status it answered.\n");
    out.push_str("# TYPE vejas_requests_refused_total counter\n");
    for (unit, u) in map.iter() {
        for (status, n) in &u.refused {
            out.push_str(&format!("vejas_requests_refused_total{{unit=\"{}\",status=\"{status}\"}} {n}\n", esc(unit)));
        }
    }
    out.push_str("# HELP vejas_signature_failures_total Requests an http-in connector refused for their signature, by reason.\n");
    out.push_str("# TYPE vejas_signature_failures_total counter\n");
    for (unit, u) in map.iter() {
        for (reason, n) in crate::signature::REASONS.iter().zip(u.signature_failures) {
            if n > 0 {
                out.push_str(&format!(
                    "vejas_signature_failures_total{{unit=\"{}\",reason=\"{reason}\"}} {n}\n",
                    esc(unit)
                ));
            }
        }
    }
    out.push_str("# HELP vejas_dead_letters_total Messages a unit dead-lettered (ADR-0015).\n");
    out.push_str("# TYPE vejas_dead_letters_total counter\n");
    for (unit, u) in map.iter() {
        out.push_str(&format!(
            "vejas_dead_letters_total{{unit=\"{}\"}} {}\n",
            esc(unit),
            u.dead
        ));
    }

    crate::queue_metrics(&mut out, esc);
    crate::waiting_metrics(&mut out, esc);
    crate::room::room_metrics(&mut out);

    out.push_str("# HELP vejas_emit_duplicates_total Emits of a flow, or alerts of a detect unit, that the stream dropped for a duplicate of one it holds, by their id (ADR-0043).\n");
    out.push_str("# TYPE vejas_emit_duplicates_total counter\n");
    for (unit, u) in map.iter().filter(|(unit, u)| unit.starts_with("flow:") || u.detect) {
        out.push_str(&format!("vejas_emit_duplicates_total{{flow=\"{}\"}} {}\n", esc(unit), u.duplicates));
    }

    out.push_str("# HELP vejas_flow_held Whether a unit holds its message: a flow while the system of a service is down, a sink while its own is (ADR-0040), a flow or a detect unit after three dead letters in a row, with no service (ADR-0015, Amendment E).\n");
    out.push_str("# TYPE vejas_flow_held gauge\n");
    for (unit, u) in map.iter() {
        if let Some(service) = &u.held_on {
            out.push_str(&format!(
                "vejas_flow_held{{unit=\"{}\",service=\"{}\"}} {}\n",
                esc(unit),
                esc(service),
                u8::from(u.held)
            ));
        }
    }
    out.push_str("# HELP vejas_hold_probes_total Probes a held flow or sink made to learn whether its system is back (ADR-0040).\n");
    out.push_str("# TYPE vejas_hold_probes_total counter\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.held_on.is_some()) {
        out.push_str(&format!("vejas_hold_probes_total{{unit=\"{}\"}} {}\n", esc(unit), u.probes));
    }

    render_environment(&mut out, crate::configured::said());

    render_kept(&mut out, &crate::connectors::kept::table().counts());

    render_kafka(&mut out, &map);

    out.push_str("# HELP vejas_agent_calls_total Calls and requests on the agent's credential, by what became of them (ADR-0045).\n");
    out.push_str("# TYPE vejas_agent_calls_total counter\n");
    for (outcome, n) in AGENT_OUTCOMES.iter().zip(&AGENT_CALLS) {
        out.push_str(&format!("vejas_agent_calls_total{{outcome=\"{outcome}\"}} {}\n", n.load(Ordering::Relaxed)));
    }

    out.push_str("# HELP vejas_spans_exported_total Spans the OTLP exporter delivered to the collector.\n");
    out.push_str("# TYPE vejas_spans_exported_total counter\n");
    out.push_str(&format!(
        "vejas_spans_exported_total {}\n",
        SPANS_EXPORTED.load(Ordering::Relaxed)
    ));
    out.push_str("# HELP vejas_spans_dropped_total Spans lost before the collector had them: the export queue was full, one could not be written, or the export failed after its retries.\n");
    out.push_str("# TYPE vejas_spans_dropped_total counter\n");
    out.push_str(&format!(
        "vejas_spans_dropped_total{{reason=\"queue_full\"}} {}\n",
        SPANS_DROPPED_QUEUE.load(Ordering::Relaxed)
    ));
    out.push_str(&format!(
        "vejas_spans_dropped_total{{reason=\"export_failed\"}} {}\n",
        SPANS_DROPPED_EXPORT.load(Ordering::Relaxed)
    ));
    out.push_str(&format!(
        "vejas_spans_dropped_total{{reason=\"render_failed\"}} {}\n",
        SPANS_DROPPED_RENDER.load(Ordering::Relaxed)
    ));
    let (kept, queue_full, publish_failed, render_failed) = crate::record::counters();
    out.push_str("# HELP vejas_trace_records_total Hop records the trace record's stream acknowledged (ADR-0034).\n");
    out.push_str("# TYPE vejas_trace_records_total counter\n");
    out.push_str(&format!("vejas_trace_records_total {kept}\n"));
    out.push_str("# HELP vejas_trace_records_dropped_total Hop records lost: the record's queue was full (by count or by bytes), one could not be written, or the bus did not confirm them in time.\n");
    out.push_str("# TYPE vejas_trace_records_dropped_total counter\n");
    out.push_str(&format!("vejas_trace_records_dropped_total{{reason=\"queue_full\"}} {queue_full}\n"));
    out.push_str(&format!("vejas_trace_records_dropped_total{{reason=\"publish_failed\"}} {publish_failed}\n"));
    out.push_str(&format!("vejas_trace_records_dropped_total{{reason=\"render_failed\"}} {render_failed}\n"));

    out.push_str("# HELP vejas_event_duration_seconds In-process per-event processing time.\n");
    out.push_str("# TYPE vejas_event_duration_seconds histogram\n");
    for (unit, u) in map.iter().filter(|(_, u)| u.count > 0) {
        let e = esc(unit);
        // `observe` already stores each bucket cumulatively (it bumps every bound
        // ≥ the sample), so buckets[i] is the Prometheus `le` count directly.
        for (i, bound) in BUCKETS.iter().enumerate() {
            out.push_str(&format!(
                "vejas_event_duration_seconds_bucket{{unit=\"{e}\",le=\"{bound}\"}} {}\n",
                u.buckets[i]
            ));
        }
        out.push_str(&format!(
            "vejas_event_duration_seconds_bucket{{unit=\"{e}\",le=\"+Inf\"}} {}\n",
            u.count
        ));
        out.push_str(&format!(
            "vejas_event_duration_seconds_sum{{unit=\"{e}\"}} {}\n",
            u.sum
        ));
        out.push_str(&format!(
            "vejas_event_duration_seconds_count{{unit=\"{e}\"}} {}\n",
            u.count
        ));
    }
    out
}

/// The environment that gives the values of `config`, when the project has one.
fn render_environment(out: &mut String, said: Option<crate::configured::Said>) {
    let Some(said) = said else { return };
    out.push_str("# HELP vejas_environment_info The environment that gives the values of config: its name, and a digest of what it gives.\n");
    out.push_str("# TYPE vejas_environment_info gauge\n");
    out.push_str(&format!("vejas_environment_info{{name=\"{}\",digest=\"{}\"}} 1\n", esc(&said.name), said.digest));
}

/// The services that keep their answers (`CACHE_SECS`), those asked since the
/// start, and what the table of all of them holds.
fn render_kept(out: &mut String, services: &[(std::sync::Arc<str>, crate::connectors::kept::Counts)]) {
    use std::fmt::Write as _;
    out.push_str("# HELP vejas_service_answers_total Answers of a service that keeps them (CACHE_SECS), by where each came from: its system, or what is kept.\n");
    out.push_str("# TYPE vejas_service_answers_total counter\n");
    for (service, counts) in services {
        for (from, n) in [("system", counts.made), ("kept", counts.given)] {
            let _ = writeln!(out, "vejas_service_answers_total{{service=\"{}\",from=\"{from}\"}} {n}", esc(service));
        }
    }
    out.push_str("# HELP vejas_service_kept_bytes What the answers that are kept take, those of all services together, in bytes.\n");
    out.push_str("# TYPE vejas_service_kept_bytes gauge\n");
    let _ = writeln!(out, "vejas_service_kept_bytes {}", services.iter().map(|(_, counts)| counts.bytes).sum::<usize>());
}

/// The kafka-in and kafka-out units' counts, each family for the units that
/// have it: a family of reads for kafka-in, of writes for kafka-out, and the
/// logins refused and the records refused for both.
fn render_kafka(out: &mut String, map: &HashMap<String, Unit>) {
    let units: Vec<(&String, &Kafka)> = map.iter().filter_map(|(unit, u)| Some((unit, u.kafka.as_deref()?))).collect();
    if units.is_empty() {
        return;
    }
    // (name, kind, help, its value, whose: Some(true) kafka-out's, Some(false) kafka-in's, None both)
    type Family = (&'static str, &'static str, &'static str, fn(&Kafka) -> u64, Option<bool>);
    let families: [Family; 14] = [
        ("vejas_kafka_records_in_total", "counter", "Records a kafka-in unit read from Kafka.", |k| k.records_in, Some(false)),
        ("vejas_kafka_bytes_in_total", "counter", "Bytes of key, value and headers a kafka-in unit read from Kafka.", |k| k.bytes_in, Some(false)),
        ("vejas_kafka_fetch_errors_total", "counter", "Fetches of a kafka-in unit that failed, with the requests a fetch needs: a connection to the leader, an offset.", |k| k.fetch_errors, Some(false)),
        ("vejas_kafka_records_out_total", "counter", "Records a kafka-out unit wrote to Kafka, each acked by the broker with acks=all.", |k| k.records_out, Some(true)),
        ("vejas_kafka_bytes_out_total", "counter", "Bytes of key, value and headers a kafka-out unit wrote to Kafka.", |k| k.bytes_out, Some(true)),
        ("vejas_kafka_produce_errors_total", "counter", "Produce requests of a kafka-out unit that failed: refused, held, or with no answer.", |k| k.produce_errors, Some(true)),
        ("vejas_kafka_auth_errors_total", "counter", "Logins the brokers refused a Kafka unit.", |k| k.auth_errors, None),
        ("vejas_kafka_partitions_held", "gauge", "Partitions of its topic a kafka-in unit holds on this instance.", |k| k.held, Some(false)),
        ("vejas_kafka_records_lost_total", "counter", "Offsets a kafka-in unit skipped with no letter that gives them exactly: removed by retention before it read them, or past a batch it could not read whose last offset is not known.", |k| k.lost, Some(false)),
        ("vejas_kafka_records_refused_total", "counter", "Records refused for good and dead-lettered: by the bus for kafka-in, with their offsets; by the broker for kafka-out, with its reason.", |k| k.refused, None),
        ("vejas_kafka_duplicates_total", "counter", "Records the stream dropped as copies of records it holds, by their id.", |k| k.duplicates, Some(false)),
        ("vejas_kafka_batches_refused_total", "counter", "Record batches a kafka-in unit could not read, dead-lettered with their offsets and skipped.", |k| k.batches_refused, Some(false)),
        ("vejas_kafka_out_of_order_total", "counter", "Records stored before one the stream held back, out of their order.", |k| k.out_of_order, Some(false)),
        ("vejas_kafka_batches_outside_log_total", "counter", "Record batches whose offsets a log cannot have, dead-lettered once: the partition holds before them, and commits nothing past them.", |k| k.outside_log, Some(false)),
    ];
    for (name, kind, help, value, whose) in families {
        let theirs: Vec<&(&String, &Kafka)> = units.iter().filter(|(_, k)| whose.is_none_or(|out| out == k.out)).collect();
        if theirs.is_empty() {
            continue;
        }
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        for (unit, k) in theirs {
            out.push_str(&format!("{name}{{unit=\"{}\"}} {}\n", esc(unit), value(k)));
        }
    }
    out.push_str("# HELP vejas_kafka_lag Records of a partition past a kafka-in unit's commit: the high watermark less the commit, for the partitions this instance holds.\n");
    out.push_str("# TYPE vejas_kafka_lag gauge\n");
    for (unit, k) in &units {
        for (part, lag) in &k.lag {
            out.push_str(&format!("vejas_kafka_lag{{unit=\"{}\",partition=\"{part}\"}} {lag}\n", esc(unit)));
        }
    }
}

// ───────────────────────── OTLP/HTTP-JSON trace export ─────────────────────────
//
// One span per hop, with the parent the trace context names (ADR-0034): the
// source that let an event in, each flow it crossed, each `invoke`, each sink
// that delivered it, all under one trace id. Spans are built only while an
// exporter is configured (`tracing()`), so the hot path pays nothing for them
// otherwise; the context itself travels either way (see `trace.rs`).

static TX: OnceLock<Option<SyncSender<Span>>> = OnceLock::new();
static SPANS_EXPORTED: AtomicU64 = AtomicU64::new(0);
static SPANS_DROPPED_QUEUE: AtomicU64 = AtomicU64::new(0);
static SPANS_DROPPED_EXPORT: AtomicU64 = AtomicU64::new(0);

/// Is an exporter configured? The spans of `invoke`s go only there, so their
/// call sites test this; without one the hot path builds none (ADR-0016).
pub fn tracing() -> bool {
    matches!(TX.get(), Some(Some(_)))
}

/// Does anything take a hop's span: the exporter or the trace record
/// (ADR-0034)? Hop call sites test this before building one.
pub fn observing() -> bool {
    tracing() || crate::record::on()
}

/// Is this hop's span worth building: the exporter or the record takes it, and
/// the sampler kept the trace or the hop failed (failures are always kept).
pub fn wants(sampled: bool, failed: bool) -> bool {
    (sampled || failed) && observing()
}

/// Where and how spans go: the OTEL_* variables the specification defines for
/// an OTLP/HTTP exporter, the traces-specific ones first.
struct ExportConfig {
    url: String,
    headers: Vec<(String, String)>,
    timeout: Duration,
    resource: Vec<(String, String)>,
    /// The batch span processor's knobs, under the specification's names.
    delay: Duration,
    batch: usize,
    queue: usize,
}

fn export_config(env: impl Fn(&str) -> Option<String>) -> Option<ExportConfig> {
    let var = |k: &str| env(k).filter(|v| !v.trim().is_empty());
    // The traces endpoint is used as given; the generic one gets the signal path.
    let url = match var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
        Some(url) => url.trim().to_string(),
        None => format!(
            "{}/v1/traces",
            var("OTEL_EXPORTER_OTLP_ENDPOINT")?.trim().trim_end_matches('/')
        ),
    };
    let headers = ["OTEL_EXPORTER_OTLP_TRACES_HEADERS", "OTEL_EXPORTER_OTLP_HEADERS"]
        .into_iter()
        .find_map(|name| var(name).map(|h| sendable_headers(key_values(&h, name), name)))
        .unwrap_or_default();
    let number = |k: &str| environment::number_of(k, var(k).as_deref());
    let traces = "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT";
    let timeout = number(if var(traces).is_some() { traces } else { "OTEL_EXPORTER_OTLP_TIMEOUT" });
    let mut resource: Vec<(String, String)> = var("OTEL_RESOURCE_ATTRIBUTES")
        .map(|r| key_values(&r, "OTEL_RESOURCE_ATTRIBUTES"))
        .unwrap_or_default();
    let service = var("OTEL_SERVICE_NAME")
        .or_else(|| resource.iter().find(|(k, _)| k == "service.name").map(|(_, v)| v.clone()))
        .unwrap_or_else(|| "vejas".to_string());
    resource.retain(|(k, _)| k != "service.name" && k != "service.version");
    resource.insert(0, ("service.name".into(), service));
    resource.insert(1, ("service.version".into(), env!("CARGO_PKG_VERSION").into()));
    // 1 s rather than the specification's 5 s, so that a trace shows up while
    // its sender still looks; under load a full batch leaves at once anyway.
    let delay = Duration::from_millis(number("OTEL_BSP_SCHEDULE_DELAY"));
    let queue = number("OTEL_BSP_MAX_QUEUE_SIZE") as usize;
    let batch = (number("OTEL_BSP_MAX_EXPORT_BATCH_SIZE") as usize).min(queue);
    Some(ExportConfig {
        url,
        headers,
        timeout: Duration::from_millis(timeout),
        resource,
        delay,
        batch,
        queue,
    })
}

/// `k=v,k2=v2` with percent-encoded values, the format of the OTEL_* lists. A
/// malformed entry is skipped with a warning that names the variable, never
/// the value: header values are credentials.
fn key_values(list: &str, variable: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in header_pairs(list) {
        match pair {
            Some(pair) => out.push(pair),
            None => eprintln!("[vejas] {variable}: an entry without `key=` is skipped"),
        }
    }
    out
}

/// The entries of such a list, None for one without `key=`.
pub(crate) fn header_pairs(list: &str) -> impl Iterator<Item = Option<(String, String)>> + '_ {
    list.split(',').map(str::trim).filter(|e| !e.is_empty()).map(|entry| {
        let (k, v) = entry.split_once('=').filter(|(k, _)| !k.trim().is_empty())?;
        Some((percent_decode(k.trim()), percent_decode(v.trim())))
    })
}

/// The headers an HTTP request can carry (a token for a name, visible ASCII
/// for a value). Any other is skipped here, once, with a warning that names
/// the variable and the entry's position only: sent, it would fail every
/// export, and the client's error quotes the whole header line.
fn sendable_headers(headers: Vec<(String, String)>, variable: &str) -> Vec<(String, String)> {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    let visible = |b: u8| b == b'\t' || (0x20..=0x7e).contains(&b);
    let mut kept = Vec::with_capacity(headers.len());
    for (n, (k, v)) in headers.into_iter().enumerate() {
        if !k.is_empty() && k.bytes().all(token) && v.bytes().all(visible) {
            kept.push((k, v));
        } else {
            eprintln!(
                "[vejas] {variable}: entry {} is not a valid HTTP header and is skipped (not shown: it may hold a credential)",
                n + 1
            );
        }
    }
    kept
}

/// Where spans go, for the log: scheme, host and path, without the user
/// info or query that may carry a credential.
fn shown(url: &str) -> String {
    let (scheme, rest) = url.split_once("://").map_or(("", url), |(s, r)| (s, r));
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at(end);
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let path = path.split(['?', '#']).next().unwrap_or("");
    if scheme.is_empty() {
        format!("{host}{path}")
    } else {
        format!("{scheme}://{host}{path}")
    }
}

pub(crate) fn percent_decode(s: &str) -> String {
    String::from_utf8_lossy(&unescaped(s).0).into_owned()
}

/// [`percent_decode`] where what cannot be read is refused: None for a `%`
/// that two hex digits do not follow, or for bytes that are not UTF-8.
pub(crate) fn percent_decoded(s: &str) -> Option<String> {
    let (bytes, whole) = unescaped(s);
    whole.then(|| String::from_utf8(bytes).ok()).flatten()
}

/// The bytes of `s` with its percent escapes read, and whether each `%` began
/// one. One that did not stays as it is.
fn unescaped(s: &str) -> (Vec<u8>, bool) {
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let (mut i, mut whole) = (0, true);
    while i < b.len() {
        if b[i] == b'%' {
            if i + 2 < b.len() {
                if let (Some(hi), Some(lo)) = (hex(b[i + 1]), hex(b[i + 2])) {
                    out.push(hi << 4 | lo);
                    i += 3;
                    continue;
                }
            }
            whole = false;
        }
        out.push(b[i]);
        i += 1;
    }
    (out, whole)
}

/// Spawn the exporter thread iff an OTLP endpoint is configured. Idempotent
/// (the OnceLock guards it). Without one, TX holds None, `tracing()` is false
/// and `span()` is a no-op.
pub fn otlp_init() {
    TX.get_or_init(|| {
        let config = export_config(|k| std::env::var(k).ok())?;
        for (name, value) in &config.headers {
            crate::secrets::hold_exporter_key(name, value);
        }
        // Bounded queue: if the collector stalls, spans are dropped (and
        // counted), never buffered without bound, and the hot loop never waits.
        let (tx, rx) = sync_channel::<Span>(config.queue);
        eprintln!("[vejas] OTLP traces -> {}", shown(&config.url));
        let spawned = std::thread::Builder::new().name("otlp-export".into()).spawn(move || {
            let agent = export_agent(&config);
            let mut masks = crate::record::Exported::default();
            let mut batch: Vec<Span> = Vec::with_capacity(config.batch);
            let mut oldest: Option<Instant> = None;
            let mut last_report: Option<Instant> = None;
            loop {
                let flush = FLUSH_ASKED.load(Ordering::SeqCst);
                if batch.is_empty() && flush <= FLUSH_DONE.load(Ordering::SeqCst) {
                    // Nothing pending: wait on the queue itself, so an idle
                    // runtime leaves this thread asleep. Only the first span
                    // after a quiet spell pays for waking it.
                    match rx.recv_timeout(IDLE_WAIT) {
                        Ok(s) => {
                            batch.push(s);
                            oldest = Some(Instant::now());
                        }
                        Err(RecvTimeoutError::Timeout) => continue,
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
                // While spans are pending, take what is queued without waiting
                // on the queue: a producer
                // never has to wake this thread, so a span costs the hot path
                // one push. A full batch leaves at once.
                while let Ok(s) = rx.try_recv() {
                    batch.push(s);
                    oldest.get_or_insert_with(Instant::now);
                    if batch.len() >= config.batch {
                        ship(&agent, &config, &mut batch, &mut last_report, &mut masks);
                        oldest = None;
                    }
                }
                let flushing = flush > FLUSH_DONE.load(Ordering::SeqCst);
                let due = oldest.is_some_and(|t| t.elapsed() >= config.delay);
                if !batch.is_empty() && (flushing || due) {
                    ship(&agent, &config, &mut batch, &mut last_report, &mut masks);
                    oldest = None;
                }
                if flushing {
                    FLUSH_DONE.store(flush, Ordering::SeqCst);
                }
                std::thread::sleep(EXPORT_TICK);
            }
        });
        match spawned {
            Ok(_) => Some(tx),
            Err(e) => {
                eprintln!("[vejas] OTLP exporter not started: {e}");
                None
            }
        }
    });
}

static SPANS_DROPPED_RENDER: AtomicU64 = AtomicU64::new(0);

/// What `render` gives for one hop, on a thread that writes all of them: a
/// panic there loses that hop alone, counted in `lost`.
pub(crate) fn rendered<T>(lost: &AtomicU64, render: impl FnOnce() -> T) -> Option<T> {
    let written = std::panic::catch_unwind(std::panic::AssertUnwindSafe(render));
    if written.is_err() {
        lost.fetch_add(1, Ordering::Relaxed);
    }
    written.ok()
}

/// How often the exporter looks at its queue while spans are pending. At
/// 25 ms a 4096-span queue holds 160 000 spans a second.
const EXPORT_TICK: Duration = Duration::from_millis(25);
/// How long an idle exporter sleeps on its queue before it looks for a flush
/// request: a graceful stop with nothing to export waits at most this long.
const IDLE_WAIT: Duration = Duration::from_millis(250);
static FLUSH_ASKED: AtomicU64 = AtomicU64::new(0);
static FLUSH_DONE: AtomicU64 = AtomicU64::new(0);

/// Export what is queued now and wait for it, at most `within`. Called on a
/// graceful stop: the spans of the last moments before a restart are the
/// ones an operator comes looking for.
pub fn otlp_flush(within: Duration) {
    if !tracing() {
        return;
    }
    let ticket = FLUSH_ASKED.fetch_add(1, Ordering::SeqCst) + 1;
    let start = Instant::now();
    while FLUSH_DONE.load(Ordering::SeqCst) < ticket && start.elapsed() < within {
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Export one batch, count the outcome, and say so in the log at most once a
/// minute: a dead collector must not flood it. The masks learn first the
/// values handed out before the batch's hops ended, as the record's do.
fn ship(
    agent: &ureq::Agent,
    config: &ExportConfig,
    batch: &mut Vec<Span>,
    last_report: &mut Option<Instant>,
    masks: &mut crate::record::Exported,
) {
    masks.refresh();
    let lost = SPANS_DROPPED_RENDER.load(Ordering::Relaxed);
    let body = otlp_payload(&config.resource, batch, masks);
    let n = batch.len() as u64 - (SPANS_DROPPED_RENDER.load(Ordering::Relaxed) - lost);
    batch.clear();
    let failure = match export(agent, config, &body) {
        Ok(0) => {
            SPANS_EXPORTED.fetch_add(n, Ordering::Relaxed);
            None
        }
        Ok(rejected) => {
            let rejected = rejected.min(n);
            SPANS_EXPORTED.fetch_add(n - rejected, Ordering::Relaxed);
            SPANS_DROPPED_EXPORT.fetch_add(rejected, Ordering::Relaxed);
            Some(format!("the collector rejected {rejected} of {n} spans"))
        }
        Err(e) => {
            SPANS_DROPPED_EXPORT.fetch_add(n, Ordering::Relaxed);
            Some(format!("{e}; {n} spans dropped"))
        }
    };
    if let Some(why) = failure {
        if last_report.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
            eprintln!("[vejas] OTLP export: {why} (vejas_spans_dropped_total counts them all)");
            *last_report = Some(Instant::now());
        }
    }
}

/// The exporter's client. It follows no redirect: ureq would take
/// OTEL_EXPORTER_OTLP_HEADERS, an API key among them, to wherever the
/// collector's answer points.
fn export_agent(config: &ExportConfig) -> ureq::Agent {
    let tls = crate::connectors::trust::default_tls();
    ureq::AgentBuilder::new().tls_config(tls).timeout(config.timeout).redirects(0).build()
}

/// One POST, retried with backoff on what the OTLP specification calls
/// retryable (connection errors, 429, 502, 503, 504) and honouring
/// `Retry-After`. Ok carries the spans the collector said it rejected.
fn export(agent: &ureq::Agent, config: &ExportConfig, body: &str) -> Result<u64, String> {
    const ATTEMPTS: u32 = 4;
    let mut backoff = Duration::from_millis(500);
    for attempt in 1..=ATTEMPTS {
        let request = agent.post(&config.url).set("content-type", "application/json");
        let mut request = crate::connectors::authorized(request, &config.url, &config.headers);
        for (k, v) in &config.headers {
            request = request.set(k, v);
        }
        let wait = match request.send_string(body) {
            Ok(response) if (200..300).contains(&response.status()) => {
                return Ok(rejected_spans(&response.into_string().unwrap_or_default()))
            }
            // with no redirect followed, a 3xx comes back as an answer: the
            // spans were not taken
            Ok(response) => {
                let code = response.status();
                return Err(match code {
                    301 | 302 | 303 | 307 | 308 => format!(
                        "HTTP {code} from {}: a redirect, not followed, since the headers would go along: \
                         set OTEL_EXPORTER_OTLP_ENDPOINT to the address it points to",
                        crate::connectors::host_of(&config.url)
                    ),
                    _ => format!("HTTP {code}"),
                });
            }
            Err(ureq::Error::Status(code, response)) if matches!(code, 429 | 502 | 503 | 504) => {
                if attempt == ATTEMPTS {
                    return Err(format!("HTTP {code} after {ATTEMPTS} attempts"));
                }
                response
                    .header("retry-after")
                    .and_then(|s| s.trim().parse::<u64>().ok())
                    .map(|secs| Duration::from_secs(secs.min(30)))
                    .unwrap_or(backoff)
            }
            Err(ureq::Error::Status(code, _)) => return Err(format!("HTTP {code}")),
            Err(ureq::Error::Transport(t)) => {
                use ureq::ErrorKind::{ConnectionFailed, Dns, Io, ProxyConnect};
                // Only the network clears on its own; a bad header or URL does
                // not, so it is not retried.
                let transient = matches!(t.kind(), ConnectionFailed | Dns | Io | ProxyConnect);
                if !transient || attempt == ATTEMPTS {
                    // The kind, and the detail only where it is the network's:
                    // a bad header's detail is the whole header line, which may
                    // be a credential, and the Display prints the URL.
                    if let Some(do_this) = crate::connectors::trust::said(&t) {
                        return Err(do_this.to_string());
                    }
                    return Err(match (transient, t.message()) {
                        (true, Some(detail)) => format!("{:?}: {detail} after {ATTEMPTS} attempts", t.kind()),
                        (true, None) => format!("{:?} after {ATTEMPTS} attempts", t.kind()),
                        (false, _) => format!("{:?}", t.kind()),
                    });
                }
                backoff
            }
        };
        let jitter = Duration::from_millis(crate::trace::span_id() % 250);
        std::thread::sleep(wait + jitter);
        backoff *= 2;
    }
    unreachable!("the last attempt returns")
}

/// `partialSuccess.rejectedSpans` of an OTLP answer, 0 when absent.
fn rejected_spans(answer: &str) -> u64 {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(answer) else {
        return 0;
    };
    let r = &v["partialSuccess"]["rejectedSpans"];
    r.as_u64().or_else(|| r.as_str().and_then(|s| s.parse().ok())).unwrap_or(0)
}

/// Queue a finished span for export. A no-op without an exporter; never
/// blocks: a full queue drops the span (counted) rather than stall the caller.
/// A span the sampler left out is not exported, unless it failed: errors and
/// dead letters are always exported, whatever the ratio.
pub fn span(s: Span) {
    if let Some(Some(tx)) = TX.get() {
        if !s.sampled && s.error.is_none() {
            return;
        }
        if tx.try_send(s).is_err() {
            SPANS_DROPPED_QUEUE.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// The characters of a span's error that leave the process, at most: cut
/// there, the cut marked, then masked as the record masks an error.
const ERROR_MOST: usize = 1024;

/// The OTLP/HTTP JSON body for a batch, written straight into one string: the
/// exporter thread runs this for every span, and a `serde_json::Value` tree per
/// span cost several times the write. What a span carries of the data, its
/// error and its text attributes, is masked as its record is (`masks`).
pub(crate) fn otlp_payload(resource: &[(String, String)], spans: &[Span], masks: &crate::record::Exported) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(256 + spans.len() * 640);
    out.push_str(r#"{"resourceSpans":[{"resource":{"attributes":["#);
    for (i, (k, v)) in resource.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        attribute(&mut out, k, &Attr::Str(v.clone()));
    }
    out.push_str(r#"]},"scopeSpans":[{"scope":{"name":"vejas.runtime","version":"#);
    json_string(&mut out, env!("CARGO_PKG_VERSION"));
    out.push_str(r#"},"spans":["#);
    let mut written_spans = 0;
    for s in spans {
        let from = out.len();
        let one = || {
            if written_spans > 0 {
                out.push(',');
            }
            let _ = write!(out, r#"{{"traceId":"{:032x}","spanId":"{:016x}""#, s.trace_id, s.span_id);
            if let Some(parent) = s.parent {
                let _ = write!(out, r#","parentSpanId":"{parent:016x}""#);
            }
            out.push_str(r#","name":"#);
            json_string(&mut out, &s.name);
            let _ = write!(
                out,
                r#","kind":{},"startTimeUnixNano":"{}","endTimeUnixNano":"{}","attributes":["#,
                s.kind as u8,
                s.start_nanos,
                s.end_nanos.max(s.start_nanos)
            );
            let mut written = 0;
            for (k, v) in &s.attrs {
                let Some(v) = masks.attr(k, v) else { continue };
                if written > 0 {
                    out.push(',');
                }
                attribute(&mut out, k, &v);
                written += 1;
            }
            match &s.error {
                Some(e) => {
                    let message = masks.error(e, ERROR_MOST);
                    if written > 0 {
                        out.push(',');
                    }
                    attribute(&mut out, "error.type", &Attr::Static("_OTHER"));
                    out.push(',');
                    attribute(&mut out, "error.message", &Attr::Str(message.clone()));
                    // status code 2 = ERROR; a success leaves it unset.
                    out.push_str(r#"],"status":{"code":2,"message":"#);
                    json_string(&mut out, &message);
                    out.push_str("}}");
                }
                None => out.push_str("]}"),
            }
        };
        match rendered(&SPANS_DROPPED_RENDER, one) {
            Some(()) => written_spans += 1,
            None => out.truncate(from),
        }
    }
    out.push_str("]}]}]}");
    out
}

fn attribute(out: &mut String, key: &str, value: &Attr) {
    out.push_str(r#"{"key":"#);
    json_string(out, key);
    out.push_str(r#","value":{"#);
    match value {
        Attr::Str(s) => {
            out.push_str(r#""stringValue":"#);
            json_string(out, s);
        }
        Attr::Static(s) => {
            out.push_str(r#""stringValue":"#);
            json_string(out, s);
        }
        Attr::Computed(s) => {
            out.push_str(r#""stringValue":"#);
            json_string(out, s);
        }
        // int64 travels as a decimal string in OTLP/JSON (proto3 mapping).
        Attr::Int(n) => {
            out.push_str(r#""intValue":""#);
            out.push_str(&n.to_string());
            out.push('"');
        }
        Attr::Bool(b) => out.push_str(if *b { r#""boolValue":true"# } else { r#""boolValue":false"# }),
    }
    out.push_str("}}");
}

/// A JSON string literal, escaped as RFC 8259 requires. The runs between two
/// escapes are copied whole: every byte it escapes is ASCII, so a cut there is
/// always on a character boundary.
pub(crate) fn json_string(out: &mut String, s: &str) {
    use std::fmt::Write as _;
    out.push('"');
    let mut from = 0;
    for (i, b) in s.bytes().enumerate() {
        let escaped = match b {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0..=0x1f => "",
            _ => continue,
        };
        out.push_str(&s[from..i]);
        if escaped.is_empty() {
            let _ = write!(out, "\\u{b:04x}");
        } else {
            out.push_str(escaped);
        }
        from = i + 1;
    }
    out.push_str(&s[from..]);
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_of_a_kafka_unit_starts_on_fresh_counts_of_its_kind() {
        let unit = "connector:changed";
        kafka_run(unit, true, "t");
        kafka(unit, |k| {
            k.records_out = 3;
            k.auth_errors = 1;
        });
        kafka_run(unit, false, "u");
        let k = kafka_of(unit).unwrap();
        assert_eq!((k.out, k.topic.as_str(), k.records_out, k.auth_errors), (false, "u", 0, 1));
    }

    #[test]
    fn each_outcome_of_the_agents_calls_is_counted() {
        inc_agent_call("door");
        inc_agent_call("no such outcome");
        let text = render(&[]);
        for outcome in AGENT_OUTCOMES {
            assert!(text.contains(&format!("vejas_agent_calls_total{{outcome=\"{outcome}\"}} ")), "{outcome}");
        }
        assert!(!text.contains("vejas_agent_calls_total{outcome=\"door\"} 0"), "{text}");
    }

    /// A count of `n` for `kind` alone, found by its name, whatever the
    /// engine's order of its kinds.
    fn only(kind: &str, n: u64) -> Losses {
        let mut i = 0;
        let numbered = Losses::default().zip_with(Losses::default(), |_, _| {
            i += 1;
            i
        });
        let at = numbered.iter().find(|(k, _)| *k == kind).map(|(_, i)| i).expect(kind);
        numbered.zip_with(Losses::default(), |i, _| if i == at { n } else { 0 })
    }

    /// The sum of counts given by kind.
    fn counts(of: &[(&str, u64)]) -> Losses {
        of.iter().fold(Losses::default(), |total, (kind, n)| total.zip_with(only(kind, *n), u64::saturating_add))
    }

    #[test]
    fn detect_losses_add_up_and_are_said_once_a_minute() {
        let unit = "detect:losses_t";
        assert_eq!(losses(unit), None, "not a detect unit before it says so");
        declare_detect(unit);
        assert_eq!(losses(unit), Some(Losses::default()));
        assert_eq!(add_losses(unit, only("filters_without_value", 2)), LossNews::Quiet, "a filter that could not judge is not news");
        assert_eq!(add_losses(unit, only("values_left_out", 5)), LossNews::Quiet, "nor is a value left out");
        assert_eq!(
            add_losses(unit, only("runs_dropped", 3)),
            LossNews::Say(counts(&[("runs_dropped", 3), ("filters_without_value", 2), ("values_left_out", 5)])),
            "the first lost run is said"
        );
        assert!(matches!(add_losses(unit, only("runs_dropped", 2)), LossNews::Later(_)), "then held back");
        assert!(matches!(flush_losses(unit), LossNews::Later(_)), "still within the minute");
        // two programs of the unit report deltas at once, as across a reload:
        // the total is their sum and never goes back
        add_losses(unit, only("runs_dropped", 1));
        add_losses(unit, counts(&[("runs_dropped", 1), ("filters_without_value", 1)]));
        let total = counts(&[("runs_dropped", 7), ("filters_without_value", 3), ("values_left_out", 5)]);
        assert_eq!(losses(unit), Some(total));
        units().get_mut(unit).unwrap().loss_said =
            Some(Instant::now() - LOSS_WARN_EVERY);
        assert_eq!(flush_losses(unit), LossNews::Say(total), "the held-back loss is said after the minute");
        assert_eq!(flush_losses(unit), LossNews::Quiet, "and only once");
        // a timer period skipped is news too, within the same once-a-minute limit
        assert!(matches!(add_losses(unit, only("timer_periods_skipped", 4)), LossNews::Later(_)), "held back: said a moment ago");
        units().get_mut(unit).unwrap().loss_said =
            Some(Instant::now() - LOSS_WARN_EVERY);
        let total = total.zip_with(only("timer_periods_skipped", 4), u64::saturating_add);
        assert_eq!(flush_losses(unit), LossNews::Say(total), "a skipped timer period is said");
        // what is held back as the unit ends is said then
        assert_eq!(last_losses(unit), LossNews::Quiet, "nothing is held back");
        assert!(matches!(add_losses(unit, only("runs_dropped", 1)), LossNews::Later(_)));
        let total = total.zip_with(only("runs_dropped", 1), u64::saturating_add);
        assert_eq!(last_losses(unit), LossNews::Say(total), "within the minute");
        assert_eq!(last_losses(unit), LossNews::Quiet, "and only once");
        // and so is every other kind the engine counts, one a later engine
        // adds included: only these three are not news
        let quiet = ["filters_without_value", "values_left_out", "statements_without_value"];
        for (kind, _) in Losses::default().iter() {
            units().get_mut(unit).unwrap().loss_said =
                Some(Instant::now() - LOSS_WARN_EVERY);
            let news = add_losses(unit, only(kind, 1));
            if quiet.contains(&kind) {
                assert_eq!(news, LossNews::Quiet, "{kind} is counted, not said");
            } else {
                assert!(matches!(news, LossNews::Say(_)), "{kind} is said");
            }
        }
        let text = render(&[]);
        for (kind, n) in losses(unit).unwrap().iter() {
            let line = format!("vejas_detect_losses_total{{unit=\"detect:losses_t\",kind=\"{kind}\"}} {n}");
            assert!(text.contains(&line), "{line}");
        }
        assert!(text.contains("vejas_detect_losses_total{unit=\"detect:losses_t\",kind=\"runs_dropped\"} 9"));
        assert!(text.contains("vejas_detect_losses_total{unit=\"detect:losses_t\",kind=\"values_left_out\"} 6"));
        observe_timer_emits(unit, 2);
        observe_tick_emits(unit, 1);
        let text = render(&[]);
        assert!(text.contains("vejas_detect_timer_emits_total{unit=\"detect:losses_t\"} 2"), "a tick's emits are not a timer's");
        assert!(text.contains("vejas_emits_published_total{unit=\"detect:losses_t\"} 3"));
        assert!(text.contains("vejas_detect_panics_total{unit=\"detect:losses_t\"} 0"), "a detect unit shows its panics, none");
        assert!(text.contains("vejas_detect_aged_out_total{unit=\"detect:losses_t\"} 0"), "and what went before it read it, none");
        add_aged_out("detect:losses_t", 55);
        add_aged_out("detect:losses_t", 2);
        inc_rebuilt("detect:losses_t");
        assert!(render(&[]).contains("vejas_detect_rebuilt_total{unit=\"detect:losses_t\"} 1"));
        assert!(render(&[]).contains("vejas_detect_aged_out_total{unit=\"detect:losses_t\"} 57"));
        inc_detect_panic(unit);
        inc_detect_panic(unit);
        assert!(render(&[]).contains("vejas_detect_panics_total{unit=\"detect:losses_t\"} 2"));
        assert!(text.contains("vejas_breaker_trips_total{unit=\"detect:losses_t\"} 0"), "a detect unit shows its trips, none");
        assert!(clock_step_news(unit), "the first step back is said");
        assert!(!clock_step_news(unit), "then at most once a minute");
        assert!(!text.contains("vejas_detect_losses_total{unit=\"flow:"), "only detect units carry it");
        assert!(!text.contains("vejas_detect_panics_total{unit=\"flow:"), "only detect units carry it");
        assert!(!text.contains("vejas_flow_panics_total{unit=\"detect:"), "only flows carry theirs");
    }

    /// A thread that panics while it holds the counts leaves them to the
    /// next: a flow that panicked there still counts its panic, and letters
    /// its message (ADR-0015, Amendment E).
    #[test]
    fn a_panic_under_the_counts_leaves_them_to_the_next() {
        let held = std::thread::spawn(|| {
            let _map = units();
            panic!("a panic while the counts are held");
        })
        .join();
        assert!(held.is_err());
        inc_flow_panic("flow:poisoned_t");
        assert!(render(&[]).contains("vejas_flow_panics_total{unit=\"flow:poisoned_t\"} 1"));
    }

    /// The families that the sources of `/metrics` write, and those that the
    /// page lists under "Every family", are the same.
    #[test]
    fn the_page_lists_every_family() {
        let sources = [include_str!("metrics.rs"), include_str!("dlq_gauge.rs"), include_str!("waiting.rs"), include_str!("room.rs")];
        let mut written = std::collections::BTreeSet::new();
        for source in sources {
            let source = source.split("\n#[cfg(test)]\nmod tests").next().unwrap();
            // a family's `# TYPE` line, or its name handed to what writes one
            for (before, after) in [("# TYPE ", ' '), ("(\"", '"')] {
                for found in source.split(before).skip(1) {
                    let name: String = found.chars().take_while(|c| c.is_ascii_lowercase() || *c == '_').collect();
                    if name.starts_with("vejas_") && found[name.len()..].starts_with(after) {
                        written.insert(name);
                    }
                }
            }
        }
        let page = include_str!("../../docs/book/src/guides/observability.md");
        let listed = page.split("\n### Every family\n").nth(1).expect("the list").split("\n## ").next().unwrap();
        let listed: std::collections::BTreeSet<String> = listed
            .lines()
            .filter_map(|line| line.strip_prefix("- `"))
            .map(|line| line.chars().take_while(|c| c.is_ascii_lowercase() || *c == '_').collect())
            .collect();
        assert_eq!(written, listed, "docs/book/src/guides/observability.md, Every family");
    }

    #[test]
    fn a_service_that_keeps_says_where_its_answers_came_from() {
        let counts = |made, given, bytes| crate::connectors::kept::Counts { made, given, bytes };
        let mut out = String::new();
        render_kept(&mut out, &[("default:rate".into(), counts(2, 40, 100)), ("acme:label".into(), counts(1, 0, 20))]);
        let series: Vec<&str> = out.lines().filter(|line| !line.starts_with('#')).collect();
        assert_eq!(
            series,
            [
                "vejas_service_answers_total{service=\"default:rate\",from=\"system\"} 2",
                "vejas_service_answers_total{service=\"default:rate\",from=\"kept\"} 40",
                "vejas_service_answers_total{service=\"acme:label\",from=\"system\"} 1",
                "vejas_service_answers_total{service=\"acme:label\",from=\"kept\"} 0",
                "vejas_service_kept_bytes 120",
            ]
        );
    }

    #[test]
    fn render_emits_prometheus_shape() {
        observe("flow:t", true, 2, 0.003);
        observe("flow:t", false, 0, 0.02);
        inc_dead_letter("flow:t");
        inc_rejected("flow:t");
        inc_emit_duplicates("flow:t", 2);
        let text = render(&[Gauge { unit: "flow:t".into(), kind: "flow", restarts: 1, health: "ok" }]);
        let waits = render(&[Gauge { unit: "detect:w".into(), kind: "detect", restarts: 0, health: "waiting" }]);
        assert!(waits.contains("vejas_unit_failing{unit=\"detect:w\",kind=\"detect\"} 1"), "{waits}");
        assert!(text.contains("vejas_emit_duplicates_total{flow=\"flow:t\"} 2"), "{text}");
        assert!(text.contains("vejas_flow_panics_total{unit=\"flow:t\"} 0"), "a flow shows its panics, none");
        inc_flow_panic("flow:panics_t");
        inc_flow_panic("flow:panics_t");
        assert!(render(&[]).contains("vejas_flow_panics_total{unit=\"flow:panics_t\"} 2"));
        assert!(text.contains("vejas_breaker_trips_total{unit=\"flow:t\"} 0"), "a flow shows its trips, none");
        inc_breaker_trip("flow:trips_t");
        assert!(render(&[]).contains("vejas_breaker_trips_total{unit=\"flow:trips_t\"} 1"));
        // a unit stopped after letters in a row holds with no service
        set_held("detect:held_t", "", true);
        assert!(render(&[]).contains("vejas_flow_held{unit=\"detect:held_t\",service=\"\"} 1"));
        set_held("detect:held_t", "", false);
        assert!(render(&[]).contains("vejas_flow_held{unit=\"detect:held_t\",service=\"\"} 0"));
        assert!(text.contains("vejas_up 1"));
        assert!(text.contains("vejas_events_processed_total{unit=\"flow:t\",result=\"ok\"} 1"));
        assert!(text.contains("vejas_events_processed_total{unit=\"flow:t\",result=\"error\"} 1"));
        assert!(text.contains("vejas_emits_published_total{unit=\"flow:t\"} 2"));
        assert!(text.contains("vejas_dead_letters_total{unit=\"flow:t\"} 1"));
        assert!(text.contains("vejas_http_rejected_total{unit=\"flow:t\"} 1"));
        assert!(text.contains("# TYPE vejas_http_requests_failed_total counter"), "{text}");
        let failed = |text: &str| -> u64 {
            let line = text.lines().find(|l| l.starts_with("vejas_http_requests_failed_total ")).unwrap();
            line.rsplit(' ').next().unwrap().parse().unwrap()
        };
        let before = failed(&render(&[]));
        inc_http_failed();
        assert_eq!(failed(&render(&[])), before + 1);
        assert!(text.contains("vejas_event_duration_seconds_count{unit=\"flow:t\"} 2"));
        assert!(text.contains("le=\"+Inf\"} 2"));
        assert!(text.contains("vejas_flow_restarts{unit=\"flow:t\"} 1"));
        // A reason the counter does not know is not counted, not a panic.
        inc_signature_failure("connector:hook", "mismatch");
        inc_signature_failure("connector:hook", "mismatch");
        inc_signature_failure("connector:hook", "stale");
        inc_signature_failure("connector:hook", "bogus");
        let text = render(&[]);
        assert!(text.contains("vejas_signature_failures_total{unit=\"connector:hook\",reason=\"mismatch\"} 2"));
        assert!(text.contains("vejas_signature_failures_total{unit=\"connector:hook\",reason=\"stale\"} 1"));
        assert!(!text.contains("reason=\"missing\""), "a reason never seen is not rendered");
        assert!(!text.contains("bogus"));
        // Cumulative buckets must be monotone and top out at count (2), never
        // exceed it — guards the double-accumulation bug. 0.003 lands in ≤0.005,
        // 0.02 in ≤0.025: nothing ≤0.001, one ≤0.005, both ≤0.025.
        assert!(text.contains("le=\"0.001\"} 0"));
        assert!(text.contains("le=\"0.005\"} 1"));
        assert!(text.contains("le=\"0.025\"} 2"));
        assert!(text.contains("le=\"5\"} 2"));
    }

    #[test]
    fn otlp_payload_is_valid_otlp_json() {
        let incoming = crate::trace::Context::parse(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            None,
        );
        let hop = crate::trace::Hop::begin(incoming);
        let failed = Span::hop(&hop, Kind::Consumer, "flow:x", 1)
            .messaging("process", "vx.a.b")
            .attr("vejas.emits", 3u64)
            .failed("boom");
        let child = hop.child();
        let ok = Span::hop(&child, Kind::Internal, "invoke p:s", 2);
        let resource = vec![("service.name".to_string(), "vejas".to_string())];
        let body = otlp_payload(&resource, &[failed, ok], &crate::record::Exported::default());
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let spans = &v["resourceSpans"][0]["scopeSpans"][0]["spans"];
        let (first, second) = (&spans[0], &spans[1]);
        assert_eq!(first["name"], "flow:x");
        assert_eq!(first["kind"], 5);
        assert_eq!(first["status"]["code"], 2);
        assert_eq!(first["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(first["parentSpanId"], "00f067aa0ba902b7");
        assert_eq!(first["spanId"].as_str().unwrap().len(), 16);
        let attr = |span: &serde_json::Value, key: &str| {
            span["attributes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["key"] == key)
                .map(|a| a["value"].clone())
        };
        assert_eq!(attr(first, "messaging.destination.name").unwrap()["stringValue"], "vx.a.b");
        assert_eq!(attr(first, "vejas.emits").unwrap()["intValue"], "3");
        assert_eq!(attr(first, "error.message").unwrap()["stringValue"], "boom");
        // The child hangs under the hop, in the same trace; a success leaves
        // the status unset.
        assert_eq!(second["traceId"], first["traceId"]);
        assert_eq!(second["parentSpanId"], first["spanId"]);
        assert!(second.get("status").is_none());
        assert_eq!(v["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"], "vejas");
    }

    #[test]
    fn the_payload_stays_json_whatever_the_strings_hold() {
        let hop = crate::trace::Hop::begin(None);
        let nasty = "a \"quoted\" \\ back\nline\ttab\u{1}ctl é ✓";
        let span = Span::hop(&hop, Kind::Client, nasty, 5)
            .attr("vejas.note", nasty)
            .attr("vejas.ok", true)
            .attr("vejas.n", -3i64)
            .failed(nasty);
        let body = otlp_payload(&[("service.name".into(), nasty.into())], &[span], &crate::record::Exported::default());
        let v: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
        let s = &v["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(s["name"], nasty);
        assert_eq!(s["status"]["message"], nasty);
        assert!(s.get("parentSpanId").is_none(), "a root has no parent");
        let attrs = s["attributes"].as_array().unwrap();
        let value = |k: &str| attrs.iter().find(|a| a["key"] == k).unwrap()["value"].clone();
        assert_eq!(value("vejas.note")["stringValue"], nasty);
        assert_eq!(value("vejas.ok")["boolValue"], true);
        assert_eq!(value("vejas.n")["intValue"], "-3");
        assert_eq!(value("error.type")["stringValue"], "_OTHER");
        assert_eq!(v["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"], nasty);
        // An empty batch is still a valid request body.
        let empty: serde_json::Value =
            serde_json::from_str(&otlp_payload(&[], &[], &crate::record::Exported::default())).unwrap();
        assert_eq!(empty["resourceSpans"][0]["scopeSpans"][0]["spans"], serde_json::json!([]));
    }

    #[test]
    fn neither_a_bad_header_nor_a_credential_in_a_url_reaches_the_log() {
        let config = export_config(|k: &str| match k {
            "OTEL_EXPORTER_OTLP_ENDPOINT" => Some("http://c:4318".into()),
            // a colon where `=` belongs, a control byte, then a good one
            "OTEL_EXPORTER_OTLP_HEADERS" => {
                Some("Authorization: Basic dXNlcjpwYXNzd29yZA==,x-bad=a%0Ab,api-key=s%3Dcret".into())
            }
            _ => None,
        })
        .unwrap();
        assert_eq!(config.headers, vec![("api-key".to_string(), "s=cret".to_string())]);
        assert_eq!(shown("https://user:tok@collector:4318/v1/traces?key=abc"), "https://collector:4318/v1/traces");
        assert_eq!(shown("http://c:4318/v1/traces"), "http://c:4318/v1/traces");
        assert_eq!(shown("c:4318"), "c:4318");
    }

    #[test]
    fn a_collector_that_redirects_gets_no_header_elsewhere_and_no_span_counted() {
        use std::io::{Read as _, Write as _};
        let far = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        far.set_nonblocking(true).unwrap();
        let collector = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (to, at) = (far.local_addr().unwrap().port(), collector.local_addr().unwrap().port());
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = collector.accept() else { return };
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let head = format!("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{to}/v1/traces\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(head.as_bytes());
        });
        let endpoint = format!("http://127.0.0.1:{at}");
        let config = export_config(|k| match k {
            "OTEL_EXPORTER_OTLP_ENDPOINT" => Some(endpoint.clone()),
            "OTEL_EXPORTER_OTLP_HEADERS" => Some("x-api-key=OTLP-K3Y".into()),
            _ => None,
        })
        .unwrap();
        let error = export(&export_agent(&config), &config, "{}").unwrap_err();
        assert!(error.starts_with("HTTP 302 from 127.0.0.1:"), "{error}");
        assert!(error.contains("a redirect, not followed, since the headers would go along"), "{error}");
        assert!(far.accept().is_err(), "the far host was called");
    }

    #[test]
    fn a_batch_leaves_masked_by_the_values_handed_out_before_it() {
        use std::io::{Read as _, Write as _};
        let value = "Ko47-late-export-0047";
        // the exporter's masks are made at its start, before any value
        let mut masks = crate::record::Exported::default();
        crate::secrets::hand_out(value);
        let collector = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = collector.local_addr().unwrap().port();
        let received = std::thread::spawn(move || {
            let (mut stream, _) = collector.accept().unwrap();
            let (mut request, mut buf) = (Vec::new(), [0u8; 4096]);
            // the head, then the body its length gives
            loop {
                let n = stream.read(&mut buf).unwrap();
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request).into_owned();
                let whole = text.find("\r\n\r\n").is_some_and(|end| {
                    let length = text[..end]
                        .lines()
                        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap_or(0)))
                        .unwrap_or(0);
                    request.len() >= end + 4 + length
                });
                if whole || n == 0 {
                    break;
                }
            }
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
            String::from_utf8_lossy(&request).into_owned()
        });
        let endpoint = format!("http://127.0.0.1:{at}");
        let config = export_config(|k| (k == "OTEL_EXPORTER_OTLP_ENDPOINT").then(|| endpoint.clone())).unwrap();
        let hop = crate::trace::Hop::begin(None);
        let mut batch = vec![Span::hop(&hop, Kind::Consumer, "flow:x", 1).failed(format!("cannot read {value}"))];
        ship(&export_agent(&config), &config, &mut batch, &mut None, &mut masks);
        let request = received.join().unwrap();
        assert!(request.contains("cannot read <secret>") && !request.contains("Ko47"), "{request}");
    }

    #[test]
    fn the_exporter_reads_the_otel_variables() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
        };
        assert!(export_config(env(&[])).is_none(), "no endpoint, no exporter");
        let generic = export_config(env(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318/")])).unwrap();
        assert_eq!(generic.url, "http://c:4318/v1/traces");
        assert_eq!(generic.timeout, Duration::from_secs(10));
        assert_eq!((generic.delay, generic.batch, generic.queue), (Duration::from_secs(1), 512, 4096));
        let tuned = export_config(env(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318"),
            ("OTEL_BSP_SCHEDULE_DELAY", "200"),
            ("OTEL_BSP_MAX_QUEUE_SIZE", "100"),
            ("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "1000"),
        ]))
        .unwrap();
        assert_eq!(tuned.delay, Duration::from_millis(200));
        assert_eq!((tuned.batch, tuned.queue), (100, 100), "a batch never exceeds the queue");
        let specific = export_config(env(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318"),
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://t.example/otlp/traces"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "x-generic=no"),
            ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "authorization=Basic%20abc%3D,x-team = ops ,broken"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500"),
            ("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-resource,deployment.environment=prod"),
            ("OTEL_SERVICE_NAME", "cell-a"),
        ]))
        .unwrap();
        assert_eq!(specific.url, "https://t.example/otlp/traces", "the traces endpoint is used as given");
        assert_eq!(
            specific.headers,
            vec![("authorization".to_string(), "Basic abc=".to_string()), ("x-team".to_string(), "ops".to_string())]
        );
        assert_eq!(specific.timeout, Duration::from_millis(2500));
        assert_eq!(specific.resource[0], ("service.name".to_string(), "cell-a".to_string()));
        assert_eq!(specific.resource[1].0, "service.version");
        assert!(specific.resource.contains(&("deployment.environment".to_string(), "prod".to_string())));
        assert_eq!(specific.resource.iter().filter(|(k, _)| k == "service.name").count(), 1);
        assert_eq!(rejected_spans(r#"{"partialSuccess":{"rejectedSpans":"3"}}"#), 3);
        assert_eq!(rejected_spans(r#"{"partialSuccess":{}}"#), 0);
        assert_eq!(rejected_spans(""), 0);
        assert_eq!(percent_decode("a%2Cb%zz%4"), "a,b%zz%4");
        assert_eq!(percent_decoded("caf%C3%A9%20%2525").as_deref(), Some("café %25"));
        for unread in ["a%", "a%4", "%zz", "%E9"] {
            assert_eq!(percent_decoded(unread), None, "{unread}");
        }
    }

    #[test]
    fn spans_are_neither_built_nor_counted_without_an_exporter() {
        // No endpoint in the test environment: span() is a no-op.
        assert!(!tracing());
        span(Span::hop(&crate::trace::Hop::begin(None), Kind::Producer, "connector:t", 0));
        let text = render(&[]);
        assert!(text.contains("vejas_spans_dropped_total{reason=\"queue_full\"} 0"));
        assert!(text.contains("vejas_spans_dropped_total{reason=\"export_failed\"} 0"));
    }
}
