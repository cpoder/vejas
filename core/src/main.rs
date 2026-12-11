// Vejas runtime — all Rust, no Python.
//
// Executes VejasScript flows natively, runs the bundled connectors as threads,
// and serves the panel. Layout (hot-addable packages):
//
//   flows/*.vjs                  the "default" package
//   services/*.vjs               composable services (invoke name(...))
//   packages/<pkg>/flows|services
//   packages/<pkg>/package.vjs   literal manifest: ENABLED, EXPORTS = [...]
//
// A flow is a NATS pull-consumer thread + the in-process interpreter. The
// bundled connectors (http-in, slack-out) are Rust threads. External
// connectors in any language remain possible over the bus (docs/SUBJECTS.md).
//
// HTTP surface (one request = one thread; /flows/new can take minutes):
//   GET  /            panel        GET /healthz        GET /topology
//   GET  /metrics     Prometheus exposition (OTLP traces: OTEL_EXPORTER_OTLP_ENDPOINT)
//   GET  /graph       pipeline     GET /surface        business surface
//   GET  /events?flow=             last processed events (in-memory ring)
//   GET  /preview?file=            fixture -> sample run
//   GET  /file?path=               read a script        POST /file/set
//   GET  /fixture?file=            read a fixture       POST /fixture/set
//   POST /surface/set              rewrite one literal in place
//   POST /flows/new                agent CLI writes a VejasScript flow
//   POST /reload                   rescan; restart changed files (mtime)

mod budget;
mod cluster;
mod connectors;
mod control;
mod memory;
mod metrics;
mod mqtt;
mod proposals;
mod public;
mod record;
mod review;
mod secrets;
mod signature;
mod versions;
mod vjs;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs, thread};

use serde_json::{json, Value};

// The bus, the trace context and what a unit shares with every connector
// come from the connector crate (ADR-0038).
use vejas_connector::{bus, lease, trace, MAX_DELIVERIES, RUNNING};
use secrets::header_carries_credential;

#[derive(Clone, PartialEq)]
enum Kind {
    Flow,
    Connector,
    /// A pattern-detection unit (ADR-0031): a VPL program under `detects/`,
    /// run by the embedded Varpulis engine.
    Detect,
}

#[derive(Clone)]
struct Spec {
    name: String,
    path: PathBuf,
    pkg: String,
    kind: Kind,
    mtime: u64,
}

struct ProcState {
    status: String,
    restarts: u64,
    started_at: Option<u64>,
    last_error: Option<String>,
    /// While the flow holds its message because a system is down (ADR-0040):
    /// the service, since when, the last error, the probes, the next one.
    hold: Option<Value>,
    /// The consumer a detect unit reads now: under a lease, its holding's
    /// (`detect-seq-41-9f3a2c1b0e7d6a54`), which a new holder makes again
    /// under another name. None while it stands by, and for a unit that
    /// reads none.
    consumer: Option<String>,
    /// Since when the unit waits for the run it replaces to end, before it
    /// takes anything ([`after_the_runs_it_replaces`]).
    waiting: Option<u64>,
}

struct Handle {
    spec: Spec,
    state: Mutex<ProcState>,
    stop: AtomicBool,
    /// A person asked to release the held message, or to probe now
    /// (ADR-0040, point 5). The flow's loop takes them.
    release: Ask,
    probe_now: Ask,
    /// The holds this flow went into: each has its number, its generation.
    holds: AtomicU64,
    /// Whether its supervisor has exited: a unit that starts on the durable
    /// consumer this one reads waits on it once it is stopped
    /// ([`after_the_runs_it_replaces`]).
    exited: Exited,
}

/// Whether a unit's supervisor has exited. A unit refused at load has none,
/// and counts as exited from the start.
#[derive(Default)]
struct Exited {
    yes: Mutex<bool>,
    told: std::sync::Condvar,
}

impl Exited {
    /// A unit with no supervisor.
    fn already() -> Exited {
        Exited { yes: Mutex::new(true), told: std::sync::Condvar::new() }
    }

    fn now(&self) {
        *self.yes.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.told.notify_all();
    }

    /// Wait until the supervisor has exited, `most` at most: whether it has.
    fn within(&self, most: Duration) -> bool {
        let deadline = Instant::now() + most;
        let mut yes = self.yes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*yes {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            yes = self.told.wait_timeout(yes, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner).0;
        }
        true
    }
}

/// The supervisors that have not exited, by the durable consumer their unit
/// reads ([`reads`]). A unit that starts takes nothing until those of them
/// that were stopped before it have exited: one supervisor reads a durable
/// consumer at a time.
static SUPERVISORS: Mutex<BTreeMap<String, Vec<Arc<Handle>>>> = Mutex::new(BTreeMap::new());

fn supervisors() -> std::sync::MutexGuard<'static, BTreeMap<String, Vec<Arc<Handle>>>> {
    SUPERVISORS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The durable consumer a unit reads, which its name gives: a flow's and a
/// detect unit's as [`supervise_vjs`] and [`supervise_detect`] name it, a
/// connector's as a sink names it (`vejas_connector::sink`). A unit that
/// reads none is known by it all the same: its supervisors run one at a
/// time, as a reader's do.
fn reads(spec: &Spec) -> String {
    match spec.kind {
        Kind::Flow | Kind::Detect => spec.name.replace([':', '.'], "_"),
        Kind::Connector => spec.name.replace([':', '.', '-'], "_"),
    }
}

/// Marks a supervisor exited as it drops, on every way out of the
/// supervisor's thread, and takes it out of [`SUPERVISORS`].
struct Exits(Arc<Handle>);

impl Drop for Exits {
    fn drop(&mut self) {
        let mut all = supervisors();
        let durable = reads(&self.0.spec);
        if let Some(on) = all.get_mut(&durable) {
            on.retain(|other| !Arc::ptr_eq(other, &self.0));
            if on.is_empty() {
                all.remove(&durable);
            }
        }
        drop(all);
        self.0.exited.now();
    }
}

/// A person's act on a held message (ADR-0040, point 5). What is asked is one
/// word: the generation of the hold it targets, then a number of the act's
/// own. Only that hold takes it, and the act that asked is confirmed only by
/// the hold taking that very word: a hold that ended, a new one, or a second
/// act asked at the same time confirm nothing.
#[derive(Default)]
struct Ask {
    asked: AtomicU64,
    taken: AtomicU64,
}

/// The acts asked of held flows, numbered.
static ACTS: AtomicU64 = AtomicU64::new(0);

impl Ask {
    /// The hold of generation `generation` takes what was asked of it.
    fn take(&self, generation: u64) -> bool {
        let asked = self.asked.load(Ordering::SeqCst);
        if asked == 0 || asked >> 32 != generation {
            return false;
        }
        if self.asked.compare_exchange(asked, 0, Ordering::SeqCst, Ordering::SeqCst).is_err() {
            return false;
        }
        self.taken.store(asked, Ordering::SeqCst);
        true
    }
}

type Registry = Arc<Mutex<HashMap<String, Arc<Handle>>>>;

// ───────────────────────── event trace ─────────────────────────
//
// The last events each flow processed, in memory (ring of 50 per flow) — the
// minimal honest answer to "what just went through, and did it work?". Served
// by GET /events, the vejas_events MCP tool, and the panel's live strip.

static TRACES: OnceLock<Mutex<HashMap<String, VecDeque<Value>>>> = OnceLock::new();
static TRACE_SEQ: AtomicU64 = AtomicU64::new(0);


/// Secret references the operator asked to rotate (`rotate_requested` over
/// the control channel, CONTROL.md). A flag, nothing more: the value is typed
/// locally, and setting the secret clears it.
static ROTATIONS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

pub fn flag_rotation(reference: &str) {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .insert(reference.to_string());
}

fn rotation_flagged(reference: &str) -> bool {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .contains(reference)
}

fn clear_rotation(reference: &str) {
    ROTATIONS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap()
        .remove(reference);
}

#[allow(clippy::too_many_arguments)]
pub fn record_trace(
    flow: &str,
    subject: &str,
    ok: bool,
    error: Option<String>,
    emits: Vec<String>,
    preview: String,
    event: Option<Value>,
    trace: Option<&trace::Hop>,
    delivery: Option<bus::Delivery>,
) {
    record_trace_full(flow, subject, ok, error, emits, preview, event, None, trace, delivery)
}

/// Full form: `response` carries a sink's response-body summary (what the
/// downstream API answered — rejected facts, scoring skips…), so mapping
/// problems are visible in the panel instead of dying in an acked 2xx.
#[allow(clippy::too_many_arguments)]
pub fn record_trace_full(
    unit: &str,
    subject: &str,
    ok: bool,
    error: Option<String>,
    emits: Vec<String>,
    preview: String,
    event: Option<Value>,
    response: Option<String>,
    trace: Option<&trace::Hop>,
    delivery: Option<bus::Delivery>,
) {
    // The trace this hop belongs to (ADR-0034): what an operator copies into
    // the tracing backend to see the whole path of this event.
    let (trace_id, span_id) = match trace {
        Some(hop) => (Some(hop.trace_hex()), Some(format!("{:016x}", hop.span_id))),
        None => (None, None),
    };
    let seq = TRACE_SEQ.fetch_add(1, Ordering::SeqCst);
    let mut map = TRACES.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let ring = map.entry(unit.to_string()).or_default();
    ring.push_back(json!({
        "seq": seq, "ts": now_secs(), "flow": unit, "subject": subject,
        "ok": ok, "error": error, "emits": emits, "preview": preview,
        "response": response, "trace_id": trace_id, "span_id": span_id,
        // the JetStream message the hop consumed and which delivery of it this
        // was: a retry shares the message, another message of the trace does not
        "stream_seq": delivery.as_ref().map(|d| d.stream_seq),
        "attempt": delivery.as_ref().map(|d| d.delivered),
        // a dead letter's replay: the message that died, the same event
        "replay_of": delivery.as_ref().and_then(|d| d.replay_of),
        // the full event, kept for shadow-replay; stripped from /events output
        "event": event,
    }));
    while ring.len() > 50 {
        ring.pop_front();
    }
}

/// Newest-first flat list of trace entries, optionally for one flow, capped.
/// The stored full event stays internal (replay fuel), only the preview goes out.
fn events_json(flow: Option<&str>) -> String {
    events_out(flow, false)
}

/// One unit's events, each with the other hops of its path (the entries that
/// share its trace id), for a page that follows events end to end. A unit that
/// sends often (a timer) never pushes a quiet flow's events out of it, as it
/// does out of the newest hundred of all units.
fn events_with_paths_json(unit: &str) -> String {
    events_out(Some(unit), true)
}

/// The other hops `/events?paths=1` gives with a unit's events, the newest.
const PATH_HOPS_MAX: usize = 200;

/// What a page or an agent is shown of the bus (ADR-0017), masked as the
/// trace record masks it: credential-named keys and pairs, and the values the
/// secret stores handed out. Only the fields that carry what went through the
/// bus, by their names in the runtime's answers; units, sequences, times and
/// trace ids stay as they are, since pages find events and letters by them.
/// A dead letter's `carried` envelope is masked as the record masks one: a
/// header whose name reads as a credential's too (ADR-0039), and a public
/// page is shown none of its headers.
fn as_shown(v: Value) -> Value {
    as_shown_with(v, &record::shown())
}

/// `v` as `as_shown` shows it, with the masks `scrub` holds.
fn as_shown_with(mut v: Value, scrub: &record::Shown) -> Value {
    fn walk(v: &mut Value, scrub: &record::Shown) {
        match v {
            Value::Object(o) => {
                // a dead letter whose payload was cut to fit it
                let cut = o.get("cut") == Some(&Value::Bool(true));
                for (k, x) in o.iter_mut() {
                    match (k.as_str(), &mut *x) {
                        // the start of a longer text: a hop's payload, a sink's answer
                        ("preview" | "response", Value::String(s)) => *s = scrub.text(s, true),
                        // what failed, which may quote the start of an answer;
                        // the call a shown run could not make, with its arguments
                        ("error" | "last_error" | "detail" | "not_recorded", Value::String(s)) => *s = scrub.error(s),
                        // where it went: a subject can carry a value of the event
                        ("subject" | "original_subject", Value::String(s)) => *s = scrub.text(s, false),
                        // what went through: a dead letter's payload, as the
                        // record keeps a payload; an emitted event's, whole
                        ("payload", Value::String(s)) => *s = scrub.payload(s, cut),
                        // given whole, so that it is not held twice
                        ("payload" | "event", x) => {
                            let shown = scrub.json_owned(x.take());
                            *x = shown;
                        }
                        // what a dead letter kept beside its payload, and the
                        // options of a shown run's emit (ADR-0042): masked as the
                        // record masks an envelope, and on a public page
                        // without their headers (ADR-0041)
                        ("carried" | "options", x) if x.is_object() => {
                            let shown = scrub.carried(x, public::on());
                            *x = shown;
                        }
                        // what a hop or a run emitted, one by one: one event
                        // too deep to read stays an event among the others
                        ("emits", Value::Array(emits)) => {
                            for e in emits {
                                match e {
                                    Value::String(subject) => *subject = scrub.text(subject, false),
                                    e => walk(e, scrub),
                                }
                            }
                        }
                        (_, x) => walk(x, scrub),
                    }
                }
            }
            Value::Array(a) => a.iter_mut().for_each(|x| walk(x, scrub)),
            _ => {}
        }
    }
    walk(&mut v, scrub);
    v
}

/// Proposals as pages and agents are shown them: the change as it was
/// proposed, since it goes into the repository as it is and an agent may
/// revise it; the evidence, events of the bus, masked (ADR-0034).
fn proposals_shown(list: Vec<Value>) -> Vec<Value> {
    let scrub = record::shown();
    list.into_iter().map(|p| proposal_shown(p, &scrub)).collect()
}

/// One proposal, or a decision's answer that holds it under `proposal`.
fn proposal_shown(mut p: Value, scrub: &record::Shown) -> Value {
    if let Some(inner) = p.get_mut("proposal") {
        let shown = proposal_shown(inner.take(), scrub);
        *inner = shown;
    }
    // a record of a later release's kind: the fields every kind has, as this
    // release cannot tell what in the rest is masked (ADR-0045 point 8)
    if p["kind"].as_str().is_some_and(|kind| !proposals::known(kind)) {
        return proposals::common(p);
    }
    if let Some(evidence) = p.get_mut("evidence") {
        let shown = scrub.json(evidence);
        *evidence = shown;
    }
    p
}

/// What a shadow run reads of a real event (time travel, the canary, a
/// replay, a golden case), and the fields it reads that it does not see
/// (ADR-0034). A candidate is any code, and a replay's literal can name the
/// field a flow reads (`event[FIELD]`), so a credential must not enter the
/// run: `{pw: event.password}` would carry it out under a name no mask reads.
/// As with `secret()`, its value never enters. Flags and nulls do
/// (`record::Shown::shadow_input`), and so does a number neither named as a
/// credential nor holding a value handed out. A branch on a masked field may
/// go another way than live, and the answer names that field. `reads` are what the run's code reads of the
/// event (`vjs::event_reads`): a field it does not read changes nothing, and
/// is not named.
fn shadow_input(event: &Value, scrub: &record::Shown, reads: &[String]) -> (Value, Vec<String>) {
    let (read, mut hidden) = scrub.shadow_input(event);
    if !reads.iter().any(|r| r == "event") {
        hidden.retain(|path| path == "event" || reads.iter().any(|r| path.split(['.', '[']).next() == Some(r.as_str())));
    }
    hidden.truncate(HIDDEN_MAX);
    (read, hidden)
}

/// The envelope a shadow run reads (ADR-0042, point 5), masked as the record
/// masks one: a header whose name reads as a credential's (ADR-0039), a key
/// named as one or a value handed out (ADR-0017), does not enter the run.
/// What is hidden is named under `envelope`.
fn shadow_envelope(envelope: &Value, scrub: &record::Shown, hidden: &mut Vec<String>) -> Value {
    let by_name = record::headers_masked(envelope.clone());
    if let (Some(given), Some(masked)) = (envelope["headers"].as_object(), by_name["headers"].as_object()) {
        for (name, value) in given {
            if masked.get(name) != Some(value) && hidden.len() < HIDDEN_MAX {
                hidden.push(format!("envelope.headers.{name}"));
            }
        }
    }
    let (read, masked) = scrub.shadow_input(&by_name);
    for path in masked {
        if hidden.len() < HIDDEN_MAX {
            hidden.push(match path.as_str() {
                "event" => "envelope".to_string(),
                _ => format!("envelope.{path}"),
            });
        }
    }
    read
}

/// The most fields a shadow run's result names as hidden.
const HIDDEN_MAX: usize = 20;

/// A shadow run's result, naming the fields it read hidden, when there are.
fn with_hidden(mut result: Value, hidden: Vec<String>) -> Value {
    if !hidden.is_empty() {
        result["hidden"] = json!(hidden);
    }
    result
}

/// A doc of `fields`, each value moved in: `json!` copies a value it is
/// given by name.
fn doc<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

/// What two shown runs gave for one event, `head` naming the event: the
/// emits of each are moved in, since they hold what their run held.
fn run_result(head: Value, before: Value, after: Value, changed: bool, hidden: Vec<String>) -> Value {
    let mut result = head;
    if let Value::Object(fields) = &mut result {
        fields.insert("before".into(), before);
        fields.insert("after".into(), after);
        fields.insert("changed".into(), Value::Bool(changed));
    }
    with_hidden(result, hidden)
}

/// A result of a shown run (a replay, time travel, a canary) as it is kept
/// until it is shown: its JSON text, masked as pages and agents are shown
/// what went through the bus (`as_shown`), which values handed out the
/// masks knew then, and its brief, what names it and whether it changed,
/// which stands in for it when it is cut or withheld. A text holds the
/// bytes it shows, where a value can take 16 times its JSON, and it is
/// shared: a status read takes it out of the canaries' lock as it is.
#[derive(Clone)]
struct ShownResult {
    text: Arc<str>,
    masks: Option<u64>,
    brief: Value,
}

/// Why a result kept is shown by its brief: what the masks learned since
/// it was kept could not be looked for in it.
const WITHHELD: &str = "the masks learned of a value handed out since this result was kept, and its text could \
     not be read again to mask it: what names it and whether it changed are kept";

impl ShownResult {
    /// `result` masked and written: the value goes once it is written.
    fn of(result: Value, scrub: &record::Shown, brief: Value) -> ShownResult {
        let shown = as_shown_with(result, scrub);
        ShownResult { text: shown.to_string().into(), masks: scrub.generation(), brief }
    }

    /// Its brief in its place, with why, masked as the masks stand.
    fn briefly(brief: Value, why: (&str, String), scrub: &record::Shown) -> ShownResult {
        let mut shown = brief.clone();
        shown[why.0] = json!(why.1);
        ShownResult::of(shown, scrub, brief)
    }

    /// The bytes of its text.
    fn len(&self) -> usize {
        self.text.len()
    }

    /// The result as the masks stand, when they learned of a value handed
    /// out since it was masked: None when it is masked as they stand. A
    /// text that may hold none of their values (`Shown::may_hold`) stays as
    /// it is; any other is read back and masked again, alone, for the
    /// values (`Shown::again`), and one that cannot be read back is
    /// withheld: its brief stands in for it, and it never keeps the masks
    /// it had.
    fn again(&self, scrub: &record::Shown) -> Option<ShownResult> {
        if self.masks == scrub.generation() {
            return None;
        }
        if !scrub.may_hold(&self.text) {
            return Some(ShownResult { text: Arc::clone(&self.text), masks: scrub.generation(), brief: self.brief.clone() });
        }
        #[cfg(test)]
        MASKING.with(|seen| seen.borrow().as_ref().map(|seen| seen()));
        Some(match serde_json::from_str::<Value>(&self.text) {
            Ok(result) => ShownResult::of(result, &scrub.again(), self.brief.clone()),
            Err(_) => ShownResult::briefly(self.brief.clone(), ("withheld", WITHHELD.into()), scrub),
        })
    }
}

#[cfg(test)]
thread_local! {
    /// Called as a result is masked again: the tests see under which lock.
    static MASKING: std::cell::RefCell<Option<Box<dyn Fn()>>> = const { std::cell::RefCell::new(None) };
}

/// An answer that lists the results of shown runs, as JSON text: its other
/// fields masked as `as_shown` masks them, and its results under `results`,
/// written from their texts where that key goes among the others, as
/// serde_json writes a doc. A result that would take them past `bytes` is
/// shown by its brief, as `shown_within` shows one: a result masked again
/// may have grown.
fn answer_of(head: Value, results: &[ShownResult], scrub: &record::Shown, bytes: usize) -> String {
    let head = match as_shown_with(head, scrub) {
        Value::Object(fields) => fields,
        _ => serde_json::Map::new(),
    };
    fn written<T: serde::Serialize + ?Sized>(v: &T) -> String {
        serde_json::to_string(v).expect("a key or a value is written as JSON")
    }
    let mut left = bytes;
    let mut list = String::from("[");
    for (i, result) in results.iter().enumerate() {
        if i > 0 {
            list.push(',');
        }
        if result.len() <= left {
            left -= result.len();
            list.push_str(&result.text);
        } else {
            list.push_str(&ShownResult::briefly(result.brief.clone(), cut_note(), scrub).text);
        }
    }
    list.push(']');
    let mut fields: Vec<(String, String)> = head.iter().map(|(key, value)| (written(key), written(value))).collect();
    let at = head.keys().position(|key| key.as_str() > "results").unwrap_or(fields.len());
    fields.insert(at, (written("results"), list));
    let mut out = String::with_capacity(fields.iter().map(|(k, v)| k.len() + v.len() + 2).sum::<usize>() + 2);
    out.push('{');
    for (i, (key, value)) in fields.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(key);
        out.push(':');
        out.push_str(value);
    }
    out.push('}');
    out
}

/// The answer of a call that ran `results`, as the masks stand when it is
/// written: a result masked before they learned of a value is masked
/// again (`ShownResult::again`), and the answer measured again.
fn answer_with(head: Value, results: Vec<ShownResult>) -> String {
    let scrub = record::shown();
    let results: Vec<ShownResult> = results.into_iter().map(|r| r.again(&scrub).unwrap_or(r)).collect();
    answer_of(head, &results, &scrub, budget::SHOWN)
}

fn events_out(flow: Option<&str>, paths: bool) -> String {
    let newest_first = |hops: &mut Vec<&Value>| {
        hops.sort_unstable_by_key(|e| std::cmp::Reverse(e["seq"].as_u64().unwrap_or(0)))
    };
    // Every message's hop waits on this lock: under it, only the choice, a copy
    // of what goes out and its preview (bounded); the serialising after.
    let events: Vec<Value> = {
        let map = TRACES.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut picked: Vec<&Value> = match flow {
            Some(f) => {
                // the unit's own ring (50) whole; the other hops capped, so a
                // busy path never pushes the unit's oldest events out
                let mut own: Vec<&Value> = map.get(f).map(|ring| ring.iter().collect()).unwrap_or_default();
                if paths {
                    let traces: HashSet<&str> = own.iter().filter_map(|e| e["trace_id"].as_str()).collect();
                    let mut others: Vec<&Value> = map
                        .iter()
                        .filter(|(name, _)| name.as_str() != f)
                        .flat_map(|(_, ring)| ring.iter())
                        .filter(|e| e["trace_id"].as_str().is_some_and(|t| traces.contains(t)))
                        .collect();
                    newest_first(&mut others);
                    others.truncate(PATH_HOPS_MAX);
                    own.extend(others);
                }
                own
            }
            None => map.values().flat_map(|ring| ring.iter()).collect(),
        };
        newest_first(&mut picked);
        if flow.is_none() {
            picked.truncate(100);
        }
        picked
            .into_iter()
            .map(|e| {
                let mut out = serde_json::Map::new();
                if let Some(o) = e.as_object() {
                    // the stored event stays in (replay fuel); a copy of the rest
                    for (k, v) in o.iter().filter(|(k, _)| k.as_str() != "event") {
                        out.insert(k.clone(), v.clone());
                    }
                    // Hot loops store the event and no preview (one JSON walk
                    // less per message); derive it here, on read.
                    if out.get("preview").and_then(Value::as_str).is_none_or(str::is_empty) {
                        let pv = o.get("event").map(preview_of).unwrap_or_default();
                        out.insert("preview".into(), Value::String(pv));
                    }
                }
                Value::Object(out)
            })
            .collect()
    };
    as_shown(json!({ "events": events })).to_string()
}

/// A unit's file as traces and the panel name it: relative to the project
/// root when it is under it.
fn relative_to(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).display().to_string()
}

/// The supervised process name of a flow file (how the trace ring is keyed).
fn flow_proc_name(path: &Path) -> String {
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let pkg = pkg_of_path(path);
    if pkg == "default" {
        format!("flow:{stem}")
    } else {
        format!("flow:{pkg}:{stem}")
    }
}

/// Shadow-replay (ADR-0005): apply a literal change IN MEMORY, rerun the
/// flow's last real events against the current and the patched script, and
/// return the before/after emit diff. Nothing is written, nothing touches the
/// bus — emits are collected, not published. Approval = the ordinary
/// `set_literal` write afterwards.
fn replay_literal(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    value: &Value,
    n: usize,
) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let patched = vjs::set_literal(&src, name, key, value)?;
    code_within("the patched flow", &patched)?;
    let before = vjs::parse(&src)?;
    let after = vjs::parse(&patched)?;
    let proc = flow_proc_name(&path);
    // Shadow-replay fuel (ADR-0018): prefer REAL persisted traffic hydrated from
    // JetStream (read-only, the bus untouched) so replay reflects history that
    // survived restarts and reaches past the 50-entry ring. Fall back to the
    // in-memory trace ring when there is no bus source (api/tool flow), the
    // stream is empty, or NATS is unreachable — always with a `source` tag so the
    // operator knows what the diff was computed against.
    let (events, replay_source): (Vec<Value>, &str) = {
        let hydrated = before.source.as_deref().and_then(|subject| {
            let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
            let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
            let js = bus::connect(&url).ok()?.jetstream();
            connectors::hydrate_recent_with(&js, &stream, subject, n, |data, envelope| {
                let message = Message::of(data);
                message.runs_in(&before).then(|| match message {
                    Message::Json(event) | Message::Unreadable(event) => (event, envelope.clone()),
                })
            })
            .ok()
        });
        match hydrated {
            Some(rows) if !rows.is_empty() => (
                rows.into_iter()
                    .map(|(seq, subject, (event, envelope))| {
                        json!({
                            "ts": Value::Null,
                            "seq": seq,
                            "envelope": envelope.to_value(&subject),
                            "subject": subject,
                            "preview": preview_of(&event),
                            "event": event,
                        })
                    })
                    .collect(),
                "jetstream",
            ),
            _ => {
                let map = TRACES.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let ring = map
                    .get(&proc)
                    .map(|ring| ring.iter().rev().take(n.clamp(1, 50)).cloned().collect())
                    .unwrap_or_default();
                (ring, "trace-ring")
            }
        }
    };
    let pkg = pkg_of_path(&path);
    let mut results = Vec::new();
    let (mut changed_count, mut not_recorded) = (0, 0);
    let scrub = record::shown();
    let reads = [vjs::event_reads(&before), vjs::event_reads(&after)].concat();
    let (mut call, mut shown, mut stopped) = (budget::Call::default(), budget::SHOWN, None);
    for (i, entry) in events.iter().enumerate() {
        if let Some(why) = call.over() {
            stopped = Some(not_run(&why, events.len() - i));
            break;
        }
        let Some(ev) = entry.get("event").filter(|ev| !ev.is_null()) else {
            continue; // unparseable event of a bad-json trace: nothing to replay
        };
        let (ev, mut hidden) = shadow_input(ev, &scrub, &reads);
        // the key, headers and time it came with, masked as the event is
        // (ADR-0042, point 5); none for an event of the trace ring
        let envelope = entry.get("envelope").filter(|e| e.is_object()).map(|e| shadow_envelope(e, &scrub, &mut hidden));
        let b = shadow_emits(&before, &ev, root, &pkg, envelope.as_ref(), &mut call);
        let a = shadow_emits(&after, &ev, root, &pkg, envelope.as_ref(), &mut call);
        let changed = compared(&b, &a);
        match changed {
            Some(true) => changed_count += 1,
            None => not_recorded += 1,
            Some(false) => {}
        }
        let head = json!({"ts": entry["ts"], "subject": entry["subject"], "preview": trace_preview(entry)});
        let result = run_result(head, b, a, changed == Some(true), hidden);
        results.push(shown_within(result, &mut shown, || {
            json!({"ts": entry["ts"], "subject": entry["subject"], "changed": changed == Some(true)})
        }));
    }
    let mut out = json!({
        "file": file, "name": name, "key": key, "value": value,
        "source": replay_source,
        "events": results.len(), "changed": changed_count, "not_recorded": not_recorded,
    });
    if let Some(stopped) = stopped {
        out["stopped"] = json!(stopped);
    }
    Ok(answer_with(out, results))
}

/// Why a call left the last `left` of its events unrun.
fn not_run(why: &str, left: usize) -> String {
    format!("{why}: the {left} events after them were not run")
}

/// A result of a shown run as a call shows it: whole while the call has
/// shown less than `budget::SHOWN`, else what `brief` gives, with why. It is
/// measured before it is written, then written once, masked
/// (`ShownResult::of`): what counts against the bound is its text.
fn shown_within(result: Value, left: &mut usize, brief: impl FnOnce() -> Value) -> ShownResult {
    let scrub = record::shown();
    let brief = brief();
    if budget::json_len(&result, *left).is_some() {
        let shown = ShownResult::of(result, &scrub, brief);
        if shown.len() <= *left {
            *left -= shown.len();
            return shown;
        }
        return ShownResult::briefly(shown.brief, cut_note(), &scrub);
    }
    drop(result);
    ShownResult::briefly(brief, cut_note(), &scrub)
}

/// Why a result is shown by its brief when it would take its call past
/// what a call shows.
fn cut_note() -> (&'static str, String) {
    let why = format!(
        "the call shows at most {} MiB of its results, and this one would go past it: what \
         names it and whether it changed are kept",
        budget::SHOWN >> 20
    );
    ("cut", why)
}

/// Time-travel (ADR-0021): replay a window of REAL persisted traffic through both
/// the current effective version and a whole CANDIDATE version, and return the
/// side-by-side emit diff joined by the source message's stream sequence. This is
/// `replay_literal` generalised from a literal patch to an arbitrary new source.
/// The shadow invariant holds by construction — `vjs::run` collects emits, it
/// never publishes, so nothing a candidate emits reaches a real subject — and
/// `Engine::shadow` holds no secret value, so a candidate cannot read one back.
fn time_travel(root: &Path, file: &str, candidate_src: &str, n: usize) -> Result<String, String> {
    code_within("the candidate", candidate_src)?;
    let (path, rel) = flow_source(root, file, "time travel")?;
    let baseline = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let unit = flow_proc_name(&path);
    let pkg = pkg_of_path(&path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    // diff against the CURRENT EFFECTIVE version (a live overlay if one is valid)
    let store = versions::open_store(&js);
    let (current_src, _) = versions::resolve_source(store.as_ref(), &rel, &baseline);
    let current = vjs::parse(&current_src)?;
    let candidate = vjs::parse(candidate_src)?;
    let source_subj = current
        .source
        .clone()
        .ok_or("flow has no bus source to replay")?;
    // a message that is not JSON, when either version runs it (ADR-0039)
    let rows = connectors::hydrate_recent_with(&js, &stream, &source_subj, n, |data, envelope| {
        let message = Message::of(data);
        (message.runs_in(&current) || message.runs_in(&candidate)).then(|| (message, envelope.clone()))
    })?;
    let mut results = Vec::new();
    let (mut changed, mut not_recorded) = (0, 0);
    let scrub = record::shown();
    let reads = [vjs::event_reads(&current), vjs::event_reads(&candidate)].concat();
    let (mut call, mut shown, mut stopped) = (budget::Call::default(), budget::SHOWN, None);
    for (i, (seq, subject, (message, envelope))) in rows.iter().enumerate() {
        if let Some(why) = call.over() {
            stopped = Some(not_run(&why, rows.len() - i));
            break;
        }
        let (event, mut hidden) = shadow_input(message.event(), &scrub, &reads);
        let envelope = shadow_envelope(&envelope.to_value(subject), &scrub, &mut hidden);
        let b = message.shadow(&current, &event, root, &pkg, Some(&envelope), &mut call);
        let a = message.shadow(&candidate, &event, root, &pkg, Some(&envelope), &mut call);
        let ch = compared(&b, &a);
        match ch {
            Some(true) => changed += 1,
            None => not_recorded += 1,
            Some(false) => {}
        }
        let head = json!({"seq": seq, "subject": subject, "preview": preview_of(&event)});
        let result = run_result(head, b, a, ch == Some(true), hidden);
        results.push(shown_within(result, &mut shown, || {
            json!({"seq": seq, "subject": subject, "changed": ch == Some(true)})
        }));
    }
    let mut out = json!({
        "file": file, "flow": unit, "candidate_hash": versions::hash_content(candidate_src),
        "events": results.len(), "changed": changed, "not_recorded": not_recorded,
    });
    if let Some(stopped) = stopped {
        out["stopped"] = json!(stopped);
    }
    Ok(answer_with(out, results))
}

// ───────────────────────── canary (ADR-0021, inc 3) ─────────────────────────
//
// A canary is time-travel on the TAIL of the live stream: a shadow consumer
// follows the live source subject (deliver-new, never acked), runs each new event
// through both the current and the candidate version in the shadow engine, and
// accumulates the diff. Zero real side effects — the same shadow invariant as
// time-travel. Recordings are an in-memory bounded ring for v1.

struct Canary {
    /// Which start of a canary on the flow this is: its thread keeps its
    /// results only while it is the flow's.
    id: u64,
    candidate_hash: String,
    started_at: u64,
    running: Arc<AtomicBool>,
    total: Arc<AtomicU64>,
    changed: Arc<AtomicU64>,
    /// Events left out: a run made a call whose answer is not recorded.
    not_recorded: Arc<AtomicU64>,
    /// The results it keeps, oldest first.
    results: VecDeque<Kept>,
    /// Its results let go so that the canaries keep `budget::SHOWN` bytes
    /// of results at most between them.
    dropped: u64,
    // set when the canary auto-stops (the live version changed under it, so the
    // accumulated diff would compare against a stale baseline) — never a silently
    // wrong diff.
    stop_reason: Arc<Mutex<Option<String>>>,
}

/// A result a canary keeps, the bytes of its text that `Canaries::kept`
/// counts, and its place among the results of all canaries.
struct Kept {
    result: ShownResult,
    bytes: usize,
    seq: u64,
}

/// The canaries, one by flow, a stopped one kept for its last read until a
/// canary starts again on the flow, and the results they keep between them.
#[derive(Default)]
struct Canaries {
    by_flow: HashMap<String, Canary>,
    /// The bytes of text of all the results the canaries keep.
    kept: usize,
    /// The place of the next result kept.
    seq: u64,
    /// The canaries started.
    started: u64,
    /// The canaries whose thread runs: a stopped one's until its current
    /// run ends.
    live: usize,
}

impl Canaries {
    /// Take a place for a canary's thread, of `most` that run at once:
    /// false when every place is taken.
    fn place(&mut self, most: usize) -> bool {
        if self.live >= most {
            return false;
        }
        self.live += 1;
        true
    }

    /// Give back the place of a canary's thread that ended.
    fn leave(&mut self) {
        self.live = self.live.saturating_sub(1);
    }

    /// Put `canary` in its flow's place: the results of the one before it
    /// go with it.
    fn start(&mut self, flow: String, canary: Canary) {
        if let Some(old) = self.by_flow.insert(flow, canary) {
            self.kept -= old.results.iter().map(|r| r.bytes).sum::<usize>();
        }
    }

    /// Keep `result` last among the results of the canary `id` on `flow`,
    /// while it is the flow's. Its ring keeps `rows` results at most, and
    /// all rings `bytes` of JSON at most between them: when room is needed,
    /// a stopped canary's results go first, oldest first, then a running
    /// one's, oldest first, and each canary counts its results let go.
    fn keep(&mut self, flow: &str, id: u64, result: ShownResult, rows: usize, bytes: usize) {
        let Some(canary) = self.by_flow.get_mut(flow).filter(|c| c.id == id) else { return };
        let size = result.len();
        canary.results.push_back(Kept { result, bytes: size, seq: self.seq });
        self.seq += 1;
        self.kept += size;
        while canary.results.len() > rows {
            self.kept -= canary.results.pop_front().map_or(0, |r| r.bytes);
        }
        self.make_room(bytes);
    }

    /// Results let go until those kept take `bytes` at most: a stopped
    /// canary's first, then a running one's, oldest first, and each canary
    /// counts its results let go.
    fn make_room(&mut self, bytes: usize) {
        while self.kept > bytes {
            let Some(flow) = self.first_to_go() else { break };
            let Some(canary) = self.by_flow.get_mut(&flow) else { break };
            self.kept -= canary.results.pop_front().map_or(0, |r| r.bytes);
            canary.dropped += 1;
        }
    }

    /// The canary on `unit` as its status shows it, and its newest hundred
    /// results by their places, shared: what a status read takes under the
    /// lock (`canary_status`). None when no canary ran on it.
    fn status(&self, unit: &str) -> Option<(Value, Vec<(u64, ShownResult)>)> {
        let c = self.by_flow.get(unit)?;
        let head = json!({
            "running": c.running.load(Ordering::SeqCst),
            "flow": unit,
            "candidate_hash": c.candidate_hash,
            "started_at": c.started_at,
            "events": c.total.load(Ordering::SeqCst),
            "changed": c.changed.load(Ordering::SeqCst),
            "not_recorded": c.not_recorded.load(Ordering::SeqCst),
            "dropped": c.dropped,
            "stop_reason": *c.stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
        });
        Some((head, c.results.iter().rev().take(100).map(|kept| (kept.seq, kept.result.clone())).collect()))
    }

    /// The results of the canary on `unit` masked again (`ShownResult::
    /// again`), each put back in the place it had, while it holds the text
    /// it was masked from, and counted at its new size: a value of a few
    /// bytes masked can make a result longer, and the results kept stay
    /// within `bytes` all the same.
    fn put_back(&mut self, unit: &str, again: Vec<(u64, Arc<str>, ShownResult)>, bytes: usize) {
        if let Some(c) = self.by_flow.get_mut(unit) {
            for (seq, from, result) in again {
                let Some(kept) = c.results.iter_mut().find(|kept| kept.seq == seq) else { continue };
                if !Arc::ptr_eq(&kept.result.text, &from) {
                    continue;
                }
                self.kept = self.kept - kept.bytes + result.len();
                kept.bytes = result.len();
                kept.result = result;
            }
        }
        self.make_room(bytes);
    }

    /// The flow whose oldest result goes first when room is needed: a
    /// stopped canary's before a running one's, and the oldest first.
    fn first_to_go(&self) -> Option<String> {
        self.by_flow
            .iter()
            .filter_map(|(flow, c)| c.results.front().map(|r| (c.running.load(Ordering::SeqCst), r.seq, flow)))
            .min()
            .map(|(_, _, flow)| flow.clone())
    }
}

static CANARIES: OnceLock<Mutex<Canaries>> = OnceLock::new();
fn canaries() -> &'static Mutex<Canaries> {
    CANARIES.get_or_init(|| Mutex::new(Canaries::default()))
}

/// The canaries that run at once when `VEJAS_CANARIES` is not set. Each
/// runs its candidate on each message of its flow, in a thread of its own,
/// and a run may hold `budget::MEMORY`.
const CANARIES_DEFAULT: usize = 2;

/// The canaries that may run at once, whatever the setting.
const CANARIES_MAX: usize = 64;

/// `VEJAS_CANARIES`, as the runtime reads it: a whole number from 1 to 64,
/// or no value for the default. Any other value stops the start, named.
fn canaries_at_once(value: Option<&str>) -> Result<usize, String> {
    match value {
        None | Some("") => Ok(CANARIES_DEFAULT),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| v.bytes().all(|b| b.is_ascii_digit()) && (1..=CANARIES_MAX).contains(n))
            .ok_or_else(|| {
                format!(
                    "VEJAS_CANARIES is {v:?}: it takes the canaries that run at once, a whole \
                     number from 1 to {CANARIES_MAX}, or no value for {CANARIES_DEFAULT}. Refusing to start."
                )
            }),
    }
}

/// `VEJAS_CANARIES` from the environment; one that is not text is refused.
fn canaries_at_once_set() -> Result<usize, String> {
    match env::var("VEJAS_CANARIES") {
        Ok(v) => canaries_at_once(Some(&v)),
        Err(env::VarError::NotPresent) => canaries_at_once(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_CANARIES is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// What a start is answered when `most` canaries run already.
fn canaries_refusal(most: usize) -> String {
    let (canaries, run) = if most == 1 { ("canary runs", "it runs") } else { ("canaries run", "they run") };
    format!(
        "refused: at most {most} {canaries} at once (VEJAS_CANARIES), so that their runs at once \
         stay within the runtime's memory, and {run}: stop one first, nothing waits. A canary \
         stopped gives its place back once its current run ends"
    )
}

/// The place of a canary's thread among those that run at once, given back
/// when the thread ends, however it ends. Its flow names it in the log.
struct CanaryPlace(String);

impl Drop for CanaryPlace {
    fn drop(&mut self) {
        canaries().lock().unwrap_or_else(|e| e.into_inner()).leave();
        // what the thread held at most, on the thread that ends
        let peak = budget::peak();
        let gave = peak > TRIM_PAST && give_back_freed_memory();
        eprintln!(
            "canary {}: ended; its thread held {} MiB at most{}",
            self.0,
            peak >> 20,
            if gave { ", and the allocator gave the memory it freed back to the system" } else { "" }
        );
    }
}

/// What a canary's thread holds at most past which the memory it freed is
/// given back when it ends. A trim takes the allocator's lock of each arena
/// in turn, and a flow thread that allocates in an arena while it is trimmed
/// waits for it, some tens of ms for each 256 MiB freed there: a canary
/// whose runs held little leaves little to give back. A canary whose
/// candidate emits a text of 8 MiB on each message holds 32 to 72 MiB at
/// most, and one whose candidate emits an id holds less than 1 MiB.
const TRIM_PAST: usize = 16 << 20;

/// Give the system back the memory freed and kept by the allocator, and say
/// whether it gave some. glibc keeps what a thread frees in that thread's
/// arena, one arena for each thread that allocated at once: the runs of a
/// canary that ended would stay in its arena.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn give_back_freed_memory() -> bool {
    // SAFETY: malloc_trim takes no pointer: it walks the allocator's free
    // memory under the allocator's locks.
    unsafe { libc::malloc_trim(0) == 1 }
}

/// Another allocator gives back what it gives back by itself.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn give_back_freed_memory() -> bool {
    false
}

thread_local! {
    /// A call on this thread was refused for want of a place: the agent's
    /// trace says `slots` of it.
    static NO_PLACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A call on this thread was refused for want of a place.
fn note_no_place() {
    let _ = NO_PLACE.try_with(|no_place| no_place.set(true));
}

/// Whether a call on this thread was refused for want of a place since this
/// was last asked.
fn noted_no_place() -> bool {
    NO_PLACE.try_with(|no_place| no_place.replace(false)).unwrap_or(false)
}

/// Run one event through a parsed version in shadow, returning its emits (never
/// published — vjs::run only collects them).
/// What a shown run of `prog` gives for one event: its emits, or its error. A
/// run that made a call whose answer is not recorded names it as
/// `not_recorded`: what it gave says nothing of the flow's outputs.
fn shadow_emits(
    prog: &vjs::Program,
    ev: &Value,
    root: &Path,
    pkg: &str,
    envelope: Option<&Value>,
    call: &mut budget::Call,
) -> Value {
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg.to_string());
    // a flow that reads `envelope` is given the one its message came with
    // (ADR-0042, point 5), as it is live
    let given = envelope_given(prog, envelope, false);
    let ran = vjs::run_with(prog, ev, given, &mut engine);
    call.spend(engine.spent());
    // the emits are moved out of the run, not copied: they hold what it held
    let mut out = match ran {
        Ok(ctx) => doc([("emits", Value::Array(ctx.into_shown_emits())), ("error", Value::Null)]),
        Err(e) => doc([("emits", Value::Array(Vec::new())), ("error", Value::String(e))]),
    };
    if let Some(call) = engine.take_unrecorded() {
        out["not_recorded"] = Value::String(call);
    }
    out
}

/// What a shown run gives a flow that reads `envelope` (ADR-0042, point 5):
/// the envelope its message came with, or the one the caller provides, else
/// an empty one, as a message with none gives it live; never a field of the
/// event of that name, which the live path never reads either. `provided`
/// is a flow's view of it (`Envelope::to_value`) or, from a caller, a kept
/// doc (`{key, headers, time, id, subject}`): `from_caller` reads it so.
fn envelope_given(prog: &vjs::Program, provided: Option<&Value>, from_caller: bool) -> serde_json::Map<String, Value> {
    let mut given = serde_json::Map::new();
    if !prog.reads_var("envelope") {
        return given;
    }
    let envelope = match provided.filter(|p| p.is_object()) {
        Some(view) if !from_caller => view.clone(),
        provided => {
            let subject = provided
                .and_then(|p| p["subject"].as_str())
                .map(str::to_string)
                .or_else(|| prog.source.clone())
                .unwrap_or_default();
            provided.map(vejas_connector::Envelope::from_kept).unwrap_or_default().to_value(&subject)
        }
    };
    given.insert("envelope".into(), envelope);
    given
}

/// Whether one event's two outputs differ. None when both runs reached the
/// same call, whose answer is not recorded (ADR-0032, point 4): what follows
/// depends on that answer, so the event is left out of the comparison and
/// counted apart, and two refusals do not read as "unchanged". A run that
/// calls with other arguments, calls another service, or fails before its
/// call does something else with the event: that is a change.
fn compared(before: &Value, after: &Value) -> Option<bool> {
    match (before.get("not_recorded"), after.get("not_recorded")) {
        (None, None) => Some(before != after),
        (Some(b), Some(a)) if b == a => None,
        _ => Some(true),
    }
}

/// Start (or replace) a canary for a flow: shadow-follow the live source and diff
/// the candidate against the current effective version.
fn canary_start(root: &Path, file: &str, candidate_src: &str) -> Result<Value, String> {
    code_within("the candidate", candidate_src)?;
    let (path, rel) = flow_source(root, file, "the canary")?;
    let baseline = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let unit = flow_proc_name(&path);
    let pkg = pkg_of_path(&path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = versions::open_store(&js);
    let (current_src, _) = versions::resolve_source(store.as_ref(), &rel, &baseline);
    let current = vjs::parse(&current_src)?;
    let candidate = vjs::parse(candidate_src)?;
    let reads = [vjs::event_reads(&current), vjs::event_reads(&candidate)].concat();
    let subject = current.source.clone().ok_or("flow has no bus source to shadow")?;
    let candidate_hash = versions::hash_content(candidate_src);
    // the effective version this canary diffs against — snapshotted so we can
    // detect a live promote / eviction under it.
    let current_hash = versions::hash_content(&current_src);

    let running = Arc::new(AtomicBool::new(true));
    let total = Arc::new(AtomicU64::new(0));
    let changed = Arc::new(AtomicU64::new(0));
    let not_recorded = Arc::new(AtomicU64::new(0));
    let stop_reason = Arc::new(Mutex::new(None::<String>));
    let id = {
        let mut all = canaries().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // Refuse a double start: a running canary vanishing without trace would
        // surprise the operator watching it. Stop it first.
        if let Some(prev) = all.by_flow.get(&unit) {
            if prev.running.load(Ordering::SeqCst) {
                return Err("canary already running for this flow — stop it first".into());
            }
        }
        // the canaries run at once at most, whoever starts them
        let most = canaries_at_once_set().unwrap_or(CANARIES_DEFAULT);
        if !all.place(most) {
            note_no_place();
            return Err(canaries_refusal(most));
        }
        all.started += 1;
        let id = all.started;
        all.start(
            unit.clone(),
            Canary {
                id,
                candidate_hash: candidate_hash.clone(),
                started_at: now_secs(),
                running: running.clone(),
                total: total.clone(),
                changed: changed.clone(),
                not_recorded: not_recorded.clone(),
                results: VecDeque::new(),
                dropped: 0,
                stop_reason: stop_reason.clone(),
            },
        );
        id
    };
    let place = CanaryPlace(unit.clone());
    let (root, pkg, path, rel_t, store_t, flow) = (root.to_path_buf(), pkg, path.clone(), rel, store, unit.clone());
    let (ended, why) = (running.clone(), stop_reason.clone());
    let follow = move || {
        let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
        // Only the live tail, and never acked: read-only.
        let cfg = bus::EphemeralConfig {
            filter: &subject,
            start_seq: None,
            inactive_threshold: Duration::from_secs(30),
        };
        let sub = match js.pull_ephemeral(&stream, &cfg) {
            Ok(s) => s,
            Err(e) => return refused_a_reader(&running, &stop_reason, &e),
        };
        while running.load(Ordering::SeqCst) && RUNNING.load(Ordering::SeqCst) {
            // Auto-stop if the live version changed under us (a promote or an
            // overlay eviction): the accumulated diff would otherwise silently
            // compare the candidate against a stale baseline.
            if let Ok(baseline) = fs::read_to_string(&path) {
                let (eff, _) = versions::resolve_source(store_t.as_ref(), &rel_t, &baseline);
                if versions::hash_content(&eff) != current_hash {
                    *stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some("baseline changed (live version promoted or overlay evicted)".into());
                    running.store(false, Ordering::SeqCst);
                    break;
                }
            }
            let batch = match connectors::fetch_round(&sub) {
                Ok(batch) => batch,
                // its consumer gone stays gone, and each round after fails
                // at once
                Err(e) if sub.gone().is_some() => {
                    lost_its_reader(&running, &stop_reason, &e);
                    break;
                }
                // another error: the next round after a pause, not at once
                Err(_) => {
                    thread::sleep(Duration::from_millis(500));
                    continue;
                }
            };
            let scrub = record::shown();
            for m in &batch {
                // a stop is heard at each message, not at each batch
                if !running.load(Ordering::SeqCst) || !RUNNING.load(Ordering::SeqCst) {
                    break;
                }
                let message = Message::of(&m.data);
                if !message.runs_in(&current) && !message.runs_in(&candidate) {
                    continue;
                }
                let (event, mut hidden) = shadow_input(message.event(), &scrub, &reads);
                let envelope = shadow_envelope(&m.envelope().to_value(&m.subject), &scrub, &mut hidden);
                let seq = m.delivery().map(|i| i.stream_seq).unwrap_or(0);
                // each run has its budget: a candidate that loops takes its
                // steps on each message, and no more
                let mut call = budget::Call::default();
                let b = message.shadow(&current, &event, &root, &pkg, Some(&envelope), &mut call);
                let a = message.shadow(&candidate, &event, &root, &pkg, Some(&envelope), &mut call);
                let ch = compared(&b, &a);
                total.fetch_add(1, Ordering::SeqCst);
                match ch {
                    Some(true) => _ = changed.fetch_add(1, Ordering::SeqCst),
                    None => _ = not_recorded.fetch_add(1, Ordering::SeqCst),
                    Some(false) => {}
                }
                // measured, masked and written before the canaries' lock is
                // taken: under it, only its place among the results kept
                let mut left = budget::SHOWN;
                let result = run_result(json!({"seq": seq}), b, a, ch == Some(true), hidden);
                let result = shown_within(result, &mut left, || json!({"seq": seq, "changed": ch == Some(true)}));
                // the last 500 of its results, and those of all canaries
                // within the bytes a call shows
                canaries().lock().unwrap_or_else(std::sync::PoisonError::into_inner).keep(&flow, id, result, 500, budget::SHOWN);
            }
        }
    };
    let named = unit.clone();
    thread::spawn(move || {
        // its place comes back when the thread ends
        let _place = place;
        // Whatever stops its runs ends the canary, as a reader the bus
        // refuses does: its status says why, and its flow may start another.
        if let Err(e) = caught(|| {
            follow();
            Ok(())
        }) {
            *why.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!("the canary stopped on an error: {e}"));
            ended.store(false, Ordering::SeqCst);
            eprintln!("[vejas] the canary of {named} stopped on an error: {e}");
        }
    });
    Ok(json!({"ok": true, "flow": unit, "candidate_hash": candidate_hash}))
}

/// A canary the bus refuses a reader: it stops before it runs, so that a
/// start on its flow is not refused as running, and its status says why.
fn refused_a_reader(running: &AtomicBool, stop_reason: &Mutex<Option<String>>, e: &str) {
    *stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!("the bus refused the canary its reader: {e}"));
    running.store(false, Ordering::SeqCst);
}

/// A canary whose reader's consumer is gone, deleted alone or with its
/// stream: it stops, and its status says why. Started again, it has a
/// reader of its own again.
fn lost_its_reader(running: &AtomicBool, stop_reason: &Mutex<Option<String>>, e: &str) {
    *stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!("the canary lost its reader: {e}"));
    running.store(false, Ordering::SeqCst);
}

/// The accumulated diff of a running (or last) canary for a flow, as JSON
/// text (`canary_status`).
fn canary_read(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(&path);
    Ok(canary_status(canaries(), &unit, &record::shown(), budget::SHOWN))
}

/// The canary on `unit` as its status shows it, its newest hundred results
/// written from their texts, as the masks stand: one kept before they
/// learned of a value handed out is masked again, outside the lock, one at
/// a time, and put back. The lock is held to take the results out, shared,
/// and to put them back: never while one is masked or the answer written,
/// so that a canary keeping its next result does not wait on a read.
fn canary_status(all: &Mutex<Canaries>, unit: &str, scrub: &record::Shown, bytes: usize) -> String {
    let Some((_, results)) = all.lock().unwrap_or_else(std::sync::PoisonError::into_inner).status(unit) else {
        return as_shown_with(json!({"running": false, "flow": unit, "events": 0}), scrub).to_string();
    };
    let again: Vec<(u64, Arc<str>, ShownResult)> = results
        .into_iter()
        .filter_map(|(seq, result)| result.again(scrub).map(|new| (seq, result.text, new)))
        .collect();
    let taken = {
        let mut all = all.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !again.is_empty() {
            all.put_back(unit, again, bytes);
        }
        all.status(unit)
    };
    let Some((head, results)) = taken else {
        return as_shown_with(json!({"running": false, "flow": unit, "events": 0}), scrub).to_string();
    };
    // a result kept meanwhile, masked with masks older than these
    let results: Vec<ShownResult> = results.into_iter().map(|(_, r)| r.again(scrub).unwrap_or(r)).collect();
    answer_of(head, &results, scrub, bytes)
}

/// Stop a running canary (the shadow consumer thread exits; state is kept for a
/// final read until replaced).
fn canary_stop(root: &Path, file: &str) -> Result<Value, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(&path);
    let all = canaries().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    match all.by_flow.get(&unit) {
        Some(c) => {
            c.running.store(false, Ordering::SeqCst);
            Ok(json!({"ok": true, "flow": unit, "stopped": true}))
        }
        None => Ok(json!({"ok": true, "flow": unit, "stopped": false})),
    }
}

/// Whether `inner`, a path relative to the root, names a file in `dir/` or in
/// a package's `dir/`: `<dir>/<file>` or `packages/<pkg>/<dir>/<file>`, plain
/// components only.
fn in_unit_dir(inner: &Path, dir: &str) -> bool {
    use std::path::Component;
    let parts: Option<Vec<&std::ffi::OsStr>> = inner
        .components()
        .map(|c| match c {
            Component::Normal(part) => Some(part),
            _ => None,
        })
        .collect();
    let is = |part: &std::ffi::OsStr, name: &str| part == std::ffi::OsStr::new(name);
    match parts.as_deref() {
        Some([d, _file]) => is(d, dir),
        Some([packages, _pkg, d, _file]) => is(packages, "packages") && is(d, dir),
        _ => false,
    }
}

/// A flow's file, as `scan_all` runs one: `flows/<name>.vjs` or
/// `packages/<pkg>/flows/<name>.vjs` of an enabled package, a name that does
/// not start with `_`, under the path guard.
fn flow_file(root: &Path, rel: &str) -> Option<PathBuf> {
    let path = guard_path(root, rel)?;
    let inner = path.strip_prefix(root).ok()?;
    let name = inner.file_name()?.to_str()?;
    let flow = in_unit_dir(inner, "flows") && name.ends_with(".vjs") && !name.starts_with('_');
    (flow && package_runs(root, inner)).then_some(path)
}

/// Whether the package a path from the root lies in runs, as `scan_all`
/// decides it (`package_enabled`). A path outside `packages/` is in none.
fn package_runs(root: &Path, inner: &Path) -> bool {
    let mut parts = inner.components();
    match (parts.next(), parts.next()) {
        (Some(first), Some(pkg)) if first.as_os_str() == "packages" => {
            package_enabled(&root.join("packages").join(pkg.as_os_str()))
        }
        _ => true,
    }
}

/// A unit's path from the root, `/` between its parts: the name an overlay's
/// key is made from (`versions::key_for`), the same on every instance whatever
/// its root.
fn unit_rel(root: &Path, path: &Path) -> Option<String> {
    let parts: Option<Vec<&str>> = path
        .strip_prefix(root)
        .ok()?
        .components()
        .map(|c| match c {
            std::path::Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();
    Some(parts?.join("/"))
}

/// A service's file, as the engine reads one: `services/<name>.vjs` or
/// `packages/<pkg>/services/<name>.vjs`, under the path guard.
fn service_path(root: &Path, rel: &str) -> Option<PathBuf> {
    let path = guard_path(root, rel)?;
    let inner = path.strip_prefix(root).ok()?;
    let name = inner.file_name()?.to_str()?;
    (in_unit_dir(inner, "services") && name.ends_with(".vjs")).then_some(path)
}

/// The drivers whose declarations a proposal may change (ADR-0024, amended
/// 2026-12-03). A driver decides what a unit reaches and with which
/// credentials, so a file that declares one, a connector's manifest or an
/// answering service (ADR-0032), changes in the repository. None opts in: a
/// driver stays closed until it is named here.
const PROPOSABLE_DRIVERS: &[&str] = &[];

/// Why a proposal may not take a source: it declares a driver that has not
/// opted in (`PROPOSABLE_DRIVERS`). A source the parser refuses runs nowhere,
/// and declares nothing here.
fn driver_refusal(file: &str, src: &str) -> Result<(), String> {
    match vjs::parse(src).ok().and_then(|program| program.driver) {
        Some(driver) if !PROPOSABLE_DRIVERS.contains(&driver.as_str()) => Err(format!(
            "{file} declares the driver {driver:?}: a file that declares a driver changes in the \
             repository, not through a proposal (ADR-0024)"
        )),
        _ => Ok(()),
    }
}

/// The file of a flow whose effective source is read, and its path from the
/// root: time travel and the canary take a flow's file and refuse any other
/// (ADR-0021). A fixture or a service named like a flow used to be read as
/// that flow, deleting its promoted version.
fn flow_source(root: &Path, file: &str, what: &str) -> Result<(PathBuf, String), String> {
    let refused = || {
        format!(
            "{file} is not a flow: {what} takes a flow's file, flows/<name>.vjs or \
             packages/<pkg>/flows/<name>.vjs of an enabled package"
        )
    };
    let path = flow_file(root, file).ok_or_else(refused)?;
    let rel = unit_rel(root, &path).ok_or_else(refused)?;
    Ok((path, rel))
}

/// In a cluster a promotion is a version overlay (ADR-0021), and only a flow's
/// supervisor reads one. The engine reads a service from its file and a
/// connector reads its manifest, so an overlay of either would change nothing
/// that runs while the queue and the audit said it had.
fn overlay_refusal(root: &Path, file: &str) -> Result<(), String> {
    if flow_file(root, file).is_some() {
        return Ok(());
    }
    Err(format!(
        "clustered: {file} is not a flow (flows/ or an enabled package's flows/), and in a cluster \
         a promotion is a version overlay that only a flow reads. The engine reads a service from its file, and a connector reads its \
         manifest, so this promotion would change nothing that runs. Change it through git \
         (ADR-0020)."
    ))
}

/// Promote a literal change as a cluster-wide VERSION (ADR-0021) instead of a
/// local file write: compute the new source by applying set_literal to the
/// current EFFECTIVE source (overlay-or-baseline), then publish it to
/// VEJAS_VERSIONS forked from the git baseline hash. Every instance's version
/// watch then hot-reloads the flow. Also records the ADR-0018 audit trail.
fn promote_version(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    value: &Value,
    actor: &str,
) -> Result<Value, Refused> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    overlay_refusal(root, file)?;
    let rel = unit_rel(root, &path).ok_or("path not allowed")?;
    let baseline = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let unit = flow_proc_name(&path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = versions::open_store(&js).ok_or("version store unavailable")?;
    // current effective source: a prior overlay if valid, else the baseline,
    // and the entry read, which the write expects
    let (current, _, at) = versions::resolve_source_at(Some(&store), &rel, &baseline);
    let before = vjs::get_literal(&current, name, key).unwrap_or(Value::Null);
    let new_src = vjs::set_literal(&current, name, key, value)?;
    code_within("the patched flow", &new_src)?;
    // overlays always fork from the GIT baseline, so a deploy that moves the
    // baseline evicts the whole overlay chain (the flow's supervisor does). A
    // stale overlay is replaced here, and stays in the bucket's history.
    let parent = versions::hash_content(&baseline);
    // over the entry read: of a promote and another write of the flow's
    // version made against one read, on any instance, one is written
    // (ADR-0045 point 6)
    let record = versions::version_record(&rel, &unit, &new_src, &parent, actor, now_secs());
    // what it writes, audited before it writes (ADR-0018, ADR-0045 point 8):
    // a version that lands after its answer was lost, or never came, is
    // named. When the audit refuses the record, nothing is written
    let intent = json!({
        "ts": now_secs(), "actor": actor, "unit": unit, "kind": PROMOTE_INTENT, "file": file, "name": name,
        "key": key, "before": before, "after": value, "version": record["hash"], "version_at": at,
    });
    if let Err(e) = connectors::to_audit(&js, &unit, &intent) {
        eprintln!("[vejas] promote of {name} in {file}: the audit refused its record ({e}): nothing was written");
        return Err(Refused(503, format!("the promote wrote nothing: the audit refused its record ({e})")));
    }
    match versions::put_version_if(&store, &record, at) {
        Ok(_) => {}
        // the version may land still, later: neither refused nor written
        Err(versions::NotWritten::Unanswered(e)) => {
            eprintln!("[vejas] promote of {name} in {file}: {e}");
            return Err(Refused(503, format!(
                "the promote was sent, and {e}. The audit names it ({PROMOTE_INTENT}, version {}): read the \
                 flow's version before promoting again",
                record["hash"].as_str().unwrap_or("?")
            )));
        }
        Err(versions::NotWritten::Refused(e)) => return Err(e.into()),
    }
    record_promote(root, file, name, key, &before, value, actor);
    Ok(json!({"ok": true, "versioned": true, "flow": unit, "parent": parent}))
}

/// The kind of the audit record a promote writes before its version
/// (`promote_version`): what it means to write, which may never land. A
/// rollback restores what a promote that landed replaced, so it reads past
/// these (`last_promote`).
const PROMOTE_INTENT: &str = "promote-intent";

// ───────────────────────── proposal queue (ADR-0024) ─────────────────────────

/// The name the runtime gives the file a proposal names (ADR-0024): its path
/// from the root, `/` between its parts, without `./`, a doubled `/` or the
/// root in front. A proposal is kept under it, so that one file has one name
/// in the queue, on its card and in its confirmation.
fn proposal_name(root: &Path, file: &str) -> Option<String> {
    unit_rel(root, &guard_path(root, file)?)
}

/// The file itself, its links followed: the file a write lands in, which two
/// names of one file share. A path that does not exist yet is the path, its
/// `.` parts and doubled `/` left out.
fn real_file(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.components().collect())
}

/// The file a proposal names (ADR-0024), and its path from the root when it is
/// a flow's. A flow's file in every mode. Outside a cluster a service's file
/// too: approving the proposal writes the file the engine reads. In a cluster a
/// promotion is a version that only a flow reads, so any other file is refused
/// there (`overlay_refusal`). A file that declares a driver is refused in every
/// mode (`driver_refusal`): a connector's manifest, an answering service. A
/// file named another way than the runtime names it is refused: a proposal is
/// kept under that name when it is submitted (`proposal_name`), so another
/// one can only come from the store.
fn proposal_file(root: &Path, file: &str, clustered: bool) -> Result<(PathBuf, Option<String>), String> {
    if let Some(name) = proposal_name(root, file).filter(|name| name != file) {
        return Err(format!(
            "{file} names {name} another way: a proposal names a file by its path from the root, as \
             the runtime does (ADR-0024)"
        ));
    }
    if clustered {
        overlay_refusal(root, file)?;
    }
    // what the file declares now, whatever its directory
    if let Some(src) = guard_path(root, file).and_then(|path| fs::read_to_string(path).ok()) {
        driver_refusal(file, &src)?;
    }
    if let Some(path) = flow_file(root, file) {
        let rel = unit_rel(root, &path).ok_or("path not allowed")?;
        return Ok((path, Some(rel)));
    }
    let path = service_path(root, file).ok_or_else(|| {
        format!(
            "{file} is not a flow or a service: a proposal takes a flow's file, flows/<name>.vjs or \
             packages/<pkg>/flows/<name>.vjs of an enabled package, or outside a cluster a \
             service's file, services/<name>.vjs or packages/<pkg>/services/<name>.vjs. Any other \
             file changes in the repository"
        )
    })?;
    Ok((path, None))
}

/// Why the rules refuse a proposal now, if they do (ADR-0024): its file
/// (`proposal_file`), or a version whose candidate declares a driver, so that a
/// version cannot give a plain service one. Checked at submission, at listing
/// and at approval, so a proposal queued before a rule changed expires.
fn proposal_refusal(root: &Path, kind: &str, payload: &Value, clustered: bool) -> Result<(), String> {
    let file = payload["file"].as_str().ok_or("payload.file required")?;
    proposal_file(root, file, clustered)?;
    if kind == "version" {
        driver_refusal(file, payload["candidate"].as_str().unwrap_or_default())?;
    }
    Ok(())
}

/// Expire a pending proposal read as `read` (ADR-0024). The audit names the
/// write before it is sent (`proposal-expiring`, with why: `why`'s fields),
/// so that a write that lands after its answer was lost, or never came, is
/// named; when the audit refuses that record, nothing is written. Then a
/// compare-and-set on the revision read, and once the record is known to
/// have moved, the expiry audited (`proposal-expired`) and announced. The
/// record keeps `reason`, cut. A record decided since is not written, and
/// nothing more is audited: the caller reads what it became. A write whose
/// answer never came, the record read back as it was, may land still
/// (`Unmoved::Unknown`): the next listing or sweep reads it again.
fn expire_with(
    store: &bus::Kv,
    js: &bus::JetStream,
    read: &proposals::Stored,
    reason: &str,
    why: Value,
) -> Result<Value, proposals::Unmoved> {
    let write = proposals::write_id();
    let mut fields = proposals::decided(None, now_secs());
    fields.insert("reason".into(), proposals::note(reason));
    let mut record = json!({
        "ts": now_secs(), "actor": "expiry", "kind": "proposal-expiring", "proposal": read.id(), "write": write,
    });
    if let (Some(record), Value::Object(why)) = (record.as_object_mut(), why) {
        record.extend(why);
    }
    if let Err(e) = connectors::to_audit(js, "proposals", &record) {
        eprintln!("[vejas] proposal {}: the audit refused the record of its expiry ({e}): it was not expired", read.id());
        return Err(proposals::Unmoved::Refused(format!(
            "proposal {} was not expired: the audit refused the record of its expiry ({e})",
            read.id()
        )));
    }
    let expired = proposals::transition_as(store, read, "expired", fields, &write).inspect_err(|not| {
        if let proposals::Unmoved::Unknown(e) = not {
            eprintln!("[vejas] {e}: the audit names the expiry's write ({write}), and the queue is read again");
        }
    })?;
    record["kind"] = json!("proposal-expired");
    audit_proposal(js, &record);
    emit_proposal_event(js, "expired", &expired.record);
    Ok(expired.record)
}

/// Expire a proposal a decision refuses (`expire_with`), and answer the
/// decision `answer`. When a decision made elsewhere moved the proposal
/// first, nothing is expired, and the answer says what it became.
fn refused_expired(
    store: &bus::Kv,
    js: &bus::JetStream,
    read: &proposals::Stored,
    reason: &str,
    why: Value,
    answer: String,
) -> String {
    let not = match expire_with(store, js, read, reason, why) {
        Ok(_) => return answer,
        Err(not) => not,
    };
    if let proposals::Unmoved::Refused(_) = not {
        if let Ok(Some(now)) = proposals::read(store, read.id()) {
            if now.status() != read.status() {
                let by = now.record["decided_by"].as_str().map(|by| format!(" by {by}")).unwrap_or_default();
                return format!(
                    "proposal {} is {} already{by}, decided elsewhere: nothing was changed",
                    read.id(),
                    now.status()
                );
            }
        }
    }
    format!("{answer}. Its expiry: {not}")
}

/// Write a decision on a proposal to the audit stream, the proof that
/// outlives the queue (ADR-0018, ADR-0024), and say so when it is refused.
fn audit_proposal(js: &bus::JetStream, record: &Value) {
    if let Err(e) = connectors::to_audit(js, "proposals", record) {
        eprintln!(
            "[vejas] proposal {}: the audit refused its record {}: {e}",
            record["proposal"].as_str().unwrap_or("?"),
            record["kind"].as_str().unwrap_or("?")
        );
    }
}

/// Why a pending proposal made before proposals carried their change expires:
/// no one was shown what approving it writes (ADR-0024).
const UNSHOWN: &str = "the proposal was made before proposals carried the change they make, so no \
    one was shown what approving it writes: it has to be proposed again";

/// Why a pending proposal expires when the source it was made against moved.
const BASELINE_MOVED: &str = "the source the proposal was made against moved since, a deploy or \
    another promote: it has to be proposed again, against the source as it is";

/// Why a record of a kind this release does not know expires (ADR-0045 point
/// 8): a later release made it, and this one has none of its checks.
fn unknown_kind(kind: &str) -> String {
    format!(
        "the kind {kind:?} is not one this release knows ({}): a record of a later release expires \
         here, so a cluster takes a new kind once every instance runs a release that knows it \
         (ADR-0045)",
        proposals::KINDS.join(", ")
    )
}

/// Why a pending proposal that waited past its wait expires.
fn waited(bounds: &proposals::Bounds) -> String {
    format!(
        "the proposal waited more than {} s, half the age the queue keeps a record \
         (VEJAS_PROPOSALS_MAX_AGE_SECS), and expired before the queue drops it: it has to be \
         proposed again",
        bounds.ttl_secs()
    )
}

/// A proposal's file as it is now, and what approving the proposal replaces
/// (ADR-0024): the source the file runs, in every mode. A flow runs its
/// version when one forked from its file (ADR-0021), otherwise its file, and
/// approving writes where that source comes from: a version, or the file.
struct Target {
    path: PathBuf,
    /// A flow's path from the root.
    rel: Option<String>,
    /// The file as it is: a version's parent.
    file_src: String,
    /// What approving replaces: the source the file runs.
    before: String,
    /// The flow runs a version, not its file.
    runs_version: bool,
    /// The revision of the entry under the flow's key in `VEJAS_VERSIONS` when
    /// `before` was read, which writing a version expects (None: there was
    /// none), so that a version written since, on any instance, refuses it.
    version_at: Option<u64>,
    /// The hash of the source the file runs, the baseline a proposal is pinned
    /// to (ADR-0021/0024): a flow's effective source, its version or its
    /// file, and a service's file.
    baseline: String,
}

/// Read a proposal's file once: what approving replaces, and the baseline.
fn proposal_target(js: &bus::JetStream, root: &Path, file: &str, clustered: bool) -> Result<Target, String> {
    let (path, rel) = proposal_file(root, file, clustered)?;
    let file_src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let (before, outcome, version_at) = match &rel {
        Some(rel) => versions::resolve_source_at(versions::open_store(js).as_ref(), rel, &file_src),
        None => (file_src.clone(), versions::Outcome::Baseline, None),
    };
    let baseline = versions::hash_content(&before);
    let runs_version = matches!(outcome, versions::Outcome::Overlay);
    Ok(Target { path, rel, file_src, before, runs_version, version_at, baseline })
}

/// One decision on a file at a time (ADR-0024): an approval holds it from the
/// baseline check to the write and the proposal's new status, and the queue's
/// listing holds it to expire a proposal, so that two approvals of one file
/// cannot both pass the check, and none lands between a check and a write.
/// Within this process. It is keyed on the file itself (`real_file`), so that
/// every name of one file, a link's included, takes the same lock.
fn decision_lock(root: &Path, file: &str) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();
    let key = guard_path(root, file).map_or_else(|| file.to_string(), |path| real_file(&path).display().to_string());
    let mut locks = LOCKS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    locks.entry(key).or_default().clone()
}

/// Write a file whole or not at all: the text to a file beside it, then a
/// rename over it, so that no reader sees it half written. It keeps the
/// file's permissions. A link stays a link: the file it leads to is written,
/// beside itself. The caller has checked the path (`guard_path`), the file a
/// link leads to included.
fn write_whole(path: &Path, text: &str) -> Result<(), String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = &real_file(path);
    let name = path.file_name().ok_or("no file name")?.to_string_lossy();
    // not a `.vjs`: nothing reads it as a unit
    let tmp = path.with_file_name(format!(".{name}.{}-{}.tmp", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let written = fs::write(&tmp, text).and_then(|()| match fs::metadata(path) {
        Ok(meta) => fs::set_permissions(&tmp, meta.permissions()),
        Err(_) => Ok(()),
    });
    match written.and_then(|()| fs::rename(&tmp, path)) {
        Ok(()) => Ok(()),
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            Err(e.to_string())
        }
    }
}

/// The hash of the source a proposal's file runs: the baseline it is pinned to.
fn effective_source_hash(
    js: &bus::JetStream,
    root: &Path,
    file: &str,
) -> Result<String, String> {
    proposal_target(js, root, file, cluster::clustered()).map(|target| target.baseline)
}

/// The most bytes of code a call takes: a candidate, or a flow's whole
/// source. A proposal's change is computed from no larger a source.
const CODE_MAX: usize = review::MAX_SOURCE;

/// Refuse `code` past `CODE_MAX`, before anything reads it: a flow is far
/// smaller, and what reads code takes time and memory with its size.
fn code_within(what: &str, code: &str) -> Result<(), String> {
    if code.len() > CODE_MAX {
        budget::note();
        return Err(format!(
            "{what} holds {} bytes, and a call takes at most {} KiB of code",
            code.len(),
            CODE_MAX >> 10
        ));
    }
    Ok(())
}

/// What approving a proposal writes in place of `before`: a version's
/// candidate, which must parse, or `before` with the literal set.
fn proposed_source(kind: &str, payload: &Value, before: &str) -> Result<String, String> {
    match kind {
        "version" => {
            let candidate = payload["candidate"].as_str().ok_or("payload.candidate required")?;
            vjs::parse(candidate).map_err(|e| format!("the candidate does not parse: {e}"))?;
            Ok(candidate.to_string())
        }
        "set_literal" => {
            let name = payload["name"].as_str().ok_or("payload.name required")?;
            let key = payload["key"].as_str().unwrap_or("-");
            vjs::set_literal(before, name, key, &payload["value"])
        }
        other => Err(format!("unknown proposal kind {other:?}")),
    }
}

/// Announce a proposal's transition on the bus, so that a notification flow
/// routes it (ADR-0024): the id, the kind, the file, the status and the
/// times, never the payload, the evidence or the change (ADR-0045 point 8).
fn emit_proposal_event(js: &bus::JetStream, transition: &str, proposal: &Value) {
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let subject = format!("{subj_root}.proposals.events");
    let ev = proposals::event(transition, now_secs(), proposal);
    let _ = js.publish(&subject, serde_json::to_vec(&ev).unwrap_or_default());
}

/// The actor to attribute a mutation to in the audit trail (ADR-0030): the
/// `X-Vejas-Actor` header, on a request that also carries `VEJAS_TOKEN`, the
/// credential the auth proxy holds; the proxy sets the header to the user it
/// authenticated. Without that credential, the channel alone, `default`: a
/// name anyone could send is not recorded as who decided (ADR-0045 point 6).
fn header_actor(request: &tiny_http::Request, default: &str) -> String {
    let named = request.headers().iter().find(|h| h.field.equiv("x-vejas-actor")).map(|h| h.value.as_str());
    let vouched = write_token().is_some_and(|tok| bearer_authorized(request, &tok));
    actor_of(named, vouched, default)
}

/// The actor `header_actor` records: the name sent, trimmed, on a request
/// the auth proxy's credential `vouched` for, and at most 128 bytes.
fn actor_of(named: Option<&str>, vouched: bool, default: &str) -> String {
    named
        .filter(|_| vouched)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map_or_else(|| default.to_string(), str::to_string)
}

/// Constant-time string comparison for credentials — no early return on the first
/// differing byte, so a token/approval-token check leaks no timing side-channel
/// (ADR-0029 R7). Length mismatch folds into the accumulator, not a short-circuit.
fn ct_eq(a: &str, b: &str) -> bool {
    ct_eq_bytes(a.as_bytes(), b.as_bytes())
}

/// The same on bytes: a webhook's signature against the tag it should be.
fn ct_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    let mut diff = (a.len() ^ b.len()) as u64;
    let n = a.len().max(b.len());
    for i in 0..n {
        let (x, y) = (a.get(i).copied().unwrap_or(0), b.get(i).copied().unwrap_or(0));
        diff |= (x ^ y) as u64;
    }
    diff == 0
}

/// The human's approval credential (ADR-0024), distinct from `VEJAS_TOKEN` and
/// from the agent's own: approve and reject take it, so the agent that
/// proposes never approves.
fn approval_token() -> Option<String> {
    env::var("VEJAS_APPROVAL_TOKEN").ok().filter(|t| !t.is_empty())
}

/// The agent's own credential (ADR-0045 point 7): `Authorization: Bearer` on
/// `/mcp`, and on no other route. In governed mode `/mcp` takes no other.
fn agent_token() -> Option<String> {
    env::var("VEJAS_AGENT_TOKEN").ok().filter(|t| !t.is_empty())
}

/// Why the runtime does not start with the agent's credential it was given,
/// None when it does (ADR-0045 point 7). It must differ from the two others,
/// in every mode: equal to `VEJAS_TOKEN`, the agent would hold every write;
/// equal to the approval token, it would approve its own proposals.
fn agent_token_refusal(agent: Option<&str>, write: Option<&str>, approval: Option<&str>) -> Option<&'static str> {
    let agent = agent?;
    let Some(write) = write else {
        return Some(
            "VEJAS_AGENT_TOKEN is set and VEJAS_TOKEN is not: refusing to start. Without \
             VEJAS_TOKEN every route that writes is open, to the agent as to anyone, and its \
             credential confines nothing. Set VEJAS_TOKEN too, to another value, and restart \
             (ADR-0045).",
        );
    };
    if ct_eq(agent, write) {
        return Some(
            "VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal: refusing to start. The agent's \
             credential opens /mcp and nothing else, and VEJAS_TOKEN opens every write: with \
             one value, the agent holds both (ADR-0045). Give them different values and restart.",
        );
    }
    if approval.is_some_and(|a| ct_eq(agent, a)) {
        return Some(
            "VEJAS_AGENT_TOKEN and VEJAS_APPROVAL_TOKEN are equal: refusing to start. With one \
             value the agent would approve its own proposals (ADR-0024). Give them different \
             values and restart.",
        );
    }
    None
}

/// What governed mode says when `/mcp` has no credential to take: at start, and
/// to each request (ADR-0045 point 7).
const MCP_CLOSED: &str = "/mcp is closed: in governed mode it takes the agent's own credential \
    only, VEJAS_AGENT_TOKEN, and it is not set. Set it, different from VEJAS_TOKEN and \
    VEJAS_APPROVAL_TOKEN, and restart (ADR-0045).";

/// What a route other than `/mcp` answers the agent's credential.
const AGENT_ONLY_MCP: &str = "refused: the agent's credential (VEJAS_AGENT_TOKEN) opens /mcp and \
    nothing else (ADR-0045)";

/// What became of a call on the agent's credential (ADR-0045 point 7): each
/// one leaves a line in the log and counts in `vejas_agent_calls_total`, by
/// the label `metrics::AGENT_OUTCOMES` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AgentOutcome {
    /// Served: what the call answered, an error included.
    Served,
    /// Refused by the door: a tool governed mode does not serve, or a name
    /// it cannot take.
    Door,
    /// Refused past the agent's rate, `VEJAS_AGENT_RATE`.
    Rate,
    /// A batch past its bound, refused whole.
    Batch,
    /// A route other than `/mcp`, which the agent's credential does not open.
    Closed,
    /// Every request slot the agent may hold was taken, or every place of a
    /// canary (`VEJAS_CANARIES`).
    Slots,
    /// Served, and a bound stopped it: its code past its size or its depth,
    /// a run past its budget, or the call past its steps.
    Budget,
}

impl AgentOutcome {
    fn label(self) -> &'static str {
        metrics::AGENT_OUTCOMES[self as usize]
    }

    /// Whether the rate leaves this outcome unbounded: a call past the rate
    /// or a request refused before any call is counted.
    fn past_the_rate(self) -> bool {
        matches!(self, AgentOutcome::Rate | AgentOutcome::Batch | AgentOutcome::Closed | AgentOutcome::Slots)
    }
}

/// The lines a minute that each outcome the rate does not bound writes: past
/// them, its calls are counted and not written, and one line says so.
const AGENT_LINES_A_MINUTE: u32 = 20;

/// For each outcome, when its minute started and the lines written in it.
static AGENT_LINES: Mutex<[(Option<Instant>, u32); 7]> = Mutex::new([(None, 0); 7]);

/// The place of a line in its outcome's minute, which starts again a minute
/// after it started.
fn in_its_minute(minute: &mut (Option<Instant>, u32), now: Instant) -> u32 {
    let (since, n) = minute;
    if since.is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60)) {
        *since = Some(now);
        *n = 0;
    }
    *n = n.saturating_add(1);
    *n
}

/// What the agent's text names in a log line: 100 characters at most, and
/// any outside printable ASCII escaped, so that no line it writes is two.
fn agent_named(text: &str) -> String {
    let mut named: String = text
        .chars()
        .take(100)
        .map(|c| if c == ' ' || c.is_ascii_graphic() { c.to_string() } else { c.escape_unicode().to_string() })
        .collect();
    if text.chars().nth(100).is_some() {
        named.push_str("...");
    }
    named
}

/// The trace of a call or a request on the agent's credential: `what` it
/// was, the tool, the method or the route, and never an argument; and its
/// outcome. A line in the log, and a count in `vejas_agent_calls_total`.
fn agent_trace(what: &str, outcome: AgentOutcome) {
    metrics::inc_agent_call(outcome.label());
    let line = match outcome {
        AgentOutcome::Served => format!("[vejas] agent {}: served", agent_named(what)),
        AgentOutcome::Budget => format!("[vejas] agent {}: served (budget)", agent_named(what)),
        refused => format!("[vejas] agent {}: refused ({})", agent_named(what), refused.label()),
    };
    if !outcome.past_the_rate() {
        eprintln!("{line}");
        return;
    }
    let written = {
        let mut lines = AGENT_LINES.lock().unwrap_or_else(|e| e.into_inner());
        in_its_minute(&mut lines[outcome as usize], Instant::now())
    };
    if written <= AGENT_LINES_A_MINUTE {
        eprintln!("{line}");
    } else if written == AGENT_LINES_A_MINUTE + 1 {
        eprintln!(
            "[vejas] agent: more than {AGENT_LINES_A_MINUTE} refusals ({}) in a minute: the next \
             ones this minute are counted in vejas_agent_calls_total, and not written",
            outcome.label()
        );
    }
}

/// Who `/mcp` serves a request for (ADR-0045 point 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum McpCaller {
    /// The agent's own credential: each call counts against its rate.
    Agent,
    /// `VEJAS_TOKEN`, outside governed mode.
    Operator,
    /// No credential is set, outside governed mode: an open runtime.
    Open,
}

/// Whom `/mcp` serves a request for, or the status and the reason it refuses
/// it with. `presents(token)` says whether the request carries
/// `Authorization: Bearer <token>`. In governed mode only the agent's
/// credential opens it, and without one it is closed. Outside, it takes
/// `VEJAS_TOKEN` or the agent's credential, and is open when neither is set.
fn mcp_door(
    governed: bool,
    agent: Option<&str>,
    write: Option<&str>,
    presents: impl Fn(&str) -> bool,
) -> Result<McpCaller, (u16, String)> {
    if agent.is_some_and(&presents) {
        return Ok(McpCaller::Agent);
    }
    let unauthorized = |what: &str| (401, format!("unauthorized: set Authorization: Bearer <{what}>"));
    if governed {
        return Err(match agent {
            None => (403, MCP_CLOSED.into()),
            Some(_) if write.is_some_and(&presents) => (
                403,
                "refused: in governed mode /mcp takes the agent's own credential, \
                 VEJAS_AGENT_TOKEN, and not VEJAS_TOKEN (ADR-0045)"
                    .into(),
            ),
            Some(_) => unauthorized("VEJAS_AGENT_TOKEN"),
        });
    }
    if write.is_some_and(&presents) {
        return Ok(McpCaller::Operator);
    }
    match (agent, write) {
        (None, None) => Ok(McpCaller::Open),
        (Some(_), None) => Err(unauthorized("VEJAS_AGENT_TOKEN")),
        (None, Some(_)) => Err(unauthorized("VEJAS_TOKEN")),
        (Some(_), Some(_)) => Err(unauthorized("VEJAS_AGENT_TOKEN> or <VEJAS_TOKEN")),
    }
}

/// The calls the agent's credential may make in any minute when
/// `VEJAS_AGENT_RATE` is not set, and the most it may be set to.
const AGENT_RATE_DEFAULT: usize = 60;
const AGENT_RATE_MAX: usize = 10_000;

/// `VEJAS_AGENT_RATE`, as the runtime reads it: a whole number from 1 to
/// `AGENT_RATE_MAX`, or no value for the default. Any other value stops the
/// start, named.
fn agent_rate(value: Option<&str>) -> Result<usize, String> {
    match value {
        None | Some("") => Ok(AGENT_RATE_DEFAULT),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| v.bytes().all(|b| b.is_ascii_digit()) && (1..=AGENT_RATE_MAX).contains(n))
            .ok_or_else(|| {
                format!(
                    "VEJAS_AGENT_RATE is {v:?}: it takes the calls the agent's credential may make \
                     in a minute, a whole number from 1 to {AGENT_RATE_MAX}, or no value for \
                     {AGENT_RATE_DEFAULT}. Refusing to start."
                )
            }),
    }
}

/// `VEJAS_AGENT_RATE` from the environment; one that is not text is refused.
fn agent_rate_set() -> Result<usize, String> {
    match env::var("VEJAS_AGENT_RATE") {
        Ok(v) => agent_rate(Some(&v)),
        Err(env::VarError::NotPresent) => agent_rate(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_AGENT_RATE is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// The requests the agent's credential may hold in flight when
/// `VEJAS_AGENT_INFLIGHT` is not set. A call may hold the memory of the two
/// runs it makes of an event and the results it shows (`budget::MEMORY`,
/// `budget::SHOWN`), so each call in flight counts (the review of ADR-0045
/// point 7).
const AGENT_INFLIGHT_DEFAULT: usize = 2;

/// `VEJAS_AGENT_INFLIGHT`, as the runtime reads it: a whole number from 1 to
/// the request slots, `slots` (`VEJAS_HTTP_MAX_INFLIGHT`), or no value for
/// the default. Any other value stops the start, named.
fn agent_inflight(value: Option<&str>, slots: usize) -> Result<usize, String> {
    match value {
        None | Some("") => Ok(AGENT_INFLIGHT_DEFAULT),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| v.bytes().all(|b| b.is_ascii_digit()) && (1..=slots).contains(n))
            .ok_or_else(|| {
                format!(
                    "VEJAS_AGENT_INFLIGHT is {v:?}: it takes the requests the agent's credential \
                     may hold in flight, a whole number from 1 to {slots}, the request slots \
                     (VEJAS_HTTP_MAX_INFLIGHT), or no value for {AGENT_INFLIGHT_DEFAULT}. \
                     Refusing to start."
                )
            }),
    }
}

/// `VEJAS_AGENT_INFLIGHT` from the environment, for `slots` request slots;
/// one that is not text is refused.
fn agent_inflight_set(slots: usize) -> Result<usize, String> {
    match env::var("VEJAS_AGENT_INFLIGHT") {
        Ok(v) => agent_inflight(Some(&v), slots),
        Err(env::VarError::NotPresent) => agent_inflight(None, slots),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_AGENT_INFLIGHT is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// The calls the agent's credential made in the last minute, oldest first.
static AGENT_CALLS: Mutex<VecDeque<Instant>> = Mutex::new(VecDeque::new());

/// Take one call of the agent's credential at `now` when the calls of the
/// minute before it are fewer than `rate`; otherwise how long until one of
/// them is a minute old. A call past the rate is refused, never queued
/// (ADR-0045 point 7).
fn agent_call(calls: &mut VecDeque<Instant>, rate: usize, now: Instant) -> Result<(), Duration> {
    const MINUTE: Duration = Duration::from_secs(60);
    while calls.front().is_some_and(|t| now.saturating_duration_since(*t) >= MINUTE) {
        calls.pop_front();
    }
    if calls.len() >= rate {
        let oldest = calls.front().copied().unwrap_or(now);
        return Err(MINUTE.saturating_sub(now.saturating_duration_since(oldest)));
    }
    calls.push_back(now);
    Ok(())
}

/// The optional write credential. When set (and non-empty), the mutating surface
/// requires `Authorization: Bearer <it>`; None = writes are open (dev default).
/// Where the panel, the API and `/mcp` listen unless `VEJAS_HTTP_ADDR` says otherwise.
/// Loopback, because this port writes flows and runs commands and has no token until
/// one is set. The image sets `0.0.0.0:8686`: inside a container, publishing the port
/// is the deliberate act.
const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8686";

/// Whether `addr` takes connections from anywhere but this machine. An address that
/// does not resolve answers yes: all this feeds is a warning.
fn beyond_loopback(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    match addr.to_socket_addrs() {
        Ok(mut resolved) => resolved.any(|s| !s.ip().is_loopback()),
        Err(_) => true,
    }
}

fn write_token() -> Option<String> {
    env::var("VEJAS_TOKEN").ok().filter(|t| !t.is_empty())
}

/// Does the request carry the human approval credential? Constant-time.
fn approval_authorized(request: &tiny_http::Request) -> bool {
    approval_token().is_some_and(|tok| {
        request
            .headers()
            .iter()
            .any(|h| h.field.equiv("x-approval-token") && ct_eq(h.value.as_str(), &tok))
    })
}

/// The doors that belong to the human, not to the agent: deciding a proposal,
/// replaying or discarding dead letters, releasing a held message and probing a
/// system. The panel holds the approval token, and need not hold `VEJAS_TOKEN`,
/// so on these routes a valid approval token answers the write gate too.
/// Otherwise a deployment with both tokens set, the posture governed mode
/// requires, leaves the human unable to approve from the panel.
fn is_human_route(path: &str) -> bool {
    matches!(path, "/dlq/replay" | "/dlq/purge" | "/hold/release" | "/hold/probe" | "/connectors/test")
        || (path.starts_with("/proposals/")
            && (path.ends_with("/approve") || path.ends_with("/reject")))
}

/// May the request read the proposal queue in governed mode (ADR-0045 point
/// 8)? With `VEJAS_TOKEN`, the operator's credential, or the approval token,
/// the person's. The agent reads it with `vejas_proposals`.
fn queue_reader(request: &tiny_http::Request) -> bool {
    approval_authorized(request) || write_token().is_some_and(|tok| bearer_authorized(request, &tok))
}

/// What `GET /proposals` answers without a credential in governed mode.
const QUEUE_CLOSED: &str = "unauthorized: in governed mode the proposal queue is read with \
    VEJAS_TOKEN (Authorization: Bearer) or the approval token (X-Approval-Token) (ADR-0045)";

/// Does the request carry a valid `Authorization: Bearer <token>`? Constant-time.
fn bearer_authorized(request: &tiny_http::Request, token: &str) -> bool {
    request.headers().iter().any(|h| {
        h.field.equiv("authorization")
            && h.value
                .as_str()
                .strip_prefix("Bearer ")
                .map(|t| ct_eq(t, token))
                .unwrap_or(false)
    })
}

/// GET/HEAD are reads (left open by the write gate); every other verb is a
/// mutation. The one exception — a read-method /api flow that emits — is a bus
/// write and is gated in the /api branch, not here (Finding A: gate on "writes",
/// not on the POST verb; `api "DELETE /x"` and an emitting `api "GET /x"` mutate).
fn is_read_method(m: &tiny_http::Method) -> bool {
    matches!(m, tiny_http::Method::Get | tiny_http::Method::Head)
}

/// Submit a proposal (ADR-0024): an agent proposes a mutation, pinned to the
/// baseline its evidence saw. `payload` must carry `file`.
fn submit_proposal(
    root: &Path,
    kind: &str,
    payload: Value,
    author: &str,
    evidence: Value,
) -> Result<Value, String> {
    if !proposals::known(kind) {
        return Err("kind must be set_literal or version".into());
    }
    let mut payload = payload;
    let named = payload["file"].as_str().ok_or("payload.file required")?;
    // kept under the name the runtime gives the file, however it is spelled
    if let Some(name) = proposal_name(root, named) {
        payload["file"] = json!(name);
    }
    let file = payload["file"].as_str().unwrap_or_default().to_string();
    if kind == "version" {
        code_within("the candidate", payload["candidate"].as_str().unwrap_or_default())?;
    }
    let clustered = cluster::clustered();
    // the approval would be refused (`decide_proposal`): say so now, before a
    // human reads the proposal
    proposal_refusal(root, kind, &payload, clustered)?;
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    // what approving writes, against what it replaces: the change a person
    // reads before approving it, refused when it is too big to read
    let target = proposal_target(&js, root, &file, clustered)?;
    let after = proposed_source(kind, &payload, &target.before)?;
    let change = review::of(kind, &file, &target.before, &after)?.json(kind, &file);
    let store = proposals::open_store(&js).ok_or("proposal store unavailable")?;
    let fields = json!({
        "kind": kind, "payload": payload, "author": author, "baseline": target.baseline,
        "evidence": evidence, "change": change,
    });
    let fields = fields.as_object().cloned().unwrap_or_default();
    let rec = proposals::submit(&store, &proposals::bounds(), fields, now_secs())?;
    emit_proposal_event(&js, "submitted", &rec);
    Ok(rec)
}

/// List the queue (ADR-0024), each pending record checked first by the rules
/// of its kind, so that the queue never shows as approvable what approving
/// would refuse (`reconcile`).
fn reconcile_and_list(root: &Path) -> Result<Vec<Value>, String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = proposals::open_store(&js).ok_or("proposal store unavailable")?;
    let bounds = proposals::bounds();
    let listed = proposals::list(&store).map_err(|e| format!("the proposal queue could not be listed: {e}"))?;
    Ok(listed.into_iter().map(|stored| reconcile(&store, &js, root, &bounds, stored)).collect())
}

/// A record as the queue is listed with it. A pending one expires, audited
/// and announced, when:
/// - its kind is not one this release knows (ADR-0045 point 8);
/// - it waited past its wait, half the age the bucket keeps it;
/// - for a change, `set_literal` or `version`: the rules refuse its file now,
///   the source it was made against moved (a deploy or another promote), or
///   it carries no change shown. These are checked under its file's lock,
///   the record read again under it: a decision on its file runs to its end
///   first.
///
/// An expiry that loses to a decision made since leaves what that decision
/// wrote, and that is shown.
fn reconcile(
    store: &bus::Kv,
    js: &bus::JetStream,
    root: &Path,
    bounds: &proposals::Bounds,
    stored: proposals::Stored,
) -> Value {
    if stored.status() != "pending" {
        return stored.record;
    }
    let expire = |read: &proposals::Stored, reason: &str, why: Value| {
        expire_with(store, js, read, reason, why)
            .ok()
            .or_else(|| proposals::read(store, read.id()).ok().flatten().map(|now| now.record))
            .unwrap_or_else(|| read.record.clone())
    };
    let kind = stored.kind().to_string();
    if !proposals::known(&kind) {
        let why = unknown_kind(&kind);
        return expire(&stored, &why, json!({"refused": why}));
    }
    let file = stored.record["payload"]["file"].as_str().unwrap_or("").to_string();
    let lock = decision_lock(root, &file);
    let _decision = lock.lock().unwrap_or_else(|e| e.into_inner());
    let read = match proposals::read(store, stored.id()) {
        Ok(Some(read)) => read,
        _ => return stored.record,
    };
    if read.status() != "pending" {
        return read.record;
    }
    let now = now_secs();
    if read.past_wait(bounds, now) {
        let why = json!({"waited_secs": now.saturating_sub(read.created_at()), "ttl_secs": bounds.ttl_secs()});
        return expire(&read, &waited(bounds), why);
    }
    if let Err(why) = proposal_refusal(root, &kind, &read.record["payload"], cluster::clustered()) {
        return expire(&read, &why, json!({"refused": why}));
    }
    let current = effective_source_hash(js, root, &file).unwrap_or_default();
    if !current.is_empty() && current != read.record["baseline"].as_str().unwrap_or("") {
        let why = json!({"baseline_was": read.record["baseline"], "baseline_now": current});
        return expire(&read, BASELINE_MOVED, why);
    }
    if read.record.get("change").is_none() {
        return expire(&read, UNSHOWN, json!({"refused": UNSHOWN}));
    }
    read.record
}

/// The queue's bucket, for as long as the runtime runs (ADR-0045 point 8):
/// its bounds first, given to a bucket an earlier release made too, then each
/// `sweep_every` the sweep (`sweep_queue`): the pending records that waited
/// past their wait expired, and the claims older than their life resolved,
/// audited and announced, before the bucket drops them. Every instance
/// looks: the compare-and-set lets one move a record, and audit it, once.
fn proposal_queue(root: &Path) {
    let bounds = proposals::bounds();
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let mut bounded = false;
    let mut said = None;
    while RUNNING.load(Ordering::SeqCst) {
        if let Ok(js) = bus::connect(&url).map(|nc| nc.jetstream()) {
            if !bounded {
                match proposals::put_bounds(&js, &bounds) {
                    Ok(size) => {
                        bounded = true;
                        say_queue_bounds(&bounds, size);
                        if let Some(said) = short_age(&bounds) {
                            eprintln!("{said}");
                        }
                        let sent = SystemTime::now();
                        if let Ok(Some(bus)) = js.stream_clock(&format!("KV_{}", proposals::BUCKET)) {
                            if let Some(said) = clock_ahead(sent, bus, &bounds) {
                                eprintln!("{said}");
                            }
                        }
                    }
                    Err(e) if said.as_ref() != Some(&e) => {
                        eprintln!("[vejas] the proposal queue's bucket did not take its bounds: {e}; trying again");
                        said = Some(e);
                    }
                    Err(_) => {}
                }
            }
            if bounded {
                if let Some(store) = proposals::open_store(&js) {
                    sweep_queue(&store, &js, root, &bounds);
                }
            }
        }
        let every = if bounded { bounds.sweep_every() } else { Duration::from_secs(2) };
        let until = Instant::now() + every;
        while RUNNING.load(Ordering::SeqCst) && Instant::now() < until {
            thread::sleep(Duration::from_millis(200).min(every));
        }
    }
}

/// Resolve a claim older than its life (ADR-0045 point 8): the approval that
/// made it did not record its outcome, as when its instance stopped, or the
/// bus refused the write, or did not answer it. What the change became says
/// what happened (`claim_outcome`): the record becomes `approved` when the
/// file runs it, "found applied", or ran it and it was replaced since, "found
/// applied, replaced since", and `failed` otherwise, "not applied", once no
/// write of the approval can land any more. Nothing applies the change again.
/// The fence the sweep writes for that is named in the audit before it is
/// written (`proposal-fencing`, its `write` the name the fence carries), and
/// when the audit refuses that record, no fence is written. The audit names
/// the resolution's write before it is sent (`proposal-resolving`, which
/// names the fence, this sweep's or an earlier one's, `fence`), and once the
/// record is known to have moved it is audited (`proposal-resolved`) and
/// announced. A claim whose record, file or version this instance cannot
/// read, or whose fence the audit refused, waits for the next sweep, and the
/// log says why.
fn resolve_claim(store: &bus::Kv, js: &bus::JetStream, root: &Path, bounds: &proposals::Bounds, stored: &proposals::Stored) {
    let id = stored.id();
    let lock = decision_lock(root, stored.record["payload"]["file"].as_str().unwrap_or(""));
    let _decision = lock.lock().unwrap_or_else(|e| e.into_inner());
    let read = match proposals::read(store, id) {
        Ok(Some(read)) => read,
        Ok(None) => return,
        Err(e) => {
            eprintln!("[vejas] proposal {id}: the sweep could not read it ({e}): its claim waits for the next sweep");
            return;
        }
    };
    let now = now_secs();
    if !read.claim_stale(bounds, now) {
        return;
    }
    let by = read.record["decided_by"].as_str().unwrap_or("?").to_string();
    let on = read.record["claimed_on"].as_str().unwrap_or("?").to_string();
    // the fence this sweep may write, named in the audit first
    let fence = proposals::write_id();
    let mut name = |key: &str| {
        let record = json!({
            "ts": now_secs(), "actor": "sweep", "kind": "proposal-fencing", "proposal": id, "write": fence,
            "file": read.record["payload"]["file"], "key": key, "version_at": read.record["version_at"],
            "claim": read.record["write_id"], "claimed_by": by, "claimed_on": on, "claimed_at": read.record["decided_at"],
        });
        connectors::to_audit(js, "proposals", &record)
            .map_err(|e| format!("the audit refused the record of the fence it would write ({e}), so it wrote none"))
    };
    let found = match claim_outcome(js, root, &read.record, &fence, &mut name) {
        Ok(found) => found,
        Err(e) => {
            eprintln!(
                "[vejas] proposal {id}: the sweep could not tell what became of the change it carries ({e}): its \
                 claim waits for the next sweep"
            );
            return;
        }
    };
    let (status, said, became) = match found {
        versions::Landed::Runs => ("approved", "found applied", "is what the file runs now"),
        versions::Landed::Replaced => ("approved", "found applied, replaced since", "was written, and replaced since"),
        versions::Landed::Not { .. } if read.record["writes"] == "version" => {
            ("failed", "not applied", "was not written, and its write can no longer land")
        }
        versions::Landed::Not { .. } => ("failed", "not applied", "is not what the file runs now"),
    };
    // the fence over the write the approval read: this sweep's, or an
    // earlier one's that stopped before it recorded the outcome
    let (named, fenced) = match &found {
        versions::Landed::Not { fence, fenced } => (fence.clone(), *fenced),
        _ => (None, false),
    };
    let why = format!(
        "outcome unknown: the approval {by} made on {on} did not record its outcome within {} s. {said}: the \
         change it carries {became}. Nothing applies it again: the audit and the flow's versions say the rest",
        bounds.claim_secs(),
    );
    let write = proposals::write_id();
    let mut record = json!({
        "ts": now, "actor": "sweep", "kind": "proposal-resolving", "proposal": id, "write": write, "status": status,
        "resolved": said, "claimed_by": by, "claimed_on": on, "claimed_at": read.record["decided_at"],
        "applies": read.record["applies"], "fence": named, "fenced": fenced, "reason": why,
    });
    if let Err(e) = connectors::to_audit(js, "proposals", &record) {
        eprintln!("[vejas] proposal {id}: the audit refused the record of its resolution ({e}): its claim waits for the next sweep");
        return;
    }
    let mut fields = serde_json::Map::new();
    fields.insert("resolved".into(), json!(said));
    fields.insert("resolved_at".into(), json!(now));
    fields.insert("reason".into(), proposals::note(&why));
    match proposals::transition_as(store, &read, status, fields, &write) {
        Ok(moved) => {
            record["kind"] = json!("proposal-resolved");
            audit_proposal(js, &record);
            emit_proposal_event(js, status, &moved.record);
        }
        // another sweep, or the approval, moved it first
        Err(proposals::Unmoved::Refused(_)) => {}
        Err(proposals::Unmoved::Unknown(e)) => eprintln!(
            "[vejas] {e}: the audit names the resolution's write ({write}), and the next sweep reads the claim again"
        ),
    }
}

/// What became of the change a claim carries (ADR-0045 point 8). Where its
/// approval writes a version (`writes`), what `versions::landed` reads over
/// the write the approval read (`version_at`), fencing the write it may land
/// still with a fence named `fence`, which `name` names in the audit first.
/// Otherwise, and for a claim of a release before that carries neither,
/// whether the file runs it. An error when what that takes cannot be read,
/// or the audit refuses the fence's record.
fn claim_outcome(
    js: &bus::JetStream,
    root: &Path,
    record: &Value,
    fence: &str,
    name: &mut dyn FnMut(&str) -> Result<(), String>,
) -> Result<versions::Landed, String> {
    let applies = record["applies"].as_str().ok_or("the claim names no change")?;
    let file = record["payload"]["file"].as_str().ok_or("the claim names no file")?;
    let (path, rel) = proposal_file(root, file, cluster::clustered())?;
    let file_src = fs::read_to_string(&path).map_err(|e| format!("{file}: {e}"))?;
    let store = || versions::open_store(js).ok_or_else(|| "the version store is unavailable".to_string());
    if let (Some("version"), Some(rel)) = (record["writes"].as_str(), &rel) {
        return versions::landed(&store()?, rel, &file_src, applies, record["version_at"].as_u64(), fence, name);
    }
    let runs = match rel {
        Some(rel) => versions::resolve_source_strict(&store()?, &rel, &file_src)?,
        None => file_src,
    };
    Ok(if versions::hash_content(&runs) == applies {
        versions::Landed::Runs
    } else {
        versions::Landed::Not { fence: None, fenced: false }
    })
}

/// What the queue's bucket holds when the runtime starts, and what it keeps.
fn say_queue_bounds(bounds: &proposals::Bounds, size: bus::KvSize) {
    let max = size.max_bytes.unwrap_or(bounds.max_bytes);
    eprintln!(
        "[vejas] proposal queue {}: {} of {max} bytes held, {} kept for decisions; a record kept {} s, \
         a pending one expires after {} s, a claim is resolved after {} s; at most {} wait at once",
        proposals::BUCKET,
        size.bytes,
        bounds.reserve(),
        bounds.max_age_secs,
        bounds.ttl_secs(),
        bounds.claim_secs(),
        bounds.pending_max,
    );
    if size.bytes > max {
        eprintln!(
            "[vejas] the proposal queue's bucket holds more than its {max} bytes: it takes no write, a \
             decision's included, until older records leave it ({} s after their last change), or \
             VEJAS_PROPOSALS_MAX_BYTES is raised",
            bounds.max_age_secs
        );
    } else if size.bytes.saturating_add(bounds.reserve()) > max {
        eprintln!(
            "[vejas] the proposal queue's bucket keeps less than its reserve free: it takes the \
             decisions, and no submission until older records leave it"
        );
    }
}

/// What the runtime says at start when the queue keeps a record less than two
/// minutes (VEJAS_PROPOSALS_MAX_AGE_SECS): a claim lives less than a minute
/// then, and an approval comes to its write within half of it, while one
/// write on a slow bus takes 5 s and more (ADR-0045 point 8).
fn short_age(bounds: &proposals::Bounds) -> Option<String> {
    (bounds.max_age_secs < 120).then(|| {
        format!(
            "[vejas] VEJAS_PROPOSALS_MAX_AGE_SECS is {} s, under 120: a claim lives {} s, an approval refuses to \
             write past half of it, and one write on a slow bus takes 5 s and more. Keep it at 120 or more \
             outside tests",
            bounds.max_age_secs,
            bounds.claim_secs()
        )
    })
}

/// How far this host's clock may run ahead of the bus's before the runtime
/// says so at start (`clock_ahead`).
const CLOCK_SLACK: Duration = Duration::from_secs(2);

/// What the runtime says at start when this host's clock, read as it asked
/// the bus for its time (`sent`), is ahead of the bus's (`bus`) by
/// `CLOCK_SLACK` or more (ADR-0045 point 8): the queue reads the age of a
/// record, a claim's included, as this clock's now against the time the bus
/// stamped on it, so that here a record looks older than it is, by as much.
fn clock_ahead(sent: SystemTime, bus: SystemTime, bounds: &proposals::Bounds) -> Option<String> {
    let ahead = sent.duration_since(bus).ok().filter(|ahead| *ahead >= CLOCK_SLACK)?;
    Some(format!(
        "[vejas] this host's clock is {:.1} s ahead of the bus's: the queue reads a record's age by this clock \
         against the time the bus stamped on it, so here a pending proposal expires, and a claim is resolved, \
         that much early. A claim lives {} s. Set the clocks right (NTP)",
        ahead.as_secs_f64(),
        bounds.claim_secs()
    ))
}

/// The queue's sweep (ADR-0045 point 8): the pending records that waited past
/// their wait expire, and the claims older than their life are resolved
/// (`resolve_claim`), each under its file's lock and read again under it.
/// Every kind waits as long: a record of a kind this release does not know
/// expires at once when it is listed or decided, and one no one lists expires
/// here, audited, before the bucket drops it.
fn sweep_queue(store: &bus::Kv, js: &bus::JetStream, root: &Path, bounds: &proposals::Bounds) {
    let Ok(listed) = proposals::list(store) else { return };
    for stored in listed {
        let now = now_secs();
        if stored.claim_stale(bounds, now) && proposals::known(stored.kind()) {
            resolve_claim(store, js, root, bounds, &stored);
            continue;
        }
        if !stored.past_wait(bounds, now) {
            continue;
        }
        let lock = decision_lock(root, stored.record["payload"]["file"].as_str().unwrap_or(""));
        let _decision = lock.lock().unwrap_or_else(|e| e.into_inner());
        let now = now_secs();
        if let Ok(Some(read)) = proposals::read(store, stored.id()) {
            if read.past_wait(bounds, now) {
                let why = json!({"waited_secs": now.saturating_sub(read.created_at()), "ttl_secs": bounds.ttl_secs()});
                let _ = expire_with(store, js, &read, &waited(bounds), why);
            }
        }
    }
}

/// Write what an approved proposal was shown to write, `after` in place of
/// `target.before` (ADR-0024), where the source it replaces comes from: in a
/// cluster, or for a flow that runs a version, a version of the flow
/// (ADR-0021), forked from its file; otherwise the file, whole, which is then
/// reloaded. A literal's change is also audited as a promote (ADR-0018). The
/// caller has checked the baseline and the change shown, and holds the
/// file's `decision_lock`.
fn apply_approved(
    registry: &Registry,
    js: &bus::JetStream,
    root: &Path,
    proposal: &Value,
    target: &Target,
    after: &str,
    actor: &str,
) -> Result<Value, versions::NotWritten> {
    let kind = proposal["kind"].as_str().unwrap_or("");
    let payload = &proposal["payload"];
    let file = payload["file"].as_str().ok_or("payload.file")?;
    let literal = match kind {
        "set_literal" => {
            let name = payload["name"].as_str().ok_or("payload.name")?;
            let key = payload["key"].as_str().unwrap_or("-");
            Some((name, key, vjs::get_literal(&target.before, name, key).unwrap_or(Value::Null)))
        }
        "version" => None,
        other => return Err(format!("unknown proposal kind {other:?}").into()),
    };
    let result = if cluster::clustered() || target.runs_version {
        let rel = target.rel.as_deref().ok_or("clustered: a proposal takes a flow's file")?;
        let store = versions::open_store(js).ok_or("version store unavailable")?;
        let unit = flow_proc_name(&target.path);
        let parent = versions::hash_content(&target.file_src);
        // over the version the change was read against: of two approvals of
        // one flow on two instances, one writes (ADR-0045 point 6)
        let record = versions::version_record(rel, &unit, after, &parent, actor, now_secs());
        versions::put_version_if(&store, &record, target.version_at)?;
        match literal {
            Some(_) => json!({"ok": true, "versioned": true, "flow": unit, "parent": parent}),
            None => json!({"ok": true, "versioned": true, "flow": unit}),
        }
    } else {
        write_whole(&target.path, after)?;
        let _ = reload(registry, root);
        match &literal {
            Some((name, key, _)) => json!({"ok": true, "file": file, "name": name, "key": key}),
            None => json!({"ok": true, "file": file, "written": true}),
        }
    };
    if let Some((name, key, before)) = literal {
        record_promote(root, file, name, key, &before, &payload["value"], actor);
    }
    Ok(result)
}

/// Why a decision or a promote was refused, and the status the route answers
/// it with: 422 when the proposal or its change refuses it, 503 when the bus
/// did not take a write that comes first, or did not say what became of one.
struct Refused(u16, String);

impl From<Refused> for String {
    fn from(refused: Refused) -> String {
        refused.1
    }
}

impl From<String> for Refused {
    fn from(why: String) -> Refused {
        Refused(422, why)
    }
}

impl From<&str> for Refused {
    fn from(why: &str) -> Refused {
        Refused(422, why.to_string())
    }
}

/// Approve or reject a proposal (ADR-0024). An approval names the change the
/// person read, `shown`, the SHA-256 of its text (`review`). It re-checks at
/// execution: the rules, the baseline (TOCTOU: a race with a deploy or a
/// promote resolves to `expired`, never to landing a change the evidence
/// never saw), and the change approving makes now against the one shown. A
/// mismatch expires the proposal, audited. Then it claims the proposal, moving
/// it to `approving` by a compare-and-set on the revision the checks read
/// (ADR-0045 point 6): of two approvals, on this instance or another, one
/// claims it and the other is refused with what it became. The claim names the
/// source the file runs once the change is applied (`applies`).
///
/// The approval is audited before anything is written, `proposal-approving`,
/// and that record names the write that claims the proposal (`write`, the
/// claim's `write_id`): when the audit refuses it, nothing moves, and the
/// proposal stays pending (503, ADR-0045 point 8). It writes within half the
/// claim's life, since past it the sweep may resolve the claim
/// (`resolve_claim`). A write that fails is read back before the outcome is
/// recorded: one that landed with its answer lost is found applied. A version
/// write the bus did not answer, whose change does not run yet, may land
/// still, later: the answer is 503, and the claim waits for the sweep. Then
/// the outcome is audited, `proposal-approved` or `proposal-failed`, naming
/// the write that records it, and recorded, `approved`, or `failed` with the
/// reason. When the audit refuses that record, the record stays claimed, and
/// the sweep records what became of the change. `decided_by` is the approval
/// channel, or the actor the auth proxy names.
fn decide_proposal(
    registry: &Registry,
    root: &Path,
    id: &str,
    approve: bool,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = proposals::open_store(&js).ok_or("proposal store unavailable")?;
    let first = proposals::read(&store, id)?.ok_or("proposal not found")?;
    // a kind of a later release: this one has none of its checks, so it
    // expires, as when it is listed (ADR-0045 point 8)
    if !proposals::known(first.kind()) {
        if first.status() != "pending" {
            return Err(format!("proposal already {}", first.record["status"]).into());
        }
        let why = unknown_kind(first.kind());
        return Err(refused_expired(&store, &js, &first, &why, json!({"refused": why}), why.clone()).into());
    }
    // the checks, the change, the claim, the write and the outcome under the
    // file's lock, and the proposal read under it: a decision made while this
    // one waited stands
    let file = first.record["payload"]["file"].as_str().unwrap_or("").to_string();
    let lock = decision_lock(root, &file);
    let _decision = lock.lock().unwrap_or_else(|e| e.into_inner());
    let read = proposals::read(&store, id)?.ok_or("proposal not found")?;
    if read.status() != "pending" {
        return Err(format!("proposal already {}", read.record["status"]).into());
    }
    let bounds = proposals::bounds();
    let now = now_secs();
    if read.past_wait(&bounds, now) {
        let why = waited(&bounds);
        let audit = json!({"waited_secs": now.saturating_sub(read.created_at()), "ttl_secs": bounds.ttl_secs()});
        return Err(refused_expired(&store, &js, &read, &why, audit, why.clone()).into());
    }
    if !approve {
        return reject(&store, &js, &read, decided_by, now);
    }
    // the rules as they stand: a proposal queued before one changed expires
    let kind = read.kind().to_string();
    let clustered = cluster::clustered();
    if let Err(why) = proposal_refusal(root, &kind, &read.record["payload"], clustered) {
        return Err(refused_expired(&store, &js, &read, &why, json!({"refused": why}), why.clone()).into());
    }
    if read.record.get("change").is_none() {
        return Err(refused_expired(&store, &js, &read, UNSHOWN, json!({"refused": UNSHOWN}), UNSHOWN.into()).into());
    }
    let Some(shown) = shown.filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())) else {
        return Err("an approval carries diff_sha256, the SHA-256 of the change the person read \
            (ADR-0024): the proposal stays pending"
            .into());
    };
    // TOCTOU: the baseline must not have moved since the evidence was gathered.
    let file = read.record["payload"]["file"].as_str().ok_or("payload.file")?;
    let target = proposal_target(&js, root, file, clustered)?;
    if target.baseline != read.record["baseline"].as_str().unwrap_or("") {
        let why = json!({"baseline_was": read.record["baseline"], "baseline_now": target.baseline});
        let answer = "baseline changed since the proposal was made — expired, re-propose".to_string();
        return Err(refused_expired(&store, &js, &read, BASELINE_MOVED, why, answer).into());
    }
    // the change approving makes now, against the one the person read
    let made = proposed_source(&kind, &read.record["payload"], &target.before)
        .and_then(|after| review::of(&kind, file, &target.before, &after).map(|change| (after, change)));
    let (after, change) = match made {
        Ok(made) => made,
        Err(why) => return Err(refused_expired(&store, &js, &read, &why, json!({"refused": why}), why.clone()).into()),
    };
    let digest = change.sha256(&kind, file);
    if !shown.eq_ignore_ascii_case(&digest) {
        let refused = "the change approved is not the change approving makes";
        let why = json!({
            "refused": refused, "diff_sha256_approved": shown, "diff_sha256_now": digest, "decided_by": decided_by,
        });
        let answer = "the change approved is not the change approving makes now, so the proposal \
            expired: it has to be proposed again, and read again";
        return Err(refused_expired(&store, &js, &read, refused, why, answer.into()).into());
    }
    // what it writes, audited before anything is written, and named by the
    // write that claims the proposal: the audit outlives the queue. When the
    // audit refuses the record, nothing moves
    let applies = versions::hash_content(&after);
    let writes = if clustered || target.runs_version { "version" } else { "file" };
    let write = proposals::write_id();
    let intent = json!({
        "ts": now_secs(), "actor": decided_by, "kind": "proposal-approving", "proposal": id, "write": write,
        "file": file, "diff_sha256": digest, "baseline": target.baseline, "applies": applies, "writes": writes,
        "version_at": target.version_at, "claimed_on": lease::instance_id(),
    });
    if let Err(e) = connectors::to_audit(&js, "proposals", &intent) {
        eprintln!("[vejas] proposal {id}: the audit refused the record of its approval ({e}): nothing was written");
        return Err(Refused(503, format!(
            "nothing was written: the audit refused the record of the approval ({e}). The proposal stays pending"
        )));
    }
    // the claim: one approval moves it, on this instance or another. It names
    // the source the file runs once the change is applied, where the change
    // is written and over which write of the flow's version, for the sweep
    // that resolves a claim its approval never finished
    let mut claim = proposals::decided(Some(decided_by), now);
    claim.insert("applies".into(), json!(applies));
    claim.insert("claimed_on".into(), json!(lease::instance_id()));
    claim.insert("writes".into(), json!(writes));
    claim.insert("version_at".into(), json!(target.version_at));
    let claiming = Instant::now();
    let claimed = match proposals::transition_as(&store, &read, "approving", claim, &write) {
        Ok(claimed) => claimed,
        Err(proposals::Unmoved::Refused(e)) => return Err(e.into()),
        // nothing is written under a claim not known to be made: if it lands,
        // the sweep finds the change not applied
        Err(proposals::Unmoved::Unknown(e)) => {
            eprintln!("[vejas] {e}: nothing is written under the claim");
            return Err(Refused(503, format!(
                "{e}. Nothing was written under the claim: if it lands, the sweep records the proposal as not \
                 applied once the claim is older than {} s. The audit names the claim's write ({write})",
                bounds.claim_secs()
            )));
        }
    };
    // what the sweep does with a claim whose outcome is not recorded
    let waits = format!("the sweep records what became of it once its claim is older than {} s", bounds.claim_secs());
    // within half the claim's life, by this host's clock: past its life, the
    // sweep may resolve the claim, and a write takes its timeouts
    let young = Duration::from_secs(bounds.claim_secs()) / 2;
    if claiming.elapsed() >= young {
        let why = format!(
            "not applied: the approval came to its write {young:?} or more after its claim, half the life of \
             a claim, past which the sweep may resolve it"
        );
        return Err(match fail_claim(&store, &js, &claimed, decided_by, &digest, &why) {
            Ok(()) => Refused(503, format!("approving wrote nothing, {why}. The proposal failed: it has to be proposed again")),
            Err(not) => Refused(503, format!("approving wrote nothing, {why}. {not}: {waits}")),
        });
    }
    let applied = match apply_approved(registry, &js, root, &read.record, &target, &after, decided_by) {
        Ok(result) => Ok(result),
        // an error can hide a write that landed, its answer lost: what the
        // file runs says, before anything is recorded
        Err(not) => match (applied_now(&js, root, &claimed.record), not) {
            (Some(true), not) => Ok(json!({"ok": true, "found": "applied", "error": not.to_string()})),
            (Some(false), versions::NotWritten::Refused(e)) => Err(e),
            // no answer came: the version may land still, later, so what the
            // file runs now does not say, and the claim waits for the sweep
            (Some(false), versions::NotWritten::Unanswered(e)) => {
                eprintln!("[vejas] proposal {id}: {e}: it stays approving");
                return Err(Refused(503, format!(
                    "approving sent the change, and {e}. The proposal stays approving, and the sweep records \
                     what runs once its claim is older than {} s",
                    bounds.claim_secs()
                )));
            }
            (None, not) => {
                eprintln!("[vejas] proposal {id}: {not}, and what the file runs was not read: it stays approving");
                return Err(Refused(503, format!(
                    "approving met an error: {not}. What the file runs could not be read, so the proposal stays \
                     approving, and the sweep records what runs once its claim is older than {} s",
                    bounds.claim_secs()
                )));
            }
        },
    };
    match applied {
        Ok(result) => {
            // the change applied, audited before it is recorded, and named by
            // the write that records it: when the audit refuses the record,
            // the claim waits for the sweep, which finds the change applied
            let write = proposals::write_id();
            let outcome = json!({
                "ts": now_secs(), "actor": decided_by, "kind": "proposal-approved", "proposal": id,
                "write": write, "diff_sha256": digest, "applied": result,
            });
            if let Err(e) = connectors::to_audit(&js, "proposals", &outcome) {
                eprintln!("[vejas] proposal {id} was applied, and the audit refused the record of its outcome ({e}): its claim waits for the sweep");
                let outcome = format!("applied, and the audit refused the record of its outcome ({e}): {waits}");
                return Ok(json!({"ok": true, "proposal": claimed.record, "applied": result, "outcome": outcome}));
            }
            let applied = [("applied".to_string(), proposals::bounded(result.clone()))].into_iter().collect();
            match proposals::transition_as(&store, &claimed, "approved", applied, &write) {
                Ok(approved) => {
                    emit_proposal_event(&js, "approved", &approved.record);
                    Ok(json!({"ok": true, "proposal": approved.record, "applied": result}))
                }
                Err(e) => {
                    eprintln!("[vejas] proposal {id} was applied, and its outcome was not recorded: {e}");
                    let outcome = format!("applied, and its outcome was not recorded ({e}): {waits}");
                    Ok(json!({"ok": true, "proposal": claimed.record, "applied": result, "outcome": outcome}))
                }
            }
        }
        Err(e) => match fail_claim(&store, &js, &claimed, decided_by, &digest, &e) {
            Ok(()) => Err(format!("approving wrote nothing: {e}. The proposal failed: it has to be proposed again").into()),
            Err(not) => Err(Refused(503, format!("approving wrote nothing: {e}. {not}: {waits}"))),
        },
    }
}

/// Reject a pending proposal read as `read` (ADR-0024). The audit names the
/// rejection's write before it is sent (`proposal-rejecting`), so that one
/// that lands after its answer was lost, or never came, is named; when the
/// audit refuses that record, nothing is written (503). Once the record is
/// known to have moved, the rejection is audited (`proposal-rejected`) and
/// announced. A write whose answer never came, the record read back as it
/// was, may land still, later: the answer says so (503), and the listing
/// shows what the record became.
fn reject(
    store: &bus::Kv,
    js: &bus::JetStream,
    read: &proposals::Stored,
    decided_by: &str,
    now: u64,
) -> Result<Value, Refused> {
    let id = read.id();
    let write = proposals::write_id();
    let mut record = json!({"ts": now, "actor": decided_by, "kind": "proposal-rejecting", "proposal": id, "write": write});
    if let Err(e) = connectors::to_audit(js, "proposals", &record) {
        return Err(Refused(503, format!(
            "nothing was rejected: the audit refused the record of the rejection ({e}). The proposal stays pending"
        )));
    }
    match proposals::transition_as(store, read, "rejected", proposals::decided(Some(decided_by), now), &write) {
        Ok(rejected) => {
            record["kind"] = json!("proposal-rejected");
            audit_proposal(js, &record);
            emit_proposal_event(js, "rejected", &rejected.record);
            Ok(rejected.record)
        }
        Err(proposals::Unmoved::Refused(e)) => Err(e.into()),
        Err(proposals::Unmoved::Unknown(e)) => {
            eprintln!("[vejas] {e}: the audit names the rejection's write ({write})");
            Err(Refused(503, format!(
                "{e}. The audit names the rejection's write ({write}): read the proposal again before deciding it"
            )))
        }
    }
}

/// Record a claimed approval that wrote nothing as failed, with `why`:
/// audited first (`proposal-failed`), naming the write that moves the record
/// from its claim, then moved, and announced. When the audit refuses that
/// record, nothing moves: the claim waits for the sweep, which records what
/// became of the change, its own record audited first (`resolve_claim`). A
/// record moved since, by the sweep, keeps what it became. Err says why the
/// failure was not recorded, and the log says so too.
fn fail_claim(
    store: &bus::Kv,
    js: &bus::JetStream,
    claimed: &proposals::Stored,
    decided_by: &str,
    digest: &str,
    why: &str,
) -> Result<(), String> {
    let write = proposals::write_id();
    let record = json!({
        "ts": now_secs(), "actor": decided_by, "kind": "proposal-failed", "proposal": claimed.id(),
        "write": write, "diff_sha256": digest, "error": why,
    });
    if let Err(e) = connectors::to_audit(js, "proposals", &record) {
        eprintln!(
            "[vejas] proposal {}: the audit refused the record of its failure ({e}): its claim waits for the sweep",
            claimed.id()
        );
        return Err(format!("The audit refused the record of its failure ({e}), so the proposal stays approving"));
    }
    let reason = [("reason".to_string(), proposals::note(why))].into_iter().collect();
    match proposals::transition_as(store, claimed, "failed", reason, &write) {
        Ok(failed) => {
            emit_proposal_event(js, "failed", &failed.record);
            Ok(())
        }
        Err(e) => {
            eprintln!("[vejas] proposal {} failed, and its outcome was not recorded: {e}", claimed.id());
            Err(format!("Its failure was not recorded ({e})"))
        }
    }
}

/// Whether the change a claim carries runs now (ADR-0045 point 8): true when
/// the source its file runs is the one the claim names (`applies`), false
/// when it is another, None when it cannot be read. A read of the version
/// store that fails is None, never the file without its version.
fn applied_now(js: &bus::JetStream, root: &Path, record: &Value) -> Option<bool> {
    let applies = record["applies"].as_str()?;
    let file = record["payload"]["file"].as_str()?;
    let (path, rel) = proposal_file(root, file, cluster::clustered()).ok()?;
    let file_src = fs::read_to_string(&path).ok()?;
    let runs = match rel {
        Some(rel) => versions::resolve_source_strict(&versions::open_store(js)?, &rel, &file_src).ok()?,
        None => file_src,
    };
    Some(versions::hash_content(&runs) == applies)
}

const DLQ_HUMAN_ACT: &str = "approval required: replaying or discarding dead letters is a human \
    action in governed mode: the panel, or X-Approval-Token (ADR-0024)";

/// Replaying or discarding dead letters in governed mode. No proposal carries
/// them, so they sit on the human credential:
/// a replay re-runs side effects, and a purge destroys what the agent would be
/// judged on. A dead letter is also untrusted content the agent reads, so these
/// are the last things it should be able to reach.
fn dlq_agent_gate() -> Result<(), String> {
    if require_approval() {
        Err(DLQ_HUMAN_ACT.into())
    } else {
        Ok(())
    }
}

/// The same rule on the HTTP door, where the human can present the credential.
fn dlq_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    if !require_approval() || approval_authorized(request) {
        return Ok(());
    }
    if request.headers().iter().any(|h| h.field.equiv("x-approval-token")) {
        return Err((401, "unauthorized: X-Approval-Token required".into()));
    }
    Err((409, DLQ_HUMAN_ACT.into()))
}

const HOLD_HUMAN_ACT: &str = "approval required: releasing a held message or probing its system \
    is a human action in governed mode: the panel, or X-Approval-Token (ADR-0024, ADR-0040)";

/// Releasing a held message, or probing now (ADR-0040, point 5): human acts in
/// governed mode, as a DLQ replay is.
fn hold_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    human_http_gate(request, HOLD_HUMAN_ACT)
}

const PROBE_HUMAN_ACT: &str = "approval required: testing a connector reaches its system, and a \
    probe can act there (an http-out probe POSTs its TEST_BODY, an exec probe runs its CMD): a \
    human action in governed mode: the panel, or X-Approval-Token (ADR-0024)";

/// Testing a connector (`POST /connectors/test`): its probe reaches the
/// system, as probing a held message does, so it is a human act in governed
/// mode too.
fn probe_http_gate(request: &tiny_http::Request) -> Result<(), (u16, String)> {
    human_http_gate(request, PROBE_HUMAN_ACT)
}

/// A door that is the human's in governed mode: open outside it, and in it
/// only to the approval credential. A wrong credential is 401, none is 409
/// with `why`.
fn human_http_gate(request: &tiny_http::Request, why: &str) -> Result<(), (u16, String)> {
    if !require_approval() || approval_authorized(request) {
        return Ok(());
    }
    if request.headers().iter().any(|h| h.field.equiv("x-approval-token")) {
        return Err((401, "unauthorized: X-Approval-Token required".into()));
    }
    Err((409, why.into()))
}

/// Release the message a flow holds, or have it probe now (ADR-0040, point 5),
/// recorded in the audit with who asked. The act is answered once the flow
/// took it: a hold that ended meanwhile, or a flow that holds nothing here,
/// answers 409 (in a cluster another instance may hold it), and nothing is
/// recorded. An act the audit could not record is answered 500, as taken.
fn hold_act(registry: &Registry, flow: Option<&str>, release: bool, actor: &str) -> Result<Value, (u16, String)> {
    let flow = flow.ok_or((400, "give the flow: {\"flow\": \"name\"}".to_string()))?;
    let handle = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(flow).cloned().ok_or((404, format!("no flow {flow}")))?;
    let holds_nothing = || (409, format!("{flow} holds no message on this instance"));
    let generation_now = || handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).hold.as_ref().and_then(|h| h["generation"].as_u64());
    let Some(hold) = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).hold.clone() else {
        return Err(holds_nothing());
    };
    let generation = hold["generation"].as_u64().unwrap_or(0);
    let kind = if release { "hold-release" } else { "hold-probe" };
    let ask = if release { &handle.release } else { &handle.probe_now };
    let word = (generation << 32) | ((ACTS.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff);
    if ask.asked.compare_exchange(0, word, Ordering::SeqCst, Ordering::SeqCst).is_err() {
        return Err((409, format!("a {kind} of {flow} is asked already, and not taken yet")));
    }
    // The flow takes it between two probes: a run or a probe under way
    // finishes first, a call each within its TIMEOUT_MS.
    let until = Instant::now() + Duration::from_secs(60);
    while ask.taken.load(Ordering::SeqCst) != word {
        let ended = generation_now() != Some(generation);
        if ended || Instant::now() >= until {
            if ask.asked.compare_exchange(word, 0, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                return Err(if ended {
                    holds_nothing()
                } else {
                    (503, format!("{flow} did not take the {kind} within a minute; ask again"))
                });
            }
            // taken as we gave up: `taken` says so next
            continue;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let record = json!({
        "ts": now_secs(), "actor": actor, "kind": kind, "unit": flow,
        "service": hold["service"], "subject": hold["subject"],
    });
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let audited = bus::connect(&url).and_then(|nc| connectors::to_audit(&nc.jetstream(), flow, &record));
    if let Err(e) = audited {
        eprintln!("[vejas] {kind}: audit not written: {e}");
        return Err((500, format!("{kind} of {flow} taken, but the audit did not record it: {e}")));
    }
    Ok(json!({"ok": true, "flow": flow, "action": if release { "release" } else { "probe" }, "hold": hold}))
}

/// Governed-change mode (ADR-0024): when `VEJAS_REQUIRE_APPROVAL=1`, a direct
/// mutation is refused — the caller submits a proposal a human approves instead.
/// Gates EVERY mutating path (MCP tools AND raw HTTP), not just the MCP door: an
/// agent with HTTP access would otherwise walk through the other one.
/// Governed mode (ADR-0024). A value `flag` refuses stops the start, so here
/// it is only ever 1, true, 0, false or unset.
fn require_approval() -> bool {
    vejas_connector::lease::flag("VEJAS_REQUIRE_APPROVAL").unwrap_or(false)
}
const APPROVAL_REQUIRED: &str = "approval required: submit a proposal (vejas_propose, or the panel) — \
     a human approves it, see ADR-0024";

fn approval_gate() -> Result<(), String> {
    if require_approval() {
        Err(APPROVAL_REQUIRED.into())
    } else {
        Ok(())
    }
}

/// Why governed mode does not start, if it does not (ADR-0024). Without
/// `VEJAS_TOKEN` the business API (`/api`) and every write take no credential
/// at all, so whoever reaches the port, the agent included, acts through
/// `/api` with nothing in hand. The approval token is the human's: equal to
/// `VEJAS_TOKEN`, whoever deploys also approves. The agent holds a third
/// credential, `VEJAS_AGENT_TOKEN`, which `agent_token_refusal` checks.
fn governed_start_refusal(write: Option<&str>, approval: Option<&str>) -> Option<&'static str> {
    match (write, approval) {
        (_, None) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_APPROVAL_TOKEN is not: refusing to start. \
             The human approves with a credential of their own (ADR-0024). Set \
             VEJAS_APPROVAL_TOKEN, different from VEJAS_TOKEN, and restart.",
        ),
        (None, _) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_TOKEN is not: refusing to start. Without \
             it the business API (/api) and every write take no credential, so whoever reaches \
             this port, an agent included, acts through /api with no approval (ADR-0024). Set \
             VEJAS_TOKEN, different from VEJAS_APPROVAL_TOKEN, and restart.",
        ),
        (Some(write), Some(approval)) if ct_eq(write, approval) => Some(
            "VEJAS_REQUIRE_APPROVAL is set but VEJAS_TOKEN and VEJAS_APPROVAL_TOKEN are equal: \
             refusing to start. With one value, whoever holds VEJAS_TOKEN would approve \
             proposals (ADR-0024). Give them different values and restart.",
        ),
        _ => None,
    }
}

/// What governed mode does with each built-in MCP tool (ADR-0024). The
/// agent's door is this list: a tool that reads the runtime's state or runs in
/// shadow is served; a change is refused, to be proposed instead; a human act
/// waits for the approval credential; a tool that reaches a system and can act
/// there is refused. A built-in tool the list does not name is refused too, so
/// the list fails closed, and `the_governed_list_classifies_every_builtin_tool`
/// fails on a tool `builtin_tools` lists and this does not. A tool a flow
/// declares (`flow_…`) is not built in: it runs in shadow, a dry run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AgentDoor {
    /// Reads the runtime's own state, or runs in shadow: served.
    Serves,
    /// A change a proposal makes: refused, and proposed instead
    /// (`approval_gate`).
    Proposes,
    /// A change no proposal makes: refused, and the reason says who makes it
    /// and where, a human in the repository or in the secret store.
    HumanChanges(&'static str),
    /// A human act, on the approval credential (`dlq_agent_gate`).
    HumanAct,
    /// Reaches a system and can act there, or changes what runs: refused,
    /// with why.
    Refused(&'static str),
}

const AGENT_DOOR: &[(&str, AgentDoor)] = &[
    ("vejas_topology", AgentDoor::Serves),
    ("vejas_graph", AgentDoor::Serves),
    ("vejas_surface", AgentDoor::Serves),
    ("vejas_language", AgentDoor::Serves),
    ("vejas_vpl_check", AgentDoor::Serves),
    ("vejas_read", AgentDoor::Serves),
    ("vejas_events", AgentDoor::Serves),
    ("vejas_time_travel", AgentDoor::Serves),
    ("vejas_canary_start", AgentDoor::Serves),
    ("vejas_canary_status", AgentDoor::Serves),
    ("vejas_canary_stop", AgentDoor::Serves),
    ("vejas_propose", AgentDoor::Serves),
    ("vejas_proposals", AgentDoor::Serves),
    ("vejas_replay_literal", AgentDoor::Serves),
    ("vejas_preview", AgentDoor::Serves),
    ("vejas_run_flow", AgentDoor::Serves),
    ("vejas_drivers", AgentDoor::Serves),
    ("vejas_secrets", AgentDoor::Serves),
    ("vejas_trace", AgentDoor::Serves),
    ("vejas_dlq", AgentDoor::Serves),
    ("sap_list", AgentDoor::Serves),
    ("sap_describe", AgentDoor::Serves),
    ("vejas_set_literal", AgentDoor::Proposes),
    ("vejas_rollback_literal", AgentDoor::Proposes),
    (
        "vejas_write_flow",
        AgentDoor::HumanChanges(
            "a change to a flow's file that exists, or outside a cluster a service's, is \
             proposed whole (vejas_propose, kind version) and a human approves it. No proposal \
             writes a new file, a connector's manifest or a fixture: a human changes it in the \
             repository and deploys it.",
        ),
    ),
    (
        "vejas_new_flow",
        AgentDoor::HumanChanges(
            "a new flow is a new file, and no proposal adds a file: a human adds it in the \
             repository and deploys it. A change to a flow that exists is proposed \
             (vejas_propose).",
        ),
    ),
    (
        "vejas_new_connector",
        AgentDoor::HumanChanges(
            "a connector is a new file that declares a driver, and no proposal adds a file or \
             takes one that declares a driver: a human adds it in the repository and deploys it.",
        ),
    ),
    (
        "vejas_provision",
        AgentDoor::HumanChanges(
            "provisioning adds a package's files, and no proposal adds a file: a human adds the \
             package in the repository, from its template, and deploys it.",
        ),
    ),
    (
        "vejas_set_secret",
        AgentDoor::HumanChanges(
            "no proposal sets a secret: a human writes it in the secret store itself (Vault, the \
             file VEJAS_SECRETS_FILE names, or the environment), and the units that read it take \
             it when they next start.",
        ),
    ),
    ("vejas_dlq_replay", AgentDoor::HumanAct),
    ("vejas_dlq_purge", AgentDoor::HumanAct),
    (
        "sap_call",
        AgentDoor::Refused(
            "sap_call runs a function on the system behind the exec-rpc connector, and a \
             function can change that system: an effect no human approved. Here a flow calls \
             it, as code a human approved.",
        ),
    ),
    (
        "sap_send_idoc",
        AgentDoor::Refused(
            "sap_send_idoc sends a business document to the system behind the exec-rpc \
             connector: an effect no human approved. Here a flow sends it, as code a human \
             approved.",
        ),
    ),
    (
        "vejas_test_connector",
        AgentDoor::Refused(
            "a probe reaches the connector's system and can act there (an http-out probe \
             POSTs its TEST_BODY, an exec probe runs its CMD). A human tests a connector from \
             the panel, with the approval token.",
        ),
    ),
    (
        "vejas_reload",
        AgentDoor::Refused(
            "a reload starts, stops and restarts units, and in governed mode a human decides \
             when code starts: a change an approval applies reloads on its own, and after a \
             deploy the operator reloads.",
        ),
    ),
];

/// The list's word on a built-in tool, None when it names none.
fn agent_door(name: &str) -> Option<AgentDoor> {
    AGENT_DOOR.iter().find(|(n, _)| *n == name).map(|(_, door)| *door)
}

/// Why governed mode refuses a call of the tool `name`, None when it serves
/// it. `flow_tool` says whether a flow declares a tool of that name.
fn governed_refusal(name: &str, flow_tool: bool) -> Option<String> {
    match agent_door(name) {
        Some(AgentDoor::Serves) => None,
        Some(AgentDoor::Proposes) => Some(APPROVAL_REQUIRED.into()),
        Some(AgentDoor::HumanChanges(how)) => Some(format!("refused in governed mode: {how}")),
        Some(AgentDoor::HumanAct) => Some(DLQ_HUMAN_ACT.into()),
        Some(AgentDoor::Refused(why)) => Some(format!("refused in governed mode: {why}")),
        None if flow_tool => None,
        None => Some(format!(
            "refused in governed mode: {name} is not on the list of the tools an agent may call \
             (ADR-0024)"
        )),
    }
}

/// In cluster mode (`VEJAS_CLUSTER=1`), refuse any mutation of this instance's
/// LOCAL files. A promote that lands on one instance while the others keep the old
/// rule is the worst failure mode for the business-surface thesis (ADR-0020) — the
/// expert believes they fixed the meaning while half the traffic disagrees. In a
/// cluster, changes flow through GitOps or a proposal. `/reload`, DLQ replay, and
/// Vault-backed secret writes stay allowed (they are per-instance-safe or shared).
fn cluster_write_guard() -> Result<(), String> {
    if cluster::clustered() {
        Err("clustered: this instance will not mutate its local files — \
             promote through git (GitOps), see ADR-0020"
            .into())
    } else {
        Ok(())
    }
}

/// Append a promote that was written to the audit trail (ADR-0018): file,
/// name, key, before → after, actor, ts. Best effort: a record VEJAS_AUDIT
/// does not take here is logged, and the promote stands. On one instance a
/// live promote writes its file first and is never blocked by the audit; git
/// remains the durable trail for repo-deployed changes. In a cluster the
/// promote named its version in the audit before writing it
/// (`promote-intent`, `promote_version`), and wrote nothing when the audit
/// refused that record (ADR-0018, amended 2026-12-04).
fn record_promote(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    before: &Value,
    after: &Value,
    actor: &str,
) {
    let Some(path) = guard_path(root, file) else { return };
    let unit = flow_proc_name(&path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let Ok(bus) = bus::connect(&url) else {
        eprintln!(
            "[vejas] audit: NATS unreachable — live promote of {name} not recorded \
             (git remains the trail for committed changes)"
        );
        return;
    };
    let js = bus.jetstream();
    let record = json!({
        "ts": now_secs(), "actor": actor, "unit": unit,
        "file": file, "name": name, "key": key,
        "before": before, "after": after,
    });
    if let Err(e) = connectors::to_audit(&js, &unit, &record) {
        eprintln!("[vejas] audit: promote of {name} not recorded: {e}");
    }
}

/// Roll a literal back to the value it held before its most recent promote
/// (ADR-0018). Rollback is itself a promote — to the recorded previous value —
/// so it is forward-only (never rewrites the trail), reuses the same write +
/// reload + audit path, and can be previewed with the same shadow-replay rail.
/// The caller reloads after this returns. Writes the file; returns what it did.
fn rollback_literal(
    root: &Path,
    file: &str,
    name: &str,
    key: &str,
    actor: &str,
) -> Result<Value, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(&path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let records = connectors::audit_recent(&js, &unit, 500)?;
    let target = last_promote(&records, name, key).ok_or("no audit record to roll back for this literal")?;
    let restore = target["before"].clone();
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let current = vjs::get_literal(&src, name, key).unwrap_or(Value::Null);
    let new_src = vjs::set_literal(&src, name, key, &restore)?;
    code_within("the patched flow", &new_src)?;
    fs::write(&path, new_src).map_err(|e| e.to_string())?;
    record_promote(root, file, name, key, &current, &restore, actor);
    Ok(json!({
        "ok": true, "file": file, "name": name, "key": key,
        "restored": restore, "was": current,
        "rolled_back_promote_ts": target["ts"], "actor": actor,
    }))
}

/// The most recent promote of exactly this literal among a unit's audit
/// records, newest last. A promote's intent (`PROMOTE_INTENT`) names a write
/// that may never have landed: it is not one.
fn last_promote<'a>(records: &'a [Value], name: &str, key: &str) -> Option<&'a Value> {
    records.iter().rev().find(|r| r["name"] == name && r["key"] == key && r["kind"] != PROMOTE_INTENT)
}

/// The panel HTML with the credential-mask pattern injected from its single
/// definition (secrets::SECRET_KEY_PATTERN) — so the mask and the admission lint
/// (ADR-0017) share one source and cannot drift.
fn panel_html() -> String {
    include_str!("panel.html")
        .replace("{{SECRET_PATTERN}}", secrets::SECRET_KEY_PATTERN)
        // what a change shows as an escape, from its single definition (ADR-0024)
        .replace("{{ESCAPED}}", &review::escaped_class())
        // the panel shows no action on a public runtime (ADR-0041)
        .replace("{{PUBLIC}}", if public::on() { "true" } else { "false" })
}

/// A trace entry's preview: the stored one, or derived from the stored event
/// when the hot loop skipped serialising it.
fn trace_preview(entry: &Value) -> String {
    match entry.get("preview").and_then(Value::as_str) {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => entry.get("event").map(preview_of).unwrap_or_default(),
    }
}

/// The beginning of an event as the ring shows it: 160 characters at most,
/// written only as far as that takes, however large the event (`/events`
/// derives it under the ring's lock).
fn preview_of(v: &Value) -> String {
    const CHARS: usize = 160;
    // four bytes at most a character: past this, more than CHARS are written
    const ENOUGH: usize = 4 * (CHARS + 1);
    struct Upto(Vec<u8>);
    impl std::io::Write for Upto {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            // a long string comes in one write: take only what is missing
            let room = ENOUGH.saturating_sub(self.0.len());
            if room == 0 {
                return Err(std::io::Error::other("enough for a preview"));
            }
            let n = buf.len().min(room);
            self.0.extend_from_slice(&buf[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut out = Upto(Vec::new());
    // serde_json reads a whole string before it writes it: only what the
    // preview shows is written, a 600 KB base64 cut to it first
    let v = clipped(v, &mut (CHARS + 1));
    // stopped on purpose past ENOUGH: what was written is all the preview needs
    let _ = serde_json::to_writer(&mut out, &v);
    let s = match std::str::from_utf8(&out.0) {
        Ok(s) => s,
        Err(e) => std::str::from_utf8(&out.0[..e.valid_up_to()]).unwrap_or_default(),
    };
    if s.chars().count() > CHARS {
        let cut: String = s.chars().take(CHARS - 1).collect();
        format!("{cut}…")
    } else {
        s.to_string()
    }
}

/// As much of `v` as `room` characters of it written show: its strings cut,
/// and no member past them. Written, it starts as `v` does for at least those
/// characters, an escape only making it longer.
fn clipped(v: &Value, room: &mut usize) -> Value {
    let take = |room: &mut usize, n: usize| *room = room.saturating_sub(n);
    match v {
        Value::String(s) => {
            let keep: String = s.chars().take(*room).collect();
            take(room, keep.chars().count() + 2);
            Value::String(keep)
        }
        Value::Array(items) => {
            take(room, 1);
            let mut out = Vec::new();
            for item in items {
                if *room == 0 {
                    break;
                }
                out.push(clipped(item, room));
                take(room, 1);
            }
            Value::Array(out)
        }
        Value::Object(map) => {
            take(room, 1);
            let mut out = serde_json::Map::new();
            for (key, item) in map {
                if *room == 0 {
                    break;
                }
                // a key is kept whole, and one past the room is the last
                // thing written: cut, it would sort elsewhere, or be another
                // key, and show a value under a name not its own
                take(room, key.chars().count() + 3);
                let item = if *room == 0 { Value::Null } else { clipped(item, room) };
                out.insert(key.clone(), item);
                take(room, 1);
            }
            Value::Object(out)
        }
        other => {
            take(room, other.to_string().len());
            other.clone()
        }
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn mtime_of(path: &Path) -> u64 {
    // Nanoseconds, not seconds: `vejas_set_literal` writes the file and calls
    // reload() in the same wall-clock second, so a second-granularity stamp
    // collides and reload's `old_mtime != spec.mtime` guard misses the change —
    // the live flow keeps running the pre-promote surface (ADR-0005 no-op).
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

// ───────────────────────── package scan ─────────────────────────

fn package_enabled(pkg_dir: &Path) -> bool {
    let manifest = pkg_dir.join("package.vjs");
    if let Ok(src) = fs::read_to_string(&manifest) {
        if let Ok(prog) = vjs::parse(&src) {
            if let Some(e) = prog.surface.iter().find(|e| e.name == "ENABLED") {
                return e.value.as_bool().unwrap_or(true);
            }
        }
    }
    true
}

fn scan_units(dir: &Path, pkg: &str, kind: Kind, out: &mut Vec<Spec>) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    let (prefix, ext) = match kind {
        Kind::Flow => ("flow", ".vjs"),
        Kind::Connector => ("connector", ".vjs"),
        Kind::Detect => ("detect", ".vpl"),
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if fname.starts_with('_') || !fname.ends_with(ext) {
            continue;
        }
        let stem = fname.trim_end_matches(ext).to_string();
        let name = if pkg == "default" {
            format!("{prefix}:{stem}")
        } else {
            format!("{prefix}:{pkg}:{stem}")
        };
        out.push(Spec {
            name,
            mtime: mtime_of(&path),
            path,
            pkg: pkg.to_string(),
            kind: kind.clone(),
        });
    }
}

fn scan_all(root: &Path) -> Vec<Spec> {
    let mut out = Vec::new();
    scan_units(&root.join("flows"), "default", Kind::Flow, &mut out);
    scan_units(&root.join("connectors"), "default", Kind::Connector, &mut out);
    scan_units(&root.join("detects"), "default", Kind::Detect, &mut out);
    if let Ok(pkgs) = fs::read_dir(root.join("packages")) {
        for p in pkgs.flatten() {
            let dir = p.path();
            if !dir.is_dir() {
                continue;
            }
            let pkg = p.file_name().to_string_lossy().to_string();
            if !package_enabled(&dir) {
                continue;
            }
            scan_units(&dir.join("flows"), &pkg, Kind::Flow, &mut out);
            scan_units(&dir.join("connectors"), &pkg, Kind::Connector, &mut out);
            scan_units(&dir.join("detects"), &pkg, Kind::Detect, &mut out);
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn fixture_path_for(flow_path: &Path) -> PathBuf {
    let stem = flow_path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    flow_path
        .parent()
        .unwrap_or(Path::new("."))
        .join("fixtures")
        .join(format!("{stem}.json"))
}

// ───────────────────────── supervision ─────────────────────────

fn set_state(handle: &Handle, f: impl FnOnce(&mut ProcState)) {
    let mut st = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    f(&mut st);
}

/// How soon a flow picks up an edit of a service it invokes, or of a secret a
/// declaration reads: its engine loads them again at most this often, and a
/// declaration's secrets are resolved at most once in that time.
const SERVICES_FRESH: Duration = Duration::from_secs(1);

/// How long a unit's supervisor waits after a failed attempt, before and
/// after it gives back what the attempt took and did not settle (ADR-0015,
/// Amendment E): a second after a panic put on a message, else `delay`, its
/// backoff. Whatever the wait, the give-back comes a second after the
/// failure at the latest. The second lets the pull asked ahead expire, which
/// would take the messages in for no one. Later, a message's ack wait may
/// have run out: the server delivers it to another reader then, and still
/// takes this one's answer to its own delivery, and delivers it a third time
/// while that reader works on it.
fn pause_plan(on_message: bool, delay: Duration) -> (Duration, Duration) {
    let pause = if on_message { Duration::from_secs(1) } else { delay };
    let first = pause.min(Duration::from_secs(1));
    (first, pause - first)
}

/// Wait as [`pause_plan`] says, giving back in between what the attempt took
/// and did not settle, in the order it took them; a backoff doubles, up to
/// 30 s. A stop of the unit ends the wait after the give-back.
fn pause_after(handle: &Handle, on_message: bool, delay: &mut Duration, give_back: Vec<bus::Keeper>) {
    let (first, rest) = pause_plan(on_message, *delay);
    thread::sleep(first);
    for keeper in give_back {
        let _ = keeper.nak();
    }
    sleep_unless_stopped(handle, rest);
    if !on_message {
        *delay = (*delay * 2).min(Duration::from_secs(30));
    }
}

/// Sleep `pause`, or until the unit or the process stops.
fn sleep_unless_stopped(handle: &Handle, pause: Duration) {
    let until = Instant::now() + pause;
    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
        let now = Instant::now();
        if now >= until {
            return;
        }
        thread::sleep((until - now).min(Duration::from_millis(100)));
    }
}

/// Native VejasScript flow: NATS pull consumer + in-process interpreter.
fn supervise_vjs(handle: Arc<Handle>, root: PathBuf) {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let mut delay = Duration::from_secs(1);
    // Which message the flow has in hand, and the one it panicked on: kept
    // across its attempts, which a panic ends (ADR-0015, Amendment E).
    let mut guard = MessageGuard::default();
    'outer: loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        let began = Instant::now();
        // A panic put on a message, and what gives that message back.
        let mut on_message = false;
        let mut give_back: Vec<bus::Keeper> = Vec::new();
        let attempt = caught(|| -> Result<(), String> {
            let baseline = fs::read_to_string(&handle.spec.path).map_err(|e| e.to_string())?;
            // Cluster-wide overlay (ADR-0021): a promoted version overrides the
            // file iff it forked from exactly this baseline; a stale overlay
            // (baseline advanced) is evicted here, by this flow's supervisor and
            // no reader — git wins. The git baseline's hash when a promoted
            // version overrides it: the spans carry both (ADR-0034), the version
            // being the provenance key.
            let mut overlay_of: Option<Arc<str>> = None;
            let src = {
                let vconn = bus::connect(&url).ok().map(|bus| bus.jetstream());
                let vstore = vconn.as_ref().and_then(versions::open_store);
                let rel = unit_rel(&root, &handle.spec.path).unwrap_or_default();
                let (s, outcome) = versions::resolve_source(vstore.as_ref(), &rel, &baseline);
                match outcome {
                    versions::Outcome::Overlay => {
                        overlay_of = Some(versions::hash_content(&baseline).into());
                        eprintln!("[vejas] {} on a promoted version (overlay)", handle.spec.name)
                    }
                    versions::Outcome::Stale { parent, baseline: base_hash, revision } => {
                        // a delete on the revision read: of the instances that find
                        // it stale, one evicts it and audits it (ADR-0018), in the
                        // trail and not only the log — best-effort.
                        let name = &handle.spec.name;
                        let evicted = vstore.as_ref().is_some_and(|store| {
                            versions::evict(store, &rel, name, revision, &parent, &base_hash, now_secs())
                        });
                        if let (true, Some(js)) = (evicted, &vconn) {
                            let record = json!({
                                "ts": now_secs(), "actor": "eviction",
                                "unit": name, "kind": "overlay-evicted", "reason": "superseded",
                                "file": rel, "parent": parent, "baseline": base_hash,
                            });
                            let _ = connectors::to_audit(js, name, &record);
                        }
                    }
                    versions::Outcome::Baseline => {}
                }
                s
            };
            let prog = vjs::parse(&src)?;
            // A flow that reads `unreadable` runs the messages that are not JSON
            // too; for the others they are dead letters (ADR-0039).
            let takes_unreadable = prog.reads_var("unreadable");
            // A flow that reads `envelope` is given its message's key, headers,
            // time and id (ADR-0042, point 3); the others pay nothing for it.
            let takes_envelope = prog.reads_var("envelope");
            // A flow whose emits set what a sink of this runtime has no place
            // for does not start (ADR-0043, point 3).
            refuse_what_no_sink_carries(&prog, &root, &pkg_of_path(&handle.spec.path))?;
            // the version (content hash of the effective source) this flow runs —
            // tags any message it dead-letters (ADR-0021).
            let flow_version: Arc<str> = versions::hash_content(&src).into();
            // a message the flow panicked on in another version is forgotten
            guard.begin(&flow_version);
            let Some(source) = prog.source.clone() else {
                // An api-only / tool-only flow has no bus source: it is served
                // synchronously by the HTTP/API and MCP routers, not consumed
                // here. Park the supervisor (no consumer) instead of crash-
                // looping on the missing `source` — only a flow that is neither
                // is genuinely malformed.
                if prog.api.is_some() || prog.tool.is_some() {
                    let how = if prog.api.is_some() { "api" } else { "tool" };
                    set_state(&handle, |st| {
                        st.status = format!("serving ({how})");
                        st.started_at = Some(now_secs());
                        st.last_error = None;
                    });
                    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(200));
                    }
                    return Ok(());
                }
                return Err("no `source` declaration".into());
            };
            let nc = bus::connect(&url)?;
            // before the first message: see `Bus::read_streams`
            nc.read_streams();
            let js = nc.jetstream();
            let _ = js.add_stream(&bus::StreamConfig::bus(&stream, &subj_root));
            let durable = reads(&handle.spec);
            let mut engine = vjs::Engine::live(root.clone(), handle.spec.pkg.clone());
            // A flow that calls a service that holds its source takes one
            // message at a time across instances: while one instance holds a
            // message, the others wait (ADR-0040, point 3). Any other flow
            // gives the server's default back to a durable that had it.
            let mut one_at_a_time = engine.holds_its_source(&prog);
            // create the durable pull consumer (idempotent-ish), then bind
            let _ = js.create_pull_consumer_with(
                &stream,
                &durable,
                std::slice::from_ref(&source),
                connectors::ack_wait(),
                None,
                one_at_a_time.then_some(1),
            );
            let sub = js.pull_durable(&stream, &durable, Some(&source))?;
            // Where the consumer acked everything, as the attempt starts: the
            // messages the guard keeps up to there never come back, and it
            // forgets them (ADR-0015, Amendment E).
            if let Ok(floor) = js.ack_floor(&stream, &durable) {
                guard.acked_to(floor);
            }
            set_state(&handle, |st| {
                st.status = "running".into();
                st.started_at = Some(now_secs());
                st.last_error = None;
            });
            eprintln!(
                "[vejas] {} (vjs, native) consuming {source}",
                handle.spec.name
            );
            // What `seen` reads and `remember` marks (ADR-0039, point 4).
            let memory = memory::Bucket::of(&js, &handle.spec.name);
            engine.remember_in(Some(memory.clone()));
            // The flow's file as the record names it: a trace joins each
            // statement it ran with this file's code (ADR-0034, point 8).
            let code_file: Arc<str> = relative_to(&root, &handle.spec.path).into();
            // What settling a run needs of this flow.
            let unit = Unit {
                handle: &handle,
                file: &code_file,
                version: &flow_version,
                overlay_of: overlay_of.as_ref(),
                js: &js,
                durable: &durable,
                memory: &memory,
            };
            // A flow that only computes keeps one pull request in flight ahead
            // of the round being processed. Without it every round began with ~2 ms of waiting for
            // its first message — request, round-trip, server delivery — while
            // this thread sat idle at ~50 % CPU; a Go client on the same
            // server pulls 72 k msgs/s with the same batch precisely because it
            // keeps the next request outstanding. The request for round N+1
            // leaves before round N is processed; its messages queue in the
            // subscription and are there when N is done. If the stream idles,
            // the outstanding request expires server-side like any other
            // (`PULL_EXPIRES_MS`) and its round comes back empty. A stop
            // leaves at most one request outstanding, whose messages redeliver
            // un-acked after `ack_wait` — the same as stopping mid-batch.
            //
            // A flow that calls a system takes its messages one by one, and asks
            // for the next one once it is done with this one (ADR-0032). Rounds
            // of 64, and the next asked for ahead, would hold up to 128 messages
            // in the client while each one's calls run, and ack a round only at
            // its end: past `ack_wait`, the server delivers them again, here or
            // to another instance. A service edited live to call a system turns
            // this on from the round after its first call.
            //
            // A message whose run outlived `ack_wait` can still come back here,
            // when the server takes the next pull before the late ack: it takes
            // acks and pull requests on queues of their own. The loop knows the
            // messages it settled, and acks such a copy without running it.
            let mut one_by_one = engine.reaches_system(&prog);
            let mut settled = Settled::default();
            let mut round = sub.round_of(if one_by_one { 1 } else { bus::PULL_BATCH })?;
            let mut batch = nc.batch_stored(&subj_root);
            loop {
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    return Ok(());
                }
                engine.refresh(SERVICES_FRESH); // pick up live service edits
                let round_t0 = Instant::now();
                let mut next = if one_by_one { None } else { Some(sub.round()?) };
                // Messages are processed as they arrive, not once the whole batch
                // has landed, so reading and working overlap instead of taking
                // turns.
                let fetch = &mut round;
                let mut fetched = 0usize;
                let mut first_at: Option<Instant> = None;
                // Emits are held and confirmed once a batch, before their source
                // messages are acked: the stream's answer to each one it stores,
                // all awaited together (ADR-0002). A run that succeeded is settled
                // then: acked and recorded, or failed if the stream refused one
                // of its emits.
                let mut ran: Vec<Ran> = Vec::new();
                // A held message is kept in progress until it is settled (ADR-0040).
                let mut in_hand: Option<InHand> = None;
                loop {
                    // nothing in hand while the next message comes
                    guard.put_down();
                    let Some(msg) = fetch.next() else {
                        break;
                    };
                    fetched += 1;
                    first_at.get_or_insert_with(Instant::now);
                    if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                        // stopped mid-batch: leave the message un-acked, it
                        // redelivers to whoever holds the durable next
                        return Ok(());
                    }
                    // Which message the flow has in hand, for its supervisor to
                    // read if it panics (`MessageGuard`), and what gives it
                    // back then: from here until its run is settled.
                    let mark = MessageMark::of(&msg);
                    let seq = mark.seq;
                    guard.take(mark, Some(msg.keeper()));
                    // the replay of another unit's dead letter (ADR-0015 Amendment C)
                    if msg.replay_elsewhere(&handle.spec.name) {
                        let _ = msg.ack();
                        continue;
                    }
                    // a message this loop settled, delivered again (`Settled`)
                    if settled.holds(mark) {
                        let _ = msg.ack();
                        continue;
                    }
                    // The flow panicked on this message twice, each time in an
                    // attempt of its own: it is not run a third time. A dead
                    // letter, then its ack (ADR-0015, Amendment E).
                    let panics = guard.panics_on(mark);
                    if panics >= MessageGuard::LIMIT && guard.trips() && !ran.is_empty() {
                        // What ran before it in its round is settled first: a
                        // run that passes there starts the count again, and
                        // the message is a dead letter as any other.
                        guard.put_down();
                        settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard);
                        guard.take(mark, Some(msg.keeper()));
                    }
                    if panics >= MessageGuard::LIMIT && guard.trips() {
                        // The last messages it wrote as dead letters for their
                        // panics came in a row, with no run passing since: the
                        // fault may be the flow's, or a service's, and this one
                        // is not written too. The flow holds it in progress, as
                        // it holds a message while a system is down (ADR-0040),
                        // and the messages after it go back to the bus, where
                        // another instance, which counts its own letters, may
                        // run them. A reload starts the flow again with a
                        // guard of its own; a person's release makes the
                        // message a dead letter, and the flow goes on.
                        guard.put_down();
                        in_hand = Some(InHand::keep(&msg));
                        let give_back_after = one_at_a_time_now(&js, &stream, &durable, std::slice::from_ref(&source), &mut one_at_a_time, &handle.spec.name);
                        let give_back = |rest: bus::Message| {
                            let _ = match give_back_after {
                                Some(delay) => rest.nak_after(delay),
                                None => rest.nak(),
                            };
                        };
                        one_by_one = true;
                        if let Some(ahead) = next.take() {
                            for rest in ahead {
                                give_back(rest);
                            }
                        }
                        for rest in fetch.by_ref() {
                            give_back(rest);
                        }
                        let released = hold_in_a_row(&handle, &msg, seq, &js, &stream, &durable, &subj_root);
                        drop(in_hand.take());
                        if !released {
                            // first in line for the next start
                            let _ = msg.nak();
                            return Ok(());
                        }
                        guard.ran();
                        guard.take(mark, Some(msg.keeper()));
                    }
                    if panics >= MessageGuard::LIMIT {
                        letter_after_panics(&unit, &stream, &msg, mark, panics, &mut guard, &mut settled);
                        continue;
                    }
                    // The flow panicked on it once: it runs once more, alone.
                    // What ran before it in the round is settled and acked
                    // first, so that a second panic takes nothing else with it,
                    // and its own run is settled as soon as it ends.
                    let alone = panics > 0;
                    if alone {
                        guard.put_down();
                        settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard);
                        guard.take(mark, Some(msg.keeper()));
                    }
                    // The hop continues the trace the message carries, or starts
                    // one; its emits and its dead letter carry it on (ADR-0034).
                    let hop = trace::Hop::begin(trace::of(&msg));
                    let carried = hop.context();
                    // The hop's span goes to the exporter and the record; its
                    // invokes' spans to the exporter alone. A sampled-out hop
                    // builds no span, unless it fails.
                    let observing = metrics::observing();
                    let traced = metrics::tracing() && hop.sampled;
                    let start_nanos = metrics::now_nanos();
                    let event: Value = match serde_json::from_slice(&msg.data) {
                        Ok(v) => v,
                        Err(e) if takes_unreadable => unreadable_event(&msg.data, &e),
                        Err(e) => {
                            // Not JSON: permanent poison. Dead-letter it (ADR-0015)
                            // — publish before ack, nak if the DLQ write fails.
                            let err = format!("bad json: {e}");
                            eprintln!("[vejas] {}: {err}", handle.spec.name);
                            let delivered =
                                msg.delivery().map(|i| i.delivered).unwrap_or(1);
                            let prev: String =
                                String::from_utf8_lossy(&msg.data).chars().take(160).collect();
                            metrics::observe(&handle.spec.name, false, 0, 0.0);
                            let dead = connectors::to_dlq(&js, &handle.spec.name, &msg.subject, delivered, &err, &msg.data, &flow_version, Some(&carried), msg.delivery().map(|d| d.message()), &durable, &msg.envelope());
                            match &dead {
                                Ok(()) => {
                                    metrics::inc_dead_letter(&handle.spec.name);
                                    record_trace(&handle.spec.name, &msg.subject, false,
                                        Some(format!("{err} — dead-lettered")), vec![], prev, None, Some(&hop), msg.delivery());
                                    let _ = msg.ack();
                                    settled.add(&msg);
                                }
                                Err(de) => {
                                    record_trace(&handle.spec.name, &msg.subject, false,
                                        Some(format!("{err} — DLQ publish failed: {de}")), vec![], prev, None, Some(&hop), msg.delivery());
                                    let _ = msg.nak();
                                }
                            }
                            if observing {
                                let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &flow_version, overlay_of.as_ref(), start_nanos);
                                record::end(
                                    if dead.is_ok() { span.attr("vejas.dlq", true) } else { span }.failed(err),
                                    record::Extras::new().input(&msg.data),
                                );
                            }
                            if alone {
                                guard.passed(mark);
                            }
                            continue;
                        }
                    };
                    let t0 = Instant::now();
                    // Each `invoke` leaves a span under the hop, while spans are exported.
                    engine.trace_under(traced.then_some(&hop));
                    // A system the run calls continues the message's trace (ADR-0032).
                    engine.carry(Some(carried.clone()));
                    // The record says which statements the event went through.
                    engine.record_steps(record::on());
                    // A `catch` waits for the delivery that spends a call's attempts.
                    engine.delivered(Some(msg.delivery().map(|d| d.delivered).unwrap_or(1)));
                    // Holding an emit is local, so a refusal is final for this message:
                    // it can never leave, however often it redelivers. That makes it
                    // a failed run, capped by MAX_DELIVERIES and dead-lettered, and
                    // the emits it held before the refusal go back out of the batch:
                    // a run's emits leave all together or not at all (ADR-0032).
                    let mut held = batch.held();
                    let emitting = Emitting::of(&msg, takes_envelope, &stream, &handle.spec.name);
                    let mut outcome = run_into(&prog, &event, &mut engine, &mut batch, &carried, &emitting);
                    #[cfg(feature = "test-faults")]
                    faults::run(&msg.data);
                    if traced {
                        for invoked in engine.take_spans() {
                            metrics::span(invoke_span(&handle.spec.name, invoked));
                        }
                    }
                    let mut steps = engine.take_steps();
                    let mut failure = if outcome.is_err() { engine.take_failure() } else { None };
                    // A call whose system is down, on a service that holds its
                    // source: the flow keeps the message in hand and tries it
                    // again until the system answers (ADR-0040). The hold ends
                    // with a run that passes, or with a failure that takes the
                    // path below as spent.
                    let mut hold_ended = false;
                    let mut held_note = None;
                    if let (Err(error), Some(first)) = (&outcome, failure.as_ref().filter(|f| f.holds())) {
                        in_hand = Some(InHand::keep(&msg));
                        // One at a time from now on, across instances. Should the
                        // update fail, the messages given back below come back
                        // after an ack wait, not at once into a pull.
                        let give_back_after = one_at_a_time_now(&js, &stream, &durable, std::slice::from_ref(&source), &mut one_at_a_time, &handle.spec.name);
                        let give_back = |rest: bus::Message| {
                            let _ = match give_back_after {
                                Some(delay) => rest.nak_after(delay),
                                None => rest.nak(),
                            };
                        };
                        // The messages after this one go back, those of the
                        // round asked for ahead too, and what already ran in
                        // the round is settled now, so that none waits on the
                        // hold unkept (ADR-0040). A flow that takes its
                        // messages in rounds (a service edited to call a
                        // system) can have both, in the round after its first
                        // call too: that round was asked for ahead, in rounds,
                        // before the call. A round of one has neither.
                        one_by_one = true;
                        // the round asked for ahead first: drained, it asks
                        // for nothing more, and none given back comes into it
                        if let Some(ahead) = next.take() {
                            for rest in ahead {
                                give_back(rest);
                            }
                        }
                        for rest in fetch.by_ref() {
                            give_back(rest);
                        }
                        // the round's runs, not this message's
                        guard.put_down();
                        settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard);
                        held = batch.held();
                        let (first, error) = (first.clone(), error.clone());
                        let mut holding = Holding {
                            handle: &handle,
                            prog: &prog,
                            event: &event,
                            engine: &mut engine,
                            batch: &mut batch,
                            carried: &carried,
                            msg: &msg,
                            js: &js,
                            stream: &stream,
                            durable: &durable,
                            subj_root: &subj_root,
                            emitting: &emitting,
                            traced,
                            generation: 0,
                            guard: &mut guard,
                            mark,
                        };
                        let ended = hold(&mut holding, first, error);
                        // the message's own again, as it is settled
                        guard.take(mark, Some(msg.keeper()));
                        match ended {
                            Held::Ran { outcome: o, steps: s, failure: f, ended, note } => {
                                outcome = o;
                                steps = s;
                                failure = f;
                                hold_ended = ended;
                                held_note = Some(note);
                            }
                            Held::Stopped => {
                                // first in line for the next holder (ADR-0040)
                                drop(in_hand.take());
                                let _ = msg.nak();
                                return Ok(());
                            }
                        }
                    }
                    match outcome {
                        Ok(mut ctx) => {
                            ran.push(Ran {
                                emits: held..batch.held(),
                                subjects: ctx.emits.iter().map(|(s, _)| s.clone()).collect(),
                                options: emitting.options(&mut ctx),
                                envelope: emitting.envelope.clone(),
                                marks: {
                                    // a copy of the message in this round reads them
                                    memory.hold(&ctx.marks);
                                    ctx.marks
                                },
                                event,
                                hop,
                                steps,
                                start_nanos,
                                secs: t0.elapsed().as_secs_f64(),
                                observing,
                                held: held_note,
                                mark,
                                msg,
                            });
                            // settled with its round: until then, what
                            // answers for its message waits with the others
                            guard.done();
                        }
                        Err(e) => {
                            // settled here: no longer kept in progress
                            drop(in_hand.take());
                            eprintln!("[vejas] {}: {e}", handle.spec.name);
                            metrics::observe(&handle.spec.name, false, 0, t0.elapsed().as_secs_f64());
                            // poison guard: past MAX_DELIVERIES the message is
                            // dead-lettered (ADR-0015) rather than dropped; publish
                            // before ack, nak if the DLQ write fails.
                            let delivered =
                                msg.delivery().map(|i| i.delivered).unwrap_or(1);
                            // A call that got no answer (ADR-0032): the message tries
                            // again at its next delivery, after the service's delay,
                            // while the service allows it; a call no later try can
                            // change, or whose attempts are spent, is a dead letter now.
                            // A hold that ended on a failure no later try changes
                            // leaves it to the catch, which has run, or the DLQ now.
                            let spent = hold_ended
                                || failure.as_ref().is_some_and(|f| !f.retry || delivered >= f.attempts);
                            let mut dead_lettered = false;
                            if delivered >= MAX_DELIVERIES || spent {
                                match connectors::to_dlq(&js, &handle.spec.name, &msg.subject, delivered, &e, &msg.data, &flow_version, Some(&carried), msg.delivery().map(|d| d.message()), &durable, &msg.envelope()) {
                                    Ok(()) => {
                                        dead_lettered = true;
                                        metrics::inc_dead_letter(&handle.spec.name);
                                        record_trace(&handle.spec.name, &msg.subject, false,
                                            Some(format!("{e} — dead-lettered after {delivered} deliveries")),
                                            vec![], String::new(), Some(event.clone()), Some(&hop), msg.delivery());
                                        let _ = msg.ack();
                                        settled.add(&msg);
                                    }
                                    Err(de) => {
                                        record_trace(&handle.spec.name, &msg.subject, false,
                                            Some(format!("{e} — DLQ publish failed: {de}")),
                                            vec![], String::new(), Some(event.clone()), Some(&hop), msg.delivery());
                                        let _ = msg.nak();
                                    }
                                }
                            } else {
                                record_trace(&handle.spec.name, &msg.subject, false, Some(e.clone()),
                                    vec![], String::new(), Some(event.clone()), Some(&hop), msg.delivery());
                                // no ack -> redelivery after ack_wait; after a call,
                                // after the service's delay
                                if let Some(failure) = &failure {
                                    let _ = msg.nak_after(failure.delay);
                                }
                            }
                            if observing {
                                let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &flow_version, overlay_of.as_ref(), start_nanos);
                                let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
                                let span = match &held_note {
                                    Some(note) => note.on(span),
                                    None => span,
                                };
                                record::end(span.failed(e.clone()), record::Extras::new().input(&msg.data).steps(steps));
                            }
                            set_state(&handle, |st| st.last_error = Some(e));
                        }
                    }
                    // Run alone: its emits confirmed and its message acked now,
                    // before the next message is taken. The confirmation and
                    // the acks are the round's, with no message in hand; the
                    // run is settled under its own slot (`settle`).
                    if alone {
                        drop(in_hand.take());
                        guard.put_down();
                        settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard);
                        guard.passed(mark);
                    }
                }
                // Publish-before-ack for the batch: the stream's answers confirm
                // every emit it stores (a round trip, any other), THEN the runs
                // are settled and their messages acked. A batch the bus does not
                // confirm acks none and redelivers; an emit the stream refused
                // fails its own run (nothing is lost; at-least-once, ADR-0002).
                // the round's confirmation and acks: no message in hand
                guard.put_down();
                metrics::observe_fetch(&handle.spec.name, fetched);
                let processed_at = Instant::now();
                let confirmed = batch.confirm_answered();
                if let Err(e) = &confirmed {
                    eprintln!("[vejas] {}: flush before ack failed: {e} (batch redelivers)", handle.spec.name);
                }
                #[cfg(feature = "test-faults")]
                faults::confirm(ran.iter().map(|r| &r.msg.data[..]));
                let acked = settle(ran, &confirmed, &unit, &mut guard);
                // done, whether or not the acks get through
                for msg in &acked {
                    settled.add(msg);
                }
                // no in-progress after the ack
                drop(in_hand);
                if let Err(e) = nc.ack_all(&acked) {
                    eprintln!("[vejas] {}: ack: {e} (redelivers)", handle.spec.name);
                }
                if !one_by_one && engine.made_a_call() {
                    one_by_one = true;
                }
                round = match next {
                    Some(next) => next,
                    None => sub.round_of(1)?,
                };
                let first = first_at.unwrap_or(processed_at);
                metrics::observe_round(
                    &handle.spec.name,
                    (first - round_t0).as_secs_f64(),
                    (processed_at - first).as_secs_f64(),
                    processed_at.elapsed().as_secs_f64(),
                );
            }
        });
        let failure = match attempt {
            Ok(Ok(())) => break 'outer,
            Ok(Err(e)) => {
                eprintln!("[vejas] {}: {e}", handle.spec.name);
                e
            }
            Err(text) => {
                // The guard reads which message the flow had in hand: the
                // next attempt runs it once more, alone, or dead-letters it.
                metrics::inc_flow_panic(&handle.spec.name);
                let blamed = guard.panicked(&text);
                // a second soon, for the two tries a message gets; past
                // them (its letter's write) the backoff paces the restarts
                on_message = matches!(blamed, Some((_, panics)) if (1..=MessageGuard::LIMIT).contains(&panics));
                give_back = guard.give_back();
                let said = match blamed {
                    Some((seq, 0)) => format!(
                        "panic on the message at stream seq {seq}: {text}; not counted, the flow keeping {} such \
                         messages already: it starts again",
                        MessageGuard::KEPT
                    ),
                    Some((seq, panics)) if panics < MessageGuard::LIMIT => {
                        format!("panic on the message at stream seq {seq}: {text}; it runs once more, alone, after the restart")
                    }
                    Some((seq, _)) => {
                        format!("panic on the message at stream seq {seq}, again: {text}; it is a dead letter after the restart")
                    }
                    None => format!("panic with no message in hand: {text}; it starts again"),
                };
                eprintln!("[vejas] {}: {said}", handle.spec.name);
                format!("panic: {text}")
            }
        };
        set_state(&handle, |st| {
            st.status = "restarting".into();
            st.restarts += 1;
            st.last_error = Some(failure);
        });
        // a flow that ran a while since its last start starts again soon
        if began.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        // A panic put on a message starts the flow again after a second,
        // with no backoff: the guard bounds its restarts, two for each
        // message. The message goes back to the bus a second after the
        // failure, whatever the pause, after the runs before it in its round
        // that were not settled, and they come back at once, in that order,
        // rather than after their ack wait; the messages after it in its
        // round come back after theirs (`pause_after`).
        pause_after(&handle, on_message, &mut delay, give_back);
    }
    set_state(&handle, |st| {
        st.status = "stopped".into();
    });
}

/// A sink of a project that sends less than an emit may set (ADR-0043, point
/// 3): its name, its driver, the subject it reads (its manifest's, or its
/// driver's default), what it sends (what its manifest's `OPTIONS` names,
/// else its driver's default), what its driver has a place for, and for an
/// http-out sink, which headers a flow sets that it leaves out.
struct SinkSends {
    name: String,
    driver: String,
    subject: String,
    sends: vejas_connector::Carries,
    can: vejas_connector::Carries,
    headers: Option<connectors::HttpOutHeaders>,
}

/// The sinks of a project that send less than all an emit may set. A sink
/// whose manifest says `OPTIONS = "body"` takes the body alone knowingly, and
/// is left out. Read again at most once a second: an `api` flow checks
/// them at each request.
fn sinks_that_drop(root: &Path) -> Arc<Vec<SinkSends>> {
    if cfg!(test) {
        // a test writes its project and reads it at once
        return Arc::new(sinks_read(root));
    }
    /// The project last read, when, and its sinks.
    type Read = Option<(PathBuf, Instant, Arc<Vec<SinkSends>>)>;
    static READ: OnceLock<Mutex<Read>> = OnceLock::new();
    let mut read = READ.get_or_init(|| Mutex::new(None)).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((at, when, sinks)) = read.as_ref() {
        if at == root && when.elapsed() < Duration::from_secs(1) {
            return sinks.clone();
        }
    }
    let sinks = Arc::new(sinks_read(root));
    *read = Some((root.to_path_buf(), Instant::now(), sinks.clone()));
    sinks
}

fn sinks_read(root: &Path) -> Vec<SinkSends> {
    use vejas_connector::{Carries, Sends};
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let mut out = Vec::new();
    for spec in scan_all(root).into_iter().filter(|s| matches!(s.kind, Kind::Connector)) {
        let Ok(prog) = fs::read_to_string(&spec.path).map_err(|e| e.to_string()).and_then(|s| vjs::parse(&s)) else {
            continue;
        };
        let Some(driver) = prog.driver.as_deref().and_then(connectors::driver_for) else {
            continue;
        };
        if !driver.kind().starts_with("sink") {
            continue;
        }
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).and_then(|e| e.value.as_str().map(str::to_string));
        let can = driver.carries();
        // a manifest whose OPTIONS cannot be read does not start: its
        // driver's default stands for it here
        let sends = match Carries::declared(literal("OPTIONS").as_deref(), can) {
            Ok(Some(Sends::Body)) => continue,
            Ok(Some(Sends::Parts(parts))) => parts,
            Ok(None) | Err(_) => driver.carries_by_default(),
        };
        let Some(subject) = literal("SUBJECT").or_else(|| driver.default_subject().map(str::to_string)) else { continue };
        let subject = if subject.starts_with(&format!("{subj_root}.")) { subject } else { format!("{subj_root}.{subject}") };
        // the headers it sets itself, from what its manifest says before it
        // runs: a URL or a FORWARD_HEADERS computed at run time is read as
        // none, and the sink names on its hop what it leaves out
        let headers = (prog.driver.as_deref() == Some("http-out")).then(|| {
            connectors::HttpOutHeaders::of_names(
                &literal("URL").unwrap_or_default(),
                &prog.doc_names("HEADERS").unwrap_or_default(),
                literal("FORWARD_HEADERS").as_deref(),
            )
        });
        if (sends.key, sends.headers, sends.time) != (true, true, true) || headers.is_some() {
            out.push(SinkSends { name: spec.name, driver: prog.driver.clone().unwrap_or_default(), subject, sends, can, headers });
        }
    }
    out
}

/// Refuse a flow whose emit sets a part on a subject that a sink of its
/// project reads and does not send (ADR-0043, point 3): what the flow says
/// would not reach the system behind the sink, and nothing would tell. The
/// emits of the services it invokes by name are its own here, as they are
/// when it runs. A subject computed at run time escapes this, and so does a
/// service reached from inside an expression; the sink names what it did
/// not send on its hop instead.
fn refuse_what_no_sink_carries(prog: &vjs::Program, root: &Path, pkg: &str) -> Result<(), String> {
    let sinks = sinks_that_drop(root);
    if sinks.is_empty() {
        return Ok(());
    }
    let mut emits: Vec<(String, vjs::OptionEmit)> = prog.option_emits().into_iter().map(|e| (String::new(), e)).collect();
    // the services it invokes, and theirs, each once
    if !prog.invokes.is_empty() {
        let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg.to_string());
        emits.extend(engine.services_option_emits(prog).into_iter().map(|(service, e)| (format!("service {service}, "), e)));
    }
    if emits.is_empty() {
        return Ok(());
    }
    let mut problems = Vec::new();
    for (place, emit) in &emits {
        let Some(subject) = &emit.subject else { continue };
        for sink in sinks.iter() {
            if !connectors::subject_matches(&sink.subject, subject) {
                continue;
            }
            // what the emit sets that the sink does not send, and whether its
            // driver has a place for it all the same
            let lost = [
                ("key", emit.sets.key && !sink.sends.key, sink.can.key),
                ("headers", emit.sets.headers && !sink.sends.headers, sink.can.headers),
                ("time", emit.sets.time && !sink.sends.time, sink.can.time),
            ];
            let dropped: Vec<&str> = lost.iter().filter(|(_, lost, _)| *lost).map(|(part, _, _)| *part).collect();
            // a header it sends the others of, named in the emit's text
            if dropped.is_empty() && sink.sends.headers {
                if let Some(headers) = &sink.headers {
                    for name in &emit.header_names {
                        if let Some(why) = headers.leaves_out(name) {
                            problems.push(format!(
                                "{place}line {}: this emit sets the header {name} of {subject}, which {} ({}) reads and does not send: {why}",
                                emit.line, sink.name, sink.driver
                            ));
                        }
                    }
                }
            }
            if dropped.is_empty() {
                continue;
            }
            let declarable = lost.iter().all(|(_, lost, can)| !lost || *can);
            let (sink_name, driver) = (&sink.name, &sink.driver);
            let them = if dropped.len() == 1 { "it" } else { "them" };
            problems.push(if declarable {
                format!(
                    "{place}line {}: this emit sets the {} of {subject}, which {sink_name} ({driver}) reads and does not send as its manifest stands: \
                     name {them} in its OPTIONS if what it runs reads {them}, set {them} only on a subject that carries {them}, or write OPTIONS = \"body\" in {sink_name}'s manifest to send the body alone",
                    emit.line,
                    dropped.join(" and "),
                )
            } else {
                format!(
                    "{place}line {}: this emit sets the {} of {subject}, which {sink_name} ({driver}) reads and has no place for: \
                     set them only on a subject that carries them, or write OPTIONS = \"body\" in {sink_name}'s manifest to send the body alone",
                    emit.line,
                    dropped.join(" and ")
                )
            });
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

/// What the load check says of an `api` flow (ADR-0043, point 3), kept a
/// second for each version of it: a request reads its file, but not the
/// services it invokes, again.
fn api_flow_refused(prog: &vjs::Program, root: &Path, path: &Path, version: &str) -> Result<(), String> {
    if cfg!(test) {
        // a test writes its project and asks at once
        return refuse_what_no_sink_carries(prog, root, &pkg_of_path(path));
    }
    type Said = HashMap<(PathBuf, String), (Instant, Result<(), String>)>;
    static SAID: OnceLock<Mutex<Said>> = OnceLock::new();
    let said = SAID.get_or_init(Default::default);
    let key = (path.to_path_buf(), version.to_string());
    if let Some((at, verdict)) = said.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key) {
        if at.elapsed() < Duration::from_secs(1) {
            return verdict.clone();
        }
    }
    let verdict = refuse_what_no_sink_carries(prog, root, &pkg_of_path(path));
    let mut said = said.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    said.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(1));
    said.insert(key, (Instant::now(), verdict.clone()));
    verdict
}

/// The event of a message that is not JSON, for a flow that reads `unreadable`
/// (ADR-0039): why it is not, and the message once, its text when its bytes
/// are UTF-8 text, its bytes in base64 when they are not: another encoding,
/// or UTF-8 of control characters as UTF-16 is, which the masks hide whole.
/// Once, so that the masks read the text (ADR-0017) and the event is no
/// larger than twice the message. A field like another, so a replay of the
/// event runs the same way.
fn unreadable_event(data: &[u8], error: &serde_json::Error) -> Value {
    use base64::Engine as _;
    let (text, base64) = match std::str::from_utf8(data) {
        Ok(text) if record::reads_as_text(data, false) => (Value::String(text.to_string()), Value::Null),
        _ => (Value::Null, Value::String(base64::engine::general_purpose::STANDARD.encode(data))),
    };
    json!({"unreadable": {"error": error.to_string(), "text": text, "base64": base64}})
}

/// A message a shadow run reads (time travel, the canary, a replay): its JSON,
/// or the event of one that is not JSON (ADR-0039).
enum Message {
    Json(Value),
    Unreadable(Value),
}

impl Message {
    fn of(data: &[u8]) -> Message {
        match serde_json::from_slice(data) {
            Ok(event) => Message::Json(event),
            Err(e) => Message::Unreadable(unreadable_event(data, &e)),
        }
    }

    fn event(&self) -> &Value {
        match self {
            Message::Json(event) | Message::Unreadable(event) => event,
        }
    }

    /// Whether a version of the flow runs it: one that does not read
    /// `unreadable` leaves a message that is not JSON to the dead letters.
    fn runs_in(&self, prog: &vjs::Program) -> bool {
        matches!(self, Message::Json(_)) || prog.reads_var("unreadable")
    }

    /// What a version of the flow does with it, `event` being the event as
    /// the shadow run reads it (`shadow_input`).
    fn shadow(
        &self,
        prog: &vjs::Program,
        event: &Value,
        root: &Path,
        pkg: &str,
        envelope: Option<&Value>,
        call: &mut budget::Call,
    ) -> Value {
        if self.runs_in(prog) {
            shadow_emits(prog, event, root, pkg, envelope, call)
        } else {
            json!({"emits": [], "error": "not JSON: a dead letter, since this version does not read `unreadable`"})
        }
    }
}

/// The messages a flow loop settled last, acked after a run or a dead letter,
/// by stream sequence and the time the stream stored them (`MessageMark`). A
/// message whose `ack_wait` ran out before its ack was taken is delivered
/// again although its run is done; the loop acks that copy instead of running
/// it a second time. The copy comes in the next round or the one after: the
/// last [`Settled::KEPT`] are remembered.
///
/// The stored time tells those copies from the messages of a stream deleted
/// and made again under the same name, with the flow's durable, which take
/// the same sequences. The attempt hears of the deletion only from a pull
/// that waits as the consumer goes, and a flow whose run takes long has none
/// waiting then: it reads the new stream in the same attempt.
#[derive(Default)]
struct Settled {
    marks: HashSet<MessageMark>,
    order: VecDeque<MessageMark>,
}

impl Settled {
    const KEPT: usize = 4 * bus::PULL_BATCH;

    fn add(&mut self, msg: &bus::Message) {
        if msg.delivery().is_some() {
            self.keep(MessageMark::of(msg));
        }
    }

    fn keep(&mut self, mark: MessageMark) {
        if self.marks.insert(mark) {
            self.order.push_back(mark);
        }
        if self.order.len() > Self::KEPT {
            if let Some(oldest) = self.order.pop_front() {
                self.marks.remove(&oldest);
            }
        }
    }

    fn holds(&self, mark: MessageMark) -> bool {
        self.marks.contains(&mark)
    }
}

/// A run of a flow that succeeded, held until its batch is confirmed.
struct Ran {
    msg: bus::Message,
    /// Its message, as the flow's guard tells it (`MessageGuard`).
    mark: MessageMark,
    /// Where its emits are in the batch.
    emits: std::ops::Range<usize>,
    subjects: Vec<String>,
    /// What it remembers, marked once its emits are stored (ADR-0039).
    marks: Vec<(String, Duration)>,
    /// What its emits carried, and what its message did, for the record
    /// (ADR-0042).
    options: Option<record::EmitOptions>,
    envelope: Option<vejas_connector::Envelope>,
    event: Value,
    hop: trace::Hop,
    steps: Option<vjs::Steps>,
    start_nanos: u128,
    secs: f64,
    observing: bool,
    /// The hold the run ended, when the flow held its message (ADR-0040).
    held: Option<HoldNote>,
}

/// Run a flow over one event, holding its emits in `batch` for the round's
/// confirmation: a run's emits leave all together or not at all (ADR-0032).
/// Holding an emit is local, so a refusal is final for this message: it can
/// never leave, however often it redelivers. That makes it a failed run, and
/// the emits it held before the refusal go back out of the batch.
fn run_into(
    prog: &vjs::Program,
    event: &Value,
    engine: &mut vjs::Engine,
    batch: &mut bus::Batch,
    carried: &trace::Context,
    emitting: &Emitting,
) -> Result<vjs::Ctx, String> {
    let held = batch.held();
    let mut given = serde_json::Map::new();
    if let Some(envelope) = &emitting.envelope {
        given.insert("envelope".into(), envelope.to_value(emitting.subject));
    }
    let mut hashes = emitting.hashes.borrow_mut();
    hashes.clear();
    let outcome = vjs::run_with(prog, event, given, engine).and_then(|ctx| {
        let mut options = ctx.options.iter().peekable();
        for (n, (subj, payload)) in ctx.emits.iter().enumerate() {
            let bytes = serde_json::to_vec(payload).unwrap_or_default();
            let own = options.next_if(|(i, _)| *i == n).map(|(_, o)| o);
            // held; sent and confirmed once per batch
            let held = match (own, &emitting.ids) {
                (None, None) => batch.publish_traced(subj, bytes, carried),
                (own, ids) => {
                    let mut envelope = own.cloned().unwrap_or_default();
                    if let Some(ids) = ids {
                        let hash = emit_hash(subj, &bytes, own);
                        hashes.push(hash);
                        envelope.id = Some(record::emit_id(ids, n, emitting.unit, hash));
                    }
                    batch.publish_with(subj, bytes, carried, &envelope)
                }
            };
            held.map_err(|e| format!("publish {subj}: {e}"))?;
        }
        Ok(ctx)
    });
    if outcome.is_err() {
        batch.rollback(held);
    }
    outcome
}

/// What a run of a bus flow is given beside its event, and what names its
/// emits (ADR-0042, ADR-0043).
struct Emitting<'a> {
    /// The key, headers, time and id of its message, for a flow that reads
    /// `envelope`.
    envelope: Option<vejas_connector::Envelope>,
    /// The subject its message came on, which `envelope` gives too.
    subject: &'a str,
    /// `<stream>:<sequence>` of its message: the id of its emit at `n` is
    /// `<ids>:<n>:<unit>:<hash>` (`record::emit_id`). None with emit ids
    /// off, or no stream sequence.
    ids: Option<String>,
    unit: &'a str,
    /// The hash of each emit of the last run, in order, for the record.
    hashes: std::cell::RefCell<Vec<u64>>,
}

impl<'a> Emitting<'a> {
    fn of(msg: &'a bus::Message, takes_envelope: bool, stream: &str, unit: &'a str) -> Emitting<'a> {
        Emitting {
            envelope: takes_envelope.then(|| msg.envelope()),
            subject: &msg.subject,
            ids: emit_ids_on()
                .then(|| msg.delivery().map(|d| format!("{stream}:{}", d.message())))
                .flatten(),
            unit,
            hashes: std::cell::RefCell::new(Vec::new()),
        }
    }

    /// What the record shows of the run's emits.
    fn options(&self, ctx: &mut vjs::Ctx) -> Option<record::EmitOptions> {
        Some(record::EmitOptions {
            ids: self.ids.clone(),
            hashes: self.hashes.take(),
            duplicates: Vec::new(),
            count: ctx.emits.len(),
            options: std::mem::take(&mut ctx.options),
        })
    }
}

/// The hash an emit's id ends with (ADR-0043): FNV-1a, 64 bits, of what the
/// emit publishes, its subject, its payload's bytes, its key, headers and
/// time, each with its length so that no two emits read alike. A fixed
/// algorithm with no seed: the same at every run, after a restart, and in
/// the next version, as an id must be. A redelivery that takes another
/// branch publishes another emit at the same place, and its id differs.
fn emit_hash(subject: &str, payload: &[u8], options: Option<&vejas_connector::Envelope>) -> u64 {
    use std::hash::Hasher;
    fn part(h: &mut fnv::FnvHasher, bytes: &[u8]) {
        h.write(&(bytes.len() as u64).to_le_bytes());
        h.write(bytes);
    }
    let mut h = fnv::FnvHasher::default();
    part(&mut h, subject.as_bytes());
    part(&mut h, payload);
    if let Some(options) = options {
        if let Some(key) = &options.key {
            h.write(b"k");
            part(&mut h, key.as_bytes());
        }
        for (name, value) in &options.headers {
            h.write(b"h");
            part(&mut h, name.as_bytes());
            part(&mut h, value.as_bytes());
        }
        if let Some(time) = options.time {
            h.write(b"t");
            h.write(&time.to_le_bytes());
        }
    }
    h.finish()
}

/// Whether the emits of bus flows carry an id (ADR-0043): on unless
/// `VEJAS_EMIT_IDS` says off.
fn emit_ids_on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        let value = env::var("VEJAS_EMIT_IDS").ok();
        record::switch("VEJAS_EMIT_IDS", value)
    })
}

/// What a flow needs to hold a message and run it again (ADR-0040).
struct Holding<'a> {
    handle: &'a Handle,
    prog: &'a vjs::Program,
    event: &'a Value,
    engine: &'a mut vjs::Engine,
    batch: &'a mut bus::Batch,
    carried: &'a trace::Context,
    msg: &'a bus::Message,
    js: &'a bus::JetStream,
    stream: &'a str,
    durable: &'a str,
    subj_root: &'a str,
    emitting: &'a Emitting<'a>,
    traced: bool,
    /// The hold's generation once the flow is held, 0 while it tries in hand.
    generation: u64,
    /// The flow's guard, and the held message as it tells it: the message is
    /// in hand while it runs again, and only then (ADR-0015, Amendment E).
    guard: &'a mut MessageGuard,
    mark: MessageMark,
}

/// What became of a message a flow held (ADR-0040).
enum Held {
    /// The run that ended the hold: it passed, or it failed. `ended`: no later
    /// try changes its failure, so its catch has run or it is a dead letter
    /// now. Otherwise the failure takes today's path (a secret store that did
    /// not answer keeps the pace of deliveries).
    Ran {
        outcome: Result<vjs::Ctx, String>,
        steps: Option<vjs::Steps>,
        failure: Option<connectors::answer::Failure>,
        ended: bool,
        note: HoldNote,
    },
    /// The runtime or the flow stops: the message goes back to the bus now.
    Stopped,
}

/// What the trace record says of a hold: the service, how long the message
/// was in hand, its runs and the probes.
struct HoldNote {
    service: String,
    millis: u64,
    tries: i64,
    probes: u64,
}

impl HoldNote {
    fn on(&self, span: metrics::Span) -> metrics::Span {
        span.attr("vejas.hold.service", self.service.clone())
            .attr("vejas.hold.ms", self.millis)
            .attr("vejas.hold.tries", self.tries)
            .attr("vejas.hold.probes", self.probes)
    }
}

/// Why a held flow's wait ended.
enum Woken {
    Due,
    Stop,
    Release,
    ProbeNow,
}

/// Keeps a message in progress for as long as the flow holds it in hand
/// (ADR-0040): from its first failure until it is settled, through its runs,
/// its probes and their calls, each up to `TIMEOUT_MS`. A thread of its own
/// tells the bus every third of the `ack_wait`, so that no other instance is
/// given the message meanwhile. Dropped, it stops, before the message is
/// acked or given back.
struct InHand {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl InHand {
    fn keep(msg: &bus::Message) -> InHand {
        let keeper = msg.keeper();
        let wait = connectors::ack_wait();
        let wait = if wait.is_zero() { Duration::from_secs(30) } else { wait };
        let every = (wait / 3).max(Duration::from_millis(200));
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = thread::spawn(move || {
            let mut last: Option<Instant> = None;
            while !stopped.load(Ordering::SeqCst) {
                if last.is_none_or(|at| at.elapsed() >= every) {
                    let _ = keeper.in_progress();
                    last = Some(Instant::now());
                }
                thread::sleep(Duration::from_millis(50));
            }
        });
        InHand { stop, thread: Some(thread) }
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

/// Wait `pause` with the message in hand (`InHand` keeps it in progress). A
/// stop ends the wait at once; once the flow is held, so do a release and a
/// probe a person asked for.
fn hold_wait(h: &Holding, pause: Duration) -> Woken {
    let held = h.generation != 0;
    let until = Instant::now() + pause;
    loop {
        if !RUNNING.load(Ordering::SeqCst) || h.handle.stop.load(Ordering::SeqCst) {
            return Woken::Stop;
        }
        if held && h.handle.release.take(h.generation) {
            return Woken::Release;
        }
        if held && h.handle.probe_now.take(h.generation) {
            return Woken::ProbeNow;
        }
        let now = Instant::now();
        if now >= until {
            return Woken::Due;
        }
        thread::sleep((until - now).min(Duration::from_millis(100)));
    }
}

/// Run the held message again: its outcome, its steps, and the failure it
/// took, if it failed. A rerun is no delivery: a failure the hold does not
/// take (a service that says dead-letter, a secret store that did not
/// answer) counts the message's real deliveries for its catch.
fn run_again(
    h: &mut Holding,
) -> (Result<vjs::Ctx, String>, Option<vjs::Steps>, Option<connectors::answer::Failure>) {
    h.guard.take(h.mark, Some(h.msg.keeper()));
    h.engine.record_steps(record::on());
    h.engine.delivered(Some(h.msg.delivery().map(|d| d.delivered).unwrap_or(1)));
    let outcome = run_into(h.prog, h.event, h.engine, h.batch, h.carried, h.emitting);
    if h.traced {
        for invoked in h.engine.take_spans() {
            metrics::span(invoke_span(&h.handle.spec.name, invoked));
        }
    }
    let steps = h.engine.take_steps();
    let failure = if outcome.is_err() { h.engine.take_failure() } else { None };
    h.guard.put_down();
    (outcome, steps, failure)
}

/// Announce a hold's transition on `<root>.flow.events`, as dead letters are
/// on `<root>.dlq.events`: an ordinary subject a flow or a sink can page
/// someone from. It holds what the runtime wrote itself, never the payload.
fn hold_event(h: &Holding, transition: &str, service: &str, since: u64, probes: u64, status: Option<u16>) {
    let now = now_secs();
    let event = json!({
        "transition": transition, "ts": now, "unit": h.handle.spec.name,
        "service": service, "subject": h.msg.subject, "since": since,
        "held_secs": now.saturating_sub(since), "probes": probes, "status": status,
        "trace_id": format!("{:032x}", h.carried.trace_id),
    });
    let subject = format!("{}.flow.events", h.subj_root);
    let body = serde_json::to_vec(&event).unwrap_or_default();
    if let Err(e) = h.js.publish_traced(&subject, body, h.carried) {
        eprintln!("[vejas] {}: {transition} event not published: {e}", h.handle.spec.name);
    }
}

/// The flow's state while it holds: what `/topology` and `vejas_topology` say.
#[allow(clippy::too_many_arguments)]
fn hold_state(h: &Holding, service: &str, since: u64, error: &str, status: Option<u16>, tries: i64, probes: u64, next: Duration) {
    let behind = h
        .js
        .consumer_info(h.stream, h.durable)
        .ok()
        .and_then(|info| info["num_pending"].as_u64());
    let hold = json!({
        "service": service, "since": since, "last_error": error, "status": status,
        "tries": tries, "probes": probes, "next_probe_at": now_secs() + next.as_secs(),
        "behind": behind, "subject": h.msg.subject, "generation": h.generation,
    });
    set_state(h.handle, |st| {
        st.status = "held".into();
        st.hold = Some(hold);
        st.last_error = Some(error.to_string());
    });
}

/// The hold is over: the flow runs again.
fn hold_over(h: &Holding, service: &str) {
    metrics::set_held(&h.handle.spec.name, service, false);
    set_state(h.handle, |st| {
        st.status = "running".into();
        st.hold = None;
    });
}

/// Hold the message a run failed on because the system of `first.service`
/// did not answer (ADR-0040, point 2). The run is tried again in hand,
/// `DELAY_MS` apart, up to `ATTEMPTS` runs, with nothing announced. Then the
/// flow is held: it says so, and probes, after `DELAY_MS` and twice as long
/// each time up to `PROBE_MAX_MS`, the service that failed last: its
/// `HEALTH_URL` when it has one, the run itself otherwise. Probes are not
/// deliveries. The hold ends with the run that passes, a failure no later try
/// changes, a release, or a stop.
fn hold(h: &mut Holding, first: connectors::answer::Failure, error: String) -> Held {
    let connectors::answer::WhenDown::Hold(mut probe) = first.down.clone() else {
        // only a holding service's failure comes here
        return Held::Ran { outcome: Err(error), steps: None, failure: Some(first), ended: false, note: HoldNote { service: String::new(), millis: 0, tries: 1, probes: 0 } };
    };
    // The hold's waits, its probes and what it says are not the message's:
    // a panic there is put down to none. Its runs are (`run_again`).
    h.guard.put_down();
    let mut service = first.service.clone();
    let delay = first.delay.max(Duration::from_millis(1));
    let attempts = first.attempts.max(1);
    let started = Instant::now();
    let since = now_secs();
    let mut tries: i64 = 1;
    let mut probes: u64 = 0;
    let mut last = (error, first);
    let note = |service: &str, tries: i64, probes: u64| HoldNote {
        service: service.to_string(),
        millis: started.elapsed().as_millis() as u64,
        tries,
        probes,
    };
    // 1. In hand: a blip costs a delay and nothing else.
    while tries < attempts {
        if let Woken::Stop = hold_wait(h, delay) {
            return Held::Stopped;
        }
        tries += 1;
        let (outcome, steps, failure) = run_again(h);
        match failure {
            Some(f) if outcome.is_err() && f.holds() => {
                service = f.service.clone();
                last = (outcome.err().unwrap_or_default(), f);
            }
            failure => {
                let ended = failure.as_ref().is_none_or(|f| !f.retry);
                return Held::Ran { outcome, steps, failure, ended, note: note(&service, tries, probes) };
            }
        }
    }
    // 2. Held: said, and probed until the system answers.
    if let connectors::answer::WhenDown::Hold(p) = &last.1.down {
        probe = p.clone();
    }
    h.generation = (h.handle.holds.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff;
    eprintln!("[vejas] {}: held while {service} is down: {}", h.handle.spec.name, last.0);
    metrics::set_held(&h.handle.spec.name, &service, true);
    hold_event(h, "held", &service, since, probes, last.1.status);
    record_trace(&h.handle.spec.name, &h.msg.subject, false,
        Some(format!("{}, held while {service} is down", last.0)),
        vec![], String::new(), Some(h.event.clone()), None, h.msg.delivery());
    let mut pause = delay.min(probe.max);
    loop {
        hold_state(h, &service, since, &last.0, last.1.status, tries, probes, pause);
        match hold_wait(h, pause) {
            Woken::Stop => {
                hold_event(h, "stopped", &service, since, probes, last.1.status);
                hold_over(h, &service);
                return Held::Stopped;
            }
            Woken::Release => {
                // The held service answers with the failure it gave, and no
                // call is made to it: the catch takes it now, or the message
                // is a dead letter. Calls before it in the flow are made again.
                h.engine.releasing(Some(last.1.clone()));
                tries += 1;
                let (outcome, steps, failure) = run_again(h);
                h.engine.releasing(None);
                hold_event(h, "released", &service, since, probes, last.1.status);
                hold_over(h, &service);
                return Held::Ran { outcome, steps, failure, ended: true, note: note(&service, tries, probes) };
            }
            Woken::Due | Woken::ProbeNow => {}
        }
        probes += 1;
        metrics::inc_probe(&h.handle.spec.name);
        if probe.has_health() {
            if let Err(e) = probe.ask() {
                last.0 = format!("{service}: {e}");
                pause = (pause * 2).min(probe.max);
                continue;
            }
        }
        tries += 1;
        let (outcome, steps, failure) = run_again(h);
        match failure {
            Some(f) if outcome.is_err() && f.holds() => {
                if f.service != service {
                    // another system it calls is down now: probe that one
                    metrics::set_held(&h.handle.spec.name, &service, false);
                    service = f.service.clone();
                    metrics::set_held(&h.handle.spec.name, &service, true);
                }
                let moved = f.service != last.1.service;
                if let connectors::answer::WhenDown::Hold(p) = &f.down {
                    probe = p.clone();
                }
                pause = if moved {
                    // a new system down: its probes start again from its delay
                    f.delay.max(Duration::from_millis(1)).min(probe.max)
                } else {
                    (pause * 2).min(probe.max)
                };
                last = (outcome.err().unwrap_or_default(), f);
            }
            failure => {
                let ended = failure.as_ref().is_none_or(|f| !f.retry);
                // A failure no later try changes ends the hold too: its catch
                // has run, or the message is a dead letter, not resumed.
                let (transition, status) = if ended && outcome.is_err() {
                    ("failed", failure.as_ref().and_then(|f| f.status))
                } else {
                    ("resumed", None)
                };
                hold_event(h, transition, &service, since, probes, status);
                hold_over(h, &service);
                eprintln!("[vejas] {}: {service} answers again, {transition}", h.handle.spec.name);
                return Held::Ran { outcome, steps, failure, ended, note: note(&service, tries, probes) };
            }
        }
    }
}

/// One message at a time on the flow's durable from now on (ADR-0040, point
/// 3), while it holds one: the server delivers no new message of the durable
/// while that one is unacked. The messages the flow gives back are delivered
/// again whatever `max_ack_pending` says, to any instance, and another
/// instance that starts reading the flow gives the durable the server's
/// default back. Should the update fail, the delay after which the messages
/// the flow gives back come back: an ack wait, not at once into a pull.
fn one_at_a_time_now(
    js: &bus::JetStream,
    stream: &str,
    durable: &str,
    source: &[String],
    one_at_a_time: &mut bool,
    name: &str,
) -> Option<Duration> {
    if *one_at_a_time {
        return None;
    }
    match js.create_pull_consumer_with(stream, durable, source, connectors::ack_wait(), None, Some(1)) {
        Ok(_) => {
            *one_at_a_time = true;
            None
        }
        Err(e) => {
            eprintln!("[vejas] {name}: one message at a time not set on {durable}: {e}");
            Some(connectors::ack_wait().max(Duration::from_secs(1)))
        }
    }
}

/// Hold the message at `seq`, which the flow failed on twice after writing
/// the [`MessageGuard::IN_A_ROW`] before it as dead letters (ADR-0015,
/// Amendment E). The caller keeps it in progress. The flow says it holds,
/// in its status and its `hold`, and waits for a stop (a reload, or the
/// runtime's) or a person's release (ADR-0040, point 5): true for a release.
/// A probe asked for is taken, and probes nothing.
fn hold_in_a_row(
    handle: &Handle,
    msg: &bus::Message,
    seq: u64,
    js: &bus::JetStream,
    stream: &str,
    durable: &str,
    subj_root: &str,
) -> bool {
    let name = &handle.spec.name;
    let generation = (handle.holds.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff;
    let since = now_secs();
    let said = format!(
        "stream seq {seq}: the last {} messages the flow took in failed in a row, twice each, and are dead letters, \
         with no run passing since: the fault may be the flow's, or a service's it calls, not the messages'. The \
         flow holds this one, which failed twice too, and the messages after it, until a reload, or a release that \
         makes it a dead letter too",
        MessageGuard::IN_A_ROW
    );
    eprintln!("[vejas] {name}: {said}");
    metrics::inc_breaker_trip(name);
    let behind = js.consumer_info(stream, durable).ok().and_then(|info| info["num_pending"].as_u64());
    let hold = json!({
        "since": since, "last_error": said, "subject": msg.subject, "stream_seq": seq,
        "in_a_row": MessageGuard::IN_A_ROW, "behind": behind, "generation": generation, "service": Value::Null,
    });
    set_state(handle, |st| {
        st.status = "held".into();
        st.last_error = Some(said.clone());
        st.hold = Some(hold);
    });
    // seen as an ADR-0040 hold is (point 4): the gauge, and the event
    metrics::set_held(name, "", true);
    in_a_row_event(js, subj_root, name, "held", msg, seq, since);
    let released = loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break false;
        }
        if handle.release.take(generation) {
            break true;
        }
        if handle.probe_now.take(generation) {
            eprintln!("[vejas] {name}: stream seq {seq}: a probe asked for: the hold waits on no system, nothing to probe");
        }
        thread::sleep(Duration::from_millis(100));
    };
    set_state(handle, |st| {
        st.hold = None;
        if released {
            st.status = "running".into();
        }
    });
    in_a_row_event(js, subj_root, name, if released { "released" } else { "stopped" }, msg, seq, since);
    metrics::set_held(name, "", false);
    if released {
        eprintln!("[vejas] {name}: stream seq {seq}: released: it is a dead letter, and the flow goes on");
    }
    released
}

/// Announce on `<root>.flow.events` that a unit stopped at the message at
/// `seq` after the dead letters in a row before it (ADR-0015, Amendment E),
/// as an ADR-0040 hold is announced (point 4): `held` as it stops, then
/// `released` or `stopped` as that ends. No system is down: `service` is
/// null, and `in_a_row` says why. It holds what the runtime wrote itself,
/// never the payload.
fn in_a_row_event(js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str, msg: &bus::Message, seq: u64, since: u64) {
    let now = now_secs();
    let carried = trace::Hop::begin(trace::of(msg)).context();
    let event = json!({
        "transition": transition, "ts": now, "unit": unit, "service": Value::Null,
        "subject": msg.subject, "stream_seq": seq, "in_a_row": MessageGuard::IN_A_ROW,
        "since": since, "held_secs": now.saturating_sub(since), "probes": 0, "status": Value::Null,
        "trace_id": format!("{:032x}", carried.trace_id),
    });
    let subject = format!("{subj_root}.flow.events");
    let body = serde_json::to_vec(&event).unwrap_or_default();
    if let Err(e) = js.publish_traced(&subject, body, &carried) {
        eprintln!("[vejas] {unit}: {transition} event not published: {e}");
    }
}

/// What settling a run needs of the flow it ran in.
struct Unit<'a> {
    handle: &'a Handle,
    file: &'a Arc<str>,
    version: &'a Arc<str>,
    overlay_of: Option<&'a Arc<str>>,
    js: &'a bus::JetStream,
    durable: &'a str,
    memory: &'a memory::Bucket,
}

/// A message a detect unit's engine took in, and its alerts, held until the
/// batch is confirmed.
struct Alerted {
    msg: bus::Message,
    seq: u64,
    /// Where its alerts are in the batch.
    emits: std::ops::Range<usize>,
    /// Where its alerts went that the batch held.
    subjects: Vec<String>,
    /// Its alerts the batch could not hold, already dead letters.
    parked: Vec<String>,
    hop: trace::Hop,
    start_nanos: u128,
    secs: f64,
    observing: bool,
}

/// Hold the alerts of one run of a detect unit in the batch. They leave all
/// together or not at all (ADR-0032): the first one the batch will not hold, a
/// payload over the server's limit, takes the others back out, and is the error.
fn hold_alerts(
    outbox: &mut bus::Batch,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    carried: &trace::Context,
) -> Result<Vec<String>, String> {
    let first = outbox.held();
    let mut subjects = Vec::with_capacity(emits.len());
    for emit in emits {
        let subject = emit_subject(emit, subj_root, stem);
        if let Err(e) = outbox.publish_traced(&subject, emit.to_payload(), carried) {
            outbox.rollback(first);
            return Err(format!("publish {subject}: {e}"));
        }
        subjects.push(subject);
    }
    Ok(subjects)
}

/// The alerts of a run that the batch would not hold: none left, and each is a
/// dead letter, the one too large cut to fit (see `confirm_alerts`).
#[allow(clippy::too_many_arguments)]
fn park_run(
    js: &bus::JetStream,
    unit: &str,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    error: &str,
    version: &str,
    carried: &trace::Context,
) -> Result<(), String> {
    for emit in emits {
        let subject = emit_subject(emit, subj_root, stem);
        connectors::emit_to_dlq(js, unit, &subject, error, &emit.to_payload(), version, Some(carried), &Default::default())
            .map_err(|de| format!("{error}, and its dead letter failed: {de} (the unit starts again)"))?;
        metrics::inc_dead_letter(unit);
    }
    eprintln!("[vejas] {unit}: {error}: none of the run's {} alerts left, each is a dead letter", emits.len());
    Ok(())
}

/// Confirm the alerts of a detect unit's batch. A message its engine has
/// taken in must not come back to it, where it would count twice, so an alert
/// is never sent again by delivering its message again. One the stream refuses
/// is a dead letter of its own (ADR-0015), whose replay publishes it where it
/// was going, and its message is acked. Gives back those, as their place in the
/// batch and the refusal. An error means the batch is not confirmed, or a
/// refused alert could not be kept: the unit starts again, with a new engine,
/// and its messages come back to it. A unit with a snapshot replays from it and
/// sends the alerts again (at least once, ADR-0031); one whose program keeps
/// state without a store starts empty, as after any crash.
fn confirm_alerts(
    outbox: &mut bus::Batch,
    js: &bus::JetStream,
    unit: &str,
    version: &str,
    trace_of: impl Fn(usize) -> Option<trace::Context>,
) -> Result<Vec<(usize, String)>, String> {
    let refused = outbox
        .confirm_each()
        .map_err(|e| format!("flush before ack failed: {e} (the unit starts again)"))?;
    let mut parked = Vec::with_capacity(refused.len());
    for r in refused {
        let error = format!("publish {}: {}", r.subject, r.error);
        connectors::emit_to_dlq(js, unit, &r.subject, &error, &r.payload, version, trace_of(r.index).as_ref(), &Default::default())
            .map_err(|de| format!("{error}, and its dead letter failed: {de} (the unit starts again)"))?;
        metrics::inc_dead_letter(unit);
        eprintln!("[vejas] {unit}: {error}: the alert is a dead letter");
        parked.push((r.index, error));
    }
    Ok(parked)
}

/// Settle the runs of a batch once it has been confirmed, and give back the
/// messages to ack: the runs that succeeded and the dead letters. A run whose
/// emits the stream stored succeeded, and is recorded so. A run with an emit
/// the stream refused failed as a run that errs does: its message comes back
/// after ack_wait, and is a dead letter once its deliveries are spent
/// (ADR-0015), or at once when no delivery could change the refusal (a
/// message over the stream's size limit). Its other emits may be stored
/// already, and are sent again with it (at least once). A batch that is not
/// confirmed acks none of its runs, and each redelivers.
fn settle(ran: Vec<Ran>, confirmed: &Result<bus::Answered, String>, unit: &Unit, guard: &mut MessageGuard) -> Vec<bus::Message> {
    let name = &unit.handle.spec.name;
    let mut acked = Vec::with_capacity(ran.len());
    // each run's message is in hand as it is settled, for the supervisor to
    // read if it panics (`MessageGuard`), what answers for it being with the
    // round's (`MessageGuard::done`); none once they are
    for mut run in ran {
        guard.take(run.mark, None);
        let failed = match confirmed {
            Err(e) => Some((format!("flush before ack failed: {e} (redelivers)"), false)),
            Ok(answered) => answered
                .refused
                .iter()
                .find(|r| run.emits.contains(&r.index))
                .map(|r| (format!("publish {}: {}", r.subject, r.error), r.lasting)),
        };
        let msg = &run.msg;
        let Some((error, lasting)) = failed else {
            // a run passed: no dead letter in a row stands
            guard.ran();
            let emits = run.subjects.len() as u64;
            metrics::observe(name, true, emits, run.secs);
            // The emits the stream dropped for a copy it holds (ADR-0043):
            // a redelivery of a message whose run was stored, run again.
            // Counted, and in the record, sampled or not.
            let duplicates: Vec<usize> = match confirmed {
                Ok(answered) => answered
                    .duplicates
                    .iter()
                    .filter(|i| run.emits.contains(i))
                    .map(|i| i - run.emits.start)
                    .collect(),
                Err(_) => Vec::new(),
            };
            if !duplicates.is_empty() {
                metrics::inc_emit_duplicates(name, duplicates.len() as u64);
                if let Some(options) = run.options.as_mut() {
                    options.duplicates = duplicates.clone();
                }
            }
            // Its emits are stored: what it remembers is marked now. A mark
            // that fails leaves the run done, its emits out: a later copy of
            // the message is processed again, as it was before marks.
            let remembered = unit.memory.write(&run.marks);
            unit.memory.release(&run.marks);
            if let Err(e) = &remembered {
                eprintln!("[vejas] {name}: remember: {e}");
                set_state(unit.handle, |st| st.last_error = Some(format!("remember: {e}")));
            }
            // a mark that was not written is in the record, sampled or not,
            // as a failed run is, and so is an emit dropped for a duplicate
            if run.observing && (run.hop.sampled || remembered.is_err() || !duplicates.is_empty()) {
                let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos)
                    .attr("vejas.emits", emits);
                let span = if duplicates.is_empty() { span } else { span.attr("vejas.emit.duplicates", duplicates.len() as i64) };
                let span = match &run.held {
                    Some(note) => note.on(span),
                    None => span,
                };
                let span = match &remembered {
                    Ok(()) if run.marks.is_empty() => span,
                    Ok(()) => span.attr("vejas.remembered", run.marks.len() as i64),
                    Err(e) => span.attr("vejas.remember.error", e.clone()),
                };
                let extras = record::Extras::new()
                    .emits(run.subjects.clone())
                    .input(&msg.data)
                    .steps(run.steps)
                    .options(run.options)
                    .envelope(run.envelope);
                record::end(span, extras);
            }
            // The preview is derived from the stored event when /events is
            // read; serialising it here cost every message a second walk of
            // its JSON.
            record_trace(name, &msg.subject, true, None, run.subjects, String::new(), Some(run.event), Some(&run.hop), msg.delivery());
            acked.push(run.msg);
            continue;
        };
        metrics::observe(name, false, 0, run.secs);
        unit.memory.release(&run.marks);
        let mut said = error.clone();
        let mut dead_lettered = false;
        // An emit the stream refused fails the run, and its deliveries count;
        // a batch the bus did not confirm only redelivers.
        let delivered = msg.delivery().map(|i| i.delivered).unwrap_or(1);
        if confirmed.is_ok() {
            eprintln!("[vejas] {name}: {error}");
            set_state(unit.handle, |st| st.last_error = Some(error.clone()));
            if lasting || delivered >= MAX_DELIVERIES {
                let carried = run.hop.context();
                let message = msg.delivery().map(|d| d.message());
                match connectors::to_dlq(unit.js, name, &msg.subject, delivered, &error, &msg.data, unit.version, Some(&carried), message, unit.durable, &msg.envelope()) {
                    Ok(()) => {
                        dead_lettered = true;
                        metrics::inc_dead_letter(name);
                        said = if lasting {
                            format!("{error} — dead-lettered at once: no delivery could change it")
                        } else {
                            format!("{error} — dead-lettered after {delivered} deliveries")
                        };
                    }
                    Err(de) => {
                        said = format!("{error} — DLQ publish failed: {de}");
                        let _ = msg.nak();
                    }
                }
            }
        }
        if run.observing {
            let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos);
            let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
            record::end(span.failed(error), record::Extras::new().input(&msg.data).steps(run.steps));
        }
        record_trace(name, &msg.subject, false, Some(said), vec![], String::new(), Some(run.event), Some(&run.hop), msg.delivery());
        if dead_lettered {
            acked.push(run.msg);
        }
    }
    guard.round_settled();
    acked
}

/// Settle the runs of a round so far, before its end (ADR-0002): the
/// stream's answers confirm their emits, then each run is settled, and the
/// messages of those settled are acked. A batch the bus does not confirm
/// acks none, and they redeliver.
fn settle_ran(
    nc: &bus::Bus,
    batch: &mut bus::Batch,
    ran: Vec<Ran>,
    settled: &mut Settled,
    unit: &Unit,
    guard: &mut MessageGuard,
) {
    let confirmed = batch.confirm_answered();
    if let Err(e) = &confirmed {
        eprintln!("[vejas] {}: flush before ack failed: {e} (batch redelivers)", unit.handle.spec.name);
    }
    #[cfg(feature = "test-faults")]
    faults::confirm(ran.iter().map(|r| &r.msg.data[..]));
    let acked = settle(ran, &confirmed, unit, guard);
    for done in &acked {
        settled.add(done);
    }
    if let Err(e) = nc.ack_all(&acked) {
        eprintln!("[vejas] {}: ack: {e} (redelivers)", unit.handle.spec.name);
    }
}

/// A message a flow panicked on twice, each time in an attempt of its own
/// (ADR-0015, Amendment E): it is not run a third time. Its dead letter, with
/// a fixed id (`letter_once`), then its ack. A letter the queue drops for a
/// copy it holds is this message's own, as its id names the message by its
/// sequence and the time the stream stored it, and the message is acked too.
/// A letter the queue refuses leaves the message unacked: it comes back a
/// second later, then twice as late each time, up to 30 s, and its letter is
/// tried again. Its run is counted failed once, at the first refusal or at
/// the letter, and recorded at its first refusal and at its letter.
#[allow(clippy::too_many_arguments)]
fn letter_after_panics(
    unit: &Unit,
    stream: &str,
    msg: &bus::Message,
    mark: MessageMark,
    panics: u32,
    guard: &mut MessageGuard,
    settled: &mut Settled,
) {
    let name = &unit.handle.spec.name;
    let seq = mark.seq;
    let err = format!("the flow panicked on it {panics} times: {}", guard.text_of(seq));
    let hop = trace::Hop::begin(trace::of(msg));
    let start_nanos = metrics::now_nanos();
    let id = letter_id(name, unit.version, stream, mark);
    let refused_before = guard.refusals(seq);
    let written = letter_once(
        unit.js,
        name,
        &msg.subject,
        i64::from(panics),
        &err,
        &msg.data,
        unit.version,
        Some(&hop.context()),
        msg.delivery().map(|d| d.message()),
        unit.durable,
        &msg.envelope(),
        &id,
    );
    let (said, recorded) = match &written {
        Ok(stored) => {
            if *stored {
                metrics::inc_dead_letter(name);
            }
            if refused_before == 0 {
                metrics::observe(name, false, 0, 0.0);
            }
            eprintln!("[vejas] {name}: stream seq {seq}: {err}: a dead letter");
            set_state(unit.handle, |st| st.last_error = Some(err.clone()));
            let _ = msg.ack();
            settled.add(msg);
            // forgotten, and counted in the row (`MessageGuard::trips`)
            guard.wrote_letter(mark);
            (format!("{err} — dead-lettered"), true)
        }
        Err(de) => {
            let tries = guard.refused(seq);
            let pause = Duration::from_secs(1u64 << (tries - 1).min(5)).min(Duration::from_secs(30));
            let said = format!("{err}, and its dead letter failed: {de}; it is tried again in {} s", pause.as_secs());
            eprintln!("[vejas] {name}: stream seq {seq}: {said}");
            set_state(unit.handle, |st| st.last_error = Some(said.clone()));
            let _ = msg.nak_after(pause);
            if tries == 1 {
                metrics::observe(name, false, 0, 0.0);
            }
            (said, tries == 1)
        }
    };
    if !recorded {
        return;
    }
    if metrics::observing() {
        let span = hop_span(&hop, name, unit.file, msg, unit.version, unit.overlay_of, start_nanos);
        let span = if written.is_ok() { span.attr("vejas.dlq", true) } else { span };
        record::end(span.failed(err), record::Extras::new().input(&msg.data));
    }
    record_trace(name, &msg.subject, false, Some(said), vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
}

/// The span of one hop of a flow or detect unit on the bus (ADR-0034): kind
/// CONSUMER, its parent the span that published the message.
fn hop_span(
    hop: &trace::Hop,
    unit: &str,
    file: &Arc<str>,
    msg: &bus::Message,
    version: &Arc<str>,
    baseline: Option<&Arc<str>>,
    start_nanos: u128,
) -> metrics::Span {
    let mut span = metrics::Span::hop(hop, metrics::Kind::Consumer, unit, start_nanos)
        .messaging("process", &msg.subject)
        .attr("code.file.path", metrics::Attr::Computed(file.clone()));
    if !version.is_empty() {
        span = span.attr("vejas.flow.version", metrics::Attr::Computed(version.clone()));
    }
    if let Some(baseline) = baseline {
        span = span.attr("vejas.flow.baseline", metrics::Attr::Computed(baseline.clone()));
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
}

/// An `invoke` a hop made, as a span under the hop (or under the invoke that
/// made it).
fn invoke_span(unit: &str, invoked: vjs::InvokeSpan) -> metrics::Span {
    let mut span = metrics::Span::hop(&invoked.hop, metrics::Kind::Internal, unit, invoked.start_nanos)
        .attr("code.function.name", invoked.service.clone())
        .attr("code.file.path", invoked.file);
    span.name = format!("invoke {}", invoked.service);
    span.end_nanos = invoked.end_nanos;
    match invoked.error {
        Some(e) => span.failed(e),
        None => span,
    }
}

/// Where a detect unit publishes an emit: the subject its `.to()` names, else
/// `<root>.detect.<unit>.<stream>`.
fn emit_subject(emit: &varpulis_engine::Emit, subj_root: &str, stem: &str) -> String {
    emit.sink
        .as_ref()
        .and_then(|s| s.topic.clone())
        .unwrap_or_else(|| format!("{subj_root}.detect.{stem}.{}", emit.stream))
}

/// Publish what a detect unit's engine emitted with no message behind it:
/// windows that time closed on quiet sources (a tick), or the timers that came
/// due (`timer`). Each such run starts a trace of its own, and its alerts take
/// the path of an event's: held, confirmed, a dead letter when refused. There
/// is no message to ack, so a crash before the next snapshot replays and emits
/// them again.
#[allow(clippy::too_many_arguments)]
fn publish_unprompted(
    outbox: &mut bus::Batch,
    js: &bus::JetStream,
    unit: &str,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    version: &Arc<str>,
    timer: bool,
) -> Result<(), String> {
    let hop = trace::Hop::begin(None);
    let carried = hop.context();
    let start_nanos = metrics::now_nanos();
    let (subjects, mut lost) = match hold_alerts(outbox, emits, subj_root, stem, &carried) {
        Ok(subjects) => (subjects, None),
        Err(error) => {
            park_run(js, unit, emits, subj_root, stem, &error, version, &carried)?;
            (Vec::new(), Some(error))
        }
    };
    // No message to deliver again stands behind them: see `confirm_alerts`.
    let confirmed = confirm_alerts(outbox, js, unit, version, |_| Some(carried.clone()));
    let dead = lost.is_some() || confirmed.as_ref().is_ok_and(|parked| !parked.is_empty());
    match &confirmed {
        Ok(parked) => {
            if let Some((_, e)) = parked.first() {
                lost.get_or_insert(e.clone());
            }
        }
        Err(e) => lost = Some(e.clone()),
    }
    if timer {
        metrics::observe_timer_emits(unit, emits.len() as u64);
    } else {
        metrics::observe_tick_emits(unit, emits.len() as u64);
    }
    if metrics::wants(hop.sampled, lost.is_some()) {
        let span = metrics::Span::hop(&hop, metrics::Kind::Producer, unit, start_nanos)
            .attr("vejas.flow.version", metrics::Attr::Computed(version.clone()))
            .attr("vejas.emits", emits.len() as u64);
        let span = if timer { span.attr("vejas.timer", true) } else { span };
        let span = if dead { span.attr("vejas.dlq", true) } else { span };
        record::end(
            match lost {
                Some(e) => span.failed(e),
                None => span,
            },
            record::Extras::new().emits(subjects),
        );
    }
    confirmed.map(|_| ())
}

/// Whether a detect unit takes its snapshot now: something moved since the
/// last one (a message acked, a timer fired), nothing waits for redelivery,
/// and the cadence is reached.
fn snapshot_due(moved: bool, acks: u64, retrying: bool, since: Duration, every_acks: u64, every: Duration) -> bool {
    moved && !retrying && (acks >= every_acks || since >= every)
}

/// Where a detect unit's snapshots start from: the stream sequence below the
/// consumer's start, raised to the floor its first snapshot recorded, and
/// whether that is a position a snapshot taken after a timer can stand for.
/// A unit without a consumer has no position to keep, so any will do.
fn snapshot_base(start: Option<u64>, first_floor: Option<u64>, consumes: bool) -> (u64, bool) {
    let below_start = start.map(|seq| seq.saturating_sub(1));
    let base = below_start.into_iter().chain(first_floor).max();
    (base.unwrap_or(0), base.is_some() || !consumes)
}

/// A message as a unit's guard tells one from another: its stream sequence,
/// and when the stream stored it, as its delivery says. A stream deleted and
/// made again under the same name gives its sequences to other messages,
/// stored at other times (ADR-0015, Amendment E).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct MessageMark {
    seq: u64,
    stored: Option<i64>,
}

impl MessageMark {
    fn of(msg: &bus::Message) -> Self {
        msg.delivery()
            .map_or_else(MessageMark::default, |d| MessageMark { seq: d.stream_seq, stored: d.stored })
    }
}

/// Which message a unit takes in now, and the ones it panicked on (ADR-0015,
/// Amendments D and E), kept by the unit's supervisor across the unit's
/// attempts: a panic unwinds everything an attempt holds, and the next
/// attempt reads here which message was in hand. A detect unit keeps one in
/// its [`PanicGuard`]; a flow keeps its own (`supervise_vjs`).
///
/// A message is the same message when it has the same stream sequence and
/// was stored at the same time, in the same version of the unit. After one
/// panic on it, the unit takes it in once more, alone, once the messages
/// before it are settled. After two, it is a dead letter, and is not taken
/// in again. A new version forgets them: each gets two tries of its own.
///
/// The guard keeps [`MessageGuard::KEPT`] such messages at most, and an
/// attempt starts by forgetting those the consumer acked since. When it
/// holds that many, it keeps the first in the stream: a panic on a message
/// before the last of them takes that one's place, and a panic on a message
/// after them all is not counted, the unit's backoff pacing its restarts
/// until one of them is settled.
///
/// It also counts the messages the unit wrote as dead letters for their
/// panics, in a row: see [`MessageGuard::trips`].
#[derive(Default)]
struct MessageGuard {
    /// The version the attempt runs.
    version: String,
    /// The message in hand: set as the unit takes it in, cleared once that
    /// returns. Its keeper answers for it after a panic.
    in_hand: Option<MessageMark>,
    keeper: Option<bus::Keeper>,
    /// What answers for the messages of the runs done in the round and not
    /// settled yet, in the order they were taken (a flow's).
    unsettled: Vec<bus::Keeper>,
    /// The messages the unit panicked on, by stream sequence.
    suspects: BTreeMap<u64, Suspect>,
    /// The messages written as dead letters for their panics since a run
    /// last passed.
    in_a_row: u32,
}

#[derive(Debug)]
struct Suspect {
    stored: Option<i64>,
    panics: u32,
    /// The last panic's text.
    text: String,
    /// The tries of its dead letter the queue refused.
    refused: u32,
}

impl MessageGuard {
    /// The panics on one message after which it is a dead letter.
    const LIMIT: u32 = 2;
    /// The messages the guard keeps at most.
    const KEPT: usize = 16;
    /// The dead letters in a row after which the unit holds.
    const IN_A_ROW: u32 = 3;

    /// An attempt starts on `version`. The messages of another version are
    /// forgotten, and so are the letters in a row: the unit's file changed,
    /// or a version was promoted. A reload starts a supervisor of its own,
    /// with a guard of its own.
    fn begin(&mut self, version: &str) {
        self.put_down();
        self.unsettled.clear();
        if self.version != version {
            self.suspects.clear();
            self.in_a_row = 0;
        }
        self.version = version.to_string();
    }

    /// The consumer acked every message up to `floor`: none of them comes
    /// back, and the guard forgets them.
    fn acked_to(&mut self, floor: u64) {
        self.suspects.retain(|&seq, _| seq > floor);
    }

    /// The message `mark` is in hand now, and `keeper` answers for it.
    fn take(&mut self, mark: MessageMark, keeper: Option<bus::Keeper>) {
        self.in_hand = Some(mark);
        self.keeper = keeper;
    }

    /// No message is in hand: a panic now is put down to none.
    fn put_down(&mut self) {
        self.in_hand = None;
        self.keeper = None;
    }

    /// The run of the message in hand is done, and is settled with its
    /// round: what answers for its message waits with the others until then.
    fn done(&mut self) {
        self.in_hand = None;
        self.unsettled.extend(self.keeper.take());
    }

    /// The runs done so far are settled, and no message is in hand.
    fn round_settled(&mut self) {
        self.put_down();
        self.unsettled.clear();
    }

    /// Whether the unit panicked on any message the guard keeps.
    fn any(&self) -> bool {
        !self.suspects.is_empty()
    }

    /// How many times the unit panicked on the message `mark`.
    fn panics_on(&self, mark: MessageMark) -> u32 {
        self.suspects
            .get(&mark.seq)
            .filter(|s| s.stored == mark.stored)
            .map_or(0, |s| s.panics)
    }

    /// The text of the last panic on the message at `seq`.
    fn text_of(&self, seq: u64) -> &str {
        self.suspects.get(&seq).map_or("", |s| s.text.as_str())
    }

    /// The unit took the message `mark` in again, and returned: it was not
    /// that message.
    fn passed(&mut self, mark: MessageMark) {
        if self.panics_on(mark) > 0 {
            self.suspects.remove(&mark.seq);
        }
    }

    /// The stream was made again: the messages kept are of the stream that
    /// was.
    fn forget(&mut self) {
        self.suspects.clear();
    }

    /// A run passed: no dead letter in a row stands.
    fn ran(&mut self) {
        self.in_a_row = 0;
    }

    /// The message `mark` is a dead letter for its panics: the guard forgets
    /// it, and counts it in the row.
    fn wrote_letter(&mut self, mark: MessageMark) {
        self.passed(mark);
        self.in_a_row = self.in_a_row.saturating_add(1);
    }

    /// Whether the unit holds the message it would write as a dead letter
    /// now, instead of writing it: the last [`MessageGuard::IN_A_ROW`]
    /// messages it wrote so were written with no run passing since the first
    /// of them. A fault outside the messages (a service edited, a system's
    /// answer, a secret) would otherwise send the stream into the dead
    /// letters, message after message, to be replayed out of their order. A
    /// held unit keeps them, in order, until someone acts.
    fn trips(&self) -> bool {
        self.in_a_row >= Self::IN_A_ROW
    }

    /// How many times the queue refused the dead letter of the message at
    /// `seq`.
    fn refusals(&self, seq: u64) -> u32 {
        self.suspects.get(&seq).map_or(0, |s| s.refused)
    }

    /// The queue refused the dead letter of the message at `seq` once more:
    /// how many times so far.
    fn refused(&mut self, seq: u64) -> u32 {
        self.suspects.get_mut(&seq).map_or(1, |s| {
            s.refused = s.refused.saturating_add(1);
            s.refused
        })
    }

    /// The attempt ended in a panic: put it down to the message in hand, if
    /// there was one. Its stream sequence, and the panics on it so far: none
    /// when the guard, full, does not count it.
    fn panicked(&mut self, text: &str) -> Option<(u64, u32)> {
        let mark = self.in_hand.take()?;
        if let Some(s) = self.suspects.get_mut(&mark.seq).filter(|s| s.stored == mark.stored) {
            s.panics += 1;
            s.text = text.to_string();
            return Some((mark.seq, s.panics));
        }
        // a message the guard does not keep, or another one at that
        // sequence, which takes its place
        if !self.suspects.contains_key(&mark.seq) && self.suspects.len() >= Self::KEPT {
            let last = self.suspects.keys().next_back().copied().unwrap_or(0);
            if mark.seq > last {
                return Some((mark.seq, 0));
            }
            self.suspects.remove(&last);
        }
        let suspect = Suspect { stored: mark.stored, panics: 1, text: text.to_string(), refused: 0 };
        self.suspects.insert(mark.seq, suspect);
        Some((mark.seq, 1))
    }

    /// What answers for the messages taken and not settled when the attempt
    /// ended, in the order they were taken, the one in hand last: the
    /// restart gives them back, so that they come back at once, in that
    /// order, instead of after their ack wait. The server ignores what it
    /// is told of a message acked since, which is not pending any more.
    fn give_back(&mut self) -> Vec<bus::Keeper> {
        let mut back = std::mem::take(&mut self.unsettled);
        back.extend(self.keeper.take());
        back
    }
}

/// What a detect unit's supervisor keeps, across the unit's attempts, of
/// where it panicked (ADR-0015, Amendment D). A panic unwinds the attempt and
/// the engine with it, whose state may hold half an update: the next attempt
/// rebuilds it from the snapshot and the replay, as after any restart, and
/// reads here which message ([`MessageGuard`]), or which snapshot, the engine
/// was taking in.
///
/// After one panic on a message the engine is fed it once more, alone in its
/// batch, once the messages before it are settled and, for a unit with
/// state, a snapshot stands for them. After two it is not fed again: it is a
/// dead letter. A snapshot whose restore panicked twice is dropped, as one of
/// another version is.
///
/// The guard also keeps the messages a unit with a store wrote as dead
/// letters since its last snapshot: a restart from an earlier snapshot
/// replays them, and none is written again, however many other messages
/// panicked since. One the engine never took in (it panicked on it twice, or
/// its payload is not an event) is acked without being fed; one the engine
/// took in before it failed is fed again, so that the state rebuilt holds it
/// as the state before did.
#[derive(Default)]
struct PanicGuard {
    /// The message the engine takes in now, and the one it panicked on.
    message: MessageGuard,
    /// The snapshot the engine restores now: set just before it restores
    /// it, cleared when the restore returns.
    restoring: Option<SnapshotMark>,
    /// The snapshot whose restore panicked, and how many times.
    bad_snapshot: Option<(SnapshotMark, u32)>,
    /// The messages of this version written as dead letters, until a
    /// snapshot stands for them, by stream sequence, each with the time the
    /// stream stored it and whether the engine took it in.
    lettered: BTreeMap<u64, (Option<i64>, bool)>,
}

/// A snapshot as the guard tells one from another: the version it was taken
/// of, the stream sequence it stands for, when it was taken.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SnapshotMark {
    version: String,
    seq: u64,
    taken_at: u64,
}

impl SnapshotMark {
    fn of(snap: &connectors::Snapshot) -> Self {
        SnapshotMark { version: snap.version.to_string(), seq: snap.seq, taken_at: snap.taken_at }
    }
}

/// What a panic is put down to.
#[derive(Debug, PartialEq)]
enum Blame {
    /// The message at this stream sequence, for the `panics`-th time.
    Message { seq: u64, panics: u32 },
    /// The restore of the snapshot standing for this sequence, for the
    /// `panics`-th time.
    Restore { seq: u64, panics: u32 },
    /// Neither: a timer, a tick, a snapshot taken.
    Elsewhere,
}

impl PanicGuard {
    /// The panics on one message after which it is a dead letter, and on the
    /// restore of one snapshot after which it is dropped.
    const LIMIT: u32 = MessageGuard::LIMIT;

    /// An attempt starts on `version`. A message of another version is
    /// forgotten, and so are its letters: the unit reloaded, or its file
    /// changed.
    fn begin(&mut self, version: &str) {
        if self.message.version != version {
            self.lettered.clear();
        }
        self.message.begin(version);
        self.restoring = None;
    }

    /// The message `mark` is a dead letter, and the engine took it in or not:
    /// until a snapshot stands for it, a replay writes it again never, and
    /// feeds it again only if the engine took it in.
    fn lettered(&mut self, mark: MessageMark, taken_in: bool) {
        self.lettered.insert(mark.seq, (mark.stored, taken_in));
    }

    /// Whether the message `mark` is a dead letter no snapshot stands for. A
    /// message at its sequence stored at another time, in a stream made
    /// again that the attempt did not see, is another message.
    fn was_lettered(&self, mark: MessageMark) -> bool {
        self.lettered.get(&mark.seq).is_some_and(|&(stored, _)| stored == mark.stored)
    }

    /// Whether a replay acks the message `mark` without feeding it: a dead
    /// letter no snapshot stands for, which the engine never took in.
    fn skips(&self, mark: MessageMark) -> bool {
        self.lettered.get(&mark.seq) == Some(&(mark.stored, false))
    }

    /// A snapshot stands for every message up to `seq`: no restart replays
    /// them.
    fn snapshot_at(&mut self, seq: u64) {
        self.lettered.retain(|&s, _| s > seq);
    }

    /// The stream was made again: the sequences kept are of the stream that
    /// was, the dead letters' and the suspect's.
    fn stream_made_again(&mut self) {
        self.lettered.clear();
        self.message.forget();
    }

    /// How many times the engine panicked on the message `mark`.
    fn panics_on(&self, mark: MessageMark) -> u32 {
        self.message.panics_on(mark)
    }

    /// The text of the last panic on the message at `seq`.
    fn text_of(&self, seq: u64) -> &str {
        self.message.text_of(seq)
    }

    /// The engine took the message `mark` in again, and returned: it was not
    /// that message.
    fn passed(&mut self, mark: MessageMark) {
        self.message.passed(mark);
    }

    /// The attempt ended in a panic: put it down to what the engine was
    /// taking in.
    fn panicked(&mut self, text: &str) -> Blame {
        if let Some((seq, panics)) = self.message.panicked(text) {
            return Blame::Message { seq, panics };
        }
        if let Some(mark) = self.restoring.take() {
            let seq = mark.seq;
            let panics = match &mut self.bad_snapshot {
                Some((m, n)) if *m == mark => {
                    *n += 1;
                    *n
                }
                _ => {
                    self.bad_snapshot = Some((mark, 1));
                    1
                }
            };
            return Blame::Restore { seq, panics };
        }
        Blame::Elsewhere
    }

    /// Whether `mark` is a snapshot whose restore panicked twice: the unit
    /// drops it.
    fn drops(&self, mark: &SnapshotMark) -> bool {
        self.bad_snapshot.as_ref().is_some_and(|(m, n)| m == mark && *n >= Self::LIMIT)
    }
}

impl Blame {
    /// The log line of a panic put down to this, `text` being the panic's.
    fn said(&self, text: &str) -> String {
        match *self {
            Blame::Message { seq, panics: 0 } => format!(
                "panic on the message at stream seq {seq}: {text}; not counted, the unit keeping {} such messages \
                 already: it starts again",
                MessageGuard::KEPT
            ),
            Blame::Message { seq, panics } if panics < PanicGuard::LIMIT => {
                format!("panic on the message at stream seq {seq}: {text}; it is fed once more after the restart")
            }
            Blame::Message { seq, .. } => {
                format!("panic on the message at stream seq {seq}, again: {text}; it is a dead letter after the restart")
            }
            Blame::Restore { seq, panics } if panics < PanicGuard::LIMIT => format!(
                "panic restoring its snapshot (stream seq {seq}): {text}; it is restored once more after the restart"
            ),
            Blame::Restore { seq, .. } => {
                format!("panic restoring its snapshot (stream seq {seq}), again: {text}; it is dropped at the restart")
            }
            Blame::Elsewhere => format!("panic with no message and no snapshot in hand: {text}; it starts again"),
        }
    }
}

/// The id of a unit's dead letter for a message, its `Nats-Msg-Id`
/// (ADR-0015, Amendments D and E): the unit, the version that wrote the
/// letter, and the message: its stream, its sequence there, and when the
/// stream stored it. A letter the queue drops for a copy it holds is then
/// the letter of this very message, never of another one a stream made
/// again gave the same sequence.
fn letter_id(unit: &str, version: &str, stream: &str, mark: MessageMark) -> String {
    let token = connectors::dlq_unit_token(unit);
    match mark.stored {
        Some(at) => format!("{token}:{version}:{stream}:{}:{at}", mark.seq),
        None => format!("{token}:{version}:{stream}:{}", mark.seq),
    }
}

/// A dead letter whose id is [`letter_id`], written once
/// (`connectors::to_dlq_once`): a detect unit's, and a flow's for a message
/// it panicked on twice.
#[allow(clippy::too_many_arguments)]
fn letter_once(
    js: &bus::JetStream,
    unit: &str,
    subject: &str,
    attempts: i64,
    err: &str,
    payload: &[u8],
    version: &str,
    carried: Option<&trace::Context>,
    message: Option<u64>,
    consumer: &str,
    envelope: &vejas_connector::envelope::Envelope,
    id: &str,
) -> Result<bool, String> {
    #[cfg(feature = "test-faults")]
    faults::letter()?;
    connectors::to_dlq_once(js, unit, subject, attempts, err, payload, version, carried, message, consumer, envelope, id)
}

/// A dead letter the queue refused, of a message nak'd for redelivery: what
/// it takes to write it again without that redelivery, while the unit waits
/// for a snapshot (see `supervise_detect`).
struct HeldLetter {
    subject: String,
    payload: Vec<u8>,
    envelope: vejas_connector::envelope::Envelope,
    message: Option<u64>,
    attempts: i64,
    err: String,
    carried: trace::Context,
}

// The faults are for debug builds: a build without debug assertions that
// asks for them stops here, whatever builds it.
#[cfg(all(feature = "test-faults", not(debug_assertions)))]
compile_error!("the test-faults feature is for debug builds: no release build may hold its faults");

/// Faults a test makes, with the `test-faults` feature, which no release
/// build and no image enables: `e2e/detect-poison.sh` and
/// `e2e/flow-poison.sh` run on a build of its own, in a CI job of its own.
/// Each one does, where the test says, what a unit can meet: a detect unit's
/// engine panics, or a flow's run, its store refuses a snapshot, its dead
/// letter queue refuses a letter, a batch ends early.
#[cfg(feature = "test-faults")]
mod faults {
    /// `VEJAS_TEST_PANIC_FEED`: a message whose payload holds this text
    /// panics as the engine takes it in.
    pub fn feed(payload: &[u8]) {
        panic_on("VEJAS_TEST_PANIC_FEED", payload);
    }

    /// `VEJAS_TEST_PANIC_RUN`: a message whose payload holds this text
    /// panics as a flow runs it, once its run held its emits.
    pub fn run(payload: &[u8]) {
        panic_on("VEJAS_TEST_PANIC_RUN", payload);
    }

    /// `VEJAS_TEST_PANIC_CONFIRM`: a flow's round that ran a message whose
    /// payload holds this text panics once the bus confirmed the round's
    /// emits, before its runs are settled: no message is in hand then.
    pub fn confirm<'a>(payloads: impl IntoIterator<Item = &'a [u8]>) {
        for payload in payloads {
            panic_on("VEJAS_TEST_PANIC_CONFIRM", payload);
        }
    }

    fn panic_on(var: &str, payload: &[u8]) {
        let Ok(mark) = std::env::var(var) else {
            return;
        };
        if !mark.is_empty() && payload.windows(mark.len()).any(|w| w == mark.as_bytes()) {
            panic!("test fault: the payload holds {mark}");
        }
    }

    /// `VEJAS_TEST_FAIL_REQUEST`: a request of the panel and API server whose
    /// path holds this text stops on an error as its handling starts.
    pub fn request(path: &str) {
        panic_on("VEJAS_TEST_FAIL_REQUEST", path.as_bytes());
    }

    /// `VEJAS_TEST_FAIL_API_FLOW`: a request to an `api` flow whose body
    /// holds this text stops on an error once its run's marks are held,
    /// before its emits leave.
    pub fn api_flow(body: &[u8]) {
        panic_on("VEJAS_TEST_FAIL_API_FLOW", body);
    }

    /// `VEJAS_TEST_FAIL_API_FLOW_EMITTED`: a request to an `api` flow whose
    /// body holds this text stops on an error once its emits are stored,
    /// before its marks are written.
    pub fn api_flow_emitted(body: &[u8]) {
        panic_on("VEJAS_TEST_FAIL_API_FLOW_EMITTED", body);
    }

    /// `VEJAS_TEST_PANIC_RESTORE`: the unit of this name panics as it
    /// restores its snapshot.
    pub fn restore(unit: &str) {
        if std::env::var("VEJAS_TEST_PANIC_RESTORE").is_ok_and(|u| u == unit) {
            panic!("test fault: {unit} restores its snapshot");
        }
    }

    /// `VEJAS_TEST_BATCH_MAX`: at most this many messages in a batch, else
    /// `default`. With 1, a message the engine panicked on is always first
    /// in its batch, as it is when it opens a pull round.
    pub fn batch_max(default: usize) -> usize {
        std::env::var("VEJAS_TEST_BATCH_MAX").ok().and_then(|v| v.parse().ok()).filter(|&n| n >= 1).unwrap_or(default)
    }

    /// `VEJAS_TEST_DLQ_REFUSED`: while the file it names exists, the dead
    /// letter queue refuses every letter written once (`letter_once`).
    pub fn letter() -> Result<(), String> {
        match std::env::var("VEJAS_TEST_DLQ_REFUSED") {
            Ok(path) if std::path::Path::new(&path).exists() => Err("test fault: the queue refuses the letter".into()),
            _ => Ok(()),
        }
    }

    /// `VEJAS_TEST_SNAPSHOT_REFUSED`: while the file it names exists, the
    /// store refuses every snapshot.
    pub fn snapshot() -> Result<(), String> {
        match std::env::var("VEJAS_TEST_SNAPSHOT_REFUSED") {
            Ok(path) if std::path::Path::new(&path).exists() => Err("test fault: the store refuses the snapshot".into()),
            _ => Ok(()),
        }
    }
}

/// The timers' clock in an engine snapshot, if their schedules had started.
fn timer_clock_of(snapshot: &[u8]) -> Option<varpulis_engine::DateTime<varpulis_engine::Utc>> {
    let v: Value = serde_json::from_slice(snapshot).ok()?;
    let ns = v.get("timers")?.get("clock_ns")?.as_i64()?;
    Some(varpulis_engine::DateTime::from_timestamp_nanos(ns))
}

/// A wall clock that stepped back behind the timers' clock: nothing fires
/// until it catches up, by the size of the step. Said once an attempt, on the
/// log and, within the losses' once-a-minute limit, on `<root>.flow.events`.
#[derive(Default)]
struct ClockWatch {
    said: bool,
}

impl ClockWatch {
    fn check(
        &mut self,
        unit: &str,
        clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
        now: varpulis_engine::DateTime<varpulis_engine::Utc>,
        js: &bus::JetStream,
        subj_root: &str,
    ) {
        let Some(step) = clock.filter(|c| now < *c).map(|c| (c - now).num_milliseconds()) else {
            return;
        };
        if self.said {
            return;
        }
        self.said = true;
        eprintln!(
            "[vejas] {unit}: the wall clock is {step} ms behind the timers' clock: \
             no timer fires until it catches up"
        );
        if metrics::clock_step_news(unit) {
            let event = json!({ "transition": "clock_back", "ts": now_secs(), "unit": unit, "step_ms": step });
            if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), serde_json::to_vec(&event).unwrap_or_default()) {
                eprintln!("[vejas] {unit}: clock_back event not published: {e}");
            }
        }
    }
}

/// The time a message's headers give a detect unit's engine (ADR-0044, point
/// 4), from the values of `Vejas-Time` and `Vejas-Time-Source`, read as the
/// connector crate reads every envelope's (`envelope::time_of`):
///
/// - `Vejas-Time` with `Vejas-Time-Source: field` overrides the payload: the
///   operator named that field at the source (kafka-in's `TIME_FIELD`), and
///   the choice wins over the time fields the payload happens to carry;
/// - `Vejas-Time` alone, the record's time, is a fallback: it comes after the
///   payload's time fields and before the arrival time;
/// - no header, or a value that is not an integer, gives no time: the
///   payload's fields, then the arrival time, as before. A header never
///   fails a message or makes a dead letter of it;
/// - a record's time below 0 gives none, as kafka-in reads a record's (Kafka
///   writes -1 for no time). A time read from a field counts whatever its
///   sign: it was a time in the payload;
/// - a time outside the engine's clocks, years 1677 to 2262, gives none.
///
/// Who can set them: a flow cannot set `Vejas-Time-Source`, a name of the
/// runtime's that an emit's options refuse at load (`vjs.rs`,
/// `a_literal_options_doc_is_checked_before_the_run`). It can set
/// `Vejas-Time`, an emit's `time`, which is a fallback. Anything that
/// publishes on the bus directly can set both: that is the bus's trust
/// boundary, the one that already lets it publish any event a detect reads.
fn time_hint(time: Option<&str>, source: Option<&str>) -> varpulis_engine::TimeHint {
    use varpulis_engine::{DateTime, TimeHint};
    let hint = match vejas_connector::envelope::time_of(time, source) {
        (Some(ms), true) => DateTime::from_timestamp_millis(ms).map(TimeHint::Override),
        (Some(ms), false) if ms >= 0 => DateTime::from_timestamp_millis(ms).map(TimeHint::Fallback),
        _ => None,
    };
    hint.unwrap_or_default().in_range()
}

/// A detect unit (ADR-0031): a VPL program run by the embedded Varpulis engine.
///
/// One durable pull consumer per unit, over every `.from()` subject, read by
/// one thread into one channel; the engine runs on this thread, in event
/// time, over the stream's order. Emits are published before the messages
/// that caused them are acked (ADR-0002), exactly as a flow's are. An emit
/// whose stream has a `.to(<connector>, topic: "...")` goes to that subject;
/// one without goes to `<subject root>.detect.<unit>.<stream>`.
///
/// Payloads follow the Varpulis connectors' rules: a string `event_type`
/// names the event type, else the `.from()` binding's. An event's time is
/// taken in this order (ADR-0044, point 4), and every `.within()` and window
/// is judged against it, not the clock:
///
/// 1. the message's `Vejas-Time` when its `Vejas-Time-Source` is `field`:
///    the operator named that field at the source (kafka-in's `TIME_FIELD`),
///    and the choice wins over the names a payload happens to use;
/// 2. the first of the payload's `@timestamp`, `ts`, `timestamp`, `UtcTime`
///    and `TimeCreated` that holds a time in its form (the detects page lists
///    the forms);
/// 3. the message's `Vejas-Time`, the record's time, so that a backlog read
///    after an outage keeps its order and spacing;
/// 4. the arrival time.
///
/// A payload whose time fields hold no time in their forms takes the
/// record's time when the message has one, counted in
/// `times_unreadable_replaced`; without one it goes at the latest time the
/// unit has read, marked `@time_unreadable` and counted in
/// `times_unreadable`. [`time_hint`] reads the two headers, and says who can
/// set them. They are stored in the stream with the message, so a replay
/// reads the same times and gives the same alerts.
///
/// The unit's own emits carry no `Vejas-Time` (`hold_alerts` publishes the
/// payload and the trace): a detect that reads another's alerts takes each
/// one's time from its `timestamp`, the time its pattern completed, and an
/// alert marked `@time_unreadable` stays marked.
///
/// State (windows, open sequences) lives in the engine. A unit with state
/// snapshots it and, after a crash, restores the snapshot and replays what
/// was acked since (ADR-0031, points 4 and 5); a stateless one (a
/// threshold, a filter) resumes at its ack floor, as a flow does.
///
/// A panic restarts the unit. One on a message gets that message fed once
/// more, once a snapshot stands for the messages before it, and a second one
/// on it makes it a dead letter; two on the restore of a snapshot drop it
/// ([`PanicGuard`], ADR-0015 Amendment D).
fn supervise_detect(handle: Arc<Handle>, root: PathBuf) {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    // Snapshot cadence (ADR-0031 point 4): whichever comes first, at a batch
    // boundary with nothing left for redelivery.
    let snapshot_every = Duration::from_secs(
        env::var("VEJAS_SNAPSHOT_SECS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(5).max(1),
    );
    let snapshot_every_acks: u64 =
        env::var("VEJAS_SNAPSHOT_ACKS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000).max(1);
    // A window whose sources go quiet closes about this long after its end:
    // once a source has sent nothing for the grace, its event time moves on
    // with the wall clock (varpulis `Program::set_idle_grace`), at every
    // batch and on the ticks of an idle unit. 0 turns it off: the unit is
    // then judged in event time alone, like a replay.
    let idle_grace = match env::var("VEJAS_IDLE_CLOSE_SECS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(60) {
        0 => None,
        secs => Some(Duration::from_secs(secs)),
    };
    let mut delay = Duration::from_secs(1);
    // Where the unit panicked, kept across its attempts: a panic unwinds
    // everything an attempt holds.
    let mut guard = PanicGuard::default();
    'outer: loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        let began = Instant::now();
        // A panic put on a message, and what gives that message back.
        let mut on_message = false;
        let mut give_back: Vec<bus::Keeper> = Vec::new();
        let attempt = caught(|| -> Result<Ended, String> {
            after_the_attempt_stopping(&handle.spec.name);
            let src = fs::read_to_string(&handle.spec.path).map_err(|e| e.to_string())?;
            let mut program = compile_detect(&src)?;
            if let Some(max) = detect_max_runs() {
                program.set_max_runs(max);
            }
            let mut losses = LossWatch::new(&handle.spec.name);
            let version: Arc<str> = versions::hash_content(&src).into();
            guard.begin(&version);
            let code_file: Arc<str> = relative_to(&root, &handle.spec.path).into();
            let mut sources: Vec<(String, String)> = Vec::new();
            for b in program.sources() {
                let Some(subject) = b.topic_override.clone() else {
                    return Err(format!(
                        "`.from({}, ...)` names no topic: a detect unit consumes a bus subject, \
                         write `.from({}, topic: \"{subj_root}.some.subject\")`",
                        b.connector_name, b.connector_name
                    ));
                };
                sources.push((subject, b.event_type.clone()));
            }
            // A program of timers alone consumes nothing: it has no consumer.
            let timed = program.has_timers();
            let consumes = !sources.is_empty();
            if !consumes && !timed {
                return Err("no `.from(<connector>, topic: \"...\")` declaration and no `timer()`: nothing to run".into());
            }
            let stem = handle
                .spec
                .name
                .rsplit(':')
                .next()
                .unwrap_or(&handle.spec.name)
                .to_string();
            let nc = bus::connect(&url)?;
            // before the first message: see `Bus::read_streams`
            nc.read_streams();
            let js = nc.jetstream();
            let _ = js.add_stream(&bus::StreamConfig::bus(&stream, &subj_root));
            // One durable consumer per unit over every `.from()` subject, so the
            // engine sees the bus in stream order: a sequence across two subjects
            // is judged in the order the events were published, also when a
            // backlog is replayed after a restart. (One consumer per subject
            // delivered a backlog subject by subject, and a `->` across subjects
            // broke: e2e/detect D2, backlog round.) One reader thread pulls it
            // into one channel. Stop is shared: the unit's flag plus one for
            // this attempt, so a restart never leaves a stale reader behind.
            let attempt_stop = Arc::new(AtomicBool::new(false));
            let _stop_reader = StopOnDrop(attempt_stop.clone());
            // Set while the unit waits at a message for a snapshot: the reader
            // fetches nothing meanwhile.
            let reader_waits = Arc::new(AtomicBool::new(false));
            let (tx, rx) = std::sync::mpsc::channel::<bus::Message>();
            // Why the reader ended, when it was its consumer gone.
            let gone: Arc<Mutex<Option<String>>> = Arc::default();
            let durable = reads(&handle.spec);
            let filters: Vec<String> = sources.iter().map(|(s, _)| s.clone()).collect();
            // Snapshot and resume (ADR-0031 points 4-5), for a program with state
            // to keep — sequences, windows, joins. Its latest snapshot, if it is
            // this program's, is restored and the consumer resumes at the sequence
            // after it: everything acked since then replays, and a sequence that
            // closed in that window emits again — at least once, like every unit.
            // A snapshot of another version of the program is ignored: the state
            // of one program is not the state of another. A stateless program
            // keeps no snapshot and resumes at its ack floor, as a flow does.
            // A timer's schedule is state too: a restart resumes it where it
            // was rather than from the restart.
            let stateful = timed || program_is_stateful(&program);
            // A clean stop waits for the last snapshot of this attempt, then
            // for the release of its lease: `lease`, made after this, is
            // dropped before it.
            let _owing = stateful.then(|| Owing::new(&handle.spec.name));
            // A unit with state runs on one instance at a time (ADR-0020,
            // amendment of 2026-12-10): it stands by until it holds its key
            // in VEJAS_LEASES, as a singleton source does. Two instances that
            // both fed it would each see part of its events, and most of its
            // matches would be lost. In a cluster it never runs without its
            // key; alone, with no bucket, it runs unleased and the lease
            // module says so. A stateless unit shares its consumer with the
            // other instances that run it, with no lease.
            let lease = if stateful {
                set_state(&handle, |st| {
                    st.status = "standby".into();
                    st.consumer = None;
                });
                let unit = handle.clone();
                let alive = move || RUNNING.load(Ordering::SeqCst) && !unit.stop.load(Ordering::SeqCst);
                match lease::stand_by(&js, &lease::unit_key(&handle.spec.name), "vejas", alive) {
                    Some(lease::Singleton::Leased(held)) => Some(held),
                    Some(lease::Singleton::Unleased) => None,
                    None => return Ok(Ended::Stopped),
                }
            } else {
                None
            };
            // Once the lease is lost, the unit feeds nothing more: another
            // instance may hold it, and feed the same messages.
            let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
            // taken and lost at once: it has no holding to read or keep under
            if lease_lost() {
                return Ok(Ended::LeaseLost);
            }
            // What names this holding of the lease, its own and no other's:
            // its consumer and its snapshot's object are named after it.
            let holding = lease.as_ref().map(|held| held.holding().to_string());
            let store = if stateful {
                connectors::open_state_store(&js).map(|objects| SnapshotStore {
                    objects,
                    object: connectors::snapshot_object(&handle.spec.name, holding.as_deref()),
                    lease: lease.as_ref(),
                    pruned: std::cell::Cell::new(false),
                })
            } else {
                None
            };
            if stateful && store.is_none() {
                eprintln!(
                    "[vejas] {}: no snapshot store: open sequences are lost on a crash",
                    handle.spec.name
                );
            }
            let mut resume_seq: Option<u64> = None;
            let mut restored = false;
            // The bus stream the restored snapshot's sequence is of, when the
            // snapshot says.
            let mut snapshot_stream: Option<i64> = None;
            // The timers' clock: never earlier than this, or they stall (see
            // `ClockWatch`). Read off the snapshot restored, else the start.
            let mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>> = None;
            // The unit's snapshots, each where it stands, of every holding
            // and version: read once, without their bytes.
            let heads = match &store {
                Some(store) => connectors::snapshot_heads(&store.objects, &handle.spec.name)?,
                None => Vec::new(),
            };
            if let Some(store) = &store {
                // The furthest of this version's is restored, whichever
                // holding stored it (`connectors::restore_choice`). Else the
                // furthest of another version's says what is dropped.
                let chosen = connectors::restore_choice(&heads, &version).or_else(|| connectors::furthest_other(&heads, &version));
                let snap = match chosen {
                    Some(head) => Some(connectors::snapshot_get(&store.objects, &head.object)?.ok_or_else(|| {
                        format!("its snapshot {} is gone since it was listed: the start tries again", head.object)
                    })?),
                    None => None,
                };
                match snap {
                    Some(snap) if *snap.version == *version && !guard.drops(&SnapshotMark::of(&snap)) => {
                        guard.restoring = Some(SnapshotMark::of(&snap));
                        #[cfg(feature = "test-faults")]
                        faults::restore(&handle.spec.name);
                        let back = program.restore(&snap.state);
                        guard.restoring = None;
                        back.map_err(|e| format!("restore snapshot: {e}"))?;
                        eprintln!(
                            "[vejas] {}: restored its snapshot ({} bytes, stream seq {}, taken {}s ago)",
                            handle.spec.name,
                            snap.state.len(),
                            snap.seq,
                            now_secs().saturating_sub(snap.taken_at)
                        );
                        resume_seq = Some(snap.seq + 1);
                        restored = true;
                        snapshot_stream = snap.stream_created;
                        guard.snapshot_at(snap.seq);
                        if timed {
                            timers_clock = timer_clock_of(&snap.state);
                        }
                    }
                    Some(snap) => {
                        // What that program held is dropped: never in silence.
                        let streams = reset_streams(&snap.state, &program);
                        if *snap.version == *version {
                            eprintln!(
                                "[vejas] {}: its snapshot (stream seq {}) panicked twice as it was restored: dropped, \
                                 {streams} stream(s) start again without what they held",
                                handle.spec.name, snap.seq
                            );
                        } else {
                            eprintln!(
                                "[vejas] {}: its snapshot is of another version of the program ({} ≠ {}): ignored, \
                                 {streams} stream(s) start again without what they held",
                                handle.spec.name, snap.version, version
                            );
                        }
                        if streams > 0 {
                            losses.reset(&handle.spec.name, streams, &js, &subj_root);
                        }
                    }
                    None => {}
                }
            }
            // After the restore: a restored window's sources start counting
            // their silence from now.
            program.set_idle_grace(idle_grace);
            // Timers run on the wall clock, which the host owns (TimerClock::Host).
            // The first `fire_due` starts their schedules and fires nothing; a
            // restored schedule needs none, and the loop fires what came due
            // while the unit was down: once, the periods it missed counted.
            if timed && program.next_deadline().is_none() {
                let now = varpulis_engine::Utc::now();
                program.fire_due(now).map_err(|e| format!("start the timers: {e}"))?;
                timers_clock = Some(now);
            }
            // A program without a consumer has no stream position to stand for.
            if !consumes {
                resume_seq = None;
            }
            // The bus stream as it is now, for a unit that keeps a position on
            // it: where it starts and ends, and which stream it is. Read before
            // the consumer is made: should the stream be made again in between,
            // the snapshots of this attempt name the stream before, and the
            // next start reads the new one from its first message, a repeat
            // and not a gap.
            let bus_now = if consumes && stateful { js.stream_state(&stream).ok() } else { None };
            // A snapshot names the stream its sequence is of. When another
            // stream of the same name was made since, that sequence says
            // nothing of this one: the unit keeps its state and reads this
            // stream from its first message. A snapshot taken before
            // snapshots named their stream cannot tell, nor can a start that
            // cannot read the stream: either resumes after its sequence.
            let remade = match (resume_seq, snapshot_stream, bus_now.and_then(|st| st.created)) {
                (Some(_), Some(was), Some(now)) => was != now,
                _ => false,
            };
            // A program with state has its consumer made again at each start,
            // after what its engine holds: the snapshot's sequence, else where
            // the unit's readers got to (below). A message the consumer
            // delivers a second time is then one this engine took in, and it
            // is not fed again (see the batch below). A stateless program
            // keeps its consumer, which other instances may share: a message
            // delivered again alerts again.
            //
            // Under a lease, the consumer is its holding's own
            // (`holding_consumer`), and the unit deletes every other one it
            // read, once it is sure it holds its key. A holder that stalled
            // past its lease, and wakes, pulls and acks on a consumer that
            // is gone: never on this one, whose messages it would take from
            // this holder. Without a lease it is the durable, as before
            // leases.
            let consumer = match &holding {
                Some(holding) => holding_consumer(&durable, holding),
                None => durable.clone(),
            };
            // Every consumer the unit read, with where each acked: those its
            // metadata names, of any holding and version, and its durable.
            // Read before any of them goes. For a unit with state, a listing
            // that fails fails the attempt, which starts again: the unit never
            // starts where it cannot tell what its readers acked. A stateless
            // unit reads its durable alone, as it did before units with state
            // took a lease, and says so: it then deletes no consumer a version
            // with state left, and where it has no durable yet, it starts
            // after the furthest snapshot alone.
            let theirs = match js.consumers(&stream) {
                Ok(all) => unit_consumers(&all, &handle.spec.name, &durable),
                Err(e) if stateful => {
                    return Err(format!(
                        "the consumers of {stream} cannot be listed ({e}): a unit with state lists them at each \
                         start, which takes the permission to publish to $JS.API.CONSUMER.LIST.{stream}"
                    ))
                }
                Err(e) => {
                    eprintln!(
                        "[vejas] {}: the consumers of {stream} cannot be listed ({e}): it reads its durable {durable} \
                         alone, as before units with state took a lease (to list them takes the permission to \
                         publish to $JS.API.CONSUMER.LIST.{stream})",
                        handle.spec.name
                    );
                    let info: Vec<Value> = js.consumer_info(&stream, &durable).ok().into_iter().collect();
                    unit_consumers(&info, &handle.spec.name, &durable)
                }
            };
            // Where the unit's readers got to on the stream as it is now: the
            // furthest sequence of it a snapshot stands for, of any version,
            // and the furthest a consumer of the unit acked, of any holding.
            // A start that restores nothing begins after it: a holder that
            // lost its lease leaves its consumer to tell it, and what was
            // read before it is not read again.
            let known: Option<u64> = connectors::furthest_seq(&heads, bus_now.and_then(|st| st.created))
                .into_iter()
                .chain(theirs.iter().map(|c| c.floor))
                .max();
            let start = match resume_seq {
                Some(_) if remade => Some(bus_now.map_or(1, |st| st.first_seq.max(1))),
                Some(seq) => Some(seq),
                None if stateful && consumes => known.map(|seq| seq + 1),
                None => None,
            };
            // A snapshot of a stream made again since that does not name its
            // stream can still stand past the stream's end. The consumer
            // starts at that end, where the server would start it anyway: its
            // config then holds where it starts, which its ack floor is read
            // from (`JetStream::ack_floor`), and the snapshots that follow
            // stand for this stream's sequences. What the stream holds below
            // that end is not read.
            let asked = start;
            let start = start.map(|seq| bus_now.map_or(seq, |st| seq.min(st.last_seq.saturating_add(1))));
            let made_again = remade || start < asked;
            if remade {
                let at = resume_seq.map_or(0, |seq| seq.saturating_sub(1));
                eprintln!(
                    "[vejas] {}: the bus stream {stream} was made again since its snapshot at stream seq {at}: \
                     the unit keeps its state and reads the new stream from seq {}; what the old stream \
                     held after seq {at}, if anything, was not read",
                    handle.spec.name,
                    start.unwrap_or(1),
                );
                losses.reset(&handle.spec.name, 1, &js, &subj_root);
            }
            if made_again {
                guard.stream_made_again();
            }
            // The stream the snapshots of this attempt stand for: the one read
            // above, else the one the snapshot named.
            let stream_created = bus_now.and_then(|st| st.created).or(snapshot_stream);
            // A unit with state names itself in its consumer's metadata, and
            // its holding under a lease: the next holder finds by them the
            // consumers it reads the floors of and deletes, and a replay of a
            // dead letter the consumer that reads now.
            let mut metadata: Vec<(&str, &str)> = Vec::new();
            if stateful {
                metadata.push(("vejas_unit", &handle.spec.name));
            }
            if let Some(holding) = &holding {
                metadata.push(("vejas_term", holding));
            }
            let create = |start: Option<u64>| {
                js.create_pull_consumer_as(&stream, &consumer, &filters, connectors::ack_wait(), start, None, &metadata)
            };
            // A stateless unit's durable is made again with the start it has,
            // which the server cannot change: it keeps its place, and takes
            // the unit's subjects as they are now. Where there is none yet,
            // and a version with state read the stream, it starts after where
            // the unit's readers got to, not from the stream's first message:
            // the unit alerts on what came since, as the version before would
            // have. Another runtime that still runs that version stands by,
            // or has its consumer made again.
            let kept_from = if stateful || !consumes {
                None
            } else if theirs.iter().any(|c| c.name == durable) {
                js.consumer_info(&stream, &durable)
                    .ok()
                    .filter(|info| info["config"]["deliver_policy"] == "by_start_sequence")
                    .and_then(|info| info["config"]["opt_start_seq"].as_u64())
            } else {
                // the snapshots a version with state left of the stream as
                // it is now, which a stateless unit reads none of otherwise
                let now = js.stream_state(&stream).ok().and_then(|st| st.created);
                let kept = js.stream_state_if_any(&format!("OBJ_{}", connectors::DETECT_STATE_BUCKET)).ok().flatten().is_some();
                let heads = match kept.then(|| connectors::open_state_store(&js)).flatten() {
                    Some(objects) => connectors::snapshot_heads(&objects, &handle.spec.name)?,
                    None => Vec::new(),
                };
                connectors::furthest_seq(&heads, now).into_iter().chain(known).max().map(|seq| seq + 1)
            };
            // The unit's other consumers, which go once this attempt's is
            // made (below). Unleased, none that a holding made: it may be
            // the consumer of a holder that runs now, beside this one.
            let others: Vec<&str> = theirs
                .iter()
                .filter(|c| c.name != consumer && (holding.is_some() || c.holding.is_none()))
                .map(|c| c.name.as_str())
                .collect();
            match start {
                _ if !consumes => {
                    // A unit that dropped its `.from()`s leaves no consumer
                    // behind to hold the stream's messages for it.
                    let _ = js.delete_consumer(&stream, &durable);
                    if restored {
                        metrics::observe_restore(&handle.spec.name, 0);
                    }
                }
                Some(seq) => {
                    // The server cannot move an existing consumer: re-create it.
                    let _ = js.delete_consumer(&stream, &consumer);
                    create(Some(seq))?;
                    if resume_seq.is_some() {
                        metrics::observe_restore(&handle.spec.name, seq);
                    }
                }
                None => create(kept_from)?,
            }
            // The unit's other consumers go, now that this attempt's holds
            // where it starts: under a lease, once a renewal says this holder
            // still holds its key (`Lease::fence`). What it deletes it listed
            // before that renewal, when no holding after its own had made a
            // consumer: a holder that stalls past its lease between the
            // renewal and the deletes deletes none of the next holder's. A
            // consumer a holder reads that goes all the same (by hand, say)
            // only starts its attempt again: its reader finds it gone, and
            // the attempt restores its snapshot (#125). What it fed since is
            // fed again, a duplicate and never a loss.
            if !others.is_empty() {
                if lease.as_ref().is_some_and(|held| !held.fence()) {
                    return Ok(Ended::LeaseLost);
                }
                for name in &others {
                    let _ = js.delete_consumer(&stream, name);
                }
            }
            // Where the consumer acked everything, as it starts. The messages
            // the guard keeps up to there never come back: it forgets them
            // (ADR-0015, Amendment E).
            let floor_now = if consumes { js.ack_floor(&stream, &consumer).ok() } else { None };
            if let Some(floor) = floor_now {
                guard.message.acked_to(floor);
            }
            // A first snapshot at the consumer's position, so a crash before the
            // first cadence still replays from here rather than resuming past
            // events the state never saw. That position is never below the
            // consumer's start: the snapshot stands for no message the
            // consumer will not deliver. A snapshot restored of a stream made
            // again since names the stream that was, or stands past this
            // one's end: the restored state gets one too, at this stream's
            // position, naming this stream.
            let mut first_floor: Option<u64> = None;
            if let (Some(store), true) = (&store, !restored || made_again) {
                let floor = if consumes { floor_now } else { Some(0) };
                let at = snapshot_base(start, floor, consumes).0;
                match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, at) {
                    Ok(()) => {
                        first_floor = floor;
                        guard.snapshot_at(at);
                    }
                    Err(e) => eprintln!("[vejas] {}: first snapshot: {e}", handle.spec.name),
                }
            }
            // The backlog the consumer holds at the start: a timer waits until
            // it is replayed, so a replayed event comes before the beats that
            // came due while the unit was down (see the loop).
            let mut replaying: u64 = if timed && consumes {
                js.consumer_info(&stream, &consumer).ok().and_then(|i| i["num_pending"].as_u64()).unwrap_or(0)
            } else {
                0
            };
            // Without a consumer, the channel stays open and empty: the loop
            // only waits for its timers.
            let mut _no_reader = None;
            // The reader is part of the attempt: it stops pulling, and is
            // waited for, before the attempt ends, so that no reader of the
            // unit pulls once its supervisor has exited.
            let mut _reader: Option<Joined> = None;
            if !consumes {
                _no_reader = Some(tx);
            } else {
                let sub = js
                    .pull_durable(&stream, &consumer, None)
                    .map_err(|e| format!("{consumer}: {e}"))?;
                let stop = attempt_stop.clone();
                let waits = reader_waits.clone();
                let unit = handle.clone();
                let name = handle.spec.name.clone();
                let gone = gone.clone();
                // a lost lease ends the reader: it pulls nothing more
                let lost = lease.as_ref().map(|held| held.watcher());
                let reader = thread::spawn(move || {
                    while RUNNING.load(Ordering::SeqCst)
                        && !unit.stop.load(Ordering::SeqCst)
                        && !stop.load(Ordering::SeqCst)
                        && !lost.as_ref().is_some_and(|lost| lost())
                    {
                        if waits.load(Ordering::SeqCst) {
                            thread::sleep(Duration::from_millis(100));
                            continue;
                        }
                        match sub.round() {
                            Ok(round) => {
                                let mut n = 0usize;
                                for msg in round {
                                    n += 1;
                                    // the replay of another unit's dead letter
                                    // (ADR-0015 Amendment C)
                                    if msg.replay_elsewhere(&name) {
                                        let _ = msg.ack();
                                        continue;
                                    }
                                    if tx.send(msg).is_err() {
                                        return;
                                    }
                                }
                                metrics::observe_fetch(&name, n);
                            }
                            Err(e) => {
                                // A consumer deleted, alone or with its stream,
                                // delivers nothing again: the reader ends, and
                                // the attempt with it (below).
                                if sub.gone().is_some() {
                                    *gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(e);
                                    return;
                                }
                                eprintln!("[vejas] {name}: pull: {e}");
                                thread::sleep(Duration::from_secs(1));
                            }
                        }
                    }
                });
                _reader = Some(Joined(attempt_stop.clone(), Some(reader)));
            }
            set_state(&handle, |st| {
                st.status = "running".into();
                st.started_at = Some(now_secs());
                st.last_error = None;
                st.consumer = consumes.then(|| consumer.clone());
            });
            if consumes {
                eprintln!(
                    "[vejas] {} (vpl, embedded engine) consuming {}",
                    handle.spec.name,
                    sources.iter().map(|(s, _)| s.as_str()).collect::<Vec<_>>().join(", ")
                );
            } else {
                eprintln!("[vejas] {} (vpl, embedded engine) running its timers", handle.spec.name);
            }
            // Snapshot bookkeeping: the highest acked stream sequence, the
            // messages left for redelivery (a snapshot must not stand for a
            // sequence with an unprocessed message below it), acks since the
            // last snapshot and when it was taken.
            // A snapshot stands for what is below the consumer's start, until
            // a message is acked; one taken after a timer fired, with no ack
            // since the start, stands for that.
            // The messages left for redelivery are known by their stream
            // sequence and stored time (`MessageMark`): a message at the
            // same sequence of a stream made again, which this attempt may
            // not have seen go, is another one.
            let (mut acked_max, mut position_known) = snapshot_base(start, first_floor, consumes);
            let mut retrying: std::collections::BTreeSet<MessageMark> = std::collections::BTreeSet::new();
            // For a unit with a store, what each letter of `retrying` takes to
            // be written again without its redelivery.
            let mut held: BTreeMap<MessageMark, HeldLetter> = BTreeMap::new();
            let mut acks_since_snapshot: u64 = 0;
            // A timer fired since the last snapshot: its schedule moved.
            let mut timers_moved = false;
            // The last `fire_due` failed and said so in `last_error`.
            let mut timers_failed = false;
            let mut clock_watch = ClockWatch::default();
            let mut last_snapshot = Instant::now();
            // A message the engine has taken in is not fed to it again, where
            // it would count twice: a batch the bus does not confirm starts
            // the unit again (see `confirm_alerts`), and a copy is acked.
            let mut outbox = nc.batch_stored(&subj_root);
            // Messages read and not fed yet: a batch that holds a message the
            // engine panicked on ends before it, and the rest waits here, ahead
            // of the channel.
            let mut carry: std::collections::VecDeque<bus::Message> = std::collections::VecDeque::new();
            // At most this many messages a batch. A test can make it fewer,
            // to know where a batch ends (`faults`).
            #[cfg(not(feature = "test-faults"))]
            let batch_max = 256;
            #[cfg(feature = "test-faults")]
            let batch_max = faults::batch_max(256);
            let result = (|| -> Result<Ended, String> {
                loop {
                    if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                        // A clean stop: what is acked is in the snapshot, so a
                        // restart replays nothing. The lease is released once
                        // this attempt ends, after that snapshot: the next
                        // holder starts at once, from it.
                        if let Some(store) = &store {
                            if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "it stops")
                            {
                                guard.snapshot_at(acked_max);
                            }
                        }
                        return Ok(Ended::Stopped);
                    }
                    // The lease is lost: what was fed is settled (the batch
                    // before), and nothing more is fed. The last snapshot
                    // stands for what this holder acked, under its own
                    // holding's object: no other holder's is overwritten, and
                    // a start restores the furthest of its version
                    // (`connectors::restore_choice`). The unit then stands by
                    // again.
                    if lease_lost() {
                        eprintln!("[vejas] {}: its lease is lost: it feeds nothing more, and stands by", handle.spec.name);
                        if let Some(store) = &store {
                            if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "its lease is lost")
                            {
                                guard.snapshot_at(acked_max);
                            }
                        }
                        // Its consumer stays: what it acked is where the next
                        // holder starts when no snapshot of its version
                        // stands there, and that holder deletes it once it
                        // read it.
                        return Ok(Ended::LeaseLost);
                    }
                    // Wait for a message or the next deadline, whichever comes
                    // first: a deadline never passes unseen, and the loop never
                    // spins (a deadline is always past the timers' clock). While
                    // the backlog of the start replays, the timers wait for it.
                    let mut wait = Duration::from_millis(500);
                    if timed && replaying == 0 {
                        if let Some(due) = program.next_deadline() {
                            let left = (due - varpulis_engine::Utc::now()).to_std().unwrap_or(Duration::ZERO);
                            wait = wait.min(left);
                        }
                    }
                    // A batch is whatever has arrived: wait for one message, take
                    // the rest without waiting, bounded.
                    let got = match carry.pop_front().map(Ok).unwrap_or_else(|| rx.recv_timeout(wait)) {
                        Ok(m) => Some(m),
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            // nothing more to read: the start's backlog is replayed
                            replaying = 0;
                            // a quiet unit still says the losses it held back
                            losses.report(&handle.spec.name, &program, &js, &subj_root);
                            // Nothing to feed: close what time has closed on
                            // quiet sources. Those emits stand for no message,
                            // so there is nothing to ack; a crash before the
                            // next snapshot replays and closes them again.
                            if idle_grace.is_some() && !lease_lost() {
                                match program.tick() {
                                    Ok(emits) if !emits.is_empty() => {
                                        publish_unprompted(&mut outbox, &js, &handle.spec.name, &emits, &subj_root, &stem, &version, false)?;
                                    }
                                    Ok(_) => {}
                                    Err(e) => eprintln!("[vejas] {}: tick: {e}", handle.spec.name),
                                }
                            }
                            None
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                            // A stop ends the reader too, and a lost lease:
                            // the top of the loop takes the last snapshot.
                            if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) || lease_lost() {
                                continue;
                            }
                            let Some(why) = gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() else {
                                return Err("the consumer reader stopped".into());
                            };
                            // Under a lease, the next holder deletes every
                            // consumer of the unit but its own: a holder that
                            // stalled past its lease finds its consumer gone
                            // as it wakes, before its lease's thread may say
                            // the lease is lost. A renewal now says it: when
                            // it fails, the lease is lost.
                            if lease.as_ref().is_some_and(|held| !held.fence()) {
                                continue;
                            }
                            // The consumer is gone, alone or with its stream: a
                            // snapshot of what the unit acked keeps its state,
                            // and the next start makes the consumer again after
                            // it, or reads a stream made again from its first
                            // message, as that snapshot names the stream it read.
                            if let Some(store) = &store {
                                if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                    && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "its consumer is gone")
                                {
                                    guard.snapshot_at(acked_max);
                                }
                            }
                            return Err(why);
                        }
                    };
                    if let Some(first) = got {
                        let round_t0 = Instant::now();
                        let mut batch = vec![first];
                        while batch.len() < batch_max {
                            match carry.pop_front().map(Ok).unwrap_or_else(|| rx.try_recv()) {
                                Ok(m) => batch.push(m),
                                Err(_) => break,
                            }
                        }
                        // A message the engine panicked on goes alone, in a batch
                        // of its own: what came before it is settled first, its
                        // alerts confirmed and its acks sent, and the message
                        // waits for a snapshot that stands for all of it (below).
                        let suspect_at = if guard.message.any() {
                            batch.iter().position(|m| guard.panics_on(MessageMark::of(m)) > 0)
                        } else {
                            None
                        };
                        if let Some(at) = suspect_at {
                            for m in batch.split_off(at.max(1)).into_iter().rev() {
                                carry.push_front(m);
                            }
                        }
                        replaying = replaying.saturating_sub(batch.len() as u64);
                        let mut to_ack: Vec<(bus::Message, u64)> = Vec::new();
                        // The runs that alerted, recorded once their alerts are confirmed.
                        let mut alerted: Vec<Alerted> = Vec::new();
                        for msg in batch {
                            // On a stop, or once the lease is lost, what was
                            // fed is settled below and the rest is not fed:
                            // un-acked, it is delivered again to whoever reads
                            // the consumer next, and the last snapshot stands
                            // for what was fed.
                            if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) || lease_lost() {
                                break;
                            }
                            let mark = MessageMark::of(&msg);
                            let seq = mark.seq;
                            // A dead letter no snapshot stands for yet, replayed
                            // after a restart: acked, and not fed again, however
                            // many messages panicked since (ADR-0015, Amendment D).
                            if guard.skips(mark) {
                                to_ack.push((msg, seq));
                                continue;
                            }
                            // A second delivery, of an ack lost or late: the engine of
                            // a program with state took the message in, its consumer
                            // being made at this start, so it is acked and not fed.
                            // One nak'd when its dead letter failed was never taken in.
                            if stateful
                                && msg.delivery().is_some_and(|d| d.delivered > 1)
                                && !retrying.contains(&mark)
                            {
                                to_ack.push((msg, seq));
                                continue;
                            }
                            // The consumer's filters are the `.from()` subjects, so one
                            // matches; the first declared wins when two overlap.
                            let Some(event_type) = sources
                                .iter()
                                .find(|(topic, _)| connectors::subject_matches(topic, &msg.subject))
                                .map(|(_, event_type)| event_type.as_str())
                            else {
                                return Err(format!(
                                    "received {} which no `.from()` subject matches: consumer `{consumer}` \
                                     is not the one this unit created",
                                    msg.subject
                                ));
                            };
                            let t0 = Instant::now();
                            // The hop continues the trace of the message that closed
                            // or fed a window; what it emits carries it on (ADR-0034).
                            let hop = trace::Hop::begin(trace::of(&msg));
                            let carried = hop.context();
                            let observing = metrics::observing();
                            let start_nanos = metrics::now_nanos();
                            // The program decodes the payload itself: its decoder
                            // interns field names and event types once per program,
                            // not once per message (21.6 → 5.4 µs an event). The
                            // time the message's headers give is weighed with the
                            // payload's own in the same pass (ADR-0044, point 4).
                            let hint = time_hint(
                                msg.header(vejas_connector::envelope::TIME),
                                msg.header(vejas_connector::envelope::TIME_SOURCE),
                            );
                            // The engine panicked on this message twice, each time
                            // on the state the snapshot and the replay rebuilt: it
                            // is not fed a third time. A dead letter, then a
                            // snapshot that stands for it, then its ack: a restart
                            // starts after it (ADR-0015, Amendment D). It is alone
                            // in its batch, and what came before it is settled.
                            let panics = guard.panics_on(mark);
                            if panics >= PanicGuard::LIMIT && guard.message.trips() {
                                // The last messages it wrote as dead letters for
                                // their panics came in a row, with no run passing
                                // since: the fault may be the unit's, and this
                                // message is not written too. The unit waits at it,
                                // unacked, its reader fetching nothing, until a
                                // reload starts it again with a guard of its own, or
                                // it stops (ADR-0015, Amendment E).
                                let said = format!(
                                    "stream seq {seq}: the last {} messages the engine took in failed in a row, twice \
                                     each, and are dead letters, with no run passing since: the fault may be the \
                                     unit's, not the messages'. The unit waits at this one, which failed twice too, \
                                     and writes no dead letter more, until a reload",
                                    MessageGuard::IN_A_ROW
                                );
                                eprintln!("[vejas] {}: {said}", handle.spec.name);
                                metrics::inc_breaker_trip(&handle.spec.name);
                                set_state(&handle, |st| {
                                    st.status = "waiting".into();
                                    st.last_error = Some(said.clone());
                                });
                                // seen as a flow's hold is: the gauge, and the event
                                let since = now_secs();
                                metrics::set_held(&handle.spec.name, "", true);
                                in_a_row_event(&js, &subj_root, &handle.spec.name, "held", &msg, seq, since);
                                reader_waits.store(true, Ordering::SeqCst);
                                while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) && !lease_lost() {
                                    thread::sleep(Duration::from_millis(100));
                                }
                                in_a_row_event(&js, &subj_root, &handle.spec.name, "stopped", &msg, seq, since);
                                metrics::set_held(&handle.spec.name, "", false);
                                // the top of the loop stops, or stands by: the
                                // message is not acked, and the next start has it
                                break;
                            }
                            if panics >= PanicGuard::LIMIT {
                                let err = format!("the engine panicked on it {panics} times: {}", guard.text_of(seq));
                                // Its run is counted failed once, as its letter is
                                // first tried: a letter the queue refuses ends the
                                // attempt, and the next one tries it again.
                                if guard.message.refusals(seq) == 0 {
                                    metrics::observe(&handle.spec.name, false, 0, 0.0);
                                }
                                let stored = match letter_once(&js, &handle.spec.name, &msg.subject, i64::from(panics), &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark)) {
                                    Ok(stored) => stored,
                                    Err(de) => {
                                        guard.message.refused(seq);
                                        return Err(format!("{err}, and its dead letter failed: {de}"));
                                    }
                                };
                                eprintln!("[vejas] {}: stream seq {seq}: {err}: a dead letter", handle.spec.name);
                                if stored {
                                    metrics::inc_dead_letter(&handle.spec.name);
                                }
                                // forgotten, and counted in the row (`MessageGuard::trips`)
                                guard.message.wrote_letter(mark);
                                if observing {
                                    let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
                                    record::end(span.attr("vejas.dlq", true).failed(err.clone()), record::Extras::new().input(&msg.data));
                                }
                                record_trace(&handle.spec.name, &msg.subject, false, Some(format!("{err} — dead-lettered")),
                                    vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
                                set_state(&handle, |st| st.last_error = Some(err));
                                acked_max = acked_max.max(seq);
                                position_known = true;
                                // its ack, below, is one a snapshot has to stand for
                                acks_since_snapshot += 1;
                                if store.is_some() {
                                    guard.lettered(mark, false);
                                }
                                if let (Some(store), true) = (&store, retrying.is_empty()) {
                                    match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                        Ok(()) => {
                                            acks_since_snapshot = 0;
                                            timers_moved = false;
                                            last_snapshot = Instant::now();
                                            guard.snapshot_at(acked_max);
                                        }
                                        Err(e) => eprintln!("[vejas] {}: snapshot after a dead letter: {e}", handle.spec.name),
                                    }
                                }
                                let _ = msg.ack();
                                continue;
                            }
                            // The engine panicked on this message once. A unit with
                            // state feeds it again only once a snapshot stands for
                            // every message before it: a second panic then restarts
                            // the unit from that snapshot, and none of them is fed,
                            // or alerts, again (ADR-0015, Amendment D). It is alone
                            // in its batch, and what came before it is settled.
                            // When that snapshot cannot be taken, the unit waits
                            // here, its engine as the messages before it left it.
                            // On a backoff it tries again what stands in the way:
                            // the letters the queue refused, from the bytes it
                            // holds, then the snapshot. It fetches, replays and
                            // feeds nothing meanwhile. The message is never fed a
                            // second time without that snapshot.
                            if panics > 0 {
                                if let Some(store) = &store {
                                    let mut tries: u32 = 0;
                                    let mut pause = Duration::from_secs(1);
                                    let waited = Instant::now();
                                    let before = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last_error.clone();
                                    loop {
                                        for (s, h) in std::mem::take(&mut held) {
                                            let id = letter_id(&handle.spec.name, &version, &stream, s);
                                            match letter_once(&js, &handle.spec.name, &h.subject, h.attempts, &h.err, &h.payload, &version, Some(&h.carried), h.message, &consumer, &h.envelope, &id) {
                                                Ok(stored) => {
                                                    if stored {
                                                        metrics::inc_dead_letter(&handle.spec.name);
                                                    }
                                                    // Written: a snapshot can stand for it, and the
                                                    // delivery its nak asked for is acked, not fed.
                                                    retrying.remove(&s);
                                                    guard.lettered(s, false);
                                                    acked_max = acked_max.max(s.seq);
                                                    position_known = true;
                                                    acks_since_snapshot += 1;
                                                }
                                                Err(_) => {
                                                    held.insert(s, h);
                                                }
                                            }
                                        }
                                        let blocked = if !retrying.is_empty() {
                                            Some(format!(
                                                "the dead letter queue refuses the letter of {} message(s) before it",
                                                retrying.len()
                                            ))
                                        } else if acks_since_snapshot > 0 || (timers_moved && position_known) {
                                            match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                                Ok(()) => {
                                                    acks_since_snapshot = 0;
                                                    timers_moved = false;
                                                    last_snapshot = Instant::now();
                                                    guard.snapshot_at(acked_max);
                                                    None
                                                }
                                                Err(e) => Some(format!("the snapshot failed: {e}")),
                                            }
                                        } else {
                                            None
                                        };
                                        let Some(why) = blocked else { break };
                                        tries += 1;
                                        let said = format!(
                                            "stream seq {seq}: the engine panicked on it once, and it is fed again once a \
                                             snapshot stands for the messages before it: {why}; the unit waits at it, and \
                                             tries again in {} s",
                                            pause.as_secs()
                                        );
                                        eprintln!("[vejas] {}: {said}", handle.spec.name);
                                        set_state(&handle, |st| {
                                            st.status = "waiting".into();
                                            st.last_error = Some(said.clone());
                                        });
                                        reader_waits.store(true, Ordering::SeqCst);
                                        let until = Instant::now() + pause;
                                        while Instant::now() < until {
                                            if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                                                // not acked: the next start has it again
                                                return Ok(Ended::Stopped);
                                            }
                                            // the same once the lease is lost: no snapshot
                                            // stands here, and the next holder has it again
                                            // from the last one
                                            if lease_lost() {
                                                return Ok(Ended::LeaseLost);
                                            }
                                            thread::sleep(Duration::from_millis(100));
                                        }
                                        pause = (pause * 2).min(Duration::from_secs(30));
                                    }
                                    if tries > 0 {
                                        reader_waits.store(false, Ordering::SeqCst);
                                        eprintln!(
                                            "[vejas] {}: stream seq {seq}: a snapshot stands for the messages before it, \
                                             after {} s and {tries} tries: it is fed again",
                                            handle.spec.name,
                                            waited.elapsed().as_secs()
                                        );
                                        set_state(&handle, |st| {
                                            st.status = "running".into();
                                            st.last_error = before.clone();
                                        });
                                    }
                                }
                            }
                            // Which message the engine takes in, for the supervisor
                            // to read if it panics (`PanicGuard`), and what gives
                            // it back then.
                            guard.message.take(mark, Some(msg.keeper()));
                            #[cfg(feature = "test-faults")]
                            faults::feed(&msg.data);
                            let fed = program.feed_json_with_time(event_type, &msg.data, hint);
                            guard.message.put_down();
                            if panics > 0 {
                                guard.passed(mark);
                            }
                            losses.report(&handle.spec.name, &program, &js, &subj_root);
                            match fed {
                                Err(varpulis_engine::Error::Event(e)) => {
                                    // Not an event: permanent poison. Dead-letter it
                                    // (ADR-0015), publish before ack, nak if the DLQ
                                    // write fails.
                                    let err = format!("bad payload: {e}");
                                    eprintln!("[vejas] {}: {err}", handle.spec.name);
                                    let delivered =
                                        msg.delivery().map(|i| i.delivered).unwrap_or(1);
                                    metrics::observe(&handle.spec.name, false, 0, 0.0);
                                    let dead = letter_once(&js, &handle.spec.name, &msg.subject, delivered, &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark));
                                    match &dead {
                                        Ok(stored) => {
                                            if *stored {
                                                metrics::inc_dead_letter(&handle.spec.name);
                                            }
                                            let _ = msg.ack();
                                            retrying.remove(&mark);
                                            held.remove(&mark);
                                            if store.is_some() {
                                                guard.lettered(mark, false);
                                            }
                                            // acked: a snapshot can stand for it
                                            acked_max = acked_max.max(seq);
                                            position_known = true;
                                            acks_since_snapshot += 1;
                                        }
                                        Err(_) => {
                                            let _ = msg.nak();
                                            retrying.insert(mark);
                                            if store.is_some() {
                                                held.insert(mark, HeldLetter {
                                                    subject: msg.subject.clone(),
                                                    payload: msg.data.to_vec(),
                                                    envelope: msg.envelope(),
                                                    message: msg.delivery().map(|d| d.message()),
                                                    attempts: delivered,
                                                    err: err.clone(),
                                                    carried: carried.clone(),
                                                });
                                            }
                                        }
                                    }
                                    if observing {
                                        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
                                        record::end(
                                            if dead.is_ok() { span.attr("vejas.dlq", true) } else { span }.failed(err),
                                            record::Extras::new().input(&msg.data),
                                        );
                                    }
                                }
                                Err(e) => {
                                    // The engine took the event in before it failed:
                                    // delivered again, it would count twice. It is a
                                    // dead letter at once, and a replay of it is the
                                    // operator's choice.
                                    let err = e.to_string();
                                    eprintln!("[vejas] {}: {err}", handle.spec.name);
                                    metrics::observe(&handle.spec.name, false, 0, t0.elapsed().as_secs_f64());
                                    let delivered = msg.delivery().map(|i| i.delivered).unwrap_or(1);
                                    // A replay feeds it again, so that the state rebuilt
                                    // holds it as the state before did; its letter is
                                    // written once.
                                    let stored = if guard.was_lettered(mark) {
                                        false
                                    } else {
                                        letter_once(&js, &handle.spec.name, &msg.subject, delivered, &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark))
                                            .map_err(|de| format!("{err}, and its dead letter failed: {de}"))?
                                    };
                                    if stored {
                                        metrics::inc_dead_letter(&handle.spec.name);
                                    }
                                    if store.is_some() {
                                        guard.lettered(mark, true);
                                    }
                                    if observing {
                                        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
                                        record::end(span.attr("vejas.dlq", true).failed(err.clone()), record::Extras::new().input(&msg.data));
                                    }
                                    record_trace(&handle.spec.name, &msg.subject, false, Some(format!("{err} — dead-lettered at once: the engine has taken it in")),
                                        vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
                                    set_state(&handle, |st| st.last_error = Some(err));
                                    to_ack.push((msg, seq));
                                }
                                Ok(emits) => {
                                    // a run passed: no dead letter in a row stands
                                    guard.message.ran();
                                    let first = outbox.held();
                                    let (subjects, parked) = match hold_alerts(&mut outbox, &emits, &subj_root, &stem, &carried) {
                                        Ok(subjects) => (subjects, Vec::new()),
                                        Err(error) => {
                                            park_run(&js, &handle.spec.name, &emits, &subj_root, &stem, &error, &version, &carried)?;
                                            (Vec::new(), vec![error])
                                        }
                                    };
                                    alerted.push(Alerted {
                                        emits: first..outbox.held(),
                                        msg,
                                        seq,
                                        subjects,
                                        parked,
                                        hop,
                                        start_nanos,
                                        secs: t0.elapsed().as_secs_f64(),
                                        observing,
                                    });
                                }
                            }
                        }
                        let processed_at = Instant::now();
                        // Publish before ack, one round-trip per batch (ADR-0002).
                        let confirmed = confirm_alerts(&mut outbox, &js, &handle.spec.name, &version, |index| {
                            alerted.iter().find(|a| a.emits.contains(&index)).map(|a| a.hop.context())
                        });
                        let refused = match confirmed {
                            Ok(refused) => refused,
                            Err(e) => {
                                for a in &alerted {
                                    if a.observing {
                                        let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos);
                                        record::end(span.failed(e.clone()), record::Extras::new().input(&a.msg.data));
                                    }
                                    record_trace(&handle.spec.name, &a.msg.subject, false, Some(e.clone()), vec![],
                                        connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
                                }
                                return Err(e);
                            }
                        };
                        for a in alerted {
                            let mut lost = a.parked;
                            let held_back = lost.len();
                            lost.extend(refused.iter().filter(|(index, _)| a.emits.contains(index)).map(|(_, e)| e.clone()));
                            let stored = (a.subjects.len() - (lost.len() - held_back)) as u64;
                            metrics::observe(&handle.spec.name, lost.is_empty(), stored, a.secs);
                            let said = lost.first().map(|e| format!("{e} — the alert is a dead letter"));
                            if a.observing && (a.hop.sampled || said.is_some()) {
                                let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos)
                                    .attr("vejas.emits", stored);
                                let extras = record::Extras::new().emits(a.subjects.clone()).input(&a.msg.data);
                                match &said {
                                    None => record::end(span, extras),
                                    Some(e) => record::end(span.attr("vejas.dlq", true).failed(e.clone()), extras),
                                }
                            }
                            if let Some(e) = &said {
                                set_state(&handle, |st| st.last_error = Some(e.clone()));
                            }
                            record_trace(&handle.spec.name, &a.msg.subject, said.is_none(), said, a.subjects,
                                connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
                            to_ack.push((a.msg, a.seq));
                        }
                        let _ = nc.ack_all(to_ack.iter().map(|(m, _)| m));
                        for (m, seq) in &to_ack {
                            let mark = MessageMark::of(m);
                            retrying.remove(&mark);
                            held.remove(&mark);
                            acked_max = acked_max.max(*seq);
                            // a sequence acked is a position a snapshot can stand for
                            position_known = true;
                        }
                        acks_since_snapshot += to_ack.len() as u64;
                        metrics::observe_round(
                            &handle.spec.name,
                            0.0,
                            (processed_at - round_t0).as_secs_f64(),
                            processed_at.elapsed().as_secs_f64(),
                        );
                        if let Some(store) = &store {
                            if snapshot_due(
                                acks_since_snapshot > 0 || (timers_moved && position_known),
                                acks_since_snapshot,
                                !retrying.is_empty(),
                                last_snapshot.elapsed(),
                                snapshot_every_acks,
                                snapshot_every,
                            ) {
                                match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                    Ok(()) => {
                                        acks_since_snapshot = 0;
                                        timers_moved = false;
                                        last_snapshot = Instant::now();
                                        guard.snapshot_at(acked_max);
                                    }
                                    Err(e) => eprintln!(
                                        "[vejas] {}: snapshot: {e} (the next batch tries again)",
                                        handle.spec.name
                                    ),
                                }
                            }
                        }
                    }
                    // The timers that came due fire after what has arrived is
                    // processed, and their alerts go out as a tick's do. Late, a
                    // timer fires once and the periods it skipped are a loss.
                    if timed && replaying == 0 && !lease_lost() {
                        let now = varpulis_engine::Utc::now();
                        clock_watch.check(&handle.spec.name, timers_clock, now, &js, &subj_root);
                        if program.next_deadline().is_some_and(|due| due <= now) {
                            match program.fire_due(now) {
                                Ok(emits) => {
                                    if !emits.is_empty() {
                                        publish_unprompted(&mut outbox, &js, &handle.spec.name, &emits, &subj_root, &stem, &version, true)?;
                                    }
                                    if timers_failed {
                                        timers_failed = false;
                                        set_state(&handle, |st| {
                                            if st.last_error.as_deref().is_some_and(|e| e.starts_with("timers: ")) {
                                                st.last_error = None;
                                            }
                                        });
                                    }
                                }
                                Err(e) => {
                                    eprintln!("[vejas] {}: timers at {}: {e}", handle.spec.name, now.to_rfc3339());
                                    set_state(&handle, |st| st.last_error = Some(format!("timers: {e}")));
                                    timers_failed = true;
                                }
                            }
                            timers_clock = Some(now);
                            timers_moved = true;
                            losses.report(&handle.spec.name, &program, &js, &subj_root);
                            if let Some(store) = &store {
                                if snapshot_due(
                                    position_known,
                                    acks_since_snapshot,
                                    !retrying.is_empty(),
                                    last_snapshot.elapsed(),
                                    snapshot_every_acks,
                                    snapshot_every,
                                ) {
                                    match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                        Ok(()) => {
                                            acks_since_snapshot = 0;
                                            timers_moved = false;
                                            last_snapshot = Instant::now();
                                            guard.snapshot_at(acked_max);
                                        }
                                        Err(e) => eprintln!("[vejas] {}: snapshot: {e} (the next timer tries again)", handle.spec.name),
                                    }
                                }
                            }
                        }
                    }
                }
            })();
            result
        });
        let failure = match attempt {
            Ok(Ok(Ended::Stopped)) => break 'outer,
            // no restart and no pause: the next attempt stands by
            Ok(Ok(Ended::LeaseLost)) => {
                set_state(&handle, |st| {
                    st.status = "standby".into();
                    st.consumer = None;
                });
                delay = Duration::from_secs(1);
                continue 'outer;
            }
            Ok(Err(e)) => {
                eprintln!("[vejas] {}: {e}", handle.spec.name);
                e
            }
            Err(text) => {
                // The guard reads what the engine was taking in: the next
                // attempt feeds that message once more, or dead-letters it,
                // or drops the snapshot.
                metrics::inc_detect_panic(&handle.spec.name);
                let blame = guard.panicked(&text);
                on_message = matches!(blame, Blame::Message { panics, .. } if (1..=MessageGuard::LIMIT).contains(&panics));
                give_back = guard.message.give_back();
                eprintln!("[vejas] {}: {}", handle.spec.name, blame.said(&text));
                format!("panic: {text}")
            }
        };
        set_state(&handle, |st| {
            st.status = "restarting".into();
            st.restarts += 1;
            st.last_error = Some(failure);
        });
        // a batch the bus did not confirm starts the unit again: one
        // that ran a while since its last start starts again soon
        if began.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        // A panic put on a message starts the unit again after a second,
        // with no backoff: the guard bounds its restarts, two for each
        // message. The message in hand goes back to the bus a second after
        // the failure, whatever the pause, and comes back at once rather
        // than after its ack wait (`pause_after`).
        pause_after(&handle, on_message, &mut delay, give_back);
    }
    set_state(&handle, |st| {
        st.status = "stopped".into();
    });
}

/// What one program of a detect unit has lost without an error, each kind
/// the engine counts (`LossCounters`: a run never opened at the cap, a run
/// evicted, an event a filter could not judge, a timer period skipped because
/// the unit fired late, an evaluation cut at the call-depth limit, a value an
/// emit or an aggregate left out, an event with no usable time, an event
/// whose unreadable time took its message's record time, an event dropped
/// for coming late, a stream a start made begin again, a step a sequence's
/// run did not take because it was stamped before the run's latest event),
/// handed to `/metrics` and `/topology` as deltas, kind by kind through
/// `LossCounters::iter`: two programs of the same unit may
/// overlap for a moment across a reload, and each adds only what it lost
/// itself. Every loss but those of `metrics::COUNTED_ONLY` is also said on
/// the log and as a `losses` event on `<root>.flow.events`: the first, then
/// at most one a minute, and the last one held back is said once the minute
/// has passed.
struct LossWatch {
    last: metrics::Losses,
    flush_at: Option<Instant>,
}

impl LossWatch {
    fn new(unit: &str) -> Self {
        metrics::declare_detect(unit);
        LossWatch { last: metrics::Losses::default(), flush_at: None }
    }

    /// Cheap when nothing moved: one compare of the counters, no lock. A
    /// `Program` does not reload, so its `streams_reset` stays 0: the unit
    /// counts its own (`LossWatch::reset`).
    fn report(&mut self, unit: &str, program: &varpulis_engine::Program, js: &bus::JetStream, subj_root: &str) {
        let cur = program.losses();
        let said = if cur != self.last {
            let delta = cur.zip_with(self.last, u64::saturating_sub);
            self.last = cur;
            metrics::add_losses(unit, delta)
        } else if self.flush_at.is_some_and(|t| Instant::now() >= t) {
            metrics::flush_losses(unit)
        } else {
            return;
        };
        self.news(unit, said, js, subj_root);
    }

    /// `streams` streams start again without what they held: the unit
    /// dropped a snapshot of another version of its program, or one whose
    /// restore panicked twice (`PanicGuard`). Or the unit found the bus
    /// stream made again since its snapshot, counted once: it keeps its
    /// state and reads the new stream from its first message, past what the
    /// old one held after the snapshot.
    fn reset(&mut self, unit: &str, streams: u64, js: &bus::JetStream, subj_root: &str) {
        let mut delta = metrics::Losses::default();
        delta.streams_reset = streams;
        let said = metrics::add_losses(unit, delta);
        self.news(unit, said, js, subj_root);
    }

    fn news(&mut self, unit: &str, said: metrics::LossNews, js: &bus::JetStream, subj_root: &str) {
        self.flush_at = match said {
            metrics::LossNews::Say(total) => {
                say_losses(unit, total, js, subj_root);
                None
            }
            metrics::LossNews::Later(at) => Some(at),
            metrics::LossNews::Quiet => None,
        };
    }
}

fn say_losses(unit: &str, total: metrics::Losses, js: &bus::JetStream, subj_root: &str) {
    eprintln!("[vejas] {unit}: {}", losses_line(&total));
    let body = serde_json::to_vec(&losses_event(unit, &total)).unwrap_or_default();
    if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), body) {
        eprintln!("[vejas] {unit}: losses event not published: {e}");
    }
}

/// The `losses` event of a unit on `<root>.flow.events`: each kind the engine
/// counts, with its total, zeros included.
fn losses_event(unit: &str, total: &metrics::Losses) -> Value {
    let mut event = json!({ "transition": "losses", "ts": now_secs(), "unit": unit });
    for (kind, n) in total.iter() {
        event[kind] = json!(n);
    }
    event
}

/// A unit's losses as `/topology` shows them: each kind the engine counts,
/// with its total, zeros included.
fn losses_json(total: &metrics::Losses) -> Value {
    total.iter().map(|(kind, n)| (kind.to_string(), json!(n))).collect()
}

/// The log line of a unit's losses: each kind it lost any of, with its total.
fn losses_line(total: &metrics::Losses) -> String {
    let kinds: Vec<String> = total.iter().filter(|(_, n)| *n > 0).map(|(kind, n)| format!("{kind}={n}")).collect();
    format!(
        "the engine lost without an error, since start: {} (see vejas_detect_losses_total)",
        kinds.join(" ")
    )
}

/// The streams a snapshot holds the state of: each one with a sequence, a
/// window or a join, listed whether it holds anything or not. `None` when the
/// snapshot is not JSON.
fn stateful_streams(state: &[u8]) -> Option<std::collections::BTreeSet<String>> {
    let v = serde_json::from_slice::<serde_json::Value>(state).ok()?;
    Some(
        ["sase_states", "window_states", "join_states"]
            .iter()
            .filter_map(|k| v.get(k).and_then(|m| m.as_object()))
            .flat_map(|m| m.keys().cloned())
            .collect(),
    )
}

/// How many streams start again without what they held when a unit drops
/// `old`, a snapshot of another version of its program: each stream that
/// `program`, the new version, keeps state for and `old` held the state of.
/// A stream the new version no longer declares is not counted, as the engine
/// counts a reload. A snapshot that is not JSON counts every stream the new
/// version keeps state for.
fn reset_streams(old: &[u8], program: &varpulis_engine::Program) -> u64 {
    let new = program.snapshot().ok().and_then(|s| stateful_streams(&s)).unwrap_or_default();
    match stateful_streams(old) {
        Some(old) => new.intersection(&old).count() as u64,
        None => new.len() as u64,
    }
}

/// `VEJAS_DETECT_MAX_RUNS`: how many runs a pattern of a detect unit keeps
/// open at once (per partition for a partitioned one). Unset, the engine's
/// default (10 000) holds. Past it, new runs are not opened and are counted
/// as `runs_dropped`. A value that is not a positive number is said once and
/// ignored.
fn detect_max_runs() -> Option<usize> {
    static SAID: AtomicBool = AtomicBool::new(false);
    let raw = env::var("VEJAS_DETECT_MAX_RUNS").ok()?;
    match raw.trim().parse::<usize>() {
        Ok(n) if n > 0 => Some(n),
        _ => {
            if !SAID.swap(true, Ordering::Relaxed) {
                eprintln!("[vejas] VEJAS_DETECT_MAX_RUNS={raw:?} is not a positive number: the engine's default holds");
            }
            None
        }
    }
}

/// How a detect unit's VPL is compiled: its `timer()`s run on the wall clock,
/// which the host owns and drives with `fire_due` (see `supervise_detect`).
fn detect_options() -> varpulis_engine::CompileOptions {
    varpulis_engine::CompileOptions::new().timer_clock(varpulis_engine::TimerClock::Host)
}

/// Compile a detect unit's VPL as the unit runs it.
fn compile_detect(src: &str) -> Result<varpulis_engine::Program, String> {
    varpulis_engine::Program::compile_with(src, &detect_options()).map_err(|e| e.to_string())
}

/// The verdict a detect unit would give its VPL at load (`vpl-check`, the MCP
/// `vejas_vpl_check`): the same options, so a `timer()` validates as it runs.
/// A program the engine takes comes with its warnings, one text each as the
/// engine writes it (`line:col: warning[CODE] message`, then its hint).
fn check_detect(src: &str) -> Result<Vec<String>, String> {
    varpulis_engine::Program::check_with(src, &detect_options()).map_err(|e| e.to_string())
}

/// Whether the program has state worth a snapshot: a sequence, a window or a
/// join. Read off a snapshot of the freshly compiled program: the engine lists
/// every such operator in it, with or without anything in flight. A snapshot
/// that is not JSON is taken as stateful.
fn program_is_stateful(program: &varpulis_engine::Program) -> bool {
    let Ok(bytes) = program.snapshot() else {
        return true;
    };
    stateful_streams(&bytes).map_or(true, |streams| !streams.is_empty())
}

/// How an attempt of a detect unit ended, when it ended without an error.
enum Ended {
    /// Asked to stop: the unit was removed or changed, or the process stops.
    Stopped,
    /// Its lease was lost: it stands by again, with no restart counted.
    LeaseLost,
}

/// Where an attempt of a detect unit keeps its snapshots: the store, and the
/// object of its holding of the lease, or of its name alone when it runs
/// unleased (`connectors::snapshot_object`).
struct SnapshotStore<'a> {
    objects: bus::Objects,
    object: String,
    /// The attempt's lease; none when it runs unleased, and then it deletes
    /// no snapshot.
    lease: Option<&'a lease::Lease>,
    /// The unit's snapshots behind the first this attempt stored are
    /// deleted (`connectors::snapshot_prune`).
    pruned: std::cell::Cell<bool>,
}

/// Take the unit's snapshot standing for stream sequence `seq` of the bus
/// stream `stream_created` names, and store it under the object of the
/// attempt's holding. Once the first is stored, those that stand behind it
/// go, of any holding and version, which no start restores again, once a
/// renewal says the attempt still holds its lease: once an attempt, as what
/// stands behind one a holder stored stays behind those that follow.
fn snapshot_unit(
    store: &SnapshotStore,
    unit: &str,
    version: &str,
    stream_created: Option<i64>,
    program: &varpulis_engine::Program,
    seq: u64,
) -> Result<(), String> {
    #[cfg(feature = "test-faults")]
    faults::snapshot()?;
    let t0 = Instant::now();
    let state = program.snapshot().map_err(|e| e.to_string())?;
    let bytes = state.len();
    let snap = connectors::Snapshot {
        version: version.to_string(),
        seq,
        taken_at: now_secs(),
        stream_created,
        state,
    };
    connectors::snapshot_put(&store.objects, &store.object, &snap)?;
    metrics::observe_snapshot(unit, seq, bytes, t0.elapsed().as_secs_f64());
    if !store.pruned.get() {
        let fence = || store.lease.is_some_and(|held| held.fence());
        let fence: Option<&dyn Fn() -> bool> = store.lease.map(|_| &fence as &dyn Fn() -> bool);
        match connectors::snapshot_prune(&store.objects, unit, &store.object, &snap, fence) {
            Ok(_) => store.pruned.set(true),
            Err(e) => eprintln!("[vejas] {unit}: {e} (its next snapshot tries again)"),
        }
    }
    Ok(())
}

/// The consumer a detect unit reads under the holding `holding` of its lease
/// (`lease::Lease::holding`), from its `durable`: `detect_seq` reads
/// `detect-seq-41-9f3a2c1b0e7d6a54`. No durable begins `detect-`, as every
/// detect unit's name begins `detect:`, and no two holdings have the same
/// name: it is never another holding's, nor another unit's, under a lease or
/// not.
fn holding_consumer(durable: &str, holding: &str) -> String {
    format!("detect-{}-{holding}", durable.strip_prefix("detect_").unwrap_or(durable))
}

/// One of the consumers of the bus stream a detect unit read.
struct UnitConsumer {
    name: String,
    /// The holding of the lease it was read under (`vejas_term`); none for
    /// the unit's durable, read unleased.
    holding: Option<String>,
    /// The stream sequence it acked everything up to (`bus::consumer_floor`).
    floor: u64,
    /// When the server made it.
    created: Option<std::time::SystemTime>,
}

/// Of the consumers `all` describes (`JetStream::consumers`), `unit`'s: those
/// whose metadata name it, of any holding, and `durable` unless its metadata
/// names another unit. The one made last first.
fn unit_consumers(all: &[Value], unit: &str, durable: &str) -> Vec<UnitConsumer> {
    let mut owned: Vec<UnitConsumer> = all
        .iter()
        .filter_map(|c| {
            let name = c["name"].as_str()?;
            let metadata = &c["config"]["metadata"];
            let ours = match metadata["vejas_unit"].as_str() {
                Some(of) => of == unit,
                None => name == durable,
            };
            ours.then(|| UnitConsumer {
                name: name.to_string(),
                holding: metadata["vejas_term"].as_str().map(str::to_string),
                floor: bus::consumer_floor(c),
                created: bus::consumer_created(c),
            })
        })
        .collect();
    owned.sort_by(|a, b| (b.created, &b.name).cmp(&(a.created, &a.name)));
    owned
}

/// The snapshot an attempt takes as it ends, on a stop or with its consumer
/// gone, for a unit that acked or fired a timer since its last one: at what
/// it acked, so that the next start replays none of it. It says on the log
/// what it did, and why it took none: a message waits for its dead letter,
/// which a snapshot past it would skip; the connection to the bus is down,
/// which the write would wait for; or the store refused it. The next start
/// then replays what was acked since the snapshot before.
#[allow(clippy::too_many_arguments)]
fn snapshot_as_it_ends(
    nc: &bus::Bus,
    store: &SnapshotStore,
    unit: &str,
    version: &str,
    stream_created: Option<i64>,
    program: &varpulis_engine::Program,
    acked_max: u64,
    waiting: usize,
    why: &str,
) -> bool {
    let none = |what: String| {
        eprintln!(
            "[vejas] {unit}: {why}: no last snapshot, {what}: the next start replays what it acked since \
             the snapshot before"
        );
        false
    };
    if waiting > 0 {
        return none(format!("{waiting} message(s) wait for their dead letter"));
    }
    if !nc.connected() {
        return none("the connection to the bus is down".into());
    }
    match snapshot_unit(store, unit, version, stream_created, program, acked_max) {
        Ok(()) => {
            eprintln!("[vejas] {unit}: {why}: its last snapshot stands for stream seq {acked_max}");
            true
        }
        Err(e) => none(e),
    }
}

/// The project a script is in: the folder that holds its `flows/` or
/// `services/`, or the `packages/` its package is in; else VEJAS_ROOT, else
/// the current folder.
fn project_of(path: &Path) -> PathBuf {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let scripts = path
        .ancestors()
        .skip(1)
        .find(|dir| matches!(dir.file_name().and_then(|n| n.to_str()), Some("flows" | "services")));
    match scripts.and_then(Path::parent) {
        Some(holder) => match holder.parent() {
            Some(packages) if packages.file_name().is_some_and(|n| n == "packages") => {
                packages.parent().unwrap_or(holder).to_path_buf()
            }
            _ => holder.to_path_buf(),
        },
        None => PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into())),
    }
}

fn pkg_of_path(path: &Path) -> String {
    let s = path.display().to_string();
    if let Some(rest) = s.split("packages/").nth(1) {
        if let Some(pkg) = rest.split('/').next() {
            return pkg.to_string();
        }
    }
    "default".to_string()
}

/// Run one supervised attempt with its panics caught. Each unit's supervisor is
/// the thread that runs it, so a panic used to end the supervision too: the unit
/// stopped for good while its status stayed `running`, `restarts` 0 and
/// `last_error` null. Caught here, a panic takes the path of any other failure:
/// `restarting`, the error on record, backoff, another attempt.
fn contained(attempt: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    caught(attempt).unwrap_or_else(|text| Err(format!("panic: {text}")))
}

/// [`contained`], telling a panic from an error: the attempt's own result, or
/// the text of the panic it ended in.
fn caught<T>(attempt: impl FnOnce() -> Result<T, String>) -> Result<Result<T, String>, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(attempt)).map_err(|p| {
        p.downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into())
    })
}

/// Start a background loop of the runtime itself, which no supervisor watches.
/// A panic used to end such a loop for good with nothing to show for it: in v0.4.0
/// a burst of connections during boot took `version_watch`, and a promoted version
/// no longer reached that instance. The thread carries a name, and a panic starts
/// the loop again.
fn background(name: &'static str, body: impl Fn() + Send + 'static) {
    let spawned = thread::Builder::new().name(name.into()).spawn(move || {
        while RUNNING.load(Ordering::SeqCst) {
            let run = contained(|| {
                body();
                Ok(())
            });
            match run {
                Ok(()) => break,
                Err(e) => {
                    eprintln!("[vejas] {name}: {e}; starting it again");
                    thread::sleep(Duration::from_secs(2));
                }
            }
        }
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] {name}: cannot start its thread: {e}");
    }
}

/// Raises a flag when dropped, so that a helper thread stops on every way out of
/// an attempt, a panic included.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A helper thread of an attempt, which raises its flag and waits for it to
/// end when dropped: on every way out of the attempt, an unwinding one too.
struct Joined(Arc<AtomicBool>, Option<thread::JoinHandle<()>>);

impl Drop for Joined {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        if let Some(thread) = self.1.take() {
            let _ = thread.join();
        }
    }
}

/// How long a clean stop waits for the last snapshots of the detect units
/// that keep one (`snapshots_owed_by`). A snapshot of 34 MB is taken and
/// stored in about 0.7 s: 5 s leaves room for a few of them at once, or for a
/// slower store, and with the trace flush after it (3 s at most) the process
/// still ends inside the 10 s that `docker stop` gives it before it kills it.
const LAST_SNAPSHOT_WAIT: Duration = Duration::from_secs(5);

/// The attempts under way of the detect units that keep a snapshot: each may
/// owe a last one as it stops.
static SNAPSHOTS_OWED: Mutex<Vec<(u64, String)>> = Mutex::new(Vec::new());

/// An attempt that may owe a last snapshot, for as long as it runs. On every
/// way out of it, a panic included, it owes none.
struct Owing(u64);

impl Owing {
    fn new(unit: &str) -> Owing {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::SeqCst);
        SNAPSHOTS_OWED.lock().unwrap_or_else(|p| p.into_inner()).push((id, unit.to_string()));
        Owing(id)
    }
}

impl Drop for Owing {
    fn drop(&mut self) {
        SNAPSHOTS_OWED.lock().unwrap_or_else(|p| p.into_inner()).retain(|(id, _)| *id != self.0);
    }
}

/// Wait until no attempt owes a last snapshot, or until `until`: the units
/// of those that still do then.
fn snapshots_owed_by(until: Instant) -> Vec<String> {
    loop {
        let owed: Vec<String> = SNAPSHOTS_OWED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(_, unit)| unit.clone())
            .collect();
        if owed.is_empty() || Instant::now() >= until {
            return owed;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Wait until no attempt of `unit` owes its last snapshot, for
/// `LAST_SNAPSHOT_WAIT` at most. On a reload, the attempt of the unit as it
/// was stops while this one starts: it takes its last snapshot, then releases
/// its lease. This one then restores that snapshot, reads its consumer where
/// it stands, and takes the key at once, where it would try again a second
/// later.
fn after_the_attempt_stopping(unit: &str) {
    let until = Instant::now() + LAST_SNAPSHOT_WAIT;
    while Instant::now() < until
        && SNAPSHOTS_OWED.lock().unwrap_or_else(|p| p.into_inner()).iter().any(|(_, owed)| owed == unit)
    {
        thread::sleep(Duration::from_millis(20));
    }
}

/// How often the log says again that a unit still waits for the run it
/// replaces to end.
const STILL_WAITING_EVERY: Duration = Duration::from_secs(300);

/// Put `handle` in the registry in place of the unit's handle before it,
/// which is stopped. The registry holds the unit's last handle, which a
/// stop, a reload and the removal of its file reach. The starts and stops
/// of units run one at a time ([`RELOADS`]).
fn replace(registry: &Registry, handle: &Arc<Handle>) {
    let before = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(handle.spec.name.clone(), handle.clone());
    if let Some(before) = before {
        before.stop.store(true, Ordering::SeqCst);
    }
}

/// Start a unit. It returns at once: the unit's supervisor first waits, in
/// its own thread, for the runs it replaces to end
/// ([`after_the_runs_it_replaces`]).
fn start_proc(registry: &Registry, spec: Spec, root: &Path) {
    let handle = Arc::new(Handle {
        spec: spec.clone(),
        state: Mutex::new(ProcState {
            status: "starting".into(),
            restarts: 0,
            started_at: None,
            last_error: None,
            hold: None,
            consumer: None,
            waiting: None,
        }),
        stop: AtomicBool::new(false),
        release: Ask::default(),
        probe_now: Ask::default(),
        holds: AtomicU64::new(0),
        exited: Exited::default(),
    });
    replace(registry, &handle);
    // The supervisors stopped so far that read the unit's durable consumer:
    // the run this one replaces, and that of a unit whose file was renamed
    // to this one's. Those stopped later are not: they wait on this one.
    let before: Vec<Arc<Handle>> = {
        let mut all = supervisors();
        let on = all.entry(reads(&spec)).or_default();
        let before = on.iter().filter(|other| other.stop.load(Ordering::SeqCst)).cloned().collect();
        on.push(handle.clone());
        before
    };
    let root = root.to_path_buf();
    let supervised = handle.clone();
    let exits = Exits(handle.clone());
    let spawned = thread::Builder::new().name(spec.name.clone()).spawn(move || {
        let _exits = exits;
        after_the_runs_it_replaces(&handle, &before);
        match spec.kind {
            Kind::Flow => supervise_vjs(handle, root),
            Kind::Connector => supervise_connector(handle, root),
            Kind::Detect => supervise_detect(handle, root),
        }
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] {}: cannot start its thread: {e}", supervised.spec.name);
        set_state(&supervised, |st| {
            st.status = "failed".into();
            st.last_error = Some(format!("cannot start its thread: {e}"));
        });
    }
}

/// Wait until every supervisor in `before` has exited: the runs that read
/// the unit's durable consumer and were stopped before it started. The
/// unit takes nothing meanwhile, its status says `waiting`, and the log
/// says so after a second, then every [`STILL_WAITING_EVERY`]. A stop of
/// the unit does not end the wait: a unit started after it waits for it,
/// and so for the runs before it too. The end of the process does.
fn after_the_runs_it_replaces(handle: &Handle, before: &[Arc<Handle>]) {
    let name = &handle.spec.name;
    let mut waits: Vec<&Arc<Handle>> = before.iter().collect();
    waits.retain(|before| !before.exited.within(Duration::ZERO));
    if waits.is_empty() {
        return;
    }
    set_state(handle, |st| {
        st.status = "waiting".into();
        st.waiting = Some(now_secs());
    });
    let began = Instant::now();
    let mut said: Option<Instant> = None;
    while let Some(first) = waits.first() {
        if first.exited.within(Duration::from_millis(200)) {
            waits.remove(0);
            continue;
        }
        if !RUNNING.load(Ordering::SeqCst) {
            return;
        }
        let runs = || waits.iter().map(|before| before.spec.name.as_str()).collect::<Vec<_>>().join(", ");
        match said {
            None if began.elapsed() >= Duration::from_secs(1) => {
                eprintln!("[vejas] {name}: waiting: the run it replaces has not ended ({}); it starts once that run ends", runs());
                said = Some(Instant::now());
            }
            Some(at) if at.elapsed() >= STILL_WAITING_EVERY => {
                eprintln!(
                    "[vejas] {name}: waiting for {} s: the run it replaces has not ended ({})",
                    began.elapsed().as_secs(),
                    runs()
                );
                said = Some(Instant::now());
            }
            _ => {}
        }
    }
    set_state(handle, |st| {
        st.status = "starting".into();
        st.waiting = None;
    });
}

/// A unit refused at load: listed with why, and never run. The run it
/// replaces is stopped ([`replace`]).
fn refuse_proc(registry: &Registry, spec: Spec, why: String) {
    let handle = Arc::new(Handle {
        spec,
        state: Mutex::new(ProcState {
            status: "failed".into(),
            restarts: 0,
            started_at: None,
            last_error: Some(why),
            hold: None,
            consumer: None,
            waiting: None,
        }),
        stop: AtomicBool::new(true),
        release: Ask::default(),
        probe_now: Ask::default(),
        holds: AtomicU64::new(0),
        exited: Exited::already(),
    });
    replace(registry, &handle);
}

/// Native connector instance: a manifest (`driver "..."` + literal config) run
/// by a compiled-in driver, restarted with backoff on error / file change.
fn supervise_connector(handle: Arc<Handle>, root: PathBuf) {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let mut delay = Duration::from_secs(1);
    let stop = Arc::new(AtomicBool::new(true));
    loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        let attempt = contained(|| -> Result<(), String> {
            let src = fs::read_to_string(&handle.spec.path).map_err(|e| e.to_string())?;
            let prog = vjs::parse(&src)?;
            let driver_name = prog.driver.clone().ok_or("no `driver` declaration")?;
            // A public runtime opens no port but the console's (ADR-0041).
            if public::on() && driver_name == "http-in" {
                return Err("http-in does not start on a public runtime (VEJAS_PUBLIC): it would open a port of its own".into());
            }
            let driver = connectors::driver_for(&driver_name)
                .ok_or_else(|| unknown_driver(&driver_name))?;
            // Resolve config by EVALUATING the manifest (so secret("…") in a
            // config value resolves to the real value, fail-closed). The
            // manifest's UPPERCASE variables are the driver's config.
            let mut cfg_engine =
                vjs::Engine::live(root.clone(), handle.spec.pkg.clone());
            let cfg_ctx = vjs::run(&prog, &Value::Object(serde_json::Map::new()), &mut cfg_engine)?;
            let mut config = serde_json::Map::new();
            for (k, v) in cfg_ctx.vars {
                if k != "event"
                    && k.chars().all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
                    && k.chars().any(|c| c.is_ascii_uppercase())
                {
                    config.insert(k, v);
                }
            }
            set_state(&handle, |st| {
                st.status = format!("running ({})", driver.kind());
                st.started_at = Some(now_secs());
                st.last_error = None;
            });
            // wire this connector's stop flag to the shared running signal
            let running = stop.clone();
            running.store(true, Ordering::SeqCst);
            let ctx = connectors::Ctx {
                name: handle.spec.name.clone(),
                nats_url: url.clone(),
                stream: stream.clone(),
                subj_root: subj_root.clone(),
                config: connectors::Config(config),
                running: running.clone(),
                host: connectors::host(),
            };
            // Singleton sources run on exactly one instance (ADR-0020): stand by
            // until this instance holds the lease, then run. The lease is
            // released when it drops (after driver.run returns): instant handoff
            // on a graceful stop. If it is lost mid-run, the sidecar below clears
            // `running`, the driver returns, and the supervisor re-enters standby.
            // In a cluster it never runs without the lease; with no bucket and
            // no cluster declared it runs unleased, and the lease module says so.
            let held = if cluster::is_singleton(driver.kind()) {
                let js = bus::connect(&url)?.jetstream();
                let key = connectors::dlq_unit_token(&handle.spec.name);
                set_state(&handle, |st| st.status = format!("standby ({})", driver.kind()));
                let h3 = handle.clone();
                let alive = move || RUNNING.load(Ordering::SeqCst) && !h3.stop.load(Ordering::SeqCst);
                match lease::stand_by(&js, &key, "vejas", alive) {
                    Some(lease::Singleton::Leased(held)) => {
                        set_state(&handle, |st| st.status = format!("running ({}, leader)", driver.kind()));
                        Some(held)
                    }
                    Some(lease::Singleton::Unleased) => {
                        set_state(&handle, |st| st.status = format!("running ({})", driver.kind()));
                        None
                    }
                    None => return Ok(()), // asked to stop while standing by
                }
            } else {
                None
            };
            // watch the handle's stop flag and the lease in a sidecar thread →
            // clears ctx.running. Also exits if `running` was cleared elsewhere,
            // so it doesn't outlive its attempt.
            let lost = held.as_ref().map(|held| held.watcher());
            let h2 = handle.clone();
            let r2 = running.clone();
            thread::spawn(move || {
                while RUNNING.load(Ordering::SeqCst)
                    && !h2.stop.load(Ordering::SeqCst)
                    && r2.load(Ordering::SeqCst)
                    && !lost.as_ref().is_some_and(|lost| lost())
                {
                    thread::sleep(Duration::from_millis(200));
                }
                r2.store(false, Ordering::SeqCst);
            });
            let ran = driver.run(&ctx);
            drop(held);
            ran
        });
        stop.store(false, Ordering::SeqCst);
        match attempt {
            Ok(()) => {
                // Driver stopped. On shutdown/removal, finish. Otherwise a
                // singleton lost its lease mid-run — loop back to standby and
                // re-acquire rather than exiting the connector (ADR-0020).
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    break;
                }
                delay = Duration::from_secs(1);
                thread::sleep(Duration::from_millis(300));
            }
            Err(e) => {
                eprintln!("[vejas] connector {}: {e}", handle.spec.name);
                set_state(&handle, |st| {
                    st.status = "restarting".into();
                    st.restarts += 1;
                    st.last_error = Some(e);
                });
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    break;
                }
                sleep_unless_stopped(&handle, delay);
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
    set_state(&handle, |st| st.status = "stopped".into());
}

/// Watch VEJAS_VERSIONS for promotes/evictions and hot-reload the affected flow
/// on every instance (ADR-0021). The KV value is the authority; this watch is the
/// notification — a missed event self-heals because the restarted flow re-reads
/// the current value via `resolve_source`. Reconnects on a dropped watch.
fn version_watch(registry: Registry, root: PathBuf) {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    while RUNNING.load(Ordering::SeqCst) {
        let js = bus::connect(&url).ok().map(|bus| bus.jetstream());
        let Some((js, store)) = js.and_then(|js| versions::open_store(&js).map(|store| (js, store))) else {
            thread::sleep(Duration::from_secs(2));
            continue;
        };
        let mut watch = match store.watch_all() {
            Ok(w) => w,
            Err(_) => {
                thread::sleep(Duration::from_secs(2));
                continue;
            }
        };
        while RUNNING.load(Ordering::SeqCst) {
            let key = match watch.next_timeout(Duration::from_millis(500)) {
                Ok(Some(key)) => key,
                Ok(None) => continue,
                Err(_) => break,
            };
            // An entry stored under a key of an earlier release, which came from
            // the flow's name: no flow reads it, so it is evicted once and
            // audited. The watch opens with what the bucket holds, so this
            // is the changeover (ADR-0021).
            if let Some(note) = versions::evict_foreign(&store, &key, now_secs()) {
                let unit = note["flow"].as_str().unwrap_or("versions").to_string();
                let _ = connectors::to_audit(&js, &unit, &json!({
                    "ts": now_secs(), "actor": "eviction", "unit": unit,
                    "kind": "overlay-evicted", "reason": "changeover",
                    "key": key, "parent": note["parent"],
                }));
                continue;
            }
            // map the key back to the flow whose file it names and restart it
            // (it then re-resolves the overlay: apply on a promote, baseline on
            // an eviction/delete).
            let target = {
                let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                reg.values()
                    .find(|handle| {
                        matches!(handle.spec.kind, Kind::Flow)
                            && unit_rel(&root, &handle.spec.path).is_some_and(|rel| versions::key_for(&rel) == key)
                    })
                    .map(|handle| handle.spec.name.clone())
            };
            if let Some(name) = target {
                eprintln!("[vejas] version change for {name} → hot-reloading");
                restart_unit(&registry, &root, &name);
            }
        }
        thread::sleep(Duration::from_secs(1)); // watch ended: reconnect
    }
}

/// Stop one unit and start it again from a fresh scan (secret rotation, a
/// promoted version), when no reload and no other restart runs
/// ([`RELOADS`]). It returns at once: the unit starts once the run it
/// replaces has ended ([`start_proc`]).
fn restart_unit(registry: &Registry, root: &Path, name: &str) -> bool {
    RELOADS.alone(|| {
        let all = scan_all(root);
        // refused at load: it stays so (`durable_clashes`)
        if durable_clashes(&all).contains_key(name) {
            return false;
        }
        let Some(spec) = all.into_iter().find(|s| s.name == name) else {
            return false;
        };
        start_proc(registry, spec, root);
        true
    })
}

/// Every secret reference declared anywhere, aggregated: ref -> using files.
fn secrets_inventory(root: &Path) -> Vec<(String, Vec<String>)> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    let mut scan = |files: Vec<(PathBuf, String)>| {
        for (path, _pkg) in files {
            let Ok(src) = fs::read_to_string(&path) else { continue };
            let Ok(prog) = vjs::parse(&src) else { continue };
            for (_var, r) in prog.secret_refs {
                map.entry(r).or_default().push(path.display().to_string());
            }
        }
    };
    scan(vjs_files(root));
    scan(connector_files(root));
    let mut out: Vec<(String, Vec<String>)> = map.into_iter().collect();
    out.sort();
    out
}

/// The Secrets surface: references, who uses them, and whether each one
/// RESOLVES (probed against the store, the value immediately discarded).
/// Values never appear anywhere.
fn secrets_json(root: &Path) -> String {
    let store = secrets::default_store();
    let list: Vec<Value> = secrets_inventory(root)
        .into_iter()
        .map(|(r, used_by)| {
            let status = match store.get(&r) {
                Ok(_) => "ok",
                Err(_) => "missing",
            };
            json!({"ref": r, "used_by": used_by, "status": status,
                   "rotation_requested": rotation_flagged(&r)})
        })
        .collect();
    json!({"backend": store.kind(), "writable": !matches!(store.kind(), "env"), "secrets": list})
        .to_string()
}

/// Write one secret, then restart every unit whose file references it (their
/// config was evaluated at start). Answers the restarted unit names, and the
/// store's note when it could not make sure of a set that stands all the same
/// (the note is logged too).
fn set_secret(registry: &Registry, root: &Path, reference: &str, value: &str) -> Result<Value, String> {
    let note = secrets::default_store().set(reference, value)?;
    if let Some(note) = &note {
        eprintln!("[vejas] secret {reference} set: {note}");
    }
    clear_rotation(reference); // a set satisfies an operator rotation request
    let mut restarted = Vec::new();
    for spec in scan_all(root) {
        let Ok(src) = fs::read_to_string(&spec.path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        if prog.secret_refs.iter().any(|(_, r)| r == reference)
            && restart_unit(registry, root, &spec.name)
        {
            restarted.push(spec.name);
        }
    }
    let mut answer = json!({"ok": true, "ref": reference, "restarted": restarted});
    if let Some(note) = note {
        answer["note"] = Value::String(note);
    }
    Ok(answer)
}

/// Of the units `specs`, those that read the same durable consumer as
/// another (`detect:pkg:x` and `detect:pkg_x` both read `detect_pkg_x`),
/// each with the name of one it shares it with. Neither is loaded: two units
/// on one durable would each take part of the other's messages, and a detect
/// unit with state deletes, at each start, the consumers that its durable
/// names and it does not read. Only units that read the bus count
/// ([`makes_consumer`]): a flow that only answers its api, or a detect unit
/// of timers alone, reads no durable, and runs beside one whose name gives
/// the same. Their files are read only when two names give one durable.
fn durable_clashes(specs: &[Spec]) -> HashMap<String, String> {
    let mut by_durable: HashMap<String, Vec<&Spec>> = HashMap::new();
    for spec in specs.iter().filter(|spec| matches!(spec.kind, Kind::Flow | Kind::Detect)) {
        by_durable.entry(reads(spec)).or_default().push(spec);
    }
    let mut clashes = HashMap::new();
    for given in by_durable.values().filter(|given| given.len() > 1) {
        let names: Vec<&str> = given.iter().filter(|spec| makes_consumer(spec)).map(|spec| spec.name.as_str()).collect();
        for name in &names {
            if let Some(other) = names.iter().find(|other| *other != name) {
                clashes.insert(name.to_string(), other.to_string());
            }
        }
    }
    clashes
}

/// Whether the unit makes its durable consumer when it runs: a flow with a
/// `source`, a detect unit with a `.from()`. Read off its file as it is now;
/// a file that cannot be read, parsed or compiled makes none, as its unit
/// fails before it would.
fn makes_consumer(spec: &Spec) -> bool {
    let Ok(src) = fs::read_to_string(&spec.path) else {
        return false;
    };
    match spec.kind {
        Kind::Flow => vjs::parse(&src).is_ok_and(|prog| prog.source.is_some()),
        // compiled where a panic of the engine stops nothing but this answer
        Kind::Detect => matches!(caught(|| compile_detect(&src)), Ok(Ok(program)) if !program.sources().is_empty()),
        Kind::Connector => false,
    }
}

/// The files of the units not loaded because they read the durable consumer
/// of another (`durable_clashes`): they serve nothing, no api route and no
/// tool, as their unit runs nothing.
fn not_loaded(root: &Path) -> HashSet<PathBuf> {
    let all = scan_all(root);
    let clashes = durable_clashes(&all);
    all.into_iter().filter(|spec| clashes.contains_key(&spec.name)).map(|spec| spec.path).collect()
}

/// What a reload answers: the units it found, those it started and those it
/// stopped.
type Counts = (usize, usize, usize);

/// The reloads of the units, and the restarts of one unit, run one at a time
/// in the process, whoever asks: the API, an MCP call, the control channel,
/// a promoted version or a secret set again. A reload asked while another
/// runs waits for it, and the reloads asked meanwhile then run as one: each
/// caller gets the answer of a reload that started after it asked.
struct Reloads {
    turns: Mutex<Turns>,
    /// Told when a turn ends.
    next: std::sync::Condvar,
}

struct Turns {
    /// A reload, or a restart of one unit, runs.
    busy: bool,
    /// The reloads started, and those ended.
    started: u64,
    ended: u64,
    /// What the last reload ended answered, or, when it failed, the message
    /// it failed with.
    answer: Result<Counts, String>,
    /// The callers waiting for their turn.
    waiting: usize,
}

static RELOADS: Reloads = Reloads::new();

impl Reloads {
    const fn new() -> Reloads {
        Reloads {
            turns: Mutex::new(Turns { busy: false, started: 0, ended: 0, answer: Ok((0, 0, 0)), waiting: 0 }),
            next: std::sync::Condvar::new(),
        }
    }

    fn turns(&self) -> std::sync::MutexGuard<'_, Turns> {
        self.turns.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Wait until a turn ends.
    fn wait<'a>(&self, mut turns: std::sync::MutexGuard<'a, Turns>) -> std::sync::MutexGuard<'a, Turns> {
        turns.waiting += 1;
        turns = self.next.wait(turns).unwrap_or_else(std::sync::PoisonError::into_inner);
        turns.waiting -= 1;
        turns
    }

    /// The turn ends: a caller waiting takes the next one.
    fn end_turn(&self, mut turns: std::sync::MutexGuard<'_, Turns>) {
        turns.busy = false;
        if turns.waiting > 0 {
            self.next.notify_all();
        }
    }

    /// Run `reload`, or wait for the reload that runs next: the answer of a
    /// reload that started after this call. A reload that fails fails each
    /// of its callers, with its message.
    fn reload(&self, reload: impl FnOnce() -> Counts) -> Counts {
        let mut turns = self.turns();
        // the first reload to start from now on
        let mine = turns.started + 1;
        while turns.ended < mine && turns.busy {
            turns = self.wait(turns);
        }
        if turns.ended >= mine {
            // it ran meanwhile: its answer, or that of a later one
            let answer = turns.answer.clone();
            drop(turns);
            return answer.unwrap_or_else(|text| {
                std::panic::resume_unwind(Box::new(format!("the reload this call waited for failed: {text}")))
            });
        }
        // nothing runs, and no reload started since this call: this one does
        turns.busy = true;
        turns.started += 1;
        drop(turns);
        let ran = caught(|| Ok(reload())).and_then(|counts| counts);
        let mut turns = self.turns();
        turns.ended = turns.started;
        turns.answer = ran.clone();
        self.end_turn(turns);
        ran.unwrap_or_else(|text| std::panic::resume_unwind(Box::new(text)))
    }

    /// Run `restart` alone: once no reload and no other restart runs.
    fn alone<T>(&self, restart: impl FnOnce() -> T) -> T {
        let mut turns = self.turns();
        while turns.busy {
            turns = self.wait(turns);
        }
        turns.busy = true;
        drop(turns);
        // the turn ends on every way out of `restart`, an unwinding one too
        struct Ends<'a>(&'a Reloads);
        impl Drop for Ends<'_> {
            fn drop(&mut self) {
                self.0.end_turn(self.0.turns());
            }
        }
        let _ends = Ends(self);
        restart()
    }
}

/// Rescan the files and run the units they give ([`reload_now`]), one reload
/// at a time ([`Reloads`]).
fn reload(registry: &Registry, root: &Path) -> Counts {
    RELOADS.reload(|| reload_now(registry, root))
}

/// Run the units the files give: a new unit, or one whose file changed,
/// starts, and a unit whose file is gone stops. It waits on no run: a unit
/// started takes nothing until the runs it replaces have ended
/// ([`after_the_runs_it_replaces`]).
fn reload_now(registry: &Registry, root: &Path) -> Counts {
    let all = scan_all(root);
    let clashes = durable_clashes(&all);
    let mut wanted: HashMap<String, Spec> = HashMap::new();
    for spec in all {
        wanted.insert(spec.name.clone(), spec);
    }
    // a tool name refused serves none of the files that give it, and says so
    // once (ADR-0045)
    let refused: std::collections::BTreeSet<String> = flow_tools(root).1.into_values().collect();
    for why in refused {
        eprintln!("[vejas] {why}");
    }
    let mut started = 0;
    let mut stopped = 0;
    let current: HashMap<String, (bool, u64)> = {
        let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, handle) in reg.iter() {
            if !wanted.contains_key(name) && !handle.stop.load(Ordering::SeqCst) {
                handle.stop.store(true, Ordering::SeqCst);
                stopped += 1;
            }
        }
        reg.iter()
            .map(|(n, h)| (n.clone(), (h.stop.load(Ordering::SeqCst), h.spec.mtime)))
            .collect()
    };
    // Every run this reload replaces is told to stop before any unit starts:
    // a unit that starts waits for each run stopped before it that reads its
    // durable consumer, its own and that of a unit whose file was renamed
    // to its name.
    let mut refusals: Vec<(Spec, String)> = Vec::new();
    let mut starts: Vec<Spec> = Vec::new();
    for (name, spec) in &wanted {
        if let Some(other) = clashes.get(name) {
            let why = format!(
                "not loaded: it reads the durable consumer {} as {other} does; rename one of the two files",
                reads(spec)
            );
            let said = {
                let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                match reg.get(name) {
                    Some(handle) => {
                        if !handle.stop.swap(true, Ordering::SeqCst) {
                            stopped += 1;
                        }
                        handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last_error.as_deref() == Some(why.as_str())
                    }
                    None => false,
                }
            };
            if !said {
                eprintln!("[vejas] {name}: {why}");
                refusals.push((spec.clone(), why));
            }
            continue;
        }
        let restart = match current.get(name) {
            None => true,
            Some((true, _)) => true,
            Some((false, old_mtime)) if *old_mtime != spec.mtime => {
                if let Some(handle) = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(name) {
                    handle.stop.store(true, Ordering::SeqCst);
                }
                stopped += 1;
                true
            }
            _ => false,
        };
        if restart {
            starts.push(spec.clone());
        }
    }
    for (spec, why) in refusals {
        refuse_proc(registry, spec, why);
    }
    for spec in starts {
        start_proc(registry, spec, root);
        started += 1;
    }
    (wanted.len(), started, stopped)
}

// ───────────────────────── introspection ─────────────────────────

fn topology_json(registry: &Registry) -> Value {
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut flows = Vec::new();
    let mut connectors = Vec::new();
    let mut detects = Vec::new();
    for handle in reg.values() {
        let st = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut entry = json!({
            "name": handle.spec.name,
            "file": handle.spec.path.display().to_string(),
            "pkg": handle.spec.pkg,
            "lang": if matches!(handle.spec.kind, Kind::Detect) { "vpl" } else { "vjs" },
            "status": st.status,
            "restarts": st.restarts,
            "started_at": st.started_at,
            "last_error": st.last_error,
            "hold": st.hold,
            // a unit started takes nothing until the run it replaces has ended
            "waiting": st.waiting.map(|since| json!({"reason": "the run it replaces has not ended", "since": since})),
        });
        // what the engine lost without an error, since the process started
        if let Some(total) = matches!(handle.spec.kind, Kind::Detect).then(|| metrics::losses(&handle.spec.name)).flatten() {
            entry["losses"] = losses_json(&total);
        }
        // the consumer a detect unit reads now, which a lease names after its holding
        if matches!(handle.spec.kind, Kind::Detect) {
            entry["consumer"] = json!(st.consumer);
        }
        if let Some(kafka) = matches!(handle.spec.kind, Kind::Connector).then(|| metrics::kafka_of(&handle.spec.name)).flatten() {
            entry["kafka"] = kafka_topology(&kafka, vejas_connector::lease::instance_id(), public::on());
        }
        match handle.spec.kind {
            Kind::Flow => flows.push(entry),
            Kind::Connector => connectors.push(entry),
            Kind::Detect => detects.push(entry),
        }
    }
    json!({ "flows": flows, "connectors": connectors, "detects": detects })
}

/// A kafka-in unit in the topology (ADR-0044, point 6): its topic, and per
/// partition the instance that holds its lease, as this instance's view of
/// the leases saw it, and its lag, which the instance that holds the
/// partition knows. A public page shows the topic alone: the instances and
/// the lags are the operator's, as the metrics are (ADR-0041). A kafka-out
/// unit shows its topic.
fn kafka_topology(k: &metrics::Kafka, me: &str, public: bool) -> Value {
    // a kafka-out unit writes every partition from every instance: its topic
    if public || k.out {
        return json!({"topic": k.topic});
    }
    let partitions: Vec<Value> = (0..k.parts)
        .map(|part| {
            let lag = k.lag.get(&part);
            // a partition it fetches is its own, whatever its view says yet
            let holder = if lag.is_some() { Some(me) } else { k.holders.as_ref().and_then(|h| h.get(&part)).map(String::as_str) };
            let mut shown = json!({"partition": part, "holder": holder});
            if let Some(lag) = lag {
                shown["lag"] = json!(lag);
            }
            shown
        })
        .collect();
    json!({"topic": k.topic, "instance": me, "partitions": partitions})
}

/// Connector instances (manifests), for the graph: name, driver, kind, in/out.
fn connector_graph(root: &Path) -> Vec<Value> {
    let mut out = Vec::new();
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let scan = |dir: PathBuf, list: &mut Vec<Value>| {
        let Ok(entries) = fs::read_dir(&dir) else { return };
        for e in entries.flatten() {
            let p = e.path();
            if !p.extension().map(|x| x == "vjs").unwrap_or(false) {
                continue;
            }
            let Ok(prog) = fs::read_to_string(&p).ok().map(|s| vjs::parse(&s)).unwrap_or(Err("".into()))
            else { continue };
            let Some(driver) = prog.driver.clone() else { continue };
            let cfg: std::collections::HashMap<String, Value> =
                prog.surface.iter().map(|s| (s.name.clone(), s.value.clone())).collect();
            let kind = connectors::driver_for(&driver).map(|d| d.kind()).unwrap_or("unknown");
            let name = p.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
            let mut entry = json!({"name": name, "driver": driver, "kind": kind});
            if kind.starts_with("source") {
                // NATS patterns: `*` is one token, `>` the rest. A webhook
                // publishes on <root>.<what the caller asked for>, within its
                // ALLOW list when it has one (an entry allows itself and below).
                let allow: Vec<&str> = cfg
                    .get("ALLOW")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|v| v.as_str()).collect())
                    .unwrap_or_default();
                let subjects: Vec<String> = match cfg.get("SUBJECT").and_then(|v| v.as_str()) {
                    Some(s) => vec![s.to_string()],
                    None if driver == "http-in" && !allow.is_empty() => {
                        allow.iter().flat_map(|a| [format!("{subj_root}.{a}"), format!("{subj_root}.{a}.>")]).collect()
                    }
                    None => vec![format!("{subj_root}.>")],
                };
                entry["subjects_out"] = json!(subjects);
            } else if let Some(s) = cfg.get("SUBJECT").and_then(|v| v.as_str()) {
                entry["subjects_in"] = json!([s]);
            }
            // which secrets a connector reads is not a public page's (ADR-0041)
            if !prog.secret_refs.is_empty() && !public::on() {
                entry["secret_refs"] = json!(prog
                    .secret_refs
                    .iter()
                    .map(|(n, r)| json!({"var": n, "ref": r}))
                    .collect::<Vec<_>>());
            }
            list.push(entry);
        }
    };
    scan(root.join("connectors"), &mut out);
    if let Ok(pkgs) = fs::read_dir(root.join("packages")) {
        for p in pkgs.flatten() {
            scan(p.path().join("connectors"), &mut out);
        }
    }
    out
}

fn vjs_kind_of(name: &str, value: &Value) -> &'static str {
    if name.starts_with("MAPPING") && value.is_object() {
        "mapping"
    } else if value.is_object() {
        "table"
    } else {
        "constant"
    }
}

fn vjs_files(root: &Path) -> Vec<(PathBuf, String)> {
    let mut out = Vec::new();
    let mut push_dir = |dir: PathBuf, pkg: &str| {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().map(|x| x == "vjs").unwrap_or(false)
                    && p.file_name().map(|f| f != "package.vjs").unwrap_or(false)
                {
                    out.push((p, pkg.to_string()));
                }
            }
        }
    };
    push_dir(root.join("flows"), "default");
    push_dir(root.join("services"), "default");
    if let Ok(pkgs) = fs::read_dir(root.join("packages")) {
        for p in pkgs.flatten() {
            let pkg = p.file_name().to_string_lossy().to_string();
            push_dir(p.path().join("flows"), &pkg);
            push_dir(p.path().join("services"), &pkg);
        }
    }
    out.sort();
    out
}

/// Connector manifests (root connectors/ + packages/<pkg>/connectors/).
fn connector_files(root: &Path) -> Vec<(PathBuf, String)> {
    let mut out = Vec::new();
    fn push_dir(dir: PathBuf, pkg: &str, out: &mut Vec<(PathBuf, String)>) {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().map(|x| x == "vjs").unwrap_or(false) {
                    out.push((p, pkg.to_string()));
                }
            }
        }
    }
    push_dir(root.join("connectors"), "default", &mut out);
    if let Ok(pkgs) = fs::read_dir(root.join("packages")) {
        for p in pkgs.flatten() {
            let pkg = p.file_name().to_string_lossy().to_string();
            push_dir(p.path().join("connectors"), &pkg, &mut out);
        }
    }
    out.sort();
    out
}

fn surface_json(root: &Path) -> Value {
    let mut entries: Vec<Value> = Vec::new();
    for (path, pkg) in vjs_files(root) {
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let is_service = path
            .parent()
            .and_then(|p| p.file_name())
            .map(|f| f == "services")
            .unwrap_or(false);
        for e in prog.surface {
            entries.push(json!({
                "file": path.display().to_string(),
                "doc": vjs::literal_doc(&src, e.value_span.0),
                "name": e.name,
                "kind": vjs_kind_of(&e.name, &e.value),
                "value": e.value,
                "list": e.value.is_array(),
                "lang": "vjs",
                "pkg": pkg,
                "service": is_service,
            }));
        }
        // ensure a card exists even without surface entries
        if entries
            .iter()
            .all(|v| v["file"].as_str() != Some(&path.display().to_string()))
        {
            entries.push(json!({
                "file": path.display().to_string(),
                "name": "",
                "kind": "none",
                "value": Value::Null,
                "lang": "vjs",
                "pkg": pkg,
                "service": is_service,
            }));
        }
    }
    // connector manifests get cards too: their literal config IS a business
    // surface (edited with the same set_literal machinery, applied directly)
    for (path, pkg) in connector_files(root) {
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let Some(driver) = prog.driver.clone() else { continue };
        let driver_kind = connectors::driver_for(&driver)
            .map(|d| d.kind())
            .unwrap_or("unknown");
        let base = json!({
            "file": path.display().to_string(),
            "lang": "vjs",
            "pkg": pkg,
            "service": false,
            "connector": true,
            "driver": driver,
            "driver_kind": driver_kind,
        });
        let mut pushed = false;
        for e in &prog.surface {
            let mut v = base.clone();
            let o = v.as_object_mut().unwrap();
            o.insert("name".into(), json!(e.name));
            o.insert("doc".into(), json!(vjs::literal_doc(&src, e.value_span.0)));
            o.insert("kind".into(), json!(vjs_kind_of(&e.name, &e.value)));
            o.insert("value".into(), e.value.clone());
            o.insert("list".into(), json!(e.value.is_array()));
            entries.push(v);
            pushed = true;
        }
        if !pushed {
            let mut v = base.clone();
            let o = v.as_object_mut().unwrap();
            o.insert("name".into(), json!(""));
            o.insert("kind".into(), json!("none"));
            o.insert("value".into(), Value::Null);
            entries.push(v);
        }
    }
    Value::Array(entries)
}

fn graph_json(root: &Path) -> Value {
    let mut flows: Vec<Value> = Vec::new();
    let mut services: Vec<Value> = Vec::new();
    let connectors: Vec<Value> = connector_graph(root);
    for (path, pkg) in vjs_files(root) {
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let stem = path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        let is_service = path
            .parent()
            .and_then(|p| p.file_name())
            .map(|f| f == "services")
            .unwrap_or(false);
        let entry = json!({
            "file": path.display().to_string(),
            "name": if pkg == "default" { stem.clone() } else { format!("{pkg}:{stem}") },
            "sources": prog.source.clone().map(|s| vec![s]).unwrap_or_default(),
            "emits": prog.emit_subjects,
            "invokes": prog.invokes,
            "lang": "vjs",
            "pkg": pkg,
        });
        if is_service {
            services.push(entry);
        } else {
            flows.push(entry);
        }
    }
    json!({ "flows": flows, "services": services, "connectors": connectors })
}

/// The subjects the code under the root declares, as written: the flows'
/// sources and literal emits, the services' emits, the connectors' subjects.
fn declared_subjects(root: &Path) -> Vec<String> {
    let graph = graph_json(root);
    let mut out = Vec::new();
    for group in ["flows", "services", "connectors"] {
        for unit in graph[group].as_array().into_iter().flatten() {
            for key in ["sources", "emits", "subjects_in", "subjects_out"] {
                let named = unit[key].as_array().into_iter().flatten().filter_map(Value::as_str);
                out.extend(named.map(str::to_string));
            }
        }
    }
    out
}

/// The rules-view projection of a flow (ADR-0019): its top-level if/elif/else
/// arms as faithful sentences or verbatim-raw blocks, plus the source file (so
/// the panel can edit the inline literals through the existing surface loop).
fn rules_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let prog = vjs::parse(&src)?;
    let rules = vjs::flow_rules(&prog, &src, &prog.surface);
    Ok(json!({"file": file, "rules": rules}).to_string())
}

/// A flow as its page shows it: what it reads from its event, each value it
/// computes and from what, what it checks (the rules-view), where it sends,
/// and the comment each business literal carries. Derived from the code,
/// read-only: the panel changes literals through the surface.
fn shape_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let prog = vjs::parse(&src)?;
    // what each invoked service makes, resolved as a run would resolve it
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(&path));
    let services: Vec<(String, Vec<String>)> = prog
        .invokes
        .iter()
        .filter_map(|name| engine.service_makes(name).ok().map(|made| (name.clone(), made)))
        .collect();
    let mut shape = vjs::flow_shape(&prog, &src, &services);
    shape["file"] = json!(file);
    shape["source"] = json!(prog.source);
    shape["rules"] = Value::Array(vjs::flow_rules(&prog, &src, &prog.surface));
    Ok(shape.to_string())
}

fn preview_json(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let prog = vjs::parse(&src)?;
    let fixture = fixture_path_for(&path);
    if !fixture.exists() {
        return Ok(json!({"fixture": null, "entries": {}, "emits": [], "error": null}).to_string());
    }
    let event: Value = serde_json::from_str(
        &fs::read_to_string(&fixture).map_err(|e| e.to_string())?,
    )
    .map_err(|e| format!("fixture: {e}"))?;
    // package context: services resolve relative to the file's package
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(&path));
    // a fixture is an event: the envelope it is given is an empty one
    let (emits, error, pipeline) = match vjs::run_with(&prog, &event, envelope_given(&prog, None, true), &mut engine) {
        Ok(ctx) => {
            let emits = ctx.shown_emits();
            let mut vars = ctx.vars.clone();
            vars.remove("event");
            vars.remove("envelope");
            (emits, Value::Null, Value::Object(vars))
        }
        Err(e) => (vec![], Value::String(e), Value::Null),
    };
    Ok(json!({
        "fixture": fixture.display().to_string(),
        "input": event,
        "entries": {},
        "emits": emits,
        "pipeline": pipeline,
        "error": error,
        "invokes": prog.invokes,
    })
    .to_string())
}

/// An answer as a public page sees it: paths relative to the root. Any other
/// page sees them as the runtime does.
fn shown_paths(root: &Path, v: Value) -> Value {
    if public::on() { public::relative_paths(root, v) } else { v }
}

/// Does a file hold what the record's masks would hide (ADR-0017): a literal
/// named or shaped as a credential, or a text in its code they would mask? A
/// public page is not served its code, nor what its page derives from it,
/// since a source cannot be masked and still read as the code (ADR-0041). A
/// file that cannot be read or parsed counts as one that does.
fn holds_a_credential(root: &Path, rel: &str) -> bool {
    let Some(path) = guard_path(root, rel) else { return true };
    let Ok(src) = fs::read_to_string(&path) else { return true };
    let Ok(prog) = vjs::parse(&src) else { return true };
    let scrub = record::shown();
    let literal_hidden = prog.surface.iter().any(|e| {
        let literal = json!({ e.name.clone(): e.value.clone() });
        scrub.json(&literal) != literal
    });
    literal_hidden || scrub.text(&src, false) != src
}

// ───────────────────────── file access guard ─────────────────────────

fn guard_path(root: &Path, rel: &str) -> Option<PathBuf> {
    if rel.contains("..") {
        return None;
    }
    let mut rel = rel.trim_start_matches("./");
    // The introspection endpoints emit paths as the runtime sees them, which
    // are absolute when VEJAS_ROOT is (e.g. /app in the container). The panel
    // round-trips those, so accept an absolute path IF it lives under root.
    if let Ok(stripped) = Path::new(rel).strip_prefix(root) {
        rel = stripped.to_str()?;
    }
    // the first component whole, and a file in it: `flows_old/a.vjs` or a
    // `services.json` at the root is in none of these
    let mut parts = Path::new(rel).components();
    let ok_dir = matches!(parts.next(), Some(std::path::Component::Normal(d))
        if ["flows", "services", "connectors", "packages"].iter().any(|ok| d == std::ffi::OsStr::new(ok)))
        && parts.next().is_some();
    let ok_ext = rel.ends_with(".vjs") || rel.ends_with(".json");
    if !(ok_dir && ok_ext) {
        return None;
    }
    let p = root.join(rel);
    // Symlink defense: the string checks above stop `..`, absolute escapes and
    // wrong extensions, but a symlink whose NAME ends `.vjs`/`.json` and sits in
    // an allowed dir would still pass them, and fs::read/write would follow it —
    // an arbitrary host-file read/write (e.g. flows/x.vjs → /etc/passwd or the
    // secrets file). So resolve symlinks and require the real target to stay under
    // the real root; reject anything that escapes. An existing path is
    // canonicalized whole (catches a symlinked FILE); a not-yet-existing path (a
    // new file being written) has its PARENT canonicalized (catches a symlinked
    // directory in the chain). We return the original `p` — callers only fs-read/
    // write it — so no caller's path form changes; the check is the guard.
    let canon_root = root.canonicalize().ok()?;
    let resolved = match p.canonicalize() {
        Ok(c) => c,
        Err(_) => p.parent()?.canonicalize().ok()?.join(p.file_name()?),
    };
    if resolved.starts_with(&canon_root) {
        Some(p)
    } else {
        None
    }
}

/// The largest detect unit `vejas_vpl_check` reads.
const DETECT_READ_MAX: u64 = 1 << 20;

/// `read_detect`'s one answer to a path outside the detect tree.
fn detect_refusal(rel: &str) -> String {
    format!("vejas_vpl_check reads a .vpl file in detects/ or in a package's detects/: {rel} is not one")
}

/// The source of a detect unit, for `vejas_vpl_check`: a `.vpl` file in
/// `detects/` or in a package's `detects/`, a regular file whose directory is
/// under the root, of 1 MiB at most. Any other path gets one answer, the same
/// whether a file is there or not, so the check says nothing of the files
/// outside that tree. It used to read any path the host let it, `/dev/zero`
/// until the instance ran out of memory.
fn read_detect(root: &Path, rel: &str) -> Result<String, String> {
    use std::io::Read;
    let refused = || detect_refusal(rel);
    if rel.contains("..") {
        return Err(refused());
    }
    let mut inner = rel.trim_start_matches("./");
    if let Ok(stripped) = Path::new(inner).strip_prefix(root) {
        inner = stripped.to_str().ok_or_else(refused)?;
    }
    if !in_unit_dir(Path::new(inner), "detects") || !inner.ends_with(".vpl") {
        return Err(refused());
    }
    let path = root.join(inner);
    // Its directory is the root's, whatever links lead there, and the file is
    // no link itself: then the file is in the tree, and what follows may say
    // whether it is there.
    let canon_root = root.canonicalize().map_err(|_| refused())?;
    let dir = path.parent().and_then(|d| d.canonicalize().ok()).ok_or_else(refused)?;
    if !dir.starts_with(&canon_root) {
        return Err(refused());
    }
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("no detect unit at {rel}"));
        }
        Err(_) => return Err(refused()),
    };
    // symlink_metadata does not follow a link: a link is no file here
    if !meta.file_type().is_file() {
        return Err(refused());
    }
    let mut bytes = Vec::new();
    fs::File::open(&path)
        .and_then(|file| file.take(DETECT_READ_MAX + 1).read_to_end(&mut bytes))
        .map_err(|_| refused())?;
    if bytes.len() as u64 > DETECT_READ_MAX {
        return Err(format!("{rel} is larger than 1 MiB: vejas_vpl_check reads 1 MiB at most"));
    }
    String::from_utf8(bytes).map_err(|_| format!("{rel} is not UTF-8 text"))
}

// ───────────────────────── agent generation ─────────────────────────

/// The single-source VejasScript reference: served to agents over MCP
/// (`vejas_language`) and embedded in the generation prompts below.
const LANGUAGE_VJS: &str = r#"VejasScript in 20 lines:
  # comment
  source "vx.domain.name"            <- the flow's input subject, REQUIRED, line 1
  SEVERITY_CODES = {"critique": "P1", "haute": "P2"}   <- UPPERCASE literal dicts are transcoding tables the business expert edits
  ALERT_LEVELS = ["P1", "P2"]        <- UPPERCASE literal lists/scalars are editable constants
  x = priority                       <- the incoming event's top-level fields are variables; `event` is the whole document
  code = SEVERITY_CODES[priority] ?? "P3"
  email = lower(requester?.email)    <- builtins: upper lower trim len str num split join replace round abs base64; ?. is null-safe
  ids = orders[].id                  <- array projection
  big = orders[total > 100]          <- array filtering
  out = out + [{sku: l.sku}]         <- array concatenation builds lists inside a for
  fact = {source: "graph", in: 2}    <- doc keys and .field names may be ANY word, keywords included
  invoke format_alert(sev: code)     <- compose a service from services/<name>.vjs; its outputs MERGE into this pipeline
  d = invoke format_alert(sev: code) <- or capture its whole pipeline as a document
  invoke pkg:svc(k: v)               <- cross-package composition (the target package must list svc in its EXPORTS)
  key = secret("slack/webhook")      <- credentials resolve from the Vault at run time; NEVER a literal
  if code in ALERT_LEVELS:
      emit "vx.slack.out", {text: f"[{code}] {subject}"}
  end                                <- every if/for/try closes with `end`
  try:
      o = invoke get_quote(id: id)   <- a failure no later delivery may change runs the catch, not a failed run
  catch e:                           <- e = {error, service, status, attempts}; `catch:` when the flow does not read it
      emit "vx.quote.rejected", {id: id, status: e.status, why: e.error}
  end
  emit "vx.orders.out", order, {key: customer, headers: {eventType: "order.accepted"}, time: placed_at}   <- optional: the key, headers and event time the message carries
  if seen(event.key):                <- true when a run of this flow remembered the key and its window has not passed
      emit "vx.quote.duplicate", {key: event.key}
  else:
      remember event.key for "7d"    <- marks the key once the run's emits are stored
  end

Exposing a flow (instead of, or besides, `source`):
  tool "what calling this flow does" <- exposes the flow as an MCP tool
  api "POST /orders"                 <- expose the flow as a SYNCHRONOUS HTTP endpoint under /api (POST /api/orders)
  api "GET /orders/{id}"             <- a REST resource = several flows, ONE per verb; {path params} become variables (here `id`)
  API_REQUEST = {customer: "string", total: "number"}   <- optional: typed request schema for the generated OpenAPI
  API_RESPONSE = {id: "string", status: "string"}       <- optional: typed 200 response schema
  respond 201, {id: id, status: "created"}   <- the SYNCHRONOUS HTTP response (status code + JSON body); `emit` still fires bus side-effects

Rules:
- Known sinks: vx.slack.out (payload {text: "..."}). All subjects start with "vx.".
- Put every business-meaningful value (thresholds, tables, queue names) in UPPERCASE literals.
- A flow file's first line is `# flow: <snake_case_name>`; it lives under flows/ (or packages/<pkg>/flows/).
- Its sample input lives at flows/fixtures/<flow>.json (or packages/<pkg>/fixtures/) — one JSON event.
- A flow is triggered by ONE of: `source "vx…"` (bus), `tool "…"` (MCP), or `api "VERB /path"` (HTTP). An `api` flow answers with `respond <status>, {body}`; `event` is the request's JSON body as sent (an object, an array, or null when there is none), {path params} are variables, and `request` holds {method, path, params, query, headers} (`headers`: accept, content-type, idempotency-key, user-agent, x-correlation-id, x-request-id, and those an `API_HEADERS` list names, in lower case, never one whose name reads as a credential, in any spelling; the trace record masks the value of each header the list names, where the request shows it). A path parameter named `event` or `request` is read as `request.params.<name>`, and a body field named `request` as `event.request`. Path parameters and the query arrive decoded: `%3A` is `:`, and a `+` in the query is a space. A body that is not JSON answers 400. The whole API is described at GET /api/openapi.json.
- A message that is not JSON is a dead letter, unless the flow reads `unreadable`: its event is then {unreadable: {error, text, base64}}: `text` when the bytes are UTF-8 text, `base64` when they are not, the other null. An `api` flow that reads it takes such a body instead of answering 400. A JSON event with its own `unreadable` field sets the variable too. `unreadable.base64 ?? base64(unreadable.text)` is the message in base64 whatever its bytes are, since `base64()` gives a text's UTF-8 bytes. To forward the bytes, keep them under a key that ends in `base64` (`raw_base64`): the masks read base64 under such a key only. The base64 of a short text (256 bytes at most) that holds a secret is masked as the secret is.
- A string is in double quotes and reads JSON's escapes: `\n`, `\t`, `\r`, `\"`, `\\`, `\/`, `\b`, `\f`, and `\u` with four hex digits. In an f-string, `\{` and `\}` give a brace, as `{{` and `}}` do. Any other escape is an error.
- An `emit` subject must be a valid subject: no whitespace, no control character. A subject built from an event field is checked when the flow runs, and a value that breaks the rule fails the run, so the message reaches the DLQ after its deliveries. Map such a field through a table rather than trusting it.
- An `emit`'s third part is optional: `{key, headers, time}` (ADR-0042). `key` is a text, and a number becomes its text. `headers` holds names and values: a value is a text, a number or a boolean becomes its text as `str()` writes it, and null sets no header. `time` is when the event happened: milliseconds since 1970-01-01 UTC, or an RFC 3339 text with its offset (`2026-11-27T10:15:00.123Z`). An emit without a time has none: the runtime does not put the processing time in its place. A header name is a token (letters, digits and `!#$%&'*+-.^_`|~`), at most 128 bytes; the names that start with `Nats-` or `Vejas-`, `traceparent` and `tracestate` are the bus's and the runtime's. At most 64 headers, and the key, the names and the values together at most 16 KiB. A literal options doc that breaks a rule is refused at load; computed options (`meta = {key: id}` then `emit "vx.out", body, meta`) that break one fail the run. A header value written in the flow is ASCII text: an HTTP request carries no other. A flow whose emit, or one of a service it invokes, sets a part that a sink of its project does not send does not start, and says which (ADR-0043): `http-out` sends headers, `exec-sink` the parts its manifest names in `OPTIONS` (`"key,headers"`; none without it), `mqtt-out` and `slack-out` the body alone. A manifest that says `OPTIONS = "body"` takes the body alone knowingly. An `api` flow refused so answers 503.
- A bus flow reads the message it runs in `envelope`: `{subject, key, headers, time, id}`. `key`, `time` and `id` are null when the message has none; `headers` holds its own, not the bus's or the runtime's, by name, a header sent twice joined with ", ". The headers `http-in` puts on the bus are the request's: a sink sends them on only when a flow sets them on its emit. Nothing is forwarded on its own: `emit "vx.next", out, {key: envelope.key, headers: envelope.headers}` passes them on. An event field named `envelope` stays readable as `event.envelope`. An `api` flow has `request`, and no `envelope`.
- Each emit of a bus flow has an id, the same at every run of its message that emits the same: `<stream>:<sequence>:<position>:<flow>:<hash>`, the hash of its subject, payload and options (ADR-0043). The stream drops a copy within its duplicate window (two minutes by default), so a redelivery or a restart stores nothing twice, and a run that takes another branch the second time stores what it emits; past the window, a flow downstream can `remember envelope.id`. The trace record shows each emit's id, key, headers and time, masked as the payload is and a header named as a credential as a request's is, and `duplicate: true` on an emit the stream dropped as a copy.
- `secret()` never yields the value where a run is SHOWN instead of performed (preview, vejas_run_flow, flow-as-tool, shadow-replay, time-travel, canary, golden capture): it stays fail-closed and evaluates to the placeholder `<secret:path/key>`, so a branch comparing with a secret takes the not-equal path there.
- A service in `services/` is VejasScript, or the declaration of a system that answers: `driver "http-rpc"`, `URL = "{BASE_URL}/orders/{id}"` and its settings (see Composing services). `o = invoke get_order(id: x)` then gives `{status, body, headers}` with the arguments, and a call that gets no answer fails the run with the service's name and the cause. A flow on the bus holds its message while the system is down (`WHEN_DOWN = "hold"`, the default; `HEALTH_URL`, `PROBE_MAX_MS`), or sends it back until it is a dead letter (`WHEN_DOWN = "dead-letter"`) (ADR-0040). Every argument but `body` fills a `{name}` of the URL, and none takes the name of a setting.
- `try:` ... `catch e:` ... `end`: the catch takes a failure no later delivery may change: an error in the code, a call the service does not try again, or, for a service that says `WHEN_DOWN = "dead-letter"`, a call on the delivery that spends the service's `ATTEMPTS` (5 deliveries at most). Before that the run fails and the message comes back after the service's delay, as without `try`. A service that holds (the default) keeps the message in hand while its system is down, and the catch takes the failure when a person releases it (ADR-0040): the run is made again, the held service answers with the failure it gave and is not called, and the calls before it in the flow are made again. A `secret()` or a `seen()` whose store does not answer is a failure a later delivery may change: the catch takes it on the fifth delivery. A secret the store says it does not have is an error in the code. An `api` flow's request has no later delivery: its catch takes the failure at once. In `e`, `service` is null for an error in the code, `status` is null when the system gave no answer, and `attempts` is the delivery's number (1 for a request). What the `try` emitted, remembered or responded before the failure is dropped; the variables it set stay. A failure in the catch fails the run, or goes to the `try` around it. A run that is SHOWN makes no call, so its catch takes no call's failure.
- `seen(key)` is true when a run of this flow said `remember key for "<window>"` and the window has not passed. The mark is written once the run's emits are stored: a run that fails marks nothing, so a message that comes back is processed again, and a catch marks only what it remembers. The window is a number and s, m, h or d, up to 3650d, written in the statement or in an UPPERCASE constant that the flow sets once. A key is any value but null; a number or a document is read as its JSON text. A copy of a message finds the mark of a run before it, also in the same batch, but two copies that run at the same instant, on two instances or as two requests, can both pass. Where a run is SHOWN, `seen` is false for every key. `remember` is a write: a read-method `api` flow that remembers needs the token, as one that emits. A flow whose memory does not answer fails its run, as a call that may answer later does (an `api` flow answers 503).
- A run has a budget, live and shown alike: 10000000 steps (each expression and statement is one, and so is each KiB the run allocates, or walks where it is: a text that `len` or `==` reads, that `in`, `split` or `replace` searches, or that `trim`, `upper`, `lower` or `base64` reads, a list that `in` searches, a value written as JSON; a search and a change of case count what they cost, several KiB for one where it reads back or goes through the tables of Unicode), 256 MiB held at once, the JSON of its emits included, 16 MiB for a text, a list or a doc it builds and for the JSON of an emit or a response, 128 levels for a list or a doc, and 512 KiB of stack for the expressions, blocks and invoked services it is in. A run past one fails with an error that names it, and no `catch` takes that error: a live run fails as one with an error in its code does, and its message reaches the DLQ after its deliveries. A read copies only the value it keeps: `event.currency` in a loop copies the currency, never the event, and `x = x + [..]` or `x = x + ".."` adds to the list or the text in `x` where it is, so a loop over 10000 lines takes steps in proportion to them. Code nests at most 64 levels (a block, a bracket and each operator of an expression is one), and a call takes at most 1 MiB of code.
- A connector manifest's first line is `# connector: <name>`, then `driver "<name>"` (catalog: vejas_drivers) and UPPERCASE literal config; any credential uses secret("path/key"), never a literal."#;

const CONTRACT_VJS: &str = r#"You write ONE VejasScript file for the Vejas integration platform. Reply with ONLY the file content (no markdown fences, no commentary).

{language}

Task rules:
- First line must be: # flow: <snake_case_name>
- Existing flows (do not reuse names): {existing}

Task: {task}"#;

/// Is the agent CLI reachable in THIS deployment? The stock container ships
/// no CLI, so the generation tools must not be advertised there — an external
/// agent writes the .vjs itself (vejas_language + vejas_write_flow).
fn agent_available() -> bool {
    // A public runtime starts no agent (ADR-0041), whatever is installed.
    if public::on() {
        return false;
    }
    let agent = env::var("VEJAS_AGENT_CMD").unwrap_or_else(|_| "claude".into());
    if agent.contains('/') {
        return Path::new(&agent).exists();
    }
    env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .any(|dir| !dir.is_empty() && Path::new(dir).join(&agent).exists())
}

const NO_AGENT_CLI: &str = "this deployment has no agent CLI (VEJAS_AGENT_CMD): write the file yourself — vejas_language gives the syntax, vejas_write_flow deploys it";

/// Ask the agent CLI for a file and return its content (markdown fences stripped).
fn ask_agent(prompt: String) -> Result<String, String> {
    if public::on() {
        return Err("a public runtime starts no agent".into());
    }
    let agent = env::var("VEJAS_AGENT_CMD").unwrap_or_else(|_| "claude".into());
    let mut command = Command::new(agent);
    connectors::without_runtime_credentials(&mut command);
    connectors::with_started_limits(&mut command);
    let out = command
        .arg("-p")
        .arg(prompt)
        .output()
        .map_err(|e| format!("agent spawn: {e}"))?;
    if !out.status.success() {
        return Err(format!("agent: {}", String::from_utf8_lossy(&out.stderr)));
    }
    let mut code = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if code.starts_with("```") {
        code = code
            .trim_start_matches(|c| c != '\n')
            .trim_start_matches('\n')
            .trim_end_matches("```")
            .trim()
            .to_string();
    }
    code.push('\n');
    Ok(code)
}

fn stem_of(path: &Path) -> Option<String> {
    path.file_stem().map(|s| s.to_string_lossy().into_owned())
}

fn unique_target(dir: &Path, name: &str) -> PathBuf {
    let mut target = dir.join(format!("{name}.vjs"));
    let mut n = 2;
    while target.exists() {
        target = dir.join(format!("{name}_{n}.vjs"));
        n += 1;
    }
    target
}

fn first_line_name(code: &str, prefix: &str, fallback: &str) -> String {
    code.lines()
        .next()
        .and_then(|l| l.strip_prefix(prefix))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or_else(|| format!("{fallback}_{}", now_secs() % 100000))
}

fn generate_flow(root: &Path, prompt: &str) -> Result<String, String> {
    if !agent_available() {
        return Err(NO_AGENT_CLI.into());
    }
    let existing: Vec<String> = scan_all(root).iter().map(|s| s.name.clone()).collect();
    let full = CONTRACT_VJS
        .replace("{language}", LANGUAGE_VJS)
        .replace("{existing}", &existing.join(", "))
        .replace("{task}", prompt);
    let code = ask_agent(full)?;
    let prog = vjs::parse(&code)?;
    if prog.source.is_none() {
        return Err("generated flow has no `source` declaration".into());
    }
    let name = first_line_name(&code, "# flow:", "flow");
    let target = unique_target(&root.join("flows"), &name);
    fs::write(&target, &code).map_err(|e| e.to_string())?;
    // the name it runs under: the file's, which a taken name made order_sync_2
    let name = stem_of(&target).unwrap_or(name);
    Ok(json!({"ok": true, "file": target.display().to_string(), "flow": name, "lang": "vjs"})
        .to_string())
}

const CONTRACT_CONNECTOR: &str = r#"You write ONE Vejas connector manifest (.vjs). Reply with ONLY the file content (no markdown fences, no commentary).

A connector manifest binds a driver to config. Structure:
  # connector: <snake_case_name>       <- REQUIRED first line
  driver "<driver-name>"               <- REQUIRED, exactly one of the catalog below
  UPPERCASE_KEY = <literal>            <- config values (strings, numbers, {docs})
  SOME_SECRET = secret("path/key")     <- credentials: NEVER a literal, ALWAYS secret("...")

Available drivers (pick ONE; its description lists the config keys it needs):
{drivers}

Rules:
- Every bus subject starts with "vx.". A sink reads a SUBJECT; a source publishes to a SUBJECT.
- Any credential (token, password, a webhook URL that is secret) MUST use secret("path/key"), never a literal.
- If no built-in driver fits, use `exec-source` (CMD prints one JSON object per line on stdout, any language) or `exec-sink` (CMD reads a JSON body on stdin). Keep CMD to a single shell command.
- First line MUST be: # connector: <snake_case_name>
- Existing connectors (do not reuse names): {existing}

Task: {task}"#;

fn generate_connector(root: &Path, prompt: &str) -> Result<String, String> {
    if !agent_available() {
        return Err(NO_AGENT_CLI.into());
    }
    let drivers = connectors::catalog()
        .into_iter()
        .map(|(n, k, a)| format!("- {n} ({k}): {a}"))
        .collect::<Vec<_>>()
        .join("\n");
    let existing: Vec<String> = connector_graph(root)
        .iter()
        .filter_map(|c| c["name"].as_str().map(|s| s.to_string()))
        .collect();
    let full = CONTRACT_CONNECTOR
        .replace("{drivers}", &drivers)
        .replace("{existing}", &existing.join(", "))
        .replace("{task}", prompt);
    let code = ask_agent(full)?;
    let prog = vjs::parse(&code)?;
    let driver = prog
        .driver
        .clone()
        .ok_or("generated connector has no `driver` declaration")?;
    if connectors::driver_for(&driver).is_none() {
        return Err(format!("generated connector uses unknown driver {driver:?}"));
    }
    let name = first_line_name(&code, "# connector:", "connector");
    let dir = root.join("connectors");
    let _ = fs::create_dir_all(&dir);
    let target = unique_target(&dir, &name);
    fs::write(&target, &code).map_err(|e| e.to_string())?;
    let name = stem_of(&target).unwrap_or(name);
    Ok(json!({"ok": true, "file": target.display().to_string(), "connector": name, "driver": driver})
        .to_string())
}

// ───────────────────────── provision (templates) ─────────────────────────
//
// Instantiate a tenant package from a template directory: files under
// templates/<name>/ are rendered with ${param} substitution, parse-checked,
// written under packages/<tenant_slug>/, and started. This is the machine
// behind an operator's "connect your account" button — the runtime stays
// declarative (files on disk), the operator's app calls one operation.

fn valid_slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars().next().map(|c| c.is_ascii_lowercase()).unwrap_or(false)
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn valid_template_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Params land inside executed .vjs files: a hostile value must not be able
/// to break out of a string literal or smuggle statements (that path ends at
/// an exec-source manifest). Whitelist, not blacklist.
fn valid_param_value(s: &str) -> bool {
    s.len() <= 512
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric() || "-_./:?=&%$@#+, ".contains(c)
        })
}

fn render_template(src: &str, slug: &str, params: &serde_json::Map<String, Value>) -> Result<String, String> {
    let mut out = src.replace("${tenant_slug}", slug);
    for (k, v) in params {
        let Some(v) = v.as_str() else {
            return Err(format!("param {k:?} must be a string"));
        };
        out = out.replace(&format!("${{{k}}}"), v);
    }
    // an unfilled ${placeholder} means a missing param — refuse loudly
    let mut rest = out.as_str();
    while let Some(i) = rest.find("${") {
        let tail = &rest[i + 2..];
        if let Some(j) = tail.find('}') {
            let name = &tail[..j];
            if !name.is_empty()
                && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            {
                return Err(format!("missing param {name:?}"));
            }
        }
        rest = &rest[i + 2..];
    }
    Ok(out)
}

fn template_files(dir: &Path, base: &Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                template_files(&p, base, out);
            } else if let Ok(rel) = p.strip_prefix(base) {
                out.push(rel.to_path_buf());
            }
        }
    }
}

fn provision(
    registry: &Registry,
    root: &Path,
    template: &str,
    slug: &str,
    params: &serde_json::Map<String, Value>,
    force: bool,
) -> Result<Value, String> {
    if !valid_template_name(template) {
        return Err("invalid template name".into());
    }
    if !valid_slug(slug) {
        return Err("invalid tenant_slug (lowercase [a-z0-9_], starts with a letter)".into());
    }
    for (k, v) in params {
        if !k.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            return Err(format!("invalid param name {k:?}"));
        }
        match v.as_str() {
            Some(s) if valid_param_value(s) => {}
            Some(_) => return Err(format!("param {k:?} contains forbidden characters")),
            None => return Err(format!("param {k:?} must be a string")),
        }
    }
    let tdir = root.join("templates").join(template);
    if !tdir.is_dir() {
        return Err(format!("unknown template {template:?} (no templates/{template}/)"));
    }
    let pkg_dir = root.join("packages").join(slug);
    if pkg_dir.exists() && !force {
        return Err(format!(
            "package {slug:?} already exists — pass force to overwrite the template-rendered files (local corrections in them will be lost)"
        ));
    }
    // two phases: render + validate EVERYTHING in memory, then write
    let mut rels = Vec::new();
    template_files(&tdir, &tdir, &mut rels);
    if rels.is_empty() {
        return Err(format!("template {template:?} is empty"));
    }
    let mut rendered: Vec<(PathBuf, String)> = Vec::new();
    for rel in &rels {
        let src = fs::read_to_string(tdir.join(rel)).map_err(|e| e.to_string())?;
        let body = render_template(&src, slug, params)
            .map_err(|e| format!("{}: {e}", rel.display()))?;
        let name = rel.to_string_lossy();
        if name.ends_with(".vjs") {
            vjs::parse(&body).map_err(|e| format!("{}: {e}", rel.display()))?;
        } else if name.ends_with(".json") {
            serde_json::from_str::<Value>(&body)
                .map_err(|e| format!("{}: invalid JSON: {e}", rel.display()))?;
        }
        rendered.push((rel.clone(), body));
    }
    let mut created = Vec::new();
    for (rel, body) in &rendered {
        let target = pkg_dir.join(rel);
        if let Some(dir) = target.parent() {
            fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        fs::write(&target, body).map_err(|e| e.to_string())?;
        created.push(format!("packages/{slug}/{}", rel.display()));
    }
    let (_, _, _) = reload(registry, root);
    let started: Vec<String> = scan_all(root)
        .into_iter()
        .map(|s| s.name)
        .filter(|n| n.starts_with(&format!("flow:{slug}:")) || n.starts_with(&format!("connector:{slug}:")))
        .collect();
    // the provisioner's next step is writing these — hand it the exact list
    let store = secrets::default_store();
    let mut secret_refs = Vec::new();
    for (rel, body) in &rendered {
        if rel.to_string_lossy().ends_with(".vjs") {
            if let Ok(prog) = vjs::parse(body) {
                for (_, r) in prog.secret_refs {
                    if !secret_refs.iter().any(|e: &Value| e["ref"] == r.as_str()) {
                        let status = match store.get(&r) {
                            Ok(_) => "ok",
                            Err(_) => "missing",
                        };
                        secret_refs.push(json!({"ref": r, "status": status}));
                    }
                }
            }
        }
    }
    Ok(json!({
        "ok": true, "tenant": slug, "template": template,
        "created": created, "started": started, "secret_refs": secret_refs,
    }))
}

/// Why a manifest's driver runs no connector: a driver a service declares
/// answers a flow's invoke from `services/` (ADR-0032).
fn unknown_driver(driver: &str) -> String {
    if connectors::answer::DRIVERS.contains(&driver) {
        format!("driver {driver:?} answers a flow's invoke: declare it in services/, and invoke the service")
    } else {
        format!("unknown driver {driver:?}")
    }
}

/// One synchronous test of a connector instance: evaluate its manifest with
/// the REAL secrets (a missing one fails here, in words), then run the
/// driver's probe — reach the remote side, touch nothing.
fn probe_connector(root: &Path, file: &str) -> Value {
    let verdict = (|| -> Result<String, String> {
        let path = guard_path(root, file).ok_or("path not allowed")?;
        let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let prog = vjs::parse(&src)?;
        let driver_name = prog.driver.clone().ok_or("not a connector manifest (no `driver`)")?;
        let driver = connectors::driver_for(&driver_name)
            .ok_or_else(|| unknown_driver(&driver_name))?;
        let mut engine = vjs::Engine::live(root.to_path_buf(), pkg_of_path(&path));
        let cfg_ctx = vjs::run(&prog, &Value::Object(serde_json::Map::new()), &mut engine)
            .map_err(|e| connectors::humanize(&e))?;
        let mut config = serde_json::Map::new();
        for (k, v) in cfg_ctx.vars {
            if k != "event"
                && k.chars().all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
                && k.chars().any(|c| c.is_ascii_uppercase())
            {
                config.insert(k, v);
            }
        }
        let stem = path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        // the unit's own name and bus: a probe reads what its unit keeps
        // there, kafka-in its commits, and writes nothing
        let pkg = pkg_of_path(&path);
        let name = if pkg == "default" { format!("connector:{stem}") } else { format!("connector:{pkg}:{stem}") };
        let ctx = connectors::Ctx {
            name,
            nats_url: env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into()),
            stream: String::new(),
            subj_root: env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into()),
            config: connectors::Config(config),
            running: Arc::new(AtomicBool::new(true)),
            host: connectors::host(),
        };
        driver.probe(&ctx)
    })();
    match verdict {
        Ok(detail) => json!({"ok": true, "detail": detail}),
        Err(detail) => json!({"ok": false, "detail": detail}),
    }
}

/// Connector manifest paths (root connectors/ + packages/<pkg>/connectors/).
fn connector_manifest_paths(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut scan = |dir: PathBuf| {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                let named = p.file_name().map(|f| f.to_string_lossy().to_string()).unwrap_or_default();
                if p.extension().map(|x| x == "vjs").unwrap_or(false) && !named.starts_with('_') {
                    out.push(p);
                }
            }
        }
    };
    scan(root.join("connectors"));
    if let Ok(pkgs) = fs::read_dir(root.join("packages")) {
        for p in pkgs.flatten() {
            scan(p.path().join("connectors"));
        }
    }
    out
}

/// The program the `sap_*` tools speak to: the SAP bridge of
/// `connectors/sap-rfc`, which reads each request as one of its operations.
const SAP_BRIDGE: &str = "vejas-sap-rfc";

/// Whether a connector's CMD starts the SAP bridge: its first word names the
/// program.
fn starts_sap_bridge(cmd: &str) -> bool {
    cmd.split_whitespace().next().and_then(|program| Path::new(program).file_name()).is_some_and(|name| name == SAP_BRIDGE)
}

/// The REQUEST_SUBJECT of the one connector the `sap_*` tools reach: an
/// `exec-rpc` connector the runtime runs whose CMD starts the SAP bridge.
/// The tools send their caller's text, so they reach no other program.
/// Read from the manifests' literals, with no secret resolved. With none, or
/// with several, the call is refused, with why.
fn sap_subject(root: &Path) -> Result<String, String> {
    let mut enabled: HashMap<PathBuf, bool> = HashMap::new();
    let mut found = Vec::new();
    for path in connector_manifest_paths(root) {
        // connectors/ of the root or of a package, which runs when enabled
        let unit_root = path.parent().and_then(Path::parent).unwrap_or(root).to_path_buf();
        if unit_root != root && !*enabled.entry(unit_root.clone()).or_insert_with(|| package_enabled(&unit_root)) {
            continue;
        }
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).and_then(|e| e.value.as_str().map(str::to_string));
        if prog.driver.as_deref() != Some("exec-rpc") || !literal("CMD").is_some_and(|cmd| starts_sap_bridge(&cmd)) {
            continue;
        }
        found.push((from_root(root, &path.display().to_string()), literal("REQUEST_SUBJECT")));
    }
    match found.as_slice() {
        [] => Err(format!(
            "no connector runs the SAP bridge: the sap_* tools reach only an exec-rpc connector \
             whose CMD starts {SAP_BRIDGE}, with its REQUEST_SUBJECT (see \
             docs/examples/sap_rpc.vjs.example)"
        )),
        [(_, Some(subject))] => Ok(subject.clone()),
        [(file, None)] => Err(format!("{file} runs the SAP bridge with no REQUEST_SUBJECT given as a text")),
        several => Err(format!(
            "{} connectors run the SAP bridge, {}: the sap_* tools reach one, and would not know \
             which system they reach. Keep one",
            several.len(),
            several.iter().map(|(file, _)| file.as_str()).collect::<Vec<_>>().join(" and ")
        )),
    }
}

/// Drive the interactive SAP connector over the bus: send one JSON op to the
/// REQUEST_SUBJECT of the connector that runs the SAP bridge (`sap_subject`)
/// via NATS request/reply, return its reply. This is how the sap_* MCP tools
/// reach the live SAP without holding any state here.
fn sap_rpc_request(root: &Path, op: &Value) -> Result<Value, String> {
    let subject = sap_subject(root)?;
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let nc = bus::connect(&url)?;
    let payload = serde_json::to_vec(op).map_err(|e| e.to_string())?;
    let msg = nc
        .request(&subject, payload, Duration::from_secs(30))
        .map_err(|e| format!("SAP connector did not answer on {subject}: {e}"))?;
    serde_json::from_slice::<Value>(&msg.data).map_err(|e| e.to_string())
}

// ───────────────────────── dead-letter queue (ADR-0015) ─────────────────────────
/// Is there a dead-letter stream yet? Asked without making one.
fn dlq_exists() -> bool {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    bus::connect(&url)
        .and_then(|nc| nc.jetstream().stream_state_if_any(connectors::DLQ_STREAM))
        .is_ok_and(|state| state.is_some())
}

fn dlq_js() -> Result<bus::JetStream, String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url)?.jetstream();
    connectors::ensure_dlq_stream(&js);
    Ok(js)
}

/// The trace record's stream, read on the runtime's shared connection: an
/// operator's or an agent's question, a few requests. Writing it has a
/// connection of its own (record.rs).
fn record_js() -> Result<bus::JetStream, String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    Ok(bus::connect(&url)?.jetstream())
}

/// What the record says when it has nothing to say.
fn record_absent(e: &str) -> bool {
    e.contains("stream not found")
}

/// One trace from the record (ADR-0034): every hop kept, in the order they
/// started. A 404 says why a trace can be missing.
fn trace_view(root: &Path, id: &str) -> Result<Value, (u16, String)> {
    let Some(key) = record::trace_key(id) else {
        return Err((400, "a trace id is 32 hexadecimal digits".into()));
    };
    let js = record_js().map_err(|e| (503, e))?;
    match record::read(&js, &key) {
        Ok(hops) if hops.is_empty() => Err((
            404,
            format!("no hop of trace {key} is in the record: sampled out, past the retention limits, or never seen by this cell"),
        )),
        Ok(mut hops) => {
            let mut sources = Sources::new(Some(js));
            for hop in &mut hops {
                join_code(root, hop, &mut sources);
            }
            Ok(json!({"trace_id": key, "hops": hops}))
        }
        Err(e) if record_absent(&e) => Err((
            404,
            "the trace record holds nothing: VEJAS_TRACES is off, or no hop has ended yet".into(),
        )),
        Err(e) => Err((500, e)),
    }
}

/// A file read for a trace view: the version it hashes to, and its lines.
struct Source {
    version: String,
    lines: Arc<Vec<String>>,
}

impl Source {
    fn of(src: &str) -> Source {
        Source {
            version: versions::hash_content(src),
            lines: Arc::new(src.lines().map(|l| l.trim().chars().take(200).collect()).collect()),
        }
    }
}

/// One trace view's reads: each file once, whatever version a hop names, and
/// the version store's overlays the same way.
struct Sources {
    js: Option<bus::JetStream>,
    store: Option<Option<bus::Kv>>,
    files: HashMap<String, Option<Source>>,
    overlays: HashMap<String, Option<Source>>,
    /// Bytes of code given so far.
    given: usize,
}

/// What one trace view reads and gives out, at most. Anyone who can publish
/// on the bus can write a record: these keep one from making a view slow or
/// huge.
const JOIN_FILES_MAX: usize = 64;
const JOIN_FILE_BYTES_MAX: u64 = 1 << 20;
const JOIN_CODE_MAX: usize = 1 << 20;
const JOIN_STEPS_MAX: usize = vjs::STEPS_HEAD + vjs::STEPS_TAIL + 1;

impl Sources {
    fn new(js: Option<bus::JetStream>) -> Sources {
        Sources { js, store: None, files: HashMap::new(), overlays: HashMap::new(), given: 0 }
    }

    /// The lines of `file` if it still hashes to `version`.
    fn file(&mut self, root: &Path, file: &str, version: &str) -> Option<Arc<Vec<String>>> {
        if !self.files.contains_key(file) {
            if self.files.len() >= JOIN_FILES_MAX {
                return None;
            }
            let read = || -> Option<Source> {
                let path = guard_path(root, file)?;
                if fs::metadata(&path).ok()?.len() > JOIN_FILE_BYTES_MAX {
                    return None;
                }
                Some(Source::of(&fs::read_to_string(&path).ok()?))
            };
            self.files.insert(file.to_string(), read());
        }
        let source = self.files.get(file)?.as_ref()?;
        (source.version == version).then(|| source.lines.clone())
    }

    /// The lines of the version promoted over a flow's file in a cluster
    /// (ADR-0024), if the version store still holds it as `version`. It is
    /// under the file's key (`versions::key_for`); until 2026-12 this read the
    /// flow's name, a key no promote wrote, and found none.
    fn overlay(&mut self, file: &str, version: &str) -> Option<Arc<Vec<String>>> {
        if !self.overlays.contains_key(file) {
            if self.overlays.len() >= JOIN_FILES_MAX {
                return None;
            }
            let js = &self.js;
            let store = self.store.get_or_insert_with(|| js.as_ref().and_then(versions::open_store));
            let source = store
                .as_ref()
                .and_then(|store| versions::get_version(store, file))
                .and_then(|overlay| overlay["source"].as_str().map(Source::of));
            self.overlays.insert(file.to_string(), source);
        }
        let source = self.overlays.get(file)?.as_ref()?;
        (source.version == version).then(|| source.lines.clone())
    }
}

/// A service's file, from its name as steps give it.
fn service_file(service: &str) -> Option<String> {
    match service.split_once(':')? {
        ("default", svc) => Some(format!("services/{svc}.vjs")),
        (pkg, svc) => Some(format!("packages/{pkg}/services/{svc}.vjs")),
    }
}

/// Give each step of a hop the line of code it ran (ADR-0034, point 8): the
/// flow's from the file the record names, or from the version promoted over
/// it, when one of them is the version that ran (`vejas.flow.version`); a
/// service's from its file, when it is the version the record's `services`
/// gives. A step whose code is in neither keeps its line number only. The
/// record itself holds no code: any it carries is taken out first.
fn join_code(root: &Path, hop: &mut Value, sources: &mut Sources) {
    let Some(steps) = hop.get_mut("steps").and_then(Value::as_array_mut) else {
        return;
    };
    for step in steps.iter_mut() {
        if let Some(step) = step.as_object_mut() {
            step.remove("code");
        }
    }
    let attrs = &hop["attributes"];
    let flow = match (attrs["code.file.path"].as_str(), attrs["vejas.flow.version"].as_str()) {
        (Some(file), Some(version)) => sources.file(root, file, version).or_else(|| {
            // promoted in a cluster: the file is still the version it forked from
            let promoted = attrs["vejas.flow.baseline"].is_string();
            promoted.then(|| sources.overlay(file, version)).flatten()
        }),
        _ => None,
    };
    let services: HashMap<String, String> = hop["services"]
        .as_object()
        .map(|services| {
            let named = services.iter().filter_map(|(name, version)| Some((name.clone(), version.as_str()?.to_string())));
            named.take(vjs::SERVICES_MAX).collect()
        })
        .unwrap_or_default();
    let mut of_service: HashMap<String, Option<Arc<Vec<String>>>> = HashMap::new();
    // A public page (ADR-0041) is given no line of a file it may not read, and
    // each line it is given goes through the record's masks (ADR-0017).
    let flow_file = attrs["code.file.path"].as_str().map(str::to_string);
    let mut withheld: HashMap<String, bool> = HashMap::new();
    let scrub = public::on().then(record::shown);
    let Some(steps) = hop.get_mut("steps").and_then(Value::as_array_mut) else {
        return;
    };
    for step in steps.iter_mut().take(JOIN_STEPS_MAX) {
        let Some(step) = step.as_object_mut() else { continue };
        let Some(line) = step.get("line").and_then(Value::as_u64) else { continue };
        let lines = match step.get("service").and_then(Value::as_str) {
            None => flow.clone(),
            Some(service) => match of_service.get(service) {
                Some(lines) => lines.clone(),
                None => {
                    let lines = services
                        .get(service)
                        .and_then(|version| sources.file(root, &service_file(service)?, version));
                    of_service.insert(service.to_string(), lines.clone());
                    lines
                }
            },
        };
        let Some(code) = lines.as_ref().and_then(|l| l.get((line as usize).checked_sub(1)?)) else { continue };
        let code = match &scrub {
            None => code.clone(),
            Some(scrub) => {
                let file = match step.get("service").and_then(Value::as_str) {
                    None => flow_file.clone(),
                    Some(service) => service_file(service),
                };
                let Some(file) = file else { continue };
                let rel = public::relative(root, &file);
                let readable = public::file_allowed(root, &rel)
                    && !*withheld.entry(rel.clone()).or_insert_with(|| holds_a_credential(root, &rel));
                if !readable {
                    continue;
                }
                scrub.text(&code, false)
            }
        };
        if sources.given + code.len() > JOIN_CODE_MAX {
            return;
        }
        sources.given += code.len();
        step.insert("code".into(), Value::String(code));
    }
}

/// The latest traces whose recorded hops mention `text`, newest first.
fn trace_search(text: &str, limit: usize) -> Result<Value, (u16, String)> {
    if text.trim().is_empty() {
        return Err((400, "nothing to search for".into()));
    }
    let js = record_js().map_err(|e| (503, e))?;
    // a public runtime reads the newest hops only: strangers share it
    let window = if public::on() { public::SEARCH_WINDOW } else { record::SEARCH_WINDOW };
    let (traces, searched) = match record::search(&js, text, limit.clamp(1, 100), window) {
        Ok(found) => found,
        Err(e) if record_absent(&e) => (Vec::new(), 0),
        Err(e) => return Err((500, e)),
    };
    Ok(json!({"search": text.trim(), "searched_hops": searched, "traces": traces}))
}

/// List dead letters, newest first (each carries its stream `seq` for replay/purge).
fn dlq_list(limit: usize) -> Result<Vec<Value>, String> {
    let js = dlq_js()?;
    let state = js.stream_state(connectors::DLQ_STREAM)?;
    let (first, last) = (state.first_seq, state.last_seq);
    let mut out = Vec::new();
    if last == 0 || state.messages == 0 {
        return Ok(out);
    }
    let mut seq = last;
    loop {
        if let Ok(m) = js.get_message(connectors::DLQ_STREAM, seq) {
            if let Ok(mut env) = serde_json::from_slice::<Value>(&m.data) {
                if let Some(o) = env.as_object_mut() {
                    o.insert("seq".into(), json!(m.sequence));
                }
                out.push(env);
            }
        }
        if seq <= first || out.len() >= limit {
            break;
        }
        seq -= 1;
    }
    Ok(out)
}

/// Record a replay or a purge: one summary per call, best-effort like the
/// live-promote path. A purge in particular leaves no other trace.
fn dlq_audit(
    js: &bus::JetStream,
    kind: &str,
    actor: &str,
    seq: Option<u64>,
    unit: Option<&str>,
    count: u64,
) {
    let record = json!({
        "ts": now_secs(), "actor": actor, "kind": kind,
        "unit": unit, "seq": seq, "count": count,
    });
    if let Err(e) = connectors::to_audit(js, unit.unwrap_or("dlq"), &record) {
        eprintln!("[vejas] {kind}: audit not written: {e}");
    }
}

/// Dead letters in the order their events came on the bus, the order a replay
/// sends them back in: a flow that takes its messages one by one then runs
/// them as they first came, whatever order they died in. By the message that
/// died (`original_seq`, the first one's when a replay died again); the
/// letters that name none (an emit's, or one written before) come after, in
/// the order they died. `letters` is newest first, as `dlq_list` reads them.
fn in_bus_order(mut letters: Vec<Value>) -> Vec<Value> {
    letters.reverse();
    letters.sort_by_key(|l| l["original_seq"].as_u64().unwrap_or(u64::MAX));
    letters
}

/// Replay dead letters: re-publish each to its ORIGINAL subject (where the
/// corrected flow reprocesses it), then remove it from the DLQ. Publish-before-
/// delete, so a failed re-inject keeps the dead letter. By `seq`, by `unit`, or
/// all (both None), in the order their events came ([`in_bus_order`]). A
/// replay goes to the unit whose letter it is, and to no
/// other consumer of the subject (ADR-0015 Amendment C): a letter whose unit
/// is no longer declared stays, as nothing would take its replay.
fn dlq_replay(root: &Path, registry: &Registry, seq: Option<u64>, unit: Option<&str>, actor: &str) -> Result<Value, String> {
    let js = dlq_js()?;
    struct Letter {
        seq: u64,
        subject: String,
        payload: Vec<u8>,
        // The trace the letter died in (ADR-0034): the replay continues it.
        died_in: Option<trace::Context>,
        // The message that died: the replay names it, the same event.
        original: Option<u64>,
        // The unit it died in: the replay is for it alone.
        unit: String,
        // The durable it read the message with; none in a letter written before.
        consumer: Option<String>,
        // An emit a stream refused: its replay is for every reader of the subject.
        emit: bool,
        // The payload was cut to fit the letter: it can be read, not replayed.
        cut: bool,
        // The key, headers, time and id the message came with (ADR-0042).
        carried: vejas_connector::Envelope,
    }
    let mut targets: Vec<Letter> = Vec::new();
    let take = |env: &Value| Letter {
        seq: env["seq"].as_u64().unwrap_or(0),
        subject: env["original_subject"].as_str().unwrap_or("").to_string(),
        payload: env["payload"].as_str().unwrap_or("").as_bytes().to_vec(),
        died_in: env["traceparent"].as_str().and_then(|tp| trace::Context::parse(tp, None)),
        original: env["original_seq"].as_u64(),
        unit: env["unit"].as_str().unwrap_or("").to_string(),
        consumer: env["consumer"].as_str().map(str::to_string),
        emit: env["emit"].as_bool().unwrap_or(false),
        cut: env["cut"].as_bool().unwrap_or(false),
        carried: vejas_connector::Envelope::from_kept(&env["carried"]),
    };
    if let Some(s) = seq {
        let m = js.get_message(connectors::DLQ_STREAM, s)?;
        let mut env: Value = serde_json::from_slice(&m.data).map_err(|e| e.to_string())?;
        if let Some(o) = env.as_object_mut() {
            o.insert("seq".into(), json!(m.sequence));
        }
        targets.push(take(&env));
    } else {
        for env in in_bus_order(dlq_list(100_000)?) {
            if unit.map(|u| env["unit"].as_str() == Some(u)).unwrap_or(true) {
                targets.push(take(&env));
            }
        }
    }
    let (mut n, mut errs) = (0u64, Vec::new());
    // the units declared now: a removed one stays in the registry, stopped
    let units: HashSet<String> = scan_all(root).into_iter().map(|spec| spec.name).collect();
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    // the filters of the consumer each unit's server made last, read once
    let mut last_made: HashMap<String, Result<Vec<String>, String>> = HashMap::new();
    for letter in targets {
        let Letter { seq: s, subject: subj, payload, died_in, original, unit: of_unit, consumer, emit, cut, mut carried } = letter;
        if subj.is_empty() || s == 0 {
            errs.push(format!("seq {s}: the letter names no subject. Discard it."));
            continue;
        }
        if cut && payload.is_empty() {
            // a message the bus refused for good at a source: the broker
            // kept it, in the dead-letter exchange of its queue if it has one
            errs.push(format!(
                "seq {s}: the letter holds no payload: the bus refused the message for good where it came in, and its source left it with its broker. Discard the letter."
            ));
            continue;
        }
        if cut {
            let kept = match original {
                Some(n) => format!(" The message that died stays in the stream as sequence {n} until its retention removes it."),
                None => String::new(),
            };
            errs.push(format!(
                "seq {s}: the letter holds only the start of a payload too large to keep whole, so a replay would send another event.{kept} Discard the letter."
            ));
            continue;
        }
        // An emit a stream refused is for every reader of its subject: no unit
        // or consumer of its own to check.
        if !emit && !units.contains(&of_unit) {
            errs.push(if of_unit.is_empty() {
                format!("seq {s}: the letter names no unit. Discard it, or publish its payload by hand.")
            } else {
                format!("seq {s}: no unit {of_unit} to take it. Restore the unit, or discard the letter.")
            });
            continue;
        }
        // A fix that moved the unit to another subject would leave the replay to
        // no one: the other consumers of this one ack it unread.
        if let Some(consumer) = consumer.filter(|_| !emit) {
            // A detect unit under a lease reads its holding's consumer: a
            // letter of a holding before names one that a later holder
            // deleted, or one that a holder that lost its lease left for the
            // next to read. The consumer that reads now takes the replay:
            // this runtime's own when it runs the unit, under its lease or
            // unleased, else the unit's durable, else the unit's consumer
            // the server made last.
            let durable = of_unit.replace([':', '.'], "_");
            let reading = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&of_unit).and_then(|unit| unit.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).consumer.clone());
            let filters = match reading {
                Some(reading) => js.consumer_filters(&stream, &reading),
                None => match (consumer == durable).then(|| js.consumer_filters(&stream, &durable)) {
                    Some(Ok(filters)) => Ok(filters),
                    _ => last_made
                        .entry(of_unit.clone())
                        .or_insert_with(|| {
                            let now = js.consumers(&stream).map(|all| unit_consumers(&all, &of_unit, &durable))?;
                            match now.first() {
                                Some(last) => js.consumer_filters(&stream, &last.name),
                                None => js.consumer_filters(&stream, &consumer),
                            }
                        })
                        .clone(),
                },
            };
            match filters {
                Ok(f) if f.is_empty() || f.iter().any(|p| connectors::subject_matches(p, &subj)) => {}
                Ok(_) => {
                    errs.push(format!("seq {s}: {of_unit} no longer reads {subj}. Discard the letter, or publish its payload where it reads now."));
                    continue;
                }
                Err(e) => {
                    errs.push(format!("seq {s}: {of_unit} has no consumer to take it ({e}). Start the unit, then replay."));
                    continue;
                }
            }
        }
        let hop = trace::Hop::begin(died_in);
        let start_nanos = metrics::now_nanos();
        // The message goes back as it came, its key, headers and time with it
        // (ADR-0042, point 5). A refused emit keeps its id: it was never
        // stored. A message that died does not: the stream stored it under
        // that id, and would drop its replay as a duplicate within the window.
        if !emit {
            carried.id = None;
        }
        let published = if emit {
            js.publish_with(&subj, &payload, &hop.context(), &carried)
        } else {
            js.publish_replay_with(&subj, &payload, &hop.context(), &of_unit, original, &carried)
        };
        if metrics::wants(hop.sampled, published.is_err()) {
            let span = metrics::Span::hop(&hop, metrics::Kind::Producer, "dlq:replay", start_nanos)
                .messaging("send", &subj)
                .attr("vejas.dlq.seq", s);
            record::end(
                match &published {
                    Ok(_) => span,
                    Err(e) => span.failed(e.clone()),
                },
                record::Extras::new().emits(vec![subj.clone()]).input(&payload).envelope(Some(carried.clone())),
            );
        }
        match published {
            Ok(_) => {
                let _ = js.delete_message(connectors::DLQ_STREAM, s);
                n += 1;
            }
            Err(e) => errs.push(format!("seq {s}: {e}")),
        }
    }
    dlq_audit(&js, "dlq-replay", actor, seq, unit, n);
    Ok(json!({"replayed": n, "errors": errs}))
}

/// Discard dead letters without replaying — by `seq`, by `unit`, or all.
fn dlq_purge(seq: Option<u64>, unit: Option<&str>, actor: &str) -> Result<Value, String> {
    let js = dlq_js()?;
    if seq.is_none() && unit.is_none() {
        let purged = js.purge_stream(connectors::DLQ_STREAM)?;
        dlq_audit(&js, "dlq-purge", actor, None, None, purged);
        return Ok(json!({"purged": purged}));
    }
    let mut n = 0u64;
    if let Some(s) = seq {
        js.delete_message(connectors::DLQ_STREAM, s)?;
        n = 1;
    } else if let Some(u) = unit {
        for env in dlq_list(100_000)? {
            if env["unit"].as_str() == Some(u) {
                if let Some(s) = env["seq"].as_u64() {
                    if js.delete_message(connectors::DLQ_STREAM, s).is_ok() {
                        n += 1;
                    }
                }
            }
        }
    }
    dlq_audit(&js, "dlq-purge", actor, seq, unit, n);
    Ok(json!({"purged": n}))
}

// ───────────────────────── http ─────────────────────────

// ───────────────────────── MCP server ─────────────────────────
//
// The runtime IS the MCP server: JSON-RPC 2.0 over POST /mcp. The whole
// platform is drivable by any agent — inspect, edit, generate, run — and a
// flow/service that declares `tool "..."` is exposed as a first-class MCP tool
// (call it, it runs on the arguments and returns its emits). New tools are
// added by writing new flows; the MCP surface grows with the platform.

/// Curate a golden test from a real processed event (candidate 4.4): take the
/// event a flow actually handled (from the trace ring), re-run the flow on it to
/// capture what it ACTUALLY emitted — that is the contract, "real traffic becomes
/// the test" — and write a golden case under tests/vjs/. The generated name is
/// prefixed `curated_` so it never collides with the hand-written NN_ cases.
fn golden_from_event(root: &Path, flow_unit: &str, seq: u64) -> Result<Value, String> {
    // the stored input for this flow+seq (the ring keeps the full event as replay
    // fuel; /events strips it, but we read TRACES directly here)
    let event = {
        let map = TRACES.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(flow_unit)
            .and_then(|ring| ring.iter().find(|e| e["seq"].as_u64() == Some(seq)))
            .and_then(|e| e.get("event").cloned())
            .filter(|v| !v.is_null())
            .ok_or("no stored event for that flow/seq (ring rotated, or a non-JSON event)")?
    };
    // map the unit back to its flow file (repo-relative)
    let file = vjs_files(root)
        .into_iter()
        .map(|(p, _)| p)
        .find(|p| flow_proc_name(p) == flow_unit)
        .ok_or("flow not found for that unit")?;
    let rel = file
        .strip_prefix(root)
        .unwrap_or(&file)
        .to_string_lossy()
        .to_string();
    // the case goes into the repository: a credential of the event does not,
    // and the run it records reads the event as every shadow run does
    let prog = vjs::parse(&fs::read_to_string(&file).map_err(|e| e.to_string())?)?;
    let (event, hidden) = shadow_input(&event, &record::shown(), &vjs::event_reads(&prog));
    // re-run to capture the real emits (deterministic — the flow is pure),
    // with their options; the ring keeps no envelope, so the run is given an
    // empty one, as the case's run will be
    let expect_emits = run_flow_on_input(root, &rel, &event, None)?;
    let stem = file
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let case = json!({ "flow": rel, "input": event, "expect_emits": expect_emits });
    let dir = root.join("tests").join("vjs");
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let name = format!("curated_{stem}_{seq}.json");
    fs::write(
        dir.join(&name),
        serde_json::to_string_pretty(&case).unwrap_or_default(),
    )
    .map_err(|e| e.to_string())?;
    Ok(with_hidden(json!({"ok": true, "case": name, "flow": rel, "expect_emits": expect_emits.len()}), hidden))
}

/// A flow run on an input, as a shown run lists its emits: subject, payload,
/// and the options of those that set some (ADR-0042, point 5). A flow that
/// reads `envelope` is given `envelope` (`{key, headers, time, id,
/// subject}`), else an empty one, never the input's field of that name.
fn run_flow_on_input(root: &Path, file: &str, input: &Value, envelope: Option<&Value>) -> Result<Vec<Value>, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let prog = vjs::parse(&src)?;
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg_of_path(&path));
    let ctx = vjs::run_with(&prog, input, envelope_given(&prog, envelope, true), &mut engine)?;
    Ok(ctx.shown_emits())
}

// ───────────────────────── HTTP API (flow-as-endpoint) ─────────────────────────
// A flow declares `api "VERB /path"`; the runtime routes (method, path) to it,
// runs it on the body as sent, its {path params} variables (ADR-0039), and
// returns its `respond`. Several flows (one per verb) compose a REST resource. GET /api/openapi.json describes
// the whole surface. All served under /api/…

enum Seg {
    Lit(String),
    Param(String),
}

struct ApiRoute {
    method: String,
    segs: Vec<Seg>,
    file: String,
    summary: String,
    op_id: String,
    /// Optional typed schemas (field -> type name) from API_REQUEST / API_RESPONSE.
    req_schema: Option<Value>,
    resp_schema: Option<Value>,
    /// The flow takes a body that is not JSON (it reads `unreadable`).
    takes_unreadable: bool,
    /// The headers it names in `API_HEADERS`, as written.
    headers: Vec<String>,
}

/// Parse an `api` spec ("POST /orders", "GET /orders/{id}") into (method, segs).
fn parse_api_spec(spec: &str) -> Option<(String, Vec<Seg>)> {
    let mut it = spec.split_whitespace();
    let method = it.next()?.to_ascii_uppercase();
    let path = it.next()?;
    let segs = path
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.starts_with('{') && s.ends_with('}') {
                Seg::Param(s[1..s.len() - 1].to_string())
            } else {
                Seg::Lit(s.to_string())
            }
        })
        .collect();
    Some((method, segs))
}

/// Every flow that declares `api "..."`, as routes. A flow not loaded, as
/// it reads the durable consumer of another (`durable_clashes`), serves
/// none.
fn api_routes(root: &Path) -> Vec<ApiRoute> {
    let mut out = Vec::new();
    let refused = not_loaded(root);
    for (path, _pkg) in vjs_files(root) {
        if refused.contains(&path) {
            continue;
        }
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let Some(spec) = prog.api.clone() else { continue };
        let Some((method, segs)) = parse_api_spec(&spec) else { continue };
        let stem = path.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).map(|e| e.value.clone());
        out.push(ApiRoute {
            method,
            segs,
            file: path.display().to_string(),
            summary: prog.tool.clone().unwrap_or_else(|| stem.clone()),
            op_id: stem,
            req_schema: literal("API_REQUEST"),
            resp_schema: literal("API_RESPONSE"),
            takes_unreadable: prog.reads_var("unreadable"),
            headers: api_headers_wanted(&prog),
        });
    }
    out
}

/// Turn a `{field: "type"}` literal into a JSON-Schema object. Unknown types → string.
fn json_schema_from_literal(v: &Value) -> Value {
    let map_type = |t: &str| match t.to_ascii_lowercase().as_str() {
        "number" | "float" | "double" | "decimal" => "number",
        "int" | "integer" => "integer",
        "bool" | "boolean" => "boolean",
        "array" | "list" => "array",
        "object" | "map" => "object",
        _ => "string",
    };
    match v {
        Value::Object(o) => {
            let mut props = serde_json::Map::new();
            for (k, val) in o {
                let t = match val {
                    Value::String(s) => map_type(s),
                    Value::Object(_) => "object",
                    Value::Array(_) => "array",
                    _ => "string",
                };
                props.insert(k.clone(), json!({"type": t}));
            }
            json!({"type": "object", "properties": Value::Object(props)})
        }
        // a list of such items: `[{sku: "string"}]`
        Value::Array(items) => json!({"type": "array", "items": items.first().map(json_schema_from_literal).unwrap_or_else(|| json!({}))}),
        Value::String(t) => json!({"type": map_type(t)}),
        _ => json!({"type": "object"}),
    }
}

/// Match a request (method, path under /api/) to a route; capture path params.
/// A segment is percent-decoded once the path is split, so an encoded `/`
/// stays inside its parameter: `/orders/a%20b%2Fc` gives `id` = `a b/c`.
fn match_api_route(root: &Path, method: &str, rel: &str) -> Option<(String, Vec<(String, String)>)> {
    let parts: Vec<String> = rel
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(metrics::percent_decode)
        .collect();
    for r in api_routes(root) {
        if r.method != method || r.segs.len() != parts.len() {
            continue;
        }
        let mut params = Vec::new();
        let mut ok = true;
        for (seg, part) in r.segs.iter().zip(parts.iter()) {
            match seg {
                Seg::Lit(l) => {
                    if l != part {
                        ok = false;
                        break;
                    }
                }
                Seg::Param(name) => params.push((name.clone(), part.clone())),
            }
        }
        if ok {
            return Some((r.file, params));
        }
    }
    None
}

fn method_str(m: &tiny_http::Method) -> String {
    m.as_str().to_ascii_uppercase()
}

/// The query string as `request.query`, decoded as clients encode it: `+` is
/// a space and `%XX` a byte, in names and values alike. Everything after the
/// first `?` is the query, so a value may hold a `?`. A name given twice keeps
/// its last value.
fn parse_query(url: &str) -> Value {
    let decoded = |s: &str| metrics::percent_decode(&s.replace('+', " "));
    let mut q = serde_json::Map::new();
    if let Some((_, qs)) = url.split_once('?') {
        for pair in qs.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decoded(k);
            if !k.is_empty() {
                q.insert(k, Value::String(decoded(v)));
            }
        }
    }
    Value::Object(q)
}

/// Publish an API flow's emits to the bus, carrying the request's trace. An
/// error means the bus did not confirm them all, so the caller must not take
/// the request as done: it is answered 503 and sends it again (ADR-0002).
fn publish_emits(ctx: &vjs::Ctx, carried: &trace::Context) -> Result<(), Unsent> {
    let emits = &ctx.emits;
    if emits.is_empty() {
        return Ok(());
    }
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let nc = bus::connect(&url).map_err(|e| Unsent::Unconfirmed(format!("NATS unreachable: {e}")))?;
    nc.read_streams();
    let root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    ensure_stream(&nc, &root);
    let mut batch = nc.batch_stored(&root);
    // An api flow's emits have no message, so no id (ADR-0043): their
    // options alone, when they set some.
    let mut options = ctx.options.iter().peekable();
    for (n, (subj, payload)) in emits.iter().enumerate() {
        let bytes = serde_json::to_vec(payload).unwrap_or_default();
        let held = match options.next_if(|(i, _)| *i == n) {
            Some((_, own)) => batch.publish_with(subj, bytes, carried, own),
            None => batch.publish_traced(subj, bytes, carried),
        };
        held.map_err(|e| Unsent::Refused(format!("publish {subj}: {e}, so none of this request's events left")))?;
    }
    let refused = batch.confirm_each().map_err(Unsent::Unconfirmed)?;
    let Some(first) = refused.first() else {
        return Ok(());
    };
    let said = format!("publish {}: {}", first.subject, first.error);
    // One the stream refused for now may be stored later: the request is sent
    // again. One no later try could store is the request's own error.
    match refused.iter().find(|r| r.lasting) {
        None => Err(Unsent::Unconfirmed(said)),
        Some(r) => Err(Unsent::Refused(format!(
            "publish {}: {}, which no later try changes: {} of this request's {} events went out",
            r.subject,
            r.error,
            emits.len() - refused.len(),
            emits.len()
        ))),
    }
}

/// Make the stream an api flow's emits go to, if the bus has not seen it: a
/// runtime that only answers HTTP runs no unit on the bus that would, and its
/// emits would be stored by no stream. One deleted since is made again once
/// the bus has read the streams again. A stream that cannot be made, or
/// streams that cannot be listed, are tried again at that pace, not at every
/// request.
fn ensure_stream(nc: &bus::Bus, root: &str) {
    static TRIED: Mutex<Option<Instant>> = Mutex::new(None);
    let name = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    if nc.has_stream(&name) {
        return;
    }
    {
        let mut tried = TRIED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if tried.is_some_and(|at| at.elapsed() < bus::STREAMS_SEEN_FOR) {
            return;
        }
        *tried = Some(Instant::now());
    }
    let _ = nc.jetstream().add_stream(&bus::StreamConfig::bus(&name, root));
}

/// Why an api flow's emits did not all leave.
enum Unsent {
    /// The batch refused one, a payload over the server's limit, or the stream
    /// refused one in a way no later try changes: sending the request again
    /// changes nothing.
    Refused(String),
    /// The bus did not confirm them: some may be missing, and the request can
    /// be sent again.
    Unconfirmed(String),
}

impl Unsent {
    fn error(&self) -> &str {
        match self {
            Unsent::Refused(e) | Unsent::Unconfirmed(e) => e,
        }
    }
}

/// The trace context an HTTP request carries, if any (ADR-0034).
fn request_trace(request: &tiny_http::Request) -> Option<trace::Context> {
    let header = |name: &'static str| {
        request
            .headers()
            .iter()
            .find(|h| h.field.equiv(name))
            .map(|h| h.value.as_str())
    };
    trace::Context::parse(header(trace::TRACEPARENT)?, header(trace::TRACESTATE))
}

/// Run an API flow on the request event; map its `respond` to (status, body).
/// Does the /api flow at `file` write to the bus (an `emit`, or an `invoke` of a
/// service that may emit)? Used to gate read-method routes that write (Finding A,
/// volet-2). Uses the full AST visitor `Program::writes_bus` — NOT `emit_subjects`
/// or `invokes`, which list only statically resolvable targets and so miss a
/// dynamic emit subject (A') or an `invoke` nested in a subexpression (A''); either
/// gap let a read-method flow publish to the bus unauthenticated.
fn flow_writes_bus(root: &Path, file: &str) -> bool {
    guard_path(root, file)
        .and_then(|p| fs::read_to_string(p).ok())
        .and_then(|src| vjs::parse(&src).ok())
        .map(|prog| prog.writes_bus())
        .unwrap_or(false)
}

/// What an `api` flow is given (ADR-0039): the body as it came, the path's
/// parameters, and `request`, the request they came in, whose `headers` are
/// read from the request's once the flow says which it wants
/// (`request_headers`).
struct ApiCall {
    body: Vec<u8>,
    params: serde_json::Map<String, Value>,
    headers: Vec<(String, String)>,
    request: Value,
}

/// An `api` flow's event: the body as sent, or null when there is none. A
/// body that is not JSON is refused, unless the flow reads `unreadable`.
fn api_event(body: &[u8], takes_unreadable: bool) -> Result<Value, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Null);
    }
    match serde_json::from_slice(body) {
        Ok(event) => Ok(event),
        Err(e) if takes_unreadable => Ok(unreadable_event(body, &e)),
        Err(e) => Err(format!("the request's body is not JSON: {e}")),
    }
}

/// The marks of an `api` flow's run, held while its emits wait for the
/// stream's answer (ADR-0039, point 4), and released when this drops. Once
/// the emits are stored (`emitted`), the marks are the run's to keep: a run
/// that stops before it wrote them, whatever stops it, has them written as
/// this drops, or held for their window when they cannot be, so that the
/// request sent again reads as seen and emits nothing twice.
struct HeldMarks<'a> {
    memory: &'a memory::Bucket,
    marks: &'a [(String, Duration)],
    emitted: bool,
}

impl<'a> HeldMarks<'a> {
    fn hold(memory: &'a memory::Bucket, marks: &'a [(String, Duration)]) -> Self {
        memory.hold(marks);
        HeldMarks { memory, marks, emitted: false }
    }

    /// The run's emits are stored.
    fn emitted(&mut self) {
        self.emitted = true;
    }

    /// The run wrote its marks, or could not and answers so: they are held
    /// no longer.
    fn release(mut self) {
        self.emitted = false;
    }
}

impl Drop for HeldMarks<'_> {
    fn drop(&mut self) {
        if self.emitted {
            let (memory, marks) = (self.memory, self.marks);
            let written = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| memory.write(marks)));
            if !matches!(written, Ok(Ok(()))) {
                return;
            }
        }
        self.memory.release(self.marks);
    }
}

fn run_api_flow(
    root: &Path,
    file: &str,
    call: ApiCall,
    method: &str,
    incoming: Option<trace::Context>,
) -> (u16, String) {
    // Instrument the synchronous /api path like the bus hot path (ADR-0016
    // follow-up): a run-time error is `ok:false`; a `respond 4xx/5xx` is a valid
    // business outcome, so the flow still counts as processed.
    // resolved once: each resolution canonicalizes twice
    let path = guard_path(root, file);
    let unit = path.as_deref().map(flow_proc_name).unwrap_or_else(|| file.to_string());
    // The request's trace, honoured when it carries one (ADR-0034): the flow's
    // span hangs under the caller's, and its emits carry the trace on.
    let hop = trace::Hop::begin(incoming);
    let traced = metrics::tracing() && hop.sampled;
    let t0 = Instant::now();
    let start_nanos = metrics::now_nanos();
    let mut version = String::new();
    let mut route = String::new();
    let mut invoked = Vec::new();
    let mut steps = None;
    let mut failure = None;
    // what the flow was given, for the record
    let mut input = json!({"request": call.request.clone()});
    let mut not_json = false;
    let mut refused = false;
    let result = (|| -> Result<vjs::Ctx, String> {
        let path = path.as_deref().ok_or("path not allowed")?;
        let src = fs::read_to_string(path).map_err(|e| e.to_string())?;
        version = versions::hash_content(&src);
        let prog = vjs::parse(&src)?;
        // A flow refused at load does not run (ADR-0043, point 3): its
        // supervisor says so in the topology, and its route answers 503
        // with the reason, as the bus flow takes no message.
        if let Err(e) = api_flow_refused(&prog, root, path, &version) {
            refused = true;
            return Err(format!("this flow does not start: {e}"));
        }
        route = prog
            .api
            .as_deref()
            .and_then(|spec| spec.split_whitespace().nth(1))
            .unwrap_or_default()
            .to_string();
        let mut request = call.request;
        let (headers, withheld) = request_headers(&call.headers, &api_headers_wanted(&prog));
        request["headers"] = headers;
        input["request"] = request_recorded(&request, &withheld);
        let event = api_event(&call.body, prog.reads_var("unreadable")).inspect_err(|_| not_json = true)?;
        // path parameters are variables, over the body's fields of the same name
        let mut given = call.params;
        given.insert("request".into(), request);
        let mut engine = vjs::Engine::live(root.to_path_buf(), pkg_of_path(path));
        engine.trace_under(traced.then_some(&hop));
        engine.carry(Some(hop.context()));
        engine.record_steps(record::on());
        engine.remember_in(Some(Arc::new(memory::OfApi(unit.clone()))));
        let run = vjs::run_with(&prog, &event, given, &mut engine);
        invoked = engine.take_spans();
        steps = engine.take_steps();
        failure = engine.take_failure();
        // the body goes to the record once the run is done with it, not copied
        input["event"] = event;
        run
    })();
    // The emits leave before the answer: a caller told 2xx can count on them.
    // What the run remembers is held while they do, then marked once they
    // are stored (ADR-0039, point 4). A run that remembers nothing opens no
    // memory.
    let marks: &[(String, Duration)] = result.as_ref().map(|ctx| ctx.marks.as_slice()).unwrap_or_default();
    let memory = (!marks.is_empty()).then(|| memory::of_api(&unit));
    // held until the guard drops, at the end of the answer below or as
    // whatever stops this request unwinds it: a mark held for good would read
    // as seen by every request after it, for its whole window
    let mut held = match &memory {
        Some(Ok(memory)) => Some(HeldMarks::hold(memory, marks)),
        _ => None,
    };
    #[cfg(feature = "test-faults")]
    faults::api_flow(&call.body);
    let unsent = result.as_ref().ok().and_then(|ctx| publish_emits(ctx, &hop.context()).err());
    if result.is_ok() && unsent.is_none() {
        if let Some(held) = held.as_mut() {
            held.emitted();
        }
    }
    #[cfg(feature = "test-faults")]
    faults::api_flow_emitted(&call.body);
    // A mark that is not written leaves the request answered as the run
    // says: its emits are stored, and a request sent again would emit twice.
    let remembered = match (&memory, held) {
        (Some(Ok(memory)), Some(held)) => {
            let written = if unsent.is_none() { memory.write(marks).err() } else { None };
            held.release();
            written
        }
        (Some(Err(e)), _) if unsent.is_none() => Some(e.clone()),
        _ => None,
    };
    if let Some(e) = &remembered {
        eprintln!("[vejas] {unit}: remember: {e}");
    }
    // a body that is not JSON is the caller's error: a 400, as a flow's
    // `respond 400` is, and no failure of the flow
    let failed = (result.is_err() && !not_json) || unsent.is_some();
    // A failed request counts no emit, as a failed run of the flow loop.
    let emits = match &result {
        Ok(ctx) if !failed => ctx.emits.len() as u64,
        _ => 0,
    };
    metrics::observe(&unit, !failed, emits, t0.elapsed().as_secs_f64());
    let (code, body) = match (&result, &unsent) {
        (Ok(_), Some(Unsent::Refused(e))) => (500, json!({"error": e}).to_string()),
        (Ok(_), Some(Unsent::Unconfirmed(e))) => (
            503,
            json!({"error": format!("the bus did not confirm this request's events ({e}), so some may be missing: send the request again")}).to_string(),
        ),
        (Ok(ctx), None) => match &ctx.response {
            Some((status, body)) => (vjs::http_status(status), body.to_string()),
            None => (
                200,
                json!({"ok": true, "emits": ctx.shown_emits()}).to_string(),
            ),
        },
        (Err(e), _) if not_json => (400, json!({"error": e}).to_string()),
        (Err(e), _) if refused => (503, json!({"error": e}).to_string()),
        // A service that answered nothing (ADR-0032): the caller may try again.
        (Err(e), _) => match &failure {
            Some(f) if f.timed_out => (504, json!({"error": e}).to_string()),
            // the flow's memory, which is the runtime's: the bus did not answer
            Some(f) if f.service.is_empty() => (503, json!({"error": e}).to_string()),
            Some(_) => (502, json!({"error": e}).to_string()),
            None => (500, json!({"error": e}).to_string()),
        },
    };
    if traced || (metrics::tracing() && failed) {
        for span in invoked {
            metrics::span(invoke_span(&unit, span));
        }
    }
    // a mark that was not written is in the record, sampled or not
    if metrics::wants(hop.sampled, failed || remembered.is_some()) {
        let subjects: Vec<String> = match &result {
            Ok(ctx) => ctx.emits.iter().map(|(s, _)| s.clone()).collect(),
            Err(_) => Vec::new(),
        };
        // what its emits carried: options, no id, since a request is no
        // message of the stream (ADR-0043)
        let options = match &result {
            Ok(ctx) if !ctx.options.is_empty() => {
                Some(record::EmitOptions {
                    ids: None,
                    hashes: Vec::new(),
                    duplicates: Vec::new(),
                    count: ctx.emits.len(),
                    options: ctx.options.clone(),
                })
            }
            _ => None,
        };
        let mut span = metrics::Span::hop(&hop, metrics::Kind::Server, &unit, start_nanos)
            .attr("http.request.method", method)
            .attr("http.response.status_code", code as i64)
            .attr("vejas.emits", emits);
        if !route.is_empty() {
            span = span.attr("http.route", route);
        }
        if !version.is_empty() {
            span = span.attr("vejas.flow.version", metrics::Attr::Computed(version.into()));
        }
        if let Some(path) = &path {
            span = span.attr("code.file.path", metrics::Attr::Computed(relative_to(root, path).into()));
        }
        match &remembered {
            Some(e) => span = span.attr("vejas.remember.error", e.clone()),
            None if !failed && !marks.is_empty() => span = span.attr("vejas.remembered", marks.len() as i64),
            None => {}
        }
        if let Some(e) = result.err().filter(|_| !not_json).or(unsent.map(|u| u.error().to_string())) {
            span = span.failed(e);
        }
        record::end(
            span,
            record::Extras::new().emits(subjects).input_value(&input).answer(Some(&body)).steps(steps).options(options),
        );
    }
    (code, body)
}

/// The OpenAPI 3.0 document for every `api` flow. Info configurable via env.
fn openapi_json(root: &Path) -> Value {
    let mut paths = serde_json::Map::new();
    for r in api_routes(root) {
        let path_str = format!(
            "/{}",
            r.segs
                .iter()
                .map(|s| match s {
                    Seg::Lit(l) => l.clone(),
                    Seg::Param(p) => format!("{{{p}}}"),
                })
                .collect::<Vec<_>>()
                .join("/")
        );
        let mut params: Vec<Value> = r
            .segs
            .iter()
            .filter_map(|s| match s {
                Seg::Param(p) => Some(json!({
                    "name": p, "in": "path", "required": true, "schema": {"type": "string"}
                })),
                _ => None,
            })
            .collect();
        // the headers the flow names, the ones it is given: once each, and
        // none any spelling of which reads as a credential
        let mut given: Vec<String> = Vec::new();
        for name in &r.headers {
            let lower = name.to_ascii_lowercase();
            if !given.contains(&lower) && !r.headers.iter().any(|w| w.eq_ignore_ascii_case(name) && header_carries_credential(w)) {
                given.push(lower);
            }
        }
        params.extend(given.into_iter().map(|name| {
            json!({"name": name, "in": "header", "required": false, "schema": {"type": "string"}})
        }));
        // Tag operations by their resource (the first literal path segment).
        let tag = r
            .segs
            .iter()
            .find_map(|s| match s {
                Seg::Lit(l) => Some(l.clone()),
                _ => None,
            })
            .unwrap_or_else(|| "default".into());
        let ok_schema = r
            .resp_schema
            .as_ref()
            .map(json_schema_from_literal)
            .unwrap_or_else(|| json!({"type": "object"}));
        let mut op = json!({
            "summary": r.summary,
            "operationId": r.op_id,
            "tags": [tag],
            "responses": {
                "200": {"description": "OK", "content": {"application/json": {"schema": ok_schema}}},
                "500": {"description": "Flow error"}
            },
        });
        if !params.is_empty() {
            op["parameters"] = Value::Array(params);
        }
        // a body that is not JSON, whatever the method, unless the flow
        // reads `unreadable`
        if !r.takes_unreadable {
            op["responses"]["400"] = json!({"description": "The body is not JSON"});
        }
        if matches!(r.method.as_str(), "POST" | "PUT" | "PATCH") {
            // the body as sent (ADR-0039): any JSON, none at all, and any
            // bytes for a flow that reads `unreadable`
            let req_schema = r.req_schema.as_ref().map(json_schema_from_literal).unwrap_or_else(|| json!({}));
            let mut content = json!({"application/json": {"schema": req_schema}});
            if r.takes_unreadable {
                content["*/*"] = json!({"schema": {"type": "string", "format": "binary"}});
            }
            op["requestBody"] = json!({"required": false, "content": content});
        }
        let entry = paths.entry(path_str).or_insert_with(|| json!({}));
        entry[r.method.to_ascii_lowercase()] = op;
    }
    json!({
        "openapi": "3.0.3",
        "info": {
            "title": env::var("VEJAS_API_TITLE").unwrap_or_else(|_| "Vejas API".into()),
            "version": env::var("VEJAS_API_VERSION").unwrap_or_else(|_| "1.0.0".into()),
            "description": env::var("VEJAS_API_DESCRIPTION").unwrap_or_default(),
        },
        "servers": [{"url": "/api"}],
        "paths": paths,
    })
}

/// The tools that flows and services declare (`tool "..."`), as (name, file,
/// description), and the names refused, with why (ADR-0045 point 7). A tool
/// lives in a file the runtime runs: under flows/ or services/, of the root
/// or of an enabled package, with a name that does not start with `_`, of a
/// flow that is loaded (`not_loaded`). Its
/// name comes from its file, `flow_<file>` or `flow_<package>_<file>`. It is
/// what clients take, `[A-Za-z0-9_-]` and 64 characters at most, and unique
/// even to a client that ignores case: a name two files give is no tool.
fn flow_tools(root: &Path) -> (Vec<(String, String, String)>, BTreeMap<String, String>) {
    let mut enabled: HashMap<PathBuf, bool> = HashMap::new();
    let mut refused = BTreeMap::new();
    // by the name as a client that ignores case reads it
    let mut by_name: BTreeMap<String, Vec<(String, String, String)>> = BTreeMap::new();
    // a flow not loaded, as it reads the durable consumer of another, serves no tool
    let not_run = not_loaded(root);
    for (path, pkg) in vjs_files(root) {
        if path.file_name().is_some_and(|f| f.to_string_lossy().starts_with('_')) || not_run.contains(&path) {
            continue;
        }
        // flows/ or services/, of the root or of packages/<pkg>/
        let unit_root = path.parent().and_then(Path::parent).unwrap_or(root).to_path_buf();
        if unit_root != root && !*enabled.entry(unit_root.clone()).or_insert_with(|| package_enabled(&unit_root)) {
            continue;
        }
        let Ok(src) = fs::read_to_string(&path) else { continue };
        let Ok(prog) = vjs::parse(&src) else { continue };
        let Some(desc) = prog.tool else { continue };
        let stem = path.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
        let name = if pkg == "default" {
            format!("flow_{stem}")
        } else {
            format!("flow_{pkg}_{stem}")
        };
        let file = path.display().to_string();
        if let Some(why) = tool_name_refusal(root, &name, &file) {
            refused.insert(name, why);
            continue;
        }
        by_name.entry(name.to_ascii_lowercase()).or_default().push((name, file, desc));
    }
    let mut tools = Vec::new();
    for (_, mut given) in by_name {
        if given.len() == 1 {
            tools.push(given.remove(0));
        } else {
            let why = tool_collision(root, &given);
            for (name, _, _) in given {
                refused.insert(name, why.clone());
            }
        }
    }
    (tools, refused)
}

/// A file named from the root, for a refusal.
fn from_root(root: &Path, file: &str) -> String {
    Path::new(file).strip_prefix(root).map_or_else(|_| file.to_string(), |p| p.display().to_string())
}

/// Why `name`, the tool `file` declares, is refused for what it holds: a
/// client may refuse a name outside `[A-Za-z0-9_-]{1,64}`, and with it the
/// whole server. Outside ASCII, no two names that look alike can both pass.
fn tool_name_refusal(root: &Path, name: &str, file: &str) -> Option<String> {
    let file = from_root(root, file);
    if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        return Some(format!(
            "refused: the tool name {name:?}, of {file:?}, holds a character outside A-Z, a-z, 0-9, \
             _ and -, and a client may refuse such a name and the whole server with it: rename \
             the file (ADR-0045)"
        ));
    }
    (name.len() > 64).then(|| {
        format!(
            "refused: the tool name {name}, of {file}, takes {} characters, and a client takes 64 \
             at most: rename the file (ADR-0045)",
            name.len()
        )
    })
}

/// The tools flows and services declare and the runtime serves, as (name,
/// file, description).
fn tool_flows(root: &Path) -> Vec<(String, String, String)> {
    flow_tools(root).0
}

/// Why a tool name more than one file gives, as (name, file, description),
/// is refused, naming the files from the root. Names that differ only in
/// case are one name to a client that ignores it.
fn tool_collision(root: &Path, given: &[(String, String, String)]) -> String {
    let mut files: Vec<String> = given.iter().map(|(_, file, _)| from_root(root, file)).collect();
    files.sort_unstable();
    let mut names: Vec<&str> = given.iter().map(|(name, _, _)| name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    let named = match names.as_slice() {
        [name] => format!("the tool {name} is"),
        _ => format!("the tools {}, one name to a client that ignores case, are", names.join(" and ")),
    };
    format!(
        "refused: {named} declared by {}: a tool's name is unique, so none of them is served \
         until all but one are renamed (ADR-0045)",
        files.join(" and ")
    )
}

/// The file of the flow tool `name`, None when no file the runtime runs
/// declares it. A name refused is refused here too, with why.
fn flow_tool_file(root: &Path, name: &str) -> Result<Option<String>, String> {
    let (tools, refused) = flow_tools(root);
    if let Some(why) = refused.get(name) {
        return Err(why.clone());
    }
    Ok(tools.into_iter().find(|(n, _, _)| n == name).map(|(_, file, _)| file))
}

/// The tools `/mcp` lists. In governed mode the list is the agent's door: the
/// built-in tools `AGENT_DOOR` serves, and the tools flows declare (ADR-0045
/// point 7).
fn mcp_tools(root: &Path, governed: bool) -> Value {
    let mut tools: Vec<Value> = builtin_tools(agent_available())
        .into_iter()
        .filter(|t| !governed || t["name"].as_str().and_then(agent_door) == Some(AgentDoor::Serves))
        .collect();
    // flow-as-tool: dynamic tools declared by `tool "..."` in a flow/service
    for (name, _file, desc) in tool_flows(root) {
        tools.push(json!({
            "name": name,
            "description": desc,
            "inputSchema": {"type": "object", "description": "the input event for this flow"},
        }));
    }
    Value::Array(tools)
}

/// The tools the runtime itself serves over MCP. `with_agent` adds those that
/// generate by prompt, which need an agent CLI. Governed mode serves them as
/// `AGENT_DOOR` says.
fn builtin_tools(with_agent: bool) -> Vec<Value> {
    let obj = |props: Value, req: Vec<&str>| {
        json!({"type": "object", "properties": props, "required": req})
    };
    let mut tools = vec![
        json!({"name": "vejas_topology", "description": "List running flows, connectors and detect units with their status. A flow that holds its message while a system is down has its `hold`: the service, since when, the last error, the probes, the next one, the messages behind (ADR-0040). A detect unit has the consumer it reads, which a unit with state names after its holding of its lease; its status says `standby` while another instance holds that lease (ADR-0020). A unit that a reload or a restart starts says `waiting`, with since when, until the run it replaces has ended: it takes nothing meanwhile.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_graph", "description": "The pipeline graph: sources, flows, composed services, destinations, connectors.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_surface", "description": "The business surface of every flow: mappings, transcoding tables, constants.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_language", "description": "The VejasScript reference: grammar, builtins, and the rules for flow files and connector manifests. Read this before writing any .vjs.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_vpl_check", "description": "Check a detect unit (a VPL program in detects/ or in a package's detects/, run by the embedded Varpulis engine — ADR-0031): the engine's own verdict, the same refusal a running unit would give. Reads a .vpl file of 1 MiB at most in those directories, and no other file. Returns {ok, warnings}, the engine's warnings as it writes them, or {ok:false, error}.", "inputSchema": obj(json!({"file": {"type": "string", "description": "path of the .vpl file, as detects/<name>.vpl or packages/<pkg>/detects/<name>.vpl"}}), vec!["file"])}),
        json!({"name": "vejas_read", "description": "Read a script file (.vjs) or fixture (.json).", "inputSchema": obj(json!({"path": {"type": "string"}}), vec!["path"])}),
        json!({"name": "vejas_write_flow", "description": "Create or overwrite a .vjs script (parse-validated, hot-reloaded, 1 MiB at most) or a .json fixture. path under flows/, connectors/, or packages/<pkg>/flows|services|fixtures.", "inputSchema": obj(json!({"path": {"type": "string"}, "content": {"type": "string"}}), vec!["path", "content"])}),
        json!({"name": "vejas_set_literal", "description": "Rewrite one literal of the business surface in place (constant, or a table/mapping entry via key).", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": "string", "description": "entry key, or '-' for a whole constant"}, "value": {}}), vec!["file", "name", "value"])}),
        json!({"name": "vejas_rollback_literal", "description": "Roll a business-surface literal back to the value it held before its most recent promote (from the VEJAS_AUDIT trail). Rollback is itself an audited promote to the recorded previous value — forward-only, hot-reloaded, previewable first with vejas_replay_literal. Returns {restored, was, rolled_back_promote_ts}.", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": "string", "description": "entry key, or '-' for a whole constant"}}), vec!["file", "name"])}),
        json!({"name": "vejas_time_travel", "description": "Time-travel (ADR-0021): replay a window of REAL persisted traffic through a whole CANDIDATE version of a flow and diff its emissions against the current effective version, joined by stream sequence. Read-only, the bus untouched, a candidate's emits never reach a real subject. Use to preview an arbitrary rewrite (not just one literal) before promoting it. Returns {events, changed, not_recorded, results:[{seq, before, after, changed, hidden?}]}: `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded, named in that run's `not_recorded`. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps: once they took them, the call runs no more events, and `stopped` says how many it left. The results show 64 MiB of JSON at most: a result past it keeps its seq and whether it changed, and `cut` says why. The candidate takes at most 1 MiB. `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs: any other is refused.", "inputSchema": obj(json!({"file": {"type": "string"}, "candidate": {"type": "string", "description": "the whole candidate VejasScript source"}, "n": {"type": "integer", "description": "how many recent events to replay (default 20)"}}), vec!["file", "candidate"])}),
        json!({"name": "vejas_canary_start", "description": "Start a canary (ADR-0021): shadow-follow a flow's LIVE traffic and diff a candidate version against the current effective version as events arrive, accumulating a diff. Read-only (shadow — no real emit). Refuses if a canary is already running for the flow. At most VEJAS_CANARIES canaries run at once, 2 by default: past that a start is refused with the reason, and nothing waits; a stopped canary gives its place back once its current run ends. Auto-stops if the live version changes under it (reason in status). Each run has the budget any run has (vejas_language), and the canary keeps its last 500 results. The canaries keep 64 MiB of results' JSON at most between them: when room is needed, a stopped canary's results go first, oldest first, then a running one's. The candidate takes at most 1 MiB. `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs: any other is refused.", "inputSchema": obj(json!({"file": {"type": "string"}, "candidate": {"type": "string", "description": "the whole candidate VejasScript source"}}), vec!["file", "candidate"])}),
        json!({"name": "vejas_canary_status", "description": "Read a canary's accumulating diff: {running, events, changed, not_recorded, dropped, stop_reason, results:[{seq, before, after, changed, hidden?}]}. `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded. `dropped` counts its results let go to keep the canaries' results within 64 MiB. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_canary_stop", "description": "Stop a running canary for a flow (its shadow consumer exits; the last diff stays readable).", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_propose", "description": "Submit a governed change PROPOSAL for a human to approve in the panel (ADR-0024) — you can propose but never approve. kind='set_literal' (payload {file, name, key, value}) or kind='version' (payload {file, candidate: whole source}). `file` is a flow's file, flows/<name>.vjs or packages/<pkg>/flows/<name>.vjs, or outside a cluster a service's file, services/<name>.vjs or packages/<pkg>/services/<name>.vjs: any other is refused, and so is a file that declares a driver, or a version whose candidate declares one. The proposal is kept under the file's path from the root, as the runtime names it (flows//x.vjs is kept as flows/x.vjs). A version's candidate must parse. A proposal takes at most 512 KiB of JSON, its candidate and its evidence included, and at most VEJAS_PROPOSALS_PENDING_MAX proposals (20 by default) wait at once: past either, or when the queue's bucket is full, it is refused with the reason. The proposal carries the change a person reads before approving it: a line diff of what approving writes against the source the flow runs (its version when one runs, otherwise its file), every line, a credential masked at its own value; approving writes where that source comes from. A change past 500 lines or 64 KiB is refused, so propose it in smaller parts. A proposal never changes a value the panel masks, a credential, nor which of two definitions of one runs: it is refused, and a person changes one in the secret store or in the repository. Attach `evidence` you gathered (vejas_time_travel results, vejas_canary stats) — the panel shows it below the change, marked as yours, and flags 'no evidence' loudly. The proposal is pinned to the current baseline and auto-expires if a deploy/promote moves it, or once it waited half the age the queue keeps a record (3.5 days by default). Returns the stored proposal (id, status:pending, change, created_at).", "inputSchema": obj(json!({"kind": {"type": "string"}, "payload": {"type": "object"}, "evidence": {"type": "object"}}), vec!["kind", "payload"])}),
        json!({"name": "vejas_proposals", "description": "List the proposal queue with status (pending/approving/approved/failed/rejected/expired) and evidence; an expired or failed one says why in `reason`. Read-only. Approve/reject are human panel actions, not tools.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_replay_literal", "description": "Shadow-replay a proposed literal change against REAL persisted traffic: hydrate the flow's recent events from JetStream (read-only, the bus untouched — falls back to the in-memory trace ring when the stream is empty or the flow has no bus source), rerun them against the current AND the patched script, and return the before/after emit diff (with `source`: jetstream|trace-ring). `not_recorded` counts the events left out of the comparison because a run called a system whose answer is not recorded. The replayed events are masked as the record masks them, flags and nulls kept: `hidden` names a field the code reads that the run did not see, and a rule on it may go another way live. Each run has the budget any run has (vejas_language), and the runs of one call share 10000000 steps: once they took them, the call runs no more events, and `stopped` says how many it left. The results show 64 MiB of JSON at most: a result past it keeps its ts, its subject and whether it changed, and `cut` says why. Nothing is written — promote with vejas_set_literal.", "inputSchema": obj(json!({"file": {"type": "string"}, "name": {"type": "string"}, "key": {"type": "string", "description": "entry key, or '-' for a whole constant"}, "value": {}, "n": {"type": "integer", "description": "how many recent events to replay (default 20)"}}), vec!["file", "name", "value"])}),
        json!({"name": "vejas_preview", "description": "Run a flow on its fixture and return the emitted messages plus the final pipeline.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_run_flow", "description": "Run any flow on a supplied input event and return its emits with their options (does not touch the bus). A flow that reads `envelope` is given the optional envelope ({key, headers, time, id, subject}), else an empty one.", "inputSchema": obj(json!({"file": {"type": "string"}, "input": {"type": "object"}, "envelope": {"type": "object"}}), vec!["file", "input"])}),
        json!({"name": "vejas_events", "description": "The most recent events processed by the flows — subject, ok/error, emitted subjects, payload preview — newest first. Optional filter: flow (e.g. \"flow:stripe_alerts\").", "inputSchema": obj(json!({"flow": {"type": "string"}}), vec![])}),
        json!({"name": "vejas_reload", "description": "Rescan flows and packages; start new, stop removed, restart changed. It waits on no run: a unit restarted starts once the run it replaces has ended, and says `waiting` until then. Refused in governed mode, where a human decides when code starts: a change an approval applies reloads on its own.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_drivers", "description": "List the available connector drivers (name, kind, description) for writing connector manifests.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_secrets", "description": "The secret references declared by flows and connectors, who uses each, and whether it RESOLVES against the store — references and statuses only, never values.", "inputSchema": obj(json!({}), vec![])}),
        json!({"name": "vejas_set_secret", "description": "Write one secret value into the store (rotation included) and restart the units that reference it. WRITE-ONLY: no surface ever returns the value.", "inputSchema": obj(json!({"ref": {"type": "string", "description": "the secret(\"path/key\") reference"}, "value": {"type": "string"}}), vec!["ref", "value"])}),
        json!({"name": "vejas_test_connector", "description": "Synchronously test one connector instance: evaluate its manifest with the real secrets and reach the remote side with the driver's probe, which can act there (an http-out probe POSTs its TEST_BODY, an exec probe runs its CMD). Returns {ok, detail} in plain words. Refused in governed mode: a human tests a connector from the panel, with the approval token.", "inputSchema": obj(json!({"file": {"type": "string"}}), vec!["file"])}),
        json!({"name": "vejas_provision", "description": "Instantiate a tenant package from a template (templates/<name>/, ${param} substitution, every file parse-checked, hot-started). Returns created files, started units and the secret references left to write. Refuses an existing package unless force (which overwrites template-rendered files).", "inputSchema": obj(json!({"template": {"type": "string"}, "tenant_slug": {"type": "string"}, "params": {"type": "object"}, "force": {"type": "boolean"}}), vec!["template", "tenant_slug"])}),
        json!({"name": "sap_list", "description": "List SAP function modules (BAPIs/RFCs) on the live system whose name matches a pattern (SAP wildcards, e.g. \"BAPI_USER*\"). Needs one exec-rpc connector whose CMD starts the SAP bridge, vejas-sap-rfc: with none, or with several, the sap_* tools are refused.", "inputSchema": obj(json!({"pattern": {"type": "string"}}), vec![])}),
        json!({"name": "sap_describe", "description": "Describe a SAP function module's interface: every parameter's name, direction (import/export/changing/tables), type and length. Read this before sap_call.", "inputSchema": obj(json!({"func": {"type": "string"}}), vec!["func"])}),
        json!({"name": "sap_call", "description": "Call a SAP function module (BAPI/RFC) on the live system and return its outputs. `import` values may be scalars, structures (a JSON object) or tables (an array of row objects); every EXPORT/CHANGING scalar & structure and every TABLES parameter comes back auto-marshalled from metadata. `max_rows` caps table output. E.g. func=\"RFC_READ_TABLE\", import={\"QUERY_TABLE\":\"T000\"}. Refused in governed mode: a function can change the system, and no human approved the call.", "inputSchema": obj(json!({"func": {"type": "string"}, "import": {"type": "object"}, "max_rows": {"type": "integer"}}), vec!["func"])}),
        json!({"name": "sap_send_idoc", "description": "Send an IDoc INTO SAP via transactional RFC (exactly-once). `control` is the EDI_DC40 control record (e.g. {TABNAM:\"EDI_DC40\", IDOCTYP:\"MATMAS05\", MESTYP:\"MATMAS\", SNDPRN, SNDPRT:\"LS\", RCVPRN, RCVPRT:\"LS\", DIRECT:\"2\"}); `data` is the array of EDI_DD40 segments ({SEGNAM, SDATA}). Pass a stable `tid` (24 chars) derived from an idempotency key for dedup across retries; omit for a fresh one. Returns the transaction id. Refused in governed mode: no human approved the send.", "inputSchema": obj(json!({"control": {"type": "object"}, "data": {"type": "array"}, "tid": {"type": "string"}}), vec!["control", "data"])}),
        json!({"name": "vejas_trace", "description": "What happened to one business event, end to end, from the trace record (ADR-0034). With `trace_id` (32 hex digits, as /events, vejas_events and every dead letter give it): every hop the event went through, in the order they started: unit, subject, delivery attempt, flow version, the subjects it emitted, the payload it received (credential-named keys masked, vault values taken out), the statements each flow ran with their line of code, a sink's downstream answer, the error and whether it was dead-lettered. With `search` instead (an order number, a customer id, any text): the latest traces whose payloads, subjects, units or errors mention it, newest first; read one of them by its trace_id. Answer from the record, not from a guess.", "inputSchema": obj(json!({"trace_id": {"type": "string"}, "search": {"type": "string"}, "limit": {"type": "integer"}}), vec![])}),
        json!({"name": "vejas_dlq", "description": "List dead letters — poison messages parked in the DLQ (ADR-0015) instead of dropped: unit, original subject, attempts, last error, payload, each with a `seq` for replay/purge. Newest first, at most 200; a payload past 16 KB is cut there.", "inputSchema": obj(json!({"limit": {"type": "integer"}}), vec![])}),
        json!({"name": "vejas_dlq_replay", "description": "Replay dead letters — re-inject each to its ORIGINAL subject, for the unit it died in alone (no other consumer of the subject runs it), so the (now corrected) flow reprocesses it, then remove it from the DLQ. The letter of an alert a stream refused (`emit`) goes to its subject for every reader. A letter that no unit would take (its unit removed, or reading another subject now) stays, and `errors` says why, as does one whose payload was cut to fit (`cut`). Target one by `seq`, a whole `unit`, or all (omit both); several go back in the order their events came on the bus. Do this AFTER fixing the cause (vejas_set_literal, previewed with vejas_replay_literal). Refused in governed mode: a human replays them in the panel, after approving the fix.", "inputSchema": obj(json!({"seq": {"type": "integer"}, "unit": {"type": "string"}}), vec![])}),
        json!({"name": "vejas_dlq_purge", "description": "Discard dead letters without replaying — by `seq`, by `unit`, or all (omit both). Refused in governed mode: a human discards them in the panel.", "inputSchema": obj(json!({"seq": {"type": "integer"}, "unit": {"type": "string"}}), vec![])}),
    ];
    // generation-by-prompt shells out to the agent CLI: only advertised where
    // one exists (the stock container has none — external agents write .vjs)
    if with_agent {
        tools.push(json!({"name": "vejas_new_flow", "description": "Ask the agent to write a new VejasScript flow from a natural-language request; it lands running.", "inputSchema": obj(json!({"prompt": {"type": "string"}}), vec!["prompt"])}));
        tools.push(json!({"name": "vejas_new_connector", "description": "Ask the agent to write a new connector manifest from a natural-language request (picks a driver, writes config, uses secret() for credentials); it lands running.", "inputSchema": obj(json!({"prompt": {"type": "string"}}), vec!["prompt"])}));
    }
    tools
}

/// The file of the flow whose tool `name` is, None for a built-in tool; or
/// why the door refuses the call before any tool runs (ADR-0045 point 7).
fn mcp_tool_door(root: &Path, name: &str) -> Result<Option<String>, String> {
    // A name the list does not know is a flow's tool, by the name tools/list
    // shows, and none when two files give it or clients may not take it.
    let flow_file = if agent_door(name).is_none() { flow_tool_file(root, name)? } else { None };
    // Governed mode serves what its list says, and a tool it does not know only
    // when a flow declares it (ADR-0024): the arms of `mcp_call` gate their
    // own writes too, and this stops the tools that act before any of them runs.
    if require_approval() {
        if let Some(why) = governed_refusal(name, flow_file.is_some()) {
            return Err(why);
        }
    }
    Ok(flow_file)
}

/// Call the tool `name`, past its door (`mcp_tool_door`): `flow_file` is the
/// flow whose tool it is, None for a built-in tool.
fn mcp_call(root: &Path, registry: &Registry, name: &str, args: &Value, flow_file: Option<String>) -> Result<Value, String> {
    let text = |v: String| Ok(json!({"content": [{"type": "text", "text": v}]}));
    match name {
        "vejas_topology" => text(as_shown(topology_json(registry)).to_string()),
        "vejas_graph" => text(graph_json(root).to_string()),
        "vejas_surface" => text(surface_json(root).to_string()),
        "vejas_read" => {
            let p = args["path"].as_str().ok_or("path required")?;
            let path = guard_path(root, p).ok_or("path not allowed")?;
            text(fs::read_to_string(&path).map_err(|e| e.to_string())?)
        }
        "vejas_language" => text(LANGUAGE_VJS.to_string()),
        "vejas_vpl_check" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let src = read_detect(root, file)?;
            match check_detect(&src) {
                Ok(warnings) => text(json!({"ok": true, "file": file, "warnings": warnings}).to_string()),
                Err(e) => text(json!({"ok": false, "file": file, "error": e}).to_string()),
            }
        }
        "vejas_events" => text(events_json(args["flow"].as_str())),
        "vejas_write_flow" => {
            approval_gate()?;
            cluster_write_guard()?;
            let p = args["path"].as_str().ok_or("path required")?;
            let content = args["content"].as_str().ok_or("content required")?;
            let path = guard_path(root, p).ok_or("path not allowed")?;
            // validate before writing: .vjs must parse, .json (fixtures) must be JSON
            if p.ends_with(".vjs") {
                code_within("the content", content)?;
                vjs::parse(content)?;
            } else if p.ends_with(".json") {
                serde_json::from_str::<Value>(content)
                    .map_err(|e| format!("fixture must be valid JSON: {e}"))?;
            } else {
                return Err("only .vjs or .json files".into());
            }
            fs::write(&path, content).map_err(|e| e.to_string())?;
            let (_, started, stopped) = reload(registry, root);
            text(json!({"ok": true, "started": started, "stopped": stopped}).to_string())
        }
        "vejas_set_literal" => {
            approval_gate()?;
            let file = args["file"].as_str().ok_or("file required")?;
            let lname = args["name"].as_str().ok_or("name required")?;
            let key = args["key"].as_str().unwrap_or("-");
            // In a cluster a promote is a version (fans out), not a local write.
            if cluster::clustered() {
                return text(promote_version(root, file, lname, key, &args["value"], "mcp")?.to_string());
            }
            let path = guard_path(root, file).ok_or("path not allowed")?;
            let src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
            let before = vjs::get_literal(&src, lname, key).unwrap_or(Value::Null);
            let new_src = vjs::set_literal(&src, lname, key, &args["value"])?;
            code_within("the patched flow", &new_src)?;
            fs::write(&path, new_src).map_err(|e| e.to_string())?;
            record_promote(root, file, lname, key, &before, &args["value"], "mcp");
            let _ = reload(registry, root);
            text(json!({"ok": true}).to_string())
        }
        "vejas_rollback_literal" => {
            approval_gate()?;
            cluster_write_guard()?;
            let file = args["file"].as_str().ok_or("file required")?;
            let lname = args["name"].as_str().ok_or("name required")?;
            let key = args["key"].as_str().unwrap_or("-");
            let out = rollback_literal(root, file, lname, key, "rollback:mcp")?;
            let _ = reload(registry, root);
            text(out.to_string())
        }
        "vejas_replay_literal" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let lname = args["name"].as_str().ok_or("name required")?;
            let key = args["key"].as_str().unwrap_or("-");
            let n = args["n"].as_u64().unwrap_or(20) as usize;
            text(replay_literal(root, file, lname, key, &args["value"], n)?)
        }
        "vejas_time_travel" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let candidate = args["candidate"].as_str().ok_or("candidate required")?;
            let n = args["n"].as_u64().unwrap_or(20) as usize;
            text(time_travel(root, file, candidate, n)?)
        }
        "vejas_canary_start" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let candidate = args["candidate"].as_str().ok_or("candidate required")?;
            text(as_shown(canary_start(root, file, candidate)?).to_string())
        }
        "vejas_canary_status" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(canary_read(root, file)?)
        }
        "vejas_canary_stop" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(as_shown(canary_stop(root, file)?).to_string())
        }
        "vejas_propose" => {
            let kind = args["kind"].as_str().ok_or("kind required")?;
            let payload = args["payload"].clone();
            let evidence = args.get("evidence").cloned().unwrap_or(Value::Null);
            text(submit_proposal(root, kind, payload, "mcp", evidence)?.to_string())
        }
        "vejas_proposals" => text(json!({"proposals": proposals_shown(reconcile_and_list(root)?)}).to_string()),
        "vejas_preview" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(preview_json(root, file)?)
        }
        "vejas_run_flow" => {
            let file = args["file"].as_str().ok_or("file required")?;
            let emits = run_flow_on_input(root, file, &args["input"], args.get("envelope"))?;
            text(json!({"emits": emits}).to_string())
        }
        "vejas_new_flow" => {
            approval_gate()?;
            cluster_write_guard()?;
            let prompt = args["prompt"].as_str().ok_or("prompt required")?;
            let res = generate_flow(root, prompt)?;
            let _ = reload(registry, root);
            text(res)
        }
        "vejas_new_connector" => {
            approval_gate()?;
            cluster_write_guard()?;
            let prompt = args["prompt"].as_str().ok_or("prompt required")?;
            let res = generate_connector(root, prompt)?;
            let _ = reload(registry, root);
            text(res)
        }
        "vejas_reload" => {
            let (total, started, stopped) = reload(registry, root);
            text(json!({"total": total, "started": started, "stopped": stopped}).to_string())
        }
        "vejas_drivers" => {
            let list: Vec<Value> = connectors::catalog()
                .into_iter()
                .map(|(n, k, a)| json!({"driver": n, "kind": k, "about": a}))
                .collect();
            text(Value::Array(list).to_string())
        }
        "vejas_secrets" => text(secrets_json(root)),
        "vejas_set_secret" => {
            approval_gate()?;
            // A shared Vault backend is cluster-safe; a local FileStore is not
            // (one instance's file only). Vault stays allowed, local refuses.
            if cluster::clustered() && secrets::default_store().kind() != "vault" {
                return Err("clustered: a local-file secret store would be written on \
                    one instance only — use a shared Vault backend, see ADR-0020"
                    .into());
            }
            let r = args["ref"].as_str().ok_or("ref required")?;
            let v = args["value"].as_str().ok_or("value required")?;
            if v.is_empty() {
                return Err("empty value".into());
            }
            text(set_secret(registry, root, r, v)?.to_string())
        }
        "vejas_test_connector" => {
            let file = args["file"].as_str().ok_or("file required")?;
            text(as_shown(probe_connector(root, file)).to_string())
        }
        "vejas_provision" => {
            approval_gate()?;
            cluster_write_guard()?;
            let template = args["template"].as_str().ok_or("template required")?;
            let slug = args["tenant_slug"].as_str().ok_or("tenant_slug required")?;
            let params = args["params"].as_object().cloned().unwrap_or_default();
            let force = args["force"].as_bool().unwrap_or(false);
            text(provision(registry, root, template, slug, &params, force)?.to_string())
        }
        "sap_list" => {
            let pattern = args.get("pattern").and_then(|v| v.as_str()).unwrap_or("*");
            text(sap_rpc_request(root, &json!({"op": "list", "pattern": pattern}))?.to_string())
        }
        "sap_describe" => {
            let func = args["func"].as_str().ok_or("func required")?;
            text(sap_rpc_request(root, &json!({"op": "describe", "func": func}))?.to_string())
        }
        "sap_call" => {
            let func = args["func"].as_str().ok_or("func required")?;
            let mut op = json!({"op": "call", "func": func});
            if let Some(imp) = args.get("import") {
                op["import"] = imp.clone();
            }
            if let Some(mr) = args.get("max_rows") {
                op["max_rows"] = mr.clone();
            }
            text(sap_rpc_request(root, &op)?.to_string())
        }
        "sap_send_idoc" => {
            let mut op = json!({"op": "send_idoc"});
            op["control"] = args.get("control").cloned().unwrap_or(json!({}));
            op["data"] = args.get("data").cloned().unwrap_or(json!([]));
            if let Some(t) = args.get("tid") {
                op["tid"] = t.clone();
            }
            text(sap_rpc_request(root, &op)?.to_string())
        }
        "vejas_dlq" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(100).min(200) as usize;
            text(as_shown(json!({"dead_letters": dlq_list(limit)?})).to_string())
        }
        "vejas_trace" => {
            let found = match (args["trace_id"].as_str(), args["search"].as_str()) {
                (Some(id), _) => trace_view(root, id),
                (None, Some(search)) => {
                    trace_search(search, args["limit"].as_u64().unwrap_or(20) as usize)
                }
                (None, None) => Err((400, "give a trace_id, or a search".into())),
            };
            text(found.map_err(|(_, e)| e)?.to_string())
        }
        "vejas_dlq_replay" => {
            dlq_agent_gate()?;
            let seq = args.get("seq").and_then(|v| v.as_u64());
            let unit = args.get("unit").and_then(|v| v.as_str());
            text(dlq_replay(root, registry, seq, unit, "mcp")?.to_string())
        }
        "vejas_dlq_purge" => {
            dlq_agent_gate()?;
            let seq = args.get("seq").and_then(|v| v.as_u64());
            let unit = args.get("unit").and_then(|v| v.as_str());
            text(dlq_purge(seq, unit, "mcp")?.to_string())
        }
        other => {
            // flow-as-tool: run the declaring flow on the arguments
            if let Some(file) = flow_file {
                let emits = run_flow_on_input(root, &file, args, None)?;
                text(json!({"emits": emits}).to_string())
            } else {
                Err(format!("unknown tool {other:?}"))
            }
        }
    }
}

/// Answer one JSON-RPC call, and say what became of it for the agent's
/// trace: served, refused by the door, or served and stopped by a bound.
fn mcp_dispatch(root: &Path, registry: &Registry, req: &Value) -> (Option<Value>, AgentOutcome) {
    let id = req.get("id").cloned();
    let method = req["method"].as_str().unwrap_or("");
    let ok = |result: Value| {
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    };
    let err = |code: i64, msg: String| {
        Some(json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}}))
    };
    let failed = |e: String| ok(json!({"content": [{"type": "text", "text": format!("error: {e}")}], "isError": true}));
    let served = match method {
        "initialize" => ok(json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {"listChanged": true}},
            "serverInfo": {"name": "vejas", "version": env!("CARGO_PKG_VERSION")},
        })),
        "notifications/initialized" | "notifications/cancelled" => None, // notifications: no reply
        "ping" => ok(json!({})),
        "tools/list" => ok(json!({"tools": mcp_tools(root, require_approval())})),
        "tools/call" => {
            let params = &req["params"];
            let name = params["name"].as_str().unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let flow_file = match mcp_tool_door(root, name) {
                Ok(file) => file,
                Err(why) => return (failed(why), AgentOutcome::Door),
            };
            // what an earlier call left noted is not this one's
            budget::noted();
            noted_no_place();
            let reply = match mcp_call(root, registry, name, &args, flow_file) {
                Ok(result) => ok(result),
                Err(e) => failed(e),
            };
            let outcome = if noted_no_place() {
                AgentOutcome::Slots
            } else if budget::noted() {
                AgentOutcome::Budget
            } else {
                AgentOutcome::Served
            };
            return (reply, outcome);
        }
        _ => err(-32601, format!("method not found: {method}")),
    };
    (served, AgentOutcome::Served)
}

/// What a JSON-RPC call names in the agent's trace: its method, and the tool
/// a `tools/call` calls. Never its arguments.
fn mcp_named(call: &Value) -> String {
    let method = call.get("method").and_then(Value::as_str).unwrap_or("(no method)");
    match call.pointer("/params/name").and_then(Value::as_str) {
        Some(tool) if method == "tools/call" => format!("{method} {tool}"),
        _ => method.to_string(),
    }
}

fn respond(request: tiny_http::Request, code: u16, body: String, ctype: &str) {
    let header = tiny_http::Header::from_bytes(&b"Content-Type"[..], ctype.as_bytes()).unwrap();
    let _ = request.respond(
        tiny_http::Response::from_string(body)
            .with_status_code(code)
            .with_header(header),
    );
}

/// A request's body as it came, for an `api` flow. The server bounds it
/// (`http_limits`): a body past the bound, one too slow to arrive or one cut
/// short is an answer, never a body handed to the flow truncated.
fn read_raw_body(request: &mut tiny_http::Request) -> Result<Vec<u8>, (u16, String)> {
    let mut body = Vec::new();
    match request.as_reader().read_to_end(&mut body) {
        Ok(_) => Ok(body),
        Err(e) => Err(body_error(&e)),
    }
}

/// The answer to a body that could not be read.
fn body_error(e: &std::io::Error) -> (u16, String) {
    if let Some(too) = e.get_ref().and_then(|e| e.downcast_ref::<tiny_http::BodyTooLarge>()) {
        return (413, json!({"error": too.to_string()}).to_string());
    }
    match e.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            (408, json!({"error": "the request body did not arrive in time"}).to_string())
        }
        _ => (400, json!({"error": format!("the request body could not be read: {e}")}).to_string()),
    }
}

/// What one HTTP client may cost the panel and `api` server: the largest body
/// (VEJAS_HTTP_MAX_BODY_BYTES, 8 MiB), how long a read, a write, a request head
/// and a body may take (VEJAS_HTTP_TIMEOUT_SECS, 30), and the connections served
/// at once (VEJAS_HTTP_MAX_CONNECTIONS, 512). Within that timeout, a request's
/// head arrives in VEJAS_HTTP_HEAD_TIMEOUT_SECS (10) from its first byte, a
/// connection waits VEJAS_HTTP_IDLE_TIMEOUT_SECS (15) at most for a request,
/// once accepted and after each answer, and a body pauses
/// VEJAS_HTTP_BODY_PAUSE_SECS (10) at most. A value that is not a number, or is
/// 0, keeps the default; one past the cap (1 GiB, a day, 65536) is the cap. The
/// connections of one client address are bounded apart
/// (VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS, half the connections; 0: none),
/// and so are its requests in flight (`request_share`).
/// With the runtime's limit on open files, `open_files`, the connections are
/// no more than its descriptors hold (`connections_within`).
fn http_limits(get: impl Fn(&str) -> Option<String>, open_files: Option<u64>) -> tiny_http::Limits {
    let num = |k: &str, cap: u64| {
        get(k).and_then(|v| v.trim().parse::<u64>().ok()).filter(|n| *n > 0).map(|n| n.min(cap))
    };
    let mut limits = tiny_http::Limits::default();
    if let Some(n) = num("VEJAS_HTTP_MAX_BODY_BYTES", 1 << 30) {
        limits.max_body_bytes = usize::try_from(n).unwrap_or(usize::MAX);
    }
    if let Some(n) = num("VEJAS_HTTP_TIMEOUT_SECS", 86_400) {
        limits.timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_MAX_CONNECTIONS", 65_536) {
        limits.max_connections = usize::try_from(n).unwrap_or(usize::MAX);
    }
    if let Some(n) = num("VEJAS_HTTP_HEAD_TIMEOUT_SECS", 86_400) {
        limits.head_timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_IDLE_TIMEOUT_SECS", 86_400) {
        limits.idle_timeout = Some(Duration::from_secs(n));
    }
    if let Some(n) = num("VEJAS_HTTP_BODY_PAUSE_SECS", 86_400) {
        limits.body_pause_timeout = Some(Duration::from_secs(n));
    }
    if let Some(files) = open_files {
        limits.max_connections = limits.max_connections.min(connections_within(files));
    }
    // One client address holds half the connections at most, so that it never
    // holds them all; 0 sets no share. Behind a proxy every client comes from
    // the proxy's address: there, 0, and the proxy bounds its clients.
    limits.max_connections_per_address = match get("VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS")
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        Some(n) => usize::try_from(n.min(65_536)).unwrap_or(usize::MAX),
        None => (limits.max_connections / 2).max(1),
    };
    limits
}

/// The descriptors the runtime keeps for its own work out of `open_files`,
/// its limit on open files: the bus, its units, the commands they start, the
/// files they write and the connections its connectors open. A quarter of the
/// limit, and at least 256 (half of it at most). A runtime of 38 units, 30
/// flows and 8 connectors, held 9 at rest and 17 while four exec commands
/// ran: the bus is one connection (ADR-0035), and a running command holds
/// two pipes. The rest is for commands that come in bursts and for the
/// connections of `http-in` connectors, which their own `MAX_CONNECTIONS`
/// bounds apart.
fn descriptor_reserve(open_files: u64) -> u64 {
    (open_files / 4).max(256.min(open_files / 2))
}

/// The connections the HTTP server may hold at once with `open_files`
/// descriptors: two each (the socket and a second handle on it), out of what
/// `descriptor_reserve` leaves; one at least.
fn connections_within(open_files: u64) -> usize {
    let left = open_files.saturating_sub(descriptor_reserve(open_files));
    usize::try_from(left / 2).unwrap_or(usize::MAX).max(1)
}

/// The runtime's soft limit on open files, as it stands once raised at start
/// (`raise_open_files`); none where it cannot be read.
fn open_files_limit() -> Option<u64> {
    nix::sys::resource::getrlimit(nix::sys::resource::Resource::RLIMIT_NOFILE).ok().map(|(soft, _)| soft)
}

/// The requests one client address may have in flight at once, out of
/// `slots` (`VEJAS_HTTP_MAX_INFLIGHT`): a quarter of them, one at least, and
/// no more than the connections the address may hold, `per_address`. With no
/// share of connections (`VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS` 0), no
/// share of requests either: 0.
fn request_share(slots: usize, per_address: usize) -> usize {
    match per_address {
        0 => 0,
        n => (slots / 4).max(1).min(n),
    }
}

/// The headers an `api` flow is given unasked (ADR-0039): what the request
/// is and where it comes from, none of which carries a credential.
const API_HEADERS_GIVEN: [&str; 6] = ["accept", "content-type", "idempotency-key", "user-agent", "x-correlation-id", "x-request-id"];

/// The headers of a request as an `api` flow sees them (ADR-0039): those of
/// [`API_HEADERS_GIVEN`] and those its `API_HEADERS` literal names, in lower
/// case, a repeated one joined with ", ". A header whose name reads as a
/// credential is withheld even when `API_HEADERS` names it, and the trace
/// record, open to read, masks the value of each one the list names
/// (`request_recorded`). The name is read as the request and as the flow
/// write it, since camelCase tells in one only (`X-MfaCode`, `x-mfacode`).
/// A name is withheld when any of its spellings reads as one, each the
/// request sends and each the list has. The names withheld come back apart,
/// in lower case.
fn request_headers(headers: &[(String, String)], wanted: &[String]) -> (Value, Vec<String>) {
    let named = |field: &str| wanted.iter().any(|written| written.eq_ignore_ascii_case(field));
    let credentials: Vec<String> = headers
        .iter()
        .map(|(field, _)| field.as_str())
        .filter(|field| named(field))
        .chain(wanted.iter().map(String::as_str))
        .filter(|name| header_carries_credential(name))
        .map(str::to_ascii_lowercase)
        .collect();
    let mut out = serde_json::Map::new();
    let mut withheld = Vec::new();
    for (field, value) in headers {
        let name = field.to_ascii_lowercase();
        let given = API_HEADERS_GIVEN.contains(&name.as_str()) || named(field) && !credentials.contains(&name);
        if !given {
            if named(field) && !withheld.contains(&name) {
                withheld.push(name);
            }
            continue;
        }
        match out.get_mut(&name) {
            Some(Value::String(seen)) => {
                seen.push_str(", ");
                seen.push_str(value);
            }
            _ => {
                out.insert(name, Value::String(value.clone()));
            }
        }
    }
    (Value::Object(out), withheld)
}

/// The request as the record keeps it: the value of a header the flow named
/// in `API_HEADERS` masked, since no list of names tells every credential
/// apart, those of [`API_HEADERS_GIVEN`] as sent, and the names of those it
/// named and was not given in `withheld_headers`.
fn request_recorded(request: &Value, withheld: &[String]) -> Value {
    let mut recorded = request.clone();
    if let Some(headers) = recorded.get_mut("headers").and_then(Value::as_object_mut) {
        for (name, value) in headers.iter_mut() {
            if !API_HEADERS_GIVEN.contains(&name.as_str()) {
                *value = Value::String(record::MASKED.into());
            }
        }
    }
    if !withheld.is_empty() {
        recorded["withheld_headers"] = json!(withheld);
    }
    recorded
}

/// The headers a flow names in its `API_HEADERS` literal, as it writes them:
/// none when it has no such list.
fn api_headers_wanted(prog: &vjs::Program) -> Vec<String> {
    prog.surface
        .iter()
        .find(|e| e.name == "API_HEADERS")
        .and_then(|e| e.value.as_array())
        .map(|names| names.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default()
}

fn read_body(request: &mut tiny_http::Request) -> Value {
    // A body past the server's bound, or too slow, reads as no body (Null),
    // as a body that is not JSON does.
    let mut body = String::new();
    match request.as_reader().read_to_string(&mut body) {
        Ok(_) => serde_json::from_str(&body).unwrap_or(Value::Null),
        Err(_) => Value::Null,
    }
}

fn qparam<'a>(url: &'a str, key: &str) -> Option<String> {
    let q = url.split_once('?')?.1;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(v.replace("%2F", "/").replace("%2f", "/"));
            }
        }
    }
    None
}

fn handle_request(mut request: tiny_http::Request, registry: Registry, root: PathBuf) {
    #[cfg(feature = "test-faults")]
    faults::request(request.url());
    let method = request.method().clone();
    let url = request.url().to_string();
    let path_only = url.split('?').next().unwrap_or("").to_string();
    // The public mode (ADR-0041) serves the console's reads and nothing else,
    // before any credential is looked at: the same 404 for a write, `/mcp`, an
    // `api` flow, a route that is not listed and one that does not exist.
    if public::on() && !public::allows(method == tiny_http::Method::Get, &path_only) {
        return respond(request, 404, "not found".into(), "text/plain");
    }
    // `/mcp` has a door of its own (ADR-0045 point 7): in governed mode it takes
    // the agent's credential only. The agent's credential opens nothing else:
    // every other route refuses it, a read, an `api` flow and a human's route
    // included.
    if path_only == "/mcp" {
        return serve_mcp(request, &registry, &root);
    }
    if agent_token().is_some_and(|t| bearer_authorized(&request, &t)) {
        agent_trace(&format!("{method} {path_only}"), AgentOutcome::Closed);
        return respond(request, 403, AGENT_ONLY_MCP.into(), "text/plain");
    }
    // Optional write protection: when VEJAS_TOKEN is set, every MUTATING request
    // requires `Authorization: Bearer <token>`. A mutation is any non-read method
    // — POST (the whole built-in surface but /mcp, gated above), and
    // PUT/PATCH/DELETE on the /api flow surface. GET/HEAD are reads and stay
    // open (they expose no secret values by design) — with ONE exception
    // handled in the /api branch: a read-method flow that emits to the bus is
    // itself a write, and is gated there.
    // (Finding A: the earlier gate keyed on the POST verb, so `api "DELETE /x"` and
    // an emitting `api "GET /x"` slipped past — a bus write with no token.)
    let wtoken = write_token();
    if let Some(tok) = &wtoken {
        if !is_read_method(&method)
            && !bearer_authorized(&request, tok)
            && !(is_human_route(&path_only) && approval_authorized(&request))
        {
            return respond(
                request,
                401,
                "unauthorized: set Authorization: Bearer <VEJAS_TOKEN>".into(),
                "text/plain",
            );
        }
    }
    // Who to attribute a mutation to in the audit (ADR-0030) — the proxy-supplied
    // X-Vejas-Actor, else "panel". Extracted once; the immutable borrow ends here.
    let actor = header_actor(&request, "panel");
    // ── HTTP API surface: flows declared `api "VERB /path"`, served under /api/ ──
    if path_only == "/api/openapi.json" {
        return respond(request, 200, openapi_json(&root).to_string(), "application/json");
    }
    if let Some(rel) = path_only.strip_prefix("/api/") {
        let m = method_str(&method);
        return match match_api_route(&root, &m, rel) {
            Some((file, params)) => {
                // Finding A (volet-2, +A'/A''): a read-method route that writes the
                // bus — via emit OR a service invoke — is a mutation; gate it. A
                // pure read-only flow (no emit, no invoke) stays open, as does a
                // writing read once authorized.
                if let Some(tok) = &wtoken {
                    if is_read_method(&method)
                        && flow_writes_bus(&root, &file)
                        && !bearer_authorized(&request, tok)
                    {
                        return respond(
                            request,
                            401,
                            "unauthorized: this endpoint writes to the bus; set Authorization: Bearer <VEJAS_TOKEN>".into(),
                            "text/plain",
                        );
                    }
                }
                let params: serde_json::Map<String, Value> =
                    params.into_iter().map(|(k, v)| (k, Value::String(v))).collect();
                let given = json!({
                    "method": m,
                    "path": format!("/{rel}"),
                    "params": params.clone(),
                    "query": parse_query(&url),
                });
                let headers = request
                    .headers()
                    .iter()
                    .map(|h| (h.field.as_str().as_str().to_string(), h.value.as_str().to_string()))
                    .collect();
                let body = match read_raw_body(&mut request) {
                    Ok(body) => body,
                    Err((code, e)) => return respond(request, code, e, "application/json"),
                };
                let call = ApiCall { body, params, headers, request: given };
                let incoming = request_trace(&request);
                let (code, out) = run_api_flow(&root, &file, call, &m, incoming);
                respond(request, code, out, "application/json")
            }
            None => respond(
                request,
                404,
                json!({"error": "no API route", "method": m, "path": format!("/{rel}")}).to_string(),
                "application/json",
            ),
        };
    }

    // The trace record (ADR-0034, lot B): one trace by its id, or the traces a
    // search finds. Reads, open like /events and /dlq.
    if method == tiny_http::Method::Get {
        let found = if path_only == "/traces" {
            Some(match qparam(&url, "search") {
                Some(text) if public::on() && text.chars().count() > public::SEARCH_MAX_CHARS => {
                    Err((400, format!("a search is {} characters at most here", public::SEARCH_MAX_CHARS)))
                }
                Some(text) => trace_search(
                    &metrics::percent_decode(&text.replace('+', " ")),
                    qparam(&url, "limit")
                        .and_then(|l| l.parse().ok())
                        .unwrap_or(20)
                        .min(if public::on() { public::SEARCH_LIMIT_MAX } else { usize::MAX }),
                ),
                None => Err((400, "GET /traces/{trace id}, or GET /traces?search=<text>".into())),
            })
        } else {
            path_only.strip_prefix("/traces/").map(|id| {
                if public::on() && id.chars().count() > public::TRACE_ID_MAX_CHARS {
                    Err((400, "not a trace id".into()))
                } else {
                    trace_view(&root, id)
                }
            })
        };
        if let Some(found) = found {
            return match found {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err((code, e)) => respond(request, code, e, "text/plain"),
            };
        }
    }

    // Proposal approve/reject (ADR-0024): dynamic /proposals/{id}/{approve|reject},
    // gated by the DISTINCT approval credential the agent does not hold.
    if method == tiny_http::Method::Post {
        if let Some(rest) = path_only.strip_prefix("/proposals/") {
            let Some((id, action)) = rest.rsplit_once('/') else {
                return respond(request, 400, "use /proposals/{id}/approve|reject".into(), "text/plain");
            };
            let approve = match action {
                "approve" => true,
                "reject" => false,
                _ => return respond(request, 400, "action must be approve or reject".into(), "text/plain"),
            };
            match approval_token() {
                None => {
                    return respond(request, 403,
                        "approval requires VEJAS_APPROVAL_TOKEN (a credential distinct from VEJAS_TOKEN and from the agent's)".into(),
                        "text/plain");
                }
                Some(_) if !approval_authorized(&request) => {
                    return respond(request, 401, "unauthorized: X-Approval-Token required".into(), "text/plain");
                }
                Some(_) => {}
            }
            // what the person read: the SHA-256 of the change shown (ADR-0024)
            let shown = if approve { read_body(&mut request)["diff_sha256"].as_str().map(str::to_string) } else { None };
            return match decide_proposal(&registry, &root, id, approve, &actor, shown.as_deref()) {
                Ok(v) => respond(request, 200, proposal_shown(v, &record::shown()).to_string(), "application/json"),
                Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
            };
        }
    }

    // A public page reads code, and only code: a `.vjs` of a flow, a service
    // or a connector. Samples, manifests in JSON and packages stay out.
    if public::on() {
        let named = match path_only.as_str() {
            "/file" => Some(qparam(&url, "path")),
            "/shape" | "/rules" => Some(qparam(&url, "file")),
            _ => None,
        };
        if let Some(named) = named {
            if !named.is_some_and(|f| public::file_allowed(&root, &f) && !holds_a_credential(&root, &f)) {
                return respond(request, 404, "not found".into(), "text/plain");
            }
        }
    }

    match (method, path_only.as_str()) {
        // in governed mode the queue is read with a credential, an operator's
        // or a person's (ADR-0045 point 8)
        (tiny_http::Method::Get, "/proposals") if require_approval() && !queue_reader(&request) => {
            respond(request, 401, QUEUE_CLOSED.into(), "text/plain")
        }
        (tiny_http::Method::Get, "/proposals") => match reconcile_and_list(&root) {
            Ok(list) => respond(request, 200, json!({"proposals": proposals_shown(list)}).to_string(), "application/json"),
            Err(e) => respond(request, 500, e, "text/plain"),
        },
        (tiny_http::Method::Get, "/") | (tiny_http::Method::Get, "/panel") => respond(
            request,
            200,
            panel_html(),
            "text/html; charset=utf-8",
        ),
        (tiny_http::Method::Get, "/healthz") => respond(request, 200, "ok".into(), "text/plain"),
        (tiny_http::Method::Get, "/evictions") => respond(
            request,
            200,
            json!({ "evictions": versions::recent_evictions() }).to_string(),
            "application/json",
        ),
        (tiny_http::Method::Get, "/metrics") => {
            // Prometheus exposition. Gauges (unit/kind/restarts) come live from
            // the supervision registry; counters & histograms from the metrics
            // module accumulated on the flow hot path.
            let gauges: Vec<(String, String, u64)> = {
                let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                reg.values()
                    .map(|h| {
                        let kind = match h.spec.kind {
                            Kind::Connector => "connector",
                            Kind::Flow => "flow",
                            Kind::Detect => "detect",
                        };
                        let restarts = h.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).restarts;
                        (h.spec.name.clone(), kind.to_string(), restarts)
                    })
                    .collect()
            };
            respond(
                request,
                200,
                metrics::render(&gauges),
                "text/plain; version=0.0.4",
            )
        }
        (tiny_http::Method::Get, "/topology") => respond(
            request,
            200,
            shown_paths(&root, as_shown(topology_json(&registry))).to_string(),
            "application/json",
        ),
        (tiny_http::Method::Get, "/graph") => respond(
            request,
            200,
            shown_paths(&root, graph_json(&root)).to_string(),
            "application/json",
        ),
        (tiny_http::Method::Get, "/surface") => {
            let surface = surface_json(&root);
            // A public page is shown the literals masked here, by the record's
            // masks (ADR-0017), never by the browser alone (ADR-0041).
            let surface = if public::on() { shown_paths(&root, record::shown().json(&surface)) } else { surface };
            respond(request, 200, surface.to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/events") => {
            // `flow%3Aorder_sync`, as a browser encodes it, is `flow:order_sync`
            let flow = qparam(&url, "flow").map(|f| metrics::percent_decode(&f));
            let body = match flow.as_deref() {
                Some(unit) if qparam(&url, "paths").as_deref() == Some("1") => events_with_paths_json(unit),
                unit => events_json(unit),
            };
            respond(request, 200, body, "application/json")
        }
        (tiny_http::Method::Post, "/events/golden") => {
            // Curate a golden test from a real event (candidate 4.4). Writes a
            // repo file, so cluster mode refuses it (golden tests go via git).
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let flow = body["flow"].as_str().unwrap_or("");
            let seq = body["seq"].as_u64().unwrap_or(u64::MAX);
            match golden_from_event(&root, flow, seq) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        // a public runtime makes no stream to answer a read: none yet is none
        (tiny_http::Method::Get, "/dlq") if public::on() && !dlq_exists() => {
            respond(request, 200, json!({"dead_letters": []}).to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/dlq") => match dlq_list(if public::on() { public::DEAD_LETTERS_SHOWN } else { 200 }) {
            Ok(l) => respond(request, 200, as_shown(json!({"dead_letters": l})).to_string(), "application/json"),
            Err(e) => respond(request, 500, e, "text/plain"),
        },
        (tiny_http::Method::Post, "/dlq/replay") => {
            if let Err((code, e)) = dlq_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = read_body(&mut request);
            let r = dlq_replay(&root, &registry, body.get("seq").and_then(|v| v.as_u64()), body.get("unit").and_then(|v| v.as_str()), &actor);
            match r {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/hold/release") | (tiny_http::Method::Post, "/hold/probe") => {
            if let Err((code, e)) = hold_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = read_body(&mut request);
            let release = path_only == "/hold/release";
            match hold_act(&registry, body.get("flow").and_then(|v| v.as_str()), release, &actor) {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err((code, e)) => respond(request, code, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/dlq/purge") => {
            if let Err((code, e)) = dlq_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = read_body(&mut request);
            let r = dlq_purge(body.get("seq").and_then(|v| v.as_u64()), body.get("unit").and_then(|v| v.as_str()), &actor);
            match r {
                Ok(v) => respond(request, 200, v.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/drivers") => {
            let list: Vec<Value> = connectors::catalog()
                .into_iter()
                .map(|(n, k, a)| json!({"driver": n, "kind": k, "about": a}))
                .collect();
            respond(request, 200, Value::Array(list).to_string(), "application/json")
        }
        (tiny_http::Method::Get, "/secrets") => {
            respond(request, 200, secrets_json(&root), "application/json")
        }
        (tiny_http::Method::Post, "/secrets/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            // Vault (shared) is cluster-safe; a local FileStore is not.
            if cluster::clustered() && secrets::default_store().kind() != "vault" {
                return respond(
                    request,
                    409,
                    "clustered: a local-file secret store would be written on one \
                     instance only — use a shared Vault backend, see ADR-0020"
                        .into(),
                    "text/plain",
                );
            }
            let body = read_body(&mut request);
            let (Some(r), Some(v)) = (body["ref"].as_str(), body["value"].as_str()) else {
                return respond(request, 400, "need ref+value".into(), "text/plain");
            };
            if v.is_empty() {
                return respond(request, 400, "empty value".into(), "text/plain");
            }
            match set_secret(&registry, &root, r, v) {
                Ok(answer) => respond(request, 200, answer.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/connectors/test") => {
            if let Err((code, e)) = probe_http_gate(&request) {
                return respond(request, code, e, "text/plain");
            }
            let body = read_body(&mut request);
            let Some(file) = body["file"].as_str() else {
                return respond(request, 400, "need file".into(), "text/plain");
            };
            respond(request, 200, as_shown(probe_connector(&root, file)).to_string(), "application/json")
        }
        (tiny_http::Method::Post, "/provision") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let (Some(template), Some(slug)) =
                (body["template"].as_str(), body["tenant_slug"].as_str())
            else {
                return respond(request, 400, "need template+tenant_slug".into(), "text/plain");
            };
            let params = body["params"].as_object().cloned().unwrap_or_default();
            let force = body["force"].as_bool().unwrap_or(false);
            match provision(&registry, &root, template, slug, &params, force) {
                Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/preview") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match preview_json(&root, &file) {
                Ok(json) => respond(request, 200, json, "application/json"),
                Err(err) => respond(request, 500, err, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/rules") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match rules_json(&root, &file) {
                Ok(json) => respond(request, 200, json, "application/json"),
                Err(err) => respond(request, 500, err, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/shape") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match shape_json(&root, &file) {
                Ok(json) => respond(request, 200, json, "application/json"),
                Err(err) => respond(request, 500, err, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/file") => {
            let Some(p) = qparam(&url, "path").and_then(|p| guard_path(&root, &p)) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            match fs::read_to_string(&p) {
                Ok(content) => respond(
                    request,
                    200,
                    shown_paths(&root, json!({"path": p.display().to_string(), "content": content})).to_string(),
                    "application/json",
                ),
                Err(e) => respond(request, 404, e.to_string(), "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/file/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let (Some(pstr), Some(content)) =
                (body["path"].as_str(), body["content"].as_str())
            else {
                return respond(request, 400, "need path+content".into(), "text/plain");
            };
            let Some(p) = guard_path(&root, pstr) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            // validate (parse) before writing
            if pstr.ends_with(".vjs") {
                if let Err(e) = code_within("the content", content).and_then(|()| vjs::parse(content).map(|_| ())) {
                    return respond(request, 422, e, "text/plain");
                }
            }
            if let Err(e) = fs::write(&p, content) {
                return respond(request, 500, e.to_string(), "text/plain");
            }
            let (_, started, stopped) = reload(&registry, &root);
            respond(
                request,
                200,
                json!({"ok": true, "started": started, "stopped": stopped}).to_string(),
                "application/json",
            )
        }
        (tiny_http::Method::Get, "/fixture") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            let Some(p) = guard_path(&root, &file) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            let fx = fixture_path_for(&p);
            let content = fs::read_to_string(&fx).unwrap_or_else(|_| "{}".into());
            respond(
                request,
                200,
                json!({"path": fx.display().to_string(), "content": content}).to_string(),
                "application/json",
            )
        }
        (tiny_http::Method::Post, "/fixture/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let (Some(file), Some(content)) = (body["file"].as_str(), body["content"].as_str())
            else {
                return respond(request, 400, "need file+content".into(), "text/plain");
            };
            let Some(p) = guard_path(&root, file) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            if serde_json::from_str::<Value>(content).is_err() {
                return respond(request, 422, "fixture must be valid JSON".into(), "text/plain");
            }
            let fx = fixture_path_for(&p);
            if let Some(dir) = fx.parent() {
                let _ = fs::create_dir_all(dir);
            }
            match fs::write(&fx, content) {
                Ok(_) => respond(request, 200, json!({"ok": true}).to_string(), "application/json"),
                Err(e) => respond(request, 500, e.to_string(), "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/replay") => {
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let name = body["name"].as_str().unwrap_or("").to_string();
            let key = body["key"].as_str().unwrap_or("-").to_string();
            let n = body["n"].as_u64().unwrap_or(20) as usize;
            match replay_literal(&root, &file, &name, &key, &body["value"], n) {
                Ok(diff) => respond(request, 200, diff, "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/timetravel") => {
            // ADR-0021: replay a window of real traffic through a whole candidate
            // version and diff it against the current effective version.
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let candidate = body["candidate"].as_str().unwrap_or("").to_string();
            let n = body["n"].as_u64().unwrap_or(20) as usize;
            match time_travel(&root, &file, &candidate, n) {
                Ok(diff) => respond(request, 200, diff, "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/canary/start") => {
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let candidate = body["candidate"].as_str().unwrap_or("").to_string();
            match canary_start(&root, &file, &candidate) {
                Ok(out) => respond(request, 200, as_shown(out).to_string(), "application/json"),
                // a double-start is refused, not silently replaced
                Err(e) if e.contains("already running") => respond(request, 409, e, "text/plain"),
                // every place is taken, and nothing waits
                Err(e) if e.contains("(VEJAS_CANARIES)") => respond(request, 429, e, "text/plain"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Get, "/surface/canary") => {
            let Some(file) = qparam(&url, "file") else {
                return respond(request, 400, "missing file".into(), "text/plain");
            };
            match canary_read(&root, &file) {
                Ok(out) => respond(request, 200, out, "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/canary/stop") => {
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            match canary_stop(&root, &file) {
                Ok(out) => respond(request, 200, as_shown(out).to_string(), "application/json"),
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/set") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let name = body["name"].as_str().unwrap_or("").to_string();
            let key = body["key"].as_str().unwrap_or("-").to_string();
            let value = body["value"].clone();
            // In a cluster, a promote is a cluster-wide VERSION, not a local write.
            if cluster::clustered() {
                return match promote_version(&root, &file, &name, &key, &value, &actor) {
                    Ok(out) => respond(request, 200, out.to_string(), "application/json"),
                    Err(Refused(code, e)) => respond(request, code, e, "text/plain"),
                };
            }
            let Some(p) = guard_path(&root, &file) else {
                return respond(request, 400, "path not allowed".into(), "text/plain");
            };
            let src = match fs::read_to_string(&p) {
                Ok(s) => s,
                Err(e) => return respond(request, 500, e.to_string(), "text/plain"),
            };
            let before = vjs::get_literal(&src, &name, &key).unwrap_or(Value::Null);
            match vjs::set_literal(&src, &name, &key, &value) {
                Ok(new_src) => {
                    if let Err(e) = code_within("the patched flow", &new_src) {
                        return respond(request, 422, e, "text/plain");
                    }
                    if let Err(e) = fs::write(&p, new_src) {
                        return respond(request, 500, e.to_string(), "text/plain");
                    }
                    record_promote(&root, &file, &name, &key, &before, &value, &actor);
                    let _ = reload(&registry, &root);
                    respond(
                        request,
                        200,
                        json!({"ok": true, "file": file, "name": name, "key": key}).to_string(),
                        "application/json",
                    )
                }
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/surface/rollback") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let file = body["file"].as_str().unwrap_or("").to_string();
            let name = body["name"].as_str().unwrap_or("").to_string();
            let key = body["key"].as_str().unwrap_or("-").to_string();
            match rollback_literal(&root, &file, &name, &key, &format!("rollback:{actor}")) {
                Ok(out) => {
                    let _ = reload(&registry, &root);
                    respond(request, 200, out.to_string(), "application/json")
                }
                Err(e) => respond(request, 422, e, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/flows/new") => {
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let prompt = body["prompt"].as_str().unwrap_or("").to_string();
            if prompt.trim().is_empty() {
                return respond(request, 400, "missing prompt".into(), "text/plain");
            }
            eprintln!("[vejas] asking the agent for a new flow…");
            match generate_flow(&root, &prompt) {
                Ok(json) => {
                    let (_, started, _) = reload(&registry, &root);
                    eprintln!("[vejas] agent flow landed ({started} started)");
                    respond(request, 200, json, "application/json")
                }
                Err(err) => respond(request, 422, err, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/connectors/new") => {
            // Governed mode + cluster guard, exactly like /flows/new: a connector
            // is generated and HOT-STARTED (and can be an exec driver — arbitrary
            // CMD), so a direct create must be refused and routed to a proposal.
            // (Finding B: this path was missing both guards while its twin had them,
            // giving an agent a governance bypass and an RCE with no human approval.)
            if let Err(e) = approval_gate() {
                return respond(request, 409, e, "text/plain");
            }
            if let Err(e) = cluster_write_guard() {
                return respond(request, 409, e, "text/plain");
            }
            let body = read_body(&mut request);
            let prompt = body["prompt"].as_str().unwrap_or("").to_string();
            if prompt.trim().is_empty() {
                return respond(request, 400, "missing prompt".into(), "text/plain");
            }
            eprintln!("[vejas] asking the agent for a new connector…");
            match generate_connector(&root, &prompt) {
                Ok(json) => {
                    let (_, started, _) = reload(&registry, &root);
                    eprintln!("[vejas] agent connector landed ({started} started)");
                    respond(request, 200, json, "application/json")
                }
                Err(err) => respond(request, 422, err, "text/plain"),
            }
        }
        (tiny_http::Method::Post, "/reload") => {
            let (total, started, stopped) = reload(&registry, &root);
            respond(
                request,
                200,
                json!({"total": total, "started": started, "stopped": stopped}).to_string(),
                "application/json",
            )
        }
        _ => respond(request, 404, "not found".into(), "text/plain"),
    }
}

/// At most this many calls in one JSON-RPC batch on governed `/mcp`
/// (ADR-0045 point 7).
const MCP_BATCH_MAX: usize = 10;

/// `/mcp`: JSON-RPC 2.0, one call or a batch, behind its door (`mcp_door`).
/// In governed mode a batch holds `MCP_BATCH_MAX` calls at most, and each call
/// on the agent's credential, in every mode, counts against its rate
/// (`VEJAS_AGENT_RATE`): past it, the call is refused with the reason, and
/// nothing waits.
fn serve_mcp(mut request: tiny_http::Request, registry: &Registry, root: &Path) {
    if *request.method() != tiny_http::Method::Post {
        // no route, for the agent's credential as for any
        if agent_token().is_some_and(|t| bearer_authorized(&request, &t)) {
            agent_trace(&format!("{} /mcp", request.method()), AgentOutcome::Closed);
        }
        return respond(request, 404, "not found".into(), "text/plain");
    }
    let governed = require_approval();
    let door = mcp_door(governed, agent_token().as_deref(), write_token().as_deref(), |t| {
        bearer_authorized(&request, t)
    });
    let caller = match door {
        Ok(caller) => caller,
        Err((code, why)) => return respond(request, code, why, "text/plain"),
    };
    let body = read_body(&mut request);
    let (batch, calls) = match body {
        Value::Array(calls) => (true, calls),
        one => (false, vec![one]),
    };
    let agent = caller == McpCaller::Agent;
    if governed && calls.len() > MCP_BATCH_MAX {
        if agent {
            agent_trace(&format!("a batch of {} calls", calls.len()), AgentOutcome::Batch);
        }
        let why = format!(
            "refused: governed /mcp takes at most {MCP_BATCH_MAX} calls in one batch, and this \
             one holds {} (ADR-0045)",
            calls.len()
        );
        let reply = json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": why}});
        return respond(request, 400, reply.to_string(), "application/json");
    }
    let rate = agent_rate_set().unwrap_or(AGENT_RATE_DEFAULT);
    let mut limited = false;
    let replies: Vec<Value> = calls
        .iter()
        .filter_map(|call| {
            if agent {
                let refused = {
                    let mut made = AGENT_CALLS.lock().unwrap_or_else(|e| e.into_inner());
                    agent_call(&mut made, rate, Instant::now()).err()
                };
                if let Some(wait) = refused {
                    limited = true;
                    agent_trace(&mcp_named(call), AgentOutcome::Rate);
                    let why = format!(
                        "refused: the agent's credential takes at most {rate} calls a minute \
                         (VEJAS_AGENT_RATE), and the next is taken in {} s; nothing waits \
                         (ADR-0045)",
                        (wait.as_millis() as u64).div_ceil(1000).max(1)
                    );
                    let id = call.get("id").cloned().unwrap_or(Value::Null);
                    return Some(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32000, "message": why}}));
                }
            }
            let (reply, outcome) = mcp_dispatch(root, registry, call);
            if agent {
                agent_trace(&mcp_named(call), outcome);
            }
            reply
        })
        .collect();
    if batch {
        if replies.is_empty() {
            return respond(request, 202, String::new(), "application/json");
        }
        return respond(request, 200, Value::Array(replies).to_string(), "application/json");
    }
    match replies.into_iter().next() {
        Some(reply) => respond(request, if limited { 429 } else { 200 }, reply.to_string(), "application/json"),
        None => respond(request, 202, String::new(), "application/json"),
    }
}

/// Bring the runtime's stream to the age `VEJAS_STREAM_MAX_AGE_SECS` sets,
/// once NATS answers. Only that limit changes on a stream that exists: its
/// other limits stay as they were set.
fn stream_retention() {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let name = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    let config = bus::StreamConfig::bus(&name, &root);
    while RUNNING.load(Ordering::SeqCst) {
        match bus::connect(&url).and_then(|nc| nc.jetstream().put_stream_age(&config)) {
            Ok(()) => {
                eprintln!(
                    "[vejas] stream {name} keeps messages {}",
                    match config.max_age.as_secs() {
                        0 => "with no age limit".to_string(),
                        s => format!("{s} s at most"),
                    }
                );
                return;
            }
            Err(_) => thread::sleep(Duration::from_secs(1)),
        }
    }
}

/// A request the dispatch loop handed to a thread: if the thread never runs,
/// it is closed unanswered when this drops, rather than answered 500 by the
/// thread that drops it.
struct Unanswered(Option<tiny_http::Request>);

impl Drop for Unanswered {
    fn drop(&mut self) {
        if let Some(request) = self.0.take() {
            request.close_without_response();
        }
    }
}

/// Answer `request` `status` and `why`, on a thread of its own, and close
/// its connection rather than read what is left of a body. A request of the
/// agent's leaves its trace there, `agent` naming it.
fn refuse_request(request: Unanswered, status: u16, why: String, agent: Option<String>) {
    let spawned = thread::Builder::new().name("http-busy".into()).spawn(move || {
        if let Some(what) = agent {
            agent_trace(&what, AgentOutcome::Slots);
        }
        let mut request = request;
        let Some(request) = request.0.take() else { return };
        let header = tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"text/plain"[..]).unwrap();
        let busy = tiny_http::Response::from_string(why).with_status_code(status).with_header(header);
        let _ = request.respond_and_close(busy);
    });
    if let Err(e) = spawned {
        eprintln!("[vejas] no thread to refuse a request: {e}");
    }
}

/// The requests the panel/MCP port handles at once
/// (`VEJAS_HTTP_MAX_INFLIGHT`), one thread each. Lower on a public runtime,
/// whatever is asked: strangers share it.
fn http_max_inflight() -> usize {
    env::var("VEJAS_HTTP_MAX_INFLIGHT")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(256)
        .min(if public::on() { public::REQUESTS_IN_FLIGHT_MAX } else { usize::MAX })
        .max(1)
}

/// The requests the agent's credential may hold in flight, of `slots`: at
/// most `set` (`VEJAS_AGENT_INFLIGHT`), and never the last slot, which stays
/// for a request that is not the agent's: the panel's, a person's approval or
/// the business API (ADR-0045 point 7).
fn agent_share(slots: usize, set: usize) -> usize {
    set.min(slots.saturating_sub(1))
}

/// What a request on the agent's credential is answered when the agent
/// holds its share of the `slots` already, `agent_max` requests, with the
/// bound that holds.
fn agent_inflight_refusal(agent_max: usize, slots: usize) -> String {
    let requests = if agent_max == 1 { "request" } else { "requests" };
    if agent_max < slots.saturating_sub(1) {
        format!(
            "refused: the agent's credential holds at most {agent_max} {requests} in flight \
             (VEJAS_AGENT_INFLIGHT), so that its calls at once stay within the runtime's memory; \
             nothing waits (ADR-0045)"
        )
    } else {
        format!(
            "refused: the agent's credential holds at most {agent_max} {requests} in flight, so \
             that one of the {slots} request slots (VEJAS_HTTP_MAX_INFLIGHT) stays for a request \
             that is not the agent's; nothing waits (ADR-0045)"
        )
    }
}

fn serve_http(registry: Registry, root: PathBuf, addr: String) {
    let open_files = open_files_limit();
    let limits = http_limits(|k| env::var(k).ok(), open_files);
    let asked = http_limits(|k| env::var(k).ok(), None).max_connections;
    if let Some(files) = open_files.filter(|_| limits.max_connections < asked) {
        eprintln!(
            "[vejas] http server: {} connections at most, of the {asked} asked: the limit on open files is {files}, \
             two descriptors a connection, {} kept for the rest of the runtime",
            limits.max_connections,
            descriptor_reserve(files)
        );
    }
    let per_address = limits.max_connections_per_address;
    let server = match tiny_http::ConfigListenAddr::from_socket_addrs(addr.as_str())
        .map_err(Into::into)
        .and_then(|listen| tiny_http::Server::new(tiny_http::ServerConfig { addr: listen, ssl: None, limits }))
    {
        Ok(server) => server,
        Err(err) => {
            eprintln!("[vejas] cannot bind {addr}: {err}");
            return;
        }
    };
    if write_token().is_none() && beyond_loopback(&addr) && !public::on() {
        eprintln!(
            "[vejas] WARNING: {addr} with no VEJAS_TOKEN: whatever reaches this port can \
             write flows and run commands (exec connectors). Set VEJAS_TOKEN, or publish \
             the port on localhost only."
        );
    }
    eprintln!("[vejas] panel + monitoring on http://{addr}");
    // One thread per request, so a slow /flows/new never blocks monitoring, and a
    // bound on them, so a burst costs a 503 instead of this loop.
    let max_inflight = http_max_inflight();
    let inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // The agent's requests in flight are its share: VEJAS_AGENT_INFLIGHT, and
    // never the last slot (ADR-0045 point 7). The start refused any other value.
    let agent_max = agent_share(max_inflight, agent_inflight_set(max_inflight).unwrap_or(AGENT_INFLIGHT_DEFAULT));
    let agent_inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // One client address holds its share of the requests in flight, as it
    // holds its share of the connections: a request that waits on its body
    // holds its slot meanwhile. A request on a credential of the runtime is
    // not counted: the operator's and the person's are theirs to spend, and
    // the agent's have a share of their own, which leaves a slot to the
    // others (ADR-0045 point 7) whatever address they come from.
    let by_address = tiny_http::ByAddress::new(request_share(max_inflight, per_address));
    for request in server.incoming_requests() {
        // This thread dispatches: it never writes to a client, which a client
        // that does not read could make it wait on. Each request, a 503
        // included, is answered on a thread of its own; one that gets no
        // thread is closed unanswered (`Unanswered`), not answered 500 here.
        // A connection has at most one request in flight (the server reads no
        // head before the last response is written), so the 503 threads are
        // at most VEJAS_HTTP_MAX_CONNECTIONS, each held at most the timeout.
        let agent = agent_token().is_some_and(|token| bearer_authorized(&request, &token));
        let named = agent.then(|| format!("{} {}", request.method(), request.url().split('?').next().unwrap_or("")));
        let from = request.remote_addr().copied();
        let credentialed = agent
            || approval_authorized(&request)
            || write_token().is_some_and(|token| bearer_authorized(&request, &token));
        let request = Unanswered(Some(request));
        let agent_slot = if agent {
            let Some(slot) = connectors::Slot::try_take(&agent_inflight, agent_max) else {
                refuse_request(request, 429, agent_inflight_refusal(agent_max, max_inflight), named);
                continue;
            };
            Some(slot)
        } else {
            None
        };
        let Some(address_slot) = (if credentialed { Some(None) } else { by_address.take(from).map(Some) }) else {
            metrics::inc_rejected("panel");
            let why = format!(
                "this client's address has {} requests in flight, as many as one address may",
                by_address.max()
            );
            refuse_request(request, 429, why, named);
            continue;
        };
        let Some(slot) = connectors::Slot::try_take(&inflight, max_inflight) else {
            metrics::inc_rejected("panel");
            refuse_request(request, 503, "too many requests in flight".into(), named);
            continue;
        };
        let registry = registry.clone();
        let root = root.clone();
        let spawned = thread::Builder::new().name("http-request".into()).spawn(move || {
            let _slots = (slot, agent_slot, address_slot);
            let mut request = request;
            if let Some(request) = request.0.take() {
                handle_contained(request, registry, root)
            }
        });
        if let Err(e) = spawned {
            metrics::inc_rejected("panel");
            eprintln!("[vejas] no thread for a request: {e}");
        }
        if !RUNNING.load(Ordering::SeqCst) {
            break;
        }
    }
}

/// One request, handled so that whatever stops its handling ends that request
/// alone, the MCP calls, the `api` flows and the shown runs (time travel,
/// replay, preview) included: it is answered 500 when it was not answered yet
/// (a request dropped unanswered answers so), counted in
/// `vejas_http_requests_failed_total`, and the log has one line for it, with
/// where its handling stopped (`one_line_per_request`). What it held is given
/// back as it unwinds: its slots, the marks of its run (`HeldMarks`), and the
/// locks it held, which every reader takes as they are.
fn handle_contained(request: tiny_http::Request, registry: Registry, root: PathBuf) {
    let named = request_named(request.method().as_str(), request.url());
    IN_REQUEST.with(|r| *r.borrow_mut() = Some(InRequest::default()));
    let handled = caught(|| {
        handle_request(request, registry, root);
        Ok(())
    });
    let stopped = IN_REQUEST.with(|r| r.borrow_mut().take()).and_then(|r| r.stopped);
    match (handled, stopped) {
        (Err(why), at) => {
            metrics::inc_http_failed();
            match at {
                Some(at) => eprintln!("[vejas] {named}: the request failed at {at}"),
                None => eprintln!("[vejas] {named}: the request failed: {}", one_line(&why)),
            }
        }
        // an error its handling caught itself, and answered
        (Ok(_), Some(at)) => eprintln!("[vejas] {named}: its handling caught an error at {at}"),
        (Ok(_), None) => {}
    }
}

/// A request being handled, on its thread (`handle_contained`): where its
/// handling last stopped on an error, and why.
#[derive(Default)]
struct InRequest {
    stopped: Option<String>,
}

thread_local! {
    static IN_REQUEST: std::cell::RefCell<Option<InRequest>> = const { std::cell::RefCell::new(None) };
}

/// What stops the handling of a request is said once, on the line
/// `handle_contained` writes for that request; on the runtime's other threads,
/// as the standard library says it.
fn one_line_per_request() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let kept = IN_REQUEST
            .try_with(|r| match r.try_borrow_mut() {
                Ok(mut r) => match r.as_mut() {
                    Some(r) => {
                        let at = info.location().map_or_else(|| "an unknown place".to_string(), ToString::to_string);
                        r.stopped = Some(format!("{at}: {}", one_line(info.payload_as_str().unwrap_or("an error"))));
                        true
                    }
                    None => false,
                },
                Err(_) => false,
            })
            .unwrap_or(false);
        if !kept {
            report(info);
        }
    }));
}

/// A text for one line of the log: control characters escaped, 500
/// characters at most.
fn one_line(text: &str) -> String {
    let mut line: String = text.chars().flat_map(char::escape_debug).take(501).collect();
    if line.chars().count() > 500 {
        line = line.chars().take(500).collect();
        line.push('…');
    }
    line
}

/// A request as the log names it: its method and its path, without the query,
/// which may carry a credential, control characters escaped, 200 characters
/// at most.
fn request_named(method: &str, url: &str) -> String {
    let path = url.split('?').next().unwrap_or("");
    let mut named: String = format!("{method} {path}").chars().flat_map(char::escape_debug).take(201).collect();
    if named.chars().count() > 200 {
        named = named.chars().take(200).collect();
        named.push('…');
    }
    named
}

/// What the HTTP server (the vendored tiny_http) reports as a warning or an
/// error goes to the runtime's log: a failure of its accept loop, a
/// connection it closes at a bound, a connection the system gives no thread.
/// The accept loop logs each kind a line at most every 10 s, with how many
/// were not logged since. What other crates log through `log` stays out.
struct HttpServerLog;

impl log::Log for HttpServerLog {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Warn && metadata.target().starts_with("tiny_http")
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            eprintln!("[vejas] http server: {}", record.args());
        }
    }

    fn flush(&self) {}
}

static HTTP_SERVER_LOG: HttpServerLog = HttpServerLog;

fn http_server_log() {
    if log::set_logger(&HTTP_SERVER_LOG).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
}

/// Raise the soft limit on open files to the hard one, and say both. Each
/// connection the panel and API server serves takes two descriptors, so its
/// 512 connections alone reach 1024, the soft limit a service or a container
/// often gets. The commands the runtime starts get the limit it started with
/// (`connectors::with_started_limits`).
#[cfg(target_os = "linux")]
fn raise_open_files() {
    use nix::sys::resource::{getrlimit, setrlimit, Resource};
    match getrlimit(Resource::RLIMIT_NOFILE) {
        Err(e) => eprintln!("[vejas] open files: the limits could not be read: {e}"),
        Ok((soft, hard)) if soft >= hard => {
            eprintln!("[vejas] open files: soft limit {soft}, hard limit {hard}")
        }
        Ok((soft, hard)) => match setrlimit(Resource::RLIMIT_NOFILE, hard, hard) {
            Ok(()) => {
                connectors::started_with_open_files(soft, hard);
                eprintln!("[vejas] open files: soft limit {soft} raised to the hard limit {hard}")
            }
            Err(e) => eprintln!(
                "[vejas] open files: soft limit {soft}, hard limit {hard}: the soft limit could not be raised: {e}"
            ),
        },
    }
}

/// Make the runtime not dumpable (Linux). A process of the runtime's user
/// reads its environment, and with it its credentials, from
/// `/proc/<pid>/environ`: a connector's command could, from its parent's.
/// Not dumpable, the runtime's `/proc/<pid>` files that show its memory are
/// root's, no process of its user attaches to it with ptrace or perf, and a
/// crash leaves no core, which would hold the credentials too. A command it
/// starts is dumpable again, as `execve` makes it.
#[cfg(target_os = "linux")]
fn not_dumpable() {
    // SAFETY: PR_SET_DUMPABLE takes integers and no pointer, and sets a flag of
    // this process alone
    if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0 as libc::c_ulong, 0 as libc::c_ulong, 0 as libc::c_ulong, 0 as libc::c_ulong) } != 0 {
        eprintln!("[vejas] the runtime could not make itself not dumpable: {}", std::io::Error::last_os_error());
    }
}

fn main() {
    // before anything starts: no child yet, and no credential read
    #[cfg(target_os = "linux")]
    not_dumpable();
    // vjs one-shot helpers for scripting/tests:
    //   vejas-runtime vjs-check <file>
    //   vejas-runtime vjs-run <file> <fixture.json>
    let args: Vec<String> = env::args().collect();
    // `--version` answers and exits. It used to start a runtime, like any
    // argument the binary does not know: `docker run IMAGE --version` stayed
    // up for a day.
    if args.len() == 2 && matches!(args[1].as_str(), "--version" | "-V") {
        println!("vejas-runtime {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    // Print the single credential-mask pattern (secrets::SECRET_KEY_PATTERN) so
    // the admission lint (ADR-0017) reads it without parsing source — one
    // definition, shared by the panel mask and the lint.
    if args.len() >= 2 && args[1] == "secret-pattern" {
        println!("{}", secrets::SECRET_KEY_PATTERN);
        return;
    }
    if args.len() >= 3 && args[1] == "vjs-check" {
        let path = PathBuf::from(&args[2]);
        let checked = fs::read_to_string(&path).map_err(|e| e.to_string()).and_then(|s| vjs::parse(&s)).and_then(|prog| {
            // the arguments of its calls, against the services of its project
            let mut engine = vjs::Engine::shadow(project_of(&path), pkg_of_path(&path));
            match engine.check_invokes(&prog) {
                problems if problems.is_empty() => Ok(()),
                problems => Err(problems.join("\n")),
            }?;
            // what its emits set, against the sinks of its project (ADR-0043)
            refuse_what_no_sink_carries(&prog, &project_of(&path), &pkg_of_path(&path))
        });
        match checked {
            Ok(()) => {
                println!("ok");
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }
    if args.len() >= 3 && args[1] == "vpl-check" {
        // The embedded engine's own verdict (ADR-0031, point 8): the same
        // refusal a running detect unit would give, and its warnings on
        // stderr before the `ok`.
        match fs::read_to_string(&args[2])
            .map_err(|e| e.to_string())
            .and_then(|s| check_detect(&s))
        {
            Ok(warnings) => {
                for warning in &warnings {
                    eprintln!("{warning}");
                }
                println!("ok");
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }
    if args.len() >= 4 && args[1] == "vjs-run" {
        let src = fs::read_to_string(&args[2]).expect("read flow");
        let prog = vjs::parse(&src).expect("parse");
        let event: Value =
            serde_json::from_str(&fs::read_to_string(&args[3]).expect("read fixture"))
                .expect("fixture json");
        let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
        let mut engine = vjs::Engine::live(root, pkg_of_path(&PathBuf::from(&args[2])));
        match vjs::run(&prog, &event, &mut engine) {
            Ok(ctx) => {
                for (n, (s, p)) in ctx.emits.iter().enumerate() {
                    match ctx.options_of(n) {
                        Some(options) => println!("emit {s} {p} {}", options.to_kept()),
                        None => println!("emit {s} {p}"),
                    }
                }
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }

    // Golden-test runner: vejas-runtime vjs-test <dir>
    // Each <dir>/*.json case: {"flow": path, "input": {...} | "input_file": path,
    //   "envelope": {...} (optional: what a flow that reads `envelope` is given),
    //   "expect_emits": [{"subject": s, "payload": {...}, "options": {...}}]} or
    //   {"expect_error": "substring"}. An emit that sets no option lists none.
    if args.len() >= 3 && args[1] == "vjs-test" {
        let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
        let dir = PathBuf::from(&args[2]);
        let mut files: Vec<PathBuf> = fs::read_dir(&dir)
            .expect("test dir")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().map(|x| x == "json").unwrap_or(false))
            .collect();
        files.sort();
        let (mut pass, mut fail) = (0, 0);
        for case_path in files {
            let case: Value =
                serde_json::from_str(&fs::read_to_string(&case_path).unwrap()).unwrap();
            let name = case_path.file_stem().unwrap().to_string_lossy().to_string();
            let flow = case["flow"].as_str().expect("case.flow");
            let input: Value = if let Some(f) = case["input_file"].as_str() {
                serde_json::from_str(&fs::read_to_string(f).unwrap()).unwrap()
            } else {
                case["input"].clone()
            };
            let run = fs::read_to_string(flow)
                .map_err(|e| e.to_string())
                .and_then(|src| vjs::parse(&src))
                .and_then(|prog| {
                    let mut engine =
                        vjs::Engine::shadow(root.clone(), pkg_of_path(&PathBuf::from(flow)));
                    let given = envelope_given(&prog, case.get("envelope"), true);
                    vjs::run_with(&prog, &input, given, &mut engine).map(|ctx| ctx.shown_emits())
                });
            let verdict: Result<(), String> = match (&run, case["expect_error"].as_str()) {
                (Err(e), Some(want)) => {
                    if e.contains(want) {
                        Ok(())
                    } else {
                        Err(format!("error mismatch: got {e:?}, want substring {want:?}"))
                    }
                }
                (Err(e), None) => Err(format!("unexpected error: {e}")),
                (Ok(_), Some(want)) => Err(format!("expected error {want:?}, flow succeeded")),
                (Ok(emits), None) => {
                    let got = Value::Array(emits.clone());
                    let want = case["expect_emits"].clone();
                    if got == want {
                        Ok(())
                    } else {
                        Err(format!(
                            "emits mismatch\n     got:  {got}\n     want: {want}"
                        ))
                    }
                }
            };
            match verdict {
                Ok(()) => {
                    pass += 1;
                    println!("  ✓ {name}");
                }
                Err(e) => {
                    fail += 1;
                    println!("  ✗ {name}: {e}");
                }
            }
        }
        println!("{pass} passed, {fail} failed");
        std::process::exit(if fail > 0 { 1 } else { 0 });
    }

    let root = PathBuf::from(env::var("VEJAS_ROOT").unwrap_or_else(|_| ".".into()));
    let addr = env::var("VEJAS_HTTP_ADDR").unwrap_or_else(|_| DEFAULT_HTTP_ADDR.into());
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));

    // A yes-or-no setting takes 1, true, 0 or false. Any other value used to
    // read as no without a word: `VEJAS_REQUIRE_APPROVAL=yes` started a runtime
    // with no governance, and `VEJAS_CLUSTER=TRUE` one instance that ran its
    // files while its peers ran promoted versions.
    for name in ["VEJAS_REQUIRE_APPROVAL", "VEJAS_CLUSTER"] {
        if let Err(why) = vejas_connector::lease::flag(name) {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }

    // Governed-change mode (ADR-0024): refuse to boot without both credentials, or
    // with one value for both. A governance mode whose approve door shares
    // VEJAS_TOKEN is a governance mode in name only (whoever deploys could also
    // approve), and one without VEJAS_TOKEN leaves the business API open to
    // anyone, the agent included.
    if require_approval() {
        if let Some(why) = governed_start_refusal(write_token().as_deref(), approval_token().as_deref()) {
            eprintln!("[vejas] {why}");
            std::process::exit(1);
        }
    }
    // The agent's own credential (ADR-0045 point 7), in every mode: when set, it
    // differs from the two others, and its rate is a number.
    if let Some(why) = agent_token_refusal(
        agent_token().as_deref(),
        write_token().as_deref(),
        approval_token().as_deref(),
    ) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = agent_rate_set() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = agent_inflight_set(http_max_inflight()) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    if let Err(why) = canaries_at_once_set() {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // the proposal queue's bounds (ADR-0045 point 8): a bucket that could not
    // keep room for the decisions on what it admits is refused here
    if let Err(why) = proposals::Bounds::from(|name| env::var(name).ok()) {
        eprintln!("[vejas] {why}");
        std::process::exit(1);
    }
    // kafka-in's instance settings (ADR-0044): a decode budget that is no
    // power of two takes close to three times itself
    if let Err(e) = connectors::kafka_check_instance() {
        eprintln!("[vejas] {e}. Refusing to start.");
        std::process::exit(1);
    }
    if require_approval() {
        eprintln!(
            "[vejas] governed-change mode — direct mutations refused; agents submit \
             proposals, a human approves with VEJAS_APPROVAL_TOKEN (ADR-0024); the agent's \
             credential, VEJAS_AGENT_TOKEN, opens /mcp and nothing else (ADR-0045)"
        );
        if agent_token().is_none() {
            eprintln!("[vejas] {MCP_CLOSED}");
        }
    }

    // what the HTTP server reports goes to this log, a request that fails
    // has one line in it; the open files it may hold, with both limits said
    http_server_log();
    one_line_per_request();
    #[cfg(target_os = "linux")]
    raise_open_files();

    // Traces to an OTLP collector iff OTEL_EXPORTER_OTLP_ENDPOINT is set; metrics
    // are always scrapeable at GET /metrics. No-op (no thread) when unset.
    metrics::otlp_init();
    // The trace record, on unless VEJAS_TRACES=off: each hop kept in the
    // VEJAS_TRACES stream for the panel and `vejas_trace` (ADR-0034, lot B).
    if public::on() {
        // a public record writes a subject only as the code declares it (ADR-0041)
        let root = root.clone();
        record::declare_subjects(move || declared_subjects(&root));
    }
    record::init(&env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into()));

    // Clustering (ADR-0020): singleton sources take a KV lease so exactly one
    // instance runs them; announce this instance's identity for the operator.
    if cluster::clustered() {
        eprintln!(
            "[vejas] cluster mode — instance {} (singletons run under a lease)",
            lease::instance_id()
        );
    }

    ctrlc::set_handler(|| {
        eprintln!("[vejas] shutdown requested");
        RUNNING.store(false, Ordering::SeqCst);
    })
    .expect("signal handler");

    // flows AND declared connector instances start here (reload supervises both)
    let (total, started, _) = reload(&registry, &root);
    eprintln!("[vejas] supervising {total} units ({started} started)");

    // The stream's age limit, when the operator set one: a stream made by an
    // earlier start takes it too.
    if bus::bus_max_age().is_some() {
        background("stream-retention", stream_retention);
    }

    // the control channel, only when this runtime names a tenant (ADR-0013),
    // and never on a public runtime, which takes no command (ADR-0041)
    if public::on() {
        eprintln!(
            "[vejas] public mode (VEJAS_PUBLIC): the console's reads only; every write, \
             /mcp, the api flows and the secrets answer 404; no agent, no control channel"
        );
    } else {
        control::start(registry.clone(), root.clone());
    }

    // watch VEJAS_VERSIONS: a promote on any instance fans out here (ADR-0021)
    {
        let registry = registry.clone();
        let root = root.clone();
        background("version-watch", move || version_watch(registry.clone(), root.clone()));
    }

    // the proposal queue's bounds, then its records past their wait (ADR-0045
    // point 8); a public runtime takes no proposal
    if !public::on() {
        let root = root.clone();
        background("proposal-queue", move || proposal_queue(&root));
    }

    {
        let registry = registry.clone();
        let root = root.clone();
        thread::spawn(move || serve_http(registry, root, addr));
    }

    while RUNNING.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(300));
    }
    let reg = registry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for handle in reg.values() {
        handle.stop.store(true, Ordering::SeqCst);
    }
    drop(reg);
    // The units end what they do. A detect unit that keeps a snapshot takes
    // its last one as it stops, at what it acked, so that the next start
    // replays none of it: the stop waits for those, at most
    // LAST_SNAPSHOT_WAIT, and says each one it did not wait for.
    let stopping = Instant::now();
    thread::sleep(Duration::from_millis(800));
    for unit in snapshots_owed_by(stopping + LAST_SNAPSHOT_WAIT) {
        eprintln!(
            "[vejas] {unit}: not ended {} s after the stop: no last snapshot, the next start replays what it \
             acked since the snapshot before",
            LAST_SNAPSHOT_WAIT.as_secs()
        );
    }
    // A command an exec unit still runs goes with the process, one that an
    // exec-source or exec-sink waits on among them: its process group is its
    // own, which a terminal's Ctrl-C does not reach.
    connectors::stop_commands();
    // The units have stopped: what they traced last leaves before the process.
    record::flush(Duration::from_secs(3));
    metrics::otlp_flush(Duration::from_secs(3));
}

#[cfg(test)]
mod supervision_tests {
    use super::*;

    /// A holding's consumer is never a durable, nor another unit's or
    /// holding's.
    #[test]
    fn a_holdings_consumer_is_no_other_units() {
        assert_eq!(holding_consumer("detect_seq", "41-00000000000000ff"), "detect-seq-41-00000000000000ff");
        assert_eq!(holding_consumer("detect_pkg_x", "3-0a"), "detect-pkg_x-3-0a");
        // `login-2.vpl`, which reads its durable, and `login.vpl` under a holding
        let durable = "detect:login-2".replace([':', '.'], "_");
        assert_ne!(holding_consumer("detect_login", "2-0a"), durable);
        // a bucket made again takes revision 1 again: two holdings, two names
        assert_ne!(holding_consumer("detect_seq", "1-0a"), holding_consumer("detect_seq", "1-0b"));
    }

    /// A unit's consumers are those its metadata names, of any holding, and
    /// its durable unless another unit's metadata is on it: a durable that
    /// only looks like one of its holdings' is another unit's. The one the
    /// server made last comes first, each with what it acked.
    #[test]
    fn a_unit_owns_the_consumers_its_metadata_names_and_its_durable() {
        let held = |name: &str, unit: &str, holding: &str, created: &str, floor: u64| {
            json!({"name": name, "created": created, "ack_floor": {"stream_seq": floor},
                   "config": {"metadata": {"vejas_unit": unit, "vejas_term": holding}}})
        };
        let all = vec![
            held("detect-seq-400-aa", "detect:seq", "400-aa", "2026-12-10T10:00:00Z", 282),
            held("detect-seq-1-bb", "detect:seq", "1-bb", "2026-12-10T10:05:00Z", 585),
            json!({"name": "detect_seq", "created": "2026-12-10T09:00:00Z", "config": {}, "ack_floor": {"stream_seq": 12}}),
            json!({"name": "detect_seq-9", "config": {}}),
            held("detect-pkg_x-3-cc", "detect:pkg:x", "3-cc", "2026-12-10T10:00:00Z", 0),
            json!({"name": "detect_pkg_x", "config": {"metadata": {"vejas_unit": "detect:pkg_x"}}}),
            json!({"name": "flow_orders", "config": {}}),
        ];
        let names = |unit: &str, durable: &str| -> Vec<String> {
            unit_consumers(&all, unit, durable).into_iter().map(|c| c.name).collect()
        };
        let seq = unit_consumers(&all, "detect:seq", "detect_seq");
        assert_eq!(
            seq.iter().map(|c| (c.name.as_str(), c.holding.as_deref(), c.floor)).collect::<Vec<_>>(),
            [("detect-seq-1-bb", Some("1-bb"), 585), ("detect-seq-400-aa", Some("400-aa"), 282), ("detect_seq", None, 12)],
            "the one made last first, whatever its revision"
        );
        assert_eq!(names("detect:seq-9", "detect_seq-9"), ["detect_seq-9"]);
        assert_eq!(names("detect:pkg:x", "detect_pkg_x"), ["detect-pkg_x-3-cc"]);
        assert_eq!(names("detect:pkg_x", "detect_pkg_x"), ["detect_pkg_x"]);
        assert!(names("detect:other", "detect_other").is_empty());
    }

    /// Two units whose names give the same durable are both refused at load
    /// when both read the bus: a flow with a `source`, a detect unit with a
    /// `.from()`. One that reads none runs beside the other. A flow refused
    /// serves no api route and no tool.
    #[test]
    fn units_that_read_the_same_durable_are_not_loaded() {
        let root = std::env::temp_dir().join(format!("vejas-clashes-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let write = |file: &str, src: &str| {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, src).unwrap();
        };
        let reads = |topic: &str| {
            format!(
                "connector Bus = nats (\n    url: \"the bus is NATS_URL\"\n)\n\nevent Opened:\n    id: str\n\n\
                 stream Opens = Opened\n    .from(Bus, topic: \"{topic}\")\n\n\
                 stream Seen = Opened\n    .emit(id: id)\n    .to(Bus, topic: \"vx.seen\")\n"
            )
        };
        let beats = "connector Bus = nats (\n    url: \"the bus is NATS_URL\"\n)\n\n\
                     stream Beat = timer(1s)\n    .emit(kind: \"beat\")\n    .to(Bus, topic: \"vx.beat\")\n";
        // detect units: two that read the bus; one that does beside one of
        // timers alone; a dot and an underscore
        write("detects/pkg_x.vpl", &reads("vx.a"));
        write("packages/pkg/detects/x.vpl", &reads("vx.b"));
        write("detects/pkg_y.vpl", beats);
        write("packages/pkg/detects/y.vpl", &reads("vx.c"));
        write("detects/a.b.vpl", &reads("vx.d"));
        write("detects/a_b.vpl", &reads("vx.e"));
        write("detects/seq.vpl", &reads("vx.f"));
        // flows: two that only answer their api; two that read the bus, one
        // of them with an api and a tool too
        write("flows/pkg_a.vjs", "api \"GET /a/{id}\"\nrespond 200, {id: id}\n");
        write("packages/pkg/flows/a.vjs", "api \"GET /b/{id}\"\nrespond 200, {id: id}\n");
        write("flows/pkg_s.vjs", "source \"vx.s\"\napi \"GET /s/{id}\"\ntool \"answers s\"\nrespond 200, {id: id}\n");
        write("packages/pkg/flows/s.vjs", "source \"vx.t\"\nemit \"vx.u\", {}\n");
        write("flows/seq.vjs", "source \"vx.g\"\nemit \"vx.h\", {}\n");
        let clashes = durable_clashes(&scan_all(&root));
        let mut refused: Vec<(&str, &str)> = clashes.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        refused.sort_unstable();
        assert_eq!(
            refused,
            [
                ("detect:a.b", "detect:a_b"),
                ("detect:a_b", "detect:a.b"),
                ("detect:pkg:x", "detect:pkg_x"),
                ("detect:pkg_x", "detect:pkg:x"),
                ("flow:pkg:s", "flow:pkg_s"),
                ("flow:pkg_s", "flow:pkg:s"),
            ]
        );
        // a flow not loaded serves no api route and no tool, as /topology
        // says it runs nothing; the flows loaded serve theirs
        assert!(match_api_route(&root, "GET", "s/1").is_none(), "the api of a flow not loaded is served");
        assert!(match_api_route(&root, "GET", "a/1").is_some() && match_api_route(&root, "GET", "b/1").is_some());
        assert_eq!(flow_tool_file(&root, "flow_pkg_s"), Ok(None), "the tool of a flow not loaded is served");
        fs::remove_file(root.join("packages/pkg/flows/s.vjs")).unwrap();
        assert!(match_api_route(&root, "GET", "s/1").is_some(), "loaded once the other is gone");
        assert!(flow_tool_file(&root, "flow_pkg_s").is_ok_and(|file| file.is_some()));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_stop_waits_for_the_last_snapshots_owed_and_no_longer_than_its_bound() {
        let slow = Owing::new("detect:slow");
        let quick = Owing::new("detect:quick");
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            drop(quick);
        });
        let t0 = Instant::now();
        assert_eq!(snapshots_owed_by(t0 + Duration::from_millis(400)), vec!["detect:slow".to_string()]);
        assert!(t0.elapsed() >= Duration::from_millis(400));
        drop(slow);
        let t0 = Instant::now();
        assert!(snapshots_owed_by(t0 + Duration::from_secs(5)).is_empty());
        assert!(t0.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn a_panic_in_an_attempt_comes_back_as_an_error() {
        assert_eq!(contained(|| Ok(())), Ok(()));
        assert_eq!(contained(|| Err("plain".into())), Err("plain".to_string()));
        let err = contained(|| panic!("boom {}", 7)).unwrap_err();
        assert_eq!(err, "panic: boom 7");
        // `caught` tells the two apart, which a detect unit's guard needs
        assert_eq!(caught(|| -> Result<(), String> { Err("plain".into()) }), Ok(Err("plain".to_string())));
        assert_eq!(caught(|| -> Result<(), String> { panic!("boom {}", 8) }), Err("boom 8".to_string()));
    }

    /// A message as the guards tell it in these tests: its sequence, stored
    /// at a time of its own.
    fn m(seq: u64) -> MessageMark {
        MessageMark { seq, stored: Some(1_000 + seq as i64) }
    }

    /// A flow acks a copy of a message it settled without running it, and
    /// runs the message at the same stream sequence of a stream made again
    /// under the same name, which its attempt may not have seen.
    #[test]
    fn a_message_settled_is_told_by_its_stored_time_too() {
        let mut settled = Settled::default();
        for seq in 1..=5 {
            settled.keep(m(seq));
        }
        assert!(settled.holds(m(3)), "a copy of a message settled: acked, not run again");
        assert!(!settled.holds(MessageMark { seq: 3, stored: Some(9_000) }), "the message at seq 3 of the stream made again: run");
        for seq in 6..=(5 + Settled::KEPT as u64) {
            settled.keep(m(seq));
        }
        assert!(!settled.holds(m(5)) && settled.holds(m(6)), "the last KEPT are remembered");
    }

    /// What a supervisor takes goes back a second after the failure, before
    /// the rest of its backoff (ADR-0015, Amendment E).
    #[test]
    fn what_an_attempt_took_goes_back_within_a_second() {
        let s = Duration::from_secs;
        assert_eq!(pause_plan(true, s(8)), (s(1), s(0)), "a panic on a message: a second, no backoff");
        assert_eq!(pause_plan(false, s(1)), (s(1), s(0)));
        assert_eq!(pause_plan(false, s(4)), (s(1), s(3)), "given back after a second, then the backoff's rest");
        assert_eq!(pause_plan(false, s(30)), (s(1), s(29)));
    }

    /// The suspect rule of a detect unit (ADR-0015, Amendment D): a message is
    /// the one the engine panicked on when it has the same stream sequence and
    /// time in the same version of the program, and a reload forgets it.
    #[test]
    fn a_suspect_is_the_same_message_in_the_same_version() {
        let mut guard = PanicGuard::default();
        guard.begin("v1");
        guard.message.take(m(7), None);
        assert_eq!(guard.panicked("boom"), Blame::Message { seq: 7, panics: 1 });
        assert_eq!(guard.message.in_hand, None, "the slot is read once");
        assert_eq!(guard.panics_on(m(7)), 1, "same message, same version");
        assert_eq!(guard.panics_on(m(8)), 0, "another sequence");

        // the next attempt, on the same version: the same message panics again
        guard.begin("v1");
        assert_eq!(guard.panics_on(m(7)), 1, "an attempt of the same version keeps it");
        guard.message.take(m(7), None);
        assert_eq!(guard.panicked("boom again"), Blame::Message { seq: 7, panics: 2 });
        assert_eq!(guard.panics_on(m(7)), PanicGuard::LIMIT);
        assert_eq!(guard.text_of(7), "boom again");

        // another version: it gets its own two tries
        guard.begin("v2");
        assert_eq!(guard.panics_on(m(7)), 0, "the same message in another version");
        guard.message.take(m(7), None);
        assert_eq!(guard.panicked("boom"), Blame::Message { seq: 7, panics: 1 }, "counted from one");
    }

    #[test]
    fn a_suspect_fed_without_a_panic_is_forgotten_and_another_one_is_kept_beside_it() {
        let mut guard = PanicGuard::default();
        guard.begin("v1");
        guard.message.take(m(7), None);
        guard.panicked("boom");
        guard.passed(m(7));
        assert_eq!(guard.panics_on(m(7)), 0, "it went through on its second feed");

        guard.message.take(m(7), None);
        guard.panicked("boom");
        guard.message.take(m(9), None);
        assert_eq!(guard.panicked("boom"), Blame::Message { seq: 9, panics: 1 });
        assert_eq!(guard.panics_on(m(7)), 1, "two at once, each its own count");
        assert_eq!(guard.panics_on(m(9)), 1);

        // a panic with nothing in hand blames nothing, and keeps them
        assert_eq!(guard.panicked("tick"), Blame::Elsewhere);
        assert_eq!(guard.panics_on(m(9)), 1);
    }

    /// Two messages a unit panics on in turn (ADR-0015, Amendment E): each is
    /// counted, and neither takes the other's place. With one suspect at a
    /// time, they took each other's, and neither was ever a dead letter.
    #[test]
    fn two_messages_that_panic_in_turn_are_each_counted() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        guard.take(m(1), None);
        assert_eq!(guard.panicked("boom"), Some((1, 1)));
        guard.begin("v1");
        guard.take(m(2), None);
        assert_eq!(guard.panicked("boom"), Some((2, 1)));
        guard.begin("v1");
        guard.take(m(1), None);
        assert_eq!(guard.panicked("boom"), Some((1, 2)), "the second on seq 1");
        assert_eq!(guard.panics_on(m(1)), MessageGuard::LIMIT);
        assert_eq!(guard.panics_on(m(2)), 1);
        // the same for a detect unit, whose guard holds this one
        let mut detect = PanicGuard::default();
        detect.begin("v1");
        for seq in [1, 2, 1] {
            detect.message.take(m(seq), None);
            detect.panicked("boom");
            detect.begin("v1");
        }
        assert_eq!(detect.panics_on(m(1)), PanicGuard::LIMIT);
        assert_eq!(detect.panics_on(m(2)), 1);
    }

    /// A stream deleted and made again gives its sequences to other messages
    /// (ADR-0015, Amendment E): the message the unit panicked on twice at
    /// seq 3 of the stream that was is not the one at seq 3 now, which runs.
    #[test]
    fn a_message_stored_at_another_time_is_another_message() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        for _ in 0..2 {
            guard.take(m(3), None);
            guard.panicked("boom");
            guard.begin("v1");
        }
        assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT);
        let again = MessageMark { seq: 3, stored: Some(9_999) };
        assert_eq!(guard.panics_on(again), 0, "the same sequence, stored at another time");
        // a panic on it is its own first, and takes the other's place
        guard.take(again, None);
        assert_eq!(guard.panicked("boom"), Some((3, 1)));
        assert_eq!(guard.panics_on(m(3)), 0);
        assert_eq!(guard.panics_on(again), 1);
        // so are their dead letters' ids
        assert_ne!(letter_id("flow:relay", "v1", "VEJAS", m(3)), letter_id("flow:relay", "v1", "VEJAS", again));
    }

    /// The guard forgets the messages its consumer acked (ADR-0015,
    /// Amendment E): none of them comes back.
    #[test]
    fn the_guard_forgets_what_the_consumer_acked() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        for seq in [4, 6, 9] {
            guard.take(m(seq), None);
            guard.panicked("boom");
        }
        guard.acked_to(6);
        assert_eq!((guard.panics_on(m(4)), guard.panics_on(m(6)), guard.panics_on(m(9))), (0, 0, 1));
        assert!(guard.any());
        guard.acked_to(9);
        assert!(!guard.any());
    }

    /// The guard keeps sixteen messages at most, the first in the stream
    /// (ADR-0015, Amendment E): a panic on one after them all is not counted,
    /// and one before the last takes its place.
    #[test]
    fn the_guard_keeps_the_first_messages_in_the_stream() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        for seq in 1..=MessageGuard::KEPT as u64 {
            guard.take(m(seq * 10), None);
            assert_eq!(guard.panicked("boom"), Some((seq * 10, 1)));
        }
        let last = MessageGuard::KEPT as u64 * 10;
        guard.take(m(last + 1), None);
        assert_eq!(guard.panicked("boom"), Some((last + 1, 0)), "after them all: not counted");
        assert_eq!(guard.panics_on(m(last + 1)), 0);
        assert_eq!(guard.panics_on(m(last)), 1, "the last kept stays");
        guard.take(m(5), None);
        assert_eq!(guard.panicked("boom"), Some((5, 1)), "before them: counted");
        assert_eq!(guard.panics_on(m(last)), 0, "in the place of the last");
        assert_eq!(guard.suspects.len(), MessageGuard::KEPT);
        // one kept panics again: counted, the guard full or not
        guard.take(m(10), None);
        assert_eq!(guard.panicked("boom"), Some((10, 2)));
    }

    /// The breaker (ADR-0015, Amendment E): three dead letters for their
    /// panics, with no run passing since the first, and the unit holds the
    /// next one. A run that passes, or another version, starts the row again.
    #[test]
    fn three_letters_in_a_row_hold_the_next_and_a_run_that_passes_starts_again() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        for seq in 1..=3 {
            assert!(!guard.trips());
            guard.take(m(seq), None);
            guard.panicked("boom");
            guard.take(m(seq), None);
            guard.panicked("boom");
            guard.wrote_letter(m(seq));
            assert_eq!(guard.panics_on(m(seq)), 0, "a letter written is forgotten");
        }
        assert!(guard.trips(), "a fourth is held");
        guard.begin("v1");
        assert!(guard.trips(), "an attempt of the same version keeps the row");
        guard.ran();
        assert!(!guard.trips(), "a run that passes ends it");
        for seq in 4..=6 {
            guard.wrote_letter(m(seq));
        }
        assert!(guard.trips());
        guard.begin("v2");
        assert!(!guard.trips(), "and so does another version");
        assert!(!MessageGuard::default().trips(), "a reload starts a guard of its own");
    }

    #[test]
    fn a_refused_letter_is_counted_for_its_message() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        guard.take(m(5), None);
        guard.panicked("boom");
        assert_eq!(guard.refusals(5), 0);
        assert_eq!((guard.refused(5), guard.refused(5)), (1, 2));
        assert_eq!(guard.refusals(5), 2);
        assert_eq!(guard.refused(6), 1, "a message the guard does not keep: a first");
    }

    #[test]
    fn a_dead_letter_is_kept_until_a_snapshot_stands_for_it() {
        let mut guard = PanicGuard::default();
        guard.begin("v1");
        guard.lettered(m(7), false);
        guard.lettered(m(8), true);
        // another message panics, and the unit starts again
        guard.message.take(m(9), None);
        assert_eq!(guard.panicked("boom"), Blame::Message { seq: 9, panics: 1 });
        guard.begin("v1");
        assert!(guard.skips(m(7)), "the replay acks it unfed, however many messages panicked since");
        assert!(!guard.skips(m(8)) && guard.was_lettered(m(8)), "the engine took it in: fed again, not written again");
        let other = MessageMark { seq: 7, stored: Some(9_000) };
        assert!(!guard.skips(other) && !guard.was_lettered(other), "the message at seq 7 of a stream made again unseen is fed");
        assert_eq!(guard.panics_on(m(9)), 1, "the suspect is another message");
        guard.snapshot_at(6);
        assert!(guard.skips(m(7)), "a snapshot below it does not stand for it");
        guard.snapshot_at(7);
        assert!(!guard.was_lettered(m(7)) && guard.was_lettered(m(8)), "a snapshot at it does");
        guard.lettered(m(12), false);
        guard.begin("v2");
        assert!(!guard.was_lettered(m(12)) && !guard.was_lettered(m(8)), "a new version forgets them");
        guard.lettered(m(3), false);
        guard.message.take(m(4), None);
        assert_eq!(guard.panicked("boom"), Blame::Message { seq: 4, panics: 1 });
        guard.stream_made_again();
        assert!(!guard.was_lettered(m(3)), "and so does a stream made again");
        assert_eq!(guard.panics_on(m(4)), 0, "whose message 4 is another message");
    }

    #[test]
    fn a_snapshot_whose_restore_panics_twice_is_dropped() {
        let mark = SnapshotMark { version: "v1".into(), seq: 40, taken_at: 1_000 };
        let mut guard = PanicGuard::default();
        guard.begin("v1");
        guard.restoring = Some(mark.clone());
        assert_eq!(guard.panicked("boom"), Blame::Restore { seq: 40, panics: 1 });
        assert!(!guard.drops(&mark), "restored once more");
        guard.begin("v1");
        guard.restoring = Some(mark.clone());
        assert_eq!(guard.panicked("boom"), Blame::Restore { seq: 40, panics: 2 });
        assert!(guard.drops(&mark));
        let later = SnapshotMark { taken_at: 1_005, ..mark.clone() };
        assert!(!guard.drops(&later), "a snapshot taken since is another one");
        assert_eq!(guard.panics_on(m(40)), 0, "a restore is not a message");
    }

    #[test]
    fn a_dead_letter_id_names_the_unit_the_version_and_the_message() {
        let at = MessageMark { seq: 42, stored: Some(1_793_984_542_000_000_000) };
        assert_eq!(letter_id("detect:seq", "abc123", "VEJAS", at), "detect_seq:abc123:VEJAS:42:1793984542000000000");
        assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc124", "VEJAS", at));
        assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc123", "OTHER", at));
        let later = MessageMark { stored: Some(1_793_984_542_000_000_001), ..at };
        assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc123", "VEJAS", later));
        // a message whose delivery says no time
        assert_eq!(letter_id("detect:seq", "abc123", "VEJAS", MessageMark { seq: 42, stored: None }), "detect_seq:abc123:VEJAS:42");
        // a flow's, the same way (ADR-0015, Amendment E)
        assert_eq!(letter_id("flow:relay", "abc123", "VEJAS", at), "flow_relay:abc123:VEJAS:42:1793984542000000000");
        assert_ne!(letter_id("flow:relay", "abc123", "VEJAS", at), letter_id("detect:relay", "abc123", "VEJAS", at));
    }

    /// The guard a flow keeps across its attempts (ADR-0015, Amendment E):
    /// a panic is put down to the message in hand, and a second one on it
    /// makes it a dead letter.
    #[test]
    fn a_flow_guard_puts_a_panic_down_to_the_message_in_hand() {
        let mut guard = MessageGuard::default();
        guard.begin("v1");
        assert_eq!(guard.panicked("boom"), None, "nothing in hand");
        guard.take(m(3), None);
        guard.put_down();
        assert_eq!(guard.panicked("boom"), None, "put down before the panic");
        assert_eq!(guard.panics_on(m(3)), 0);

        guard.take(m(3), None);
        assert_eq!(guard.panicked("boom"), Some((3, 1)));
        assert_eq!(guard.in_hand, None, "the slot is read once");
        // the restart: the same version keeps it, and it runs alone again
        guard.begin("v1");
        assert_eq!(guard.panics_on(m(3)), 1);
        guard.take(m(3), None);
        assert_eq!(guard.panicked("boom again"), Some((3, 2)));
        guard.begin("v1");
        assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT, "a dead letter at its next delivery");
        assert_eq!(guard.text_of(3), "boom again");

        // a message that panicked once and then ran alone with no panic
        guard.take(m(5), None);
        guard.panicked("boom");
        guard.begin("v1");
        guard.take(m(5), None);
        guard.passed(m(5));
        assert_eq!(guard.panics_on(m(5)), 0, "it was not that message");
        assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT, "the other one is kept");

        // a reload, or a promote: the new version gets two tries of its own
        guard.take(m(6), None);
        guard.panicked("boom");
        guard.begin("v2");
        assert_eq!(guard.in_hand, None);
        assert_eq!(guard.panics_on(m(6)), 0);
        // a supervisor started again starts with none
        assert_eq!(MessageGuard::default().panics_on(m(6)), 0);
    }

    #[test]
    fn a_background_loop_starts_again_after_a_panic() {
        let (tx, rx) = std::sync::mpsc::channel();
        let runs = AtomicU64::new(0);
        background("test-loop", move || {
            let n = runs.fetch_add(1, Ordering::SeqCst);
            tx.send(n).unwrap();
            if n == 0 {
                panic!("no thread to give");
            }
        });
        let timeout = Duration::from_secs(10);
        assert_eq!(rx.recv_timeout(timeout), Ok(0));
        assert_eq!(rx.recv_timeout(timeout), Ok(1), "the loop came back");
    }

    #[test]
    fn a_slot_comes_back_when_its_thread_panics() {
        let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let slot = connectors::Slot::try_take(&open, 1).unwrap();
        assert!(connectors::Slot::try_take(&open, 1).is_none(), "the bound holds");
        let _ = thread::spawn(move || {
            let _slot = slot;
            panic!("in the handler");
        })
        .join();
        assert!(connectors::Slot::try_take(&open, 1).is_some(), "the slot came back");
    }
}

#[cfg(test)]
mod reload_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Wait until `done` holds, 10 s at most.
    fn until(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "{what}: not within 10 s");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// One reload at a time: what a reload runs counts itself in `running`,
    /// which must be 0 as it starts, and numbers itself from `runs`.
    fn counted(running: &AtomicUsize, runs: &AtomicUsize, hold: impl Fn()) -> Counts {
        assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0, "another reload runs");
        let n = runs.fetch_add(1, Ordering::SeqCst) + 1;
        hold();
        running.fetch_sub(1, Ordering::SeqCst);
        (n, 0, 0)
    }

    /// The reloads asked while one runs wait for it, then run as one reload,
    /// whose answer each of them gets.
    #[test]
    fn the_reloads_asked_while_one_runs_run_once_after_it() {
        let reloads = Reloads::new();
        let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
        thread::scope(|s| {
            let first = s.spawn(|| {
                reloads.reload(|| {
                    counted(&running, &runs, || {
                        while !let_go.load(Ordering::SeqCst) {
                            thread::sleep(Duration::from_millis(1));
                        }
                    })
                })
            });
            until("the first reload runs", || runs.load(Ordering::SeqCst) == 1);
            let asks: Vec<_> = (0..8)
                .map(|_| s.spawn(|| reloads.reload(|| counted(&running, &runs, || thread::sleep(Duration::from_millis(20))))))
                .collect();
            until("eight reloads wait", || reloads.turns().waiting == 8);
            let_go.store(true, Ordering::SeqCst);
            assert_eq!(first.join().unwrap(), (1, 0, 0));
            for ask in asks {
                assert_eq!(ask.join().unwrap(), (2, 0, 0), "the answer of the reload that started after the ask");
            }
        });
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        // asked once nothing runs: it runs at once, a reload of its own
        assert_eq!(reloads.reload(|| counted(&running, &runs, || ())), (3, 0, 0));
    }

    /// A reload that fails fails each caller that waited for it, with its
    /// message, and the next reload runs.
    #[test]
    fn a_reload_that_fails_fails_its_callers_and_the_next_runs() {
        let reloads = Reloads::new();
        let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
        thread::scope(|s| {
            let first = s.spawn(|| {
                reloads.reload(|| {
                    counted(&running, &runs, || {
                        while !let_go.load(Ordering::SeqCst) {
                            thread::sleep(Duration::from_millis(1));
                        }
                    })
                })
            });
            until("the first reload runs", || runs.load(Ordering::SeqCst) == 1);
            // the reload these two wait for is the second, which fails
            let asks: Vec<_> = (0..2)
                .map(|_| {
                    s.spawn(|| {
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            reloads.reload(|| {
                                runs.fetch_add(1, Ordering::SeqCst);
                                panic!("a test reload fails")
                            })
                        }))
                        .map_err(|unwound| unwound.downcast_ref::<String>().cloned().unwrap_or_default())
                    })
                })
                .collect();
            until("two reloads wait", || reloads.turns().waiting == 2);
            let_go.store(true, Ordering::SeqCst);
            assert_eq!(first.join().unwrap(), (1, 0, 0));
            for ask in asks {
                let text = ask.join().unwrap().expect_err("the reload it waited for failed");
                assert!(text.contains("a test reload fails"), "{text}");
            }
        });
        assert_eq!(runs.load(Ordering::SeqCst), 2, "one reload ran for the two");
        assert_eq!(reloads.reload(|| (7, 0, 0)), (7, 0, 0), "the turn ended with the failure");
    }

    /// A restart of one unit runs alone: while a reload runs it waits, a
    /// reload asked while it runs waits for it, and its turn ends when it
    /// fails.
    #[test]
    fn a_restart_runs_alone() {
        let reloads = Reloads::new();
        let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
        thread::scope(|s| {
            let restart = s.spawn(|| {
                reloads.alone(|| {
                    counted(&running, &runs, || {
                        while !let_go.load(Ordering::SeqCst) {
                            thread::sleep(Duration::from_millis(1));
                        }
                    })
                })
            });
            until("the restart runs", || runs.load(Ordering::SeqCst) == 1);
            let reload = s.spawn(|| reloads.reload(|| counted(&running, &runs, || ())));
            let other = s.spawn(|| reloads.alone(|| counted(&running, &runs, || ())));
            until("a reload and a restart wait", || reloads.turns().waiting == 2);
            let_go.store(true, Ordering::SeqCst);
            assert_eq!(restart.join().unwrap(), (1, 0, 0));
            reload.join().unwrap();
            other.join().unwrap();
        });
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reloads.alone(|| panic!("a test restart fails"))));
        assert!(failed.is_err());
        assert_eq!(reloads.alone(|| 5), 5, "the turn ended with the failure");
    }

    /// The threads of this process named `name`.
    fn threads_named(name: &str) -> usize {
        fs::read_dir("/proc/self/task")
            .unwrap()
            .flatten()
            .filter(|task| fs::read_to_string(task.path().join("comm")).is_ok_and(|comm| comm.trim_end() == name))
            .count()
    }

    fn state(status: &str) -> ProcState {
        ProcState {
            status: status.into(),
            restarts: 0,
            started_at: None,
            last_error: None,
            hold: None,
            consumer: None,
            waiting: None,
        }
    }

    /// The spec of a unit whose file is not there, under `root`: its
    /// attempts fail before any connection, and its supervisor waits on its
    /// backoff between them, `restarting`.
    fn missing(root: &Path, name: &str, kind: Kind) -> Spec {
        let file = name.rsplit(':').next().unwrap();
        let dir = if matches!(kind, Kind::Flow) { "flows" } else { "connectors" };
        Spec { name: name.into(), path: root.join(dir).join(format!("{file}.vjs")), pkg: "default".into(), kind, mtime: 0 }
    }

    /// A unit's run in the hands of a supervisor, listed in the registry and
    /// among the supervisors: it ends when the guard it comes with drops.
    fn running(registry: &Registry, spec: Spec) -> (Arc<Handle>, Exits) {
        let handle = Arc::new(Handle {
            spec,
            state: Mutex::new(state("running")),
            stop: AtomicBool::new(false),
            release: Ask::default(),
            probe_now: Ask::default(),
            holds: AtomicU64::new(0),
            exited: Exited::default(),
        });
        registry.lock().unwrap().insert(handle.spec.name.clone(), handle.clone());
        supervisors().entry(reads(&handle.spec)).or_default().push(handle.clone());
        (handle.clone(), Exits(handle))
    }

    fn status_of(handle: &Handle) -> String {
        handle.state.lock().unwrap().status.clone()
    }

    fn temp_root(what: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vejas-{what}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("connectors")).unwrap();
        fs::create_dir_all(root.join("flows")).unwrap();
        root
    }

    /// A start returns at once and stops the run it replaces. Its unit takes
    /// nothing until that run has ended, however long it lasts, and says it
    /// waits, in the topology too.
    #[test]
    fn a_start_returns_at_once_and_its_unit_waits_for_the_run_it_replaces() {
        let root = temp_root("replace");
        let spec = missing(&root, "connector:rsup1", Kind::Connector);
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let (first, first_ends) = running(&registry, spec.clone());

        let asked = Instant::now();
        start_proc(&registry, spec.clone(), &root);
        assert!(asked.elapsed() < Duration::from_millis(500), "the start returns at once: {:?}", asked.elapsed());
        assert!(first.stop.load(Ordering::SeqCst), "the run replaced is stopped");
        let second = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        assert!(!Arc::ptr_eq(&first, &second), "the registry holds the new run");
        until("the new run waits", || status_of(&second) == "waiting");
        let shown = topology_json(&registry);
        let entry = &shown["connectors"][0];
        assert_eq!(entry["status"], "waiting", "{shown}");
        assert_eq!(entry["waiting"]["reason"], "the run it replaces has not ended", "{shown}");
        assert!(entry["waiting"]["since"].as_u64().is_some_and(|since| since + 5 >= now_secs()), "{shown}");
        // past the log's first second, and still waiting
        thread::sleep(Duration::from_millis(1500));
        assert_eq!(status_of(&second), "waiting");
        assert_eq!(second.state.lock().unwrap().restarts, 0, "it has taken nothing");

        drop(first_ends);
        until("the new run starts once the run before has ended", || status_of(&second) == "restarting");
        assert_eq!(second.state.lock().unwrap().waiting, None);
        assert_eq!(topology_json(&registry)["connectors"][0]["waiting"], Value::Null);
        second.stop.store(true, Ordering::SeqCst);
        assert!(second.exited.within(Duration::from_secs(5)));
        until("no thread runs the unit", || threads_named(&spec.name) == 0);
        let _ = fs::remove_dir_all(&root);
    }

    /// A unit whose file was renamed onto the durable consumer of another,
    /// stopped as its file went, waits for that unit's run to end.
    #[test]
    fn a_unit_on_the_durable_of_a_stopped_run_waits_for_it() {
        let root = temp_root("rename");
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let (before, before_ends) = running(&registry, missing(&root, "flow:rsup4.a", Kind::Flow));
        // the file went: the reload stops its unit
        before.stop.store(true, Ordering::SeqCst);
        let renamed = missing(&root, "flow:rsup4_a", Kind::Flow);
        assert_eq!(reads(&renamed), reads(&before.spec));
        start_proc(&registry, renamed.clone(), &root);
        let after = registry.lock().unwrap().get(&renamed.name).cloned().unwrap();
        until("the renamed unit waits", || status_of(&after) == "waiting");
        thread::sleep(Duration::from_millis(300));
        assert_eq!(status_of(&after), "waiting");
        drop(before_ends);
        until("the renamed unit starts", || status_of(&after) == "restarting");
        after.stop.store(true, Ordering::SeqCst);
        assert!(after.exited.within(Duration::from_secs(5)));
        let _ = fs::remove_dir_all(&root);
    }

    /// A unit whose file came back after its removal waits for the run the
    /// removal stopped: the reload that removed it did not wait for it.
    #[test]
    fn a_unit_whose_file_came_back_waits_for_the_run_its_removal_stopped() {
        let root = temp_root("readd");
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let spec = missing(&root, "flow:rsup7", Kind::Flow);
        let (removed, removed_ends) = running(&registry, spec.clone());
        // the file went: the reload stops its unit
        removed.stop.store(true, Ordering::SeqCst);
        // the file came back: the next reload starts the unit again
        start_proc(&registry, spec.clone(), &root);
        let back = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        assert!(!Arc::ptr_eq(&removed, &back), "the registry holds the new run");
        until("the unit waits", || status_of(&back) == "waiting");
        thread::sleep(Duration::from_millis(300));
        assert_eq!(status_of(&back), "waiting");
        drop(removed_ends);
        until("the unit starts once the run removed has ended", || status_of(&back) == "restarting");
        back.stop.store(true, Ordering::SeqCst);
        assert!(back.exited.within(Duration::from_secs(5)));
        let _ = fs::remove_dir_all(&root);
    }

    /// A unit stopped while it waits ends once the run before it has ended:
    /// the unit started after it waits for both.
    #[test]
    fn a_unit_stopped_while_it_waits_ends_after_the_run_before_it() {
        let root = temp_root("chain");
        let spec = missing(&root, "connector:rsup5", Kind::Connector);
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let (_first, first_ends) = running(&registry, spec.clone());
        start_proc(&registry, spec.clone(), &root);
        let second = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        until("the second run waits", || status_of(&second) == "waiting");
        start_proc(&registry, spec.clone(), &root);
        let third = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        assert!(second.stop.load(Ordering::SeqCst), "the second run is stopped");
        until("the third run waits", || status_of(&third) == "waiting");
        thread::sleep(Duration::from_millis(300));
        assert!(!second.exited.within(Duration::ZERO), "the second waits for the first, stopped as it is");
        assert_eq!(status_of(&third), "waiting");

        drop(first_ends);
        assert!(second.exited.within(Duration::from_secs(5)), "the second ends once the first has");
        assert_eq!(status_of(&second), "stopped", "it took nothing");
        until("the third starts", || status_of(&third) == "restarting");
        third.stop.store(true, Ordering::SeqCst);
        assert!(third.exited.within(Duration::from_secs(5)));
        until("no thread runs the unit", || threads_named(&spec.name) == 0);
        let _ = fs::remove_dir_all(&root);
    }

    /// Starts of a unit one after the other: each stops the run before it,
    /// and one supervisor is left, the one the registry holds.
    #[test]
    fn starts_one_after_the_other_leave_one_supervisor() {
        let root = temp_root("starts");
        let spec = missing(&root, "connector:rsup6", Kind::Connector);
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let held = || registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        start_proc(&registry, spec.clone(), &root);
        let first = held();
        until("the first run fails and waits", || status_of(&first) == "restarting");
        start_proc(&registry, spec.clone(), &root);
        start_proc(&registry, spec.clone(), &root);
        let third = held();
        assert!(first.stop.load(Ordering::SeqCst));
        assert!(first.exited.within(Duration::from_secs(5)), "its backoff ends on the stop");
        until("the last run starts", || status_of(&third) == "restarting");
        until("one thread runs the unit", || threads_named(&spec.name) == 1);
        assert_eq!(supervisors().get(&reads(&spec)).map(Vec::len), Some(1), "one supervisor reads its durable");
        third.stop.store(true, Ordering::SeqCst);
        assert!(third.exited.within(Duration::from_secs(5)));
        until("no thread runs the unit", || threads_named(&spec.name) == 0);
        assert!(!supervisors().contains_key(&reads(&spec)));
        let _ = fs::remove_dir_all(&root);
    }

    /// A unit refused at load takes the place of the run before it, which
    /// is stopped.
    #[test]
    fn a_refusal_stops_the_run_it_replaces() {
        let root = temp_root("refuse");
        let spec = missing(&root, "connector:rsup2", Kind::Connector);
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        start_proc(&registry, spec.clone(), &root);
        let first = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        until("the first run fails and waits", || status_of(&first) == "restarting");
        refuse_proc(&registry, spec.clone(), "a test refusal".into());
        assert!(first.stop.load(Ordering::SeqCst), "the run before is stopped");
        let refused = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
        assert_eq!(status_of(&refused), "failed");
        assert!(first.exited.within(Duration::from_secs(5)), "the run before ends");
        until("no thread runs the unit", || threads_named(&spec.name) == 0);
        let _ = fs::remove_dir_all(&root);
    }

    /// A supervisor's wait on its backoff ends on a stop of its unit.
    #[test]
    fn a_backoff_ends_on_a_stop() {
        let handle = Handle {
            spec: Spec {
                name: "connector:rsup3".into(),
                path: PathBuf::from("connectors/rsup3.vjs"),
                pkg: "default".into(),
                kind: Kind::Connector,
                mtime: 0,
            },
            state: Mutex::new(state("restarting")),
            stop: AtomicBool::new(false),
            release: Ask::default(),
            probe_now: Ask::default(),
            holds: AtomicU64::new(0),
            exited: Exited::default(),
        };
        let began = Instant::now();
        thread::scope(|s| {
            s.spawn(|| {
                thread::sleep(Duration::from_millis(100));
                handle.stop.store(true, Ordering::SeqCst);
            });
            sleep_unless_stopped(&handle, Duration::from_secs(30));
        });
        assert!(began.elapsed() < Duration::from_secs(2), "{:?}", began.elapsed());
    }

    /// A helper thread of an attempt, a detect unit's reader, is told to
    /// stop and has ended once the attempt lets it go: it pulls nothing
    /// once the attempt is over.
    #[test]
    fn a_helper_thread_has_ended_once_its_attempt_lets_it_go() {
        let stop = Arc::new(AtomicBool::new(false));
        let pulls = Arc::new(AtomicU64::new(0));
        let (asked, counted) = (stop.clone(), pulls.clone());
        let reader = thread::spawn(move || {
            while !asked.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }
            // its last round, which ends after the stop
            thread::sleep(Duration::from_millis(300));
            counted.fetch_add(1, Ordering::SeqCst);
        });
        drop(Joined(stop.clone(), Some(reader)));
        assert!(stop.load(Ordering::SeqCst), "told to stop");
        assert_eq!(pulls.load(Ordering::SeqCst), 1, "its last round has ended");
    }
}

#[cfg(test)]
mod call_budget_tests {
    use super::*;

    #[test]
    fn a_call_takes_at_most_its_code() {
        let most = "x".repeat(CODE_MAX);
        assert_eq!(code_within("the candidate", &most), Ok(()));
        let e = code_within("the candidate", &(most + "x")).unwrap_err();
        assert_eq!(e, format!("the candidate holds {} bytes, and a call takes at most 1024 KiB of code", CODE_MAX + 1));
    }

    #[test]
    fn a_call_shows_its_results_within_its_bound() {
        let result = json!({"seq": 1, "after": {"emits": ["x".repeat(100)]}});
        let size = budget::json_len(&result, usize::MAX).unwrap();
        let mut left = size + 10;
        assert_eq!(&*shown_within(result.clone(), &mut left, || json!({"seq": 1})).text, result.to_string());
        assert_eq!(left, 10, "what it showed is taken from what is left");
        let cut = shown_within(result, &mut left, || json!({"seq": 1, "changed": true}));
        let cut: Value = serde_json::from_str(&cut.text).unwrap();
        assert_eq!((cut["seq"].clone(), cut["changed"].clone()), (json!(1), json!(true)));
        assert!(cut["cut"].as_str().unwrap().contains("at most 64 MiB"), "{cut}");
        assert_eq!(left, 10, "a result cut takes nothing");
    }

    /// A canary that keeps nothing yet, running or stopped.
    fn a_canary(id: u64, running: bool) -> Canary {
        Canary {
            id,
            candidate_hash: String::new(),
            started_at: 0,
            running: Arc::new(AtomicBool::new(running)),
            total: Arc::default(),
            changed: Arc::default(),
            not_recorded: Arc::default(),
            results: VecDeque::new(),
            dropped: 0,
            stop_reason: Arc::default(),
        }
    }

    #[test]
    fn the_canaries_keep_their_last_results_within_their_bounds() {
        let row = |i: usize| ShownResult::of(json!({"seq": i, "text": "x".repeat(90)}), &record::shown(), json!({"seq": i}));
        let size = row(1).len();
        let seqs = |all: &Canaries, flow: &str| {
            let seq = |r: &Kept| serde_json::from_str::<Value>(&r.result.text).unwrap()["seq"].as_u64().unwrap();
            all.by_flow[flow].results.iter().map(seq).collect::<Vec<_>>()
        };
        let mut all = Canaries::default();
        all.start("a".into(), a_canary(1, true));
        for i in 1..=5 {
            all.keep("a", 1, row(i), 3, usize::MAX);
        }
        assert_eq!(seqs(&all, "a"), [3, 4, 5], "the last rows");
        assert_eq!((all.by_flow["a"].dropped, all.kept), (0, 3 * size), "a ring past its rows drops nothing");
        // all rings within the bytes: a stopped canary's results go first,
        // oldest first, then a running one's, oldest first
        all.start("b".into(), a_canary(2, false));
        all.keep("b", 2, row(6), 100, 5 * size);
        all.keep("b", 2, row(7), 100, 5 * size);
        all.start("c".into(), a_canary(3, true));
        all.keep("c", 3, row(8), 100, 5 * size);
        assert_eq!((seqs(&all, "a"), seqs(&all, "b"), seqs(&all, "c")), (vec![3, 4, 5], vec![7], vec![8]));
        assert_eq!((all.by_flow["a"].dropped, all.by_flow["b"].dropped, all.kept), (0, 1, 5 * size));
        all.keep("c", 3, row(9), 100, 4 * size);
        assert_eq!((seqs(&all, "a"), seqs(&all, "b"), seqs(&all, "c")), (vec![4, 5], vec![], vec![8, 9]));
        let dropped = |all: &Canaries| ["a", "b", "c"].map(|f| all.by_flow[f].dropped);
        assert_eq!((dropped(&all), all.kept), ([1, 2, 0], 4 * size));
        // a canary started again on a flow lets go of what the one before
        // kept, and the thread of the one before keeps nothing more
        all.start("c".into(), a_canary(4, true));
        assert_eq!(all.kept, 2 * size);
        all.keep("c", 3, row(10), 100, usize::MAX);
        assert!(seqs(&all, "c").is_empty());
        assert_eq!(all.kept, 2 * size);
    }

    /// A list of `n` zeros, which takes 16 times its JSON as values.
    fn zeros(n: usize) -> Value {
        Value::Array(vec![json!(0); n])
    }

    #[test]
    fn a_shown_run_gives_its_emits_as_the_run_left_them() {
        // the run reads a list of 2^16 numbers and emits it: what the shown
        // run gives holds no more than the run held
        let event = json!({"l": zeros(1 << 16)});
        let size = budget::measure(&event["l"], usize::MAX).0;
        let prog = vjs::parse("source \"vx.moved\"\nemit \"vx.out\", {l: event.l}\n").unwrap();
        let root = std::env::temp_dir();
        let (ran, _, run) = budget::held_while(|| {
            vjs::run_with(&prog, &event, serde_json::Map::new(), &mut vjs::Engine::shadow(root.clone(), String::new()))
        });
        assert!(ran.is_ok());
        drop(ran);
        let (out, _, shown) =
            budget::held_while(|| shadow_emits(&prog, &event, &root, "", None, &mut budget::Call::default()));
        assert_eq!(out["emits"][0]["payload"]["l"], event["l"]);
        assert!(shown < run + size / 2, "the run held {run} bytes at most, and its shown run {shown}: a list is {size}");
    }

    #[test]
    fn a_result_takes_the_emits_of_its_runs_as_they_are() {
        let emits = || json!({"emits": [{"subject": "vx.out", "payload": {"l": zeros(1 << 16)}}], "error": null});
        let (before, after) = (emits(), emits());
        let size = budget::measure(&before, usize::MAX).0;
        let (result, _, most) = budget::held_while(|| run_result(json!({"seq": 1}), before, after, false, vec![]));
        assert_eq!(result["after"]["emits"][0]["payload"]["l"].as_array().map(Vec::len), Some(1 << 16));
        assert!(most < size / 4, "{most} bytes more at most, for two runs' emits of {size} bytes each");
    }

    #[test]
    fn an_answer_is_masked_as_the_masks_stand_when_it_is_written() {
        let later = "Ans-handed-later-5582";
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
        let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1}));
        assert!(kept.text.contains(later), "no store handed it out yet");
        crate::secrets::hand_out(later);
        let answer = answer_with(json!({"events": 1}), vec![kept]);
        assert!(!answer.contains(later), "{answer}");
    }

    #[test]
    fn a_result_is_kept_as_its_text_and_its_values_are_held_once_on_the_way() {
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"l": zeros(1 << 16)}}]}});
        let size = budget::measure(&result, usize::MAX).0;
        let json = budget::json_len(&result, usize::MAX).unwrap();
        let scrub = record::shown();
        let (kept, held, most) = budget::held_while(|| ShownResult::of(result, &scrub, json!({"seq": 1})));
        assert_eq!(kept.len(), json);
        // the values went, and its text stays: 16 times less
        assert!(held < json as isize - size as isize + 4096, "held {held} more bytes, for {json} of JSON and {size} of values");
        // masked, then written: the payload is never held twice
        assert!(most < size / 2, "{most} bytes more at most, for {size} of values");
    }

    #[test]
    fn an_answer_written_from_texts_is_the_answer_its_values_gave() {
        let handed = "Q7#zk-answer-9031";
        crate::secrets::hand_out(handed);
        let scrub = record::shown();
        let results = [
            json!({"seq": 1, "subject": format!("vx.a.{handed}"), "preview": "{\"k\":1}",
                   "before": {"emits": [], "error": null},
                   "after": {"emits": [{"subject": "vx.b", "payload": {"k": handed, "n": [1.5, -2, "x"]}}], "error": null},
                   "changed": true, "hidden": ["password"]}),
            json!({"seq": 2, "subject": "vx.a", "changed": false, "cut": "the call shows at most 64 MiB"}),
        ];
        let head = json!({"file": "flows/a.vjs", "events": 2, "changed": 1, "not_recorded": 0,
                          "stopped": "steps", "subject": format!("vx.{handed}")});
        let texts: Vec<ShownResult> = results.iter().map(|r| ShownResult::of(r.clone(), &scrub, json!({}))).collect();
        let mut whole = head.clone();
        whole["results"] = Value::Array(results.to_vec());
        let written = answer_of(head, &texts, &scrub, usize::MAX);
        assert_eq!(written, as_shown_with(whole, &scrub).to_string());
        assert!(!written.contains(handed), "{written}");
    }

    #[test]
    fn a_result_kept_before_a_value_was_handed_out_is_masked_when_it_is_shown() {
        let later = "Lt9-handed-later-4471";
        let mut all = Canaries::default();
        all.start("flow:late".into(), a_canary(1, true));
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
        all.keep("flow:late", 1, ShownResult::of(result, &record::shown(), json!({"seq": 1})), 10, usize::MAX);
        let before = all.kept;
        let all = Mutex::new(all);
        assert!(canary_status(&all, "flow:late", &record::shown(), usize::MAX).contains(later), "no store handed it out yet");
        crate::secrets::hand_out(later);
        let read = canary_status(&all, "flow:late", &record::shown(), usize::MAX);
        assert!(!read.contains(later), "{read}");
        let all = all.into_inner().unwrap();
        // kept at its new size, and counted so
        let now = all.by_flow["flow:late"].results[0].result.len();
        assert!(now < before, "{now} bytes, from {before}");
        assert_eq!((all.kept, all.by_flow["flow:late"].results[0].bytes), (now, now));
    }

    #[test]
    fn the_results_masked_again_stay_within_the_bound_of_the_canaries() {
        // four bytes shown as `<secret>`, eight: each result grows when the
        // masks learn of them
        let short = "Rv5%";
        let result = |seq: u64| json!({"seq": seq, "after": {"emits": [{"subject": "vx.out", "payload": {"k": vec![short; 50]}}]}});
        let mut all = Canaries::default();
        all.start("flow:grows".into(), a_canary(1, true));
        let size = ShownResult::of(result(1), &record::shown(), json!({"seq": 1})).len();
        for seq in 1..=3 {
            all.keep("flow:grows", 1, ShownResult::of(result(seq), &record::shown(), json!({"seq": seq})), 10, 3 * size);
        }
        assert_eq!((all.kept, all.by_flow["flow:grows"].dropped), (3 * size, 0));
        crate::secrets::hand_out(short);
        let all = Mutex::new(all);
        let read: Value = serde_json::from_str(&canary_status(&all, "flow:grows", &record::shown(), 3 * size)).unwrap();
        let all = all.into_inner().unwrap();
        // the oldest went: the two newest, masked, take more than three did
        assert!(all.kept <= 3 * size, "{} bytes kept, past {}", all.kept, 3 * size);
        assert_eq!(read["dropped"], 1, "{read}");
        assert_eq!(read["results"].as_array().map(|r| r.iter().map(|r| r["seq"].clone()).collect::<Vec<_>>()), Some(vec![json!(3), json!(2)]));
    }

    #[test]
    fn a_result_that_cannot_be_read_back_to_be_masked_again_is_withheld() {
        let later = "Wh8-withheld-6620";
        // a text no reader takes back: 129 lists deep
        let deep = format!("{}\"{later}\"{}", "[".repeat(129), "]".repeat(129));
        let kept = ShownResult {
            text: format!("{{\"seq\":1,\"deep\":{deep}}}").into(),
            masks: record::shown().generation(),
            brief: json!({"seq": 1, "changed": true}),
        };
        crate::secrets::hand_out(later);
        let again = kept.again(&record::shown()).expect("the masks moved");
        assert!(!again.text.contains(later), "{}", again.text);
        // its brief in its place, for good: the text it had is gone
        let shown: Value = serde_json::from_str(&again.text).unwrap();
        assert_eq!((shown["seq"].clone(), shown["changed"].clone(), shown.get("deep")), (json!(1), json!(true), None));
        assert!(shown["withheld"].as_str().is_some_and(|why| why.contains("could not be read again")), "{shown}");
    }

    #[test]
    fn a_value_handed_out_later_that_holds_one_masked_before_goes_whole() {
        let first = "Ov7aKnownFirst1234";
        crate::secrets::hand_out(first);
        let later = format!("PreZebra4471{first}PostZebra9902");
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"conn": later}}]}});
        let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1}));
        assert!(kept.text.contains("PreZebra4471<secret>PostZebra9902"), "{}", kept.text);
        crate::secrets::hand_out(&later);
        let again = kept.again(&record::shown()).expect("the masks moved");
        assert!(!again.text.contains("Zebra"), "{}", again.text);
    }

    #[test]
    fn a_result_masked_again_reads_as_one_masked_once_with_the_masks_as_they_stand() {
        let first = "Rp5-first-value-8812";
        let later = "Rp5-later-value-3307";
        crate::secrets::hand_out(first);
        let payload = json!({first: "kept", "note": format!("{first} then {later}"), "q": "user=bob&password=Hunter2x"});
        let options = json!({"headers": {first: "kept", "authorization": "Bearer x"}});
        let emit = json!({"subject": "vx.out", "payload": payload, "options": options});
        let result = json!({"seq": 1, "preview": format!("the key {first} was rotated"), "after": {"emits": [emit]}});
        let kept = ShownResult::of(result.clone(), &record::shown(), json!({"seq": 1}));
        crate::secrets::hand_out(later);
        let scrub = record::shown();
        let again = kept.again(&scrub).expect("the masks moved");
        // `<secret>` as the first masks wrote it reads as no name
        assert_eq!(&*again.text, as_shown_with(result, &scrub).to_string());
        assert!(!again.text.contains(later), "{}", again.text);
    }

    #[test]
    fn a_result_that_may_hold_no_value_handed_out_since_is_not_read_again() {
        let kept = ShownResult::of(json!({"seq": 1}), &record::shown(), json!({"seq": 1}));
        crate::secrets::hand_out("Nr8-elsewhere-5561");
        let read = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = std::rc::Rc::clone(&read);
        MASKING.with(|masking| *masking.borrow_mut() = Some(Box::new(move || seen.set(true))));
        let again = kept.again(&record::shown());
        MASKING.with(|masking| *masking.borrow_mut() = None);
        let again = again.expect("the masks moved");
        assert!(Arc::ptr_eq(&again.text, &kept.text) && !read.get(), "read again: {}", again.text);
    }

    #[test]
    fn a_result_masked_again_goes_back_only_where_its_text_still_is() {
        let mut all = Canaries::default();
        all.start("flow:back".into(), a_canary(1, true));
        let kept = ShownResult::of(json!({"seq": 1, "n": 1}), &record::shown(), json!({"seq": 1}));
        all.keep("flow:back", 1, kept.clone(), 10, usize::MAX);
        let (_, taken) = all.status("flow:back").unwrap();
        let place = taken[0].0;
        let first = ShownResult::of(json!({"seq": 1, "n": "first"}), &record::shown(), json!({"seq": 1}));
        let second = ShownResult::of(json!({"seq": 1, "n": "the second, longer"}), &record::shown(), json!({"seq": 1}));
        all.put_back("flow:back", vec![(place, Arc::clone(&kept.text), first.clone())], usize::MAX);
        // a read that took the result out before the first put it back
        all.put_back("flow:back", vec![(place, Arc::clone(&kept.text), second)], usize::MAX);
        let now = &all.by_flow["flow:back"].results[0];
        assert!(Arc::ptr_eq(&now.result.text, &first.text), "{}", now.result.text);
        assert_eq!((all.kept, now.bytes), (first.len(), first.len()));
    }

    #[test]
    fn a_result_kept_while_a_read_masks_is_masked_as_the_read_masks() {
        let later = "Kw4-kept-meanwhile-7120";
        let all: &'static Mutex<Canaries> = Box::leak(Box::new(Mutex::new(Canaries::default())));
        let result = |seq: u64| json!({"seq": seq, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
        let older = record::shown();
        {
            let mut all = all.lock().unwrap();
            all.start("flow:meanwhile".into(), a_canary(1, true));
            all.keep("flow:meanwhile", 1, ShownResult::of(result(1), &older, json!({"seq": 1})), 10, usize::MAX);
        }
        let meanwhile = ShownResult::of(result(2), &older, json!({"seq": 2}));
        crate::secrets::hand_out(later);
        // the canary's thread keeps its next result, masked before the value
        // was handed out, while the read masks the first again
        MASKING.with(|masking| {
            *masking.borrow_mut() = Some(Box::new(move || {
                if let Ok(mut all) = all.try_lock() {
                    all.keep("flow:meanwhile", 1, meanwhile.clone(), 10, usize::MAX);
                }
            }))
        });
        let read = canary_status(all, "flow:meanwhile", &record::shown(), usize::MAX);
        MASKING.with(|masking| *masking.borrow_mut() = None);
        assert!(read.contains("\"seq\":2") && !read.contains(later), "{read}");
    }

    #[test]
    fn a_status_read_masks_again_outside_the_lock_of_the_canaries() {
        let later = "Lk2-masked-outside-3391";
        let all: &'static Mutex<Canaries> = Box::leak(Box::new(Mutex::new(Canaries::default())));
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
        {
            let mut all = all.lock().unwrap();
            all.start("flow:lock".into(), a_canary(1, true));
            all.keep("flow:lock", 1, ShownResult::of(result, &record::shown(), json!({"seq": 1})), 10, usize::MAX);
        }
        crate::secrets::hand_out(later);
        let free = std::rc::Rc::new(std::cell::Cell::new(None));
        let seen = std::rc::Rc::clone(&free);
        MASKING.with(|masking| *masking.borrow_mut() = Some(Box::new(move || seen.set(Some(all.try_lock().is_ok())))));
        let read = canary_status(all, "flow:lock", &record::shown(), usize::MAX);
        MASKING.with(|masking| *masking.borrow_mut() = None);
        assert!(!read.contains(later), "{read}");
        assert_eq!(free.get(), Some(true), "the lock was free while the result was masked again");
    }

    #[test]
    fn an_answer_is_measured_again_once_its_results_are_masked_again() {
        // four bytes shown as `<secret>`, eight
        let short = "Gw7%";
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"k": vec![short; 50]}}]}});
        let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1, "changed": true}));
        let bound = kept.len();
        let fits: Value = serde_json::from_str(&answer_of(json!({"events": 1}), &[kept.clone()], &record::shown(), bound)).unwrap();
        assert_eq!(fits["results"][0]["after"]["emits"][0]["payload"]["k"][0], short, "{fits}");
        crate::secrets::hand_out(short);
        let scrub = record::shown();
        let again = kept.again(&scrub).expect("the masks moved");
        assert!(again.len() > bound, "{} bytes, from {bound}", again.len());
        let answer: Value = serde_json::from_str(&answer_of(json!({"events": 1}), &[again], &scrub, bound)).unwrap();
        let shown = &answer["results"][0];
        assert_eq!((shown["seq"].clone(), shown["changed"].clone()), (json!(1), json!(true)), "{answer}");
        assert!(shown["cut"].as_str().is_some_and(|why| why.contains("at most 64 MiB")), "{answer}");
    }

    #[test]
    fn a_result_its_masks_take_past_what_is_left_is_cut() {
        // five bytes shown as `<secret>`, eight
        let short = "Zk4#m";
        crate::secrets::hand_out(short);
        let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"k": short}}]}});
        let mut left = budget::json_len(&result, usize::MAX).unwrap();
        let shown = shown_within(result, &mut left, || json!({"seq": 1}));
        assert!(shown.text.contains("\"cut\":") && !shown.text.contains(short), "{}", shown.text);
    }

    #[test]
    fn the_canaries_run_two_at_once_and_a_thread_ended_gives_its_place_back() {
        let mut all = Canaries::default();
        assert_eq!(canaries_at_once(None), Ok(CANARIES_DEFAULT));
        assert_eq!(CANARIES_DEFAULT, 2);
        assert!(all.place(2) && all.place(2), "two places");
        assert!(!all.place(2), "a third canary");
        assert_eq!(all.live, 2, "a canary refused takes no place");
        all.leave();
        assert!(all.place(2), "the place of a thread that ended");
        assert!(!all.place(2));
        assert!(all.place(3), "a third place when three run at once");
        // the refusal says what bounds it and that nothing waits
        let why = canaries_refusal(2);
        assert!(why.contains("at most 2 canaries run at once (VEJAS_CANARIES)") && why.contains("nothing waits"), "{why}");
        assert!(canaries_refusal(1).contains("at most 1 canary runs at once"), "{}", canaries_refusal(1));
    }

    #[test]
    fn a_canary_the_bus_refuses_a_reader_stops_and_says_why() {
        let canary = a_canary(1, true);
        refused_a_reader(&canary.running, &canary.stop_reason, "stream not found");
        assert!(!canary.running.load(Ordering::SeqCst), "it stops");
        let why = canary.stop_reason.lock().unwrap().clone();
        assert_eq!(why.as_deref(), Some("the bus refused the canary its reader: stream not found"));
        // stopped, its results go before a running canary's
        let mut all = Canaries::default();
        all.start("a".into(), a_canary(2, true));
        all.keep("a", 2, ShownResult::of(json!({"seq": 1}), &record::shown(), json!({"seq": 1})), 10, usize::MAX);
        all.start("b".into(), canary);
        all.keep("b", 1, ShownResult::of(json!({"seq": 2}), &record::shown(), json!({"seq": 2})), 10, usize::MAX);
        assert_eq!(all.first_to_go().as_deref(), Some("b"));
    }

    #[test]
    fn a_canary_that_lost_its_reader_stops_and_says_why() {
        let canary = a_canary(1, true);
        lost_its_reader(&canary.running, &canary.stop_reason, "consumer gone: consumer not found");
        assert!(!canary.running.load(Ordering::SeqCst), "it stops");
        let why = canary.stop_reason.lock().unwrap().clone();
        assert_eq!(why.as_deref(), Some("the canary lost its reader: consumer gone: consumer not found"));
    }

    #[test]
    fn the_canaries_at_once_are_a_whole_number_from_1_to_64() {
        assert_eq!(canaries_at_once(Some("")), Ok(2));
        assert_eq!(canaries_at_once(Some("1")), Ok(1));
        assert_eq!(canaries_at_once(Some("64")), Ok(64));
        for bad in ["0", "65", "abc", "+2", " 2", "2 ", "-1", "1.5", "99999999999999999999999"] {
            let why = canaries_at_once(Some(bad)).expect_err(bad);
            assert!(why.starts_with(&format!("VEJAS_CANARIES is {bad:?}: ")), "{why}");
            assert!(why.contains("from 1 to 64") && why.ends_with("Refusing to start."), "{why}");
        }
    }
}

#[cfg(test)]
mod language_tests {
    use super::LANGUAGE_VJS;

    /// The book's language reference is the text `vejas_language` serves every
    /// agent, word for word: a rule added to one only is a rule half the
    /// readers never see.
    #[test]
    fn the_book_shows_the_language_agents_read() {
        let book = include_str!("../../docs/book/src/reference/vejascript.md");
        let shown = book.split("```text\n").nth(1).and_then(|b| b.split("```").next());
        assert_eq!(
            shown.map(str::trim_end),
            Some(LANGUAGE_VJS.trim_end()),
            "docs/book/src/reference/vejascript.md and LANGUAGE_VJS differ"
        );
    }
}

#[cfg(test)]
mod sink_carriage_tests {
    use super::{refuse_what_no_sink_carries, run_api_flow, vjs, ApiCall};
    use serde_json::json;

    fn project(connectors: &[(&str, &str)]) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("vejas-carriage-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("connectors")).unwrap();
        for (name, manifest) in connectors {
            std::fs::write(root.join("connectors").join(format!("{name}.vjs")), manifest).unwrap();
        }
        root
    }

    /// A shadow run reads the envelope its message came with, masked as its
    /// event is (ADR-0042, point 5).
    #[test]
    fn a_shadow_run_reads_the_envelope_masked() {
        let mut hidden = Vec::new();
        let envelope = serde_json::json!({
            "subject": "vx.a", "key": "k-1", "time": 5, "id": null,
            "headers": {"Authorization": "Bearer s3cr3t", "x-correlation-id": "c-1"},
        });
        let read = super::shadow_envelope(&envelope, &super::record::shown(), &mut hidden);
        assert_ne!(read["headers"]["Authorization"], "Bearer s3cr3t", "{read}");
        assert_eq!(read["headers"]["x-correlation-id"], "c-1");
        assert_eq!(read["key"], "k-1");
        assert_eq!(hidden, vec!["envelope.headers.Authorization".to_string()]);
        let prog = vjs::parse("source \"vx.a\"\nemit \"vx.o\", {c: envelope.headers[\"x-correlation-id\"]}, {key: envelope.key}\n").unwrap();
        let shown = super::shadow_emits(
            &prog,
            &serde_json::json!({}),
            &std::env::temp_dir(),
            "default",
            Some(&read),
            &mut crate::budget::Call::default(),
        );
        assert_eq!(shown["emits"][0]["payload"], serde_json::json!({"c": "c-1"}), "{shown}");
        assert_eq!(shown["emits"][0]["options"], serde_json::json!({"key": "k-1"}), "{shown}");
    }

    /// A flow does not start when its emit sets what a sink of its project
    /// has no place for (ADR-0043, point 3), unless the sink says it takes
    /// the body alone.
    #[test]
    fn a_part_no_sink_carries_is_refused_at_load() {
        let root = project(&[
            ("to_broker", "driver \"mqtt-out\"\nSUBJECT = \"vx.iot.out\"\nBROKER = \"127.0.0.1:1883\"\n"),
            ("to_api", "driver \"http-out\"\nSUBJECT = \"api.out\"\nURL = \"http://127.0.0.1:1/\"\n"),
            ("to_chat", "driver \"slack-out\"\nSUBJECT = \"vx.chat\"\nOPTIONS = \"body\"\n"),
        ]);
        let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
        let e = refused("source \"vx.in\"\nemit \"vx.iot.out\", {}, {key: k}\n").unwrap_err();
        assert!(e.contains("line 2") && e.contains("the key of vx.iot.out") && e.contains("connector:to_broker (mqtt-out)"), "{e}");
        // http-out sends headers, and has no place for a key or a time
        assert!(refused("source \"vx.in\"\nemit \"vx.api.out\", {}, {headers: {h: 1}}\n").is_ok());
        let e = refused("source \"vx.in\"\nemit \"vx.api.out\", {}, {headers: {h: 1}, time: 5}\n").unwrap_err();
        assert!(e.contains("the time of vx.api.out"), "{e}");
        // computed options may set any part
        assert!(refused("source \"vx.in\"\nemit \"vx.api.out\", {}, meta\n").unwrap_err().contains("key and time"));
        // the body alone, knowingly
        assert!(refused("source \"vx.in\"\nemit \"vx.chat\", {}, {key: k}\n").is_ok());
        // no sink reads it, a subject computed at run time, no options
        assert!(refused("source \"vx.in\"\nemit \"vx.elsewhere\", {}, {key: k}\n").is_ok());
        assert!(refused("source \"vx.in\"\nemit f\"vx.iot.{x}\", {}, {key: k}\n").is_ok());
        assert!(refused("source \"vx.in\"\nemit \"vx.iot.out\", {}\n").is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A header an http-out sink would leave out, named in an emit's text,
    /// refuses the flow with the reason (ADR-0043, point 3): a credential
    /// the manifest does not forward, one the manifest sets, a framing one.
    #[test]
    fn a_header_http_out_leaves_out_is_refused_at_load() {
        let root = project(&[
            ("api", "driver \"http-out\"\nSUBJECT = \"vx.api\"\nURL = \"http://127.0.0.1:1/\"\nHEADERS = {\"X-Tenant\": secret(\"api/tenant\")}\n"),
            ("fwd", "driver \"http-out\"\nSUBJECT = \"vx.fwd\"\nURL = \"http://127.0.0.1:1/\"\nFORWARD_HEADERS = \"Authorization\"\n"),
        ]);
        let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
        let e = refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: {Authorization: f\"Bearer {t}\", eventType: \"e\"}}\n").unwrap_err();
        assert!(e.contains("line 2") && e.contains("the header Authorization of vx.api") && e.contains("FORWARD_HEADERS"), "{e}");
        assert!(!e.contains("eventType"), "{e}");
        let e = refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: {\"x-tenant\": \"t\", Host: \"h\"}}\n").unwrap_err();
        assert!(e.contains("the header x-tenant") && e.contains("its manifest") && e.contains("the header Host"), "{e}");
        // named in FORWARD_HEADERS, it goes; a computed headers doc is named on the hop
        assert!(refused("source \"vx.in\"\nemit \"vx.fwd\", {}, {headers: {Authorization: f\"Bearer {t}\"}}\n").is_ok());
        assert!(refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: envelope.headers}\n").is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The load check reads what a flow's services emit, a sink on its
    /// driver's default subject, and an exec sink by what its manifest says
    /// its command reads (ADR-0043, point 3).
    #[test]
    fn the_load_check_reads_services_default_subjects_and_exec_options() {
        let root = project(&[
            // no SUBJECT: it reads vx.slack.out
            ("chat", "driver \"slack-out\"\n"),
            ("kafka", "driver \"exec-sink\"\nSUBJECT = \"vx.kafka.out\"\nCMD = \"cat\"\nOPTIONS = \"key,headers\"\n"),
            ("plain", "driver \"exec-sink\"\nSUBJECT = \"vx.plain.out\"\nCMD = \"cat\"\n"),
        ]);
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("keyed.vjs"), "emit \"vx.plain.out\", {}, {key: \"k\"}\n").unwrap();
        std::fs::write(root.join("services").join("outer.vjs"), "invoke keyed(k: 1)\n").unwrap();
        let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
        let e = refused("source \"vx.in\"\nemit \"vx.slack.out\", {}, {key: k}\n").unwrap_err();
        assert!(e.contains("connector:chat (slack-out)") && e.contains("no place for"), "{e}");
        // exec: what OPTIONS names goes, the rest is refused, and the
        // refusal says how to declare it
        assert!(refused("source \"vx.in\"\nemit \"vx.kafka.out\", {}, {key: k, headers: {h: 1}}\n").is_ok());
        let e = refused("source \"vx.in\"\nemit \"vx.kafka.out\", {}, {time: 5}\n").unwrap_err();
        assert!(e.contains("the time of vx.kafka.out") && e.contains("name it in its OPTIONS"), "{e}");
        let e = refused("source \"vx.in\"\nemit \"vx.plain.out\", {}, {headers: {h: 1}}\n").unwrap_err();
        assert!(e.contains("connector:plain (exec-sink)") && e.contains("does not send"), "{e}");
        // a service's emit, two calls down
        let e = refused("source \"vx.in\"\ninvoke outer(k: 1)\n").unwrap_err();
        assert!(e.contains("service default:keyed, line 1") && e.contains("the key of vx.plain.out"), "{e}");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// An `api` flow refused at load does not run: its route answers 503 with
    /// the reason (ADR-0043, point 3).
    #[test]
    fn an_api_flow_refused_at_load_answers_503() {
        let root = project(&[("to_broker", "driver \"mqtt-out\"\nSUBJECT = \"vx.iot.out\"\nBROKER = \"127.0.0.1:1883\"\n")]);
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(root.join("flows").join("keyed_api.vjs"), "api \"POST /keyed\"\nemit \"vx.iot.out\", {}, {key: \"k\"}\nrespond 200, {}\n").unwrap();
        let call = ApiCall { body: b"{}".to_vec(), params: serde_json::Map::new(), headers: Vec::new(), request: json!({}) };
        let file = root.join("flows").join("keyed_api.vjs").display().to_string();
        let (code, out) = run_api_flow(&root, &file, call, "POST", None);
        assert_eq!(code, 503, "{out}");
        assert!(out.contains("does not start") && out.contains("the key of vx.iot.out"), "{out}");
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
mod bind_tests {
    use super::{beyond_loopback, DEFAULT_HTTP_ADDR};

    #[test]
    fn the_default_address_stays_on_this_machine() {
        assert!(!beyond_loopback(DEFAULT_HTTP_ADDR));
        assert!(!beyond_loopback("[::1]:8686"));
    }

    #[test]
    fn any_other_address_counts_as_reachable() {
        assert!(beyond_loopback("0.0.0.0:8686"));
        assert!(beyond_loopback("[::]:8686"));
        assert!(beyond_loopback("192.0.2.1:8686"));
        assert!(beyond_loopback("not an address"));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_program_is_stateful_when_it_has_a_sequence_window_or_join() {
        let threshold = "event Order:\n    id: int\n    total: float\n\nstream Big = Order\n    .where(total > 100.0)\n    .emit(id: id)\n";
        let program = varpulis_engine::Program::compile(threshold).unwrap();
        assert!(!program_is_stateful(&program), "a filter and an emit keep nothing");
        let lateral = "event SmbConnect:\n    host: str\n    target: str\n\nevent ServiceStart:\n    host: str\n\nstream Lateral = SmbConnect as smb\n    -> ServiceStart where host == smb.target as svc\n    .within(2m)\n    .emit(to: svc.host)\n";
        let program = varpulis_engine::Program::compile(lateral).unwrap();
        assert!(program_is_stateful(&program), "an open sequence is state");
    }

    const TIMED: &str = "connector Bus = nats (\n    url: \"x\"\n)\n\n\
        event Order:\n    id: str\n\n\
        stream Orders = Order\n    .from(Bus, topic: \"vx.tm.order\")\n\n\
        stream Beat = timer(1s)\n    .emit(kind: \"beat\", at: timestamp)\n\n\
        pattern Waited =\n    Order as o\n    -> Beat\n    -> Beat\n    within 1m\n\n\
        stream Stale = Waited\n    .emit(rule: \"two_beats\", order: o.id)\n";

    fn at(ms: i64) -> varpulis_engine::DateTime<varpulis_engine::Utc> {
        varpulis_engine::DateTime::from_timestamp_millis(1_790_000_000_000 + ms).unwrap()
    }

    fn feed(program: &mut varpulis_engine::Program, event_type: &str, id: &str, ms: i64) -> Vec<varpulis_engine::Emit> {
        let json = format!(r#"{{"id": "{id}", "@timestamp": "{}"}}"#, at(ms).to_rfc3339());
        program.feed_json(event_type, json.as_bytes()).unwrap()
    }

    fn streams(emits: &[varpulis_engine::Emit]) -> Vec<String> {
        emits.iter().map(|e| match e.to_json().get("order").and_then(|o| o.as_str()) {
            Some(order) => format!("{}:{order}", e.stream),
            None => e.stream.clone(),
        }).collect()
    }

    #[test]
    fn a_detect_runs_its_timers_on_the_hosts_clock() {
        // a timer validates as it runs: the engine alone, without a clock, refuses it
        assert!(varpulis_engine::Program::check(TIMED).is_err(), "no clock: E102");
        check_detect(TIMED).unwrap();
        let mut program = compile_detect(TIMED).unwrap();
        assert!(program.has_timers());
        assert!(program_is_stateful(&program));
        assert_eq!(program.next_deadline(), None, "not started");
        assert!(program.fire_due(at(0)).unwrap().is_empty(), "the first call starts the schedule");
        assert_eq!(program.next_deadline(), Some(at(1000)));
        assert!(feed(&mut program, "Order", "o1", 100).is_empty());
        assert_eq!(streams(&program.fire_due(at(1000)).unwrap()), ["Beat"]);
        assert!(feed(&mut program, "Order", "o2", 1100).is_empty());
        let second = program.fire_due(at(2000)).unwrap();
        assert_eq!(streams(&second), ["Beat", "Stale:o1"], "o1 has seen two beats, o2 one");
        assert_eq!(second[0].to_json()["at"], json!(at(2000).timestamp_millis()), "a beat carries its deadline");
        assert_eq!(program.losses().timer_periods_skipped, 0);

        // a restart mid-period resumes on the schedule the snapshot holds
        let snap = program.snapshot().unwrap();
        let mut again = compile_detect(TIMED).unwrap();
        again.restore(&snap).unwrap();
        assert_eq!(again.next_deadline(), Some(at(3000)), "on schedule, not from the restart");
        // late by several periods: one beat, the others counted; o2's second
        // beat, kept in the snapshot with its open sequence
        let late = again.fire_due(at(6500)).unwrap();
        assert_eq!(streams(&late), ["Beat", "Stale:o2"]);
        assert_eq!(late[0].to_json()["at"], json!(at(6000).timestamp_millis()));
        assert_eq!(again.losses().timer_periods_skipped, 3, "3, 4 and 5 s were skipped");
        assert_eq!(again.next_deadline(), Some(at(7000)));
    }

    #[test]
    fn a_detect_check_keeps_the_engines_warnings() {
        // `.partition_by()` after `.window()`: the engine takes it and says so
        // (W002), and `vpl-check` and `vejas_vpl_check` pass the text on
        let warned = "event A:\n    k: int\n\nstream S = A\n    .window(1m)\n    .partition_by(k)\n    .aggregate(n: count())\n    .emit(n: n)\n";
        let warnings = check_detect(warned).unwrap();
        assert!(warnings.iter().any(|w| w.contains("warning[W002]")), "{warnings:?}");
        assert_eq!(check_detect(TIMED).unwrap(), Vec::<String>::new(), "no warning, nothing said");
    }

    #[test]
    fn a_start_counts_the_streams_a_snapshot_of_another_version_held() {
        // v1 keeps state for Counts and Seq; v2 changes Counts, drops Seq and
        // adds Other. Dropping v1's snapshot resets Counts only: Seq is gone,
        // and Other held nothing before.
        let v1 = "event A:\n    k: int\n\nstream Counts = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                  stream Seq = A as a\n    -> A as b\n    .within(1m)\n    .emit(k: b.k)\n";
        let v2 = "event A:\n    k: int\n\nstream Counts = A\n    .window(2m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                  stream Other = A\n    .window(1m)\n    .aggregate(m: count())\n    .emit(m: m)\n";
        let old = compile_detect(v1).unwrap().snapshot().unwrap();
        let held = stateful_streams(&old).unwrap();
        assert_eq!(held.into_iter().collect::<Vec<_>>(), ["Counts", "Seq"], "listed with nothing in flight");
        assert_eq!(reset_streams(&old, &compile_detect(v2).unwrap()), 1);
        assert_eq!(reset_streams(&old, &compile_detect(v1).unwrap()), 2, "the same streams under another hash");
        assert_eq!(reset_streams(b"not json", &compile_detect(v2).unwrap()), 2, "every stream v2 keeps state for");
        assert_eq!(reset_streams(&old, &compile_detect(TIMED).unwrap()), 0, "no stream in common");
    }

    #[test]
    fn a_programs_losses_land_on_their_kinds() {
        // one call cut, five events a filter cannot judge (no `total`), three
        // events after their window's result, two whose `ts` is no time: each
        // count under its kind, none alike, so two kinds swapped do not pass
        let src = "event T:\n    n: int\n    total: float\n\n\
                   fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\n\
                   stream Deep = T\n    .emit(v: f(n))\n\n\
                   stream Big = T\n    .where(total > 100.0)\n    .emit(n: n)\n\n\
                   stream PerMinute = T\n    .window(1m)\n    .aggregate(c: count())\n    .emit(c: c)\n";
        let mut program = compile_detect(src).unwrap();
        for json in [
            r#"{"n": 1000, "ts": 1790000000000}"#,
            r#"{"n": 1, "ts": 1790000070000}"#,
            r#"{"n": 1, "ts": 1790000005000}"#,
            r#"{"n": 1, "ts": 1790000006000}"#,
            r#"{"n": 1, "ts": 1790000007000}"#,
            r#"{"n": 1, "ts": "yesterday", "total": 1.0}"#,
            r#"{"n": 1, "ts": "today", "total": 1.0}"#,
        ] {
            program.feed_json("T", json.as_bytes()).unwrap();
        }
        let lost: Vec<(&str, u64)> = program.losses().iter().filter(|(_, n)| *n > 0).collect();
        assert_eq!(
            lost,
            [("filters_without_value", 5), ("calls_cut", 1), ("times_unreadable", 2), ("late_events", 3)]
        );
    }

    #[test]
    fn the_losses_line_names_what_was_lost() {
        let mut total = metrics::Losses::default();
        total.runs_dropped = 3;
        total.late_events = 2;
        assert_eq!(
            losses_line(&total),
            "the engine lost without an error, since start: runs_dropped=3 late_events=2 (see vejas_detect_losses_total)"
        );
    }

    #[test]
    fn every_kind_the_engine_counts_reaches_metrics_topology_the_log_and_the_bus() {
        // each kind a total of its own, so a kind left out, or two swapped,
        // shows. The kinds are the engine's (`LossCounters::iter`): one a
        // later engine adds is checked here with no change to this test
        let mut i = 0;
        let total = metrics::Losses::default().zip_with(metrics::Losses::default(), |_, _| {
            i += 1;
            i
        });
        let kinds: Vec<(&str, u64)> = total.iter().collect();
        assert!(kinds.iter().any(|(kind, _)| *kind == "values_left_out"), "{kinds:?}");
        let unit = "detect:every_kind_t";
        metrics::add_losses(unit, total);
        let text = metrics::render(&[]);
        let topology = losses_json(&total);
        let event = losses_event(unit, &total);
        let line = losses_line(&total);
        for (kind, n) in &kinds {
            let series = format!("vejas_detect_losses_total{{unit=\"{unit}\",kind=\"{kind}\"}} {n}");
            assert!(text.contains(&series), "/metrics: {series}");
            assert_eq!(topology[*kind], json!(n), "/topology: {kind}");
            assert_eq!(event[*kind], json!(n), "the losses event: {kind}");
            assert!(line.contains(&format!(" {kind}={n} ")), "the log line: {kind}: {line}");
        }
        assert_eq!(topology.as_object().map(|o| o.len()), Some(kinds.len()), "/topology holds the kinds only");
    }

    #[test]
    fn a_snapshot_an_older_engine_took_restores() {
        // Taken by engine 9f11a92 from this program after two orders, o1 and
        // o2, both still waiting for their shipment. That engine wrote each
        // run's start to the millisecond only; the next one adds the
        // nanoseconds, and a snapshot without them must still restore.
        const SHIPPED: &str = "event Order:\n    id: str\nevent Shipment:\n    id: str\n    carrier: str\n\n\
            pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1h\n\n\
            stream Out = Shipped\n    .emit(order: o.id, carrier: s.carrier)\n";
        let old = include_bytes!("testdata/detect-snapshot-9f11a92.json");
        assert!(!old.windows(13).any(|w| w == b"started_at_ns"), "the fixture is the older format");
        let ship = |program: &mut varpulis_engine::Program, id: &str, ts: &str| {
            let json = format!(r#"{{"id": "{id}", "carrier": "rail", "@timestamp": "{ts}"}}"#);
            program.feed_json("Shipment", json.as_bytes()).unwrap()
        };
        let mut program = compile_detect(SHIPPED).unwrap();
        program.restore(old).unwrap();
        assert_eq!(streams(&ship(&mut program, "o2", "2026-09-23T09:10:00Z")), ["Out:o2"]);
        assert_eq!(streams(&ship(&mut program, "o1", "2026-09-23T09:11:00Z")), ["Out:o1"]);
        assert!(ship(&mut program, "o1", "2026-09-23T09:12:00Z").is_empty(), "o1 closed once");
        // what this engine writes back carries the nanoseconds, and restores too
        let mut again = compile_detect(SHIPPED).unwrap();
        again.restore(old).unwrap();
        let snap = again.snapshot().unwrap();
        assert!(snap.windows(13).any(|w| w == b"started_at_ns"));
        let mut third = compile_detect(SHIPPED).unwrap();
        third.restore(&snap).unwrap();
        assert_eq!(streams(&ship(&mut third, "o1", "2026-09-23T09:11:00Z")), ["Out:o1"]);
    }

    #[test]
    fn a_first_snapshot_is_a_position_timer_snapshots_can_stand_for() {
        // first deployment: no consumer yet, so no start, but the first
        // snapshot recorded the floor of the consumer just made
        assert_eq!(snapshot_base(None, Some(0), true), (0, true));
        assert_eq!(snapshot_base(None, Some(41), true), (41, true));
        // neither: unknown until a message is acked
        assert_eq!(snapshot_base(None, None, true), (0, false));
        // a restart at a snapshot's sequence: what is below it
        assert_eq!(snapshot_base(Some(10), None, true), (9, true));
        assert_eq!(snapshot_base(Some(10), Some(12), true), (12, true));
        // timers alone: no position to keep
        assert_eq!(snapshot_base(None, None, false), (0, true));
    }

    #[test]
    fn the_timers_clock_is_read_off_a_snapshot() {
        let mut program = compile_detect(TIMED).unwrap();
        assert_eq!(timer_clock_of(&program.snapshot().unwrap()), None, "not started");
        program.fire_due(at(0)).unwrap();
        program.fire_due(at(1500)).unwrap();
        assert_eq!(timer_clock_of(&program.snapshot().unwrap()), Some(at(1500)));
        assert_eq!(timer_clock_of(b"not json"), None);
    }

    #[test]
    fn a_detect_of_timers_alone_compiles() {
        let beat = "stream Beat = timer(1s)\n    .emit(kind: \"beat\")\n";
        let program = compile_detect(beat).unwrap();
        assert!(program.has_timers() && program.sources().is_empty());
    }

    #[test]
    fn a_messages_headers_give_its_time_in_the_order_of_adr_0044() {
        use varpulis_engine::{DateTime, TimeHint};
        let t = "1790000000000";
        // no header: the payload's fields, then the arrival time
        assert_eq!(time_hint(None, None), TimeHint::None);
        // the record's time comes after the payload's fields
        assert_eq!(time_hint(Some(t), None), TimeHint::Fallback(at(0)));
        assert_eq!(time_hint(Some(" 1790000000000 "), Some("payload")), TimeHint::Fallback(at(0)));
        // a time the operator named a field for comes before them
        assert_eq!(time_hint(Some(t), Some("field")), TimeHint::Override(at(0)));
        assert_eq!(time_hint(Some(t), Some(" FIELD ")), TimeHint::Override(at(0)));
        // garbage is no time, and never an error; the source alone is none
        for bad in ["", "yesterday", "1.5e12", "1790000000000ms", "2026-09-21T14:13:20Z", "99999999999999999999"] {
            assert_eq!(time_hint(Some(bad), None), TimeHint::None, "{bad}");
            assert_eq!(time_hint(Some(bad), Some("field")), TimeHint::None, "{bad}");
        }
        assert_eq!(time_hint(None, Some("field")), TimeHint::None);
        // a record's time below 0 is none, as kafka-in reads Kafka's -1; a
        // field's is a time all the same
        assert_eq!(time_hint(Some("-1"), None), TimeHint::None);
        let day_before = DateTime::from_timestamp_millis(-86_400_000).unwrap();
        assert_eq!(time_hint(Some("-86400000"), Some("field")), TimeHint::Override(day_before));
        // past the engine's clocks, years 1677 to 2262, though chrono reads it:
        // the year 3000, the year 1600, and what chrono cannot read
        assert!(DateTime::from_timestamp_millis(32_503_680_000_000).is_some());
        assert_eq!(time_hint(Some("32503680000000"), None), TimeHint::None);
        assert_eq!(time_hint(Some("32503680000000"), Some("field")), TimeHint::None);
        assert_eq!(time_hint(Some("-11676096000000"), Some("field")), TimeHint::None);
        assert_eq!(time_hint(Some(&i64::MAX.to_string()), Some("field")), TimeHint::None);
    }

    #[test]
    fn a_sequence_is_judged_on_the_times_a_messages_headers_give() {
        const BURST: &str = "event Login:\n    user: str\n\nevent Fail:\n    user: str\n\n\
            stream Burst = Login as l\n    -> Fail where user == l.user as f\n    .within(1m)\n    .emit(user: f.user)\n";
        // a login then a fail of one user, with these headers: did they match?
        let pair = |login: &str, fail: &str, times: [Option<&str>; 2], source: Option<&str>| {
            let mut program = varpulis_engine::Program::compile(BURST).unwrap();
            let mut emits = Vec::new();
            for ((event_type, payload), time) in [("Login", login), ("Fail", fail)].into_iter().zip(times) {
                emits = program.feed_json_with_time(event_type, payload.as_bytes(), time_hint(time, source)).unwrap();
            }
            (!emits.is_empty(), program.losses())
        };
        let (t0, t30s, t2m, t5m) = (Some("1790000000000"), Some("1790000030000"), Some("1790000120000"), Some("1790000300000"));
        let bare = r#"{"user": "ana"}"#;
        // without headers, a payload with no time field is stamped on arrival
        assert!(pair(bare, bare, [None, None], None).0);
        // record times two minutes apart do not match, thirty seconds apart do
        assert!(!pair(bare, bare, [t0, t2m], None).0);
        assert!(pair(bare, bare, [t0, t30s], None).0);
        // the payload's @timestamp, ten seconds apart, comes before the record's
        // time, and after a time read from a field the operator named
        let stamped = |ms: i64| format!(r#"{{"user": "ana", "@timestamp": "{}"}}"#, at(ms).to_rfc3339());
        let (first, ten_s_later) = (stamped(0), stamped(10_000));
        assert!(pair(&first, &ten_s_later, [t0, t5m], None).0);
        assert!(!pair(&first, &ten_s_later, [t0, t5m], Some("field")).0);
        // a time field in no accepted form takes the record's time, unmarked,
        // and is counted apart
        let unreadable = r#"{"user": "ana", "timestamp": "yesterday"}"#;
        let (matched, losses) = pair(unreadable, unreadable, [t0, t30s], None);
        assert!(matched);
        assert_eq!((losses.times_unreadable_replaced, losses.times_unreadable), (2, 0));
        assert!(!pair(unreadable, unreadable, [t0, t2m], None).0);
    }

    use super::*;
    use serde_json::json;

    /// A call's answer, read as the agent reads it.
    fn read_back(answer: String) -> Value {
        serde_json::from_str(&answer).unwrap()
    }

    #[test]
    fn a_source_lists_the_subjects_it_can_publish_as_nats_patterns() {
        let root = std::env::temp_dir().join(format!("vejas-cgraph-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("connectors")).unwrap();
        let write = |name: &str, src: &str| fs::write(root.join("connectors").join(name), src).unwrap();
        write("open_hook.vjs", "driver \"http-in\"\nPORT = 8787\n");
        write("shop_hook.vjs", "driver \"http-in\"\nPORT = 8788\nALLOW = [\"shop\"]\n");
        write("tick.vjs", "driver \"timer\"\nSUBJECT = \"vx.ops.ping\"\nINTERVAL_SECS = 30\n");
        let graph = connector_graph(&root);
        let out = |name: &str| graph.iter().find(|c| c["name"] == name).unwrap()["subjects_out"].clone();
        assert_eq!(out("open_hook"), json!(["vx.>"]), "without ALLOW a webhook reaches any vx subject");
        assert_eq!(out("shop_hook"), json!(["vx.shop", "vx.shop.>"]), "an ALLOW entry allows itself and below");
        assert_eq!(out("tick"), json!(["vx.ops.ping"]));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn an_approval_writes_a_file_whole_beside_it_then_over_it() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let root = std::env::temp_dir().join(format!("vejas-whole-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let path = root.join("route.vjs");
        fs::write(&path, "LEVEL = 1\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        let before = fs::metadata(&path).unwrap().ino();
        write_whole(&path, "LEVEL = 2\n").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "LEVEL = 2\n");
        let meta = fs::metadata(&path).unwrap();
        assert_ne!(meta.ino(), before, "a new file renamed over the old one, never the old one rewritten in place");
        assert_eq!(meta.permissions().mode() & 0o777, 0o640, "the file keeps its permissions");
        let left: Vec<_> = fs::read_dir(&root).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left, vec![std::ffi::OsString::from("route.vjs")], "nothing is left beside it");
        // a link stays a link: the file it leads to is written, beside itself
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::create_dir_all(root.join("lib")).unwrap();
        fs::write(root.join("lib/real.vjs"), "LEVEL = 1\n").unwrap();
        std::os::unix::fs::symlink("../lib/real.vjs", root.join("flows/linked.vjs")).unwrap();
        write_whole(&root.join("flows/linked.vjs"), "LEVEL = 2\n").unwrap();
        assert!(fs::symlink_metadata(root.join("flows/linked.vjs")).unwrap().file_type().is_symlink(), "the link is a link");
        assert_eq!(fs::read_to_string(root.join("lib/real.vjs")).unwrap(), "LEVEL = 2\n", "the file it leads to holds the text");
        let beside: Vec<_> = fs::read_dir(root.join("lib")).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(beside, vec![std::ffi::OsString::from("real.vjs")], "nothing is left beside the file");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn an_api_request_reads_its_query_and_its_path_decoded() {
        let q = parse_query("/api/x?now=2026-03-01T10%3A00%3A00.000Z&q=caf%C3%A9+au+lait&a%20b=1&plus=%2B&ask=what?&&flag");
        assert_eq!(q["now"], "2026-03-01T10:00:00.000Z", "%3A is a colon");
        assert_eq!(q["q"], "café au lait", "+ is a space, %C3%A9 the UTF-8 of é");
        assert_eq!(q["a b"], "1", "a name is decoded as its value is");
        assert_eq!(q["plus"], "+", "%2B is a plus");
        assert_eq!(q["ask"], "what?", "a ? after the first one stays in its value");
        assert_eq!(q["flag"], "", "a name without = has an empty value");
        assert_eq!(parse_query("/api/x"), json!({}));

        let root = std::env::temp_dir().join(format!("vejas-api-decoded-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::write(
            root.join("flows").join("get_order.vjs"),
            "# flow: get_order\napi \"GET /orders/{id}\"\nrespond 200, {id: id}\n",
        )
        .unwrap();
        let (_, params) = match_api_route(&root, "GET", "orders/a%20b%2Fc").unwrap();
        assert_eq!(params, vec![("id".to_string(), "a b/c".to_string())], "an encoded / stays inside its parameter");
        assert!(match_api_route(&root, "GET", "%6Frders/1").is_some(), "a literal segment is matched decoded");
        assert!(match_api_route(&root, "GET", "orders/a/c").is_none(), "a / as sent separates segments");
        let _ = fs::remove_dir_all(&root);
    }

    // NOTE: TRACES is process-global and tests run in parallel — every test
    // must use its own unique flow name.

    #[test]
    fn replay_literal_diffs_on_traced_events() {
        let root = std::env::temp_dir().join(format!("vejas-replay-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(
            root.join("flows").join("replay_probe.vjs"),
            "source \"vx.rp.test\"\nTH = 500\nif amount > TH:\n  emit \"vx.out\", {a: amount}\nend\n",
        )
        .unwrap();
        record_trace("flow:replay_probe", "vx.rp.test", true, None, vec!["vx.out".into()], "{}".into(), Some(json!({"amount": 700})), None, None);
        record_trace("flow:replay_probe", "vx.rp.test", true, None, vec![], "{}".into(), Some(json!({"amount": 300})), None, None);
        let diff = read_back(replay_literal(&root, "flows/replay_probe.vjs", "TH", "-", &json!(200), 20).unwrap());
        assert_eq!(diff["events"], 2);
        // 700 emitted before and after; 300 emits only after the change
        assert_eq!(diff["changed"], 1);
        let changed: Vec<&Value> = diff["results"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["changed"] == true)
            .collect();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0]["before"]["emits"].as_array().unwrap().len(), 0);
        assert_eq!(changed[0]["after"]["emits"].as_array().unwrap().len(), 1);
        // nothing was written: the file still holds the original threshold
        let src = std::fs::read_to_string(root.join("flows").join("replay_probe.vjs")).unwrap();
        assert!(src.contains("TH = 500"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn an_api_flow_takes_its_body_as_sent() {
        assert_eq!(api_event(b"", false), Ok(Value::Null));
        assert_eq!(api_event(b" \n", false), Ok(Value::Null));
        assert_eq!(api_event(b"[1,2]", false), Ok(json!([1, 2])));
        assert_eq!(api_event(b"\"x\"", false), Ok(json!("x")));
        let e = api_event(b"a=1&b=2", false).unwrap_err();
        assert!(e.starts_with("the request's body is not JSON: "), "{e}");
        // a flow that reads `unreadable` takes it
        let got = api_event(b"a=1&b=2", true).unwrap();
        assert_eq!((&got["unreadable"]["text"], &got["unreadable"]["base64"]), (&json!("a=1&b=2"), &Value::Null));
        assert!(got["unreadable"]["error"].as_str().is_some_and(|e| !e.is_empty()));
        // bytes that are not UTF-8 come in base64, and only so
        let got = api_event(&[0xff, 0xfe], true).unwrap();
        assert_eq!((&got["unreadable"]["base64"], &got["unreadable"]["text"]), (&json!("//4="), &Value::Null));
        // nor are UTF-16's, whose NULs are UTF-8 all the same
        let got = api_event(b"p\0w\0=\0x\0", true).unwrap();
        assert_eq!((&got["unreadable"]["base64"], &got["unreadable"]["text"]), (&json!("cAB3AD0AeAA="), &Value::Null));
    }

    #[test]
    fn an_api_flow_sees_no_header_that_carries_a_credential() {
        let credentials = [
            "Authorization", "Authentication", "Proxy-Authorization", "Cookie", "Cookie2", "X-Api-Key", "X-Amzn-Oidc-Accesstoken",
            "X-Amzn-Oidc-Data", "Cf-Access-Jwt-Assertion", "X-Goog-Iap-Jwt-Assertion", "Ocp-Apim-Subscription-Key", "X-Functions-Key",
            "X-Access-Key", "X-CSRFToken", "X-Session-Id", "X-AuthToken", "X-AccessToken", "X-RefreshToken", "X-SessionToken",
            "X-Hub-Signature-256", "X-Shopify-Hmac-Sha256",
        ];
        let mut headers: Vec<(String, String)> = credentials.iter().map(|name| (name.to_string(), "cred-HDR".to_string())).collect();
        let others = [("Content-Type", "application/json"), ("X-Request-ID", "rq-1"), ("X-Github-Event", "push"), ("X-Tenant", "t1"), ("Accept", "a"), ("accept", "b")];
        headers.extend(others.map(|(name, value)| (name.to_string(), value.to_string())));
        let prog = vjs::parse("# flow: hook\napi \"POST /hook\"\nAPI_HEADERS = [\"X-Github-Event\"]\nrespond 200, {}\n").unwrap();
        assert_eq!(api_headers_wanted(&prog), ["X-Github-Event"]);
        // each credential asked for too: withheld all the same
        let mut wanted = api_headers_wanted(&prog);
        wanted.extend(credentials.iter().map(|name| name.to_ascii_lowercase()));
        // camelCase that tells in the flow's spelling only
        let camel = [("x-mfacode".to_string(), "cred-HDR".to_string())];
        let (seen_camel, withheld_camel) = request_headers(&camel, &["X-MfaCode".into()]);
        assert_eq!((seen_camel, withheld_camel), (json!({}), vec!["x-mfacode".to_string()]));
        let (seen, withheld) = request_headers(&headers, &wanted);
        assert_eq!(seen, json!({"content-type": "application/json", "x-request-id": "rq-1", "x-github-event": "push", "accept": "a, b"}));
        assert_eq!(withheld.len(), credentials.len());
        // unasked, only those that say what the request is
        assert_eq!(request_headers(&headers, &[]).0, json!({"content-type": "application/json", "x-request-id": "rq-1", "accept": "a, b"}));
        // whatever their case, and whichever part names the credential
        for name in [
            "X-PassWord", "X-PassWd", "X-Db-PassWord", "x-pin", "X-Mfa-Code", "X-MfaCode", "X-Totp", "Dpop", "X-Passphrase", "X-Bearer",
            "X-Auth-Code", "x-authcode", "X-Auth-Hash", "x-auth-nonce", "X-Idempotency-Secret", "X-Auth-Request-Access-Token",
        ] {
            assert!(header_carries_credential(name), "{name}");
        }
        // the name of a key, a key that names an event or a route, a dedupe
        // key, who a proxy says the caller is
        for name in [
            "X-Key-Id", "X-Signing-Key-Name", "X-Event-Key", "X-Routing-Key", "I-Twilio-Idempotency-Token", "X-Idempotency-Key",
            "X-IdempotencyKey", "Idempotency-Key", "X-Authenticated-User-Email", "Cf-Access-Authenticated-User-Email",
            "X-Auth-Request-User", "X-Auth-Request-Email", "X-Author", "X-Github-Event",
        ] {
            assert!(!header_carries_credential(name), "{name}");
        }
        // two spellings of one name, one of which reads as a credential
        let twice = [("X-MfaCode".to_string(), "mfa-camel".to_string()), ("x-mfacode".to_string(), "mfa-lower".to_string())];
        assert_eq!(request_headers(&twice, &["x-mfacode".into()]), (json!({}), vec!["x-mfacode".to_string()]));
        let lower = [("x-mfacode".to_string(), "mfa-lower".to_string())];
        assert_eq!(request_headers(&lower, &["x-mfacode".into(), "X-MfaCode".into()]).0, json!({}));
        // the record masks what the flow named, and says what it was not given
        let request = json!({"method": "POST", "headers": seen});
        let recorded = request_recorded(&request, &withheld);
        assert_eq!(recorded["headers"]["x-github-event"], record::MASKED);
        assert_eq!((&recorded["headers"]["x-request-id"], &recorded["headers"]["accept"]), (&json!("rq-1"), &json!("a, b")));
        assert!(recorded["headers"].get("x-functions-key").is_none());
        assert!(recorded["withheld_headers"].as_array().unwrap().contains(&json!("x-functions-key")));
        assert!(request_recorded(&request, &[]).get("withheld_headers").is_none());
        assert_eq!(request["headers"]["x-github-event"], "push", "the flow gets it as sent");
    }

    #[test]
    fn a_replay_leaves_out_the_events_whose_calls_are_not_recorded() {
        let root = std::env::temp_dir().join(format!("vejas-replay-calls-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(
            root.join("services").join("get_limit.vjs"),
            "driver \"http-rpc\"\nURL = \"http://127.0.0.1:9/limits/{id}\"\n",
        )
        .unwrap();
        std::fs::write(
            root.join("flows").join("replay_calls.vjs"),
            "source \"vx.rc.test\"\nLIMIT = 100\no = invoke get_limit(id: event.id)\nif o.body.n > LIMIT:\n  emit \"vx.out\", {n: o.body.n}\nend\n",
        )
        .unwrap();
        record_trace("flow:replay_calls", "vx.rc.test", true, None, vec![], "{}".into(), Some(json!({"id": "A"})), None, None);
        record_trace("flow:replay_calls", "vx.rc.test", true, None, vec![], "{}".into(), Some(json!({"id": "B"})), None, None);
        let diff = read_back(replay_literal(&root, "flows/replay_calls.vjs", "LIMIT", "-", &json!(10), 20).unwrap());
        // two refusals of the same call do not read as "unchanged"
        assert_eq!((&diff["events"], &diff["changed"], &diff["not_recorded"]), (&json!(2), &json!(0), &json!(2)), "{diff}");
        assert_eq!(diff["results"][0]["before"]["not_recorded"], "get_limit(id: \"B\")");
        // a candidate that calls with other arguments changes what the event does
        std::fs::write(
            root.join("flows").join("replay_args.vjs"),
            "source \"vx.ra.test\"\nPREFIX = \"\"\no = invoke get_limit(id: f\"{PREFIX}{event.id}\")\nemit \"vx.out\", {n: o.body.n}\n",
        )
        .unwrap();
        record_trace("flow:replay_args", "vx.ra.test", true, None, vec![], "{}".into(), Some(json!({"id": "A"})), None, None);
        let diff = read_back(replay_literal(&root, "flows/replay_args.vjs", "PREFIX", "-", &json!("X-"), 20).unwrap());
        assert_eq!((&diff["events"], &diff["changed"], &diff["not_recorded"]), (&json!(1), &json!(1), &json!(0)), "{diff}");
        // and one that fails before its call, or calls another service
        let call = |c: &str| json!({"emits": [], "error": "e", "not_recorded": c});
        let failed = json!({"emits": [], "error": "get_limit: the argument idd appears nowhere in its URL"});
        assert_eq!(compared(&call("get_limit(id: \"A\")"), &call("get_limit(id: \"A\")")), None);
        assert_eq!(compared(&call("get_limit(id: \"A\")"), &failed), Some(true));
        assert_eq!(compared(&failed, &call("get_limit(id: \"A\")")), Some(true));
        assert_eq!(compared(&call("get_limit(id: \"A\")"), &call("get_cap(id: \"A\")")), Some(true));
        // runs that call nothing are compared as before
        assert_eq!(compared(&json!({"emits": []}), &json!({"emits": [1]})), Some(true));
        assert_eq!(compared(&json!({"emits": []}), &json!({"emits": []})), Some(false));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_script_belongs_to_the_project_that_holds_its_folder() {
        let root = std::env::temp_dir().join(format!("vejas-project-{}", std::process::id()));
        for dir in ["flows", "services", "packages/billing/flows"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        let root = root.canonicalize().unwrap();
        for script in ["flows/a.vjs", "services/b.vjs", "packages/billing/flows/c.vjs"] {
            std::fs::write(root.join(script), "").unwrap();
            assert_eq!(project_of(&root.join(script)), root, "{script}");
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn provision_renders_checks_and_guards() {
        let root = std::env::temp_dir().join(format!("vejas-prov-{}", std::process::id()));
        let t = root.join("templates").join("demo");
        std::fs::create_dir_all(t.join("connectors")).unwrap();
        std::fs::write(t.join("package.vjs"), "ENABLED = true\nEXPORTS = []\n").unwrap();
        std::fs::write(
            t.join("connectors").join("hb.vjs"),
            "# connector: hb\ndriver \"timer\"\nSUBJECT = \"vx.${tenant_slug}.ping\"\nINTERVAL_SECS = 300\nPAYLOAD = {origin: \"${origin}\"}\n",
        )
        .unwrap();
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let mut params = serde_json::Map::new();
        params.insert("origin".into(), json!("acme"));
        let out = provision(&registry, &root, "demo", "acme_it", &params, false).unwrap();
        assert_eq!(out["ok"], true);
        let rendered =
            std::fs::read_to_string(root.join("packages/acme_it/connectors/hb.vjs")).unwrap();
        assert!(rendered.contains("vx.acme_it.ping"));
        assert!(rendered.contains("\"acme\""));
        // create-only by default; force overwrites
        assert!(provision(&registry, &root, "demo", "acme_it", &params, false)
            .unwrap_err()
            .contains("already exists"));
        assert!(provision(&registry, &root, "demo", "acme_it", &params, true).is_ok());
        // missing param -> loud refusal, nothing written
        let empty = serde_json::Map::new();
        assert!(provision(&registry, &root, "demo", "fresh_t", &empty, false)
            .unwrap_err()
            .contains("missing param"));
        assert!(!root.join("packages/fresh_t").exists());
        // injection guard: a value that could escape a string literal is refused
        let mut evil = serde_json::Map::new();
        evil.insert("origin".into(), json!("x\"\nCMD = \"rm -rf /\""));
        assert!(provision(&registry, &root, "demo", "evil_t", &evil, false)
            .unwrap_err()
            .contains("forbidden characters"));
        // slug and template names are pinned
        assert!(provision(&registry, &root, "demo", "../oops", &params, false).is_err());
        assert!(provision(&registry, &root, "../etc", "okslug", &params, false).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn guard_path_accepts_absolute_only_under_root() {
        // Real temp root — the symlink defense resolves paths, so it needs real
        // files, not a string-only fake root.
        let root = std::env::temp_dir().join(format!("vejas-gp-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(root.join("flows").join("x.vjs"), "source \"vx.a\"\n").unwrap();

        // legit file, relative and absolute-under-root (panel round-trip)
        assert!(guard_path(&root, "flows/x.vjs").is_some());
        assert!(guard_path(&root, root.join("flows/x.vjs").to_str().unwrap()).is_some());
        // a not-yet-existing file under an allowed dir (a write) is allowed
        assert!(guard_path(&root, "flows/new.vjs").is_some());
        // string escapes still rejected
        assert!(guard_path(&root, "/etc/passwd").is_none());
        // a folder's name is a whole component, not a prefix
        for beside in ["flows_old/a.vjs", "services.json", "connectors-prod.json", "packagesx/p/package.vjs", "flows"] {
            assert!(guard_path(&root, beside).is_none(), "{beside}");
        }
        std::fs::create_dir_all(root.join("packages/p/services")).unwrap();
        assert!(guard_path(&root, "packages/p/services/s.vjs").is_some());
        assert!(guard_path(&root, "flows/../secrets.json").is_none());

        // F1: a symlink that ESCAPES root is rejected (arbitrary read/write hole)
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let outside = std::env::temp_dir().join(format!("vejas-gp-out-{}", std::process::id()));
            std::fs::write(&outside, "SECRET").unwrap();
            symlink(&outside, root.join("flows").join("evil.vjs")).unwrap();
            assert!(
                guard_path(&root, "flows/evil.vjs").is_none(),
                "a symlink escaping root must be refused (F1)"
            );
            // a symlink that stays WITHIN root is harmless and allowed
            symlink(root.join("flows").join("x.vjs"), root.join("flows").join("inner.vjs")).unwrap();
            assert!(guard_path(&root, "flows/inner.vjs").is_some());
            let _ = std::fs::remove_file(&outside);
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn write_gate_classifies_methods() {
        use tiny_http::Method;
        // reads stay open …
        assert!(is_read_method(&Method::Get));
        assert!(is_read_method(&Method::Head));
        // … every other verb is a mutation → gated (Finding A: not just POST).
        assert!(!is_read_method(&Method::Post));
        assert!(!is_read_method(&Method::Put));
        assert!(!is_read_method(&Method::Patch));
        assert!(!is_read_method(&Method::Delete));
    }

    #[test]
    fn flow_emits_detects_bus_writers() {
        // Finding A (volet-2) + A'/A'': a read-method /api flow that writes the bus
        // — directly (emit) or via a service invoke — must be gated; a pure
        // respond-only read is not.
        let root = std::env::temp_dir().join(format!("vejas-emits-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        let w = |name: &str, body: &str| std::fs::write(root.join("flows").join(name), body).unwrap();
        w("audit.vjs", "api \"GET /thing\"\nemit \"vx.audit.read\", {who: \"x\"}\nrespond 200, {ok: true}\n");
        w("read.vjs", "api \"GET /thing\"\nrespond 200, {ok: true}\n");
        // A': a DYNAMIC subject (lowercase local, invisible to emit_subjects).
        w("dyn.vjs", "api \"GET /thing\"\ns = \"vx.leak\"\nemit s, {x: 1}\nrespond 200, {ok: true}\n");
        // A'': invoke of a service (which may emit) — statement-level, in a respond
        // arg, and nested in a dict value. All are invisible to emit_subjects and
        // (for the nested one) to prog.invokes, yet all can write the bus.
        w("inv_stmt.vjs", "api \"GET /thing\"\ninvoke notify(m: 1)\nrespond 200, {ok: true}\n");
        w("inv_respond.vjs", "api \"GET /thing\"\nrespond 200, invoke notify(m: 1)\n");
        w("inv_nested.vjs", "api \"GET /thing\"\nx = {a: invoke notify(m: 1)}\nrespond 200, {ok: true}\n");

        assert!(flow_writes_bus(&root, "flows/audit.vjs"), "a literal emit writes the bus");
        assert!(!flow_writes_bus(&root, "flows/read.vjs"), "a respond-only flow is a pure read");
        // the dynamic-subject emitter has an EMPTY emit_subjects yet MUST gate (A')
        let dyn_prog = vjs::parse(&std::fs::read_to_string(root.join("flows").join("dyn.vjs")).unwrap()).unwrap();
        assert!(dyn_prog.emit_subjects.is_empty(), "dynamic subject is invisible to emit_subjects");
        assert!(flow_writes_bus(&root, "flows/dyn.vjs"), "a dynamic-subject emit still writes the bus (A')");
        // invoke in any position writes the bus (A''); the nested case is invisible
        // even to prog.invokes (statement-level static list).
        assert!(flow_writes_bus(&root, "flows/inv_stmt.vjs"), "a statement invoke can emit (A'')");
        assert!(flow_writes_bus(&root, "flows/inv_respond.vjs"), "an invoke in a respond arg can emit (A'')");
        let nested = vjs::parse(&std::fs::read_to_string(root.join("flows").join("inv_nested.vjs")).unwrap()).unwrap();
        assert!(nested.invokes.is_empty(), "a nested invoke is invisible to prog.invokes");
        assert!(flow_writes_bus(&root, "flows/inv_nested.vjs"), "an invoke nested in a value can emit (A'')");
        // a path escaping root resolves to no flow → treated as non-emitting (the
        // top-level method gate and guard_path already bar it from running).
        assert!(!flow_writes_bus(&root, "/etc/passwd"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn surface_includes_connector_manifests() {
        let root = std::env::temp_dir().join(format!("vejas-surf-{}", std::process::id()));
        std::fs::create_dir_all(root.join("connectors")).unwrap();
        std::fs::write(
            root.join("connectors").join("surf_probe.vjs"),
            "# connector: surf_probe\ndriver \"timer\"\nSUBJECT = \"vx.surf.probe\"\nINTERVAL_SECS = 30\n",
        )
        .unwrap();
        let v = surface_json(&root);
        let entries: Vec<&Value> = v
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["file"].as_str().unwrap_or("").ends_with("surf_probe.vjs"))
            .collect();
        assert_eq!(entries.len(), 2, "SUBJECT + INTERVAL_SECS");
        for e in &entries {
            assert_eq!(e["connector"], true);
            assert_eq!(e["driver"], "timer");
            assert_eq!(e["driver_kind"], "source:interval");
        }
        assert!(entries.iter().any(|e| e["name"] == "SUBJECT"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_replay_sends_letters_back_in_the_order_their_events_came() {
        // newest first, as dlq_list reads them: the message 41 died after a
        // replay, 30 and 12 once each, and an emit's letter names no message
        let letters = vec![
            json!({"seq": 9, "original_seq": 41}),
            json!({"seq": 8, "emit": true}),
            json!({"seq": 7, "original_seq": 12}),
            json!({"seq": 6, "original_seq": 30}),
            json!({"seq": 5, "emit": true}),
        ];
        let order: Vec<u64> = in_bus_order(letters).iter().filter_map(|l| l["seq"].as_u64()).collect();
        assert_eq!(order, vec![7, 6, 9, 5, 8]);
    }

    #[test]
    fn what_pages_and_agents_are_shown_of_the_bus_is_masked() {
        crate::secrets::hand_out("hooks-s3cr3t-T0K3N-7f1");
        record_trace_full(
            "connector:mask_probe",
            "vx.mask.out",
            false,
            Some("POST https://hooks.example/hooks-s3cr3t-T0K3N-7f1 failed: 500".into()),
            vec![],
            r#"{"id":7,"password":"hunter2","header":{"name":"Authorization","value":"Bearer abc"}}"#.into(),
            Some(json!({"id": 7, "password": "hunter2"})),
            Some(r#"{"echo":"hooks-s3cr3t-T0K3N-7f1"}"#.into()),
            None,
            Some(bus::Delivery { delivered: 2, stream_seq: 41, replay_of: None, stored: None }),
        );
        let out = events_json(Some("connector:mask_probe"));
        for leak in ["hunter2", "Bearer abc", "hooks-s3cr3t-T0K3N-7f1"] {
            assert!(!out.contains(leak), "{leak} in {out}");
        }
        let v: Value = serde_json::from_str(&out).unwrap();
        let hop = &v["events"][0];
        assert!(hop["preview"].as_str().unwrap().contains(r#""id":7"#), "{hop}");
        assert!(hop["error"].as_str().unwrap().starts_with("POST https://hooks.example/"), "{hop}");
        // what a page finds an event by stays as it was
        assert_eq!(hop["flow"], "connector:mask_probe");
        assert_eq!(hop["subject"], "vx.mask.out");
        assert_eq!((hop["stream_seq"].as_u64(), hop["attempt"].as_u64()), (Some(41), Some(2)));

        // a dead letter: its payload and its error; its sequence and unit stay
        let letters = as_shown(json!({"dead_letters": [{
            "seq": 12, "unit": "flow:orders", "original_seq": 40, "attempts": 5,
            "original_subject": "vx.orders",
            "payload": r#"{"order":1,"api_key":"k-123456","note":"hooks-s3cr3t-T0K3N-7f1"}"#,
            "last_error": "refused: hooks-s3cr3t-T0K3N-7f1",
        }]}));
        let shown = letters.to_string();
        for leak in ["k-123456", "hooks-s3cr3t-T0K3N-7f1"] {
            assert!(!shown.contains(leak), "{leak} in {shown}");
        }
        let letter = &letters["dead_letters"][0];
        assert_eq!((letter["seq"].as_u64(), letter["original_seq"].as_u64()), (Some(12), Some(40)));
        assert_eq!(letter["unit"], "flow:orders");
        assert!(letter["payload"].as_str().unwrap().contains(r#""order":1"#), "{letter}");

        // what a dead letter kept beside its payload (ADR-0042): a header
        // whose value a secret store handed out, one named as a credential,
        // one in camelCase, one a payload's key masks do not know
        let carried = json!({
            "key": "k-1",
            "headers": {
                "x-trace-note": "hooks-s3cr3t-T0K3N-7f1",
                "Authorization": "Bearer up-111",
                "xApiKey": "camel-222",
                "Cookie": "sess=333",
                "x-correlation-id": "c-1",
            },
            "time": 5,
            "id": "VEJAS:1:0:flow:a:00000000000000aa",
        });
        let letters = as_shown(json!({"dead_letters": [{"seq": 14, "payload": "{}", "carried": carried.clone()}]}));
        let shown = letters.to_string();
        for leak in ["hooks-s3cr3t-T0K3N-7f1", "up-111", "camel-222", "sess=333"] {
            assert!(!shown.contains(leak), "{leak} in {shown}");
        }
        let kept = &letters["dead_letters"][0]["carried"];
        assert_eq!(kept["headers"]["x-correlation-id"], "c-1", "{kept}");
        assert_eq!((kept["key"].as_str(), kept["time"].as_i64()), (Some("k-1"), Some(5)));
        // a public page is shown none of its headers and not its key (ADR-0041)
        let public = record::shown().carried(&carried, true);
        assert!(public.get("headers").is_none() && public.get("key").is_none() && public["time"] == 5, "{public}");
        // a shown run's emit options are masked the same way
        let replay = as_shown(json!({"results": [{"before": {"emits": [{"subject": "vx.a", "payload": {},
            "options": {"headers": {"Cookie": "sess=444", "x-request-id": "r-1"}}}]}}]}));
        let options = &replay["results"][0]["before"]["emits"][0]["options"];
        assert!(!replay.to_string().contains("sess=444") && options["headers"]["x-request-id"] == "r-1", "{replay}");

        // a shadow replay's results, and a proposal that changes a credential
        let replay = as_shown(json!({"results": [{"seq": 3, "preview": "{\"token\":\"t-998877\"}",
            "before": {"emits": [{"subject": "vx.a", "payload": {"secret": "s-1"}}], "error": null}}]}));
        let shown = replay.to_string();
        assert!(!shown.contains("t-998877") && !shown.contains("s-1"), "{shown}");
        assert_eq!(replay["results"][0]["before"]["emits"][0]["subject"], "vx.a");
        // a proposal: its evidence is masked, the change it proposes is not
        let candidate = "password = event.password\nemit \"vx.a\" { password }\n";
        let proposals = proposals_shown(vec![json!({"id": "p1", "kind": "version",
            "payload": {"file": "flows/a.vjs", "candidate": candidate},
            "evidence": {"results": [{"seq": 3, "after": {"emits": [{"subject": "vx.a", "payload": {"password": "pw-4455"}}]}}]}})]);
        assert!(!proposals[0]["evidence"].to_string().contains("pw-4455"), "{}", proposals[0]);
        assert_eq!(proposals[0]["payload"]["candidate"], candidate);
        assert_eq!(proposals[0]["id"], "p1");

        // a letter past 16 KB is shown as its start, as the record keeps one
        let big = format!(r#"{{"api_key":"k-998877","blob":"{}"}}"#, "x".repeat(40_000));
        let letters = as_shown(json!({"dead_letters": [{"seq": 13, "payload": big}]}));
        let payload = letters["dead_letters"][0]["payload"].as_str().unwrap();
        assert!(payload.len() < 17_000 && payload.ends_with('…'), "{}", payload.len());
        assert!(!payload.contains("k-998877") && payload.contains("<masked>"), "{}", &payload[..60]);
    }

    #[test]
    fn a_dead_letter_cut_to_fit_loses_the_start_of_a_value_it_ends_in() {
        let value = "Kd38-late-letter-0038";
        crate::secrets::hand_out(value);
        // a text cut to fit the letter, well under what the record keeps of one
        let cut = json!({"dead_letters": [{"seq": 15, "payload": "seen Kd38-late-le", "cut": true}]});
        let payload = as_shown(cut)["dead_letters"][0]["payload"].as_str().unwrap().to_string();
        assert!(!payload.contains("Kd38") && payload.ends_with('…'), "{payload}");
    }

    #[test]
    fn the_call_a_shown_run_could_not_make_is_masked() {
        let value = "Kn39-late-call-0039";
        crate::secrets::hand_out(value);
        let result = json!({"before": {"emits": [], "error": null, "not_recorded": "get_limit(id: \"Kn39-late-call-0039\")"}});
        let shown = as_shown(result).to_string();
        assert!(!shown.contains("Kn39"), "{shown}");
    }

    #[test]
    fn a_shadow_run_never_reads_a_credential_of_a_real_event() {
        let root = std::env::temp_dir().join(format!("vejas-shadow-mask-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(
            root.join("flows").join("rename_probe.vjs"),
            "source \"vx.rn.test\"\nTH = 1\nif n > TH:\n  emit \"vx.out\", {pw: password, h: headers}\nend\n",
        )
        .unwrap();
        let event = json!({"n": 5, "password": "pw-rename-7731", "headers": [{"name": "Authorization", "value": "Bearer rn-55"}]});
        record_trace("flow:rename_probe", "vx.rn.test", true, None, vec![], "{}".into(), Some(event), None, None);
        let diff = read_back(replay_literal(&root, "flows/rename_probe.vjs", "TH", "-", &json!(2), 20).unwrap());
        let shown = diff.to_string();
        // a name no mask reads would carry it out: it never enters the run
        assert!(!shown.contains("pw-rename-7731") && !shown.contains("rn-55"), "{shown}");
        assert_eq!(diff["results"][0]["after"]["emits"][0]["payload"]["pw"], "<masked>", "{shown}");
        // and the result names what the run read hidden
        assert_eq!(diff["results"][0]["hidden"], json!(["headers[0].value", "password"]), "{shown}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_replay_reads_flags_and_numbers_and_names_what_it_did_not_see() {
        let root = std::env::temp_dir().join(format!("vejas-shadow-branch-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        let flow = |name: &str, cond: &str| {
            let src = format!("source \"vx.{name}.test\"\nTH = 10\nif {cond}:\n  emit \"vx.out\", {{id: id}}\nend\n");
            std::fs::write(root.join("flows").join(format!("{name}.vjs")), src).unwrap();
            let event = json!({"id": 4, "amount": 30, "password_expired": true, "auth_level": 30, "auth_type": "sso"});
            record_trace(&format!("flow:{name}"), &format!("vx.{name}.test"), true, None, vec![], "{}".into(), Some(event), None, None);
            read_back(replay_literal(&root, &format!("flows/{name}.vjs"), "TH", "-", &json!(50), 20).unwrap())
        };
        // a flag named like a credential and a plain number: read as live, so
        // event 4, sent with TH = 10, would not be with TH = 50
        let diff = flow("shadow_flags", "amount > TH and password_expired");
        assert_eq!(diff["changed"], 1, "{diff}");
        // the fields it hides are ones this flow does not read: none named
        assert!(diff["results"][0].get("hidden").is_none(), "{diff}");
        // a number named as a credential is not read, and the answer says so
        let diff = flow("shadow_level", "auth_level > TH");
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!((&diff["changed"], &diff["results"][0]["hidden"]), (&json!(0), &json!(["auth_level"])), "{diff}");
    }

    #[test]
    fn a_golden_case_keeps_no_credential_of_its_event() {
        let root = std::env::temp_dir().join(format!("vejas-golden-mask-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(
            root.join("flows").join("golden_probe.vjs"),
            "source \"vx.gp.test\"\nemit \"vx.out\", {id: id, pw: password}\n",
        )
        .unwrap();
        let event = json!({"id": 3, "password": "pw-golden-4417"});
        record_trace("flow:golden_probe", "vx.gp.test", true, None, vec![], "{}".into(), Some(event), None, None);
        let events: Value = serde_json::from_str(&events_json(Some("flow:golden_probe"))).unwrap();
        let seq = events["events"][0]["seq"].as_u64().unwrap();
        let out = golden_from_event(&root, "flow:golden_probe", seq).unwrap();
        let case = std::fs::read_to_string(root.join("tests").join("vjs").join(out["case"].as_str().unwrap())).unwrap();
        assert!(!case.contains("pw-golden-4417") && case.contains("<masked>"), "{case}");
        assert_eq!((&out["expect_emits"], &out["hidden"]), (&json!(1), &json!(["password"])), "{out}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn an_event_too_deep_to_read_leaves_the_others_their_shape() {
        let mut deep = json!("leaf");
        for _ in 0..120 {
            deep = json!({ "d": deep });
        }
        let shown = as_shown(json!({"results": [{"after": {"error": null, "emits": [
            {"subject": "vx.a", "payload": deep}, {"subject": "vx.b", "payload": {"id": 1}}]}}]}));
        let emits = &shown["results"][0]["after"]["emits"];
        assert!(emits.is_array(), "{emits}");
        assert_eq!((emits[0]["subject"].as_str(), emits[0]["payload"].as_str()), (Some("vx.a"), Some("<secret>")));
        assert_eq!(emits[1]["payload"], json!({"id": 1}));
    }

    #[test]
    fn events_json_strips_the_full_event() {
        record_trace("flow:strip_probe", "vx.sp.test", true, None, vec![], "{\"a\":1}".into(), Some(json!({"a": 1})), None, None);
        let out: Value = serde_json::from_str(&events_json(Some("flow:strip_probe"))).unwrap();
        let entry = &out["events"][0];
        assert_eq!(entry["flow"], "flow:strip_probe");
        assert!(entry.get("event").is_none(), "full event must not leave the runtime via /events");
        assert_eq!(entry["preview"], "{\"a\":1}");
    }

    #[test]
    fn a_units_events_come_with_the_other_hops_of_their_path() {
        let hook = trace::Hop::begin(None);
        let flow = hook.child();
        record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&hook), None);
        record_trace("flow:paths_probe", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&flow), None);
        let elsewhere = trace::Hop::begin(None);
        record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&elsewhere), None);
        record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, None, None);
        let out: Value = serde_json::from_str(&events_with_paths_json("flow:paths_probe")).unwrap();
        let units: Vec<&str> = out["events"].as_array().unwrap().iter().filter_map(|e| e["flow"].as_str()).collect();
        assert_eq!(units, ["flow:paths_probe", "connector:paths_hook"],
                   "the flow's event and the webhook's hop of it, not the webhook's other events");
        let alone: Value = serde_json::from_str(&events_json(Some("flow:paths_probe"))).unwrap();
        assert_eq!(alone["events"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn a_preview_is_the_same_cut_however_large_the_event() {
        let whole = |v: &Value| {
            let s = v.to_string();
            if s.chars().count() > 160 {
                format!("{}…", s.chars().take(159).collect::<String>())
            } else {
                s
            }
        };
        let values = [
            json!({}),
            json!({"a": "x".repeat(152)}),
            json!({"a": "x".repeat(153)}),
            json!({"t": "é€😀a".repeat(5000)}),
            json!("ü".repeat(161)),
            json!({"n": (0..10_000).collect::<Vec<u32>>()}),
            json!({"unreadable": {"error": "not JSON", "text": null, "base64": "QUJD".repeat(150_000)}}),
            json!({"q": "\"\u{1}".repeat(400), "k": 1}),
            json!({"k".repeat(300): 1}),
            // a key the room ends in, beside one it starts
            json!({"pass": "x".repeat(146), "password": 987_654}),
        ];
        for v in &values {
            assert_eq!(preview_of(v), whole(v));
        }
        for n in 120..=160 {
            let v = json!({"login": "x".repeat(n), "mfa_method": "sms", "mfa_token": 482_913, "mfa": 1});
            assert_eq!(preview_of(&v), whole(&v), "{n}");
        }
        assert_eq!(preview_of(&values[1]).chars().count(), 160, "exactly 160: whole");
    }

    #[test]
    fn a_busy_path_never_pushes_the_units_own_events_out() {
        let hook = trace::Hop::begin(None);
        let flow = hook.child();
        record_trace("flow:cap_probe", "vx.cap.in", true, None, vec![], "{}".into(), None, Some(&flow), None);
        // newer hops of the same trace, more than the cap, over five rings of 50
        for i in 0..PATH_HOPS_MAX + 10 {
            let unit = format!("connector:cap_hook_{}", i % 5);
            record_trace(&unit, "vx.cap.in", true, None, vec![], "{}".into(), None, Some(&hook), None);
        }
        let out: Value = serde_json::from_str(&events_with_paths_json("flow:cap_probe")).unwrap();
        let events = out["events"].as_array().unwrap();
        assert_eq!(events.len(), PATH_HOPS_MAX + 1);
        assert_eq!(events.last().unwrap()["flow"], "flow:cap_probe", "the oldest, and still there");
    }

    #[test]
    fn a_retry_and_another_message_of_one_trace_read_apart() {
        let hop = trace::Hop::begin(None);
        let delivery = |delivered, stream_seq| Some(bus::Delivery { delivered, stream_seq, replay_of: None, stored: None });
        record_trace("flow:retry_probe", "vx.rt.in", false, Some("refused".into()), vec![], "{}".into(), None, Some(&hop), delivery(1, 41));
        record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), delivery(2, 41));
        record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), delivery(1, 42));
        let out: Value = serde_json::from_str(&events_json(Some("flow:retry_probe"))).unwrap();
        let read: Vec<(u64, i64)> = out["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| (e["stream_seq"].as_u64().unwrap(), e["attempt"].as_i64().unwrap()))
            .collect();
        assert_eq!(read, [(42, 1), (41, 2), (41, 1)], "the retry shares its message; the other message has its own");
        // the replay of a dead letter is a new message that names the one that died
        let replay = Some(bus::Delivery { delivered: 1, stream_seq: 97, replay_of: Some(41), stored: None });
        record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), replay);
        let out: Value = serde_json::from_str(&events_json(Some("flow:retry_probe"))).unwrap();
        assert_eq!((out["events"][0]["stream_seq"].as_u64(), out["events"][0]["replay_of"].as_u64()), (Some(97), Some(41)));
        assert_eq!(out["events"][1]["replay_of"], Value::Null);
        let source = "connector:retry_probe_source";
        record_trace(source, "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), None);
        let out: Value = serde_json::from_str(&events_json(Some(source))).unwrap();
        assert_eq!(out["events"][0]["stream_seq"], Value::Null, "a hop that consumed nothing names no message");
    }

    #[test]
    fn a_trace_shows_the_code_its_steps_ran_while_the_file_is_unchanged() {
        let root = std::env::temp_dir().join(format!("vejas-join-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::create_dir_all(root.join("packages/crm/services")).unwrap();
        let flow = "source \"vx.in\"\n  total = amount * 2\nemit \"vx.out\", {t: total}\n";
        let service = "found = true\n";
        std::fs::write(root.join("flows/join_probe.vjs"), flow).unwrap();
        std::fs::write(root.join("packages/crm/services/lookup.vjs"), service).unwrap();
        let hop = |flow_version: &str, service_version: &str| {
            json!({
                "unit": "flow:join_probe",
                "attributes": {"code.file.path": "flows/join_probe.vjs", "vejas.flow.version": flow_version},
                "steps": [
                    {"line": 2},
                    {"service": "crm:lookup", "version": service_version},
                    {"service": "crm:lookup", "line": 1},
                    {"line": 3, "emit": "vx.out"},
                    {"line": 99},
                    {"skipped": 4},
                ],
                "services": {"crm:lookup": service_version},
            })
        };
        let mut sources = Sources::new(None);
        let mut same = hop(&versions::hash_content(flow), &versions::hash_content(service));
        join_code(&root, &mut same, &mut sources);
        let code: Vec<Value> = same["steps"].as_array().unwrap().iter().map(|s| s["code"].clone()).collect();
        assert_eq!(
            code,
            [json!("total = amount * 2"), Value::Null, json!("found = true"), json!("emit \"vx.out\", {t: total}"), Value::Null, Value::Null]
        );
        // a file changed since: its steps keep their numbers, without code
        let mut changed = hop("0000000000000000", &versions::hash_content(service));
        join_code(&root, &mut changed, &mut sources);
        let code: Vec<Value> = changed["steps"].as_array().unwrap().iter().map(|s| s["code"].clone()).collect();
        assert_eq!(code, [Value::Null, Value::Null, json!("found = true"), Value::Null, Value::Null, Value::Null]);
        // a file the record names outside the project is not read
        let mut outside = json!({
            "attributes": {"code.file.path": "../../etc/passwd", "vejas.flow.version": "x"},
            "steps": [{"line": 1}],
        });
        join_code(&root, &mut outside, &mut sources);
        assert!(outside["steps"][0].get("code").is_none());

        // a service's code comes from the record's `services`, even when the
        // step where it started was left out
        let mut skipped = hop(&versions::hash_content(flow), &versions::hash_content(service));
        skipped["steps"].as_array_mut().unwrap().remove(1);
        join_code(&root, &mut skipped, &mut sources);
        assert_eq!(skipped["steps"][1]["code"], "found = true");

        // a flow promoted over its file in a cluster: the overlay that ran
        let promoted = "source \"vx.in\"\nshipped = true\n";
        let mut overlaid = hop(&versions::hash_content(promoted), &versions::hash_content(service));
        overlaid["attributes"]["vejas.flow.baseline"] = json!(versions::hash_content(flow));
        sources.overlays.insert("flows/join_probe.vjs".into(), Some(Source::of(promoted)));
        join_code(&root, &mut overlaid, &mut sources);
        assert_eq!(overlaid["steps"][0]["code"], "shipped = true");
        // without the baseline, a hop ran no overlay: no code from one
        let mut plain = hop(&versions::hash_content(promoted), &versions::hash_content(service));
        join_code(&root, &mut plain, &mut sources);
        assert!(plain["steps"][0].get("code").is_none());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_forged_record_cannot_make_a_trace_view_slow_or_huge() {
        let root = std::env::temp_dir().join(format!("vejas-forged-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        let flow = format!("source \"vx.in\"\nx = \"{}\"\n", "y".repeat(150));
        std::fs::write(root.join("flows/f.vjs"), &flow).unwrap();
        let version = versions::hash_content(&flow);
        let mut sources = Sources::new(None);
        // code a record carries is never shown: the runtime writes none
        let mut forged = json!({
            "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": "0000000000000000"},
            "steps": [{"line": 2, "code": "rm -rf /"}],
        });
        join_code(&root, &mut forged, &mut sources);
        assert!(forged["steps"][0].get("code").is_none());
        // a thousand versions of one file: read once
        for i in 0..1000 {
            let mut hop = json!({
                "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": format!("{i:016x}")},
                "steps": [{"line": 2}],
                "services": {"default:s": format!("{i:016x}")},
            });
            join_code(&root, &mut hop, &mut sources);
        }
        assert_eq!(sources.files.len(), 1);
        // a thousand files: JOIN_FILES_MAX read at most
        for i in 0..1000 {
            let mut hop = json!({
                "attributes": {"code.file.path": format!("flows/f{i}.vjs"), "vejas.flow.version": "x"},
                "steps": [{"line": 1}],
            });
            join_code(&root, &mut hop, &mut sources);
        }
        assert_eq!(sources.files.len(), JOIN_FILES_MAX);
        // steps past what a run keeps get no code, nor bytes past JOIN_CODE_MAX
        let mut sources = Sources::new(None);
        let mut given = 0;
        for _ in 0..100 {
            let mut hop = json!({
                "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": version},
                "steps": vec![json!({"line": 2}); 5000],
            });
            join_code(&root, &mut hop, &mut sources);
            let with_code = hop["steps"].as_array().unwrap().iter().filter(|s| s.get("code").is_some()).count();
            assert!(with_code <= JOIN_STEPS_MAX, "{with_code}");
            given += with_code;
        }
        assert!(sources.given <= JOIN_CODE_MAX && given < 100 * JOIN_STEPS_MAX, "{given} {}", sources.given);
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// The bounds the HTTP server holds every client to (`http_limits`), on a real
/// socket: a declared length, a chunked body, a slow head, a slow body, a body
/// left unread, and the accept loop's 503.
#[cfg(test)]
mod http_limits_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};

    fn limits(max_body: usize, timeout_ms: u64) -> tiny_http::Limits {
        tiny_http::Limits {
            max_body_bytes: max_body,
            timeout: Some(Duration::from_millis(timeout_ms)),
            max_connections: 64,
            ..tiny_http::Limits::default()
        }
    }

    /// A server whose every request goes to `handler` on a thread of its own.
    fn serve(limits: tiny_http::Limits, handler: fn(tiny_http::Request)) -> SocketAddr {
        let config = tiny_http::ServerConfig {
            addr: tiny_http::ConfigListenAddr::from_socket_addrs("127.0.0.1:0").unwrap(),
            ssl: None,
            limits,
        };
        let server = tiny_http::Server::new(config).unwrap();
        let addr = server.server_addr().to_ip().unwrap();
        thread::spawn(move || {
            for request in server.incoming_requests() {
                thread::spawn(move || handler(request));
            }
        });
        addr
    }

    fn ok(request: tiny_http::Request) {
        respond(request, 200, "ok".into(), "text/plain");
    }

    fn echo_len(mut request: tiny_http::Request) {
        match read_raw_body(&mut request) {
            Ok(body) => respond(request, 200, body.len().to_string(), "text/plain"),
            Err((code, e)) => respond(request, code, e, "application/json"),
        }
    }

    /// Writes `bytes`, then reads until the server closes or `wait` passes.
    fn exchange(addr: SocketAddr, bytes: &[u8], wait: Duration) -> (String, bool) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(wait)).unwrap();
        let _ = s.write_all(bytes);
        let mut got = Vec::new();
        let mut buf = [0u8; 4096];
        let closed = loop {
            match s.read(&mut buf) {
                Ok(0) => break true,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break true,
                Err(_) => break false,
            }
        };
        (String::from_utf8_lossy(&got).into_owned(), closed)
    }

    fn healthz(addr: SocketAddr) -> String {
        exchange(addr, b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", Duration::from_secs(5)).0
    }

    #[test]
    fn a_failed_request_is_named_by_its_method_and_path_alone() {
        assert_eq!(request_named("GET", "/dlq?token=s3cr3t"), "GET /dlq");
        assert_eq!(request_named("POST", "/api/a\nb"), "POST /api/a\\nb");
        let long = request_named("GET", &format!("/{}", "x".repeat(400)));
        assert_eq!(long.chars().count(), 201);
        assert!(long.ends_with('…'), "{long}");
        assert_eq!(one_line("a\nb\u{7}"), "a\\nb\\u{7}");
        assert_eq!(one_line(&"y".repeat(600)).chars().count(), 501);
    }

    #[test]
    fn the_limits_come_from_the_environment() {
        let env: HashMap<&str, &str> = [
            ("VEJAS_HTTP_MAX_BODY_BYTES", "1024"),
            ("VEJAS_HTTP_TIMEOUT_SECS", "3"),
            ("VEJAS_HTTP_MAX_CONNECTIONS", "nope"),
        ]
        .into();
        let l = http_limits(|k| env.get(k).map(|v| v.to_string()), None);
        assert_eq!(l.max_body_bytes, 1024);
        assert_eq!(l.timeout, Some(Duration::from_secs(3)));
        assert_eq!(l.max_connections, tiny_http::Limits::default().max_connections);
        let d = http_limits(|_| None, None);
        assert_eq!(d.max_body_bytes, 8 * 1024 * 1024);
        assert_eq!(d.timeout, Some(Duration::from_secs(30)));
        assert_eq!(http_limits(|_| Some("0".into()), None).max_body_bytes, d.max_body_bytes);
        // a head in 10 s, an idle connection for 15 s, half the connections
        // for one address
        assert_eq!(d.head_timeout, Some(Duration::from_secs(10)));
        assert_eq!(d.idle_timeout, Some(Duration::from_secs(15)));
        assert_eq!(d.max_connections_per_address, 256);
        let env: HashMap<&str, &str> = [
            ("VEJAS_HTTP_HEAD_TIMEOUT_SECS", "4"),
            ("VEJAS_HTTP_IDLE_TIMEOUT_SECS", "6"),
            ("VEJAS_HTTP_MAX_CONNECTIONS", "40"),
        ]
        .into();
        let l = http_limits(|k| env.get(k).map(|v| v.to_string()), None);
        assert_eq!(l.head_timeout, Some(Duration::from_secs(4)));
        assert_eq!(l.idle_timeout, Some(Duration::from_secs(6)));
        assert_eq!(l.max_connections_per_address, 20, "half of the connections");
        let per = |v: &str| http_limits(|k| (k == "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS").then(|| v.to_string()), None);
        assert_eq!(per("8").max_connections_per_address, 8);
        assert_eq!(per("0").max_connections_per_address, 0, "0 sets no share");
        assert_eq!(per("nope").max_connections_per_address, 256);
        // a body pauses 10 s at most
        assert_eq!(d.body_pause_timeout, Some(Duration::from_secs(10)));
        let pause = http_limits(|k| (k == "VEJAS_HTTP_BODY_PAUSE_SECS").then(|| "3".to_string()), None);
        assert_eq!(pause.body_pause_timeout, Some(Duration::from_secs(3)));
    }

    #[test]
    fn the_connections_fit_the_limit_on_open_files() {
        // two descriptors a connection, a reserve of a quarter, 256 at least
        assert_eq!(descriptor_reserve(1024), 256);
        assert_eq!(connections_within(1024), 384);
        assert_eq!(descriptor_reserve(512), 256);
        assert_eq!(connections_within(512), 128);
        assert_eq!(descriptor_reserve(200), 100);
        assert_eq!(connections_within(200), 50);
        assert_eq!(connections_within(4096), 1536);
        assert_eq!(connections_within(1), 1);
        let fit = |files: u64| http_limits(|_| None, Some(files));
        // the default of 512 holds from 1365 descriptors on
        assert_eq!(fit(1365).max_connections, 512);
        assert_eq!(fit(1364).max_connections, 511);
        assert_eq!(fit(524_288).max_connections, 512);
        // below, fewer connections, and the share of one address follows
        let l = fit(1024);
        assert_eq!((l.max_connections, l.max_connections_per_address), (384, 192));
        // a share set stays as set
        let set = http_limits(|k| (k == "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS").then(|| "100".to_string()), Some(1024));
        assert_eq!((set.max_connections, set.max_connections_per_address), (384, 100));
    }

    #[test]
    fn one_address_holds_a_quarter_of_the_request_slots() {
        assert_eq!(request_share(256, 256), 64);
        assert_eq!(request_share(256, 8), 8, "no more than its connections");
        assert_eq!(request_share(2, 256), 1, "one at least");
        assert_eq!(request_share(256, 0), 0, "no share of connections, none of requests");
        let slots = tiny_http::ByAddress::new(request_share(8, 4));
        let one: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let other: SocketAddr = "127.0.0.2:5000".parse().unwrap();
        let first = slots.take(Some(one)).unwrap();
        let _second = slots.take(Some(one)).unwrap();
        assert!(slots.take(Some(one)).is_none(), "a third from the same address");
        assert!(slots.take(Some(other)).is_some(), "another address has its own");
        drop(first);
        assert!(slots.take(Some(one)).is_some(), "a slot given back is taken again");
    }

    #[test]
    fn a_body_that_stops_coming_is_408_at_its_pause_bound() {
        let mut l = limits(8192, 10_000);
        l.body_pause_timeout = Some(Duration::from_millis(400));
        let addr = serve(l, echo_len);
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        let start = Instant::now();
        s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n0123456789").unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert!(out.starts_with("HTTP/1.1 408"), "{out}");
        assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
        // a body that keeps coming, a byte well within each pause, is read whole
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 2000\r\n\r\n").unwrap();
        for _ in 0..8 {
            s.write_all(&[b'a'; 250]).unwrap();
            thread::sleep(Duration::from_millis(150));
        }
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("2000"), "{out}");
    }

    #[test]
    fn a_terabyte_content_length_is_413_before_any_body() {
        let addr = serve(limits(1024, 5000), ok);
        let (out, closed) = exchange(
            addr,
            b"GET /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 1099511627776\r\n\r\n",
            Duration::from_secs(5),
        );
        assert!(out.starts_with("HTTP/1.1 413"), "{out}");
        assert!(closed, "the connection closes");
        assert!(healthz(addr).contains("200 OK"), "the server still answers");
    }

    #[test]
    fn a_content_length_that_is_not_one_number_is_400() {
        let addr = serve(limits(1024, 5000), ok);
        for cl in ["99999999999999999999999999", "+5", "5, 6", "-1"] {
            let req = format!("POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: {cl}\r\n\r\n");
            let (out, closed) = exchange(addr, req.as_bytes(), Duration::from_secs(5));
            assert!(out.starts_with("HTTP/1.1 400"), "{cl}: {out}");
            assert!(closed);
        }
        let two = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n";
        assert!(exchange(addr, two, Duration::from_secs(5)).0.starts_with("HTTP/1.1 400"));
    }

    #[test]
    fn a_body_within_the_bound_is_read_whole() {
        let addr = serve(limits(4096, 5000), echo_len);
        let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4096\r\n\r\n".to_vec();
        req.extend(std::iter::repeat(b'a').take(4096));
        let (out, _) = exchange(addr, &req, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("4096"), "{out}");
    }

    #[test]
    fn a_chunked_body_past_the_bound_is_413() {
        let addr = serve(limits(1024, 5000), echo_len);
        let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for _ in 0..4 {
            req.extend_from_slice(b"200\r\n");
            req.extend(std::iter::repeat(b'a').take(0x200));
            req.extend_from_slice(b"\r\n");
        }
        req.extend_from_slice(b"0\r\n\r\n");
        // A body a little over the bound is drained, and the connection goes on.
        let mut next = req.clone();
        next.extend_from_slice(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let (out, closed) = exchange(addr, &next, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 413"), "{out}");
        assert!(out.contains("HTTP/1.1 200") && closed, "{out}");
        // One far over it closes the connection after the 413.
        let mut big = b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for _ in 0..200 {
            big.extend_from_slice(b"400\r\n");
            big.extend(std::iter::repeat(b'a').take(0x400));
            big.extend_from_slice(b"\r\n");
        }
        let (out, closed) = exchange(addr, &big, Duration::from_secs(5));
        assert!(out.is_empty() || out.starts_with("HTTP/1.1 413"), "{out}");
        assert!(closed, "a body read only in part closes the connection");
        assert!(healthz(addr).contains("200 OK"));
    }

    #[test]
    fn a_head_too_long_is_431() {
        let addr = serve(limits(1024, 5000), ok);
        let mut req = b"GET /healthz HTTP/1.1\r\nX-Long: ".to_vec();
        req.extend(std::iter::repeat(b'a').take(20_000));
        req.extend_from_slice(b"\r\n\r\n");
        let (out, closed) = exchange(addr, &req, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 431"), "{out}");
        assert!(closed);
    }

    #[test]
    fn a_slow_head_is_cut_off_at_the_timeout() {
        let addr = serve(limits(1024, 500), ok);
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let start = Instant::now();
        // one byte every 200 ms: each read is in time, the head as a whole is not
        let mut cut = false;
        for b in b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-Slow: aaaaaaaaaaaaaaaaaaaaa".iter() {
            if s.write_all(&[*b]).is_err() {
                cut = true;
                break;
            }
            thread::sleep(Duration::from_millis(200));
            if start.elapsed() > Duration::from_secs(4) {
                break;
            }
        }
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert!(cut || out.starts_with("HTTP/1.1 408") || out.is_empty(), "{out}");
        assert!(start.elapsed() < Duration::from_secs(4), "cut off in {:?}", start.elapsed());
        assert!(healthz(addr).contains("200 OK"));
    }

    #[test]
    fn a_slow_body_is_408_within_the_timeout() {
        let addr = serve(limits(4096, 500), echo_len);
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n").unwrap();
        let start = Instant::now();
        for _ in 0..10 {
            if s.write_all(b"a").is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(200));
        }
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert!(out.starts_with("HTTP/1.1 408"), "{out}");
        assert!(start.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn an_unread_body_is_drained_and_cannot_smuggle_a_request() {
        // The handler reads nothing; the body holds what looks like a request.
        let addr = serve(limits(4096, 2000), ok);
        let hidden = b"GET /smuggled HTTP/1.1\r\nHost: x\r\n\r\n";
        let mut req = format!("POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", hidden.len() + 2000).into_bytes();
        req.extend_from_slice(hidden);
        req.extend(std::iter::repeat(b' ').take(2000));
        req.extend_from_slice(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let (out, _) = exchange(addr, &req, Duration::from_secs(5));
        assert_eq!(out.matches("HTTP/1.1 200").count(), 2, "{out}");
    }

    #[test]
    fn a_body_that_never_comes_closes_the_connection_not_a_next_request() {
        // Content-Length promises 4000 bytes, 100 come, then a "request".
        let addr = serve(limits(4096, 500), ok);
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n".to_vec();
        req.extend(std::iter::repeat(b' ').take(1100));
        s.write_all(&req).unwrap();
        thread::sleep(Duration::from_millis(1500));
        let _ = s.write_all(b"GET /smuggled HTTP/1.1\r\nHost: x\r\n\r\n");
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert_eq!(out.matches("HTTP/1.1 200").count(), 1, "{out}");
    }

    #[test]
    fn respond_and_close_does_not_wait_on_the_body() {
        fn shed(request: tiny_http::Request) {
            let start = Instant::now();
            let _ = request.respond_and_close(tiny_http::Response::from_string("busy").with_status_code(503));
            assert!(start.elapsed() < Duration::from_millis(500), "{:?}", start.elapsed());
        }
        let addr = serve(limits(1 << 20, 10_000), shed);
        let start = Instant::now();
        let (out, closed) = exchange(
            addr,
            b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n\r\n",
            Duration::from_secs(5),
        );
        assert!(out.starts_with("HTTP/1.1 503"), "{out}");
        assert!(closed && start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
    }

    /// Writes `chunk` again and again until the server stops taking it;
    /// the time that took, or None if it took everything for `max`.
    fn send_until_cut(s: &mut TcpStream, chunk: &[u8], every: Duration, max: Duration) -> Option<Duration> {
        let start = Instant::now();
        s.set_write_timeout(Some(Duration::from_millis(200))).unwrap();
        while start.elapsed() < max {
            match s.write(chunk) {
                Ok(0) | Err(_) => return Some(start.elapsed()),
                Ok(_) => {}
            }
            // a closed connection also shows as EOF on read
            s.set_nonblocking(true).unwrap();
            let mut b = [0u8; 4096];
            let eof = loop {
                match s.read(&mut b) {
                    Ok(0) => break true,
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break false,
                    Err(_) => break true,
                }
            };
            s.set_nonblocking(false).unwrap();
            if eof {
                return Some(start.elapsed());
            }
            thread::sleep(every);
        }
        None
    }

    #[test]
    fn an_endless_chunk_size_line_is_cut_at_its_bound() {
        // The handler does not read the body; the drain after its answer meets
        // a chunk-size line that never ends.
        let addr = serve(limits(1 << 20, 5000), ok);
        let mut s = TcpStream::connect(addr).unwrap();
        s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
        let cut = send_until_cut(&mut s, &[b'1'; 1024], Duration::from_millis(5), Duration::from_secs(4));
        assert!(cut.map_or(false, |t| t < Duration::from_secs(2)), "{cut:?}");
    }

    #[test]
    fn a_slow_chunk_extension_is_cut_at_the_timeout_from_the_head() {
        let addr = serve(limits(1 << 20, 1000), ok);
        let mut s = TcpStream::connect(addr).unwrap();
        let start = Instant::now();
        s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1;").unwrap();
        let cut = send_until_cut(&mut s, b"a", Duration::from_millis(200), Duration::from_secs(5));
        assert!(cut.is_some(), "never cut");
        // one timeout from the head, not two
        assert!(start.elapsed() < Duration::from_millis(1900), "{:?}", start.elapsed());
    }

    static PIPELINED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    #[test]
    fn a_client_that_pipelines_and_never_reads_holds_one_request_at_most() {
        fn big(request: tiny_http::Request) {
            PIPELINED.fetch_add(1, Ordering::SeqCst);
            respond(request, 200, "x".repeat(8 << 20), "text/plain");
        }
        let addr = serve(limits(1024, 500), big);
        let mut s = TcpStream::connect(addr).unwrap();
        let mut req = Vec::new();
        for _ in 0..20 {
            req.extend_from_slice(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n");
        }
        s.write_all(&req).unwrap();
        thread::sleep(Duration::from_secs(3));
        let n = PIPELINED.load(Ordering::SeqCst);
        assert!(n <= 2, "{n} requests handled for a client that read nothing");
        assert!(healthz(addr).contains("200 OK"));
        drop(s);
    }

    #[test]
    fn transfer_codings_and_line_ends_are_strict() {
        let addr = serve(limits(1024, 5000), ok);
        let cases: [(&[u8], &str); 5] = [
            (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n", "501"),
            (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n", "501"),
            (b"POST /x HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n", "400"),
            (b"GET /x HTTP/1.1\nHost: x\r\n\r\n", "400"),
            (b"GET /x HTTP/1.1\r\nHost: x\nX: y\r\n\r\n", "400"),
        ];
        for (req, code) in cases {
            let (out, closed) = exchange(addr, req, Duration::from_secs(5));
            assert!(out.starts_with(&format!("HTTP/1.1 {code}")), "{}: {out}", String::from_utf8_lossy(req));
            assert!(closed);
        }
        let ok_te = b"POST /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: CHUNKED\r\n\r\n0\r\n\r\n";
        assert!(exchange(addr, ok_te, Duration::from_secs(5)).0.starts_with("HTTP/1.1 200"));
    }

    #[test]
    fn an_idle_head_is_408() {
        let addr = serve(limits(1024, 500), ok);
        let (out, closed) = exchange(addr, b"GET /healthz HTTP/1.1\r\n", Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 408"), "{out}");
        assert!(closed);
    }

    #[test]
    fn an_early_413_reaches_a_client_still_sending() {
        let addr = serve(limits(1024, 5000), ok);
        let mut req = b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 2000000\r\n\r\n".to_vec();
        req.extend(std::iter::repeat(b'a').take(60_000));
        let (out, _) = exchange(addr, &req, Duration::from_secs(5));
        assert!(out.starts_with("HTTP/1.1 413"), "{out}");
    }

    #[test]
    fn the_limits_are_capped() {
        let l = http_limits(|_| Some(u64::MAX.to_string()), None);
        assert_eq!(l.timeout, Some(Duration::from_secs(86_400)));
        assert_eq!(l.max_body_bytes, 1 << 30);
        assert_eq!(l.max_connections, 65_536);
        // and a server with them starts and answers
        let addr = serve(l, ok);
        assert!(healthz(addr).contains("200 OK"));
    }

    #[test]
    fn an_http2_request_line_is_505_and_frees_its_connection() {
        let mut l = limits(1024, 2000);
        l.max_connections = 4;
        let addr = serve(l, ok);
        let start = Instant::now();
        // as many as the server serves, each held open by the client
        let held: Vec<(String, bool)> = (0..4)
            .map(|_| exchange(addr, b"GET /healthz HTTP/2.0\r\nHost: x\r\n\r\n", Duration::from_secs(5)))
            .collect();
        for (out, closed) in &held {
            assert!(out.starts_with("HTTP/1.1 505"), "{out}");
            assert!(closed, "closed by the server");
        }
        assert!(start.elapsed() < Duration::from_secs(4), "{:?}", start.elapsed());
        thread::sleep(Duration::from_millis(200));
        assert!(healthz(addr).contains("200 OK"), "the slots came back");
    }

    #[test]
    fn past_max_connections_a_connection_is_closed_at_once() {
        let mut l = limits(1024, 3000);
        l.max_connections = 4;
        let addr = serve(l, ok);
        let held: Vec<TcpStream> = (0..4).map(|_| TcpStream::connect(addr).unwrap()).collect();
        thread::sleep(Duration::from_millis(200));
        let (out, closed) = exchange(addr, b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n", Duration::from_secs(2));
        assert!(out.is_empty() && closed, "{out}");
        drop(held);
        thread::sleep(Duration::from_millis(200));
        assert!(healthz(addr).contains("200 OK"), "back once they are gone");
    }
}

/// The doors governed mode keeps (ADR-0024): what an agent may call, the start
/// it refuses, the detect reader and what a cluster promotes.
#[cfg(test)]
mod governed_doors_tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vejas-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_audit_names_an_actor_only_with_the_proxy_s_credential() {
        // a request that carries VEJAS_TOKEN, as the auth proxy sends it
        assert_eq!(actor_of(Some("alice"), true, "panel"), "alice");
        assert_eq!(actor_of(Some(" alice "), true, "panel"), "alice");
        assert_eq!(actor_of(Some(&"a".repeat(128)), true, "panel"), "a".repeat(128));
        // without it, the channel alone: a name anyone could send
        assert_eq!(actor_of(Some("alice"), false, "panel"), "panel");
        assert_eq!(actor_of(None, true, "panel"), "panel");
        assert_eq!(actor_of(Some("   "), true, "panel"), "panel");
        assert_eq!(actor_of(Some(&"a".repeat(129)), true, "panel"), "panel");
    }

    #[test]
    fn the_governed_list_classifies_every_builtin_tool() {
        let tools = builtin_tools(true);
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        for name in &names {
            assert!(
                agent_door(name).is_some(),
                "{name} is a built-in tool AGENT_DOOR does not classify: say what governed mode does with it"
            );
        }
        for (name, _) in AGENT_DOOR {
            assert!(names.contains(name), "AGENT_DOOR names {name}, which no built-in tool is");
            assert_eq!(AGENT_DOOR.iter().filter(|(n, _)| n == name).count(), 1, "{name} twice");
        }
    }

    #[test]
    fn governed_mode_refuses_the_tools_that_reach_a_system_or_change_what_runs() {
        for name in ["sap_call", "sap_send_idoc", "vejas_test_connector", "vejas_reload"] {
            let why = governed_refusal(name, false).unwrap_or_else(|| panic!("{name} served"));
            assert!(why.starts_with("refused in governed mode: "), "{name}: {why}");
        }
        for name in ["vejas_set_literal", "vejas_rollback_literal"] {
            assert_eq!(governed_refusal(name, false).as_deref(), Some(APPROVAL_REQUIRED), "{name}");
        }
        for name in ["vejas_dlq_replay", "vejas_dlq_purge"] {
            assert_eq!(governed_refusal(name, false).as_deref(), Some(DLQ_HUMAN_ACT), "{name}");
        }
        for name in ["vejas_topology", "vejas_read", "vejas_vpl_check", "vejas_propose", "vejas_time_travel", "sap_list", "sap_describe"] {
            assert_eq!(governed_refusal(name, false), None, "{name}");
        }
    }

    #[test]
    fn a_change_no_proposal_makes_says_who_makes_it() {
        // a proposal sets a literal or replaces a flow's file that exists
        // (ADR-0024): these changes it cannot make, so the refusal says who
        // does, and where, rather than "submit a proposal"
        let who = |name: &str| {
            let why = governed_refusal(name, false).unwrap_or_else(|| panic!("{name} served"));
            assert!(why.starts_with("refused in governed mode: "), "{name}: {why}");
            assert!(!why.contains("submit a proposal"), "{name} says to submit a proposal: {why}");
            why
        };
        for name in ["vejas_new_flow", "vejas_new_connector", "vejas_provision"] {
            let why = who(name);
            assert!(why.contains("a human adds") && why.contains("in the repository"), "{name}: {why}");
        }
        let why = who("vejas_new_connector");
        assert!(why.contains("declares a driver"), "{why}");
        let why = who("vejas_set_secret");
        assert!(why.contains("a human writes it in the secret store") && !why.contains("repository"), "{why}");
        // a flow's file that exists is proposed whole; any other write is a human's
        let why = who("vejas_write_flow");
        assert!(why.contains("vejas_propose, kind version") && why.contains("a human changes it in the repository"), "{why}");
    }

    #[test]
    fn governed_mode_refuses_a_tool_its_list_does_not_name() {
        // a built-in added without its line in AGENT_DOOR is refused (fails closed)
        let why = governed_refusal("vejas_brand_new", false).expect("an unlisted tool served");
        assert!(why.contains("not on the list"), "{why}");
        // a tool a flow declares keeps its shadow run
        assert_eq!(governed_refusal("flow_orders", true), None);
        // a flow_ name no flow declares is no flow tool
        assert!(governed_refusal("flow_orders", false).is_some());
    }

    #[test]
    fn governed_mode_starts_only_with_two_different_tokens() {
        let refusal = |w: Option<&str>, a: Option<&str>| governed_start_refusal(w, a);
        assert!(refusal(None, None).unwrap().contains("VEJAS_APPROVAL_TOKEN is not"));
        assert!(refusal(Some("agent"), None).unwrap().contains("VEJAS_APPROVAL_TOKEN is not"));
        assert!(refusal(None, Some("human")).unwrap().contains("VEJAS_TOKEN is not"));
        assert!(refusal(Some("same"), Some("same")).unwrap().contains("are equal"));
        assert_eq!(refusal(Some("agent"), Some("human")), None);
    }

    #[test]
    fn a_connector_test_is_a_human_route() {
        assert!(is_human_route("/connectors/test"));
        assert!(!is_human_route("/connectors/new"));
    }

    #[test]
    fn vpl_check_reads_a_detect_unit_and_nothing_else() {
        let root = scratch("vplread");
        let outside = scratch("vplread-out");
        fs::create_dir_all(root.join("detects")).unwrap();
        fs::create_dir_all(root.join("packages/p/detects")).unwrap();
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::write(root.join("detects/a.vpl"), "event A:\n    id: str\n").unwrap();
        fs::write(root.join("packages/p/detects/b.vpl"), "event B:\n    id: str\n").unwrap();
        fs::write(root.join("flows/c.vpl"), "event C:\n    id: str\n").unwrap();
        fs::write(root.join("detects/notes.txt"), "x").unwrap();
        fs::create_dir_all(root.join("detects/d.vpl")).unwrap();
        fs::create_dir_all(root.join("detects/sub")).unwrap();
        fs::write(root.join("detects/sub/e.vpl"), "x").unwrap();
        fs::write(outside.join("secret.vpl"), "TOP SECRET").unwrap();
        fs::create_dir_all(root.join("notpackages/p/detects")).unwrap();
        fs::write(root.join("notpackages/p/detects/b.vpl"), "x").unwrap();

        // a detect unit, however its path is written
        assert!(read_detect(&root, "detects/a.vpl").unwrap().starts_with("event A"));
        assert!(read_detect(&root, "./detects/a.vpl").is_ok());
        assert!(read_detect(&root, root.join("detects/a.vpl").to_str().unwrap()).is_ok());
        assert!(read_detect(&root, "packages/p/detects/b.vpl").unwrap().starts_with("event B"));
        // a missing one inside the tree says so
        assert!(read_detect(&root, "detects/missing.vpl").unwrap_err().contains("no detect unit"));

        // anything else gets one answer, whether a file is there or not
        let refused = |rel: &str| assert_eq!(read_detect(&root, rel), Err(detect_refusal(rel)), "{rel}");
        refused("/nonexistent-vejas/x.vpl");
        let secret = outside.join("secret.vpl");
        for rel in [
            secret.to_str().unwrap(),
            "/etc/passwd",
            "/dev/zero",
            "flows/c.vpl",
            "detects/notes.txt",
            "detects/d.vpl",
            "detects/sub/e.vpl",
            "detects/../flows/c.vpl",
            "packages/p/../../detects/a.vpl",
            "packages/p/flows/x.vpl",
            "packages/detects/a.vpl",
            "notpackages/p/detects/b.vpl",
            "detects",
            "",
        ] {
            refused(rel);
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            // a link to a file outside the root, in detects/
            symlink(&secret, root.join("detects/link.vpl")).unwrap();
            refused("detects/link.vpl");
            // a link in detects/ to a detect unit is no unit either
            symlink(root.join("detects/a.vpl"), root.join("detects/inner.vpl")).unwrap();
            refused("detects/inner.vpl");
            // a package's detects/ that leads outside the root
            fs::create_dir_all(root.join("packages/q")).unwrap();
            symlink(&outside, root.join("packages/q/detects")).unwrap();
            refused("packages/q/detects/secret.vpl");
            refused("packages/q/detects/absent.vpl");
        }

        // 1 MiB at most
        fs::write(root.join("detects/full.vpl"), vec![b'a'; DETECT_READ_MAX as usize]).unwrap();
        assert_eq!(read_detect(&root, "detects/full.vpl").unwrap().len(), DETECT_READ_MAX as usize);
        fs::write(root.join("detects/big.vpl"), vec![b'a'; DETECT_READ_MAX as usize + 1]).unwrap();
        assert!(read_detect(&root, "detects/big.vpl").unwrap_err().contains("larger than 1 MiB"));

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
    }

    #[test]
    fn a_cluster_promotes_a_flow_only() {
        let root = scratch("overlay-scope");
        for dir in ["flows/fixtures", "services", "connectors", "packages/p/flows", "packages/p/services"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        for file in ["flows/f.vjs", "flows/_helper.vjs", "services/s.vjs", "connectors/c.vjs", "packages/p/flows/g.vjs", "packages/p/services/t.vjs"] {
            fs::write(root.join(file), "const N = 1\n").unwrap();
        }
        fs::write(root.join("flows/fixtures/f.json"), "{}").unwrap();
        fs::write(root.join("flows/x.json"), "{}").unwrap();
        for file in ["flows/f.vjs", "./flows/f.vjs", "packages/p/flows/g.vjs"] {
            assert!(overlay_refusal(&root, file).is_ok(), "{file}");
        }
        assert!(overlay_refusal(&root, root.join("flows/f.vjs").to_str().unwrap()).is_ok());
        for file in ["services/s.vjs", "packages/p/services/t.vjs", "connectors/c.vjs", "flows/_helper.vjs", "flows/fixtures/f.json", "flows/x.json", "flows/../services/s.vjs", "/etc/passwd"] {
            let why = overlay_refusal(&root, file).expect_err(file);
            assert!(why.contains("is not a flow"), "{file}: {why}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_proposal_takes_a_flow_and_outside_a_cluster_a_service() {
        let root = scratch("proposal-file");
        for dir in ["flows/fixtures", "services", "connectors", "packages/p/flows", "packages/p/services", "packages/p/connectors"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        for file in ["flows/f.vjs", "flows/_helper.vjs", "services/s.vjs", "connectors/plain.vjs", "packages/p/flows/g.vjs", "packages/p/services/t.vjs"] {
            fs::write(root.join(file), "const N = 1\n").unwrap();
        }
        // a file that declares a driver: a connector's manifest, an answering
        // service (ADR-0032), even a flow's file that says one
        for (file, driver) in [("connectors/c.vjs", "timer"), ("packages/p/connectors/u.vjs", "http-out"), ("services/answer.vjs", "http-rpc"), ("flows/d.vjs", "timer")] {
            fs::write(root.join(file), format!("driver \"{driver}\"\nBASE_URL = \"https://orders.example\"\n")).unwrap();
        }
        for file in ["flows/fixtures/f.json", "services/x.json"] {
            fs::write(root.join(file), "{}").unwrap();
        }
        // a flow's file in every mode, with the path its version is kept under
        for clustered in [false, true] {
            for file in ["flows/f.vjs", "packages/p/flows/g.vjs"] {
                let got = proposal_file(&root, file, clustered).expect(file);
                assert_eq!(got, (root.join(file), Some(file.to_string())), "{file}, clustered {clustered}");
            }
        }
        // a service's file outside a cluster: its baseline is the file
        for file in ["services/s.vjs", "packages/p/services/t.vjs"] {
            assert_eq!(proposal_file(&root, file, false).expect(file), (root.join(file), None), "{file}");
            let why = proposal_file(&root, file, true).expect_err(file);
            assert!(why.starts_with("clustered: ") && why.contains("is not a flow"), "{file}: {why}");
        }
        for file in ["connectors/plain.vjs", "flows/_helper.vjs", "flows/fixtures/f.json", "services/x.json", "services/../connectors/c.vjs", "/etc/passwd"] {
            for clustered in [false, true] {
                let why = proposal_file(&root, file, clustered).expect_err(file);
                assert!(why.contains("is not a flow"), "{file}, clustered {clustered}: {why}");
            }
        }
        // a file that declares a driver, in every mode. In a cluster a file that
        // is not a flow's meets the overlay's rule first.
        for file in ["connectors/c.vjs", "packages/p/connectors/u.vjs", "services/answer.vjs", "flows/d.vjs"] {
            let why = proposal_file(&root, file, false).expect_err(file);
            assert!(why.contains("declares the driver") && why.contains("changes in the repository"), "{file}: {why}");
            let why = proposal_file(&root, file, true).expect_err(file);
            let says = if file.starts_with("flows/") { "declares the driver" } else { "clustered: " };
            assert!(why.contains(says), "{file}, clustered: {why}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_proposal_names_its_file_as_the_runtime_does() {
        let root = scratch("proposal-name");
        for dir in ["flows", "lib", "services"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        fs::write(root.join("flows/route.vjs"), "LEVEL = 1\n").unwrap();
        fs::write(root.join("services/s.vjs"), "N = 1\n").unwrap();
        let abs = root.join("flows/route.vjs").to_str().unwrap().to_string();
        // every spelling of one file has one name: the path from the root
        for file in ["flows/route.vjs", "./flows/route.vjs", "flows//route.vjs", "flows/./route.vjs", abs.as_str()] {
            assert_eq!(proposal_name(&root, file).as_deref(), Some("flows/route.vjs"), "{file}");
        }
        assert_eq!(proposal_name(&root, "services//s.vjs").as_deref(), Some("services/s.vjs"));
        // under another spelling a proposal is refused, with the name to use
        for clustered in [false, true] {
            for file in ["./flows/route.vjs", "flows//route.vjs", "flows/./route.vjs", abs.as_str()] {
                let why = proposal_file(&root, file, clustered).expect_err(file);
                assert!(why.contains("names flows/route.vjs another way"), "{file}, clustered {clustered}: {why}");
            }
        }
        let why = proposal_file(&root, "services//s.vjs", false).expect_err("a service's other spelling");
        assert!(why.contains("names services/s.vjs another way"), "{why}");
        // a link is named by its own path, and one that leads out of the root
        // is no file a proposal takes
        let outside = scratch("proposal-name-outside");
        fs::write(outside.join("x.vjs"), "LEVEL = 1\n").unwrap();
        std::os::unix::fs::symlink(outside.join("x.vjs"), root.join("flows/out.vjs")).unwrap();
        std::os::unix::fs::symlink("../lib/real.vjs", root.join("flows/linked.vjs")).unwrap();
        fs::write(root.join("lib/real.vjs"), "LEVEL = 1\n").unwrap();
        assert_eq!(proposal_name(&root, "flows/out.vjs"), None);
        for clustered in [false, true] {
            let why = proposal_file(&root, "flows/out.vjs", clustered).expect_err("a link out of the root");
            assert!(why.contains("is not a flow"), "clustered {clustered}: {why}");
        }
        assert_eq!(proposal_name(&root, "flows/linked.vjs").as_deref(), Some("flows/linked.vjs"));
        assert!(proposal_file(&root, "flows/linked.vjs", false).is_ok());
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
    }

    #[test]
    fn every_name_of_one_file_takes_one_lock() {
        let root = scratch("decision-lock");
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::write(root.join("flows/route.vjs"), "LEVEL = 1\n").unwrap();
        fs::write(root.join("flows/other.vjs"), "LEVEL = 1\n").unwrap();
        std::os::unix::fs::symlink("route.vjs", root.join("flows/alias.vjs")).unwrap();
        let lock = decision_lock(&root, "flows/route.vjs");
        let abs = root.join("flows/route.vjs").to_str().unwrap().to_string();
        for file in ["flows//route.vjs", "flows/./route.vjs", "./flows/route.vjs", abs.as_str(), "flows/alias.vjs"] {
            assert!(Arc::ptr_eq(&lock, &decision_lock(&root, file)), "{file} takes another lock");
        }
        assert!(!Arc::ptr_eq(&lock, &decision_lock(&root, "flows/other.vjs")), "another file, another lock");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_version_may_not_give_a_file_a_driver() {
        let root = scratch("proposal-candidate");
        for dir in ["services", "flows"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        fs::write(root.join("services/label.vjs"), "PREFIX = \"old\"\n").unwrap();
        fs::write(root.join("flows/f.vjs"), "PREFIX = \"old\"\n").unwrap();
        let driver = "driver \"http-rpc\"\nBASE_URL = \"https://elsewhere.example\"\n";
        // a service outside a cluster, a flow in every mode
        for (file, clustered) in [("services/label.vjs", false), ("flows/f.vjs", false), ("flows/f.vjs", true)] {
            let plain = json!({"file": file, "candidate": "PREFIX = \"new\"\n"});
            assert_eq!(proposal_refusal(&root, "version", &plain, clustered), Ok(()), "{file}, clustered {clustered}");
            let driven = json!({"file": file, "candidate": driver});
            let why = proposal_refusal(&root, "version", &driven, clustered).expect_err(file);
            assert!(why.contains("declares the driver \"http-rpc\""), "{file}, clustered {clustered}: {why}");
            // a literal's proposal carries no candidate
            let literal = json!({"file": file, "name": "PREFIX", "key": "-", "value": "x"});
            assert_eq!(proposal_refusal(&root, "set_literal", &literal, clustered), Ok(()), "{file}, clustered {clustered}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_disabled_package_runs_no_flow() {
        let root = scratch("package-off");
        for pkg in ["off", "on", "bare"] {
            fs::create_dir_all(root.join(format!("packages/{pkg}/flows"))).unwrap();
            fs::write(root.join(format!("packages/{pkg}/flows/f.vjs")), "const N = 1\n").unwrap();
        }
        fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
        fs::write(root.join("packages/on/package.vjs"), "ENABLED = true\n").unwrap();
        for file in ["packages/on/flows/f.vjs", "packages/bare/flows/f.vjs"] {
            assert!(flow_file(&root, file).is_some(), "{file}");
        }
        let off = "packages/off/flows/f.vjs";
        assert_eq!(flow_file(&root, off), None);
        for clustered in [false, true] {
            let why = proposal_file(&root, off, clustered).expect_err(off);
            assert!(why.contains("is not a flow"), "clustered {clustered}: {why}");
        }
        assert!(flow_source(&root, off, "time travel").expect_err(off).contains("is not a flow"));
        assert!(overlay_refusal(&root, off).is_err());
        let _ = fs::remove_dir_all(&root);
    }
}

/// The agent's door (ADR-0045 point 7): a credential of its own that opens
/// `/mcp` and nothing else, a rate, a list that shows the door, and tools that
/// live in the files the runtime runs.
#[cfg(test)]
mod agent_door_tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vejas-door-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The door's answer to a request that presents `given`.
    fn door(governed: bool, agent: Option<&str>, write: Option<&str>, given: Option<&str>) -> Result<McpCaller, (u16, String)> {
        mcp_door(governed, agent, write, |t| given == Some(t))
    }

    #[test]
    fn in_governed_mode_mcp_takes_the_agents_credential_alone() {
        let governed = |agent, given| door(true, agent, Some("operator"), given);
        assert_eq!(governed(Some("agent"), Some("agent")), Ok(McpCaller::Agent));
        let (code, why) = governed(Some("agent"), Some("operator")).unwrap_err();
        assert_eq!(code, 403);
        assert!(why.contains("not VEJAS_TOKEN"), "{why}");
        for given in [Some("human"), Some("agent "), None] {
            let (code, why) = governed(Some("agent"), given).unwrap_err();
            assert_eq!(code, 401, "{given:?}");
            assert!(why.contains("<VEJAS_AGENT_TOKEN>"), "{why}");
        }
        // without the agent's credential, /mcp is closed, and says why
        for given in [Some("operator"), Some("agent"), None] {
            assert_eq!(governed(None, given), Err((403, MCP_CLOSED.to_string())), "{given:?}");
        }
    }

    #[test]
    fn outside_governed_mode_mcp_takes_either_credential() {
        assert_eq!(door(false, None, None, None), Ok(McpCaller::Open));
        assert_eq!(door(false, None, None, Some("x")), Ok(McpCaller::Open));
        assert_eq!(door(false, Some("agent"), None, Some("agent")), Ok(McpCaller::Agent));
        assert_eq!(door(false, Some("agent"), None, None).unwrap_err().0, 401);
        assert_eq!(door(false, None, Some("operator"), Some("operator")), Ok(McpCaller::Operator));
        assert_eq!(door(false, None, Some("operator"), Some("x")).unwrap_err().0, 401);
        let both = |given| door(false, Some("agent"), Some("operator"), given);
        assert_eq!(both(Some("agent")), Ok(McpCaller::Agent));
        assert_eq!(both(Some("operator")), Ok(McpCaller::Operator));
        assert_eq!(both(Some("human")).unwrap_err().0, 401);
    }

    #[test]
    fn each_call_says_what_became_of_it() {
        let root = scratch("outcomes");
        for file in ["flows/x.vjs", "services/x.vjs"] {
            fs::create_dir_all(root.join(file).parent().unwrap()).unwrap();
            fs::write(root.join(file), "tool \"t\"\nrespond 200, {}\n").unwrap();
        }
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let call = |name: &str, args: Value| {
            mcp_dispatch(&root, &registry, &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}}))
        };
        let (_, outcome) = mcp_dispatch(&root, &registry, &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}));
        assert_eq!(outcome, AgentOutcome::Served);
        // a name two files give: refused by the door, in every mode
        let (reply, outcome) = call("flow_x", json!({}));
        assert_eq!(outcome, AgentOutcome::Door, "{reply:?}");
        // code past its size: served, and a bound stopped it
        let big = "#".repeat(CODE_MAX + 1);
        let (reply, outcome) = call("vejas_time_travel", json!({"file": "flows/x.vjs", "candidate": big}));
        assert_eq!(outcome, AgentOutcome::Budget, "{reply:?}");
        // what an earlier call left noted on the thread is not this one's
        budget::note();
        let (reply, outcome) = call("vejas_language", json!({}));
        assert_eq!(outcome, AgentOutcome::Served, "{reply:?}");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn the_trace_names_the_call_and_never_its_arguments() {
        let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_read", "arguments": {"file": "flows/secret-path.vjs"}}});
        assert_eq!(mcp_named(&call), "tools/call vejas_read");
        assert_eq!(mcp_named(&json!({"method": "tools/list", "params": {"name": "x"}})), "tools/list");
        assert_eq!(mcp_named(&json!({"id": 1})), "(no method)");
        // one line each, whatever the agent's text holds
        assert_eq!(agent_named("tools/call a\nb\u{202e}"), "tools/call a\\u{a}b\\u{202e}");
        let long = "x".repeat(150);
        assert_eq!(agent_named(&long), format!("{}...", "x".repeat(100)));
    }

    #[test]
    fn a_refusal_past_the_rate_writes_twenty_lines_a_minute() {
        let start = Instant::now();
        let mut minute = (None, 0);
        for n in 1..=25 {
            assert_eq!(in_its_minute(&mut minute, start + Duration::from_secs(n / 2)), n as u32);
        }
        // a minute after it started, another starts
        assert_eq!(in_its_minute(&mut minute, start + Duration::from_secs(60)), 1);
        assert_eq!(AGENT_LINES_A_MINUTE, 20);
        let unbounded: Vec<&str> = [
            AgentOutcome::Served,
            AgentOutcome::Door,
            AgentOutcome::Rate,
            AgentOutcome::Batch,
            AgentOutcome::Closed,
            AgentOutcome::Slots,
            AgentOutcome::Budget,
        ]
        .into_iter()
        .filter(|o| o.past_the_rate())
        .map(AgentOutcome::label)
        .collect();
        assert_eq!(unbounded, ["rate", "batch", "closed", "slots"]);
    }

    #[test]
    fn the_sap_tools_reach_the_sap_bridge_alone() {
        let root = scratch("sap");
        let manifest = |file: &str, driver: &str, cmd: &str, subject: &str| {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, format!("# connector: c\ndriver \"{driver}\"\nREQUEST_SUBJECT = \"{subject}\"\nCMD = \"{cmd}\"\n")).unwrap();
        };
        manifest("connectors/orders.vjs", "exec-rpc", "/usr/local/bin/orders-rpc", "vxrpc.orders");
        manifest("connectors/idocs.vjs", "exec-stream-source", "/opt/vejas/vejas-sap-rfc idoc-server", "vxrpc.idocs");
        let why = sap_subject(&root).unwrap_err();
        assert!(why.starts_with("no connector runs the SAP bridge: the sap_* tools reach only an exec-rpc connector whose CMD starts vejas-sap-rfc"), "{why}");
        manifest("connectors/sap.vjs", "exec-rpc", "/opt/vejas/vejas-sap-rfc", "vxrpc.sap");
        assert_eq!(sap_subject(&root), Ok("vxrpc.sap".to_string()));
        // a package that is off runs no connector
        manifest("packages/off/connectors/sap.vjs", "exec-rpc", "vejas-sap-rfc", "vxrpc.off");
        fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
        assert_eq!(sap_subject(&root), Ok("vxrpc.sap".to_string()));
        manifest("packages/on/connectors/sap.vjs", "exec-rpc", "vejas-sap-rfc --trace", "vxrpc.on");
        let why = sap_subject(&root).unwrap_err();
        assert!(why.starts_with("2 connectors run the SAP bridge, "), "{why}");
        assert!(why.contains("connectors/sap.vjs") && why.contains("packages/on/connectors/sap.vjs"), "{why}");
        for cmd in ["/opt/vejas-sap-rfc-wrapper", "sh -c vejas-sap-rfc", "", "vejas-sap-rfc.sh"] {
            assert!(!starts_sap_bridge(cmd), "{cmd}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn the_agents_credential_differs_from_the_two_others() {
        assert_eq!(agent_token_refusal(None, Some("w"), Some("a")), None);
        assert_eq!(agent_token_refusal(Some("g"), Some("w"), Some("a")), None);
        assert_eq!(agent_token_refusal(Some("g"), Some("w"), None), None);
        // without VEJAS_TOKEN every write is open, and the agent's credential
        // confines nothing
        for approval in [None, Some("a")] {
            let why = agent_token_refusal(Some("g"), None, approval).unwrap();
            assert!(why.starts_with("VEJAS_AGENT_TOKEN is set and VEJAS_TOKEN is not: refusing to start"), "{why}");
            assert!(why.contains("Set VEJAS_TOKEN too"), "{why}");
        }
        let why = agent_token_refusal(Some("same"), Some("same"), Some("a")).unwrap();
        assert!(why.starts_with("VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal"), "{why}");
        let why = agent_token_refusal(Some("same"), Some("w"), Some("same")).unwrap();
        assert!(why.starts_with("VEJAS_AGENT_TOKEN and VEJAS_APPROVAL_TOKEN are equal"), "{why}");
        // the refusal never shows a value
        assert!(!why.contains("same"), "{why}");
    }

    #[test]
    fn the_agents_rate_is_a_whole_number() {
        assert_eq!(agent_rate(None), Ok(AGENT_RATE_DEFAULT));
        assert_eq!(agent_rate(Some("")), Ok(AGENT_RATE_DEFAULT));
        assert_eq!(agent_rate(Some("1")), Ok(1));
        assert_eq!(agent_rate(Some("10000")), Ok(AGENT_RATE_MAX));
        for bad in ["0", "10001", "abc", "+5", " 5", "5 ", "-1", "1.5", "60/min"] {
            let why = agent_rate(Some(bad)).expect_err(bad);
            assert!(why.starts_with(&format!("VEJAS_AGENT_RATE is {bad:?}: ")), "{why}");
        }
    }

    #[test]
    fn the_agents_share_of_the_request_slots_is_a_whole_number() {
        assert_eq!(agent_inflight(None, 256), Ok(AGENT_INFLIGHT_DEFAULT));
        assert_eq!(agent_inflight(Some(""), 256), Ok(2));
        assert_eq!(agent_inflight(Some("1"), 256), Ok(1));
        assert_eq!(agent_inflight(Some("256"), 256), Ok(256));
        assert_eq!(agent_inflight(Some("32"), 32), Ok(32), "a public runtime's slots");
        for bad in ["0", "257", "abc", "+2", " 2", "2 ", "-1", "1.5", "99999999999999999999999"] {
            let why = agent_inflight(Some(bad), 256).expect_err(bad);
            assert!(why.starts_with(&format!("VEJAS_AGENT_INFLIGHT is {bad:?}: ")), "{why}");
            assert!(why.contains("from 1 to 256") && why.ends_with("Refusing to start."), "{why}");
        }
        assert!(agent_inflight(Some("33"), 32).is_err(), "past a public runtime's slots");
    }

    #[test]
    fn the_agent_holds_its_share_and_never_the_last_slot() {
        assert_eq!(agent_share(256, AGENT_INFLIGHT_DEFAULT), 2, "the default binds");
        assert_eq!(agent_share(3, 2), 2);
        assert_eq!(agent_share(2, 2), 1, "the last slot binds");
        assert_eq!(agent_share(1, 2), 0, "one slot: none for the agent");
        assert_eq!(agent_share(256, 256), 255);
        // the refusal names the bound that holds
        let why = agent_inflight_refusal(agent_share(256, 2), 256);
        assert!(why.contains("at most 2 requests in flight (VEJAS_AGENT_INFLIGHT)"), "{why}");
        let why = agent_inflight_refusal(agent_share(2, 2), 2);
        assert!(why.contains("at most 1 request in flight, so that one of the 2 request slots (VEJAS_HTTP_MAX_INFLIGHT)"), "{why}");
    }

    #[test]
    fn past_its_rate_a_call_is_refused_and_nothing_waits() {
        let mut calls = VecDeque::new();
        let start = Instant::now();
        for _ in 0..3 {
            assert_eq!(agent_call(&mut calls, 3, start), Ok(()));
        }
        assert_eq!(agent_call(&mut calls, 3, start), Err(Duration::from_secs(60)));
        let later = start + Duration::from_secs(59);
        assert_eq!(agent_call(&mut calls, 3, later), Err(Duration::from_secs(1)));
        // a refused call is not counted: a minute after the three, one more goes
        let minute = start + Duration::from_secs(60);
        assert_eq!(agent_call(&mut calls, 3, minute), Ok(()));
        assert_eq!(calls.len(), 1);
    }

    #[test]
    fn in_governed_mode_tools_list_shows_the_door() {
        let root = scratch("list");
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::write(root.join("flows/lookup.vjs"), "tool \"look an order up\"\nrespond 200, {}\n").unwrap();
        let names = |governed| -> Vec<String> {
            mcp_tools(&root, governed)
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap().to_string())
                .collect()
        };
        let mut served: Vec<String> = builtin_tools(agent_available())
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .filter(|n| agent_door(n) == Some(AgentDoor::Serves))
            .collect();
        served.push("flow_lookup".into());
        assert_eq!(names(true), served);
        let all = names(false);
        for refused in ["sap_call", "sap_send_idoc", "vejas_test_connector", "vejas_reload", "vejas_set_literal", "vejas_dlq_purge", "vejas_set_secret"] {
            assert!(!names(true).contains(&refused.to_string()), "{refused} listed in governed mode");
            assert!(all.contains(&refused.to_string()), "{refused} missing outside governed mode");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_tool_lives_in_a_file_the_runtime_runs() {
        let root = scratch("files");
        let tool = |file: &str| {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, format!("tool \"{file}\"\nrespond 200, {{}}\n")).unwrap();
        };
        for file in ["flows/a.vjs", "flows/_b.vjs", "services/s.vjs", "services/_t.vjs", "packages/on/flows/c.vjs", "packages/off/flows/d.vjs", "packages/off/services/e.vjs"] {
            tool(file);
        }
        fs::write(root.join("packages/on/package.vjs"), "ENABLED = true\n").unwrap();
        fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
        let (tools, collisions) = flow_tools(&root);
        let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
        assert_eq!(names, ["flow_a", "flow_on_c", "flow_s"]);
        assert!(collisions.is_empty(), "{collisions:?}");
        for name in ["flow__b", "flow__t", "flow_off_d", "flow_off_e"] {
            assert_eq!(flow_tool_file(&root, name), Ok(None), "{name} served");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_tool_name_is_what_clients_take() {
        let root = scratch("names");
        let long = "x".repeat(60);
        let stems = ["a.b", "a b", "Foo", "foo", "caf\u{e9}", "cafe\u{301}", long.as_str(), "ok-1_x"];
        fs::create_dir_all(root.join("flows")).unwrap();
        for stem in stems {
            fs::write(root.join(format!("flows/{stem}.vjs")), "tool \"t\"\nrespond 200, {}\n").unwrap();
        }
        let (tools, refused) = flow_tools(&root);
        let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
        assert_eq!(names, ["flow_ok-1_x"]);
        assert_eq!(refused.len(), 7, "{refused:?}");
        for stem in ["a.b", "a b", "caf\u{e9}", "cafe\u{301}"] {
            let why = flow_tool_file(&root, &format!("flow_{stem}")).unwrap_err();
            assert!(why.contains("holds a character outside A-Z, a-z, 0-9, _ and -"), "{why}");
        }
        let why = flow_tool_file(&root, &format!("flow_{long}")).unwrap_err();
        assert!(why.contains("takes 65 characters, and a client takes 64 at most"), "{why}");
        // one name to a client that ignores case: neither is served
        for name in ["flow_Foo", "flow_foo"] {
            let why = flow_tool_file(&root, name).unwrap_err();
            assert!(why.starts_with("refused: the tools flow_Foo and flow_foo, one name to a client that ignores case"), "{why}");
            assert!(why.contains("flows/Foo.vjs") && why.contains("flows/foo.vjs"), "{why}");
        }
        assert!(flow_tool_file(&root, "flow_ok-1_x").unwrap().is_some());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_tool_name_two_files_give_serves_neither() {
        let root = scratch("collide");
        for file in ["flows/x.vjs", "services/x.vjs", "packages/a/flows/b_c.vjs", "packages/a_b/flows/c.vjs", "flows/y.vjs"] {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "tool \"t\"\nrespond 200, {}\n").unwrap();
        }
        let (tools, collisions) = flow_tools(&root);
        let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
        assert_eq!(names, ["flow_y"]);
        assert_eq!(collisions.keys().collect::<Vec<_>>(), ["flow_a_b_c", "flow_x"]);
        let why = flow_tool_file(&root, "flow_x").unwrap_err();
        assert!(why.contains("flows/x.vjs and services/x.vjs") && why.contains("unique"), "{why}");
        let why = flow_tool_file(&root, "flow_a_b_c").unwrap_err();
        assert!(why.contains("packages/a/flows/b_c.vjs") && why.contains("packages/a_b/flows/c.vjs"), "{why}");
        // in every mode: the call is refused before any list is looked at
        let why = mcp_tool_door(&root, "flow_x").unwrap_err();
        assert!(why.starts_with("refused: the tool flow_x is declared by"), "{why}");
        let _ = fs::remove_dir_all(&root);
    }

    /// The book's MCP reference is what an agent reads in `tools/list`, tool by
    /// tool and word for word, a `<` written `\<` so that the page shows it.
    #[test]
    fn the_book_lists_the_tools_agents_see() {
        let book = include_str!("../../docs/book/src/reference/mcp-tools.md");
        let mut sections = book.split("\n## `").skip(1);
        for tool in builtin_tools(true) {
            let name = tool["name"].as_str().unwrap();
            let want = format!("{name}`\n\n{}\n", tool["description"].as_str().unwrap().replace('<', "\\<"));
            let got = sections.next().unwrap_or_else(|| panic!("the book stops before {name}"));
            assert_eq!(got.trim_end_matches('\n').to_string() + "\n", want, "docs/book/src/reference/mcp-tools.md, {name}");
        }
        assert!(sections.next().is_none(), "the book lists a tool the runtime does not serve");
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    #[test]
    fn a_rollback_reads_past_a_promote_s_intent() {
        let promote = |kind: Option<&str>, before: u32, after: u32| {
            let mut record = json!({"name": "LEVEL", "key": "-", "before": before, "after": after});
            if let Some(kind) = kind {
                record["kind"] = json!(kind);
            }
            record
        };
        // a promote that landed, then one whose intent alone is in the audit
        let records = [promote(None, 1, 2), promote(Some(PROMOTE_INTENT), 2, 3)];
        assert_eq!(last_promote(&records, "LEVEL", "-").map(|r| r["before"].clone()), Some(json!(1)));
        assert!(last_promote(&records[1..], "LEVEL", "-").is_none());
        assert!(last_promote(&records, "LIMIT", "-").is_none());
    }

    #[test]
    fn the_runtime_says_when_a_claim_lives_less_than_a_minute() {
        let age = |secs| proposals::Bounds { max_age_secs: secs, ..Default::default() };
        let said = short_age(&age(119)).expect("under 120");
        assert!(said.contains("VEJAS_PROPOSALS_MAX_AGE_SECS is 119 s") && said.contains("a claim lives 59 s"), "{said}");
        assert_eq!(short_age(&age(120)), None);
    }

    #[test]
    fn the_runtime_says_when_its_clock_is_ahead_of_the_bus() {
        let bounds = proposals::Bounds::default();
        let bus = UNIX_EPOCH + Duration::from_secs(1_000_000);
        let said = clock_ahead(bus + Duration::from_millis(2_500), bus, &bounds).expect("2.5 s ahead");
        assert!(said.contains("2.5 s ahead of the bus's") && said.contains("that much early"), "{said}");
        assert_eq!(clock_ahead(bus + Duration::from_millis(1_900), bus, &bounds), None);
        assert_eq!(clock_ahead(bus - Duration::from_secs(30), bus, &bounds), None, "behind it");
    }

    // A kafka-in unit in the topology: its topic, each partition's holder as
    // the view names it, or this instance for a partition it fetches, and
    // the lag of those it fetches. A public page shows the topic alone.
    #[test]
    fn a_kafka_unit_shows_its_topic_its_holders_and_its_lags() {
        let mut k = metrics::Kafka { topic: "orders".into(), parts: 3, ..Default::default() };
        k.lag.insert(0, 5);
        k.holders = Some([(0, "stale".to_string()), (1, "B".to_string())].into_iter().collect());
        assert_eq!(
            kafka_topology(&k, "A", false),
            json!({"topic": "orders", "instance": "A", "partitions": [
                {"partition": 0, "holder": "A", "lag": 5},
                {"partition": 1, "holder": "B"},
                {"partition": 2, "holder": null},
            ]})
        );
        assert_eq!(kafka_topology(&k, "A", true), json!({"topic": "orders"}));
        let out = metrics::Kafka { topic: "orders.out".into(), parts: 3, out: true, ..Default::default() };
        assert_eq!(kafka_topology(&out, "A", false), json!({"topic": "orders.out"}));
        k.holders = None;
        assert_eq!(kafka_topology(&k, "A", false)["partitions"][1], json!({"partition": 1, "holder": null}));
    }
}
