//! The ring of recent events and how a value is shown.

use super::*;

// ───────────────────────── event trace ─────────────────────────
//
// The last events each flow processed, in memory: the minimal honest answer to
// "what just went through, and did it work?". Served by GET /events, the
// vejas_events MCP tool, and the panel's live strip. A unit's ring holds 50
// entries, and the rings are bounded in bytes too: an entry keeps the bytes of
// its message, parsed when it is read.

/// The entries a unit's ring holds at most.
const PER_UNIT: usize = 50;

/// An event of more than this is not kept: its entry says where the stream
/// holds it. A smaller bound under a small ring (`whole_under`).
pub(crate) const EVENT_WHOLE: usize = 256 << 10;

/// One hop of one unit.
pub(crate) struct Entry {
    pub(crate) seq: u64,
    pub(crate) ts: u64,
    pub(crate) subject: String,
    ok: bool,
    error: Option<String>,
    emits: Vec<String>,
    preview: String,
    /// The preview of a kept event, derived at the first read that shows it.
    derived: OnceLock<String>,
    response: Option<String>,
    pub(crate) trace_id: Option<String>,
    span_id: Option<String>,
    /// The JetStream message the hop consumed and which delivery of it this
    /// was: a retry shares the message, another message of the trace does not.
    delivery: Option<bus::Delivery>,
    /// The event, for who runs it again; `/events` shows its preview.
    event: Event,
}

/// The event an entry holds.
pub(crate) enum Event {
    None,
    Kept(Box<[u8]>),
    /// Too large to be kept: it is read on the stream.
    OnStream,
}

impl Entry {
    /// When the event of this entry arrived: as its delivery says, else the
    /// second the entry was made, as for a request.
    pub(crate) fn received(&self) -> Option<i64> {
        let delivery = self.delivery.as_ref().and_then(bus::Delivery::received);
        delivery.or_else(|| i64::try_from(self.ts).ok()?.checked_mul(1000))
    }

    /// Its preview: the one given, or the start of the event it keeps.
    pub(crate) fn preview(&self) -> String {
        match &self.event {
            Event::Kept(data) if self.preview.is_empty() => {
                self.derived.get_or_init(|| preview_of(Message::of(data).event())).clone()
            }
            _ => self.preview.clone(),
        }
    }

    /// The bytes of the event, None when the hop kept none. One too large to
    /// be kept is read on the stream, where `subject` and the time it was
    /// stored must still be those of the hop.
    pub(crate) fn event_bytes(&self) -> Result<Option<std::borrow::Cow<'_, [u8]>>, String> {
        match &self.event {
            Event::None => Ok(None),
            Event::Kept(data) => Ok(Some((&data[..]).into())),
            Event::OnStream => {
                // no sequence: nothing to read, on any stream
                if self.delivery.is_none() {
                    return Err("event 0 is no longer on the stream".into());
                }
                let url = vejas_connector::bus_url!();
                let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
                Ok(Some(self.read_on(&js, &vejas_connector::names::here().stream)?.into()))
            }
        }
    }

    /// The event as `stream` holds it, at the sequence the hop consumed.
    fn read_on(&self, js: &bus::JetStream, stream: &str) -> Result<Vec<u8>, String> {
        let seq = self.delivery.as_ref().map_or(0, |d| d.stream_seq);
        let gone = || format!("event {seq} is no longer on the stream");
        let delivery = self.delivery.as_ref().ok_or_else(gone)?;
        // the first message of its subject from there: the hop's own, unless
        // it left the stream, or the stream was made again since
        let held = js
            .next_message(stream, &self.subject, seq)?
            .filter(|held| held.sequence == seq && delivery.stored.is_none_or(|at| held.stored == Some(at)))
            .ok_or_else(gone)?;
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(held.payload).map_err(|e| e.to_string())
    }

    /// The entry as `/events` shows it, before the masks.
    fn shown(&self) -> Value {
        let delivery = self.delivery.as_ref();
        json!({
            "seq": self.seq, "ts": self.ts, "subject": self.subject,
            "ok": self.ok, "error": self.error, "emits": self.emits, "preview": self.preview(),
            "response": self.response, "trace_id": self.trace_id, "span_id": self.span_id,
            "stream_seq": delivery.map(|d| d.stream_seq),
            "attempt": delivery.map(|d| d.delivered),
            // a dead letter's replay: the message that died, the same event
            "replay_of": delivery.and_then(|d| d.replay_of),
        })
    }

    /// The bytes it takes in the ring, close enough to what the allocator gives.
    fn weight(&self) -> usize {
        let text = |t: &Option<String>| t.as_ref().map_or(0, String::len);
        let event = match &self.event {
            Event::Kept(data) => data.len(),
            _ => 0,
        };
        std::mem::size_of::<Entry>()
            + self.subject.len()
            + text(&self.error)
            + self.preview.len()
            + text(&self.response)
            + text(&self.trace_id)
            + text(&self.span_id)
            + self.emits.iter().map(|s| s.len() + std::mem::size_of::<String>()).sum::<usize>()
            + event
    }
}

#[derive(Default)]
struct UnitRing {
    entries: VecDeque<Arc<Entry>>,
    bytes: usize,
}

/// The rings of all units, and the bytes they hold.
pub(crate) struct Ring {
    units: HashMap<String, UnitRing>,
    bytes: usize,
    max: usize,
}

impl Ring {
    pub(crate) fn new(max: usize) -> Ring {
        Ring { units: HashMap::new(), bytes: 0, max }
    }

    /// Keep `entry` last in the ring of `unit`. The unit lets its oldest go
    /// past its count or its share; past the total, the unit that holds the
    /// most lets its oldest go.
    fn push(&mut self, unit: &str, entry: Arc<Entry>) {
        let weight = entry.weight();
        if !self.units.contains_key(unit) {
            self.units.insert(unit.to_string(), UnitRing::default());
        }
        let share = self.max / 8;
        let Some(ring) = self.units.get_mut(unit) else { return };
        ring.entries.push_back(entry);
        ring.bytes += weight;
        self.bytes += weight;
        while ring.entries.len() > PER_UNIT || ring.bytes > share {
            let Some(gone) = ring.oldest_goes() else { break };
            self.bytes -= gone;
        }
        while self.bytes > self.max {
            let Some(most) = self.units.values_mut().max_by_key(|unit| unit.bytes) else { break };
            let Some(gone) = most.oldest_goes() else { break };
            self.bytes -= gone;
        }
    }

    pub(crate) fn unit(&self, unit: &str) -> impl DoubleEndedIterator<Item = &Arc<Entry>> {
        self.units.get(unit).into_iter().flat_map(|ring| ring.entries.iter())
    }

    fn all(&self) -> impl Iterator<Item = (&str, &Arc<Entry>)> {
        self.units.iter().flat_map(|(name, ring)| ring.entries.iter().map(move |e| (name.as_str(), e)))
    }
}

impl UnitRing {
    /// Its oldest entry let go, and the bytes that frees.
    fn oldest_goes(&mut self) -> Option<usize> {
        let gone = self.entries.pop_front()?.weight();
        self.bytes -= gone;
        Some(gone)
    }
}

/// What the rings of the process hold at most (`VEJAS_EVENTS_MAX_BYTES`). A
/// unit holds an eighth of it at most.
fn ring_max() -> usize {
    static MAX: OnceLock<usize> = OnceLock::new();
    *MAX.get_or_init(|| usize::try_from(vejas_connector::environment::number("VEJAS_EVENTS_MAX_BYTES")).unwrap_or(usize::MAX))
}

/// The most bytes an entry keeps of its event, and of the subjects it emitted,
/// under a ring of `max`: `EVENT_WHOLE`, less when a unit's share is small.
fn whole_under(max: usize) -> usize {
    EVENT_WHOLE.min(max / 8 / 4)
}

static TRACES: OnceLock<Mutex<Ring>> = OnceLock::new();
pub(crate) static TRACE_SEQ: AtomicU64 = AtomicU64::new(0);

/// The ring, locked. Every message's hop waits on this lock.
pub(crate) fn ring() -> std::sync::MutexGuard<'static, Ring> {
    TRACES
        .get_or_init(|| Mutex::new(Ring::new(ring_max())))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `text`, cut to `most` bytes at most, and marked when it is.
fn cut_to(mut text: String, most: usize) -> String {
    if text.len() > most {
        let mut at = most;
        while !text.is_char_boundary(at) {
            at -= 1;
        }
        text.truncate(at);
        text.shrink_to_fit();
        text.push('…');
    }
    text
}

/// The subjects a hop emitted, the first `most` bytes of them, then how many
/// more there were.
fn first_of(mut emits: Vec<String>, most: usize) -> Vec<String> {
    let mut left = most;
    let fits = emits.iter().take_while(|s| match left.checked_sub(s.len() + std::mem::size_of::<String>()) {
        Some(rest) => {
            left = rest;
            true
        }
        None => false,
    });
    let kept = fits.count();
    if kept < emits.len() {
        let more = emits.len() - kept;
        emits.truncate(kept);
        emits.shrink_to_fit();
        emits.push(format!("… {more} more"));
    }
    emits
}

/// An event a hop processed: its message's bytes, and as it was read.
pub type Processed<'a> = (&'a [u8], &'a Value);

#[allow(clippy::too_many_arguments)]
pub fn record_trace(
    flow: &str,
    subject: &str,
    ok: bool,
    error: Option<String>,
    emits: Vec<String>,
    preview: String,
    event: Option<Processed>,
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
    event: Option<Processed>,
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
    health::event(unit, ok, error.as_deref());
    let seq = TRACE_SEQ.fetch_add(1, Ordering::SeqCst);
    // what is copied, and cut, before the lock is taken
    let whole = whole_under(ring_max());
    let (event, preview) = match event {
        None => (Event::None, preview),
        Some((data, _)) if data.len() <= whole => (Event::Kept(data.into()), preview),
        Some((_, read)) if preview.is_empty() => (Event::OnStream, preview_of(read)),
        Some(_) => (Event::OnStream, preview),
    };
    let entry = Arc::new(Entry {
        seq,
        ts: now_secs(),
        subject: subject.to_string(),
        ok,
        error: error.map(|e| cut_to(e, whole / 4)),
        emits: first_of(emits, whole),
        preview,
        derived: OnceLock::new(),
        response: response.map(|r| cut_to(r, whole / 4)),
        trace_id,
        span_id,
        delivery,
        event,
    });
    ring().push(unit, entry);
}

/// Newest-first flat list of trace entries, optionally for one flow, capped.
/// The stored full event stays internal (replay fuel), only the preview goes out.
pub(crate) fn events_json(flow: Option<&str>) -> String {
    events_out(flow, false)
}

/// One unit's events, each with the other hops of its path (the entries that
/// share its trace id), for a page that follows events end to end. A unit that
/// sends often (a timer) never pushes a quiet flow's events out of it, as it
/// does out of the newest hundred of all units.
pub(crate) fn events_with_paths_json(unit: &str) -> String {
    events_out(Some(unit), true)
}

/// The other hops `/events?paths=1` gives with a unit's events, the newest.
pub(crate) const PATH_HOPS_MAX: usize = 200;

/// What a page or an agent is shown of the bus (ADR-0017), masked as the
/// trace record masks it: credential-named keys and pairs, and the values the
/// secret stores handed out. Only the fields that carry what went through the
/// bus, by their names in the runtime's answers; units, sequences, times and
/// trace ids stay as they are, since pages find events and letters by them.
/// A dead letter's `carried` envelope is masked as the record masks one: a
/// header whose name reads as a credential's too (ADR-0039), and a public
/// page is shown none of its headers.
pub(crate) fn as_shown(v: Value) -> Value {
    as_shown_with(v, &record::shown())
}

/// `v` as `as_shown` shows it, with the masks `scrub` holds.
pub(crate) fn as_shown_with(mut v: Value, scrub: &record::Shown) -> Value {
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
                        ("subject" | "original_subject", Value::String(s)) => *s = scrub.name(s),
                        // the caller's own words about its trace, a header
                        ("tracestate", Value::String(s)) => *s = if public::on() { String::new() } else { scrub.text(s, false) },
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
                                    Value::String(subject) => *subject = scrub.name(subject),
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
/// proposed, the candidate with the credentials the change masks, and the
/// evidence, events of the bus, masked (ADR-0034).
pub(crate) fn proposals_shown(list: Vec<Value>) -> Vec<Value> {
    let scrub = record::shown();
    list.into_iter().map(|p| proposal_shown(p, &scrub)).collect()
}

/// One proposal, or a decision's answer that holds it under `proposal`.
pub(crate) fn proposal_shown(mut p: Value, scrub: &record::Shown) -> Value {
    if let Some(inner) = p.get_mut("proposal") {
        let shown = proposal_shown(inner.take(), scrub);
        *inner = shown;
    }
    // a record of a later release's kind: the fields every kind has, as this
    // release cannot tell what in the rest is masked (ADR-0045 point 8)
    if p["kind"].as_str().is_some_and(|kind| !proposals::known(kind)) {
        return proposals::common(p);
    }
    if p["kind"] == "action" {
        return crate::action::queue::shown(p, &proposals::bounds());
    }
    // the candidate is shown as its change is, its credentials masked: the
    // queue keeps it whole, since an approval writes it
    if let Some(candidate) = p.get_mut("payload").and_then(|payload| payload.get_mut("candidate")) {
        if let Some(src) = candidate.as_str() {
            *candidate = crate::review::without_credentials(src, record::MASKED).into();
        }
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
pub(crate) fn shadow_input(event: &Value, scrub: &record::Shown, reads: &[String]) -> (Value, Vec<String>) {
    let all = reads.iter().any(|r| r == "event");
    scrub.shadow_input(event, &|top| all || reads.iter().any(|r| r == top))
}

/// The envelope a shadow run reads (ADR-0042, point 5), masked as the record
/// masks one: a header whose name reads as a credential's (ADR-0039), a key
/// named as one or a value handed out (ADR-0017), does not enter the run.
/// What is hidden is named under `envelope`.
pub(crate) fn shadow_envelope(envelope: &Value, scrub: &record::Shown, hidden: &mut Vec<String>) -> Value {
    let by_name = record::headers_masked(envelope.clone());
    if let (Some(given), Some(masked)) = (envelope["headers"].as_object(), by_name["headers"].as_object()) {
        for (name, value) in given {
            if masked.get(name) != Some(value) && hidden.len() < HIDDEN_MAX {
                hidden.push(format!("envelope.headers.{name}"));
            }
        }
    }
    let (read, masked) = scrub.shadow_input(&by_name, &|_| true);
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
pub(crate) const HIDDEN_MAX: usize = 20;

/// A shadow run's result, naming the fields it read hidden, when there are.
pub(crate) fn with_hidden(mut result: Value, hidden: Vec<String>) -> Value {
    if !hidden.is_empty() {
        result["hidden"] = json!(hidden);
    }
    result
}

/// A doc of `fields`, each value moved in: `json!` copies a value it is
/// given by name.
pub(crate) fn doc<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

/// What two shown runs gave for one event, `head` naming the event: the
/// emits of each are moved in, since they hold what their run held.
pub(crate) fn run_result(head: Value, before: Value, after: Value, changed: bool, hidden: Vec<String>) -> Value {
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
pub(crate) struct ShownResult {
    pub(crate) text: Arc<str>,
    pub(crate) masks: Option<u64>,
    pub(crate) brief: Value,
}

/// Why a result kept is shown by its brief: what the masks learned since
/// it was kept could not be looked for in it.
pub(crate) const WITHHELD: &str = "the masks learned of a value handed out since this result was kept, and its text could \
     not be read again to mask it: what names it and whether it changed are kept";

impl ShownResult {
    /// `result` masked and written: the value goes once it is written.
    pub(crate) fn of(result: Value, scrub: &record::Shown, brief: Value) -> ShownResult {
        let shown = as_shown_with(result, scrub);
        ShownResult { text: shown.to_string().into(), masks: scrub.generation(), brief }
    }

    /// Its brief in its place, with why, masked as the masks stand.
    pub(crate) fn briefly(brief: Value, why: (&str, String), scrub: &record::Shown) -> ShownResult {
        let mut shown = brief.clone();
        shown[why.0] = json!(why.1);
        ShownResult::of(shown, scrub, brief)
    }

    /// The bytes of its text.
    pub(crate) fn len(&self) -> usize {
        self.text.len()
    }

    /// The result as the masks stand, when they learned of a value handed
    /// out since it was masked: None when it is masked as they stand. A
    /// text that may hold none of their values (`Shown::may_hold`) stays as
    /// it is; any other is read back and masked again, alone, for the
    /// values (`Shown::again`), and one that cannot be read back is
    /// withheld: its brief stands in for it, and it never keeps the masks
    /// it had.
    pub(crate) fn again(&self, scrub: &record::Shown) -> Option<ShownResult> {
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
    pub(crate) static MASKING: std::cell::RefCell<Option<Box<dyn Fn()>>> = const { std::cell::RefCell::new(None) };
}

/// An answer that lists the results of shown runs, as JSON text: its other
/// fields masked as `as_shown` masks them, and its results under `results`,
/// written from their texts where that key goes among the others, as
/// serde_json writes a doc. A result that would take them past `bytes` is
/// shown by its brief, as `shown_within` shows one: a result masked again
/// may have grown.
pub(crate) fn answer_of(head: Value, results: &[ShownResult], scrub: &record::Shown, bytes: usize) -> String {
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
pub(crate) fn answer_with(head: Value, results: Vec<ShownResult>) -> String {
    let scrub = record::shown();
    let results: Vec<ShownResult> = results.into_iter().map(|r| r.again(&scrub).unwrap_or(r)).collect();
    answer_of(head, &results, &scrub, budget::SHOWN)
}

pub(crate) fn events_out(flow: Option<&str>, paths: bool) -> String {
    let newest_first = |hops: &mut Vec<(&str, &Arc<Entry>)>| hops.sort_unstable_by_key(|(_, e)| std::cmp::Reverse(e.seq));
    // Every message's hop waits on this lock: under it, only the choice; the
    // copies, the previews and the serialising after.
    let picked: Vec<(String, Arc<Entry>)> = {
        let ring = ring();
        let mut picked: Vec<(&str, &Arc<Entry>)> = match flow {
            Some(f) => {
                // the unit's own ring (50) whole; the other hops capped, so a
                // busy path never pushes the unit's oldest events out
                let mut own: Vec<(&str, &Arc<Entry>)> = ring.unit(f).map(|e| (f, e)).collect();
                if paths {
                    let traces: HashSet<&str> = own.iter().filter_map(|(_, e)| e.trace_id.as_deref()).collect();
                    let mut others: Vec<(&str, &Arc<Entry>)> = ring
                        .all()
                        .filter(|&(name, e)| name != f && e.trace_id.as_deref().is_some_and(|t| traces.contains(t)))
                        .collect();
                    newest_first(&mut others);
                    others.truncate(PATH_HOPS_MAX);
                    own.extend(others);
                }
                own
            }
            None => ring.all().collect(),
        };
        newest_first(&mut picked);
        if flow.is_none() {
            picked.truncate(100);
        }
        picked.into_iter().map(|(name, e)| (name.to_string(), Arc::clone(e))).collect()
    };
    let events: Vec<Value> = picked
        .into_iter()
        .map(|(unit, e)| {
            let mut out = e.shown();
            out["flow"] = Value::String(unit);
            out
        })
        .collect();
    as_shown(json!({ "events": events })).to_string()
}

/// The beginning of an event as the ring shows it: 160 characters at most,
/// written only as far as that takes, however large the event (`/events`
/// derives it under the ring's lock).
pub(crate) fn preview_of(v: &Value) -> String {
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
pub(crate) fn clipped(v: &Value, room: &mut usize) -> Value {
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

/// An event as a hop gives it to the ring, for the tests.
#[cfg(test)]
pub(crate) fn processed(event: Value) -> Processed<'static> {
    let data = serde_json::to_vec(&event).unwrap_or_default();
    (Box::leak(data.into_boxed_slice()), Box::leak(Box::new(event)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(seq: u64, event: Event, emits: Vec<String>) -> Arc<Entry> {
        Arc::new(Entry {
            seq,
            ts: 0,
            subject: "vx.in".into(),
            ok: true,
            error: None,
            emits,
            preview: String::new(),
            derived: OnceLock::new(),
            response: None,
            trace_id: None,
            span_id: None,
            delivery: None,
            event,
        })
    }

    fn kept(seq: u64, bytes: usize) -> Arc<Entry> {
        entry(seq, Event::Kept(vec![b' '; bytes].into()), Vec::new())
    }

    fn seqs(ring: &Ring, unit: &str) -> Vec<u64> {
        ring.unit(unit).map(|e| e.seq).collect()
    }

    #[test]
    fn a_unit_holds_fifty_entries_and_an_eighth_of_the_bytes() {
        let mut ring = Ring::new(800_000);
        for seq in 0..60 {
            ring.push("count", kept(seq, 0));
        }
        assert_eq!(seqs(&ring, "count"), (10..60).collect::<Vec<_>>());
        for seq in 0..5 {
            ring.push("share", kept(seq, 30_000));
        }
        assert_eq!(seqs(&ring, "share"), [2, 3, 4], "100,000 bytes are an eighth");
        assert!(ring.units["share"].bytes <= 100_000);
    }

    #[test]
    fn past_the_total_the_unit_that_holds_the_most_loses_its_oldest() {
        let mut ring = Ring::new(80_000);
        for unit in 0..10 {
            ring.push(&format!("u{unit}"), kept(0, 7_000));
            ring.push(&format!("u{unit}"), kept(1, 1_000));
        }
        ring.push("small", kept(2, 100));
        assert!(ring.bytes <= 80_000, "{}", ring.bytes);
        assert_eq!(ring.bytes, ring.units.values().map(|u| u.bytes).sum::<usize>());
        assert_eq!(seqs(&ring, "small"), [2]);
        assert!((0..10).any(|unit| seqs(&ring, &format!("u{unit}")) == [1]));
        assert_eq!(seqs(&ring, "u9"), [0, 1], "the last to come holds what it brought");
    }

    #[test]
    fn a_large_event_is_left_to_the_stream_and_keeps_its_preview() {
        let event = json!({"b": "y".repeat(EVENT_WHOLE), "a": 1});
        let data = serde_json::to_vec(&event).unwrap();
        record_trace("flow:large_probe", "vx.large", true, None, vec![], String::new(), Some((&data, &event)), None, None);
        let small = json!({"b": 2, "a": 1});
        let bytes = br#"{"b": 2, "a": 1}"#;
        record_trace("flow:large_probe", "vx.large", true, None, vec![], String::new(), Some((bytes, &small)), None, None);
        let held: Vec<Arc<Entry>> = ring().unit("flow:large_probe").cloned().collect();
        assert!(matches!(held[0].event, Event::OnStream) && matches!(held[1].event, Event::Kept(_)));
        assert!(held[0].weight() < 2_000, "{}", held[0].weight());
        assert_eq!((held[0].preview(), held[1].preview()), (preview_of(&event), preview_of(&small)));
        assert_eq!(held[0].event_bytes().unwrap_err(), "event 0 is no longer on the stream");
    }

    #[test]
    fn a_hop_keeps_the_first_of_very_many_subjects() {
        let emits: Vec<String> = (0..100_000).map(|i| format!("vx.out.{i}")).collect();
        let kept = first_of(emits.clone(), 10_000);
        assert!(kept.len() < 400 && kept[0] == "vx.out.0", "{}", kept.len());
        assert_eq!(kept.last().unwrap(), &format!("… {} more", 100_000 - (kept.len() - 1)));
        assert_eq!(first_of(emits[..3].to_vec(), 10_000), emits[..3]);
        assert_eq!(cut_to("ééé".into(), 3), "é…");
    }

    #[test]
    #[ignore = "needs nats-server on PATH"]
    fn an_event_left_to_the_stream_is_read_there_while_it_is_there() {
        let server = crate::flows::hold::tests::Server::start();
        let at = server.js.message_stored("T", 1).unwrap();
        let delivery = |stored| Some(bus::Delivery { delivered: 1, number: 1, stream_seq: 1, replay_of: None, stored, replay_stored: None, more: 0 });
        let mut hop = Arc::into_inner(entry(0, Event::OnStream, Vec::new())).unwrap();
        hop.delivery = delivery(at);
        assert_eq!(hop.read_on(&server.js, "T").unwrap(), b"{}");
        // stored at another time: a stream made again gave the sequence away
        hop.delivery = delivery(at.map(|at| at - 1));
        assert_eq!(hop.read_on(&server.js, "T").unwrap_err(), "event 1 is no longer on the stream");
        hop.delivery = delivery(at);
        hop.subject = "vx.other".into();
        assert!(hop.read_on(&server.js, "T").is_err());
    }
}
