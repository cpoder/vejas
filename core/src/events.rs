//! The ring of recent events and how a value is shown.

use super::*;

// ───────────────────────── event trace ─────────────────────────
//
// The last events each flow processed, in memory (ring of 50 per flow) — the
// minimal honest answer to "what just went through, and did it work?". Served
// by GET /events, the vejas_events MCP tool, and the panel's live strip.

pub(crate) static TRACES: OnceLock<Mutex<HashMap<String, VecDeque<Value>>>> = OnceLock::new();
pub(crate) static TRACE_SEQ: AtomicU64 = AtomicU64::new(0);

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
    health::event(unit, ok, error.as_deref());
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
pub(crate) fn shadow_envelope(envelope: &Value, scrub: &record::Shown, hidden: &mut Vec<String>) -> Value {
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

/// A trace entry's preview: the stored one, or derived from the stored event
/// when the hot loop skipped serialising it.
pub(crate) fn trace_preview(entry: &Value) -> String {
    match entry.get("preview").and_then(Value::as_str) {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => entry.get("event").map(preview_of).unwrap_or_default(),
    }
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
