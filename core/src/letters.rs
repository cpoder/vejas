//! The dead letters' doors.

use super::*;
use vejas_connector::names::{self, Record};

// ───────────────────────── dead-letter queue (ADR-0015) ─────────────────────────
/// Is there a dead-letter stream yet? Asked without making one.
pub(crate) fn dlq_exists() -> bool {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    bus::connect(&url)
        .map(|nc| nc.jetstream())
        .and_then(|js| js.stream_state_if_any(names::stream_of(&js, Record::Letters)?))
        .is_ok_and(|state| state.is_some())
}

/// A connection, and the name of the stream the letters are in.
pub(crate) fn dlq_js() -> Result<(bus::JetStream, &'static str), String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let js = bus::connect(&url)?.jetstream();
    let stream = connectors::ensure_dlq_stream(&js)?;
    Ok((js, stream))
}

/// A message of the letters' stream is a letter of this deployment's: a
/// stream may hold those of another root beside them.
fn ours(m: &bus::StoredMessage) -> bool {
    names::here().filters(Record::Letters).iter().any(|filter| connectors::subject_matches(filter, &m.subject))
}

/// This deployment's letter at `seq`.
fn letter_at(js: &bus::JetStream, stream: &str, seq: u64) -> Result<bus::StoredMessage, String> {
    let m = js.get_message(stream, seq)?;
    match ours(&m) {
        true => Ok(m),
        false => Err(format!("no letter at seq {seq}")),
    }
}

/// The trace record's stream, read on the runtime's shared connection: an
/// operator's or an agent's question, a few requests. Writing it has a
/// connection of its own (record.rs).
pub(crate) fn record_js() -> Result<bus::JetStream, String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    Ok(bus::connect(&url)?.jetstream())
}

/// What the record says when it has nothing to say.
pub(crate) fn record_absent(e: &str) -> bool {
    e.contains("stream not found")
}

/// List dead letters, newest first (each carries its stream `seq` for replay/purge).
pub(crate) fn dlq_list(limit: usize) -> Result<Vec<Value>, String> {
    let (js, stream) = dlq_js()?;
    let state = js.stream_state(stream)?;
    let (first, last) = (state.first_seq, state.last_seq);
    let mut out = Vec::new();
    if last == 0 || state.messages == 0 {
        return Ok(out);
    }
    let mut seq = last;
    loop {
        if let Ok(m) = letter_at(&js, stream, seq) {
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

/// What a request on the letters names, by the route or by the tool: one
/// letter, one unit's, or all of them.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Asked {
    One(u64),
    Unit(String),
    All,
}

/// The three forms of a request on the letters, as a refusal says them.
const FORMS: &str = r#"name the letters with exactly one of {"seq": 5}, {"unit": "flow:orders"} or {"all": true}"#;

impl Asked {
    /// The request's object, read strictly: nothing but `{"all": true}` is
    /// read as every letter.
    pub(crate) fn read(request: &Value) -> Result<Asked, String> {
        let refused = |why: String| format!("{why}: {FORMS}");
        let Some(fields) = request.as_object() else {
            return Err(refused("the request is not an object".into()));
        };
        if let Some(other) = fields.keys().find(|name| !["seq", "unit", "all"].contains(&name.as_str())) {
            let other = vejas_connector::envelope::quoted(other, vejas_connector::envelope::SHOWN_MAX);
            return Err(refused(format!("{other} is no field of this request")));
        }
        let mut fields = fields.iter();
        let (Some((name, value)), None) = (fields.next(), fields.next()) else {
            return Err(refused("`seq`, `unit` and `all`: one of them, and one only".into()));
        };
        match name.as_str() {
            // a whole number as a manifest's numbers are read, `5.0` too
            "seq" => vejas_connector::number(value)
                .or_else(|| value.as_f64().filter(|n| n.fract() == 0.0 && *n < 9e15).map(|n| n as u64))
                .filter(|seq| *seq >= 1)
                .map(Asked::One)
                .ok_or_else(|| refused("`seq` is a whole number from 1".into())),
            "unit" => value
                .as_str()
                .filter(|unit| !unit.is_empty())
                .map(|unit| Asked::Unit(unit.to_string()))
                .ok_or_else(|| refused("`unit` is a unit's name".into())),
            _ => (value == &Value::Bool(true)).then_some(Asked::All).ok_or_else(|| refused("`all` is true".into())),
        }
    }

    fn seq(&self) -> Option<u64> {
        match self {
            Asked::One(seq) => Some(*seq),
            _ => None,
        }
    }

    fn unit(&self) -> Option<&str> {
        match self {
            Asked::Unit(unit) => Some(unit),
            _ => None,
        }
    }
}

/// Record a replay or a purge: one summary per call, best-effort like the
/// live-promote path. A purge in particular leaves no other trace.
pub(crate) fn dlq_audit(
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
pub(crate) fn in_bus_order(mut letters: Vec<Value>) -> Vec<Value> {
    letters.reverse();
    letters.sort_by_key(|l| l["original_seq"].as_u64().unwrap_or(u64::MAX));
    letters
}

/// Replay dead letters: re-publish each to its ORIGINAL subject (where the
/// corrected flow reprocesses it), then remove it from the DLQ. Publish-before-
/// delete, so a failed re-inject keeps the dead letter. By `seq`, by `unit`, or
/// all ([`Asked`]), in the order their events came ([`in_bus_order`]). A
/// replay goes to the unit whose letter it is, and to no
/// other consumer of the subject (ADR-0015 Amendment C): a letter whose unit
/// is no longer declared stays, as nothing would take its replay.
pub(crate) fn dlq_replay(root: &Path, registry: &Registry, asked: &Asked, actor: &str) -> Result<Value, String> {
    let (seq, unit) = (asked.seq(), asked.unit());
    let (js, letters) = dlq_js()?;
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
        let m = letter_at(&js, letters, s)?;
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
    let stream = names::here().stream.as_str();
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
                Some(reading) => js.consumer_filters(stream, &reading),
                None => match (consumer == durable).then(|| js.consumer_filters(stream, &durable)) {
                    Some(Ok(filters)) => Ok(filters),
                    _ => last_made
                        .entry(of_unit.clone())
                        .or_insert_with(|| {
                            let now = js.consumers(stream).map(|all| unit_consumers(&all, &of_unit, &durable))?;
                            match now.first() {
                                Some(last) => js.consumer_filters(stream, &last.name),
                                None => js.consumer_filters(stream, &consumer),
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
                let _ = js.delete_message(letters, s);
                n += 1;
            }
            Err(e) => errs.push(format!("seq {s}: {e}")),
        }
    }
    dlq_audit(&js, "dlq-replay", actor, seq, unit, n);
    Ok(json!({"replayed": n, "errors": errs}))
}

/// Discard dead letters without replaying — by `seq`, by `unit`, or all.
pub(crate) fn dlq_purge(asked: &Asked, actor: &str) -> Result<Value, String> {
    let (js, stream) = dlq_js()?;
    let (seq, unit) = (asked.seq(), asked.unit());
    if *asked == Asked::All {
        let mut purged = 0;
        for filter in names::here().filters(Record::Letters) {
            purged += js.purge_subjects(stream, &filter)?;
        }
        dlq_audit(&js, "dlq-purge", actor, None, None, purged);
        return Ok(json!({"purged": purged}));
    }
    let mut n = 0u64;
    if let Some(s) = seq {
        letter_at(&js, stream, s)?;
        js.delete_message(stream, s)?;
        n = 1;
    } else if let Some(u) = unit {
        for env in dlq_list(100_000)? {
            if env["unit"].as_str() == Some(u) {
                if let Some(s) = env["seq"].as_u64() {
                    if js.delete_message(stream, s).is_ok() {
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
pub(crate) fn golden_from_event(root: &Path, flow_unit: &str, seq: u64) -> Result<Value, String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_on_letters_names_which_ones() {
        let read = |text: &str| Asked::read(&serde_json::from_str(text).unwrap());
        for (request, named) in [
            (r#"{"seq": 5}"#, Asked::One(5)),
            (r#"{"seq": 5.0}"#, Asked::One(5)),
            (r#"{"seq": "5"}"#, Asked::One(5)),
            (r#"{"unit": "flow:orders"}"#, Asked::Unit("flow:orders".into())),
            (r#"{"all": true}"#, Asked::All),
        ] {
            assert_eq!(read(request), Ok(named), "{request}");
        }
        for (request, said) in [
            ("null", "not an object"),
            ("[]", "not an object"),
            (r#""all""#, "not an object"),
            ("{}", "one of them"),
            (r#"{"seq": 5, "unit": "flow:orders"}"#, "one of them"),
            (r#"{"seq": 5, "all": true}"#, "one of them"),
            (r#"{"flow": "flow:orders"}"#, "\"flow\" is no field"),
            (r#"{"sequence": 5}"#, "\"sequence\" is no field"),
            (r#"{"seq": 5, "flow": "flow:orders"}"#, "\"flow\" is no field"),
            (r#"{"seq": 0}"#, "`seq`"),
            (r#"{"seq": -1}"#, "`seq`"),
            (r#"{"seq": 5.5}"#, "`seq`"),
            (r#"{"seq": "five"}"#, "`seq`"),
            (r#"{"seq": null}"#, "`seq`"),
            (r#"{"unit": ""}"#, "`unit`"),
            (r#"{"unit": 5}"#, "`unit`"),
            (r#"{"all": false}"#, "`all`"),
            (r#"{"all": "true"}"#, "`all`"),
        ] {
            let why = read(request).expect_err(request);
            assert!(why.contains(said) && why.contains(r#"{"all": true}"#), "{request}: {why}");
        }
    }
}
