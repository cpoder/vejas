//! Replay of a literal and time travel.

use super::*;

/// What a shown run that just ended on this thread gave, unless the runs had
/// no room for it: a run refused so says nothing of the flow, and the call
/// that made it ends with that error.
pub(crate) fn unrefused(ran: Value) -> Result<Value, String> {
    match budget::crowded() {
        true => Err(ran["error"].as_str().unwrap_or_default().to_string()),
        false => Ok(ran),
    }
}

/// The supervised process name of a flow file (how the trace ring is keyed).
pub(crate) fn flow_proc_name(root: &Path, path: &Path) -> String {
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let pkg = pkg_of_path(root, path);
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
pub(crate) fn replay_literal(
    root: &Path,
    file: &str,
    name: &str,
    key: Option<&str>,
    value: &Value,
    n: usize,
) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let effective = versions::running(root, &path)?;
    let patched = vjs::set_literal(&effective.src, name, key, value)?;
    code_within("the patched flow", &patched)?;
    let before = effective.prog.clone()?;
    let after = vjs::parse(&patched)?;
    let proc = flow_proc_name(root, &path);
    // Shadow-replay fuel (ADR-0018): prefer REAL persisted traffic hydrated from
    // JetStream (read-only, the bus untouched) so replay reflects history that
    // survived restarts and reaches past the 50-entry ring. Fall back to the
    // in-memory trace ring when there is no bus source (api/tool flow), the
    // stream is empty, or NATS is unreachable — always with a `source` tag so the
    // operator knows what the diff was computed against.
    let (events, replay_source): (Vec<Value>, &str) = {
        let hydrated = before.source.as_deref().and_then(|subject| {
            let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
            let stream = vejas_connector::names::here().stream.clone();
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
    let pkg = pkg_of_path(root, &path);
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
        let b = unrefused(shadow_emits(&before, &ev, root, &pkg, envelope.as_ref(), &mut call))?;
        let a = unrefused(shadow_emits(&after, &ev, root, &pkg, envelope.as_ref(), &mut call))?;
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
pub(crate) fn not_run(why: &str, left: usize) -> String {
    format!("{why}: the {left} events after them were not run")
}

/// A result of a shown run as a call shows it: whole while the call has
/// shown less than `budget::SHOWN`, else what `brief` gives, with why. It is
/// measured before it is written, then written once, masked
/// (`ShownResult::of`): what counts against the bound is its text.
pub(crate) fn shown_within(result: Value, left: &mut usize, brief: impl FnOnce() -> Value) -> ShownResult {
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
pub(crate) fn cut_note() -> (&'static str, String) {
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
pub(crate) fn time_travel(root: &Path, file: &str, candidate_src: &str, n: usize) -> Result<String, String> {
    code_within("the candidate", candidate_src)?;
    let (path, _) = flow_source(root, file, "time travel")?;
    // diff against the CURRENT EFFECTIVE version (the one that runs)
    let effective = versions::running(root, &path)?;
    let unit = flow_proc_name(root, &path);
    let pkg = pkg_of_path(root, &path);
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = vejas_connector::names::here().stream.clone();
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let current = effective.prog.clone()?;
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
        let b = unrefused(message.shadow(&current, &event, root, &pkg, Some(&envelope), &mut call))?;
        let a = unrefused(message.shadow(&candidate, &event, root, &pkg, Some(&envelope), &mut call))?;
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
