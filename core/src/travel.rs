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
    // Shadow-replay fuel (ADR-0018): prefer REAL persisted traffic read from
    // JetStream (read-only, the bus untouched) so replay reflects history that
    // survived restarts and reaches past the 50-entry ring. Fall back to the
    // in-memory trace ring when there is no bus source (api/tool flow), the
    // stream is empty, or NATS is unreachable — always with a `source` tag so the
    // operator knows what the diff was computed against. A read that fails is
    // an error: the ring holds fewer events than were asked for.
    let stream = vejas_connector::names::here().stream.clone();
    let on_the_bus = before.source.as_deref().and_then(|subject| {
        let js = bus::connect(&vejas_connector::bus_url!()).ok()?.jetstream();
        Some((js, subject))
    });
    let hydrated = match on_the_bus {
        Some((js, subject)) => {
            let seqs = recent(&js, &stream, subject, n, |message| message.runs_in(&before))?;
            (!seqs.is_empty()).then_some((js, subject, seqs))
        }
        None => None,
    };
    let pkg = pkg_of_path(root, &path);
    let mut shadows = Shadows::new(&before, &after, root, &pkg);
    let replay_source = match hydrated {
        Some((js, subject, seqs)) => {
            connectors::read_each(&js, &stream, subject, &seqs, |seq, subject, data, envelope, received| {
                let message = Message::of(data);
                let envelope = envelope.to_value(&subject);
                shadows.compare(&message, Some(&envelope), received, seqs.len(), |_| {
                    (
                        json!({"ts": Value::Null, "subject": subject, "preview": preview_of(message.event())}),
                        json!({"seq": seq, "subject": subject}),
                    )
                })
            })?;
            "jetstream"
        }
        None => {
            let ring: Vec<Arc<Entry>> = ring().unit(&proc).rev().take(n.clamp(1, 50)).cloned().collect();
            for entry in &ring {
                // unparseable event of a bad-json trace: nothing to replay
                let data = match entry.event_bytes() {
                    Ok(Some(data)) => data,
                    Ok(None) => continue,
                    Err(why) => {
                        shadows.unread.push(why);
                        continue;
                    }
                };
                let message = Message::of(&data);
                // an event of the trace ring has no envelope
                let goes_on = shadows.compare(&message, None, entry.received(), ring.len(), |_| {
                    (
                        json!({"ts": entry.ts, "subject": entry.subject, "preview": entry.preview()}),
                        json!({"ts": entry.ts, "subject": entry.subject}),
                    )
                })?;
                if !goes_on {
                    break;
                }
            }
            "trace-ring"
        }
    };
    Ok(shadows.answer(json!({
        "file": file, "name": name, "key": key, "value": value, "source": replay_source,
    })))
}

/// The sequences of the last `n` messages of `subject` that `runs` takes, in
/// the order of the stream. Each is read and let go.
fn recent(
    js: &bus::JetStream,
    stream: &str,
    subject: &str,
    n: usize,
    runs: impl Fn(&Message) -> bool,
) -> Result<Vec<u64>, String> {
    let held = connectors::hydrate_recent_with(js, stream, subject, n, |data, _| runs(&Message::of(data)).then_some(()))?;
    Ok(held.into_iter().map(|(seq, _, ())| seq).collect())
}

/// Two versions of a flow run on events one by one: each event is read, run
/// by both, compared and let go. What the runs gave is kept while the call
/// has room to show it; past that only the counts go on.
pub(crate) struct Shadows<'a> {
    before: &'a vjs::Program,
    after: &'a vjs::Program,
    root: &'a Path,
    pkg: &'a str,
    scrub: record::Shown,
    reads: Vec<String>,
    call: budget::Call,
    /// The bytes of results the answer still has room for.
    pub(crate) left: usize,
    results: Vec<ShownResult>,
    /// A result did not fit: none is kept from then on.
    full: bool,
    compared: usize,
    changed: usize,
    /// The changes whose result the answer holds.
    shown: usize,
    not_recorded: usize,
    /// Why events could not be read.
    unread: Vec<String>,
    stopped: Option<String>,
}

impl<'a> Shadows<'a> {
    pub(crate) fn new(before: &'a vjs::Program, after: &'a vjs::Program, root: &'a Path, pkg: &'a str) -> Self {
        Shadows {
            before,
            after,
            root,
            pkg,
            scrub: record::shown(),
            reads: [vjs::event_reads(before), vjs::event_reads(after)].concat(),
            call: budget::Call::default(),
            left: budget::SHOWN,
            results: Vec::new(),
            full: false,
            compared: 0,
            changed: 0,
            shown: 0,
            not_recorded: 0,
            unread: Vec::new(),
            stopped: None,
        }
    }

    /// Both versions on one of `total` events, unless the call has spent its
    /// budget: then false, and no other is to be given. `said` names the
    /// event, from what the runs read of it, in the result and in its brief.
    pub(crate) fn compare(
        &mut self,
        message: &Message,
        envelope: Option<&Value>,
        received: Option<i64>,
        total: usize,
        said: impl FnOnce(&Value) -> (Value, Value),
    ) -> Result<bool, String> {
        if let Some(why) = self.call.over() {
            self.stopped = Some(format!("{why}: {} of {total} events were compared", self.compared));
            return Ok(false);
        }
        let (event, mut hidden) = shadow_input(message.event(), &self.scrub, &self.reads);
        // the key, headers and time it came with, masked as the event is
        // (ADR-0042, point 5)
        let envelope = envelope.map(|e| shadow_envelope(e, &self.scrub, &mut hidden));
        let began = Instant::now();
        let b = unrefused(message.shadow(self.before, &event, self.root, self.pkg, envelope.as_ref(), received, &mut self.call))?;
        let a = unrefused(message.shadow(self.after, &event, self.root, self.pkg, envelope.as_ref(), received, &mut self.call))?;
        self.call.ran(began.elapsed());
        self.compared += 1;
        let changed = compared(&b, &a);
        match changed {
            Some(true) => self.changed += 1,
            None => self.not_recorded += 1,
            Some(false) => {}
        }
        let changed = changed == Some(true);
        // the events that changed nothing take half the room at most: it is
        // the differences that are read
        if !self.full && (changed || self.left > budget::SHOWN / 2) {
            let (head, mut brief) = said(&event);
            brief["changed"] = Value::Bool(changed);
            let result = run_result(head, b, a, changed, hidden);
            match kept_whole(result, &mut self.left, brief, &self.scrub) {
                Some(result) => {
                    self.results.push(result);
                    self.shown += usize::from(changed);
                }
                None => self.full = true,
            }
        }
        Ok(true)
    }

    /// The call's answer: `out`, the counts, and the results kept.
    pub(crate) fn answer(self, mut out: Value) -> String {
        out["events"] = json!(self.compared);
        out["changed"] = json!(self.changed);
        out["not_recorded"] = json!(self.not_recorded);
        if self.shown < self.changed {
            out["differences_shown"] = json!(self.shown);
            out["differences"] = json!(self.changed);
        }
        if !self.unread.is_empty() {
            out["unread"] = json!(self.unread);
        }
        if let Some(stopped) = self.stopped {
            out["stopped"] = json!(stopped);
        }
        answer_with(out, self.results)
    }
}

/// A result of a shown run, masked and written, when the call has room for
/// its text. It is measured before it is written, then written once
/// (`ShownResult::of`): what counts against the bound is its text.
fn kept_whole(result: Value, left: &mut usize, brief: Value, scrub: &record::Shown) -> Option<ShownResult> {
    budget::json_len(&result, *left)?;
    let shown = ShownResult::of(result, scrub, brief);
    *left = left.checked_sub(shown.len())?;
    Some(shown)
}

/// A result of a shown run as a canary keeps it: whole while it is within
/// `left`, else what `brief` gives, with why.
pub(crate) fn shown_within(result: Value, left: &mut usize, brief: impl FnOnce() -> Value) -> ShownResult {
    let scrub = record::shown();
    let brief = brief();
    kept_whole(result, left, brief.clone(), &scrub).unwrap_or_else(|| ShownResult::briefly(brief, cut_note(), &scrub))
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
    let url = vejas_connector::bus_url!();
    let stream = vejas_connector::names::here().stream.clone();
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let current = effective.prog.clone()?;
    let candidate = vjs::parse(candidate_src)?;
    let source_subj = current
        .source
        .clone()
        .ok_or("flow has no bus source to replay")?;
    // a message that is not JSON, when either version runs it (ADR-0039)
    let seqs = recent(&js, &stream, &source_subj, n, |message| message.runs_in(&current) || message.runs_in(&candidate))?;
    let mut shadows = Shadows::new(&current, &candidate, root, &pkg);
    connectors::read_each(&js, &stream, &source_subj, &seqs, |seq, subject, data, envelope, received| {
        let message = Message::of(data);
        let envelope = envelope.to_value(&subject);
        shadows.compare(&message, Some(&envelope), received, seqs.len(), |event| {
            (json!({"seq": seq, "subject": subject, "preview": preview_of(event)}), json!({"seq": seq, "subject": subject}))
        })
    })?;
    Ok(shadows.answer(json!({
        "file": file, "flow": unit, "candidate_hash": versions::hash_content(candidate_src),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEFORE: &str = "source \"vx.in\"\nif event.n > 0:\n  emit \"vx.out\", {n: event.n}\nend\n";
    const AFTER: &str = "source \"vx.in\"\nif event.n > 0:\n  emit \"vx.out\", {n: event.n + 1}\nend\n";

    /// Events `ns` compared, with room for `room` bytes of results.
    fn answer(ns: impl Iterator<Item = i64>, room: usize, ran: Duration) -> Value {
        let (before, after) = (vjs::parse(BEFORE).unwrap(), vjs::parse(AFTER).unwrap());
        let root = env::temp_dir();
        let mut shadows = Shadows::new(&before, &after, &root, "default");
        shadows.left = room;
        shadows.call.ran(ran);
        let ns: Vec<i64> = ns.collect();
        for &n in &ns {
            let message = Message::of(json!({"n": n}).to_string().as_bytes());
            if !shadows.compare(&message, None, None, ns.len(), |_| (json!({"seq": n}), json!({"seq": n}))).unwrap() {
                break;
            }
        }
        serde_json::from_str(&shadows.answer(json!({}))).unwrap()
    }

    #[test]
    fn past_its_room_a_call_keeps_no_result_and_goes_on_counting() {
        let all = answer(1..=40, budget::SHOWN, Duration::ZERO);
        assert_eq!((all["events"].clone(), all["changed"].clone()), (json!(40), json!(40)));
        assert_eq!(all["results"].as_array().unwrap().len(), 40);
        assert!(all.get("differences").is_none(), "{all}");
        let some = answer(1..=40, 600, Duration::ZERO);
        let shown = some["results"].as_array().unwrap().len();
        assert!(shown > 0 && shown < 40, "{some}");
        assert_eq!((some["events"].clone(), some["differences"].clone()), (json!(40), json!(40)));
        assert_eq!(some["differences_shown"], json!(shown));
    }

    #[test]
    fn past_its_time_a_call_says_how_many_events_were_compared() {
        let late = answer(1..=3, budget::SHOWN, budget::CALL_TIME);
        assert_eq!(late["events"], json!(0));
        let why = late["stopped"].as_str().unwrap();
        assert!(why.contains("30 s") && why.ends_with("0 of 3 events were compared"), "{why}");
    }
}
