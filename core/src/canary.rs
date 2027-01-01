//! Canaries: a candidate run beside the unit it would replace.

use super::*;

// ───────────────────────── canary (ADR-0021, inc 3) ─────────────────────────
//
// A canary is time-travel on the TAIL of the live stream: a shadow consumer
// follows the live source subject (deliver-new, never acked), runs each new event
// through both the current and the candidate version in the shadow engine, and
// accumulates the diff. Zero real side effects — the same shadow invariant as
// time-travel. Recordings are an in-memory bounded ring for v1.

pub(crate) struct Canary {
    /// Which start of a canary on the flow this is: its thread keeps its
    /// results only while it is the flow's.
    pub(crate) id: u64,
    pub(crate) candidate_hash: String,
    pub(crate) started_at: u64,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) total: Arc<AtomicU64>,
    pub(crate) changed: Arc<AtomicU64>,
    /// Events left out: a run made a call whose answer is not recorded, or the
    /// shared bound refused it.
    pub(crate) not_recorded: Arc<AtomicU64>,
    /// The results it keeps, oldest first.
    pub(crate) results: VecDeque<Kept>,
    /// Its results let go so that the canaries keep `budget::SHOWN` bytes
    /// of results at most between them.
    pub(crate) dropped: u64,
    // set when the canary auto-stops (the live version changed under it, so the
    // accumulated diff would compare against a stale baseline) — never a silently
    // wrong diff.
    pub(crate) stop_reason: Arc<Mutex<Option<String>>>,
}

/// A result a canary keeps, the bytes of its text that `Canaries::kept`
/// counts, and its place among the results of all canaries.
pub(crate) struct Kept {
    pub(crate) result: ShownResult,
    pub(crate) bytes: usize,
    seq: u64,
}

/// The canaries, one by flow, a stopped one kept for its last read until a
/// canary starts again on the flow, and the results they keep between them.
#[derive(Default)]
pub(crate) struct Canaries {
    pub(crate) by_flow: HashMap<String, Canary>,
    /// The bytes of text of all the results the canaries keep.
    pub(crate) kept: usize,
    /// The place of the next result kept.
    seq: u64,
    /// The canaries started.
    started: u64,
    /// The canaries whose thread runs: a stopped one's until its current
    /// run ends.
    pub(crate) live: usize,
}

impl Canaries {
    /// Take a place for a canary's thread, of `most` that run at once:
    /// false when every place is taken.
    pub(crate) fn place(&mut self, most: usize) -> bool {
        if self.live >= most {
            return false;
        }
        self.live += 1;
        true
    }

    /// Give back the place of a canary's thread that ended.
    pub(crate) fn leave(&mut self) {
        self.live = self.live.saturating_sub(1);
    }

    /// Put `canary` in its flow's place: the results of the one before it
    /// go with it.
    pub(crate) fn start(&mut self, flow: String, canary: Canary) {
        if let Some(old) = self.by_flow.insert(flow, canary) {
            self.kept -= old.results.iter().map(|r| r.bytes).sum::<usize>();
        }
    }

    /// Keep `result` last among the results of the canary `id` on `flow`,
    /// while it is the flow's. Its ring keeps `rows` results at most, and
    /// all rings `bytes` of JSON at most between them: when room is needed,
    /// a stopped canary's results go first, oldest first, then a running
    /// one's, oldest first, and each canary counts its results let go.
    pub(crate) fn keep(&mut self, flow: &str, id: u64, result: ShownResult, rows: usize, bytes: usize) {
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

    /// The canary on `unit` as its status shows it, and a hundred of its
    /// results at most by their places, shared: what a status read takes under the
    /// lock (`canary_status`). None when no canary ran on it.
    pub(crate) fn status(&self, unit: &str) -> Option<(Value, Vec<(u64, ShownResult)>)> {
        let c = self.by_flow.get(unit)?;
        // those that changed first, the newest first in each
        let mut listed: Vec<&Kept> = c.results.iter().rev().collect();
        listed.sort_by_key(|kept| kept.result.brief["changed"] != true);
        listed.truncate(100);
        let head = json!({
            "results_kept": c.results.len(),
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
        Some((head, listed.into_iter().map(|kept| (kept.seq, kept.result.clone())).collect()))
    }

    /// The results of the canary on `unit` masked again (`ShownResult::
    /// again`), each put back in the place it had, while it holds the text
    /// it was masked from, and counted at its new size: a value of a few
    /// bytes masked can make a result longer, and the results kept stay
    /// within `bytes` all the same.
    pub(crate) fn put_back(&mut self, unit: &str, again: Vec<(u64, Arc<str>, ShownResult)>, bytes: usize) {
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
    pub(crate) fn first_to_go(&self) -> Option<String> {
        self.by_flow
            .iter()
            .filter_map(|(flow, c)| c.results.front().map(|r| (c.running.load(Ordering::SeqCst), r.seq, flow)))
            .min()
            .map(|(_, _, flow)| flow.clone())
    }
}

pub(crate) static CANARIES: OnceLock<Mutex<Canaries>> = OnceLock::new();
pub(crate) fn canaries() -> &'static Mutex<Canaries> {
    CANARIES.get_or_init(|| Mutex::new(Canaries::default()))
}

/// The canaries that run at once when `VEJAS_CANARIES` is not set. Each
/// runs its candidate on each message of its flow, in a thread of its own,
/// and a run may hold `budget::MEMORY`.
pub(crate) const CANARIES_DEFAULT: usize = 2;

/// The canaries that may run at once, whatever the setting.
pub(crate) const CANARIES_MAX: usize = 64;

/// `VEJAS_CANARIES`, as the runtime reads it: a whole number from 1 to 64,
/// or no value for the default. Any other value stops the start, named.
pub(crate) fn canaries_at_once(value: Option<&str>) -> Result<usize, String> {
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
pub(crate) fn canaries_at_once_set() -> Result<usize, String> {
    match env::var("VEJAS_CANARIES") {
        Ok(v) => canaries_at_once(Some(&v)),
        Err(env::VarError::NotPresent) => canaries_at_once(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err("VEJAS_CANARIES is not text: it takes a whole number. Refusing to start.".into())
        }
    }
}

/// What a start is answered when `most` canaries run already.
pub(crate) fn canaries_refusal(most: usize) -> String {
    let (canaries, run) = if most == 1 { ("canary runs", "it runs") } else { ("canaries run", "they run") };
    format!(
        "refused: at most {most} {canaries} at once (VEJAS_CANARIES), so that their runs at once \
         stay within the runtime's memory, and {run}: stop one first, nothing waits. A canary \
         stopped gives its place back once its current run ends"
    )
}

/// The place of a canary's thread among those that run at once, given back
/// when the thread ends, however it ends. Its flow names it in the log.
pub(crate) struct CanaryPlace(String);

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
pub(crate) const TRIM_PAST: usize = 16 << 20;

/// Give the system back the memory freed and kept by the allocator, and say
/// whether it gave some. glibc keeps what a thread frees in that thread's
/// arena, one arena for each thread that allocated at once: the runs of a
/// canary that ended would stay in its arena.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn give_back_freed_memory() -> bool {
    // SAFETY: malloc_trim takes no pointer: it walks the allocator's free
    // memory under the allocator's locks.
    unsafe { libc::malloc_trim(0) == 1 }
}

/// Another allocator gives back what it gives back by itself.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn give_back_freed_memory() -> bool {
    false
}

thread_local! {
    /// A call on this thread was refused for want of a place: the agent's
    /// trace says `slots` of it.
    pub(crate) static NO_PLACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A call on this thread was refused for want of a place.
pub(crate) fn note_no_place() {
    let _ = NO_PLACE.try_with(|no_place| no_place.set(true));
}

/// Whether a call on this thread was refused for want of a place since this
/// was last asked.
pub(crate) fn noted_no_place() -> bool {
    NO_PLACE.try_with(|no_place| no_place.replace(false)).unwrap_or(false)
}

/// Run one event through a parsed version in shadow, returning its emits (never
/// published — vjs::run only collects them).
/// What a shown run of `prog` gives for one event: its emits, or its error. A
/// run that made a call whose answer is not recorded names it as
/// `not_recorded`: what it gave says nothing of the flow's outputs.
pub(crate) fn shadow_emits(
    prog: &vjs::Program,
    ev: &Value,
    root: &Path,
    pkg: &str,
    envelope: Option<&Value>,
    received: Option<i64>,
    call: &mut budget::Call,
) -> Value {
    let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg.to_string());
    // when its message arrived, the same for each version that runs it
    engine.arrived(received);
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
pub(crate) fn envelope_given(prog: &vjs::Program, provided: Option<&Value>, from_caller: bool) -> serde_json::Map<String, Value> {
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
pub(crate) fn compared(before: &Value, after: &Value) -> Option<bool> {
    // a run that fails sends nothing: two that fail tell no change, whatever
    // their errors quote
    let failed = |run: &Value| run.get("error").is_some_and(|error| !error.is_null());
    match (before.get("not_recorded"), after.get("not_recorded")) {
        (None, None) => Some(before != after && !(failed(before) && failed(after))),
        (Some(b), Some(a)) if b == a => None,
        _ => Some(true),
    }
}

/// Start (or replace) a canary for a flow: shadow-follow the live source and diff
/// the candidate against the current effective version.
pub(crate) fn canary_start(root: &Path, file: &str, candidate_src: &str) -> Result<Value, String> {
    code_within("the candidate", candidate_src)?;
    let (path, rel) = flow_source(root, file, "the canary")?;
    let effective = versions::running(root, &path)?;
    let unit = flow_proc_name(root, &path);
    let pkg = pkg_of_path(root, &path);
    let url = vejas_connector::bus_url!();
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let current = effective.prog.clone()?;
    let candidate = vjs::parse(candidate_src)?;
    let reads = [vjs::event_reads(&current), vjs::event_reads(&candidate)].concat();
    let subject = current.source.clone().ok_or("flow has no bus source to shadow")?;
    let candidate_hash = versions::hash_content(candidate_src);
    // the effective version this canary diffs against — snapshotted so we can
    // detect a live promote / eviction under it.
    let current_hash = versions::hash_content(&effective.src);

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
    let (root, pkg, rel_t, flow) = (root.to_path_buf(), pkg, rel, unit.clone());
    let (ended, why) = (running.clone(), stop_reason.clone());
    let follow = move || {
        let stream = vejas_connector::names::here().stream.clone();
        // Only the live tail, and never acked: read-only.
        let cfg = bus::EphemeralConfig {
            filters: &[&subject],
            start: bus::Start::Tail,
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
            if let Ok(now) = versions::effective(&root, &rel_t) {
                if versions::hash_content(&now.source) != current_hash {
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
                // the replay of another unit's letter: the flow does not run it
                if m.replay_elsewhere(&flow) {
                    continue;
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
                let received = m.received();
                let b = message.shadow(&current, &event, &root, &pkg, Some(&envelope), received, &mut call);
                let mut refused = budget::crowded();
                let a = message.shadow(&candidate, &event, &root, &pkg, Some(&envelope), received, &mut call);
                refused |= budget::crowded();
                // a run the shared bound refused gave nothing to compare
                let ch = if refused { None } else { compared(&b, &a) };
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
pub(crate) fn refused_a_reader(running: &AtomicBool, stop_reason: &Mutex<Option<String>>, e: &str) {
    *stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!("the bus refused the canary its reader: {e}"));
    running.store(false, Ordering::SeqCst);
}

/// A canary whose reader's consumer is gone, deleted alone or with its
/// stream: it stops, and its status says why. Started again, it has a
/// reader of its own again.
pub(crate) fn lost_its_reader(running: &AtomicBool, stop_reason: &Mutex<Option<String>>, e: &str) {
    *stop_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!("the canary lost its reader: {e}"));
    running.store(false, Ordering::SeqCst);
}

/// The accumulated diff of a running (or last) canary for a flow, as JSON
/// text (`canary_status`).
pub(crate) fn canary_read(root: &Path, file: &str) -> Result<String, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(root, &path);
    Ok(canary_status(canaries(), &unit, &record::shown(), budget::SHOWN))
}

/// The canary on `unit` as its status shows it, a hundred results at most
/// written from their texts, as the masks stand: one kept before they
/// learned of a value handed out is masked again, outside the lock, one at
/// a time, and put back. The lock is held to take the results out, shared,
/// and to put them back: never while one is masked or the answer written,
/// so that a canary keeping its next result does not wait on a read.
pub(crate) fn canary_status(all: &Mutex<Canaries>, unit: &str, scrub: &record::Shown, bytes: usize) -> String {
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
pub(crate) fn canary_stop(root: &Path, file: &str) -> Result<Value, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let unit = flow_proc_name(root, &path);
    let all = canaries().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    match all.by_flow.get(&unit) {
        Some(c) => {
            c.running.store(false, Ordering::SeqCst);
            Ok(json!({"ok": true, "flow": unit, "stopped": true}))
        }
        None => Ok(json!({"ok": true, "flow": unit, "stopped": false})),
    }
}
