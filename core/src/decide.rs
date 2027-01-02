//! The life of a proposal, seen from the doors.

use super::*;

// ───────────────────────── proposal queue (ADR-0024) ─────────────────────────

/// The name the runtime gives the file a proposal names (ADR-0024): its path
/// from the root, `/` between its parts, without `./`, a doubled `/` or the
/// root in front. A proposal is kept under it, so that one file has one name
/// in the queue, on its card and in its confirmation.
pub(crate) fn proposal_name(root: &Path, file: &str) -> Option<String> {
    unit_rel(root, &guard_path(root, file)?)
}

/// The file itself, its links followed: the file a write lands in, which two
/// names of one file share. A path that does not exist yet is the path, its
/// `.` parts and doubled `/` left out.
pub(crate) fn real_file(path: &Path) -> PathBuf {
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
pub(crate) fn proposal_file(root: &Path, file: &str, clustered: bool) -> Result<(PathBuf, Option<String>), String> {
    if let Some(name) = proposal_name(root, file).filter(|name| name != file) {
        return Err(format!(
            "{file} names {name} another way: a proposal names a file by its path from the root, as \
             the runtime does (ADR-0024)"
        ));
    }
    if crate::files::environment_of(Path::new(file)).is_some() {
        return Err(format!("{file}: {}", crate::access::ENVIRONMENT_CHANGES));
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
pub(crate) fn proposal_refusal(root: &Path, kind: &str, payload: &Value, clustered: bool) -> Result<(), String> {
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
/// named; when the audit refuses that record, nothing is written. An
/// action's is stored once, for the first instance that expires it. Then a
/// compare-and-set on the revision read, and once the record is known to
/// have moved, the expiry audited (`proposal-expired`) and announced. The
/// record keeps `reason`, cut. A record decided since is not written, and
/// nothing more is audited: the caller reads what it became. A write whose
/// answer never came, the record read back as it was, may land still
/// (`Unmoved::Unknown`): the next listing or sweep reads it again.
pub(crate) fn expire_with(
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
    if let Err(e) = to_audit_of(js, read.kind(), &record) {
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
    audit_proposal(js, read.kind(), &record);
    emit_proposal_event("expired", &expired.record);
    Ok(expired.record)
}

/// Expire a proposal a decision refuses (`expire_with`), and answer the
/// decision `answer`. When a decision made elsewhere moved the proposal
/// first, nothing is expired, and the answer says what it became.
pub(crate) fn refused_expired(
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
    if !matches!(not, proposals::Unmoved::Unknown(_)) {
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
pub(crate) fn audit_proposal(js: &bus::JetStream, kind: &str, record: &Value) {
    if let Err(e) = to_audit_of(js, kind, record) {
        eprintln!(
            "[vejas] proposal {}: the audit refused its record {}: {e}",
            record["proposal"].as_str().unwrap_or("?"),
            record["kind"].as_str().unwrap_or("?")
        );
    }
}

/// The record of a decision on a proposal of `kind`, to the audit: an action's
/// is stored once, whatever sends it again.
fn to_audit_of(js: &bus::JetStream, kind: &str, record: &Value) -> Result<(), String> {
    match kind {
        "action" => action::queue::to_audit(js, record),
        _ => connectors::to_audit(js, "proposals", record),
    }
}

/// Why a pending proposal made before proposals carried their change expires:
/// no one was shown what approving it writes (ADR-0024).
pub(crate) const UNSHOWN: &str = "the proposal was made before proposals carried the change they make, so no \
    one was shown what approving it writes: it has to be proposed again";

/// Why a pending proposal expires when the source it was made against moved.
pub(crate) const BASELINE_MOVED: &str = "the source the proposal was made against moved since, a deploy or \
    another promote: it has to be proposed again, against the source as it is";

/// Why a record of a kind this release does not know expires (ADR-0045 point
/// 8): a later release made it, and this one has none of its checks.
pub(crate) fn unknown_kind(kind: &str) -> String {
    format!(
        "the kind {kind:?} is not one this release knows ({}): a record of a later release expires \
         here, so a cluster takes a new kind once every instance runs a release that knows it \
         (ADR-0045)",
        proposals::KINDS.join(", ")
    )
}

/// Why a pending proposal that waited past its wait expires.
pub(crate) fn waited(bounds: &proposals::Bounds) -> String {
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
pub(crate) struct Target {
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
    pub(crate) baseline: String,
}

/// Read a proposal's file once: what approving replaces, and the baseline.
pub(crate) fn proposal_target(js: &bus::JetStream, root: &Path, file: &str, clustered: bool) -> Result<Target, String> {
    let (path, rel) = proposal_file(root, file, clustered)?;
    let file_src = fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let (before, outcome, version_at) = match &rel {
        Some(rel) => versions::read_or(
            versions::open_store(js).and_then(|store| versions::resolve_source_at(&store, rel, &file_src)),
            || (file_src.clone(), versions::Outcome::Baseline, None),
        )?,
        None => (file_src.clone(), versions::Outcome::Baseline, None),
    };
    let baseline = versions::hash_content(&before);
    let runs_version = matches!(outcome, versions::Outcome::Overlay);
    Ok(Target { path, rel, file_src, before, runs_version, version_at, baseline })
}

/// Refuse `code` past `CODE_MAX`, before anything reads it: a flow is far
/// smaller, and what reads code takes time and memory with its size.
pub(crate) fn code_within(what: &str, code: &str) -> Result<(), String> {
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
pub(crate) fn proposed_source(kind: &str, payload: &Value, before: &str) -> Result<String, String> {
    match kind {
        "version" => {
            let candidate = payload["candidate"].as_str().ok_or("payload.candidate required")?;
            vjs::parse(candidate).map_err(|e| format!("the candidate does not parse: {e}"))?;
            Ok(candidate.to_string())
        }
        "set_literal" => {
            let edit = edit_of(payload, SET_FIELDS)?;
            Ok(vjs::set_literal(before, edit.name, edit.key, edit.value)?)
        }
        other => Err(format!("unknown proposal kind {other:?}")),
    }
}

/// Why the file a proposal's change makes would not load (`checked`): asked
/// at the proposal, and again at the approval, before the write.
pub(crate) fn change_checked(root: &Path, path: &Path, kind: &str, payload: &Value, before: &str, after: &str) -> Result<(), String> {
    match (kind, payload["name"].as_str()) {
        ("set_literal", Some(name)) => checked_edit(root, path, before, after, name),
        _ => checked(root, path, after).map(drop),
    }
}

/// What an approval answers, and a listing shows, of a proposal whose file is
/// not the one here while the instances of a cluster may differ.
pub(crate) const ELSEWHERE: &str = "the file here is not the one this change was made on";

/// Whether the proposal was made on another file than the one here, while the
/// instances of a cluster may differ, as during a deploy: this one then neither
/// expires nor applies it. A record that does not name its file is taken as
/// made on another one when its source `moved`.
fn made_elsewhere(root: &Path, record: &Value, clustered: bool, moved: bool) -> bool {
    if !clustered {
        return false;
    }
    let Some(made_on) = record["file_hash"].as_str() else { return moved };
    let here = record["payload"]["file"].as_str().and_then(|file| guard_path(root, file));
    here.and_then(|path| fs::read_to_string(path).ok()).is_none_or(|src| file_hash(&src) != made_on)
}

/// An approval of a change that would not load: the proposal stays pending,
/// with the reason beside it, for another try.
fn left_open(store: &bus::Kv, read: &proposals::Stored, why: &str) -> Refused {
    let mut fields = serde_json::Map::new();
    fields.insert("reason".into(), proposals::note(why));
    // its wait is counted from its submission still, whatever writes it since
    fields.insert("submitted_at".into(), json!(read.created_at()));
    if let Err(e) = proposals::transition_as(store, read, "pending", fields, &proposals::write_id()) {
        eprintln!("[vejas] proposal {}: why it was not applied is not kept beside it: {e}", read.id());
    }
    Refused(422, format!("{why}\nnothing was written, and the proposal stays pending"))
}

/// Announce a proposal's transition on the bus, so that a notification flow
/// routes it (ADR-0024): the id, the kind, the file, the status and the
/// times, never the payload, the evidence or the change (ADR-0045 point 8).
/// It waits for no answer: the queue and the audit say the same to who did
/// not hear it.
pub(crate) fn emit_proposal_event(transition: &str, proposal: &Value) {
    if let Ok(nc) = bus::connect(&vejas_connector::bus_url!()) {
        announce_on(&nc, transition, proposal);
    }
}

/// `emit_proposal_event` on the connection `nc`. A stream that takes the
/// subject stores it.
pub(crate) fn announce_on(nc: &bus::Bus, transition: &str, proposal: &Value) {
    let subject = format!("{}.proposals.events", vejas_connector::names::here().root);
    let ev = proposals::event(transition, now_secs(), proposal);
    let _ = nc.publish(&subject, serde_json::to_vec(&ev).unwrap_or_default());
}

/// Submit a proposal (ADR-0024): an agent proposes a mutation, pinned to the
/// baseline its evidence saw. `payload` must carry `file`.
pub(crate) fn submit_proposal(
    root: &Path,
    kind: &str,
    payload: Value,
    author: &str,
    evidence: Value,
) -> Result<Value, String> {
    if !proposals::a_change(kind) {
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
    let url = vejas_connector::bus_url!();
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    // what approving writes, against what it replaces: the change a person
    // reads before approving it, refused when it is too big to read
    let target = proposal_target(&js, root, &file, clustered)?;
    let after = proposed_source(kind, &payload, &target.before)?;
    change_checked(root, &target.path, kind, &payload, &target.before, &after)?;
    let change = review::of(kind, &file, &target.before, &after)?.json(kind, &file);
    let store = proposals::open_store(&js).ok_or("proposal store unavailable")?;
    let fields = json!({
        "kind": kind, "payload": payload, "author": author, "baseline": target.baseline,
        "evidence": evidence, "change": change, "file_hash": file_hash(&target.file_src),
    });
    let fields = fields.as_object().cloned().unwrap_or_default();
    let rec = proposals::submit(&store, &proposals::bounds(), fields, now_secs())?;
    emit_proposal_event("submitted", &rec);
    Ok(rec)
}

/// List the queue (ADR-0024), each pending record checked first by the rules
/// of its kind, so that the queue never shows as approvable what approving
/// would refuse (`reconcile`).
pub(crate) fn reconcile_and_list(root: &Path) -> Result<Vec<Value>, String> {
    let (store, js) = open_queue()?;
    let bounds = proposals::bounds();
    let listed = proposals::list(&store).map_err(|e| format!("the proposal queue could not be listed: {e}"))?;
    Ok(listed.into_iter().map(|stored| reconcile(&store, &js, root, &bounds, stored)).collect())
}

/// One entry of the queue, checked as a listing does (`reconcile`). None when
/// the queue holds none of this id.
pub(crate) fn reconcile_one(root: &Path, id: &str) -> Result<Option<Value>, String> {
    let (store, js) = open_queue()?;
    let read = proposals::read(&store, id).map_err(|e| format!("the proposal queue could not be read: {e}"))?;
    Ok(read.map(|stored| reconcile(&store, &js, root, &proposals::bounds(), stored)))
}

/// One entry of the queue, as a page is shown it in the list, and beside it
/// what the preview of an action that waits or runs went by, whole. None when
/// the queue holds none of this id.
pub(crate) fn proposal_whole(root: &Path, id: &str) -> Result<Option<Value>, String> {
    if !proposals::an_id(id) {
        return Ok(None);
    }
    let Some(record) = reconcile_one(root, id)? else { return Ok(None) };
    let went_by = if record["kind"] == "action" { action::queue::went_by(&record) } else { None };
    let mut entry = proposal_shown(record, &record::shown());
    if let Some(entry) = entry.as_object_mut() {
        entry.extend(went_by.unwrap_or_default());
    }
    Ok(Some(entry))
}

/// The queue of this runtime, and the bus it is on.
pub(crate) fn open_queue() -> Result<(bus::Kv, bus::JetStream), String> {
    let url = vejas_connector::bus_url!();
    let js = bus::connect(&url).map_err(|e| format!("NATS unreachable: {e}"))?.jetstream();
    let store = proposals::open_store(&js).ok_or("proposal store unavailable")?;
    Ok((store, js))
}

/// A record as the queue is listed with it. A pending one expires, audited
/// and announced, when:
/// - its kind is not one this release knows (ADR-0045 point 8);
/// - it waited past its wait, half the age the bucket keeps it;
/// - for a change, `set_literal` or `version`, unless it was made on another
///   file than the one here while the instances of a cluster may differ
///   (`made_elsewhere`, shown pending with that as its reason): the rules
///   refuse its file now,
///   the source it was made against moved (a deploy or another promote), or
///   it carries no change shown. These are checked under its file's lock,
///   the record read again under it: a decision on its file runs to its end
///   first.
///
/// An expiry that loses to a decision made since leaves what that decision
/// wrote, and that is shown.
pub(crate) fn reconcile(
    store: &bus::Kv,
    js: &bus::JetStream,
    root: &Path,
    bounds: &proposals::Bounds,
    stored: proposals::Stored,
) -> Value {
    if stored.status() != "pending" {
        return stored.record;
    }
    // an action's transitions are ordered by their compare-and-set alone
    if stored.kind() == "action" {
        return action::queue::listed(store, js, root, bounds, stored);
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
    let clustered = cluster::clustered();
    let current = effective_source_hash(js, root, &file).unwrap_or_default();
    let moved = !current.is_empty() && current != read.record["baseline"].as_str().unwrap_or("");
    // a listing writes nothing of it: only an approval decides
    if made_elsewhere(root, &read.record, clustered, moved) {
        let mut record = read.record.clone();
        record["reason"] = json!(format!("{ELSEWHERE}: only an approval decides"));
        return record;
    }
    if let Err(why) = proposal_refusal(root, &kind, &read.record["payload"], clustered) {
        return expire(&read, &why, json!({"refused": why}));
    }
    if moved {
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
pub(crate) fn proposal_queue(root: &Path) {
    let bounds = proposals::bounds();
    let url = vejas_connector::bus_url!();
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
                        if let Ok(Some(bus)) = js.stream_clock(&format!("KV_{}", proposals::bucket())) {
                            if let Some(said) = clock_off(sent, SystemTime::now(), bus, &bounds) {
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
            action::queue::expire_due();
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
pub(crate) fn resolve_claim(store: &bus::Kv, js: &bus::JetStream, root: &Path, bounds: &proposals::Bounds, stored: &proposals::Stored) {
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
            audit_proposal(js, read.kind(), &record);
            emit_proposal_event(status, &moved.record);
        }
        // another sweep, or the approval, moved it first, or the bus did not
        // take it, and the next sweep reads the claim again
        Err(proposals::Unmoved::Moved(..) | proposals::Unmoved::Refused(_)) => {}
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
pub(crate) fn claim_outcome(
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
    let store = || versions::open_store(js);
    if let (Some("version"), Some(rel)) = (record["writes"].as_str(), &rel) {
        return versions::landed(&store()?, rel, &file_src, applies, record["version_at"].as_u64(), fence, name);
    }
    let runs = match rel {
        Some(rel) => versions::resolve_source_at(&store()?, &rel, &file_src)?.0,
        None => file_src,
    };
    Ok(if versions::hash_content(&runs) == applies {
        versions::Landed::Runs
    } else {
        versions::Landed::Not { fence: None, fenced: false }
    })
}

/// What the queue's bucket holds when the runtime starts, and what it keeps.
pub(crate) fn say_queue_bounds(bounds: &proposals::Bounds, size: bus::KvSize) {
    let max = size.max_bytes.unwrap_or(bounds.max_bytes);
    eprintln!(
        "[vejas] proposal queue {}: {} of {max} bytes held, {} kept for decisions; a record kept {} s, \
         a pending one expires after {} s, an action after {} s, a claim is resolved after {} s; at most {} wait at once",
        proposals::bucket(),
        size.bytes,
        bounds.reserve(),
        bounds.max_age_secs,
        bounds.ttl_secs(),
        bounds.action_ttl_secs,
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
pub(crate) fn short_age(bounds: &proposals::Bounds) -> Option<String> {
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

/// How far this host's clock may be from the bus's before the runtime says so
/// at start (`clock_off`).
pub(crate) const CLOCK_SLACK: Duration = Duration::from_secs(2);

/// What the runtime says at start when this host's clock is `CLOCK_SLACK` or
/// more from the bus's (`bus`), read before the bus was asked for its time
/// (`sent`) and once it answered (`got`), so that the time of the answer
/// counts on neither side. The queue reads the age of a record, a claim's
/// included, as this clock's now against the time the bus stamped on it
/// (ADR-0045 point 8); the marks of `remember` and a rule's timers go by this
/// clock too.
pub(crate) fn clock_off(sent: SystemTime, got: SystemTime, bus: SystemTime, bounds: &proposals::Bounds) -> Option<String> {
    let ahead = sent.duration_since(bus).ok().map(|by| (by, "ahead of", "early"));
    let behind = bus.duration_since(got).ok().map(|by| (by, "behind", "late"));
    let (by, side, when) = ahead.or(behind).filter(|(by, ..)| *by >= CLOCK_SLACK)?;
    Some(format!(
        "[vejas] this host's clock is {:.1} s {side} the bus's: the queue reads a record's age by this clock \
         against the time the bus stamped on it, so here a pending proposal expires, and a claim is resolved, \
         that much {when}. A claim lives {} s. `remember`'s windows and a rule's timers go by this clock too. \
         Set the clocks right (NTP)",
        by.as_secs_f64(),
        bounds.claim_secs()
    ))
}

/// The queue's sweep (ADR-0045 point 8): the pending records that waited past
/// their wait expire, and the claims older than their life are resolved
/// (`resolve_claim`), each under its file's lock and read again under it.
/// An action waits its own time and locks no file. A record of a kind this
/// release does not know waits as a change does: it expires at once when it is listed or decided, and one no one lists expires
/// here, audited, before the bucket drops it.
pub(crate) fn sweep_queue(store: &bus::Kv, js: &bus::JetStream, root: &Path, bounds: &proposals::Bounds) {
    let Ok(listed) = proposals::list(store) else { return };
    for stored in listed {
        let now = now_secs();
        if stored.kind() == "action" {
            action::queue::swept(store, js, bounds, &stored);
            continue;
        }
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
pub(crate) fn apply_approved(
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
            let key = vjs::edit_key(&payload["key"])?;
            Some((name, vjs::audit_key(&target.before, name, key), vjs::get_literal(&target.before, name, key)))
        }
        "version" => None,
        other => return Err(format!("unknown proposal kind {other:?}").into()),
    };
    let versioned = cluster::clustered() || target.runs_version;
    // the file as the audit names it, known before anything is written
    let recorded = unit_rel(root, &target.path).ok_or("path not allowed")?;
    let result = if versioned {
        let rel = target.rel.as_deref().ok_or("clustered: a proposal takes a flow's file")?;
        let store = versions::open_store(js)?;
        let unit = flow_proc_name(root, &target.path);
        let parent = versions::hash_content(&target.file_src);
        // over the version the change was read against: of two approvals of
        // one flow on two instances, one writes (ADR-0045 point 6)
        let record = versions::version_record(rel, &unit, after, &parent, actor, now_secs());
        let revision = versions::put_version_if(&store, &record, target.version_at)?;
        version_written(registry, root, rel, &record, revision);
        match literal {
            Some(_) => json!({"ok": true, "versioned": true, "flow": unit, "parent": parent}),
            None => json!({"ok": true, "versioned": true, "flow": unit}),
        }
    } else {
        // a last look: nothing is written over a text the change was not read against
        if fs::read_to_string(&target.path).ok().as_deref() != Some(target.file_src.as_str()) {
            return Err("the file changed while it was being approved".to_string().into());
        }
        evict_before_a_value(registry, root, &target.path);
        write_whole(&target.path, after)?;
        let _ = reload(registry, root);
        match &literal {
            Some((name, key, _)) => json!({"ok": true, "file": file, "name": name, "key": key}),
            None => json!({"ok": true, "file": file, "written": true}),
        }
    };
    // an approved version writes the file whole, as a rollback then knows
    if literal.is_none() {
        record_write(root, VERSION_APPLIED, &target.path, actor, Some(&target.before), after);
    }
    if let Some((name, key, before)) = literal {
        let parent = versioned.then(|| versions::hash_content(&target.file_src));
        let pair = paired(after, name, key.as_str());
        let promote = Promote { file: &recorded, name, key: &key, before: before.as_ref(), after: &payload["value"], actor, parent: parent.as_deref(), takes_back: None, pair };
        record_promote(root, &promote, None);
    }
    Ok(result)
}

/// Why a decision or a promote was refused, and the status the route answers
/// it with: 422 when the proposal or its change refuses it, 503 when the bus
/// did not take a write that comes first, or did not say what became of one.
#[derive(Debug)]
pub(crate) struct Refused(pub(crate) u16, pub(crate) String);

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
/// mismatch expires the proposal, audited. While a file that changed on the
/// disk waits for a reload ([`not_reloaded`]), the approval is refused (409)
/// and the proposal stays pending. Then it claims the proposal, moving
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
pub(crate) fn decide_proposal(
    registry: &Registry,
    root: &Path,
    id: &str,
    approve: bool,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    let mut answer = decide_held(registry, root, id, approve, decided_by, shown)?;
    // as the other doors say it, and not under the file's lock
    if answer.get("applied").is_some() {
        let file = answer["proposal"]["payload"]["file"].as_str();
        if let Some(path) = file.and_then(|file| guard_path(root, file)) {
            say_whether_it_runs(registry, root, &path, &mut answer);
        }
    }
    Ok(answer)
}

/// [`decide_proposal`], under the lock of the file.
fn decide_held(
    registry: &Registry,
    root: &Path,
    id: &str,
    approve: bool,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    let (store, js) = open_queue()?;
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
    // an action locks no file: its claim and its run are its own
    if first.kind() == "action" {
        return action::queue::decide(&store, &js, root, id, approve, decided_by, shown);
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
    let elsewhere = || Refused(409, format!("{ELSEWHERE}: nothing was written, and the proposal stays pending"));
    if made_elsewhere(root, &read.record, clustered, false) {
        return Err(elsewhere());
    }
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
        if made_elsewhere(root, &read.record, clustered, true) {
            return Err(elsewhere());
        }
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
    if let Err(why) = change_checked(root, &target.path, &kind, &read.record["payload"], &target.before, &after) {
        return Err(left_open(&store, &read, &why));
    }
    let writes = if clustered || target.runs_version { "version" } else { "file" };
    // writing a file reloads, and a reload takes every file that changed: none
    // but the change read may wait for one
    let unit = flow_proc_name(root, &target.path);
    let written = if writes == "file" { vec![target.path.clone()] } else { Vec::new() };
    let _writing = refuse_unreloaded(registry, root, written, |name| writes == "file" || name == unit)?;
    // what it writes, audited before anything is written, and named by the
    // write that claims the proposal: the audit outlives the queue. When the
    // audit refuses the record, nothing moves
    let applies = versions::hash_content(&after);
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
    // why an earlier approval did not apply it is no longer so
    if read.record.get("reason").is_some() {
        claim.insert("reason".into(), Value::Null);
    }
    claim.insert("applies".into(), json!(applies));
    claim.insert("claimed_on".into(), json!(lease::instance_id()));
    claim.insert("writes".into(), json!(writes));
    claim.insert("version_at".into(), json!(target.version_at));
    let claiming = Instant::now();
    let claimed = match proposals::transition_as(&store, &read, "approving", claim, &write) {
        Ok(claimed) => claimed,
        Err(proposals::Unmoved::Moved(e, _) | proposals::Unmoved::Refused(e)) => return Err(e.into()),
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
                    emit_proposal_event("approved", &approved.record);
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
pub(crate) fn reject(
    store: &bus::Kv,
    js: &bus::JetStream,
    read: &proposals::Stored,
    decided_by: &str,
    now: u64,
) -> Result<Value, Refused> {
    let id = read.id();
    let write = proposals::write_id();
    let mut record = json!({"ts": now, "actor": decided_by, "kind": "proposal-rejecting", "proposal": id, "write": write});
    if let Err(e) = to_audit_of(js, read.kind(), &record) {
        return Err(Refused(503, format!(
            "nothing was rejected: the audit refused the record of the rejection ({e}). The proposal stays pending"
        )));
    }
    let mut fields = proposals::decided(Some(decided_by), now);
    if read.record.get("reason").is_some() {
        fields.insert("reason".into(), Value::Null);
    }
    match proposals::transition_as(store, read, "rejected", fields, &write) {
        Ok(rejected) => {
            record["kind"] = json!("proposal-rejected");
            audit_proposal(js, read.kind(), &record);
            emit_proposal_event("rejected", &rejected.record);
            Ok(rejected.record)
        }
        Err(proposals::Unmoved::Moved(e, _) | proposals::Unmoved::Refused(e)) => Err(e.into()),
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
pub(crate) fn fail_claim(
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
            emit_proposal_event("failed", &failed.record);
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
pub(crate) fn applied_now(js: &bus::JetStream, root: &Path, record: &Value) -> Option<bool> {
    let applies = record["applies"].as_str()?;
    let file = record["payload"]["file"].as_str()?;
    let (path, rel) = proposal_file(root, file, cluster::clustered()).ok()?;
    let file_src = fs::read_to_string(&path).ok()?;
    let runs = match rel {
        Some(rel) => versions::resolve_source_at(&versions::open_store(js).ok()?, &rel, &file_src).ok()?.0,
        None => file_src,
    };
    Some(versions::hash_content(&runs) == applies)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_proposal_made_on_another_file_is_told_apart_in_a_cluster_alone() {
        let root = std::env::temp_dir().join(format!("vejas-elsewhere-{}", std::process::id()));
        fs::create_dir_all(root.join("flows")).unwrap();
        fs::write(root.join("flows/a.vjs"), "here\n").unwrap();
        let made_on = |file: &str| json!({"payload": {"file": "flows/a.vjs"}, "file_hash": file_hash(file)});
        for (record, clustered, moved, elsewhere) in [
            (made_on("here\n"), true, true, false),
            (made_on("newer\n"), true, false, true),
            (made_on("newer\n"), false, true, false),
            // one that does not name its file, as an earlier release made it
            (json!({"payload": {"file": "flows/a.vjs"}}), true, true, true),
            (json!({"payload": {"file": "flows/a.vjs"}}), true, false, false),
        ] {
            assert_eq!(made_elsewhere(&root, &record, clustered, moved), elsewhere, "{record} {clustered} {moved}");
        }
        fs::remove_dir_all(&root).unwrap();
    }
}
