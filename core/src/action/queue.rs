//! The queue's decisions on an action (ADR-0045), where `decide.rs` hands
//! over: submitted from a preview, expired, approved and run once, or ended as
//! unknown. No file is locked: the compare-and-set orders an action's
//! transitions, and the run executes the files that were checked.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use vejas_connector::{bus, lease};

use super::{card, perform_in, Asked, Live as LiveWorld, Outcome, World, SEND_FOR};
use crate::proposals::{self, Bounds, Queue, Stored, Unmoved};
use crate::tool_run::{self, check_tool, Checked, Tool};
use crate::{cluster, connectors, emit_proposal_event, expire_with, now_secs, open_queue, refused_expired, reject, Refused};

/// Why a pending action expires when its tool is not the one it was asked on.
const CHANGED: &str = "the code of the tool, or a value of its environment, changed since: it has to be asked again";
/// The same while the instances of a cluster may differ.
const THERE: &str = "the files of the tool here, or the values of its environment, are not those the action was asked on";

/// The actions this instance stored, with the time each waits until: it
/// expires them then, where the sweep may come much later.
static DUE: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

fn due() -> MutexGuard<'static, Vec<(String, u64)>> {
    DUE.lock().unwrap_or_else(|e| e.into_inner())
}

/// What a decision on an action reads and writes.
pub(super) trait Desk {
    type Records: Queue;
    type World: World;
    /// The queue's bucket, which an expiry and a rejection write.
    fn bucket(&self) -> &bus::Kv;
    /// The same, as a submission, a claim and an outcome write it.
    fn records(&self) -> &Self::Records;
    fn js(&self) -> &bus::JetStream;
    /// Where an approved action runs.
    fn world(&self) -> &Self::World;
    fn audit(&self, record: &Value) -> Result<(), String> {
        to_audit(self.js(), record)
    }
    /// Say on the bus what the action became.
    fn announce(&self, transition: &str, record: &Value) {
        emit_proposal_event(transition, record)
    }
    fn may_run(&self) -> Result<(), String> {
        tool_run::may_run()
    }
}

/// The record of a decision on an action, to the audit, which holds it once.
pub(crate) fn to_audit(js: &bus::JetStream, record: &Value) -> Result<(), String> {
    connectors::to_audit_as(js, "proposals", record, &audited_as(record))
}

/// The id a record of an action is audited under: of the write it names, so
/// that one sent again is the same. An action expires once, and is given up
/// once by the sweep, whose record names no write: of the instances that say
/// so at the same time, the first is kept.
fn audited_as(record: &Value) -> String {
    let text = |field: &str| record[field].as_str();
    let kind = text("kind").unwrap_or_default();
    let of = match kind {
        "proposal-expiring" | "proposal-expired" => text("proposal"),
        _ => text("write").or(text("proposal")),
    };
    let again = if record["again"] == true { ":again" } else { "" };
    format!("{}:{kind}{again}", of.unwrap_or_default())
}

struct Live<'a> {
    store: &'a bus::Kv,
    js: &'a bus::JetStream,
}

impl Desk for Live<'_> {
    type Records = bus::Kv;
    type World = LiveWorld;
    fn bucket(&self) -> &bus::Kv {
        self.store
    }
    fn records(&self) -> &bus::Kv {
        self.store
    }
    fn js(&self) -> &bus::JetStream {
        self.js
    }
    fn world(&self) -> &LiveWorld {
        &LiveWorld
    }
}

/// Queue what `author` asked, for a person to approve.
pub(crate) fn submit(asked: &Asked, author: &str) -> Result<Value, String> {
    let (store, js) = open_queue()?;
    submit_at(&Live { store: &store, js: &js }, &proposals::bounds(), asked, author)
}

fn submit_at(desk: &impl Desk, bounds: &Bounds, asked: &Asked, author: &str) -> Result<Value, String> {
    let mut doc = asked.json();
    let fields = json!({
        "kind": "action", "author": author, "baseline": asked.baseline, "tool": asked.tool, "about": asked.about,
        "payload": {"file": asked.file}, "version": asked.version, "trace_id": asked.trace_id,
        "shown": asked.shown, "raw": doc["raw"].take(),
    });
    let fields = fields.as_object().cloned().unwrap_or_default();
    let record = proposals::submit_as(desk.records(), bounds, &asked.id, fields)?;
    let until = record["created_at"].as_u64().unwrap_or_default() + bounds.wait_of("action");
    due().push((asked.id.clone(), until));
    desk.announce("submitted", &record);
    Ok(record)
}

/// The actions whose time has come by `now`, taken from the list.
fn come(now: u64) -> Vec<String> {
    let mut late = Vec::new();
    due().retain(|(id, until)| {
        let waits = now <= *until;
        if !waits {
            late.push(id.clone());
        }
        waits
    });
    late
}

/// Expire the actions this instance stored whose time has come. One that does
/// not expire now is left to the sweep.
pub(crate) fn expire_due() {
    let late = come(now_secs());
    if late.is_empty() {
        return;
    }
    let url = vejas_connector::bus_url!();
    let Ok(js) = bus::connect(&url).map(|nc| nc.jetstream()) else { return };
    let Some(store) = proposals::open_store(&js) else { return };
    for id in late {
        if let Ok(Some(stored)) = proposals::read(&store, &id) {
            swept(&store, &js, &proposals::bounds(), &stored);
        }
    }
}

/// The tool of the record, when its files here, and the values of the
/// environment they read, are those it was asked on.
fn unchanged(root: &Path, record: &Value) -> Option<Checked> {
    match check_tool(root, record["payload"]["file"].as_str()?) {
        Ok(Tool::Acts(_, tool)) if record["baseline"] == tool.snapshot.sha().as_str() => Some(tool),
        _ => None,
    }
}

/// Why an action past its time expires, and what the audit says of it.
fn late(bounds: &Bounds, read: &Stored, now: u64) -> (String, Value) {
    let ttl = bounds.wait_of("action");
    let why = format!(
        "the action waited more than {ttl} s (VEJAS_ACTION_TTL_SECS), and expired: it has to be asked again"
    );
    (why, json!({"waited_secs": now.saturating_sub(read.created_at()), "ttl_secs": ttl}))
}

/// A pending action as a listing finds it: expired when its time is past or
/// its tool is another one.
pub(crate) fn listed(
    store: &bus::Kv,
    js: &bus::JetStream,
    root: &Path,
    bounds: &Bounds,
    stored: Stored,
) -> Value {
    let expire = |reason: &str, why: Value| {
        expire_with(store, js, &stored, reason, why)
            .ok()
            .or_else(|| proposals::read(store, stored.id()).ok().flatten().map(|now| now.record))
            .unwrap_or_else(|| stored.record.clone())
    };
    let now = now_secs();
    if stored.past_wait(bounds, now) {
        let (reason, why) = late(bounds, &stored, now);
        return expire(&reason, why);
    }
    if unchanged(root, &stored.record).is_some() {
        return stored.record;
    }
    // a listing writes nothing of it: only an approval decides
    if cluster::clustered() {
        let mut record = stored.record;
        record["reason"] = json!(format!("{THERE}: only an approval decides"));
        return record;
    }
    expire(CHANGED, json!({"refused": CHANGED}))
}

/// The sweep's look at an action: one that waited past its time expires, and
/// one that runs past its claim's life ends as unknown.
pub(crate) fn swept(store: &bus::Kv, js: &bus::JetStream, bounds: &Bounds, stored: &Stored) {
    swept_at(&Live { store, js }, bounds, stored)
}

fn swept_at(desk: &impl Desk, bounds: &Bounds, stored: &Stored) {
    let now = now_secs();
    if stored.claim_stale(bounds, now) {
        unknown(desk, bounds, stored);
    } else if stored.past_wait(bounds, now) {
        let (reason, why) = late(bounds, stored, now);
        let _ = expire_with(desk.bucket(), desk.js(), stored, &reason, why);
    }
}

/// An action whose run recorded no outcome within its claim's life: audited,
/// then moved. Nothing runs it again, and a run that lasts still replaces this
/// by its outcome (`recorded`).
fn unknown(desk: &impl Desk, bounds: &Bounds, listed: &Stored) {
    // its run may have recorded its outcome since it was listed
    let stored = match proposals::read(desk.records(), listed.id()) {
        Ok(Some(stored)) if stored.claim_stale(bounds, now_secs()) => stored,
        _ => return,
    };
    let (id, write) = (stored.id(), proposals::write_id());
    // named by its claim: another instance can move it by a write of its own
    let record = json!({
        "ts": now_secs(), "actor": "sweep", "kind": "proposal-unknown", "proposal": id,
        "claim": stored.record["claim"], "tool": stored.record["tool"],
    });
    if let Err(e) = desk.audit(&record) {
        eprintln!("[vejas] proposal {id}: the audit refused the record of its unknown outcome ({e}): it stays running");
        return;
    }
    let reason = format!(
        "no outcome was recorded within {} s: whether it was made is not known, and nothing runs it again. A \
         run that lasts still writes its outcome over this. Look at the system it acts on; the audit holds \
         what was approved",
        bounds.claim_secs()
    );
    let fields = [("reason".to_string(), proposals::note(&reason))].into_iter().collect();
    match proposals::transition_as(desk.records(), &stored, "unknown", fields, &write) {
        Ok(ended) => desk.announce("unknown", &ended.record),
        // its run recorded the end while the audit took `unknown`
        Err(Unmoved::Moved(e, Some(now))) => {
            eprintln!("[vejas] {e}");
            audit_the_end_again(desk, &now.record);
        }
        Err(e) => eprintln!("[vejas] {e}"),
    }
}

/// The last word of the audit is the action's end: an end that a run recorded,
/// and that an `unknown` of the sweep followed in the audit, is written again,
/// as the run wrote it. `again` gives it an id of its own, without which the
/// audit would take it for the record that it holds.
fn audit_the_end_again(desk: &impl Desk, ended: &Value) {
    // no outcome: no run recorded this end
    if ended["outcome"].is_null() {
        return;
    }
    let status = ended["status"].as_str().unwrap_or_default();
    let record = json!({
        "ts": now_secs(), "actor": ended["decided_by"], "kind": format!("proposal-{status}"), "proposal": ended["id"],
        "write": ended["write_id"], "tool": ended["tool"], "outcome": ended["outcome"], "again": true,
    });
    if let Err(e) = desk.audit(&record) {
        eprintln!("[vejas] proposal {}: the audit refused the record of its end ({e})", ended["id"]);
    }
}

/// A person's decision on an action.
pub(crate) fn decide(
    store: &bus::Kv,
    js: &bus::JetStream,
    root: &Path,
    id: &str,
    approve: bool,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    decide_at(&Live { store, js }, root, &proposals::bounds(), id, approve, decided_by, shown)
}

fn decide_at(
    desk: &impl Desk,
    root: &Path,
    bounds: &Bounds,
    id: &str,
    approve: bool,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    let read = proposals::read(desk.records(), id)?.ok_or("proposal not found")?;
    if read.status() != "pending" {
        return Err(format!("proposal already {}", read.record["status"]).into());
    }
    let now = now_secs();
    if read.past_wait(bounds, now) {
        let (reason, why) = late(bounds, &read, now);
        return Err(expired(desk, &read, &reason, why, reason.clone()));
    }
    if !approve {
        return reject(desk.bucket(), desk.js(), &read, decided_by, now);
    }
    approved(desk, root, bounds, &read, decided_by, shown)
}

fn expired(desk: &impl Desk, read: &Stored, reason: &str, why: Value, answer: String) -> Refused {
    refused_expired(desk.bucket(), desk.js(), read, reason, why, answer).into()
}

/// Each step before the run can refuse, and then nothing is made.
fn approved(
    desk: &impl Desk,
    root: &Path,
    bounds: &Bounds,
    read: &Stored,
    decided_by: &str,
    shown: Option<&str>,
) -> Result<Value, Refused> {
    let Some(tool) = unchanged(root, &read.record) else {
        if cluster::clustered() {
            return Err(Refused(409, format!("{THERE}: nothing was made, and the proposal stays pending")));
        }
        return Err(expired(desk, read, CHANGED, json!({"refused": CHANGED}), CHANGED.into()));
    };
    let digest = the_card_read(desk, read, decided_by, shown)?;
    let asked = match asked_of(&read.record, &tool) {
        Ok(asked) => asked,
        Err(why) => return Err(expired(desk, read, &why, json!({"refused": why}), why.clone())),
    };
    if let Err(why) = desk.may_run() {
        return Err(Refused(503, format!("{why}. Nothing was made, and the proposal stays pending")));
    }
    // what runs, audited before anything does, and named by the write that
    // claims the action
    let write = proposals::write_id();
    let effects = |part: &str| &asked.shown[part];
    let intent = json!({
        "ts": now_secs(), "actor": decided_by, "kind": "proposal-running", "proposal": asked.id, "write": write,
        "tool": asked.tool, "file": asked.file, "version": asked.version, "baseline": asked.baseline,
        "diff_sha256": digest, "calls": effects("calls"), "sends": effects("sends"),
        "remembers": effects("remembers"), "trace_id": asked.trace_id, "claimed_on": lease::instance_id(),
    });
    // an approval that claimed nothing is not to be read in the audit as a run
    let not_run = |why: &str| {
        let record = json!({
            "ts": now_secs(), "actor": decided_by, "kind": "proposal-not-run", "proposal": asked.id,
            "write": write, "error": why,
        });
        if let Err(e) = desk.audit(&record) {
            eprintln!("[vejas] proposal {}: the audit refused the record that its approval {write} ran nothing ({e})", asked.id);
        }
    };
    if let Err(e) = desk.audit(&intent) {
        eprintln!("[vejas] proposal {}: the audit refused the record of its approval ({e}): nothing was made", asked.id);
        // the audit may hold it all the same, its answer lost
        not_run(&format!("the audit refused the record of the approval ({e})"));
        return Err(Refused(503, format!(
            "nothing was made: the audit refused the record of the approval ({e}). The proposal stays pending"
        )));
    }
    let mut claim = proposals::decided(Some(decided_by), now_secs());
    claim.insert("claim".into(), json!(write));
    claim.insert("claimed_on".into(), json!(lease::instance_id()));
    let claiming = Instant::now();
    let claimed = match proposals::transition_as(desk.records(), read, "running", claim, &write) {
        Ok(claimed) => claimed,
        Err(Unmoved::Moved(e, _) | Unmoved::Refused(e)) => {
            not_run(&e);
            return Err(e.into());
        }
        Err(Unmoved::Unknown(e)) => {
            eprintln!("[vejas] {e}: nothing is run under the claim");
            not_run(&e);
            return Err(Refused(503, format!(
                "{e}. Nothing was made: if the claim lands, the action ends as unknown once the claim is older \
                 than {} s. The audit names the claim's write ({write})",
                bounds.claim_secs()
            )));
        }
    };
    // a run that started late could end after the sweep gave it up
    let outcome = if claiming.elapsed() > Duration::from_secs(bounds.claim_secs() / 2) {
        Outcome::unrun(&asked.shown, "not run: half the claim's life went by before it could start")
    } else {
        perform_in(desk.world(), root, tool, &asked)
    };
    Ok(recorded(desk, &claimed, decided_by, &outcome))
}

/// The digest of the card an approval names, which is that of the stored one.
/// Another one expires the action.
fn the_card_read(desk: &impl Desk, read: &Stored, decided_by: &str, shown: Option<&str>) -> Result<String, Refused> {
    let Some(shown) = shown.filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())) else {
        return Err("an approval carries diff_sha256, the SHA-256 of the card the person read: the proposal \
            stays pending"
            .into());
    };
    let tool = read.record["tool"].as_str().unwrap_or_default();
    let digest = card(&read.record["shown"]).sha256("action", tool);
    if shown.eq_ignore_ascii_case(&digest) {
        return Ok(digest);
    }
    let refused = "the card approved is not the card of this action";
    let why = json!({
        "refused": refused, "diff_sha256_approved": shown, "diff_sha256_now": digest, "decided_by": decided_by,
    });
    let answer = format!("{refused}, so the proposal expired: it has to be asked again, and read again");
    Err(expired(desk, read, refused, why, answer))
}

/// What the run takes, from the record.
fn asked_of(record: &Value, tool: &Checked) -> Result<Asked, String> {
    let mut doc = record.clone();
    doc["file"] = record["payload"]["file"].clone();
    doc["unit"] = tool.unit.clone().into();
    Asked::read(&doc)
}

/// `step`, again after 1, 2, 4… s while `may_pass` says that its error may
/// not last, 30 s in all.
fn retried<T, E>(
    world: &impl World,
    may_pass: impl Fn(&E) -> bool,
    mut step: impl FnMut() -> Result<T, E>,
) -> Result<T, E> {
    let (mut waited, mut next) = (Duration::ZERO, Duration::from_secs(1));
    loop {
        match step() {
            Err(e) if may_pass(&e) && waited < SEND_FOR => {
                let pause = next.min(SEND_FOR - waited);
                world.wait(pause);
                waited += pause;
                next *= 2;
            }
            done => return done,
        }
    }
}

/// Whether the sweep gave up the run that made `claimed`, which lasts longer
/// than its claim lives.
fn given_up(claimed: &Stored, now: &Stored) -> bool {
    now.status() == "unknown" && now.record["claim"] == claimed.record["claim"]
}

/// Audit the outcome of the run, write it on the record, and answer with it.
/// The action is made by now, so nothing here refuses the decision. The
/// outcome moves the record from the claim, or from the `unknown` that the
/// sweep wrote over this very claim, and from nothing else.
fn recorded(desk: &impl Desk, claimed: &Stored, decided_by: &str, outcome: &Outcome) -> Value {
    let (id, write, status) = (claimed.id(), proposals::write_id(), outcome.status());
    let ok = status == "done";
    let made = outcome.json();
    let record = json!({
        "ts": now_secs(), "actor": decided_by, "kind": format!("proposal-{status}"), "proposal": id, "write": write,
        "tool": claimed.record["tool"], "outcome": made,
    });
    let mut fields = serde_json::Map::new();
    fields.insert("outcome".into(), made.clone());
    if let Err(e) = retried(desk.world(), |_| true, || desk.audit(&record)) {
        eprintln!("[vejas] proposal {id}: the audit refused the record of its outcome ({e}): {made}");
        fields.insert("audit".into(), proposals::note(&format!("refused: {e}")));
    }
    let mut read = claimed.clone();
    let moved = retried(desk.world(), |not| !matches!(not, Unmoved::Moved(..)), || loop {
        match proposals::transition_as(desk.records(), &read, status, fields.clone(), &write) {
            Err(Unmoved::Moved(_, Some(now))) if given_up(claimed, &now) => {
                fields.insert("reason".into(), Value::Null);
                read = now;
            }
            done => return done,
        }
    });
    match moved {
        Ok(ended) => {
            // it went over the sweep's `unknown`, which may have followed the
            // record of this end in the audit
            if read.revision != claimed.revision {
                audit_the_end_again(desk, &ended.record);
            }
            desk.announce(status, &ended.record);
            json!({"ok": ok, "proposal": ended.record})
        }
        Err(not) => {
            eprintln!("[vejas] proposal {id}: {not}. Its outcome: {made}");
            let now = proposals::read(desk.records(), id).ok().flatten();
            let mut record = now.map_or_else(|| claimed.record.clone(), |now| now.record);
            for (field, value) in fields {
                record[field] = value;
            }
            json!({"ok": ok, "proposal": record, "recorded": not.to_string()})
        }
    }
}

/// An action as pages and agents are shown it, built from nothing: what its
/// run takes, its parts and a field to come are never in it.
pub(crate) fn shown(record: Value, bounds: &Bounds) -> Value {
    let tool = record["tool"].as_str().unwrap_or_default();
    // one that ended keeps its card
    let change = match record.get("card") {
        Some(card) => card.clone(),
        None => card(&record["shown"]).json("action", tool),
    };
    let mut out = proposals::common(record.clone());
    for field in ["tool", "about", "version", "trace_id", "outcome", "audit"] {
        if let Some(value) = record.get(field) {
            out[field] = value.clone();
        }
    }
    out["payload"] = json!({"file": record["payload"]["file"]});
    out["change"] = change;
    if record["status"] == "pending" {
        let until = record["created_at"].as_u64().unwrap_or_default() + bounds.wait_of("action");
        out["expires_at"] = json!(until);
    }
    out
}

/// What the preview of an action that waits or runs went by, each part whole,
/// masked as the record keeps it: the card gives as much of it as it has room
/// for. None once the action ended, which keeps its card.
pub(crate) fn went_by(record: &Value) -> Option<serde_json::Map<String, Value>> {
    let shown = record.get("shown").filter(|_| matches!(record["status"].as_str(), Some("pending" | "running")))?;
    // from nothing, as `shown` is: a field to come is not in it
    let parts = |list: &str, fields: &[&str]| -> Value {
        let part = |held: &Value| -> Value {
            fields.iter().filter_map(|&field| Some((field.to_string(), held.get(field)?.clone()))).collect()
        };
        shown[list].as_array().into_iter().flatten().map(part).collect()
    };
    let reads = parts("took", &["service", "args", "at", "answer", "failed", "seen", "held"]);
    let files = parts("files", &["path", "sha256"]);
    Some([("input", shown["input"].clone()), ("reads", reads), ("files", files)].map(|(k, v)| (k.to_string(), v)).into_iter().collect())
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod history_tests;
#[cfg(test)]
#[path = "queue_tests.rs"]
mod queue_tests;
