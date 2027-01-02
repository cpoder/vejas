//! Cluster-wide version overlay (ADR-0021), increment 1.
//!
//! A live business-surface promote in a cluster cannot write one instance's local
//! file (ADR-0020 refuses it — split-brain). Instead it publishes a **version**: a
//! content snapshot of the flow's source to a JetStream KV bucket. Every instance
//! watches the bucket and hot-reloads the flow from the snapshot, so a promote
//! fans out atomically with no per-instance write.
//!
//! Git stays the source of truth for *deployed* versions; the bucket is the live
//! **overlay** between deploys. The reconciliation rule (the crux): an overlay is
//! valid only against the exact git baseline it forked from. If the baseline moved
//! (a deploy) or the flow was git-deleted, **git wins and the overlay is evicted
//! loudly** — never the inverse (a silent overlay masking a deploy, or a ghost
//! flow after `git rm`).
//!
//! Reading a source changes nothing. `resolve_source` gives the overlay when it
//! forked from the file it is handed, and the file otherwise; it deletes
//! nothing. The version watch evicts a stale one once an instance has seen it
//! wait for `evict_after` (`evict`), on the revision it read, and audits it. It
//! evicts an entry that is not the overlay of the file its key names
//! (`evict_foreign`): the keys of an earlier release, once, at the
//! changeover.
//!
//! Whoever shows or runs a flow asks `effective` or `running`, which read one
//! table for the process: what the version watch saw the bucket hold. A
//! version runs with or without a cluster: one left from a time in a cluster
//! goes on running until its file changes. What differs is a table not filled
//! yet: an error in a cluster, the file without one. A unit's attempt and
//! whoever writes a version read the bucket itself (`resolve_source_at`), and
//! a read that fails is an error.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};
use vejas_connector::carry;

use serde_json::{json, Value};

use crate::{bus, vjs};

fn versions_bucket() -> &'static str {
    &vejas_connector::names::here().versions
}
const VERSIONS_HISTORY: i64 = 64; // bounded rollback/audit history per flow (ADR-0021)

/// Content hash of a flow's source — the version id and the baseline fingerprint.
/// FNV-1a (64-bit), a FIXED algorithm: `DefaultHasher` is explicitly "not to be
/// relied upon over releases", so during a rolling deploy (mixed binary versions)
/// two instances could hash the same baseline differently → spurious overlay
/// evictions / proposal expiries. A stable hash is required for the cluster
/// comparisons this feeds (ADR-0021/0024). Non-cryptographic is fine: we only
/// need "did this content change", not collision resistance.
pub fn hash_content(s: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325; // FNV offset basis
    for b in s.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3); // FNV prime
    }
    format!("{hash:016x}")
}

/// The key of a flow's overlay: the path of its file from the root, each
/// character a key does not take written `_`, then the start of the path's
/// SHA-256, as a memory bucket's name is made (`memory::bucket_name`). Two
/// files never share one. Until 2026-12 the key came from the flow's name:
/// `flows/a_b.vjs` and `packages/a/flows/b.vjs` had one key, and a fixture or a
/// service with a flow's stem had that flow's.
pub fn key_for(file: &str) -> String {
    let readable: String = file
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let digest = ring::digest::digest(&ring::digest::SHA256, file.as_bytes());
    let short: String = digest.as_ref()[..4].iter().map(|b| format!("{b:02x}")).collect();
    format!("{readable}_{short}")
}

/// What the overlay readers and evictions need of the bucket: a read with the
/// revision it saw, a write over the write a read saw, and a delete on a
/// revision. `bus::Kv` in the runtime. A write over whatever the key holds
/// seeds the tests.
pub trait Store {
    /// The value a key holds and its revision: None for a key never written
    /// or deleted.
    fn entry(&self, key: &str) -> Result<Option<(Vec<u8>, u64)>, String>;
    /// The key's last write and its revision: its value, or None for a
    /// delete marker. None when the key holds no write: a write expects
    /// none then.
    fn last(&self, key: &str) -> Result<Option<(Option<Vec<u8>>, u64)>, String>;
    /// The key's writes the bucket keeps, oldest first, its markers included.
    fn history(&self, key: &str) -> Result<Vec<(Option<Vec<u8>>, u64)>, String>;
    #[cfg(test)]
    fn put(&self, key: &str, value: &str) -> Result<u64, String>;
    /// A write only over the key's last write `expected` names, its revision,
    /// or where the key holds none (`None`): refused when another write came
    /// since, a delete marker's included. When it does not come back written,
    /// whether the bus answered.
    fn put_if(&self, key: &str, value: &[u8], expected: Option<u64>) -> Result<u64, bus::KvUnwritten>;
    fn delete_if(&self, key: &str, revision: u64) -> Result<(), String>;
    /// A fence (`landed`): `value`, or a delete marker for None, written as
    /// `put_if` writes a value, only over the key's last write `expected`
    /// names, and carrying its name, `name`.
    fn fence_if(&self, key: &str, value: Option<&[u8]>, expected: Option<u64>, name: &str) -> Result<(), bus::KvUnwritten>;
    /// The name of the key's first write after `revision` (None: its first
    /// write) when that write is a fence (`fence_if`): None when it is not,
    /// or the bucket keeps no write of the key after `revision`.
    fn fence_after(&self, key: &str, revision: Option<u64>) -> Result<Option<String>, String>;
}

/// The header a fence carries its name in (`Store::fence_if`): the `write`
/// of the audit record that names it before it is written.
const FENCE_HEADER: &str = "Vejas-Fence";

/// A key's write as the bus gives it, its value copied out.
fn write_of(write: bus::KvRevision) -> (Option<Vec<u8>>, u64) {
    (write.value.map(|value| value.to_vec()), write.revision)
}

impl Store for bus::Kv {
    fn entry(&self, key: &str) -> Result<Option<(Vec<u8>, u64)>, String> {
        bus::Kv::entry(self, key).map(|entry| entry.map(|entry| (entry.value.to_vec(), entry.revision)))
    }

    #[cfg(test)]
    fn put(&self, key: &str, value: &str) -> Result<u64, String> {
        bus::Kv::put(self, key, value)
    }

    fn last(&self, key: &str) -> Result<Option<(Option<Vec<u8>>, u64)>, String> {
        bus::Kv::last(self, key).map(|last| last.map(write_of))
    }

    fn history(&self, key: &str) -> Result<Vec<(Option<Vec<u8>>, u64)>, String> {
        Ok(bus::Kv::history(self, key)?.into_iter().map(write_of).collect())
    }

    // a compare-and-set on the key's last write, 0 when it holds none: a
    // create, which takes a key over its delete marker, would take it over a
    // fence too (`landed`)
    fn put_if(&self, key: &str, value: &[u8], expected: Option<u64>) -> Result<u64, bus::KvUnwritten> {
        bus::Kv::update_answered(self, key, value, expected.unwrap_or(0))
    }

    fn delete_if(&self, key: &str, revision: u64) -> Result<(), String> {
        bus::Kv::delete_if(self, key, revision)
    }

    fn fence_if(&self, key: &str, value: Option<&[u8]>, expected: Option<u64>, name: &str) -> Result<(), bus::KvUnwritten> {
        bus::Kv::write_with(self, key, value, expected.unwrap_or(0), &[(FENCE_HEADER, name)]).map(|_| ())
    }

    fn fence_after(&self, key: &str, revision: Option<u64>) -> Result<Option<String>, String> {
        Ok(bus::Kv::header_after(self, key, revision.unwrap_or(0), FENCE_HEADER)?.and_then(|(_, name)| name))
    }
}

/// Open (or create) the shared version bucket, filled with what it takes from
/// an earlier release's (`carry`), or why it is not there.
pub fn open_store(js: &bus::JetStream) -> Result<bus::Kv, String> {
    let unavailable = |why: String| format!("the version store is unavailable: {why}");
    let store = js
        .try_key_value(&bus::KvConfig {
            bucket: versions_bucket().to_string(),
            history: VERSIONS_HISTORY,
            ..Default::default()
        })
        .map_err(unavailable)?;
    carry::kv(js, &store, versions_bucket()).map_err(|why| unavailable(format!("{} is not filled yet: {why}", versions_bucket())))?;
    Ok(store)
}

/// A read of the bucket by a unit's attempt or by a writer. In a cluster a
/// read that failed is an error: no answer is not "no version". Without one
/// the file runs when the bucket cannot be read, and `none` says so.
pub fn read_or<T>(read: Result<T, String>, none: impl FnOnce() -> T) -> Result<T, String> {
    match read {
        Err(_) if !kept::clustered() => Ok(none()),
        read => read,
    }
}

/// The last write under a flow's file's key, if there is one, with its
/// revision, and the overlay it holds: the record that names this file, none
/// for a delete marker.
fn entry_of<S: Store + ?Sized>(store: &S, file: &str) -> Result<Option<(Option<Value>, u64)>, String> {
    let last = store.last(&key_for(file)).map_err(|e| format!("the version of {file} could not be read: {e}"))?;
    Ok(last.map(|(value, revision)| (overlay_record(value.as_deref(), file), revision)))
}

/// A value under a file's key as the overlay of that file: the record that
/// names it.
fn overlay_record(value: Option<&[u8]>, file: &str) -> Option<Value> {
    serde_json::from_slice::<Value>(value?).ok().filter(|record| record["file"].as_str() == Some(file))
}

/// The current overlay of a flow's file, if any (the parsed snapshot value):
/// what a recorded run is joined to. None when the read fails too: a step
/// then keeps its line number only.
pub fn get_version<S: Store + ?Sized>(store: &S, file: &str) -> Option<Value> {
    entry_of(store, file).ok().flatten().and_then(|(record, _)| record)
}

/// Publish a new version of a flow over whatever its key holds: its file, its
/// name, the new source, the baseline it forked from, its content hash, the
/// actor and a timestamp. The runtime writes with `put_version_if`, over the
/// entry it read; this one seeds the tests.
#[cfg(test)]
pub fn put_version<S: Store + ?Sized>(
    store: &S,
    file: &str,
    flow: &str,
    source: &str,
    parent_hash: &str,
    actor: &str,
    ts: u64,
) -> Result<u64, String> {
    store.put(&key_for(file), &version_record(file, flow, source, parent_hash, actor, ts).to_string())
}

/// A version's record, as `put_version` writes it. `write` tells one write
/// from another of the same source in the same second: a writer whose write is
/// refused does not take the other's for its own (`put_version_if`).
pub fn version_record(file: &str, flow: &str, source: &str, parent_hash: &str, actor: &str, ts: u64) -> Value {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |since| since.subsec_nanos());
    let write = format!("{}-{nanos}-{}", vejas_connector::lease::instance_id(), WRITES.fetch_add(1, Ordering::Relaxed));
    json!({
        "write": write,
        "file": file,
        "flow": flow,
        "source": source,
        "parent": parent_hash,
        "hash": hash_content(source),
        "actor": actor,
        "ts": ts,
    })
}

/// A version `put_version_if` did not write, or cannot say it did.
#[derive(Debug)]
pub enum NotWritten {
    /// Not written, and it will not be: the bus refused the write.
    Refused(String),
    /// The bus did not answer the write, so it may have landed and been
    /// replaced since, or land still, later (ADR-0045 point 8). What the
    /// flow runs now does not say whether the change ran or will run.
    Unanswered(String),
}

impl std::fmt::Display for NotWritten {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotWritten::Refused(why) | NotWritten::Unanswered(why) => f.write_str(why),
        }
    }
}

impl From<NotWritten> for String {
    fn from(not: NotWritten) -> String {
        not.to_string()
    }
}

/// An error met before a write, or instead of one: nothing was written.
impl From<String> for NotWritten {
    fn from(why: String) -> NotWritten {
        NotWritten::Refused(why)
    }
}

impl From<&str> for NotWritten {
    fn from(why: &str) -> NotWritten {
        NotWritten::Refused(why.to_string())
    }
}

/// Publish a version's `record` only over the entry `expected` names, the
/// revision under the file's key when the source it replaces was read (None:
/// there was none). Of two writes made against one read, a promote's or an
/// approval's, on one instance or two, one is written and the other refused
/// with why (ADR-0045 point 6). A write that did not come back written is
/// read back: when the key holds the record, the write landed and its answer
/// was lost, and it is written. Otherwise a write the bus refused says what
/// the key holds: the entry read, when the bus did not take it; nothing, when
/// the entry read was evicted; another entry, when another write came first.
/// A write the bus did not answer is `Unanswered`, whatever the key holds:
/// a write still on its way can land after the read.
pub fn put_version_if<S: Store + ?Sized>(store: &S, record: &Value, expected: Option<u64>) -> Result<u64, NotWritten> {
    let file = record["file"].as_str().ok_or_else(|| NotWritten::Refused("a version names its file".into()))?;
    let (key, value) = (key_for(file), record.to_string());
    let unwritten = match store.put_if(&key, value.as_bytes(), expected) {
        Ok(revision) => return Ok(revision),
        Err(unwritten) => unwritten,
    };
    let refused = &unwritten.error;
    let read = store.last(&key);
    // it landed, and its answer was lost
    if let Ok(Some((Some(now), revision))) = &read {
        if now == value.as_bytes() {
            return Ok(*revision);
        }
    }
    if !unwritten.answered {
        let unread = read.as_ref().err().map(|e| format!("; its key could not be read: {e}")).unwrap_or_default();
        return Err(NotWritten::Unanswered(format!(
            "the bus did not answer the write of the version of {file} ({refused}{unread}): the version \
             may be written still, later, or have been written and replaced since"
        )));
    }
    Err(NotWritten::Refused(match read {
        Ok(Some((_, revision))) if Some(revision) == expected => format!(
            "the bus did not take the version of {file}, and its entry is as it was read: nothing \
             was written ({refused})"
        ),
        Ok(Some((None, _))) if expected.is_some() => format!(
            "the version of {file} the change was read against is gone: the runtime \
             evicted it, a version whose file a deploy changed, and the flow runs its file. Nothing \
             was written ({refused})"
        ),
        Ok(Some(_)) => format!(
            "the version of {file} changed since the source it replaces was read, a promote or an \
             approval on this instance or another: nothing was written ({refused})"
        ),
        Ok(None) => format!("the bus did not take the version of {file}: nothing was written ({refused})"),
        Err(e) => format!(
            "the bus did not take the version of {file}: nothing was written ({refused}). What its key \
             holds could not be read ({e})"
        ),
    }))
}

/// What `resolve_source` found.
pub enum Outcome {
    /// No overlay: the file runs.
    Baseline,
    /// The overlay forked from this file: it runs.
    Overlay,
    /// An overlay forked from another version of the file, read at `revision`:
    /// the file runs, and only the version watch evicts it (`evict`).
    Stale { parent: String, baseline: String, revision: u64 },
}

/// Recent overlay evictions, newest last, capped — the panel reads these to show
/// a banner ("your live promote was superseded by a deploy"). In memory: an
/// eviction is a transient operator signal, not durable state.
static EVICTIONS: OnceLock<Mutex<Vec<Value>>> = OnceLock::new();

fn note_eviction(note: Value) {
    let mut v = EVICTIONS.get_or_init(|| Mutex::new(Vec::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    v.push(note);
    while v.len() > 50 {
        v.remove(0);
    }
}

/// The recent evictions, for the panel banner.
pub fn recent_evictions() -> Vec<Value> {
    EVICTIONS
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// The EFFECTIVE source of a flow's file as the bucket holds it now: its
/// overlay if it forked from this baseline, else the baseline. A stale overlay
/// (the baseline moved since the promote) is left where it is: reading changes
/// nothing, and `Stale` says what an eviction needs.
/// With it the revision of the entry under the file's key, which a write that
/// replaces that source expects (`put_version_if`): None when there was none.
/// One read gives all. `file` is the flow's path from the root, as `key_for`
/// takes it.
pub fn resolve_source_at<S: Store + ?Sized>(
    store: &S,
    file: &str,
    baseline: &str,
) -> Result<(String, Outcome, Option<u64>), String> {
    let read = entry_of(store, file)?;
    let at = read.as_ref().map(|(_, revision)| *revision);
    let Some((record, revision)) = read.and_then(|(record, revision)| Some((record?, revision))) else {
        return Ok((baseline.to_string(), Outcome::Baseline, at));
    };
    let (source, outcome) = resolved(&record, revision, baseline);
    Ok((source, outcome, at))
}

/// What became of the change a claim carries, written as a version of a
/// flow's file (ADR-0045 point 8): the sweep reads it once the claim outlived
/// its life, its approval gone or stuck (`landed`).
#[derive(Debug, PartialEq, Eq)]
pub enum Landed {
    /// The flow runs it.
    Runs,
    /// It was written over the write the approval read, and replaced since.
    Replaced,
    /// It was not written, and it cannot be any more: the key's last write is
    /// not the one the approval read, and a write that expects that one is
    /// refused. `fence` names the write that came after the one the approval
    /// read when a sweep wrote it as a fence, and `fenced` says that this
    /// sweep did.
    Not { fence: Option<String>, fenced: bool },
}

/// Whether the change a claim carries, the source whose hash is `applies`,
/// was written as the version of `file` over the key's write the approval
/// read, `version_at` (None: the key held none), and whether it can be
/// still. What the flow runs says first, then the key's history after
/// `version_at`. While the key's last write is still `version_at`, a write
/// the approval sent may land later, so the sweep fences it: it writes the
/// key over `version_at` itself, the value as it is or a delete marker where
/// there is none, and the approval's write, which expects `version_at`, is
/// refused from then on. The fence carries its name, `fence`, and is named
/// in the audit before it is written: `name` writes that record, given the
/// key, and when it fails nothing is written. Where the key moved past
/// `version_at`, the write after it is read: when a sweep wrote it as a
/// fence, this one or one that stopped before it recorded the claim's
/// outcome, its name says so. A fence refused means that another write came
/// first, and the key is read again. An error when a read fails, the audit
/// refuses the fence's record or the fence gets no answer: the claim waits
/// for the next sweep.
pub fn landed<S: Store + ?Sized>(
    store: &S,
    file: &str,
    baseline: &str,
    applies: &str,
    version_at: Option<u64>,
    fence: &str,
    name: &mut dyn FnMut(&str) -> Result<(), String>,
) -> Result<Landed, String> {
    let key = key_for(file);
    let mut named = false;
    for _ in 0..3 {
        let last = store.last(&key).map_err(|e| format!("the version of {file} could not be read: {e}"))?;
        let runs = match &last {
            Some((value, revision)) => match overlay_record(value.as_deref(), file) {
                Some(record) => resolved(&record, *revision, baseline).0,
                None => baseline.to_string(),
            },
            None => baseline.to_string(),
        };
        if hash_content(&runs) == applies {
            return Ok(Landed::Runs);
        }
        let history = store.history(&key).map_err(|e| format!("the versions of {file} could not be read: {e}"))?;
        let after = version_at.unwrap_or(0);
        let written = history.iter().any(|(value, revision)| {
            *revision > after
                && overlay_record(value.as_deref(), file).is_some_and(|record| record["hash"].as_str() == Some(applies))
        });
        if written {
            return Ok(Landed::Replaced);
        }
        let at = last.as_ref().map(|(_, revision)| *revision);
        if at != version_at {
            let found = store
                .fence_after(&key, version_at)
                .map_err(|e| format!("the write of {file} after the one the approval read could not be read: {e}"))?;
            return Ok(Landed::Not { fence: found, fenced: false });
        }
        // named in the audit before it is written, once
        if !named {
            name(&key)?;
            named = true;
        }
        let value = match &last {
            Some((Some(value), _)) => Some(value.as_slice()),
            _ => None,
        };
        match store.fence_if(&key, value, at, fence) {
            Ok(()) => return Ok(Landed::Not { fence: Some(fence.to_string()), fenced: true }),
            // another write came first: read again
            Err(unwritten) if unwritten.answered => continue,
            Err(unwritten) => {
                return Err(format!(
                    "the sweep wrote the version of {file} over the write the approval read, so that the \
                     approval's write is refused if it comes, and the bus did not answer ({})",
                    unwritten.error
                ))
            }
        }
    }
    Err(format!("the version of {file} changed each time the sweep read it"))
}

/// What an overlay `record`, read at `revision`, makes of a file whose
/// source is `baseline` (`resolve_source_at`).
fn resolved(record: &Value, revision: u64, baseline: &str) -> (String, Outcome) {
    let parent = record["parent"].as_str().unwrap_or("").to_string();
    let base_hash = hash_content(baseline);
    match record["source"].as_str() {
        // forked from exactly this baseline: it applies
        Some(source) if parent == base_hash => (source.to_string(), Outcome::Overlay),
        // the baseline moved under it (a deploy): git wins, and the
        // version waits until it is evicted
        _ => (baseline.to_string(), Outcome::Stale { parent, baseline: base_hash, revision }),
    }
}

/// How long an instance sees a version wait, without a break, before it
/// evicts it: in a deploy that replaces the instances one by one, the older
/// ones are gone by then.
const EVICT_AFTER: Duration = Duration::from_secs(600);

/// How long a version waits before it is evicted. Without a cluster there is
/// one instance and its file is the file: the version goes at once.
pub fn evict_after(clustered: bool) -> Duration {
    if clustered { EVICT_AFTER } else { Duration::ZERO }
}

/// Since when this instance has seen each file's version wait. Kept in memory:
/// a restart counts again.
#[derive(Default)]
pub struct Waiting(HashMap<String, (u64, Instant)>);

impl Waiting {
    /// Of the versions that wait at `now`, each by its file and revision,
    /// those that have waited for `after`. A file that is not among them, or
    /// has another version, counts from the start the next time.
    pub fn due(&mut self, waiting: Vec<(String, u64)>, now: Instant, after: Duration) -> Vec<(String, u64)> {
        let mut since = HashMap::new();
        let mut due = Vec::new();
        for (file, revision) in waiting {
            let first = match self.0.get(&file) {
                Some(&(seen, first)) if seen == revision => first,
                _ => now,
            };
            if now.duration_since(first) >= after {
                due.push((file.clone(), revision));
            }
            since.insert(file, (revision, first));
        }
        self.0 = since;
        due
    }
}

/// Each version the table holds: its file, its revision, and the second of
/// its write.
pub fn held_versions() -> Vec<(String, u64, u64)> {
    kept::read(|table| {
        let versions = table.iter().flatten().filter_map(|(key, held)| {
            let record = held.record.as_ref()?;
            let file = record["file"].as_str()?;
            let at = record["ts"].as_u64().unwrap_or(0);
            (takes_versions(file) && key_for(file) == *key).then(|| (file.to_string(), held.revision, at))
        });
        versions.collect()
    })
}

/// Of the versions `held`, those whose file is gone: it is not on the disk of
/// this instance, no unit of it `runs` the file, and it `had` it at the second
/// of the write. An instance that never got its files says nothing of the
/// versions others run.
pub fn orphaned(
    held: Vec<(String, u64, u64)>,
    on_disk: impl Fn(&str) -> bool,
    runs: &HashSet<String>,
    had: impl Fn(&str, u64) -> bool,
) -> Vec<(String, u64)> {
    let gone = held.into_iter().filter(|(file, _, at)| !on_disk(file) && !runs.contains(file) && had(file, *at));
    gone.map(|(file, revision, _)| (file, revision)).collect()
}

/// Evict a flow's stale overlay, which the version watch does once it has
/// waited (`Waiting`): a delete on the revision it read, so that of the
/// instances that find it stale one evicts it and writes the audit record, and a version promoted since
/// stays. The content stays in the bucket's history, re-promotable. True when
/// this call evicted it; the caller then audits it (ADR-0018).
pub fn evict<S: Store + ?Sized>(
    store: &S,
    file: &str,
    flow: &str,
    revision: u64,
    parent: &str,
    // the hash of the file deployed, None when the file is gone
    baseline: Option<&str>,
    ts: u64,
) -> bool {
    let key = key_for(file);
    if store.delete_if(&key, revision).is_err() {
        return false;
    }
    let instance = vejas_connector::lease::instance_id();
    let (reason, why) = evicted_as(baseline);
    eprintln!(
        "[vejas] overlay for {flow} EVICTED by instance {instance}: {why} \
         (overlay parent {parent}, current baseline {}); content kept in {} history",
        baseline.unwrap_or("none"),
        versions_bucket()
    );
    note_eviction(json!({
        "flow": flow, "file": file, "key": key, "reason": reason,
        "parent": parent, "baseline": baseline, "ts": ts, "instance": instance, "why": why,
    }));
    true
}

/// Delete the version of a file that `at` names, so that the flow runs its
/// file again: a rollback whose value is all the version had of its own. A
/// version written since stays. The content stays in the bucket's history.
/// The revision of the marker it leaves comes back, None where another write
/// came since or the bucket did not say: the watch does.
pub fn withdraw<S: Store + ?Sized>(store: &S, file: &str, at: u64) -> Result<Option<u64>, String> {
    let key = key_for(file);
    store.delete_if(&key, at).map_err(|e| {
        format!("the version of {file} could not be deleted, another may have been written since it was read ({e})")
    })?;
    let Ok(Some((None, revision))) = store.last(&key) else { return Ok(None) };
    saw(&key, held(None, revision));
    Ok(Some(revision))
}

/// An entry of the bucket that is not the overlay of the file its key names:
/// an overlay under a key of a release before 2026-12, which came from the
/// flow's name, or anything else no reader takes. No flow reads it, so the
/// version watch evicts it once, on the revision it read (`evict`'s rule), and
/// notes it. The note, for the audit, when this call evicted it.
pub fn evict_foreign<S: Store + ?Sized>(store: &S, key: &str, ts: u64) -> Option<Value> {
    if key == carry::COPIED {
        return None;
    }
    let (value, revision) = store.entry(key).ok()??;
    let record = serde_json::from_slice::<Value>(&value).unwrap_or(Value::Null);
    if record["file"].as_str().is_some_and(|file| key_for(file) == key) {
        return None;
    }
    store.delete_if(key, revision).ok()?;
    let note = json!({
        "flow": record["flow"], "key": key, "reason": "changeover",
        "parent": record["parent"], "ts": ts,
    });
    eprintln!(
        "[vejas] {bucket} entry {key} EVICTED — it is stored under a key of an \
         earlier release; its flow runs its file, content kept in {bucket} history",
        bucket = versions_bucket()
    );
    note_eviction(note.clone());
    Some(note)
}

// ───────────────────────── what a flow runs ─────────────────────────

/// Why a version waits, and why it is evicted.
const OTHER_FILE: &str = "made from another file than the one deployed";

/// The reason and the words of the eviction of a version, by the hash of the
/// file deployed, None when the file is gone.
pub fn evicted_as(baseline: Option<&str>) -> (&'static str, &'static str) {
    match baseline {
        Some(_) => ("superseded", OTHER_FILE),
        None => ("file-gone", "its file is gone: a renamed file runs its own values"),
    }
}

/// Why a reader in a cluster is given no version of any flow: the watch of
/// the versions has not yet given what the bucket holds.
pub const NOT_READ: &str = "the versions of the flows have not been read yet: the bus has not answered";

/// The last write of a key, as the watch of the versions saw it.
pub struct Held {
    record: Option<Value>,
    revision: u64,
}

/// The entries of the table, by key.
pub type Entries = HashMap<String, Arc<Held>>;

/// A key's last write: its value, None for a delete marker.
pub fn held(value: Option<&[u8]>, revision: u64) -> Arc<Held> {
    let record = value.and_then(|value| serde_json::from_slice(value).ok());
    Arc::new(Held { record, revision })
}

/// The process's table, None until the watch has once given all the bucket
/// holds, and whether this is a cluster. A test has its own, by thread.
#[cfg(not(test))]
mod kept {
    use std::sync::{PoisonError, RwLock};

    static TABLE: RwLock<Option<super::Entries>> = RwLock::new(None);

    pub fn clustered() -> bool {
        crate::cluster::clustered()
    }
    pub fn read<T>(with: impl FnOnce(&Option<super::Entries>) -> T) -> T {
        with(&TABLE.read().unwrap_or_else(PoisonError::into_inner))
    }
    pub fn write<T>(with: impl FnOnce(&mut Option<super::Entries>) -> T) -> T {
        with(&mut TABLE.write().unwrap_or_else(PoisonError::into_inner))
    }
}

#[cfg(test)]
pub mod kept {
    use std::cell::{Cell, RefCell};

    thread_local! {
        static TABLE: RefCell<Option<super::Entries>> = const { RefCell::new(None) };
        static CLUSTERED: Cell<bool> = const { Cell::new(false) };
    }

    pub fn set_clustered(yes: bool) {
        CLUSTERED.set(yes);
    }
    pub fn clustered() -> bool {
        CLUSTERED.get() || crate::cluster::clustered()
    }
    pub fn read<T>(with: impl FnOnce(&Option<super::Entries>) -> T) -> T {
        TABLE.with_borrow(with)
    }
    pub fn write<T>(with: impl FnOnce(&mut Option<super::Entries>) -> T) -> T {
        TABLE.with_borrow_mut(with)
    }
}

/// The watch has given all the bucket held as it opened: the table is that,
/// and nothing of what it was before.
pub fn filled(entries: Entries) {
    kept::write(|table| *table = Some(entries));
}

/// Whether the watch has given the bucket once.
pub fn is_filled() -> bool {
    kept::read(Option::is_some)
}

/// A write of a key since. Before the table is filled there is none to feed.
/// The later of two writes stays: `wrote` can come after the watch gave that
/// write and one that followed it.
pub fn saw(key: &str, held: Arc<Held>) {
    kept::write(|table| {
        if let Some(entries) = table {
            if entries.get(key).is_none_or(|kept| kept.revision < held.revision) {
                entries.insert(key.to_string(), held);
            }
        }
    });
}

/// A version this process wrote: its own readers have it before the watch
/// says so.
pub fn wrote(file: &str, record: &Value, revision: u64) {
    saw(&key_for(file), Arc::new(Held { record: Some(record.clone()), revision }));
}

/// Whether the versions can be said: always without a cluster, and in one
/// once the table is filled. It stays so.
///
/// Without a cluster a table not filled yet is no version: the file, as a
/// unit's attempt does when it cannot read.
pub fn answers() -> Result<(), String> {
    if kept::clustered() && kept::read(Option::is_none) {
        return Err(NOT_READ.into());
    }
    Ok(())
}

fn held_of(key: &str) -> Result<Option<Arc<Held>>, String> {
    kept::read(|table| match table {
        Some(entries) => Ok(entries.get(key).cloned()),
        None if kept::clustered() => Err(NOT_READ.into()),
        None => Ok(None),
    })
}

/// Whether a flow runs a version, read from the bucket, which whoever writes
/// the flow reads: a write of its file would end that version. When the store
/// cannot be opened or read, what the table holds says; a table not filled
/// says no.
pub fn runs_version<S: Store + ?Sized>(store: Result<&S, String>, root: &Path, file: &str, baseline: &str) -> bool {
    if !takes_versions(file) {
        return false;
    }
    match store.and_then(|store| resolve_source_at(store, file, baseline)) {
        Ok((_, outcome, _)) => matches!(outcome, Outcome::Overlay),
        Err(_) => effective(root, file).is_ok_and(|runs| runs.version.is_some()),
    }
}

/// A version of a flow, as a reader is told of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub revision: u64,
    pub promoted_at: u64,
    pub actor: String,
}

impl Version {
    /// What `/surface` and `/topology` say of it, `by` left out of a public
    /// page (ADR-0041).
    pub fn shown(version: Option<&Version>, public: bool) -> Value {
        let Some(version) = version else { return Value::Null };
        let mut shown = json!({"revision": version.revision, "promoted_at": version.promoted_at});
        if !public {
            shown["by"] = json!(version.actor);
        }
        shown
    }
}

/// What a flow's file runs.
pub struct Effective {
    pub source: String,
    /// The version that runs, forked from this file.
    pub version: Option<Version>,
    /// A version made from another file: it does not run here, and is said,
    /// not taken.
    pub waits: Option<Version>,
}

impl Effective {
    fn file(source: String) -> Effective {
        Effective { source, version: None, waits: None }
    }
}

/// What the entry `held` of a flow's file makes of `baseline`, the file's
/// source.
fn over(held: Option<&Held>, file: &str, baseline: String) -> Effective {
    let record = held.and_then(|held| Some((held.record.as_ref()?, held.revision)));
    let Some((record, revision)) = record.filter(|(record, _)| record["file"].as_str() == Some(file)) else {
        return Effective::file(baseline);
    };
    let version = Version {
        revision,
        promoted_at: record["ts"].as_u64().unwrap_or(0),
        actor: record["actor"].as_str().unwrap_or("").to_string(),
    };
    match resolved(record, revision, &baseline) {
        (source, Outcome::Overlay) => Effective { source, version: Some(version), waits: None },
        _ => Effective { source: baseline, version: None, waits: Some(version) },
    }
}

/// Whether a path from the root is a flow's, the one kind a version runs for:
/// a service is read from its file, and a connector reads its manifest.
fn takes_versions(file: &str) -> bool {
    crate::files::in_unit_dir(Path::new(file), "flows")
}

/// What `file`, a path from `root`, runs: the version whose parent is this
/// file, or the file. An error when the file cannot be read, or in a cluster
/// whose table is not filled (`NOT_READ`): nobody there falls back to the file.
pub fn effective(root: &Path, file: &str) -> Result<Effective, String> {
    let baseline = std::fs::read_to_string(root.join(file)).map_err(|e| e.to_string())?;
    if !takes_versions(file) {
        return Ok(Effective::file(baseline));
    }
    let held = held_of(&key_for(file))?;
    Ok(over(held.as_deref(), file, baseline))
}

/// A source that runs, parsed.
pub struct Running {
    pub src: String,
    pub prog: Result<Arc<vjs::Program>, String>,
    pub version: Option<Version>,
    pub waits: Option<Version>,
}

impl Running {
    fn of(effective: Effective) -> Arc<Running> {
        let prog = vjs::parse(&effective.source).map(Arc::new);
        Arc::new(Running { src: effective.source, prog, version: effective.version, waits: effective.waits })
    }
}

/// The version a flow runs and the one that waits, for a list of the units: a
/// file is read only when the table holds an entry for it.
pub fn said_of(root: &Path, path: &Path) -> Result<(Option<Version>, Option<Version>), String> {
    let Some(file) = crate::files::unit_rel(root, path).filter(|file| takes_versions(file)) else {
        return Ok((None, None));
    };
    if held_of(&key_for(&file))?.is_none() {
        return Ok((None, None));
    }
    running(root, path).map(|flow| (flow.version.clone(), flow.waits.clone()))
}

/// [`said_of`] for a flow that runs `text`, whatever its file holds now.
pub fn said_over(root: &Path, path: &Path, text: &str) -> Result<(Option<Version>, Option<Version>), String> {
    let Some(file) = crate::files::unit_rel(root, path).filter(|file| takes_versions(file)) else {
        return Ok((None, None));
    };
    let Some(held) = held_of(&key_for(&file))? else { return Ok((None, None)) };
    let said = over(Some(&held), &file, text.to_string());
    Ok((said.version, said.waits))
}

/// Whether a version made from the file whose hash is `parent` is one to
/// evict: it was made neither from the text the flow runs nor from its file.
/// An instance that has the version's file and has not reloaded it yet takes
/// the version from nobody.
pub fn superseded(parent: &str, runs: &str, on_file: &str) -> bool {
    parent != hash_content(runs) && parent != hash_content(on_file)
}

/// A file as it is, whatever runs: git's side.
pub fn on_file(path: &Path) -> Result<Arc<Running>, String> {
    let source = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    Ok(Running::of(Effective::file(source)))
}

/// What tells that a file changed: its time, size and inode.
type Stamp = (Option<SystemTime>, u64, u64);

fn stamp(path: &Path) -> Result<Stamp, String> {
    let meta = std::fs::metadata(path).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&meta);
    #[cfg(not(unix))]
    let inode = 0;
    Ok((meta.modified().ok(), meta.len(), inode))
}

/// Whether a file's stamp tells it from the next write: two writes of one
/// length within the clock's grain leave the same one, so a file written in
/// the last two seconds, or ahead of the clock, is not settled.
fn settled(stamp: &Stamp) -> bool {
    stamp.0.and_then(|at| SystemTime::now().duration_since(at).ok()).is_some_and(|age| age > Duration::from_secs(2))
}

/// What was parsed for a flow's file, for the file's stamp and the entry of
/// the table.
struct Parsed {
    stamp: Stamp,
    key: String,
    held: Option<Arc<Held>>,
    table: Arc<crate::configured::Table>,
    running: Arc<Running>,
}

/// `effective`, parsed, for the file at `path` under `root`. What is parsed of
/// a flow is kept once its file is settled, and parsed again only when the
/// file or its entry changed.
pub fn running(root: &Path, path: &Path) -> Result<Arc<Running>, String> {
    let file = crate::files::unit_rel(root, path).filter(|file| takes_versions(file));
    let Some(file) = file else { return on_file(path) };
    static PARSED: OnceLock<Mutex<HashMap<PathBuf, Parsed>>> = OnceLock::new();
    let lock = || PARSED.get_or_init(Default::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let stamp = stamp(path)?;
    // and again when the values of the environment were read again
    let table = crate::configured::current();
    let (key, held) = match lock().get(path) {
        Some(parsed) => {
            let held = held_of(&parsed.key)?;
            let same = held.as_ref().map(Arc::as_ptr) == parsed.held.as_ref().map(Arc::as_ptr);
            if parsed.stamp == stamp && same && Arc::ptr_eq(&parsed.table, &table) {
                return Ok(parsed.running.clone());
            }
            (parsed.key.clone(), held)
        }
        None => {
            let key = key_for(&file);
            let held = held_of(&key)?;
            (key, held)
        }
    };
    let baseline = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let running = Running::of(over(held.as_deref(), &file, baseline));
    if settled(&stamp) {
        lock().insert(path.to_path_buf(), Parsed { stamp, key, held, table, running: running.clone() });
    }
    Ok(running)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    /// A bucket in memory: each write takes the next revision, a delete leaves
    /// a marker, and a write or a delete on a revision that is not the key's
    /// last is refused, as JetStream does.
    #[derive(Default)]
    struct Bucket {
        /// Every write, oldest first: its key, its value (None: a delete
        /// marker) and its revision.
        log: RefCell<Vec<(String, Option<Vec<u8>>, u64)>>,
        last: Cell<u64>,
        deleted: RefCell<Vec<String>>,
        /// The next read of a key's history fails.
        fail_history: Cell<bool>,
        /// A write that lands just before the next compare-and-set: another
        /// instance's, or an approval's that was on its way.
        lands_first: RefCell<Option<(String, Vec<u8>)>>,
        /// The next compare-and-set lands, and its answer is lost.
        lose_answer: Cell<bool>,
        /// The next compare-and-set is refused, as a full bucket refuses it.
        refuse: Cell<bool>,
        /// The next compare-and-set gets no answer, and has not landed yet.
        unanswered: Cell<bool>,
        /// The next read fails, as a read the bus does not answer.
        fail_read: Cell<bool>,
        /// The name each fence carries, by its revision.
        names: RefCell<std::collections::HashMap<u64, String>>,
        /// The next read of the write after a revision fails.
        fail_after: Cell<bool>,
    }

    impl Bucket {
        fn write(&self, key: &str, value: Option<&[u8]>) -> u64 {
            self.last.set(self.last.get() + 1);
            self.log.borrow_mut().push((key.to_string(), value.map(<[u8]>::to_vec), self.last.get()));
            self.last.get()
        }

        fn last_of(&self, key: &str) -> Option<(Option<Vec<u8>>, u64)> {
            self.log.borrow().iter().rev().find(|(k, _, _)| k == key).map(|(_, value, revision)| (value.clone(), *revision))
        }

        /// A compare-and-set of a value, or of a marker (None), as the knobs
        /// say, carrying `name` when it is a fence: a name travels with its
        /// write, whose answer may be lost.
        fn cas(&self, key: &str, value: Option<&[u8]>, expected: Option<u64>, name: Option<&str>) -> Result<u64, bus::KvUnwritten> {
            let not = |error: &str, answered| bus::KvUnwritten { error: error.into(), answered };
            if let Some((key, value)) = self.lands_first.borrow_mut().take() {
                self.write(&key, Some(&value));
            }
            if self.refuse.replace(false) {
                return Err(not("maximum bytes exceeded", true));
            }
            if self.unanswered.replace(false) {
                return Err(not("timed out", false));
            }
            if self.last_of(key).map(|(_, last)| last) != expected {
                return Err(not("wrong last sequence", true));
            }
            let written = self.write(key, value);
            if let Some(name) = name {
                self.names.borrow_mut().insert(written, name.to_string());
            }
            if self.lose_answer.replace(false) {
                return Err(not("timed out", false));
            }
            Ok(written)
        }
    }

    impl Store for Bucket {
        fn entry(&self, key: &str) -> Result<Option<(Vec<u8>, u64)>, String> {
            Ok(self.last(key)?.and_then(|(value, revision)| Some((value?, revision))))
        }

        fn last(&self, key: &str) -> Result<Option<(Option<Vec<u8>>, u64)>, String> {
            if self.fail_read.replace(false) {
                return Err("timed out".into());
            }
            Ok(self.last_of(key))
        }

        fn history(&self, key: &str) -> Result<Vec<(Option<Vec<u8>>, u64)>, String> {
            if self.fail_history.replace(false) {
                return Err("timed out".into());
            }
            let log = self.log.borrow();
            Ok(log.iter().filter(|(k, _, _)| k == key).map(|(_, value, revision)| (value.clone(), *revision)).collect())
        }

        fn put(&self, key: &str, value: &str) -> Result<u64, String> {
            Ok(self.write(key, Some(value.as_bytes())))
        }

        fn put_if(&self, key: &str, value: &[u8], expected: Option<u64>) -> Result<u64, bus::KvUnwritten> {
            self.cas(key, Some(value), expected, None)
        }

        fn delete_if(&self, key: &str, revision: u64) -> Result<(), String> {
            match self.last_of(key) {
                Some((_, last)) if last == revision => {
                    self.write(key, None);
                    self.deleted.borrow_mut().push(key.to_string());
                    Ok(())
                }
                _ => Err("wrong last sequence".into()),
            }
        }

        fn fence_if(&self, key: &str, value: Option<&[u8]>, expected: Option<u64>, name: &str) -> Result<(), bus::KvUnwritten> {
            self.cas(key, value, expected, Some(name)).map(|_| ())
        }

        fn fence_after(&self, key: &str, revision: Option<u64>) -> Result<Option<String>, String> {
            if self.fail_after.replace(false) {
                return Err("timed out".into());
            }
            let log = self.log.borrow();
            let next = log.iter().find(|(k, _, written)| k == key && *written > revision.unwrap_or(0));
            Ok(next.and_then(|(_, _, written)| self.names.borrow().get(written).cloned()))
        }
    }

    fn resolve_source(store: Option<&Bucket>, file: &str, baseline: &str) -> (String, Outcome) {
        match store {
            Some(store) => {
                let (source, outcome, _) = resolve_source_at(store, file, baseline).unwrap();
                (source, outcome)
            }
            None => (baseline.to_string(), Outcome::Baseline),
        }
    }

    const ROUTE: &str = "flows/route.vjs";
    const V1: &str = "source \"vx.in\"\nLEVEL = 1\n";
    const PROMOTED: &str = "source \"vx.in\"\nLEVEL = 2\n";
    const V5: &str = "source \"vx.in\"\nLEVEL = 5\n";

    fn level_of(source: &str) -> &str {
        source.rsplit("LEVEL = ").next().unwrap().trim()
    }

    #[test]
    fn of_two_writes_of_one_source_over_one_read_the_second_is_refused() {
        let store = Bucket::default();
        let record = || version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "rollback:panel", 1);
        assert!(put_version_if(&store, &record(), None).is_ok());
        assert!(matches!(put_version_if(&store, &record(), None), Err(NotWritten::Refused(_))));
    }

    #[test]
    fn a_version_is_due_once_it_has_waited_without_a_break() {
        let (mut waiting, start, after) = (Waiting::default(), Instant::now(), Duration::from_secs(10));
        let mut at = |secs, seen: &[(&str, u64)]| {
            let seen = seen.iter().map(|(file, revision)| (file.to_string(), *revision)).collect();
            let due = waiting.due(seen, start + Duration::from_secs(secs), after);
            due.into_iter().map(|(file, _)| file).collect::<Vec<_>>()
        };
        assert!(at(0, &[("a", 1), ("b", 2)]).is_empty());
        assert!(at(9, &[("a", 1), ("b", 2)]).is_empty());
        // b stopped waiting, and another version of a counts on its own
        assert_eq!(at(10, &[("a", 1)]), ["a"]);
        assert!(at(11, &[("a", 3), ("b", 2)]).is_empty());
        assert!(at(20, &[("a", 3), ("b", 2)]).is_empty());
        assert_eq!(at(21, &[("a", 3), ("b", 2)]), ["a", "b"]);
        // without a cluster, at once
        assert_eq!((evict_after(true), evict_after(false)), (Duration::from_secs(600), Duration::ZERO));
        assert_eq!(Waiting::default().due(vec![("a".into(), 1)], start, evict_after(false)).len(), 1);
    }

    #[test]
    fn a_version_written_against_a_read_is_refused_once_another_came() {
        let store = Bucket::default();
        // no entry: of two writes made against that read, one is written
        let (_, _, at) = resolve_source_at(&store, ROUTE, V1).unwrap();
        assert_eq!(at, None);
        let two = version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1);
        let three = version_record(ROUTE, "flow:route", "source \"vx.in\"\nLEVEL = 3\n", &hash_content(V1), "panel", 1);
        put_version_if(&store, &two, at).unwrap();
        let refused = put_version_if(&store, &three, at).unwrap_err();
        assert!(matches!(refused, NotWritten::Refused(_)), "{refused}");
        assert!(refused.to_string().contains("changed since the source it replaces was read"), "{refused}");
        let (source, outcome, at) = resolve_source_at(&store, ROUTE, V1).unwrap();
        assert_eq!(level_of(&source), "2");
        assert!(matches!(outcome, Outcome::Overlay));
        // over the entry read: written, and a write against the older read is not
        put_version_if(&store, &three, at).unwrap();
        assert!(put_version_if(&store, &two, at).is_err());
        assert_eq!(level_of(&resolve_source(Some(&store), ROUTE, V1).0), "3");
        // a stale overlay is an entry too: a write expects its revision
        let (source, outcome, stale) = resolve_source_at(&store, ROUTE, V5).unwrap();
        assert_eq!(level_of(&source), "5");
        assert!(matches!(outcome, Outcome::Stale { .. }));
        assert!(put_version_if(&store, &two, None).is_err());
        put_version_if(&store, &two, stale).unwrap();
    }

    #[test]
    fn a_version_write_refused_is_read_back_and_says_why() {
        let store = Bucket::default();
        let two = version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1);
        // it landed, and its answer was lost: it is written
        store.lose_answer.set(true);
        let at = put_version_if(&store, &two, None).unwrap();
        assert_eq!(store.entry(&key_for(ROUTE)).unwrap().map(|(_, revision)| revision), Some(at));
        // the bus refused it: the entry is as it was read
        let three = version_record(ROUTE, "flow:route", "source \"vx.in\"\nLEVEL = 3\n", &hash_content(V1), "panel", 2);
        store.refuse.set(true);
        let refused = put_version_if(&store, &three, Some(at)).unwrap_err().to_string();
        assert!(refused.contains("the bus did not take the version") && refused.contains("maximum bytes"), "{refused}");
        // a stale version, evicted since it was read: the reason names the eviction
        let (_, outcome, stale) = resolve_source_at(&store, ROUTE, V5).unwrap();
        assert!(matches!(outcome, Outcome::Stale { .. }));
        assert!(evict(&store, ROUTE, "flow:route", stale.unwrap(), "p", Some("b"), 3));
        let five = version_record(ROUTE, "flow:route", "source \"vx.in\"\nLEVEL = 6\n", &hash_content(V5), "panel", 3);
        let gone = put_version_if(&store, &five, stale).unwrap_err().to_string();
        assert!(gone.contains("is gone: the runtime evicted it"), "{gone}");
        assert!(store.entry(&key_for(ROUTE)).unwrap().is_none(), "nothing was written");
    }

    #[test]
    fn a_version_write_the_bus_did_not_answer_is_not_known_whatever_its_key_holds() {
        let store = Bucket::default();
        let key = key_for(ROUTE);
        let level = |n: u32| version_record(ROUTE, "flow:route", &format!("source \"vx.in\"\nLEVEL = {n}\n"), &hash_content(V1), "panel", 1);
        let unanswered = |got: Result<u64, NotWritten>| matches!(got, Err(NotWritten::Unanswered(_)));
        // no entry, and none read back
        store.unanswered.set(true);
        let late = put_version_if(&store, &level(2), None).unwrap_err();
        assert!(matches!(late, NotWritten::Unanswered(_)) && late.to_string().contains("may be written still"), "{late}");
        // which is what happens next: it lands after the read
        let at = store.put(&key, &level(2).to_string()).unwrap();
        // an entry, read back as it was read
        store.unanswered.set(true);
        assert!(unanswered(put_version_if(&store, &level(3), Some(at))));
        // another write came since: this one may have landed before it
        let since = store.put(&key, &level(4).to_string()).unwrap();
        store.unanswered.set(true);
        assert!(unanswered(put_version_if(&store, &level(3), Some(at))));
        // the read back fails
        store.unanswered.set(true);
        store.fail_read.set(true);
        let unread = put_version_if(&store, &level(3), Some(since)).unwrap_err();
        assert!(matches!(unread, NotWritten::Unanswered(_)) && unread.to_string().contains("could not be read"), "{unread}");
        // answered, a refusal is a refusal whatever the read back gives
        store.refuse.set(true);
        store.fail_read.set(true);
        let refused = put_version_if(&store, &level(3), Some(since)).unwrap_err();
        assert!(matches!(refused, NotWritten::Refused(_)) && refused.to_string().contains("could not be read"), "{refused}");
        assert_eq!(level_of(&resolve_source(Some(&store), ROUTE, V1).0), "4", "nothing else was written");
    }

    #[test]
    fn what_runs_is_read_strictly() {
        let store = Bucket::default();
        let read = |baseline| resolve_source_at(&store, ROUTE, baseline).map(|read| read.0);
        assert_eq!(read(V1).unwrap(), V1, "no version: the file runs");
        let two = version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1);
        put_version_if(&store, &two, None).unwrap();
        assert_eq!(read(V1).unwrap(), PROMOTED);
        assert_eq!(read(V5).unwrap(), V5, "a stale version: the file runs");
        // a read that failed is not a file without a version: without a
        // cluster the file runs all the same
        store.fail_read.set(true);
        assert!(read(V1).unwrap_err().contains("could not be read"));
        store.fail_read.set(true);
        assert_eq!(read_or(read(V1), || V1.to_string()).unwrap(), V1);
        kept::set_clustered(true);
        store.fail_read.set(true);
        assert!(read_or(read(V1), || V1.to_string()).is_err());
    }

    #[test]
    fn a_cluster_runs_the_version_made_from_the_file_and_says_the_other() {
        let record = version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 7);
        let held = held(Some(record.to_string().as_bytes()), 3);
        let version = Version { revision: 3, promoted_at: 7, actor: "panel".into() };
        let runs = over(Some(&held), ROUTE, V1.into());
        assert_eq!((runs.source.as_str(), runs.version, runs.waits), (PROMOTED, Some(version.clone()), None));
        // made from another file: it waits, and the file runs
        let waits = over(Some(&held), ROUTE, V5.into());
        assert_eq!((waits.source.as_str(), waits.version, waits.waits), (V5, None, Some(version.clone())));
        // the record of another file, a delete marker, no entry: the file
        let none = [(Some(held.clone()), "flows/other.vjs"), (Some(super::held(None, 4)), ROUTE), (None, ROUTE)];
        for (entry, file) in none {
            let got = over(entry.as_deref(), file, V1.into());
            assert_eq!((got.source.as_str(), got.version, got.waits), (V1, None, None));
        }
        assert_eq!(Version::shown(Some(&version), false), json!({"revision": 3, "promoted_at": 7, "by": "panel"}));
        assert_eq!(Version::shown(Some(&version), true), json!({"revision": 3, "promoted_at": 7}));
        assert_eq!(Version::shown(None, false), Value::Null);
    }

    /// A project of one flow whose file is V1.
    fn project(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vejas-versions-{name}-{}", std::process::id()));
        std::fs::create_dir_all(root.join("flows")).unwrap();
        std::fs::write(root.join(ROUTE), V1).unwrap();
        root
    }

    /// The entry of ROUTE's key: a version forked from V1.
    fn entry_at(source: &str, revision: u64) -> Arc<Held> {
        let record = version_record(ROUTE, "flow:route", source, &hash_content(V1), "panel", 1);
        held(Some(record.to_string().as_bytes()), revision)
    }

    fn entries_of(source: &str, revision: u64) -> Entries {
        [(key_for(ROUTE), entry_at(source, revision))].into()
    }

    #[test]
    fn a_table_not_filled_gives_no_source_in_a_cluster_and_without_one_the_file() {
        let root = project("unread");
        let path = root.join(ROUTE);
        // no cluster: the file until the table is filled, then the version a
        // time in a cluster left, and nothing to wait for
        for (table, runs) in [(None, V1), (Some(entries_of(PROMOTED, 1)), PROMOTED)] {
            kept::write(|kept| *kept = table);
            assert!(answers().is_ok());
            assert_eq!(effective(&root, ROUTE).unwrap().source, runs);
            assert_eq!(running(&root, &path).unwrap().src, runs);
            assert_eq!(said_of(&root, &path).unwrap().0.is_some(), runs == PROMOTED);
        }
        kept::set_clustered(true);
        kept::write(|kept| *kept = None);
        assert_eq!(answers(), Err(NOT_READ.to_string()));
        assert_eq!(effective(&root, ROUTE).err().as_deref(), Some(NOT_READ));
        assert_eq!(running(&root, &path).err().as_deref(), Some(NOT_READ));
        // a write before the table is filled feeds nothing
        wrote(ROUTE, &version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1), 1);
        assert_eq!(answers(), Err(NOT_READ.to_string()));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_version_is_evicted_when_neither_what_runs_nor_the_file_is_its_parent() {
        let parent = hash_content(V1);
        for (runs, on_file, evicted) in [(V1, V1, false), (V1, PROMOTED, false), (PROMOTED, V1, false), (PROMOTED, PROMOTED, true)] {
            assert_eq!(superseded(&parent, runs, on_file), evicted, "runs {runs:?}, file {on_file:?}");
        }
    }

    #[test]
    fn a_version_is_orphaned_when_its_file_is_neither_on_the_disk_nor_run() {
        let held = ["flows/on.vjs", "flows/run.vjs", "flows/both.vjs", "flows/gone.vjs", "flows/theirs.vjs"].map(|file| (file.to_string(), 1, 7));
        let runs = ["flows/run.vjs", "flows/both.vjs"].map(String::from).into();
        let on_disk = |file: &str| ["flows/on.vjs", "flows/both.vjs"].contains(&file);
        let had = |file: &str, at: u64| file != "flows/theirs.vjs" && at == 7;
        assert_eq!(orphaned(held.to_vec(), on_disk, &runs, had), [("flows/gone.vjs".to_string(), 1)]);
    }

    #[test]
    fn the_later_of_two_writes_stays_in_the_table() {
        let root = project("later");
        filled(entries_of(PROMOTED, 4));
        // the write this process made, after the watch gave it and a later one
        wrote(ROUTE, &version_record(ROUTE, "flow:route", V5, &hash_content(V1), "panel", 1), 3);
        assert_eq!(effective(&root, ROUTE).unwrap().source, PROMOTED);
        saw(&key_for(ROUTE), entry_at(V5, 5));
        assert_eq!(effective(&root, ROUTE).unwrap().source, V5);
        // a bucket made again counts from 1: its whole table takes the place
        filled(entries_of(PROMOTED, 1));
        assert_eq!(effective(&root, ROUTE).unwrap().source, PROMOTED);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_direct_write_is_a_version_when_the_flow_runs_one() {
        let root = project("direct");
        let store = Bucket::default();
        let runs = |file, baseline| runs_version(Ok(&store), &root, file, baseline);
        assert!(!runs(ROUTE, V1), "no version");
        let two = version_record(ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1);
        put_version_if(&store, &two, None).unwrap();
        assert!(runs(ROUTE, V1));
        assert!(!runs(ROUTE, V5), "made from another file");
        assert!(!runs("services/route.vjs", V1), "no flow");
        // the bucket cannot be read, or opened: what the table holds says
        let unread = || {
            store.fail_read.set(true);
            runs(ROUTE, V1)
        };
        let unopened = || runs_version(Err::<&Bucket, _>("no bus".into()), &root, ROUTE, V1);
        for (table, holds) in [(None, false), (Some(Entries::new()), false), (Some(entries_of(PROMOTED, 1)), true)] {
            kept::write(|kept| *kept = table);
            assert_eq!((unread(), unopened()), (holds, holds));
        }
        std::fs::remove_dir_all(&root).ok();
    }

    /// The file's time set back, so that its stamp is settled.
    fn settle(path: &Path, secs: u64) {
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(secs)).unwrap();
    }

    #[test]
    fn what_is_parsed_is_kept_until_the_file_or_its_entry_changes() {
        let root = project("kept");
        let path = root.join(ROUTE);
        kept::set_clustered(true);
        filled(Entries::new());
        // a file just written, or ahead of the clock, is parsed by each reader
        let fresh = running(&root, &path).unwrap();
        assert!(!Arc::ptr_eq(&fresh, &running(&root, &path).unwrap()), "kept at once");
        let ahead = std::fs::File::options().write(true).open(&path).unwrap();
        ahead.set_modified(SystemTime::now() + Duration::from_secs(60)).unwrap();
        let early = running(&root, &path).unwrap();
        assert!(!Arc::ptr_eq(&early, &running(&root, &path).unwrap()), "kept a time ahead");
        settle(&path, 60);
        let first = running(&root, &path).unwrap();
        assert!(Arc::ptr_eq(&first, &running(&root, &path).unwrap()), "parsed twice");
        // a promote
        saw(&key_for(ROUTE), entry_at(PROMOTED, 5));
        let promoted = running(&root, &path).unwrap();
        assert_eq!((promoted.src.as_str(), promoted.version.as_ref().map(|v| v.revision)), (PROMOTED, Some(5)));
        assert!(Arc::ptr_eq(&promoted, &running(&root, &path).unwrap()), "parsed twice");
        // a bucket made again counts from 1: what it holds, nothing of the former
        filled(entries_of(V5, 1));
        assert_eq!(running(&root, &path).unwrap().src, V5);
        filled(Entries::new());
        assert_eq!(running(&root, &path).unwrap().src, V1);
        // a deploy: the version waits
        filled(entries_of(PROMOTED, 2));
        std::fs::write(&path, V5).unwrap();
        std::fs::write(&path, format!("{V5}\n")).unwrap();
        settle(&path, 30);
        let deployed = running(&root, &path).unwrap();
        assert_eq!(deployed.waits.as_ref().map(|v| v.revision), Some(2));
        assert_eq!(deployed.src, format!("{V5}\n"));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn reading_a_stale_overlay_changes_nothing() {
        let store = Bucket::default();
        put_version(&store, ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1).unwrap();
        let (source, outcome) = resolve_source(Some(&store), ROUTE, V1);
        assert_eq!(level_of(&source), "2");
        assert!(matches!(outcome, Outcome::Overlay));
        // a deploy moved the file: the file runs, and the overlay stays
        let (source, outcome) = resolve_source(Some(&store), ROUTE, V5);
        assert_eq!(level_of(&source), "5");
        let Outcome::Stale { parent, baseline, revision } = outcome else {
            panic!("a stale overlay reads as stale")
        };
        assert_eq!((parent, baseline, revision), (hash_content(V1), hash_content(V5), 1));
        assert!(store.deleted.borrow().is_empty(), "a reader deleted {:?}", store.deleted.borrow());
        assert!(get_version(&store, ROUTE).is_some());
        // no bucket, or nothing in it: the file
        assert_eq!(resolve_source(None, ROUTE, V5).0, V5);
        assert!(matches!(resolve_source(Some(&Bucket::default()), ROUTE, V5).1, Outcome::Baseline));
    }

    #[test]
    fn a_version_is_evicted_on_the_revision_read() {
        let store = Bucket::default();
        put_version(&store, ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 1).unwrap();
        let Outcome::Stale { parent, baseline, revision } = resolve_source(Some(&store), ROUTE, V5).1 else {
            panic!("stale")
        };
        // a version promoted on the new file since: the eviction leaves it
        put_version(&store, ROUTE, "flow:route", "source \"vx.in\"\nLEVEL = 6\n", &hash_content(V5), "panel", 2).unwrap();
        assert!(!evict(&store, ROUTE, "flow:route", revision, &parent, Some(&baseline), 3));
        let (source, outcome) = resolve_source(Some(&store), ROUTE, V5);
        assert_eq!(level_of(&source), "6");
        assert!(matches!(outcome, Outcome::Overlay));
        // stale again, read again: evicted once, noted once
        let Outcome::Stale { parent, baseline, revision } = resolve_source(Some(&store), ROUTE, V1).1 else {
            panic!("stale")
        };
        // (the notes are the process's, shared with the other tests: these
        // carry times of their own)
        assert!(evict(&store, ROUTE, "flow:route", revision, &parent, Some(&baseline), 4004));
        assert!(!evict(&store, ROUTE, "flow:route", revision, &parent, Some(&baseline), 4005), "a second instance finds it gone");
        assert!(get_version(&store, ROUTE).is_none());
        let notes = recent_evictions();
        let mine: Vec<&Value> = notes.iter().filter(|n| n["ts"] == 4004 || n["ts"] == 4005).collect();
        assert_eq!(mine.len(), 1, "{notes:?}");
        assert_eq!(
            (mine[0]["flow"].as_str(), mine[0]["file"].as_str(), mine[0]["reason"].as_str()),
            (Some("flow:route"), Some(ROUTE), Some("superseded"))
        );
    }

    #[test]
    fn two_files_never_share_a_key() {
        for (a, b) in [
            ("flows/a_b.vjs", "packages/a/flows/b.vjs"),
            ("flows/a.b.vjs", "flows/a_b.vjs"),
            ("flows/route.vjs", "flows/fixtures/route.json"),
            ("flows/route.vjs", "services/route.vjs"),
            ("flows/route.vjs", "packages/p/flows/route.vjs"),
        ] {
            assert_ne!(key_for(a), key_for(b), "{a} and {b}");
        }
        // a key a bucket takes, readable
        let key = key_for("packages/sh op/flows/\u{e9}.vjs");
        assert!(key.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'), "{key}");
        assert!(key_for(ROUTE).starts_with("flows_route_vjs_"));
        // a version of one file is not read for another
        let store = Bucket::default();
        put_version(&store, "flows/a_b.vjs", "flow:a_b", PROMOTED, &hash_content(V1), "panel", 1).unwrap();
        assert!(matches!(resolve_source(Some(&store), "packages/a/flows/b.vjs", V1).1, Outcome::Baseline));
        assert!(matches!(resolve_source(Some(&store), "flows/a_b.vjs", V1).1, Outcome::Overlay));
        // a record under a file's key that names another file is not its overlay
        let other = json!({"file": "flows/other.vjs", "flow": "flow:other", "source": PROMOTED, "parent": hash_content(V1)});
        store.put(&key_for(ROUTE), &other.to_string()).unwrap();
        assert!(matches!(resolve_source(Some(&store), ROUTE, V1).1, Outcome::Baseline));
    }

    #[test]
    fn the_changeover_evicts_what_no_file_names_once() {
        let store = Bucket::default();
        // an overlay of the release before, keyed by the flow's name
        let legacy = json!({"flow": "flow:route", "source": PROMOTED, "parent": hash_content(V1), "hash": "0", "actor": "panel", "ts": 1});
        store.put("flow_route", &legacy.to_string()).unwrap();
        put_version(&store, ROUTE, "flow:route", PROMOTED, &hash_content(V1), "panel", 2).unwrap();
        // a record whose file is not the one its key names
        let moved = json!({"file": "flows/other.vjs", "flow": "flow:other", "source": PROMOTED, "parent": hash_content(V1)});
        store.put("flows_moved_vjs_00000000", &moved.to_string()).unwrap();
        let note = evict_foreign(&store, "flow_route", 3).expect("the old key is evicted");
        assert_eq!(
            (note["flow"].as_str(), note["reason"].as_str(), note["key"].as_str()),
            (Some("flow:route"), Some("changeover"), Some("flow_route"))
        );
        assert!(evict_foreign(&store, "flow_route", 4).is_none(), "once");
        assert!(store.entry("flow_route").unwrap().is_none());
        assert!(evict_foreign(&store, "flows_moved_vjs_00000000", 5).is_some());
        // the overlay under its file's key stays, and still applies
        assert!(evict_foreign(&store, &key_for(ROUTE), 6).is_none());
        assert!(matches!(resolve_source(Some(&store), ROUTE, V1).1, Outcome::Overlay));
        assert!(recent_evictions().iter().any(|n| n["key"] == "flow_route" && n["reason"] == "changeover"));
    }

    /// A version of ROUTE forked from V1 whose source sets LEVEL to `n`.
    fn level(n: u32) -> Value {
        version_record(ROUTE, "flow:route", &format!("source \"vx.in\"\nLEVEL = {n}\n"), &hash_content(V1), "panel", 1)
    }

    /// What `landed` makes of a claim whose change sets LEVEL to `n`, read
    /// against `version_at`, by a sweep whose fence would be named `fence`,
    /// the audit taking its record.
    fn landed_named(store: &Bucket, n: u32, version_at: Option<u64>, fence: &str) -> Result<Landed, String> {
        landed(store, ROUTE, V1, level(n)["hash"].as_str().unwrap(), version_at, fence, &mut |_| Ok(()))
    }

    fn landed_of(store: &Bucket, n: u32, version_at: Option<u64>) -> Result<Landed, String> {
        landed_named(store, n, version_at, "f")
    }

    /// A fence that a sweep wrote, under `name`.
    fn fenced(name: &str) -> Landed {
        Landed::Not { fence: Some(name.into()), fenced: true }
    }

    #[test]
    fn a_deleted_key_takes_a_write_on_its_marker_only() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        let Outcome::Stale { revision, .. } = resolve_source(Some(&store), ROUTE, V5).1 else { panic!("stale") };
        assert!(evict(&store, ROUTE, "flow:route", revision, "p", Some("b"), 1));
        // the marker is the write the next one expects, and a read gives it
        let (source, outcome, marker) = resolve_source_at(&store, ROUTE, V1).unwrap();
        assert_eq!((source.as_str(), matches!(outcome, Outcome::Baseline)), (V1, true));
        assert!(marker.is_some_and(|marker| marker > at), "{marker:?}");
        assert!(put_version_if(&store, &level(3), None).is_err(), "a write that expects no write");
        put_version_if(&store, &level(3), marker).unwrap();
        assert_eq!(level_of(&resolve_source(Some(&store), ROUTE, V1).0), "3");
    }

    #[test]
    fn a_version_taken_away_gives_the_revision_a_read_then_finds() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        let gone = withdraw(&store, ROUTE, at).unwrap();
        assert!(gone.is_some_and(|gone| gone > at), "{gone:?}");
        assert_eq!(resolve_source_at(&store, ROUTE, V1).unwrap().2, gone);
        assert!(withdraw(&store, ROUTE, at).is_err(), "another write came since");
    }

    #[test]
    fn the_sweep_finds_a_change_that_runs_or_ran() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        // the claim's write landed: the flow runs it
        let mine = put_version_if(&store, &level(3), Some(at)).unwrap();
        assert_eq!(landed_of(&store, 3, Some(at)), Ok(Landed::Runs));
        // and was replaced since: its write is in the key's history
        put_version_if(&store, &level(4), Some(mine)).unwrap();
        assert_eq!(landed_of(&store, 3, Some(at)), Ok(Landed::Replaced));
        // the same change, written before the read the claim made: not the
        // claim's write, and nothing came after it
        let now = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        let before = store.log.borrow().len();
        assert_eq!(landed_of(&store, 2, Some(now)), Ok(fenced("f")));
        assert_eq!(store.log.borrow().len(), before + 1, "one fence");
        assert_eq!(level_of(&resolve_source(Some(&store), ROUTE, V1).0), "4", "the fence changes nothing that runs");
    }

    #[test]
    fn the_sweep_fences_the_write_a_claim_may_still_land() {
        // over a version: the same value, written again
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        assert_eq!(landed_of(&store, 3, Some(at)), Ok(fenced("f")));
        let late = put_version_if(&store, &level(3), Some(at)).unwrap_err();
        assert!(matches!(late, NotWritten::Refused(_)), "{late}");
        assert_eq!(level_of(&resolve_source(Some(&store), ROUTE, V1).0), "2");
        // over no write: a delete marker that expects none
        let store = Bucket::default();
        assert_eq!(landed_named(&store, 3, None, "f1"), Ok(fenced("f1")));
        assert!(put_version_if(&store, &level(3), None).is_err(), "the late write is refused");
        assert_eq!(resolve_source(Some(&store), ROUTE, V1).0, V1);
        // over a marker: another marker on its revision
        let at = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        assert_eq!(landed_named(&store, 3, Some(at), "f2"), Ok(fenced("f2")));
        assert!(put_version_if(&store, &level(3), Some(at)).is_err());
        // the key moved past the read: no write can land on it, the sweep
        // writes nothing, and names the fence that came after the read
        let before = store.log.borrow().len();
        assert_eq!(landed_named(&store, 3, Some(at), "f3"), Ok(Landed::Not { fence: Some("f2".into()), fenced: false }));
        assert_eq!(store.log.borrow().len(), before);
    }

    #[test]
    fn the_sweep_names_its_fence_in_the_audit_before_it_writes_it() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        let applies = level(3)["hash"].as_str().unwrap().to_string();
        // the audit refuses the record: nothing is written, and the claim waits
        let mut asked = Vec::new();
        let mut refuse = |key: &str| {
            asked.push(key.to_string());
            Err("the audit refused it".to_string())
        };
        let waits = landed(&store, ROUTE, V1, &applies, Some(at), "f1", &mut refuse).unwrap_err();
        assert!(waits.contains("the audit refused it"), "{waits}");
        assert_eq!(asked, vec![key_for(ROUTE)]);
        assert_eq!(store.last(&key_for(ROUTE)).unwrap().unwrap().1, at, "no fence");
        // the audit takes it: named once, before the fence, and the fence
        // carries the name
        let writes = store.log.borrow().len();
        let mut said = Vec::new();
        let mut take = |key: &str| {
            said.push((key.to_string(), store.log.borrow().len()));
            Ok(())
        };
        assert_eq!(landed(&store, ROUTE, V1, &applies, Some(at), "f2", &mut take), Ok(fenced("f2")));
        assert_eq!(said, vec![(key_for(ROUTE), writes)], "named before the fence was written");
        assert_eq!(store.fence_after(&key_for(ROUTE), Some(at)).unwrap().as_deref(), Some("f2"));
        // a fence refused, the key read again and fenced: still named once
        let at = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        store.refuse.set(true);
        let mut times = 0;
        let mut count = |_: &str| {
            times += 1;
            Ok(())
        };
        assert_eq!(landed(&store, ROUTE, V1, &applies, Some(at), "f3", &mut count), Ok(fenced("f3")));
        assert_eq!(times, 1);
        // nothing to fence: the change runs, or the key moved past the read
        let mut never = |_: &str| -> Result<(), String> { panic!("named with nothing to fence") };
        assert_eq!(landed(&store, ROUTE, V1, &level(2)["hash"].as_str().unwrap().to_string(), Some(at), "f4", &mut never), Ok(Landed::Runs));
        let moved = landed(&store, ROUTE, V1, &applies, Some(at - 1), "f5", &mut never);
        assert_eq!(moved, Ok(Landed::Not { fence: Some("f2".into()), fenced: false }));
    }

    #[test]
    fn a_fence_a_sweep_wrote_is_named_by_the_next_and_another_write_is_not() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        // a sweep fences, and stops before it records the claim's outcome:
        // the next one names that fence, and writes nothing
        assert_eq!(landed_named(&store, 3, Some(at), "first"), Ok(fenced("first")));
        let writes = store.log.borrow().len();
        assert_eq!(landed_named(&store, 3, Some(at), "next"), Ok(Landed::Not { fence: Some("first".into()), fenced: false }));
        assert_eq!(store.log.borrow().len(), writes);
        // whatever came after the fence, the write after the read is the fence
        let fence = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        put_version_if(&store, &level(4), Some(fence)).unwrap();
        assert_eq!(landed_named(&store, 3, Some(at), "later"), Ok(Landed::Not { fence: Some("first".into()), fenced: false }));
        // a fence whose answer was lost carries its name all the same
        let at = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        store.lose_answer.set(true);
        assert!(landed_named(&store, 3, Some(at), "lost").unwrap_err().contains("the bus did not answer"));
        assert_eq!(landed_named(&store, 3, Some(at), "after"), Ok(Landed::Not { fence: Some("lost".into()), fenced: false }));
        // a promote that came after the read is no fence, and names none
        let at = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        put_version_if(&store, &level(5), Some(at)).unwrap();
        assert_eq!(landed_named(&store, 3, Some(at), "f"), Ok(Landed::Not { fence: None, fenced: false }));
        // a read of the write after it that fails: the claim waits
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        put_version_if(&store, &level(5), Some(at)).unwrap();
        store.fail_after.set(true);
        assert!(landed_of(&store, 3, Some(at)).unwrap_err().contains("after the one the approval read could not be read"));
    }

    #[test]
    fn a_fence_refused_or_unanswered_is_read_again_or_waits() {
        let store = Bucket::default();
        let at = put_version_if(&store, &level(2), None).unwrap();
        // the claim's write lands as the sweep fences: the fence is refused,
        // and the key read again says it runs
        *store.lands_first.borrow_mut() = Some((key_for(ROUTE), level(3).to_string().into_bytes()));
        assert_eq!(landed_of(&store, 3, Some(at)), Ok(Landed::Runs));
        // no answer to the fence: nothing is known yet, and the claim waits
        let at = store.last(&key_for(ROUTE)).unwrap().unwrap().1;
        store.unanswered.set(true);
        let waits = landed_of(&store, 5, Some(at)).unwrap_err();
        assert!(waits.contains("the bus did not answer"), "{waits}");
        // a read that fails: the claim waits too
        store.fail_read.set(true);
        assert!(landed_of(&store, 5, Some(at)).unwrap_err().contains("could not be read"));
        store.fail_history.set(true);
        assert!(landed_of(&store, 5, Some(at)).unwrap_err().contains("could not be read"));
        assert_eq!(landed_of(&store, 5, Some(at)), Ok(fenced("f")));
    }
}
