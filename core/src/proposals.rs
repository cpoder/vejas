//! The proposal queue (ADR-0024, ADR-0045 point 8): governed change from
//! agents and the fleet.
//!
//! A proposal is a change an agent submits and a person approves. Proposals
//! live in a JetStream KV bucket, `VEJAS_PROPOSALS`: the live queue, keyed by
//! id, which every instance of a cluster reads. The durable record of who
//! decided what is the audit stream, `VEJAS_AUDIT`: a record the bucket drops
//! takes no proof with it.
//!
//! - **Every write is a compare-and-set.** A submission creates its key and
//!   never replaces a record, and a new id carries 64 random bits, so two
//!   instances never pick one id. A transition writes only while the revision
//!   it read is the record's latest: of two decisions on one record, on one
//!   instance or two, one is written and the other changes nothing and says
//!   what the record became ([`transition`]).
//! - **The bucket is bounded** ([`Bounds`]). It keeps a revision `max_age`
//!   (seven days by default) and holds `max_bytes` (128 MiB). A pending record
//!   expires, audited, at half that age, before the bucket drops it. A full
//!   bucket refuses every write, a decision's too, so a submission is admitted
//!   only while the bucket keeps room for the decisions on the records the
//!   cap lets wait ([`Bounds::reserve`]). One instance admits one submission
//!   at a time, so the cap holds there whatever it answers at once.
//! - **A claim lives ten minutes** ([`Bounds::claim_secs`]). An approval
//!   claims its record, then writes. A claim older than that, its approval
//!   never finished, is resolved by what the file runs: the runtime's sweep
//!   records it approved when the change it carries runs, failed otherwise.
//! - **An event says what moved** ([`event`]): the id, the kind, the file or
//!   the tool, the status and the times. Never the payload, the evidence or
//!   the change.
//!
//! This module holds the records and their arithmetic. The runtime (decide.rs,
//! access.rs) holds the policy: the credentials, each kind's checks, what
//! approving writes, the audit and the events.

use vejas_connector::{carry, environment};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::bus;

pub fn bucket() -> &'static str {
    &vejas_connector::names::here().proposals
}
/// Revisions kept per record. A record of this release takes three at most:
/// submitted, claimed by an approval, decided.
const HISTORY: i64 = 64;

/// The kinds this release knows: a literal set in a file, a new version of a
/// file, and an action a tool asked for. A record of another kind, from a later release, expires when
/// this one lists it (ADR-0045 point 8), so a cluster takes a new kind once
/// every instance runs a release that knows it.
pub const KINDS: [&str; 3] = ["set_literal", "version", "action"];

pub fn known(kind: &str) -> bool {
    KINDS.contains(&kind)
}

/// A change of a file, which an agent or a person proposes. An action's
/// record is the door's to write, from a preview it ran.
pub fn a_change(kind: &str) -> bool {
    matches!(kind, "set_literal" | "version")
}

/// The fields every record has, whatever its kind: what the queue shows of a
/// record of a kind this release does not know. A later release may keep in
/// it what only that release knows how to mask (ADR-0045 point 8).
pub fn common(record: Value) -> Value {
    const COMMON: [&str; 8] = ["id", "kind", "status", "author", "created_at", "decided_at", "decided_by", "reason"];
    match record {
        Value::Object(fields) => Value::Object(fields.into_iter().filter(|(k, _)| COMMON.contains(&k.as_str())).collect()),
        other => other,
    }
}

/// The statuses a record waits in, counted against the cap: submitted, and
/// claimed by an approval that applies it, or runs it.
const WAITING: [&str; 3] = ["pending", "approving", "running"];
/// The statuses an action ends in.
const ENDED: [&str; 5] = ["done", "failed", "rejected", "expired", "unknown"];

/// The most bytes a record takes when it is submitted, as JSON: its payload,
/// the change a person reads and the evidence included. Past it nothing is
/// stored, and the submission is told why.
pub const RECORD_MAX: usize = 512 * 1024;
/// The most bytes the decisions on a record add to it: who decided and when,
/// the time the bus stamped on it, a reason or what was applied.
const DECISION_MAX: usize = 16 * 1024;
/// The most bytes of JSON one note of a decision takes: a reason, what was
/// applied. A longer one is cut, and the audit keeps it whole.
const NOTE_MAX: usize = 4 * 1024;
/// The most bytes a message takes in the bucket besides its value: its
/// subject, its headers, the store's own.
const OWN_MAX: u64 = 1024;
/// The most bytes one write of a record takes in the bucket: the record, what
/// the decisions on it add, and the message's own.
pub const WRITE_MAX: u64 = (RECORD_MAX + DECISION_MAX) as u64 + OWN_MAX;

const PENDING_MAX: u64 = 20;
const MAX_AGE_SECS: u64 = 7 * 24 * 3600;
/// How long a claim lives at most, in seconds: far longer than the writes of
/// an approval take, each bounded by the bus's timeouts.
const CLAIM_SECS: u64 = 600;
const MAX_BYTES: u64 = 128 * 1024 * 1024;
const ACTION_TTL_SECS: u64 = 900;
/// The shortest age the bucket takes: a record expires at half of it, and the
/// runtime looks for one past its wait once a second at most.
const MAX_AGE_LEAST: u64 = 10;

/// The queue's bounds (ADR-0045 point 8), from the environment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// At most this many records wait at once, all kinds counted
    /// (`VEJAS_PROPOSALS_PENDING_MAX`). An instance admits one submission at
    /// a time, so it holds on one instance. Across instances it is soft:
    /// instances that admit a record at the same moment can each pass it by
    /// one.
    pub pending_max: u64,
    /// How long the bucket keeps a revision, in seconds
    /// (`VEJAS_PROPOSALS_MAX_AGE_SECS`).
    pub max_age_secs: u64,
    /// The most bytes the bucket holds, every revision counted
    /// (`VEJAS_PROPOSALS_MAX_BYTES`).
    pub max_bytes: u64,
    /// How long an action waits for its approval, in seconds
    /// (`VEJAS_ACTION_TTL_SECS`): no longer than any record does.
    pub action_ttl_secs: u64,
}

impl Default for Bounds {
    fn default() -> Bounds {
        Bounds {
            pending_max: PENDING_MAX,
            max_age_secs: MAX_AGE_SECS,
            max_bytes: MAX_BYTES,
            action_ttl_secs: ACTION_TTL_SECS,
        }
    }
}

impl Bounds {
    /// The bounds `get` gives, each name unset taking its default. A value
    /// that is not a number in its range, and a `max_bytes` that leaves no
    /// room for a proposal, are refused with the reason.
    pub fn from(get: impl Fn(&str) -> Option<String>) -> Result<Bounds, String> {
        let number = |name: &str, default: u64, least: u64, most: u64| match environment::given(get(name).as_deref()) {
            None => Ok(default),
            Some(v) => match v.parse::<u64>() {
                Ok(n) if (least..=most).contains(&n) => Ok(n),
                _ => Err(format!(
                    "{name}={v:?} is not a whole number from {least} to {most}: refusing to start"
                )),
            },
        };
        let mut bounds = Bounds {
            action_ttl_secs: 0,
            pending_max: number("VEJAS_PROPOSALS_PENDING_MAX", PENDING_MAX, 1, 10_000)?,
            max_age_secs: number("VEJAS_PROPOSALS_MAX_AGE_SECS", MAX_AGE_SECS, MAX_AGE_LEAST, 3650 * 24 * 3600)?,
            max_bytes: number("VEJAS_PROPOSALS_MAX_BYTES", MAX_BYTES, 1, i64::MAX as u64)?,
        };
        let ttl = bounds.ttl_secs();
        bounds.action_ttl_secs = number("VEJAS_ACTION_TTL_SECS", ACTION_TTL_SECS.min(ttl), 30, ttl)?;
        let least = bounds.reserve().saturating_add(WRITE_MAX);
        if bounds.max_bytes < least {
            return Err(format!(
                "VEJAS_PROPOSALS_MAX_BYTES={} leaves no room for a proposal: refusing to start. A full \
                 bucket refuses every write, a decision's too, so the queue keeps {} bytes for the \
                 decisions on the proposals VEJAS_PROPOSALS_PENDING_MAX ({}) lets wait, and a proposal \
                 takes up to {WRITE_MAX} bytes more. Set it to {least} at least, or lower \
                 VEJAS_PROPOSALS_PENDING_MAX, and restart (ADR-0045).",
                bounds.max_bytes,
                bounds.reserve(),
                bounds.pending_max,
            ));
        }
        Ok(bounds)
    }

    /// The bytes the bucket keeps for decisions: five writes at their bound
    /// for each record the cap lets wait. A waiting record takes at most two
    /// more writes, an approval's claim and its outcome, or a claim and its
    /// resolution. An instance admits one submission at a time (`submit`),
    /// so the submissions admitted at the same moment are one per instance,
    /// `k` of them, each counting the bucket without the others' new records.
    /// Each saw room for itself and the reserve, so the room left is at least
    /// `reserve - (k - 1) * WRITE_MAX`, and the decisions owed at most
    /// `(pending_max - 1 + k) * 2 * WRITE_MAX`. The reserve holds them while
    /// `reserve >= (2 * pending_max + 3 * k - 3) * WRITE_MAX`: with five
    /// writes a record, for up to `pending_max + 1` instances admitting at
    /// once, 21 with the default cap.
    pub fn reserve(&self) -> u64 {
        self.pending_max.saturating_mul(5).saturating_mul(WRITE_MAX)
    }

    /// How long a record waits before it expires, in seconds: half the age the
    /// bucket keeps it, so that it expires, audited, before the bucket drops it.
    pub fn ttl_secs(&self) -> u64 {
        self.max_age_secs / 2
    }

    /// How long a record of `kind` waits before it expires, in seconds.
    pub fn wait_of(&self, kind: &str) -> u64 {
        match kind {
            "action" => self.action_ttl_secs,
            _ => self.ttl_secs(),
        }
    }

    /// How long a claim lives, in seconds: ten minutes, or the wait when it
    /// is shorter, so that a claim is resolved, audited, before the bucket
    /// drops its record. An approval writes only within half of it.
    pub fn claim_secs(&self) -> u64 {
        CLAIM_SECS.min(self.ttl_secs())
    }

    /// How often the runtime looks for records past their wait and claims
    /// past their life: a sixteenth of the wait, from a second to an hour,
    /// and at most half the life of a claim.
    pub fn sweep_every(&self) -> Duration {
        let wait = (self.ttl_secs() / 16).clamp(1, 3600);
        Duration::from_secs(wait.min((self.claim_secs() / 2).max(1)))
    }

    fn kv(&self) -> bus::KvConfig {
        bus::KvConfig {
            bucket: bucket().to_string(),
            history: HISTORY,
            max_age: Duration::from_secs(self.max_age_secs),
            max_bytes: self.max_bytes as i64,
        }
    }
}

/// The bounds of this runtime's environment. The runtime refuses to start on
/// bounds it cannot take (`Bounds::from`), so these are its own.
pub fn bounds() -> Bounds {
    static BOUNDS: OnceLock<Bounds> = OnceLock::new();
    *BOUNDS.get_or_init(|| Bounds::from(|name| std::env::var(name).ok()).unwrap_or_default())
}

/// Open the bucket, made with its bounds when it is not there. One that
/// exists is opened as it is: the runtime gives it its bounds when it starts
/// ([`put_bounds`]). None if JetStream KV is unavailable.
pub fn open_store(js: &bus::JetStream) -> Option<bus::Kv> {
    let store = js.key_value(&bounds().kv())?;
    match carry::kv(js, &store, bucket()) {
        Ok(()) => Some(store),
        Err(why) => {
            eprintln!("[vejas] {} is not filled yet: {why}", bucket());
            None
        }
    }
}

/// Give the bucket its bounds, making it if it is not there, and say what it
/// holds. The runtime does this when it starts, so that a bucket an earlier
/// release made, with none, takes them (ADR-0045 point 8).
pub fn put_bounds(js: &bus::JetStream, bounds: &Bounds) -> Result<bus::KvSize, String> {
    let store = js.put_key_value(&bounds.kv())?;
    carry::kv(js, &store, bucket())?;
    store.size()
}

/// A record as the bucket holds it.
pub struct Entry {
    pub value: Vec<u8>,
    pub revision: u64,
    /// When the bus stored this revision, in seconds since the epoch, by the
    /// bus's clock.
    pub stored: u64,
}

/// What the queue needs of its bucket: `bus::Kv` in the runtime.
pub trait Queue {
    fn entry(&self, id: &str) -> Result<Option<Entry>, String>;
    /// What each of `ids` holds, in their order. One that cannot be read
    /// fails them all.
    fn entries(&self, ids: &[String]) -> Result<Vec<Option<Entry>>, String> {
        ids.iter().map(|id| self.entry(id)).collect()
    }
    /// Write `id` only if it holds nothing.
    fn create(&self, id: &str, value: &[u8]) -> Result<u64, String>;
    /// Write `id` only if `revision` is still its latest. When it does not
    /// come back written, whether the bus answered.
    fn update(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten>;
    /// `update`, the value then being the only one the key holds: no earlier
    /// revision stays.
    fn only(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten>;
    fn keys(&self) -> Result<Vec<String>, String>;
    fn size(&self) -> Result<bus::KvSize, String>;
}

impl From<bus::KvEntry> for Entry {
    fn from(entry: bus::KvEntry) -> Entry {
        Entry {
            value: entry.value.to_vec(),
            revision: entry.revision,
            stored: entry.stored.duration_since(std::time::UNIX_EPOCH).map_or(0, |since| since.as_secs()),
        }
    }
}

impl Queue for bus::Kv {
    fn entry(&self, id: &str) -> Result<Option<Entry>, String> {
        Ok(bus::Kv::entry(self, id)?.map(Entry::from))
    }

    fn entries(&self, ids: &[String]) -> Result<Vec<Option<Entry>>, String> {
        Ok(bus::Kv::entries(self, ids)?.into_iter().map(|entry| entry.map(Entry::from)).collect())
    }

    fn create(&self, id: &str, value: &[u8]) -> Result<u64, String> {
        bus::Kv::create(self, id, value)
    }

    fn update(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        bus::Kv::update_answered(self, id, value, revision)
    }

    fn only(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        bus::Kv::write_with(self, id, Some(value), revision, &[("Nats-Rollup", "sub")])
    }

    fn keys(&self) -> Result<Vec<String>, String> {
        bus::Kv::keys(self)
    }

    fn size(&self) -> Result<bus::KvSize, String> {
        bus::Kv::size(self)
    }
}

/// A record read, with the revision it was read at: a transition writes it
/// only while that revision is the latest.
#[derive(Clone, Debug)]
pub struct Stored {
    pub record: Value,
    pub revision: u64,
    /// When the bus stored that revision, in seconds since the epoch, by its
    /// clock. A revision this process just wrote carries this host's time.
    pub stamped: u64,
}

impl Stored {
    pub fn id(&self) -> &str {
        self.record["id"].as_str().unwrap_or_default()
    }

    pub fn status(&self) -> &str {
        self.record["status"].as_str().unwrap_or_default()
    }

    pub fn kind(&self) -> &str {
        self.record["kind"].as_str().unwrap_or_default()
    }

    pub fn created_at(&self) -> u64 {
        self.record["created_at"].as_u64().unwrap_or(0)
    }

    /// A pending record that waited past its wait, by this host's clock
    /// against the bus's stamp.
    pub fn past_wait(&self, bounds: &Bounds, now: u64) -> bool {
        self.status() == "pending" && now.saturating_sub(self.created_at()) > bounds.wait_of(self.kind())
    }

    /// A claim older than its life, by this host's clock against the bus's
    /// stamp on the claim: the approval that made it did not finish.
    pub fn claim_stale(&self, bounds: &Bounds, now: u64) -> bool {
        matches!(self.status(), "approving" | "running") && now.saturating_sub(self.stamped) > bounds.claim_secs()
    }
}

/// The record under `id`, named by it. A pending record's `created_at` is the
/// time the bus stamped on it, whatever the record says, so that its age is
/// the bus's, or the `submitted_at` of one written again while it waits. A decided one keeps the `created_at` its first transition
/// copied from that stamp. A value that is not a record is none.
pub fn read<Q: Queue + ?Sized>(q: &Q, id: &str) -> Result<Option<Stored>, String> {
    Ok(q.entry(id)?.and_then(|entry| stored(id, entry)))
}

/// What the queue holds under `id`, as a record. None when it is none.
fn stored(id: &str, entry: Entry) -> Option<Stored> {
    let Ok(Value::Object(mut record)) = serde_json::from_slice::<Value>(&entry.value) else {
        return None;
    };
    let pending = record.get("status").and_then(Value::as_str) == Some("pending");
    if pending || !record.get("created_at").is_some_and(Value::is_u64) {
        // one written again since it was submitted waits from then still
        let since = record.get("submitted_at").and_then(Value::as_u64).map_or(entry.stored, |at| at.min(entry.stored));
        record.insert("created_at".into(), json!(since));
    }
    record.insert("id".into(), json!(id));
    Some(Stored { record: Value::Object(record), revision: entry.revision, stamped: entry.stored })
}

/// Every record, newest first. One that cannot be read fails the listing: a
/// queue shown without it would say that it is not there.
pub fn list<Q: Queue + ?Sized>(q: &Q) -> Result<Vec<Stored>, String> {
    // a name that is no id, which no one can decide either, is left out
    let ids: Vec<String> = q.keys()?.into_iter().filter(|key| an_id(key) && key != carry::COPIED).collect();
    let entries = q.entries(&ids)?;
    // None: a key deleted since it was listed, or a value that is no record
    let mut all: Vec<Stored> = ids.iter().zip(entries).filter_map(|(id, entry)| stored(id, entry?)).collect();
    all.sort_by_key(|stored| std::cmp::Reverse(stored.created_at()));
    Ok(all)
}

/// A new id: the second it was made, and 64 random bits, so that ids made on
/// two instances in one second differ (ADR-0045 point 8).
pub fn new_id(now: u64) -> String {
    format!("p-{now}-{}", random_hex())
}

/// Whether `id` can be the id of a record: a key of the bucket, of letters,
/// digits, `-` and `_`.
pub fn an_id(id: &str) -> bool {
    !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// The id a transition's write carries (`transition_as`): an intent audited
/// before the write names it, and the record it writes carries it.
pub fn write_id() -> String {
    random_hex()
}

/// 64 random bits, in hex.
fn random_hex() -> String {
    use ring::rand::SecureRandom;
    static FALLBACK: AtomicU64 = AtomicU64::new(0);
    let mut bytes = [0u8; 8];
    if ring::rand::SystemRandom::new().fill(&mut bytes).is_err() {
        // no randomness from the system: the clock, the process and a count
        // still keep two instances apart
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos() as u64);
        let count = FALLBACK.fetch_add(1, Ordering::Relaxed);
        bytes = (nanos ^ (u64::from(std::process::id()) << 32) ^ count.rotate_left(17)).to_le_bytes();
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The record a submission writes: `fields` with its id and its status, and
/// without a `created_at`, which the bus stamps.
fn pending_record(id: &str, fields: Map<String, Value>) -> Value {
    let mut record = fields;
    record.remove("created_at");
    record.insert("id".into(), json!(id));
    record.insert("status".into(), json!("pending"));
    Value::Object(record)
}

/// Why a record of `len` bytes is not admitted now, None when it is: past the
/// cap, with `waiting` records waiting, or when the bucket, holding what
/// `size` says, would keep too little room for the decisions after it.
fn refusal(waiting: u64, size: bus::KvSize, len: usize, bounds: &Bounds) -> Option<String> {
    if waiting >= bounds.pending_max {
        return Some(format!(
            "{waiting} proposals wait already, and at most {} wait at once \
             (VEJAS_PROPOSALS_PENDING_MAX): one has to be decided, or expire, first",
            bounds.pending_max
        ));
    }
    let max = size.max_bytes.unwrap_or(bounds.max_bytes);
    let needs = (len as u64).saturating_add(OWN_MAX).saturating_add(bounds.reserve());
    if size.bytes.saturating_add(needs) > max {
        return Some(format!(
            "the queue's bucket holds {} of its {max} bytes, and keeps {} for the decisions on the \
             proposals it admits, so a proposal of {len} bytes does not fit now. Records leave it {} s \
             after their last change (VEJAS_PROPOSALS_MAX_AGE_SECS), or the bucket takes more \
             (VEJAS_PROPOSALS_MAX_BYTES)",
            size.bytes,
            bounds.reserve(),
            bounds.max_age_secs,
        ));
    }
    None
}

/// Submit a record, pending, under a new id. Refused, with the reason and
/// nothing written, past its bound, past the cap, and when the bucket would
/// keep too little room for decisions. Then created: a submission never
/// replaces a record. `fields` are the record's but for its id, its status
/// and `created_at`, the time the bus stamps on it.
pub fn submit<Q: Queue + ?Sized>(q: &Q, bounds: &Bounds, fields: Map<String, Value>, now: u64) -> Result<Value, String> {
    submit_as(q, bounds, &new_id(now), fields)
}

/// One admission at a time in this process: the count of what waits, the
/// room check and the create run under it, so that the requests an instance
/// answers at once never pass the cap or the reserve together. Instances
/// still admit at the same moment, one each, which `Bounds::reserve` covers.
static ADMISSION: Mutex<()> = Mutex::new(());

/// `submit`, under an id the caller made.
pub fn submit_as<Q: Queue + ?Sized>(q: &Q, bounds: &Bounds, id: &str, fields: Map<String, Value>) -> Result<Value, String> {
    let mut record = pending_record(id, fields);
    let bytes = serde_json::to_vec(&record).map_err(|e| e.to_string())?;
    if bytes.len() > RECORD_MAX {
        return Err(too_big(&record, bytes.len()));
    }
    let _admission = ADMISSION.lock().unwrap_or_else(|e| e.into_inner());
    let waiting = list(q)?.iter().filter(|stored| WAITING.contains(&stored.status())).count() as u64;
    if let Some(why) = refusal(waiting, q.size()?, bytes.len(), bounds) {
        return Err(why);
    }
    let revision = q
        .create(id, &bytes)
        .map_err(|e| format!("proposal {id} was not stored, a record holds its key or the bus refused it: {e}"))?;
    // the time the bus stamped on it
    let stamped = q.entry(id).ok().flatten().filter(|entry| entry.revision == revision);
    record["created_at"] = json!(stamped.map_or_else(now_secs, |entry| entry.stored));
    Ok(record)
}

/// Why a record past its bound is refused: its size and that of its parts.
fn too_big(record: &Value, size: usize) -> String {
    let part = |name: &str| serde_json::to_vec(&record[name]).map_or(0, |bytes| bytes.len());
    format!(
        "the proposal takes {size} bytes, and a proposal takes at most {} KiB, its evidence \
         included: its evidence takes {}, its payload {}, its change {}. Attach less evidence, \
         or propose the change in smaller parts",
        RECORD_MAX / 1024,
        part("evidence"),
        part("payload"),
        part("change"),
    )
}

/// A move of a record that did not come back written (`transition`).
#[derive(Debug)]
pub enum Unmoved {
    /// It did not land, and it will not: the record moved since, and is this
    /// one now, or is gone.
    Moved(String, Option<Stored>),
    /// The bus did not take the write, and nothing says that the record moved:
    /// the same move can be made again.
    Refused(String),
    /// No answer came, and the record is as it was read, or could not be
    /// read: the move may land still, later.
    Unknown(String),
}

impl std::fmt::Display for Unmoved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unmoved::Moved(why, _) | Unmoved::Refused(why) | Unmoved::Unknown(why) => f.write_str(why),
        }
    }
}

impl From<Unmoved> for String {
    fn from(unmoved: Unmoved) -> String {
        unmoved.to_string()
    }
}

/// Move a record from the status it was read in to `to` (ADR-0045 point 6),
/// adding `fields`: `transition_as`, its write carrying an id of its own.
#[cfg(test)]
pub fn transition<Q: Queue + ?Sized>(q: &Q, read: &Stored, to: &str, fields: Map<String, Value>) -> Result<Stored, Unmoved> {
    transition_as(q, read, to, fields, &write_id())
}

/// Move a record from the status it was read in to `to` (ADR-0045 point 6),
/// adding `fields`. A compare-and-set on the revision read: of two decisions
/// on one record, on one instance or two, one is written and the other
/// changes nothing. The record keeps its `created_at`, the bus's stamp. The
/// write carries `write` (`write_id`), so that a write whose answer was lost
/// is known as this one when the record is read again, and an intent
/// audited before it names it. A record moved since is not written, and the
/// error says what it became (`Unmoved::Moved`); one that did not move says
/// that the bus refused the write, and why, or that no answer came, and then
/// the move may land still, later (`Unmoved::Unknown`). An action that ends
/// keeps the card that a person read, as `card`, and nothing of what its
/// preview read nor of what its run takes: its record loses `shown` and
/// `raw`, and no earlier revision of it stays.
pub fn transition_as<Q: Queue + ?Sized>(
    q: &Q,
    read: &Stored,
    to: &str,
    fields: Map<String, Value>,
    write: &str,
) -> Result<Stored, Unmoved> {
    let id = read.id();
    let mut record = read.record.clone();
    if let Some(record) = record.as_object_mut() {
        record.extend(fields);
        record.insert("status".into(), json!(to));
        record.insert("write_id".into(), json!(write));
    }
    let ends = read.kind() == "action" && ENDED.contains(&to);
    if let Some(record) = record.as_object_mut().filter(|_| ends) {
        record.remove("raw");
        if let Some(shown) = record.remove("shown") {
            let tool = record.get("tool").and_then(Value::as_str).unwrap_or_default();
            let card = crate::action::card(&shown).json("action", tool);
            record.insert("card".into(), card);
        }
    }
    let bytes = serde_json::to_vec(&record).map_err(|e| Unmoved::Refused(e.to_string()))?;
    let written = match ends {
        true => q.only(id, &bytes, read.revision),
        false => q.update(id, &bytes, read.revision),
    };
    let unwritten = match written {
        Ok(revision) => return Ok(Stored { record, revision, stamped: now_secs() }),
        Err(unwritten) => unwritten,
    };
    let refused = &unwritten.error;
    match self::read(q, id) {
        // it landed, and its answer was lost
        Ok(Some(now)) if now.record["write_id"] == json!(write) => Ok(now),
        // nothing moved it, and no answer came: the write may land still
        Ok(Some(now)) if now.revision == read.revision && !unwritten.answered => Err(Unmoved::Unknown(format!(
            "proposal {id} is as it was read, and the bus did not answer its move to {to} ({refused}): the \
             move may land still, later"
        ))),
        // nothing moved it: the bus did not take the write
        Ok(Some(now)) if now.revision == read.revision => Err(Unmoved::Refused(format!(
            "proposal {id} was not moved to {to}, and is as it was read: the bus did not take the \
             write ({refused})"
        ))),
        Ok(Some(now)) if now.status() == read.status() => {
            let why = format!("proposal {id} changed since it was read, and was not moved to {to}: read it again");
            Err(Unmoved::Moved(why, Some(now)))
        }
        Ok(Some(now)) => {
            let by = now.record["decided_by"].as_str().map(|by| format!(" by {by}")).unwrap_or_default();
            let why = format!(
                "proposal {id} is {} already{by}, decided elsewhere: it was not moved to {to}",
                now.status()
            );
            Err(Unmoved::Moved(why, Some(now)))
        }
        Ok(None) => Err(Unmoved::Moved(format!("proposal {id} is gone"), None)),
        Err(e) if unwritten.answered => Err(Unmoved::Refused(format!(
            "proposal {id} was not moved to {to}: the bus did not take the write ({refused}), and the \
             record could not be read again ({e})"
        ))),
        Err(e) => Err(Unmoved::Unknown(format!(
            "proposal {id}: the bus did not say whether it moved to {to} ({refused}; {e}): the move may \
             land still, later"
        ))),
    }
}

/// What a decision adds to a record: who made it, when a person did, and when.
pub fn decided(by: Option<&str>, now: u64) -> Map<String, Value> {
    let mut fields = Map::new();
    if let Some(by) = by {
        fields.insert("decided_by".into(), json!(by));
    }
    fields.insert("decided_at".into(), json!(now));
    fields
}

/// A text a decision keeps on its record, cut to `NOTE_MAX` bytes of JSON:
/// the audit keeps it whole.
pub fn note(text: &str) -> Value {
    // a character takes six bytes of JSON at most, escaped
    let mut end = text.len().min((NOTE_MAX - 64) / 6);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    if end == text.len() {
        json!(text)
    } else {
        json!(format!("{}… (cut: the audit has it whole)", &text[..end]))
    }
}

/// A value a decision keeps on its record, as it is when its JSON takes
/// `NOTE_MAX` bytes at most, else a note that the audit has it.
pub fn bounded(value: Value) -> Value {
    match serde_json::to_vec(&value) {
        Ok(bytes) if bytes.len() <= NOTE_MAX => value,
        Ok(bytes) => json!({"cut": format!("{} bytes of JSON: the audit has it whole", bytes.len())}),
        Err(_) => Value::Null,
    }
}

/// What `vx.proposals.events` says of a transition (ADR-0045 point 8): the
/// id, the kind, the file or the tool, the status and the times, each only
/// as a string or a number. Never the payload, the evidence, the change, an
/// input or an outcome: a notification reads the rest with `GET /proposals`.
pub fn event(transition: &str, ts: u64, record: &Value) -> Value {
    let text = |v: &Value| v.as_str().map_or(Value::Null, |s| json!(s));
    let time = |v: &Value| v.as_u64().map_or(Value::Null, |n| json!(n));
    let mut ev = json!({
        "transition": transition,
        "ts": ts,
        "id": text(&record["id"]),
        "kind": text(&record["kind"]),
        "status": text(&record["status"]),
        "created_at": time(&record["created_at"]),
    });
    if let Some(file) = record["payload"]["file"].as_str() {
        ev["file"] = json!(file);
    }
    if let Some(tool) = record["tool"].as_str() {
        ev["tool"] = json!(tool);
    }
    if let Some(at) = record["decided_at"].as_u64() {
        ev["decided_at"] = json!(at);
    }
    ev
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;

    /// A bucket in memory, as the bus keeps one: a revision is a sequence of
    /// the whole bucket, every write adds its bytes, and a full bucket
    /// refuses every write.
    #[derive(Default)]
    pub(crate) struct Memory {
        pub(crate) keys: RefCell<BTreeMap<String, Entry>>,
        seq: Cell<u64>,
        bytes: Cell<u64>,
        max: Option<u64>,
        pub(crate) clock: Cell<u64>,
        /// The next update lands, and its answer is lost.
        lose_answer: Cell<bool>,
        /// The next update gets no answer, and has not landed yet.
        unanswered: Cell<bool>,
        /// The keys written as their only revision.
        only: RefCell<Vec<String>>,
        /// The key that the bus does not give.
        unread: RefCell<String>,
    }

    /// The bytes a write takes besides its value: its subject, its headers.
    const OWN: u64 = 100;

    impl Memory {
        fn bounded(max: u64) -> Memory {
            Memory { max: Some(max), ..Default::default() }
        }

        fn write(&self, id: &str, value: &[u8]) -> Result<u64, String> {
            let cost = value.len() as u64 + OWN;
            if self.max.is_some_and(|max| self.bytes.get() + cost > max) {
                return Err("maximum bytes exceeded".into());
            }
            self.bytes.set(self.bytes.get() + cost);
            self.seq.set(self.seq.get() + 1);
            let entry = Entry { value: value.to_vec(), revision: self.seq.get(), stored: self.clock.get() };
            self.keys.borrow_mut().insert(id.to_string(), entry);
            Ok(self.seq.get())
        }
    }

    impl Queue for Memory {
        fn entry(&self, id: &str) -> Result<Option<Entry>, String> {
            if *self.unread.borrow() == id {
                return Err("timed out".into());
            }
            Ok(self.keys.borrow().get(id).map(|e| Entry { value: e.value.clone(), revision: e.revision, stored: e.stored }))
        }

        fn create(&self, id: &str, value: &[u8]) -> Result<u64, String> {
            if self.keys.borrow().contains_key(id) {
                return Err("key exists".into());
            }
            self.write(id, value)
        }

        fn update(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
            let not = |error: &str, answered| bus::KvUnwritten { error: error.into(), answered };
            if self.unanswered.replace(false) {
                return Err(not("timed out", false));
            }
            if self.keys.borrow().get(id).map(|e| e.revision) != Some(revision) {
                return Err(not("wrong last sequence", true));
            }
            let written = self.write(id, value).map_err(|e| not(&e, true))?;
            if self.lose_answer.replace(false) {
                return Err(not("timed out", false));
            }
            Ok(written)
        }

        fn only(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
            let written = self.update(id, value, revision)?;
            self.only.borrow_mut().push(id.to_string());
            Ok(written)
        }

        fn keys(&self) -> Result<Vec<String>, String> {
            Ok(self.keys.borrow().keys().cloned().collect())
        }

        fn size(&self) -> Result<bus::KvSize, String> {
            Ok(bus::KvSize { bytes: self.bytes.get(), max_bytes: self.max })
        }
    }

    fn change(value: &str) -> Map<String, Value> {
        let record = json!({"kind": "set_literal", "author": "mcp", "baseline": "b0",
            "payload": {"file": "flows/a.vjs", "name": "LEVEL", "key": "-", "value": value},
            "evidence": {}, "change": {"sha256": "0".repeat(64), "lines": []}});
        record.as_object().unwrap().clone()
    }

    /// A change whose record, submitted under `id`, takes `size` bytes.
    fn sized(id: &str, size: usize) -> Map<String, Value> {
        let mut fields = change("x");
        let len = |fields: &Map<String, Value>| serde_json::to_vec(&pending_record(id, fields.clone())).unwrap().len();
        // {} becomes {"text":"…"}: nine bytes and the text
        let text = size - len(&fields) - 9;
        fields.insert("evidence".into(), json!({"text": "e".repeat(text)}));
        assert_eq!(len(&fields), size);
        fields
    }

    fn capped(pending_max: u64, max_bytes: u64) -> Bounds {
        Bounds { pending_max, max_age_secs: 3600, max_bytes, ..Bounds::default() }
    }

    /// Claim a record and decide it, each write checked.
    fn approve<Q: Queue>(q: &Q, id: &str) {
        let pending = read(q, id).unwrap().unwrap();
        let claimed = transition(q, &pending, "approving", decided(Some("p"), 1)).expect("a claim is written");
        transition(q, &claimed, "approved", [("applied".to_string(), bounded(json!({"ok": true})))].into_iter().collect())
            .expect("an outcome is written");
    }

    #[test]
    fn an_id_carries_a_random_part() {
        let (a, b) = (new_id(7), new_id(7));
        assert_ne!(a, b, "two ids of one second");
        let bits = |id: &str| {
            let random = id.strip_prefix("p-7-").unwrap_or_else(|| panic!("{id}"));
            assert_eq!(random.len(), 16, "{id}");
            u64::from_str_radix(random, 16).unwrap_or_else(|_| panic!("{id}"))
        };
        // random, not counted: two instances count alike in one second, and
        // two random ids differ in about half their 64 bits
        let ids: Vec<u64> = (0..64).map(|_| bits(&new_id(7))).collect();
        let close = ids.windows(2).filter(|pair| (pair[0] ^ pair[1]).count_ones() < 8).count();
        assert_eq!(close, 0, "{close} of 63 ids differ from the one before in fewer than 8 bits: counted, not random");
    }

    #[test]
    fn an_id_names_one_key_and_no_other_does() {
        assert!(an_id(&new_id(1)) && an_id("p-later-1") && an_id("p_1"));
        for not in ["", "*", ">", "p-1.>", "p-1/approve", "p 1", "p-1%2e", "é"] {
            assert!(!an_id(not), "{not:?}");
        }
    }

    #[test]
    fn a_listing_gives_every_record_or_says_that_it_cannot() {
        let (q, b) = (Memory::default(), Bounds::default());
        for (at, id) in [(10, "p-a"), (30, "p-c"), (20, "p-b")] {
            q.clock.set(at);
            submit_as(&q, &b, id, change(id)).unwrap();
        }
        // a value that is no record, and a name that no decision takes
        q.write("p-d", b"[]").unwrap();
        q.write("p/e", &q.entry("p-a").unwrap().unwrap().value).unwrap();
        let listed = || list(&q).map(|all| all.iter().map(|stored| stored.id().to_string()).collect::<Vec<_>>());
        assert_eq!(listed().unwrap(), ["p-c", "p-b", "p-a"]);
        q.unread.replace("p-b".into());
        assert_eq!(listed().unwrap_err(), "timed out");
    }

    #[test]
    fn a_submission_never_replaces_a_record() {
        let q = Memory::default();
        let b = Bounds::default();
        let first = submit_as(&q, &b, "p-1-a", change("one")).unwrap();
        assert_eq!(first["status"], "pending");
        let why = submit_as(&q, &b, "p-1-a", change("two")).unwrap_err();
        assert!(why.contains("proposal p-1-a was not stored"), "{why}");
        let kept = read(&q, "p-1-a").unwrap().unwrap();
        assert_eq!(kept.record["payload"]["value"], "one");
        assert_eq!(kept.revision, 1);
    }

    #[test]
    fn created_at_is_the_time_the_bus_stamped() {
        let q = Memory::default();
        q.clock.set(1000);
        let mut fields = change("one");
        // what a submitter says of its own time is not kept
        fields.insert("created_at".into(), json!(5));
        let made = submit_as(&q, &Bounds::default(), "p-1-a", fields).unwrap();
        assert_eq!(made["created_at"], 1000);
        assert!(!String::from_utf8(q.entry("p-1-a").unwrap().unwrap().value).unwrap().contains("created_at"));
        // a pending record's is its stamp, whatever the record says
        q.clock.set(1200);
        q.write("p-1-b", br#"{"status":"pending","created_at":3,"kind":"version"}"#).unwrap();
        assert_eq!(read(&q, "p-1-b").unwrap().unwrap().created_at(), 1200);
        // a decision keeps the stamp it read
        q.clock.set(1500);
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        let rejected = transition(&q, &pending, "rejected", decided(Some("panel"), 1500)).unwrap();
        assert_eq!(rejected.created_at(), 1000);
        assert_eq!(read(&q, "p-1-a").unwrap().unwrap().created_at(), 1000);
        // a record is named by its key
        q.write("p-1-c", br#"{"id":"p-other","status":"approved","created_at":9}"#).unwrap();
        let c = read(&q, "p-1-c").unwrap().unwrap();
        assert_eq!((c.id(), c.created_at()), ("p-1-c", 9));
    }

    #[test]
    fn a_transition_is_a_compare_and_set() {
        let q = Memory::default();
        submit_as(&q, &Bounds::default(), "p-1-a", change("one")).unwrap();
        let first = read(&q, "p-1-a").unwrap().unwrap();
        let second = first.clone();
        // two decisions on what one read: the first moves it
        let claimed = transition(&q, &first, "approving", decided(Some("alice"), 10)).unwrap();
        assert_eq!(claimed.status(), "approving");
        // the second changes nothing, and says what the record became
        let why = transition(&q, &second, "expired", decided(None, 11)).unwrap_err();
        assert!(matches!(&why, Unmoved::Moved(_, Some(now)) if now.revision == claimed.revision), "{why:?}");
        assert!(why.to_string().contains("is approving already by alice"), "{why}");
        let now = read(&q, "p-1-a").unwrap().unwrap();
        assert_eq!((now.status(), now.revision), ("approving", claimed.revision));
        // a decision on what was read before a rewrite
        let stale = now.clone();
        q.write("p-1-a", &serde_json::to_vec(&now.record).unwrap()).unwrap();
        let why = transition(&q, &stale, "approved", Map::new()).unwrap_err();
        assert!(matches!(&why, Unmoved::Moved(_, Some(now)) if now.status() == "approving"), "{why:?}");
        assert!(why.to_string().contains("changed since it was read"), "{why}");
        // or on one that the bucket dropped
        q.keys.borrow_mut().clear();
        let why = transition(&q, &stale, "approved", Map::new()).unwrap_err();
        assert!(matches!(&why, Unmoved::Moved(_, None)) && why.to_string().contains("is gone"), "{why:?}");
    }

    #[test]
    fn a_write_whose_answer_was_lost_is_known_as_its_own() {
        let q = Memory::default();
        submit_as(&q, &Bounds::default(), "p-1-a", change("one")).unwrap();
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        q.lose_answer.set(true);
        let claimed = transition(&q, &pending, "approving", decided(Some("alice"), 10)).unwrap();
        assert_eq!(claimed.status(), "approving");
        // and another's is not
        let why = transition(&q, &pending, "approving", decided(Some("bob"), 10)).unwrap_err().to_string();
        assert!(why.contains("already by alice"), "{why}");
    }

    #[test]
    fn a_move_the_bus_did_not_answer_is_not_known_until_it_is_read() {
        let q = Memory::default();
        submit_as(&q, &Bounds::default(), "p-1-a", change("one")).unwrap();
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        // no answer, and the record is as it was read: the move may land still
        q.unanswered.set(true);
        let unknown = transition(&q, &pending, "rejected", decided(Some("alice"), 10)).unwrap_err();
        assert!(matches!(unknown, Unmoved::Unknown(_)), "{unknown}");
        assert!(unknown.to_string().contains("did not answer its move to rejected"), "{unknown}");
        // once it landed, it is known as its own by the id an intent names
        let write = write_id();
        q.lose_answer.set(true);
        let moved = transition_as(&q, &pending, "rejected", decided(Some("alice"), 10), &write).unwrap();
        assert_eq!((moved.status(), moved.record["write_id"].as_str()), ("rejected", Some(write.as_str())));
        // and no move made on the read before it can land any more
        q.unanswered.set(true);
        let after = transition(&q, &pending, "expired", decided(None, 11)).unwrap_err();
        assert!(matches!(after, Unmoved::Moved(..)) && after.to_string().contains("rejected already by alice"), "{after}");
    }

    #[test]
    fn a_record_past_its_bound_is_refused_and_stores_nothing() {
        let q = Memory::default();
        let b = Bounds::default();
        submit_as(&q, &b, "p-1-a", sized("p-1-a", RECORD_MAX)).unwrap();
        let why = submit_as(&q, &b, "p-1-b", sized("p-1-b", RECORD_MAX + 1)).unwrap_err();
        assert!(why.contains(&format!("takes {} bytes", RECORD_MAX + 1)) && why.contains("at most 512 KiB"), "{why}");
        assert!(why.contains("its evidence takes"), "{why}");
        assert_eq!(q.keys().unwrap(), vec!["p-1-a"]);
    }

    #[test]
    fn the_cap_counts_what_waits_of_every_kind() {
        let q = Memory::default();
        let b = capped(2, MAX_BYTES);
        submit_as(&q, &b, "p-1-a", change("a")).unwrap();
        q.write("p-1-b", br#"{"status":"pending","kind":"action"}"#).unwrap();
        let why = submit_as(&q, &b, "p-1-c", change("c")).unwrap_err();
        assert!(why.contains("2 proposals wait already, and at most 2"), "{why}");
        // one being applied still waits
        let a = read(&q, "p-1-a").unwrap().unwrap();
        let claimed = transition(&q, &a, "approving", decided(Some("p"), 1)).unwrap();
        assert!(submit_as(&q, &b, "p-1-c", change("c")).is_err());
        // a final one does not
        transition(&q, &claimed, "approved", Map::new()).unwrap();
        submit_as(&q, &b, "p-1-c", change("c")).unwrap();
    }

    #[test]
    fn a_full_bucket_refuses_a_submission_and_takes_every_decision() {
        // the least bucket the bounds take, records at their bound
        let max = capped(2, 0).reserve() + WRITE_MAX;
        let (q, b) = (Memory::bounded(max), capped(2, max));
        submit_as(&q, &b, "p-1-a", sized("p-1-a", RECORD_MAX)).unwrap();
        let why = submit_as(&q, &b, "p-1-b", sized("p-1-b", RECORD_MAX)).unwrap_err();
        assert!(why.contains("does not fit now"), "{why}");
        assert_eq!(q.keys().unwrap(), vec!["p-1-a"]);
        // the decisions are made, each to its end
        approve(&q, "p-1-a");
        assert_eq!(read(&q, "p-1-a").unwrap().unwrap().status(), "approved");
        // and the bucket keeps refusing what does not fit
        assert!(submit_as(&q, &b, "p-1-b", sized("p-1-b", RECORD_MAX)).is_err());
    }

    #[test]
    fn the_reserve_holds_the_decisions_when_the_cap_and_one_admit_at_the_limit() {
        // the worst case of `Bounds::reserve`: the cap less one waiting, the
        // bucket filled to the last byte that admits a record at its bound,
        // and the cap and one more admitted at that moment, each counting
        // what waits and the bucket without the others' records. Every
        // decision on them is written: a claim by the longest actor, and an
        // outcome whose note takes its bound.
        for cap in [1, 2, 3, 5, 8] {
            let reserve = capped(cap, 0).reserve();
            let max = reserve + (cap + 1) * WRITE_MAX;
            let (q, b) = (Memory::bounded(max), capped(cap, max));
            let mut waiting = Vec::new();
            for n in 1..cap {
                let id = format!("p-0-{n}");
                submit_as(&q, &b, &id, sized(&id, RECORD_MAX)).unwrap();
                waiting.push(id);
            }
            // a value that is no record fills the bucket up to that byte
            let limit = max - reserve - RECORD_MAX as u64 - OWN_MAX;
            let fill = limit - q.size().unwrap().bytes - OWN;
            q.write("p-0-fill", &vec![b' '; fill as usize]).unwrap();
            let size = q.size().unwrap();
            assert_eq!(size.bytes, limit);
            let ids: Vec<String> = (0..=cap).map(|n| format!("p-1-{n}")).collect();
            for id in &ids {
                assert_eq!(refusal(waiting.len() as u64, size, RECORD_MAX, &b), None, "cap {cap}: {id}");
            }
            for id in ids {
                let record = pending_record(&id, sized(&id, RECORD_MAX));
                q.create(&id, &serde_json::to_vec(&record).unwrap()).expect("an admitted record is written");
                waiting.push(id);
            }
            // a character that JSON escapes in six bytes
            let long = char::from(1u8).to_string().repeat(10_000);
            for id in &waiting {
                let pending = read(&q, id).unwrap().unwrap();
                let claim = transition(&q, &pending, "approving", decided(Some(&"a".repeat(128)), 1));
                let claimed = claim.unwrap_or_else(|e| panic!("cap {cap}: the claim of {id}: {e}"));
                let outcome = [("reason".to_string(), note(&long))].into_iter().collect();
                transition(&q, &claimed, "failed", outcome).unwrap_or_else(|e| panic!("cap {cap}: the outcome of {id}: {e}"));
            }
        }
    }

    #[test]
    fn the_reserve_holds_while_the_cap_and_one_admit_at_once() {
        // records at their bound, admitted by `cap + 1` instances at the same
        // moment, each counting what waits and the bucket without the
        // others' new records: every decision on them is written
        for cap in [1, 2, 3, 5] {
            // room for a few rounds of `cap + 1` records, three writes each
            let max = capped(cap, 0).reserve() + 4 * (cap + 1) * 3 * WRITE_MAX;
            let (q, b) = (Memory::bounded(max), capped(cap, max));
            let mut carried = Vec::new();
            let mut rounds = 0;
            for round in 0..60 {
                let waiting = carried.len() as u64;
                let size = q.size().unwrap();
                let ids: Vec<String> = (0..=cap).map(|n| format!("p-{round}-{n}")).collect();
                let admitted: Vec<&String> = ids.iter().filter(|_| refusal(waiting, size, RECORD_MAX, &b).is_none()).collect();
                if admitted.is_empty() {
                    break;
                }
                rounds += 1;
                for id in admitted {
                    let record = pending_record(id, sized(id, RECORD_MAX));
                    q.create(id, &serde_json::to_vec(&record).unwrap()).expect("an admitted record is written");
                    carried.push(id.clone());
                }
                // decide all but a few, which wait into the next round
                let keep = (round % cap as usize).min(cap as usize - 1);
                while carried.len() > keep {
                    approve(&q, &carried.remove(0));
                }
            }
            assert!(rounds > 1, "cap {cap}: {rounds} rounds");
            for id in carried {
                approve(&q, &id);
            }
        }
    }

    #[test]
    fn bounds_come_from_the_environment() {
        let unset = |_: &str| None;
        assert_eq!(Bounds::from(unset).unwrap(), Bounds::default());
        assert_eq!(Bounds::from(|_: &str| Some(String::new())).unwrap(), Bounds::default());
        assert_eq!(Bounds::default().max_age_secs, 7 * 24 * 3600);
        assert_eq!(Bounds::default().ttl_secs(), 7 * 12 * 3600);
        let b = Bounds::from(|name: &str| match name {
            "VEJAS_PROPOSALS_MAX_AGE_SECS" => Some("40".to_string()),
            "VEJAS_PROPOSALS_PENDING_MAX" => Some(" 2 ".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!((b.pending_max, b.ttl_secs(), b.sweep_every()), (2, 20, Duration::from_secs(1)));
        // the wait's sixteenth is past an hour: half the life of a claim
        assert_eq!(Bounds::default().sweep_every(), Duration::from_secs(300));
        for (name, value) in [
            ("VEJAS_PROPOSALS_PENDING_MAX", "0"),
            ("VEJAS_PROPOSALS_PENDING_MAX", "many"),
            ("VEJAS_PROPOSALS_MAX_AGE_SECS", "9"),
            ("VEJAS_PROPOSALS_MAX_BYTES", "-1"),
        ] {
            let why = Bounds::from(|n: &str| (n == name).then(|| value.to_string())).unwrap_err();
            assert!(why.starts_with(&format!("{name}={value:?} is not a whole number")), "{why}");
        }
        // a bucket that cannot hold the reserve and one proposal
        let least = Bounds::default().reserve() + WRITE_MAX;
        let why = Bounds::from(|n: &str| (n == "VEJAS_PROPOSALS_MAX_BYTES").then(|| (least - 1).to_string())).unwrap_err();
        assert!(why.contains(&format!("Set it to {least} at least")), "{why}");
        assert!(Bounds::from(|n: &str| (n == "VEJAS_PROPOSALS_MAX_BYTES").then(|| least.to_string())).is_ok());
        assert_eq!(Bounds::default().reserve(), 20 * 5 * WRITE_MAX);
        assert!(Bounds::default().max_bytes >= least);
    }

    #[test]
    fn a_pending_record_waits_half_the_bucket_s_age() {
        let q = Memory::default();
        q.clock.set(100);
        submit_as(&q, &Bounds::default(), "p-1-a", change("a")).unwrap();
        let b = Bounds { max_age_secs: 40, ..Bounds::default() };
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        assert!(!pending.past_wait(&b, 120));
        assert!(pending.past_wait(&b, 121));
        let rejected = transition(&q, &pending, "rejected", decided(None, 121)).unwrap();
        assert!(!rejected.past_wait(&b, 10_000), "a decided record waits no more");
    }

    #[test]
    fn a_record_of_a_later_kind_shows_the_fields_every_kind_has() {
        let later = json!({
            "id": "p-1-ab", "kind": "action", "status": "expired", "author": "mcp", "created_at": 1,
            "decided_at": 2, "reason": "why", "tool": "isolate_host", "input": {"host": "h-1"},
            "preview": {"answers": ["raw"]}, "evidence": {"log": "e"},
        });
        let shown = common(later);
        let mut keys: Vec<&String> = shown.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, ["author", "created_at", "decided_at", "id", "kind", "reason", "status"]);
    }

    #[test]
    fn an_event_carries_no_payload() {
        let record = json!({"id": "p-1-a", "kind": "set_literal", "status": "approved", "created_at": 10,
            "decided_at": 12, "decided_by": "alice", "author": "mcp", "baseline": "b0",
            "payload": {"file": "flows/a.vjs", "name": "PASSWORD", "key": "-", "value": "s3cr3t-value"},
            "evidence": {"seen": "s3cr3t-evidence"}, "change": {"lines": [["+", ["s3cr3t-change"]]]},
            "applied": {"ok": true}, "reason": "s3cr3t-reason"});
        let ev = event("approved", 13, &record);
        assert_eq!(ev, json!({"transition": "approved", "ts": 13, "id": "p-1-a", "kind": "set_literal",
            "status": "approved", "created_at": 10, "decided_at": 12, "file": "flows/a.vjs"}));
        // a field of another shape is not carried either
        let odd = json!({"id": {"x": "s3cr3t"}, "kind": ["s3cr3t"], "status": "pending", "created_at": "s3cr3t",
            "tool": "lookup", "payload": {"file": {"s3cr3t": 1}}});
        let ev = event("expired", 1, &odd);
        assert!(!ev.to_string().contains("s3cr3t"), "{ev}");
        assert_eq!(ev["tool"], "lookup");
    }

    #[test]
    fn a_note_is_cut_on_a_character() {
        assert_eq!(note("short"), json!("short"));
        for long in ["é".repeat(5000), "\u{1}".repeat(5000)] {
            let cut = note(&long);
            assert!(serde_json::to_vec(&cut).unwrap().len() <= NOTE_MAX);
            assert!(cut.as_str().unwrap().ends_with("(cut: the audit has it whole)"));
        }
        assert_eq!(bounded(json!({"ok": true})), json!({"ok": true}));
        assert!(bounded(json!({"name": "n".repeat(NOTE_MAX)}))["cut"].is_string());
    }

    /// A bucket threads share, whose listing takes its time, as one of many
    /// records does over the network: submissions made at once all list
    /// before any of them writes, unless something orders them.
    #[derive(Default)]
    struct Shared {
        keys: std::sync::Mutex<BTreeMap<String, Entry>>,
        seq: AtomicU64,
    }

    impl Queue for Shared {
        fn entry(&self, id: &str) -> Result<Option<Entry>, String> {
            let keys = self.keys.lock().unwrap();
            Ok(keys.get(id).map(|e| Entry { value: e.value.clone(), revision: e.revision, stored: e.stored }))
        }

        fn create(&self, id: &str, value: &[u8]) -> Result<u64, String> {
            let mut keys = self.keys.lock().unwrap();
            if keys.contains_key(id) {
                return Err("key exists".into());
            }
            let revision = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            keys.insert(id.to_string(), Entry { value: value.to_vec(), revision, stored: 0 });
            Ok(revision)
        }

        fn update(&self, _: &str, _: &[u8], _: u64) -> Result<u64, bus::KvUnwritten> {
            Err(bus::KvUnwritten { error: "a submission never updates".into(), answered: true })
        }

        fn only(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
            self.update(id, value, revision)
        }

        fn keys(&self) -> Result<Vec<String>, String> {
            let keys = self.keys.lock().unwrap().keys().cloned().collect();
            std::thread::sleep(Duration::from_millis(50));
            Ok(keys)
        }

        fn size(&self) -> Result<bus::KvSize, String> {
            Ok(bus::KvSize { bytes: 0, max_bytes: None })
        }
    }

    #[test]
    fn the_cap_holds_on_one_instance_whatever_it_answers_at_once() {
        // eight requests answered at once on one instance, a cap of two
        let (q, bounds) = (Shared::default(), capped(2, MAX_BYTES));
        let barrier = std::sync::Barrier::new(8);
        let admitted = std::thread::scope(|scope| {
            let runs: Vec<_> = (0..8)
                .map(|n| {
                    let (q, barrier) = (&q, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        submit_as(q, &bounds, &format!("p-0-{n}"), change("x"))
                    })
                })
                .collect();
            runs.into_iter().map(|run| run.join().unwrap()).collect::<Vec<_>>()
        });
        let refused: Vec<&String> = admitted.iter().filter_map(|run| run.as_ref().err()).collect();
        assert_eq!(admitted.len() - refused.len(), 2, "{refused:?}");
        assert!(refused.iter().all(|why| why.contains("at most 2 wait at once")), "{refused:?}");
        assert_eq!(q.keys.lock().unwrap().len(), 2);
    }

    #[test]
    fn a_write_the_bus_refused_says_so() {
        let record = pending_record("p-0-1", change("x"));
        let bytes = serde_json::to_vec(&record).unwrap();
        // room for the record, and not for a decision on it
        let q = Memory::bounded(bytes.len() as u64 + OWN + 10);
        q.write("p-0-1", &bytes).unwrap();
        let read = read(&q, "p-0-1").unwrap().unwrap();
        let refused = transition(&q, &read, "rejected", decided(Some("panel"), 1)).unwrap_err();
        assert!(matches!(refused, Unmoved::Refused(_)), "{refused}");
        let refused = refused.to_string();
        assert!(refused.contains("is as it was read: the bus did not take the write"), "{refused}");
        assert!(refused.contains("maximum bytes exceeded"), "{refused}");
        assert_eq!(self::read(&q, "p-0-1").unwrap().unwrap().status(), "pending");
    }

    #[test]
    fn a_claim_lives_ten_minutes_or_the_wait() {
        let defaults = Bounds::default();
        assert_eq!(defaults.claim_secs(), 600);
        assert!(defaults.sweep_every() <= Duration::from_secs(300), "a sweep within half a claim's life");
        // a short age: the claim is resolved before the bucket drops its record
        let short = Bounds { max_age_secs: 10, ..defaults };
        assert_eq!((short.claim_secs(), short.sweep_every()), (5, Duration::from_secs(1)));
        let q = Memory::default();
        q.clock.set(1000);
        submit_as(&q, &defaults, "p-1000-1", change("x")).unwrap();
        let pending = read(&q, "p-1000-1").unwrap().unwrap();
        assert!(!pending.claim_stale(&defaults, 9000), "a pending record holds no claim");
        q.clock.set(2000);
        transition(&q, &pending, "approving", decided(Some("panel"), 1990)).unwrap();
        // its age is the bus's stamp on the claim, not what the record says
        let claimed = read(&q, "p-1000-1").unwrap().unwrap();
        assert_eq!(claimed.stamped, 2000);
        assert!(!claimed.claim_stale(&defaults, 2600));
        assert!(claimed.claim_stale(&defaults, 2601));
        assert!(claimed.claim_stale(&short, 2006));
        let decided = transition(&q, &claimed, "approved", Map::new()).unwrap();
        assert!(!decided.claim_stale(&defaults, 9000), "a decided record holds no claim");
    }

    #[test]
    fn an_action_waits_its_own_time() {
        let from = |age: &str, ttl: Option<&str>| {
            Bounds::from(|name| match name {
                "VEJAS_PROPOSALS_MAX_AGE_SECS" => Some(age.to_string()),
                "VEJAS_ACTION_TTL_SECS" => ttl.map(str::to_string),
                _ => None,
            })
        };
        let wait = |age, ttl| from(age, ttl).map(|b| (b.wait_of("action"), b.wait_of("version")));
        assert_eq!(wait("604800", None), Ok((900, 302_400)));
        assert_eq!(wait("100", None), Ok((50, 50)));
        assert_eq!(wait("100", Some("30")), Ok((30, 50)));
        assert_eq!(wait("100", Some("50")), Ok((50, 50)));
        for ttl in ["29", "51"] {
            assert!(wait("100", Some(ttl)).unwrap_err().starts_with("VEJAS_ACTION_TTL_SECS="), "{ttl}");
        }
        let q = Memory::default();
        q.clock.set(100);
        let b = from("7200", Some("60")).unwrap();
        submit_as(&q, &b, "p-1-a", action("m")).unwrap();
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        assert!(!pending.past_wait(&b, 160) && pending.past_wait(&b, 161));
        q.clock.set(200);
        transition(&q, &pending, "running", Map::new()).unwrap();
        let running = read(&q, "p-1-a").unwrap().unwrap();
        assert!(!running.claim_stale(&b, 800) && running.claim_stale(&b, 801));
    }

    fn action(marker: &str) -> Map<String, Value> {
        let record = json!({"kind": "action", "tool": "t", "payload": {"file": "flows/t.vjs"},
            "shown": {"input": {"ticket": 7}}, "raw": {"input": marker}});
        record.as_object().unwrap().clone()
    }

    #[test]
    fn an_action_that_ends_keeps_nothing_raw_and_one_revision() {
        for end in ["done", "failed", "rejected", "expired", "unknown"] {
            let q = Memory::default();
            submit_as(&q, &Bounds::default(), "p-1-a", action("Wk3marker")).unwrap();
            let pending = read(&q, "p-1-a").unwrap().unwrap();
            let running = transition(&q, &pending, "running", Map::new()).unwrap();
            assert_eq!(running.record["raw"]["input"], "Wk3marker");
            assert!(q.only.borrow().is_empty(), "{end}");
            let ended = transition(&q, &running, end, Map::new()).unwrap();
            let kept = read(&q, "p-1-a").unwrap().unwrap().record;
            assert!(ended.record.get("raw").is_none() && !kept.to_string().contains("Wk3marker"), "{end}: {kept}");
            let card = crate::action::card(&running.record["shown"]).json("action", "t");
            assert!(ended.record["card"] == card && ended.record.get("shown").is_none(), "{end}: {kept}");
            assert_eq!(*q.only.borrow(), ["p-1-a"], "{end}");
        }
        // a change keeps what it holds, and its revisions
        let q = Memory::default();
        let mut fields = change("x");
        fields.insert("raw".into(), json!(1));
        submit_as(&q, &Bounds::default(), "p-1-a", fields).unwrap();
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        let rejected = transition(&q, &pending, "rejected", Map::new()).unwrap();
        assert!(rejected.record["raw"] == 1 && q.only.borrow().is_empty());
    }

    #[test]
    fn a_running_action_counts_as_waiting() {
        let q = Memory::default();
        let b = capped(1, MAX_BYTES);
        submit_as(&q, &b, "p-1-a", action("a")).unwrap();
        let pending = read(&q, "p-1-a").unwrap().unwrap();
        transition(&q, &pending, "running", Map::new()).unwrap();
        assert!(submit_as(&q, &b, "p-1-b", action("b")).unwrap_err().starts_with("1 proposals wait already"));
    }

    #[test]
    fn an_action_is_not_submitted_as_a_change_is() {
        let refused = crate::submit_proposal(std::path::Path::new("."), "action", json!({"file": "flows/a.vjs"}), "mcp", Value::Null);
        assert_eq!(refused.unwrap_err(), "kind must be set_literal or version");
        assert!(known("action") && !a_change("action"));
    }
}
