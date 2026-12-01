//! Leases on the bus: which instance runs a unit, or which part of it
//! (ADR-0020, ADR-0044 point 2).
//!
//! A unit whose trigger is not the bus runs on one instance at a time: a timer,
//! a poller, a queue read in order (ADR-0023), a partition of a Kafka topic.
//! Each part of such a unit is a key of the JetStream KV bucket `VEJAS_LEASES`:
//!
//!   - acquire  = `create`, an atomic create-if-absent: exactly one instance
//!                wins;
//!   - renew    = `update` on the revision, a compare-and-set: a holder that
//!                stalled past the TTL wakes to a newer revision and stops
//!                (fencing: two instances never *keep* running one part);
//!   - release  = `delete`, on the revision too, at a graceful stop: the next
//!                holder takes the part at once;
//!   - failover = the bucket's `max_age`, which is the TTL: a crashed holder's
//!                key ages out, and a stand-by's `create` succeeds.
//!
//! The value of a key is its holder's instance id. The bucket, the keys, the
//! values and the compare-and-set are those of every release since ADR-0020,
//! so that an instance of an earlier release and one of this one exclude each
//! other on one bus.
//!
//! A unit of one part, a singleton source, holds the key of its own name
//! ([`acquire`]). A unit of several parts shares them among the instances that
//! run it ([`Share`]): part `p` of unit `u` is the key `u.p`, and each of those
//! instances keeps a member key, `u.member.<instance>`, renewed with its
//! leases. With `M` members alive and `P` parts, an instance takes free parts
//! up to `ceil(P / M)`. One that holds more gives the excess up at its next
//! renewal: its owner stops each such part, commits, then releases it. Every
//! key of a share has a dot and no key of a singleton has one, so a key of the
//! one never names the other. A unit of one part keeps no member key:
//! `ceil(1 / M)` is 1 whatever `M` is.
//!
//! The module is synchronous (ADR-0035): a thread per unit renews its leases
//! and takes free parts, and the bus does the rest.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::bus;

/// The bucket, as ADR-0020 named it.
const BUCKET: &str = "VEJAS_LEASES";

/// How often an instance tries again to take what is free: a stand-by's
/// retry, which ADR-0020 keeps at one second, without a knob.
const RETRY: Duration = Duration::from_secs(1);

/// How soon the thread of a unit notices that it has to stop.
const TICK: Duration = Duration::from_millis(200);

/// A part whose work keeps failing for this many TTLs is given up, so that
/// another instance can try it.
const FAILING_TTLS: u32 = 3;

/// How long a share waits, when it opens its watch, for the keys already
/// there: a view that has not caught up counts fewer members than there are.
const CATCH_UP: Duration = Duration::from_secs(1);

/// This process's identity, stable for its lifetime: `VEJAS_INSTANCE`, else
/// the host and the pid, unique enough to tell holders apart.
pub fn instance_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| {
        if let Ok(v) = std::env::var("VEJAS_INSTANCE") {
            if !v.is_empty() {
                return v;
            }
        }
        let host = std::env::var("HOSTNAME")
            .ok()
            .filter(|h| !h.is_empty())
            .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
            .map(|h| h.trim().to_string())
            .unwrap_or_else(|| "host".into());
        format!("{host}-{}", std::process::id())
    })
}

/// The TTL a new bucket gets as its `max_age`: `VEJAS_LEASE_TTL_SECS`, 10 s
/// by default, which matches the real pollers' `INTERVAL_SECS ≥ 60`.
fn ttl() -> Duration {
    let secs = std::env::var("VEJAS_LEASE_TTL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&s| s > 0)
        .unwrap_or(10);
    Duration::from_secs(secs)
}

/// The key of a standalone connector's source on a queue (ADR-0023,
/// ADR-0026): `queue_key("mq", "DEV.QUEUE.1")` is `mq_source_DEV_QUEUE_1`.
pub fn queue_key(connector: &str, queue: &str) -> String {
    let queue: String = queue
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format!("{connector}_source_{queue}")
}

/// The lease bucket, opened.
#[derive(Clone)]
pub struct Bucket {
    kv: bus::Kv,
    ttl: Duration,
}

impl Bucket {
    /// Open the bucket, made with `max_age` = `VEJAS_LEASE_TTL_SECS` if it is not there. None
    /// if JetStream KV is unavailable: the caller then runs unleased, as a
    /// single instance does.
    pub fn open(js: &bus::JetStream) -> Option<Bucket> {
        let kv = js.key_value(&bus::KvConfig {
            bucket: BUCKET.to_string(),
            max_age: ttl(),
            history: 1,
        })?;
        // The TTL is the bucket's own: a bucket made by an instance with
        // another VEJAS_LEASE_TTL_SECS keeps its age, and a lease renewed at
        // another pace would age out under a live holder.
        let age = kv.max_age();
        let ttl = if age.is_zero() { ttl() } else { age };
        Some(Bucket { kv, ttl })
    }
}

/// Block until this instance holds `key`, the lease of a unit of one part,
/// and return it: its thread renews it until it is dropped, which releases
/// it. None if `alive` goes false first (asked to stop while standing by).
/// `who` is the name the log lines start with (`vejas`, `vejas-mq`).
pub fn acquire(bucket: &Bucket, key: &str, who: &str, alive: impl Fn() -> bool) -> Option<Lease> {
    acquire_as(bucket, key, who, instance_id(), alive)
}

fn acquire_as(bucket: &Bucket, key: &str, who: &str, id: &str, alive: impl Fn() -> bool) -> Option<Lease> {
    let share = Share::start(bucket, Keys::One(key.to_string()), who, id);
    loop {
        if !alive() {
            return None; // dropped: what its thread took meanwhile is released
        }
        // taken, or taken and already lost, which the caller learns from it
        if share.inner.lost.load(Ordering::SeqCst) || !share.inner.state().held.is_empty() {
            return Some(Lease { share });
        }
        thread::sleep(TICK);
    }
}

/// The lease of a unit of one part, held by this instance. Its thread renews
/// it; dropping it releases it, so that a stand-by takes it at once.
pub struct Lease {
    share: Share,
}

impl Lease {
    /// True once the lease is lost: another instance holds it, or it aged
    /// out while this one stalled. The unit stops, and takes it again with
    /// [`acquire`].
    pub fn lost(&self) -> bool {
        self.share.inner.lost.load(Ordering::SeqCst)
    }

    /// [`Lease::lost`], for another thread to ask. Once the lease is dropped
    /// it says false, so that a watcher that outlives it never stops what runs
    /// after it.
    pub fn watcher(&self) -> impl Fn() -> bool + Send + 'static {
        let inner = self.share.inner.clone();
        move || inner.lost.load(Ordering::SeqCst) && !inner.stop.load(Ordering::SeqCst)
    }
}

/// A part this instance holds, from the time it took it. A part lost and
/// taken again is another `Held`, so that its owner starts it again from its
/// last commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Held {
    pub part: u32,
    taken: u64,
}

/// The parts of a unit, shared among the instances that run it (ADR-0044,
/// point 2). Its thread renews what it holds, keeps this instance's member
/// key, and takes free parts up to its share. Its owner runs what
/// [`Share::running`] says:
///
///   - a part that comes in it starts from its last commit;
///   - a part that leaves it stops; then, if [`Share::renew`] says the lease
///     still holds, the owner commits and [`Share::release`]s it. If not, the
///     part was lost and nothing is committed;
///   - before each commit, [`Share::renew`] fences: false, and the part is
///     lost.
///
/// Dropping it releases what it still holds and deletes the member key: the
/// owner stops and commits every part first.
pub struct Share {
    inner: Arc<Inner>,
}

impl Share {
    /// Run `unit`'s share on this instance. It takes nothing until
    /// [`Share::set_parts`] says how many parts there are. `unit` is a key
    /// token: letters, digits, `_` and `-` (anything else becomes `_`).
    pub fn join(bucket: &Bucket, unit: &str, who: &str) -> Share {
        Share::join_as(bucket, unit, who, instance_id())
    }

    fn join_as(bucket: &Bucket, unit: &str, who: &str, id: &str) -> Share {
        let unit = unit
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
            .collect();
        Share::start(bucket, Keys::Share(unit), who, id)
    }

    fn start(bucket: &Bucket, keys: Keys, who: &str, id: &str) -> Share {
        let parts = u32::from(matches!(keys, Keys::One(_)));
        let inner = Arc::new(Inner {
            kv: bucket.kv.clone(),
            ttl: bucket.ttl,
            id: id.to_string(),
            who: who.to_string(),
            keys,
            state: Mutex::new(State { parts, ..State::default() }),
            stop: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            #[cfg(test)]
            paused: AtomicBool::new(false),
        });
        let renewing = inner.clone();
        thread::Builder::new()
            .name("lease".into())
            .spawn(move || renewing.run())
            .expect("a thread for the leases");
        Share { inner }
    }

    /// The unit has `parts` parts now (a topic's partitions, read again every
    /// 30 s). Until it is said, this instance is no member of the share.
    pub fn set_parts(&self, parts: u32) {
        let mut state = self.inner.state();
        state.parts = parts;
        for (index, part) in state.held.iter_mut() {
            if *index >= parts && part.give_up.is_none() {
                part.give_up = Some(GiveUp::Gone);
            }
        }
    }

    /// What the owner runs: the parts held and not given up.
    pub fn running(&self) -> Vec<Held> {
        self.inner
            .state()
            .held
            .iter()
            .filter(|(_, part)| part.give_up.is_none())
            .map(|(&part, held)| Held { part, taken: held.taken })
            .collect()
    }

    /// Renew `held` now, before a commit: the fence. False if the lease is
    /// lost; the owner then commits nothing.
    pub fn renew(&self, held: Held) -> bool {
        let mut state = self.inner.state();
        state.holds(held) && self.inner.renew(&mut state, held.part)
    }

    /// Release `held`, once its owner has stopped it and committed. Nothing
    /// if it is not held any more.
    pub fn release(&self, held: Held) {
        let mut state = self.inner.state();
        if !state.holds(held) {
            return;
        }
        let Some(part) = state.held.remove(&held.part) else { return };
        let failing = part.give_up == Some(GiveUp::Failing);
        self.inner.release(held.part, &part);
        if failing {
            // others try it first: this instance takes it again after a TTL
            state.cooling.insert(held.part, Instant::now() + self.inner.ttl);
        }
    }

    /// The work of `held` failed (a fetch): after three TTLs of nothing but
    /// failures, the part is given up.
    pub fn failed(&self, held: Held) {
        let mut state = self.inner.state();
        if state.holds(held) {
            if let Some(part) = state.held.get_mut(&held.part) {
                part.failing.get_or_insert_with(Instant::now);
            }
        }
    }

    /// The work of `held` succeeded: it is not failing.
    pub fn worked(&self, held: Held) {
        let mut state = self.inner.state();
        if state.holds(held) {
            if let Some(part) = state.held.get_mut(&held.part) {
                part.failing = None;
            }
        }
    }

    /// Tests: a crash. The thread stops, and nothing is released: the keys
    /// age out, as those of a process killed with `kill -9`.
    #[cfg(test)]
    fn crash(self) {
        self.inner.stop.store(true, Ordering::SeqCst);
        std::mem::forget(self);
    }

    /// Tests: a stall. The thread renews nothing while it lasts.
    #[cfg(test)]
    fn pause(&self, paused: bool) {
        self.inner.paused.store(paused, Ordering::SeqCst);
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        // the thread takes nothing more once it sees `stop`, which it reads
        // under the lock that this takes, so nothing it takes is left behind
        self.inner.stop.store(true, Ordering::SeqCst);
        let mut state = self.inner.state();
        for (index, part) in std::mem::take(&mut state.held) {
            self.inner.release(index, &part);
        }
        if state.member {
            let _ = self.inner.kv.delete(&self.inner.member_key());
        }
    }
}

/// How the keys of a unit are named.
enum Keys {
    /// One part, under the unit's own key: a singleton (ADR-0020).
    One(String),
    /// Part `p` under `{unit}.{p}`, the members under `{unit}.member.`.
    Share(String),
}

impl Keys {
    fn part(&self, part: u32) -> String {
        match self {
            Keys::One(key) => key.clone(),
            Keys::Share(unit) => format!("{unit}.{part}"),
        }
    }
}

/// The member key of instance `id` in the share of `unit`.
fn member_key(unit: &str, id: &str) -> String {
    format!("{unit}.member.{}", token(id))
}

/// An instance id as a key token: letters, digits, `_` and `-` as they are,
/// any other byte as `=` and two hex digits. Two ids never give one token,
/// and a token has no dot.
fn token(id: &str) -> String {
    let mut token = String::with_capacity(id.len());
    for byte in id.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            token.push(byte as char);
        } else {
            token.push_str(&format!("={byte:02X}"));
        }
    }
    token
}

/// Why a held part is given up: its owner stops it, commits, releases it.
#[derive(Clone, Copy, PartialEq)]
enum GiveUp {
    /// More than this instance's share.
    Excess,
    /// Its work kept failing for three TTLs.
    Failing,
    /// The unit no longer has it.
    Gone,
}

struct Part {
    /// The revision it was taken at, which names this holding.
    taken: u64,
    revision: u64,
    renewed: Instant,
    give_up: Option<GiveUp>,
    /// Since when its work has failed without a success.
    failing: Option<Instant>,
}

#[derive(Default)]
struct State {
    parts: u32,
    held: BTreeMap<u32, Part>,
    /// Parts given up for failing, not taken again by this instance before.
    cooling: BTreeMap<u32, Instant>,
    /// The member key was written.
    member: bool,
}

impl State {
    fn holds(&self, held: Held) -> bool {
        self.held.get(&held.part).is_some_and(|part| part.taken == held.taken)
    }

    fn running(&self) -> usize {
        self.held.values().filter(|part| part.give_up.is_none()).count()
    }
}

struct Inner {
    kv: bus::Kv,
    ttl: Duration,
    id: String,
    who: String,
    keys: Keys,
    state: Mutex<State>,
    /// The owner let the unit go: its thread takes and renews nothing more.
    stop: AtomicBool,
    /// A unit of one part lost its lease, and does not take it again.
    lost: AtomicBool,
    #[cfg(test)]
    paused: AtomicBool,
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A lease is renewed at a third of the TTL, well inside it, so that a
    /// slow round never lets it age out under a live holder.
    fn every(&self) -> Duration {
        self.ttl / 3
    }

    fn member_key(&self) -> String {
        match &self.keys {
            Keys::One(key) => key.clone(),
            Keys::Share(unit) => member_key(unit, &self.id),
        }
    }

    /// The thread of a unit: every tick, renew what is due; every second,
    /// take free parts up to the share; at each renewal of the member key,
    /// give up the excess.
    fn run(self: Arc<Self>) {
        let mut view = View::default();
        let mut blind = false;
        let mut next_try = Instant::now();
        let mut next_member = Instant::now();
        while !self.stop.load(Ordering::SeqCst) {
            #[cfg(test)]
            if self.paused.load(Ordering::SeqCst) {
                thread::sleep(TICK);
                continue;
            }
            let now = Instant::now();
            self.renew_due(now);
            self.give_up_failing(now);
            if let Keys::Share(unit) = &self.keys {
                let member = self.state().parts > 0;
                let renewal = member && now >= next_member;
                if renewal {
                    self.keep_member();
                    next_member = now + self.every();
                }
                if member && (renewal || now >= next_try) {
                    match view.refresh(&self.kv, unit, self.ttl) {
                        Err(e) if !blind => {
                            eprintln!(
                                "[{}] lease {unit}: the share's keys cannot be watched ({e}); this instance counts itself alone, and tries every part it does not hold",
                                self.who
                            );
                            blind = true;
                        }
                        Err(_) => {}
                        Ok(()) => blind = false,
                    }
                    let members = view.members(&self.member_key());
                    if renewal {
                        self.give_up_excess(members);
                    }
                    if now >= next_try {
                        self.take_free(members, &view);
                        next_try = now + RETRY;
                    }
                }
            } else if now >= next_try {
                self.take_free(1, &view);
                next_try = now + RETRY;
            }
            thread::sleep(TICK);
        }
    }

    fn renew_due(&self, now: Instant) {
        let due: Vec<u32> = self
            .state()
            .held
            .iter()
            .filter(|(_, part)| now.duration_since(part.renewed) >= self.every())
            .map(|(&index, _)| index)
            .collect();
        for index in due {
            let mut state = self.state();
            if self.stop.load(Ordering::SeqCst) {
                return;
            }
            if state.held.contains_key(&index) {
                self.renew(&mut state, index);
            }
        }
    }

    /// The compare-and-set on the part's revision. A failure means another
    /// instance wrote the key since, or the bucket aged it out: the part is
    /// lost, and its owner must stop it.
    fn renew(&self, state: &mut State, index: u32) -> bool {
        let key = self.keys.part(index);
        let Some(part) = state.held.get_mut(&index) else { return false };
        let since = part.renewed.elapsed();
        match self.kv.update(&key, self.id.as_bytes(), part.revision) {
            Ok(revision) => {
                part.revision = revision;
                part.renewed = Instant::now();
                if since > self.ttl / 2 {
                    eprintln!(
                        "[{}] lease renewed late: {key}, {:.1} s after its last renewal, with a TTL of {:.0} s",
                        self.who,
                        since.as_secs_f64(),
                        self.ttl.as_secs_f64()
                    );
                }
                true
            }
            Err(e) => {
                state.held.remove(&index);
                if matches!(self.keys, Keys::One(_)) {
                    self.lost.store(true, Ordering::SeqCst);
                }
                eprintln!(
                    "[{}] lease lost: {key}: the renewal {:.1} s after the last one failed ({e}); the part stops here",
                    self.who,
                    since.as_secs_f64()
                );
                false
            }
        }
    }

    /// The compare-and-delete: never what another instance wrote since.
    fn release(&self, index: u32, part: &Part) {
        let key = self.keys.part(index);
        match self.kv.delete_if(&key, part.revision) {
            Ok(()) => eprintln!("[{}] lease released: {key}", self.who),
            Err(e) => eprintln!("[{}] lease release failed for {key}: {e}", self.who),
        }
    }

    fn keep_member(&self) {
        let mut state = self.state();
        if self.stop.load(Ordering::SeqCst) {
            return;
        }
        state.member |= self.kv.put(&self.member_key(), self.id.as_bytes()).is_ok();
    }

    fn give_up_failing(&self, now: Instant) {
        let mut state = self.state();
        for (&index, part) in state.held.iter_mut() {
            let Some(since) = part.failing else { continue };
            if part.give_up.is_none() && now.duration_since(since) >= self.ttl * FAILING_TTLS {
                part.give_up = Some(GiveUp::Failing);
                eprintln!(
                    "[{}] lease {}: its work has failed for {:.0} s; it stops and is released, so that another instance can try it",
                    self.who,
                    self.keys.part(index),
                    now.duration_since(since).as_secs_f64()
                );
            }
        }
    }

    /// More parts running than `ceil(P / M)`: the highest are given up.
    fn give_up_excess(&self, members: usize) {
        let mut state = self.state();
        let share = state.parts.div_ceil(members.max(1) as u32) as usize;
        let mut excess = state.running().saturating_sub(share);
        let parts = state.parts;
        for (&index, part) in state.held.iter_mut().rev() {
            if excess == 0 {
                break;
            }
            if part.give_up.is_none() {
                part.give_up = Some(GiveUp::Excess);
                excess -= 1;
                eprintln!(
                    "[{}] lease {}: more than this instance's share ({share} of {parts} parts, {members} instances); it stops and is released",
                    self.who,
                    self.keys.part(index)
                );
            }
        }
    }

    /// Take free parts, lowest first, up to `ceil(P / M)`. A unit of one part
    /// tries its key, once lost no more.
    fn take_free(&self, members: usize, view: &View) {
        let now = Instant::now();
        let (parts, share) = {
            let mut state = self.state();
            state.cooling.retain(|_, until| *until > now);
            (state.parts, state.parts.div_ceil(members.max(1) as u32) as usize)
        };
        for index in 0..parts {
            let mut state = self.state();
            if self.stop.load(Ordering::SeqCst) || self.lost.load(Ordering::SeqCst) || state.running() >= share {
                return;
            }
            if state.held.contains_key(&index) || state.cooling.contains_key(&index) || view.taken(index) {
                continue;
            }
            let key = self.keys.part(index);
            if let Ok(revision) = self.kv.create(&key, self.id.as_bytes()) {
                eprintln!("[{}] lease acquired: {key} ({})", self.who, self.id);
                state.held.insert(
                    index,
                    Part {
                        taken: revision,
                        revision,
                        renewed: Instant::now(),
                        give_up: None,
                        failing: None,
                    },
                );
            }
        }
    }
}

/// What a share's thread knows of its unit: each key under it that holds a
/// value, with when this instance last saw it written. A key not written
/// again within the TTL aged out of the bucket, and leaves the view too.
#[derive(Default)]
struct View {
    watch: Option<bus::KvWatch>,
    seen: HashMap<String, Instant>,
}

impl View {
    fn refresh(&mut self, kv: &bus::Kv, unit: &str, ttl: Duration) -> Result<(), String> {
        let mut caught_up = true;
        if self.watch.is_none() {
            self.seen.clear();
            self.watch = Some(kv.watch_under(unit)?);
            caught_up = false;
        }
        let prefix = format!("{unit}.");
        // never so long that what this instance holds would go unrenewed
        let deadline = Instant::now() + CATCH_UP.min(ttl / 4);
        while let Some(watch) = self.watch.as_mut() {
            let within = if caught_up { Duration::ZERO } else { deadline.saturating_duration_since(Instant::now()) };
            match watch.next_change(within) {
                Ok(Some(change)) => {
                    let key = change.key.strip_prefix(&prefix).unwrap_or(&change.key).to_string();
                    if change.put {
                        self.seen.insert(key, Instant::now());
                    } else {
                        self.seen.remove(&key);
                    }
                    caught_up |= change.pending == 0;
                }
                Ok(None) => break,
                // opened again at the next refresh, from the keys there are
                Err(_) => self.watch = None,
            }
        }
        self.seen.retain(|_, at| at.elapsed() < ttl);
        Ok(())
    }

    /// The members alive, this instance among them.
    fn members(&self, me: &str) -> usize {
        let me = me.split_once('.').map_or(me, |(_, rest)| rest);
        let others = self.seen.keys().filter(|key| key.starts_with("member.") && key.as_str() != me).count();
        others + 1
    }

    fn taken(&self, part: u32) -> bool {
        self.seen.contains_key(&part.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::live::Server;
    use std::collections::BTreeSet;

    #[test]
    fn queue_key_is_namespaced_and_sanitised() {
        assert_eq!(queue_key("amqp", "DEV.QUEUE.1"), "amqp_source_DEV_QUEUE_1");
        assert_eq!(queue_key("amqp", "orders"), "amqp_source_orders");
        assert_eq!(queue_key("mq", "DEV.QUEUE.1"), "mq_source_DEV_QUEUE_1");
        assert_eq!(queue_key("mq", "orders"), "mq_source_orders");
    }

    /// A singleton's key is letters, digits and `_`: the runtime's unit token,
    /// or a queue key. Every key of a share has a dot, and an instance's token
    /// none, so that a member key is one of the share's three-token keys.
    #[test]
    fn a_share_keeps_its_keys_apart_from_a_singletons() {
        let unit = Keys::Share("connector_kafka".into());
        assert_eq!(unit.part(0), "connector_kafka.0");
        assert_eq!(unit.part(11), "connector_kafka.11");
        assert_eq!(member_key("connector_kafka", "host.example.com-42"), "connector_kafka.member.host=2Eexample=2Ecom-42");
        assert_eq!(Keys::One("connector_tick".into()).part(0), "connector_tick");
        for id in ["a.b", "a_b", "a=2Eb", "a b", "é", "A", "a-1"] {
            assert!(!token(id).contains('.'), "{id}");
        }
        let ids = ["a.b", "a_b", "a=2Eb", "a=b", "a=3Db"];
        let tokens: BTreeSet<String> = ids.iter().map(|id| token(id)).collect();
        assert_eq!(tokens.len(), ids.len(), "two ids never give one token: {tokens:?}");
    }

    /// The members a view counts: the member keys seen, this instance always.
    #[test]
    fn a_view_counts_the_members_it_saw_and_itself() {
        let mut view = View::default();
        let me = member_key("u", "A");
        assert_eq!(view.members(&me), 1, "alone, before its own key is seen");
        for key in ["member.A", "member.B", "3", "member.C"] {
            view.seen.insert(key.into(), Instant::now());
        }
        assert_eq!(view.members(&me), 3);
        assert!(view.taken(3) && !view.taken(0));
    }

    /// The bucket on a server of the test's own, with a TTL of `secs`.
    fn bucket(server: &Server, secs: u64) -> Bucket {
        let js = bus::connect(&server.url()).unwrap().jetstream();
        let made = js.key_value(&bus::KvConfig {
            bucket: BUCKET.into(),
            max_age: Duration::from_secs(secs),
            history: 1,
        });
        assert!(made.is_some(), "the bucket");
        let bucket = Bucket::open(&js).expect("the bucket opens");
        assert_eq!(bucket.ttl, Duration::from_secs(secs), "the TTL is the bucket's own age");
        bucket
    }

    fn until(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < within, "never happened within {within:?}: {what}");
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// One round of a share's owner, as a driver does it: it runs what
    /// `running` says, and lets go of what it no longer says. The fence, the
    /// commit, the release. The parts it runs come back.
    fn own(share: &Share, runs: &mut BTreeSet<Held>) -> Vec<u32> {
        let now: BTreeSet<Held> = share.running().into_iter().collect();
        for gone in runs.difference(&now).copied().collect::<Vec<_>>() {
            if share.renew(gone) {
                // the owner commits here
                share.release(gone);
            }
            runs.remove(&gone);
        }
        runs.extend(now);
        runs.iter().map(|held| held.part).collect()
    }

    fn holder(bucket: &Bucket, key: &str) -> Option<String> {
        bucket.kv.get(key).unwrap().map(|value| String::from_utf8_lossy(&value).into_owned())
    }

    // Against a real server, like every test that needs one: excluded from the
    // default run. Run: cargo test lease:: -- --ignored

    #[test]
    #[ignore]
    fn lease_is_mutually_exclusive() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let held = acquire_as(&bucket, "unit_x", "test", "A", || true).expect("the first acquires");
        assert!(bucket.kv.create("unit_x", b"other").is_err(), "a second cannot acquire while it is held");
        thread::sleep(Duration::from_millis(2500));
        assert!(!held.lost(), "renewed past two TTLs");
        assert!(bucket.kv.create("unit_x", b"other").is_err(), "still held");
        drop(held);
        assert!(bucket.kv.create("unit_x", b"other").is_ok(), "after the release a new holder acquires");
    }

    // CAS fencing: an update with a stale revision fails, so that a paused
    // leader that wakes cannot renew over a new one.
    #[test]
    #[ignore]
    fn stale_revision_is_fenced() {
        let server = Server::start();
        let bucket = bucket(&server, 10);
        let kv = &bucket.kv;
        let r1 = kv.create("unit_f", b"a").expect("create");
        let r2 = kv.update("unit_f", b"a", r1).expect("first renew");
        assert!(kv.update("unit_f", b"a", r1).is_err(), "stale revision fenced");
        assert!(kv.update("unit_f", b"a", r2).is_ok(), "current revision renews");
        assert!(kv.delete_if("unit_f", r2).is_err(), "a stale revision deletes nothing");
        assert!(kv.get("unit_f").unwrap().is_some());
    }

    /// An instance of an earlier release holds a lease as core/src/cluster.rs
    /// and the connectors' lease.rs did up to ADR-0044 step 2: `create` with
    /// its id as the value, `update` on the revision, `delete`, under the
    /// unit's own key. It and this release exclude each other, both ways.
    #[test]
    #[ignore]
    fn an_earlier_release_and_this_one_exclude_each_other() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let kv = &bucket.kv;
        for key in ["connector_tick", &queue_key("amqp", "orders"), &queue_key("mq", "DEV.QUEUE.1")] {
            // the earlier release holds it and renews it, past several TTLs
            let first = kv.create(key, b"old-1").expect("the earlier release acquires");
            thread::scope(|s| {
                let renewing = s.spawn(|| {
                    let mut revision = first;
                    for _ in 0..8 {
                        thread::sleep(Duration::from_millis(300));
                        revision = kv.update(key, b"old-1", revision).expect("the earlier release renews");
                    }
                });
                let start = Instant::now();
                let got = acquire_as(&bucket, key, "test", "new-2", || start.elapsed() < Duration::from_millis(2200));
                assert!(got.is_none(), "{key}: this release stands by while the earlier one holds it");
                renewing.join().unwrap();
            });
            assert_eq!(holder(&bucket, key).as_deref(), Some("old-1"));
            // the earlier release stops: its delete hands the lease over at once
            kv.delete(key).unwrap();
            let start = Instant::now();
            let new = acquire_as(&bucket, key, "test", "new-2", || start.elapsed() < Duration::from_secs(3))
                .expect("this release takes it after the delete");
            assert!(start.elapsed() < Duration::from_millis(1500), "{key}: at once, not after a TTL");
            assert_eq!(holder(&bucket, key).as_deref(), Some("new-2"), "the value is the instance id, as before");
            // now the earlier release stands by: its create fails, past several TTLs
            for _ in 0..8 {
                assert!(kv.create(key, b"old-1").is_err(), "{key}: the earlier release cannot take it");
                thread::sleep(Duration::from_millis(300));
            }
            assert!(!new.lost());
            drop(new);
            let revision = kv.create(key, b"old-1").expect("the earlier release takes it once this one let it go");
            kv.delete_if(key, revision).unwrap();
        }
        // a share's keys sit beside them and take none of them
        let share = Share::join_as(&bucket, "connector_tick", "test", "new-2");
        share.set_parts(2);
        let mut runs = BTreeSet::new();
        until("the share takes its two parts", Duration::from_secs(5), || own(&share, &mut runs) == [0, 1]);
        assert_eq!(holder(&bucket, "connector_tick"), None, "the singleton's key is not one of them");
        assert_eq!(holder(&bucket, "connector_tick.0").as_deref(), Some("new-2"));
        assert_eq!(holder(&bucket, "connector_tick.member.new-2").as_deref(), Some("new-2"));
    }

    /// P = 4: one member takes them all; a second joins and the first gives
    /// two up, which the second takes; the second leaves and the first takes
    /// them all again.
    #[test]
    #[ignore]
    fn a_share_follows_its_members() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_x", "test", "A");
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        thread::sleep(Duration::from_millis(1500));
        assert!(own(&a, &mut runs_a).is_empty(), "no part taken before the unit says how many it has");
        a.set_parts(4);
        until("A takes the four parts alone", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1, 2, 3]);

        let b = Share::join_as(&bucket, "kafka_x", "test", "B");
        b.set_parts(4);
        until("A gives two up and B takes them", Duration::from_secs(10), || {
            let (on_a, on_b) = (own(&a, &mut runs_a), own(&b, &mut runs_b));
            on_a.len() == 2 && on_b.len() == 2
        });
        let on_a = own(&a, &mut runs_a);
        assert_eq!(on_a, [0, 1], "the highest parts were given up");
        assert_eq!(own(&b, &mut runs_b), [2, 3]);
        for part in 0..4 {
            let expected = if part < 2 { "A" } else { "B" };
            assert_eq!(holder(&bucket, &format!("kafka_x.{part}")).as_deref(), Some(expected));
        }
        // stable: nothing moves over several renewals
        for _ in 0..20 {
            thread::sleep(Duration::from_millis(100));
            assert_eq!((own(&a, &mut runs_a), own(&b, &mut runs_b)), (vec![0, 1], vec![2, 3]));
        }

        // B leaves: it stops, commits and releases its parts, then lets the unit go
        for held in std::mem::take(&mut runs_b) {
            assert!(b.renew(held));
            b.release(held);
        }
        drop(b);
        let start = Instant::now();
        until("A takes all four again", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1, 2, 3]);
        assert!(start.elapsed() < Duration::from_millis(2500), "at once, not after a TTL: {:?}", start.elapsed());

        // the topic grows to six partitions, then shrinks to three
        a.set_parts(6);
        until("A takes the two new parts", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1, 2, 3, 4, 5]);
        a.set_parts(3);
        assert_eq!(own(&a, &mut runs_a), [0, 1, 2], "the parts the unit no longer has stop at once");
        for part in 3..6 {
            assert_eq!(holder(&bucket, &format!("kafka_x.{part}")), None, "part {part} released");
        }
    }

    /// A member that crashes releases nothing: its parts are taken once its
    /// keys aged out, after the TTL and not before.
    #[test]
    #[ignore]
    fn a_crashed_members_parts_are_taken_after_the_ttl() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_c", "test", "A");
        a.set_parts(4);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes the four", Duration::from_secs(5), || own(&a, &mut runs_a).len() == 4);
        let b = Share::join_as(&bucket, "kafka_c", "test", "B");
        b.set_parts(4);
        until("two each", Duration::from_secs(10), || {
            let (on_a, on_b) = (own(&a, &mut runs_a), own(&b, &mut runs_b));
            on_a.len() == 2 && on_b.len() == 2
        });
        b.crash();
        let start = Instant::now();
        until("A takes B's two parts", Duration::from_secs(8), || own(&a, &mut runs_a).len() == 4);
        let took = start.elapsed();
        // B's last renewal was at most a third of the TTL and a tick before
        assert!(took >= Duration::from_millis(1100), "not before B's keys aged out: {took:?}");
        assert!(took <= Duration::from_millis(4500), "within the TTL and a retry: {took:?}");
        for part in 0..4 {
            assert_eq!(holder(&bucket, &format!("kafka_c.{part}")).as_deref(), Some("A"));
        }
    }

    /// A holder that stalls past the TTL loses its part to another; when it
    /// wakes its fence fails, so it commits nothing, it stops the part, and
    /// its release does not touch the new holder's lease.
    #[test]
    #[ignore]
    fn a_stalled_holder_is_fenced() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_s", "test", "A");
        a.set_parts(1);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes the part", Duration::from_secs(5), || own(&a, &mut runs_a) == [0]);
        let held = *runs_a.first().unwrap();
        a.pause(true);
        let b = Share::join_as(&bucket, "kafka_s", "test", "B");
        b.set_parts(1);
        until("B takes it once A's lease aged out", Duration::from_secs(6), || own(&b, &mut runs_b) == [0]);
        assert!(!a.renew(held), "A wakes: its fence fails, and it commits nothing");
        a.pause(false);
        assert!(!a.running().contains(&held), "A no longer runs it");
        a.release(held);
        assert_eq!(holder(&bucket, "kafka_s.0").as_deref(), Some("B"), "A's release left B's lease alone");
        thread::sleep(Duration::from_millis(1500));
        assert_eq!(own(&b, &mut runs_b), [0], "B keeps it");
        assert!(b.renew(*runs_b.first().unwrap()));

        // the same, for a unit of one part: the lease is lost, for good
        let one = acquire_as(&bucket, "unit_s", "test", "A", || true).expect("acquired");
        one.share.pause(true);
        let start = Instant::now();
        let other = acquire_as(&bucket, "unit_s", "test", "B", || start.elapsed() < Duration::from_secs(5))
            .expect("another takes it once it aged out");
        one.share.pause(false);
        until("the stalled one learns it lost it", Duration::from_secs(3), || one.lost());
        let watcher = one.watcher();
        assert!(watcher());
        drop(one);
        assert!(!watcher(), "a watcher says nothing once its lease is dropped");
        assert_eq!(holder(&bucket, "unit_s").as_deref(), Some("B"), "its drop released nothing of B's");
        assert!(!other.lost());
    }

    /// P = 1 on two instances: the holder's work keeps failing, and after
    /// three TTLs it gives the part up; the other takes it, and the first does
    /// not take it back meanwhile.
    #[test]
    #[ignore]
    fn a_failing_part_is_given_up_after_three_ttls() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_f", "test", "A");
        a.set_parts(1);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes the part", Duration::from_secs(5), || own(&a, &mut runs_a) == [0]);
        let held = *runs_a.first().unwrap();
        let b = Share::join_as(&bucket, "kafka_f", "test", "B");
        b.set_parts(1);
        // a success clears what failed before it
        a.failed(held);
        thread::sleep(Duration::from_millis(2000));
        a.worked(held);
        let start = Instant::now();
        while a.running().contains(&held) {
            a.failed(held);
            assert!(start.elapsed() < Duration::from_secs(6), "never given up");
            thread::sleep(Duration::from_millis(100));
        }
        let after = start.elapsed();
        assert!(after >= Duration::from_millis(2900), "not before three TTLs of failures: {after:?}");
        assert!(after <= Duration::from_millis(3600), "at the first tick past three TTLs: {after:?}");
        // the owner stops it, commits, releases it
        assert!(own(&a, &mut runs_a).is_empty());
        until("B takes it", Duration::from_secs(3), || own(&b, &mut runs_b) == [0]);
        assert_eq!(holder(&bucket, "kafka_f.0").as_deref(), Some("B"));
        assert!(a.running().is_empty(), "A did not take it back");
    }
}
