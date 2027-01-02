//! Leases on the bus: which instance runs a unit, or which part of it
//! (ADR-0020, ADR-0044 point 2).
//!
//! A unit whose trigger is not the bus runs on one instance at a time: a timer,
//! a poller, a queue read in order (ADR-0023), a partition of a Kafka topic.
//! Each part of such a unit is a key of the JetStream KV bucket `VEJAS_LEASES`:
//!
//!   - acquire = `create`, an atomic create-if-absent: exactly one instance
//!     wins;
//!   - renew = `update` on the revision, a compare-and-set: a holder that
//!     stalled past the TTL wakes to a newer revision and stops (fencing: two
//!     instances never *keep* running one part);
//!   - release = `delete`, on the revision too, at a graceful stop: the next
//!     holder takes the part at once;
//!   - failover = the bucket's `max_age`, which is the TTL: a crashed holder's
//!     key ages out, and a stand-by's `create` succeeds. A key the bus keeps
//!     all the same, at one revision for a TTL and [`UNRENEWED`] on the
//!     stand-by's own clock, has no holder: the stand-by takes it by an
//!     `update` on that revision.
//!
//! The value of a key is its holder's instance id. The bucket, the keys, the
//! values and the compare-and-set are those of every release since ADR-0020,
//! so that an instance of an earlier release and one of this one exclude each
//! other on one bus.
//!
//! A unit of one part, a singleton source, holds the key of its own name
//! ([`stand_by`]). In a cluster (`VEJAS_CLUSTER=1`) it never runs without it:
//! while the bucket cannot be opened, it stands by.
//!
//! A unit of several parts shares them among the instances that run it
//! ([`Share`]): part `p` of unit `u` is the key `u.p`, and each of those
//! instances keeps a member key, `u.member.<instance>`, renewed with its
//! leases. With `M` members alive and `P` parts, an instance takes free parts
//! up to `ceil(P / M)`. One that holds more gives the excess up at its next
//! renewal: its owner stops each such part, commits, then releases it. A part
//! whose work keeps failing on an instance is given up too, while another
//! member is alive, and that instance marks it,
//! `u.failing.<p>.<instance>`, for three TTLs: its cool-down, during which it
//! does not take the part again. An instance that is alone keeps such a part
//! and tries on, without a mark. A mark is deleted by its instance when the
//! cool-down ends, and every
//! instance ignores a mark older than three TTLs, so that one left behind
//! counts for nobody. Another instance may take a marked part above its share
//! when no live member without a mark on it is below its share (ADR-0044
//! point 2, amendment A); such a member takes it within its own. A part taken
//! above the share counts in it once its work succeeds there. Until then its
//! taker gives up none of its own parts for it, and gives it up when a live
//! member without a mark on it has room. So a part that fails on one instance
//! moves and stays, and one that fails everywhere is tried by each instance
//! in turn and moves no other part.
//! Every key of a share has a dot and no key of a singleton has one, so a key
//! of the one never names the other.
//!
//! A holder learns of most losses from a renewal refused on its revision. Any
//! other error says nothing of the key, and the renewal is tried again. A
//! holder whose renewals stop coming back, or keep failing, counts its lease
//! lost a fifth of a TTL before its key could age out (`Inner::deadline`): a
//! holder cut off from the bus stops before another instance can take its
//! part. A renewal goes
//! out once the one before it is back, so on a bus that answers every write
//! late the renewals go out back to back, and two answers must fit in the
//! deadline: each must come back within about 0.4 TTL, 4 s at the default TTL
//! of 10 s. Past that a holder loses its lease though its writes land: such a
//! bus needs a longer TTL (`VEJAS_LEASE_TTL_SECS`).
//!
//! The module is synchronous (ADR-0035): a thread per unit renews its leases
//! and takes free parts, and the bus does the rest. **No call of it may come
//! from async code.** Every call that reaches the bus parks its thread on the
//! bus's runtime: [`stand_by`], [`Bucket::open`], [`Share::renew`],
//! [`Share::release`], and dropping a [`Share`] or a [`Lease`]. Inside a tokio
//! runtime the first four panic. A drop does not: it blocks the runtime's
//! thread while it releases, up to two `DRAIN`s (12 s) on a slow bus. A
//! driver whose work is async makes them from a thread of its own, or from
//! `spawn_blocking`.
//!
//! # For kafka-in (ADR-0044, step 3)
//!
//! The deadline leaves an owner a fifth of the TTL to stop, 2 s at the
//! default, and an owner inside a call stops only when the call returns. So
//! the driver keeps two rules:
//!
//!   - it never commits an offset once the partition's lease is lost: each
//!     commit follows a [`Share::renew`] that said true, for a partition
//!     given up too;
//!   - a fetch waits for records (its `max_wait`) well under that margin,
//!     half a second say, so that a partition lost during a fetch stops
//!     before another instance can take it.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::bus::{self, KvWrite};

/// The bucket, as ADR-0020 named it.
fn bucket_name() -> &'static str {
    &crate::names::here().leases
}

/// How often an instance tries again to take what is free: a stand-by's
/// retry, which ADR-0020 keeps at one second, without a knob.
const RETRY: Duration = Duration::from_secs(1);

/// How often a unit that runs without its lease asks again for a bucket that
/// its user of the bus has no right to: each try is a line of the log, and the
/// server's permissions seldom change.
const ASKS_A_REFUSED_ONE_AGAIN: Duration = Duration::from_secs(3600);

/// How soon the thread of a unit notices that it has to stop.
const TICK: Duration = Duration::from_millis(200);

/// A part whose work keeps failing for this many TTLs is given up, so that
/// another instance can try it, and its instance does not take it again for
/// as many: the life of its mark.
const FAILING_TTLS: u32 = 3;

/// How long a share waits for its view of the bucket before it shares by
/// what it has: a view that has not caught up counts fewer members than
/// there are.
const CATCH_UP: Duration = Duration::from_secs(1);

/// How much longer than a TTL a stand-by sees a key at one revision before it
/// takes it over. The server drops an aged key up to a second late and a
/// stand-by tries every second, so that a `create` takes the key of a holder
/// that crashed before that: an `update` refused because the key has just gone
/// would cost one more try.
const UNRENEWED: Duration = Duration::from_secs(3);

/// How long a dropped share waits for the writes it has on the bus, so that
/// each release names the revision its key holds. A write can take 10 s: the
/// client gives it 5 s to go out and 5 s more for its ack. One that outlasts
/// this leaves its release naming an older revision: the release fails, and
/// the key ages out a TTL later.
const DRAIN: Duration = Duration::from_secs(6);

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

/// True when clustering is declared (`VEJAS_CLUSTER=1`, ADR-0020): several
/// instances run on one bus, and a singleton never runs without its lease. A
/// value [`flag`] refuses reads as no here; the runtime refuses to start on it.
pub fn clustered() -> bool {
    flag("VEJAS_CLUSTER").unwrap_or(false)
}

/// A yes-or-no setting of the environment, such as `VEJAS_CLUSTER` or
/// `VEJAS_REQUIRE_APPROVAL`: unset, `0` or `false` is no, `1` or `true` is
/// yes. Any other value is an error that names the variable and the value
/// read, for a process to refuse to start on. `yes`, `TRUE`, or `1 ` from an
/// env file used to read as no without a word, and so turned governance or
/// the cluster off.
pub fn flag(name: &str) -> Result<bool, String> {
    match std::env::var_os(name) {
        None => Ok(false),
        Some(value) => flag_value(name, &value.to_string_lossy()),
    }
}

fn flag_value(name: &str, value: &str) -> Result<bool, String> {
    match value {
        "1" | "true" => Ok(true),
        "0" | "false" => Ok(false),
        _ => Err(format!(
            "{name} is {value:?}: it takes 1 or true to turn it on, 0 or false to leave it off, \
             or no value. Refusing to start."
        )),
    }
}

/// The TTL a new bucket gets as its `max_age`: `VEJAS_LEASE_TTL_SECS`, 10 s
/// by default, which matches the real pollers' `INTERVAL_SECS ≥ 60`.
fn ttl() -> Duration {
    Duration::from_secs(crate::environment::number("VEJAS_LEASE_TTL_SECS"))
}

/// The key of a standalone connector's source (ADR-0023, ADR-0026): its
/// queue, the bridge's name on the bus, and the space the broker keeps the
/// queue in (a vhost, a queue manager). Each is written in full ([`token`]),
/// so two bridges that differ in one of them never give one key, and the
/// instances of one bridge always do.
pub fn bridge_key(connector: &str, queue: &str, name: &str, space: &str) -> String {
    format!("{connector}_source_{}/{}/{}", token(queue), token(name), token(space))
}

/// The key 0.8.0 held a source under, the queue alone:
/// `queue_key("mq", "DEV.QUEUE.1")` is `mq_source_DEV_QUEUE_1`. It is read,
/// never taken ([`stand_by_after`]).
pub fn queue_key(connector: &str, queue: &str) -> String {
    let queue: String = queue
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format!("{connector}_source_{queue}")
}

/// The key of a unit's lease that names the unit in full: `detect:seq`
/// gives `detect=3Aseq` ([`token`]). Two unit names never give one key,
/// where the runtime's unit token gives `detect_a_b` for `detect:a-b` and
/// `detect:a_b` alike. Its `=` keeps it apart from those tokens, and it has
/// no dot, as a singleton's key has none.
pub fn unit_key(unit: &str) -> String {
    token(unit)
}

/// The lease bucket, opened.
#[derive(Clone)]
pub struct Bucket {
    kv: bus::Kv,
    ttl: Duration,
    /// What it was opened on, to tell whether it is gone ([`Bucket::there`]).
    js: bus::JetStream,
    /// When its stream was made, None when the bus did not say: another time
    /// is another bucket ([`Lease::made`]).
    made: Option<i128>,
}

impl Bucket {
    /// Open the bucket, made with `max_age` = `VEJAS_LEASE_TTL_SECS` if it is
    /// not there. The error says why it cannot be opened. `who` starts the log
    /// lines (`vejas`, `vejas-mq`). In a cluster, a unit that cannot open the
    /// bucket stands by and tries again, as [`stand_by`] does for a
    /// singleton: it never runs without its lease.
    pub fn open(js: &bus::JetStream, who: &str) -> Result<Bucket, String> {
        let name = bucket_name();
        let wanted = ttl();
        let kv = js.try_key_value(&bus::KvConfig {
            bucket: bucket_name().to_string(),
            max_age: wanted,
            history: 1,
            ..Default::default()
        })?;
        // The TTL is the bucket's own: a bucket made by an instance with
        // another VEJAS_LEASE_TTL_SECS keeps its age, and a lease renewed at
        // another pace would age out under a live holder.
        static SAID: OnceLock<()> = OnceLock::new();
        let made = kv.made().ok();
        let age = kv.max_age();
        if let Some(line) = short_ttl(if age.is_zero() { wanted } else { age }) {
            SAID_SHORT.get_or_init(|| eprintln!("[{who}] {line}"));
        }
        if age.is_zero() {
            SAID.get_or_init(|| {
                eprintln!(
                    "[{who}] ERROR: the lease bucket {name} has no max_age, so it keeps the key of a holder that crashed, and each instance goes by its own VEJAS_LEASE_TTL_SECS: instances that set it differently can take a lease from one another. Give it one (nats kv edit {name} --ttl {}s), or delete the bucket and an instance makes it again",
                    wanted.as_secs()
                )
            });
            return Ok(Bucket { kv, ttl: wanted, js: js.clone(), made });
        }
        if age != wanted {
            SAID.get_or_init(|| {
                eprintln!(
                    "[{who}] lease bucket {name}: its TTL is {:.0} s and VEJAS_LEASE_TTL_SECS says {:.0} s; the bucket's holds, and every instance renews at its pace",
                    age.as_secs_f64(),
                    wanted.as_secs_f64()
                )
            });
        }
        Ok(Bucket { kv, ttl: age, js: js.clone(), made })
    }

    /// Whether the server has the bucket's stream; None when it cannot say.
    /// Without it the bucket is gone, deleted since it was opened: a write to
    /// it reaches no stream, and a key no instance holds is taken by none
    /// until the bucket is made again.
    fn there(&self) -> Option<bool> {
        let name = bucket_name();
        self.js.stream_state_if_any(&format!("KV_{name}")).ok().map(|state| state.is_some())
    }
}

/// Set once a bucket whose TTL is under 4 s said so: once per process.
static SAID_SHORT: OnceLock<()> = OnceLock::new();

/// What a bucket whose TTL is under 4 s says once, as it opens. A holder cut
/// off from the bus stops a fifth of the TTL before its key can age out, and
/// its unit may take 0.7 s more to stop (`Inner::deadline`): under 3.5 s that
/// fifth is too short, and TTLs are whole seconds. Not refused: the tests run
/// there.
fn short_ttl(ttl: Duration) -> Option<String> {
    let name = bucket_name();
    (ttl < Duration::from_secs(4)).then(|| {
        format!(
            "lease bucket {name}: its TTL is {:.0} s, under 4 s. A holder cut off from the bus stops {:.1} s before its key can age out, and its unit may take 0.7 s to stop, so it can run a moment past its key. Use a TTL of 4 s or more",
            ttl.as_secs_f64(),
            (ttl / 5).as_secs_f64()
        )
    })
}

/// How a singleton runs on this instance.
pub enum Singleton {
    /// Under its lease, which its thread renews until it is dropped.
    Leased(Lease),
    /// Without one: the bucket cannot be opened and no cluster is declared,
    /// so this instance runs it alone, as a single instance always has.
    Unleased,
}

/// Stand by until this instance may run the singleton `key`, and say how:
/// under its lease, or, with no bucket and no cluster declared, unleased. In
/// a cluster (`VEJAS_CLUSTER=1`) a singleton never runs without its lease:
/// while the bucket cannot be opened, this stands by and tries again every
/// second. None if `alive` goes false first (asked to stop while standing
/// by). `who` is the name the log lines start with (`vejas`, `vejas-mq`).
///
/// `hear` is told why while the bus does not let this instance take the
/// lease for another reason than a holder, once that has lasted a TTL, and
/// None once it is over.
pub fn stand_by(
    js: &bus::JetStream,
    key: &str,
    who: &str,
    alive: impl Fn() -> bool,
    hear: impl Fn(Option<&str>),
) -> Option<Singleton> {
    stand_by_as(js, key, None, who, instance_id(), clustered(), alive, &hear, UNLEASED)
}

/// [`stand_by`] for a caller that stands by for the lease again ([`again`])
/// when it is told to run unleased: the log says so.
pub fn stand_by_source(
    js: &bus::JetStream,
    key: &str,
    who: &str,
    alive: impl Fn() -> bool,
    hear: impl Fn(Option<&str>),
) -> Option<Singleton> {
    let then = "running without it, and taking it once the bus answers";
    stand_by_as(js, key, None, who, instance_id(), clustered(), alive, &hear, then)
}

/// What the log says of a unit that runs with no lease and takes none later.
const UNLEASED: &str = "running unleased";

/// [`stand_by`], once no instance holds `former`, the key the same work was
/// under before: a holder of it is an older release at that work, and two
/// would run it.
pub fn stand_by_after(
    js: &bus::JetStream,
    key: &str,
    former: &str,
    who: &str,
    alive: impl Fn() -> bool,
    hear: impl Fn(Option<&str>),
) -> Option<Singleton> {
    stand_by_as(js, key, Some(former), who, instance_id(), clustered(), alive, &hear, UNLEASED)
}

fn stand_by_as(
    js: &bus::JetStream,
    key: &str,
    mut former: Option<&str>,
    who: &str,
    id: &str,
    clustered: bool,
    alive: impl Fn() -> bool,
    hear: &dyn Fn(Option<&str>),
    then: &str,
) -> Option<Singleton> {
    let mut said = false;
    // since when the former key cannot be read, and whether that was said
    let (mut unread, mut told) = (None::<Instant>, false);
    loop {
        let bucket = open_for(js, key, who, clustered, &alive, then)?;
        let bucket = match bucket {
            Some(bucket) => bucket,
            None => return Some(Singleton::Unleased),
        };
        if let Some(old) = former {
            let read = bucket.kv.get(old);
            match &read {
                Err(e) => {
                    let since = *unread.get_or_insert_with(Instant::now);
                    if !told && since.elapsed() >= bucket.ttl {
                        // with the bus away, that is what is said
                        if bucket.there() == Some(true) {
                            told = true;
                            let why = format!(
                                "lease {key}: the bus does not give {old}, the key of an older release ({e}): this one cannot take the lease while this lasts"
                            );
                            eprintln!("[{who}] {why}, and it tries again every second");
                            hear(Some(&why));
                        } else {
                            unread = None;
                        }
                    }
                }
                Ok(_) => {
                    unread = None;
                    if std::mem::take(&mut told) {
                        hear(None);
                    }
                }
            }
            match read {
                Ok(None) => former = None,
                held => {
                    if let (Ok(Some(holder)), false) = (held, said) {
                        said = true;
                        eprintln!(
                            "[{who}] lease {key}: an instance of an older release holds {old} ({}), so this one stands by until it is free",
                            String::from_utf8_lossy(&holder)
                        );
                    }
                    let again = Instant::now() + RETRY;
                    while Instant::now() < again {
                        if !alive() {
                            return None;
                        }
                        thread::sleep(TICK);
                    }
                    continue;
                }
            }
        }
        match take_as(&bucket, key, who, id, &alive, hear) {
            Acquired::Held(lease) => return Some(Singleton::Leased(lease)),
            Acquired::Stopped => return None,
            // made again as it opens
            Acquired::Gone => continue,
        }
    }
}

/// Stand by for a lease again while its unit runs on, which it does when no
/// cluster is declared: the key is looked at every second, and taken once no
/// other instance holds it. None once another one does, which is said, or once
/// `alive` goes false. One of this instance's own id holds it once the
/// revision of the key moved twice between looks: a take of our own, seen
/// before it is known here, moves it once. `alive` is asked after each answer of the bus, before
/// anything is written. The lease says of a later loss that its unit runs on
/// ([`Lease::goes_on`]). A bucket that the server refuses to this user is asked
/// for again once an hour.
pub fn again(js: &bus::JetStream, key: &str, who: &str, alive: impl Fn() -> bool) -> Option<Lease> {
    again_as(js, key, who, instance_id(), alive)
}

fn again_as(js: &bus::JetStream, key: &str, who: &str, id: &str, alive: impl Fn() -> bool) -> Option<Lease> {
    // the key as last seen under our id: its revision, and how often it moved
    let own = Cell::new(None::<(u64, u8)>);
    while alive() {
        let asked = Instant::now();
        let opened = Bucket::open(js, who);
        let refused = opened.is_err() && js.refuses_to_open(bucket_name(), asked);
        // one whose time the bus did not say is opened again
        if let Some(bucket) = opened.ok().filter(|bucket| bucket.made.is_some()) {
            let looked = Cell::new(None::<Instant>);
            let another = Cell::new(false);
            // whether this instance still stands by for the key
            let waits = || {
                if alive() && looked.get().map_or(true, |at| at.elapsed() >= RETRY) {
                    looked.set(Some(Instant::now()));
                    if let Ok(entry) = bucket.kv.entry(key) {
                        let holder = match entry {
                            Some(entry) if entry.value.as_ref() != id.as_bytes() => {
                                Some(String::from_utf8_lossy(&entry.value).into_owned())
                            }
                            Some(entry) => {
                                let moves = own.get().map_or(0, |(seen, moves)| moves + u8::from(seen != entry.revision));
                                own.set(Some((entry.revision, moves)));
                                (moves >= 2).then(|| "another instance with the same name (VEJAS_INSTANCE)".to_string())
                            }
                            None => {
                                own.set(None);
                                None
                            }
                        };
                        if let Some(holder) = holder {
                            another.set(true);
                            eprintln!("[{who}] lease {key}: {holder} holds it now, so the unit stops and stands by");
                        }
                    }
                }
                !another.get() && alive()
            };
            // looked at before the first write
            if waits() {
                if let Acquired::Held(lease) = take_as(&bucket, key, who, id, &waits, &|_| {}) {
                    lease.goes_on();
                    return Some(lease);
                }
            }
            if another.get() {
                return None;
            }
        }
        let again = Instant::now() + if refused { ASKS_A_REFUSED_ONE_AGAIN } else { RETRY };
        while alive() && Instant::now() < again {
            thread::sleep(TICK);
        }
    }
    None
}

/// Open the bucket for the singleton `key`: Some(None) when there is none
/// and no cluster is declared, so that the singleton runs unleased; None if
/// `alive` goes false first.
fn open_for(
    js: &bus::JetStream,
    key: &str,
    who: &str,
    clustered: bool,
    alive: impl Fn() -> bool,
    then: &str,
) -> Option<Option<Bucket>> {
    let name = bucket_name();
    // from the first try: on a frozen server that one alone takes 20 s
    let first_try = Instant::now();
    let mut failing = false;
    let bucket = loop {
        if !alive() {
            return None;
        }
        match Bucket::open(js, who) {
            Ok(bucket) => break bucket,
            Err(e) if clustered => {
                if !failing {
                    failing = true;
                    eprintln!(
                        "[{who}] lease {key}: the bucket {name} cannot be opened ({e}); in a cluster a singleton never runs without its lease, so it stands by and tries again every second"
                    );
                }
                let again = Instant::now() + RETRY;
                while Instant::now() < again {
                    if !alive() {
                        return None;
                    }
                    thread::sleep(TICK);
                }
            }
            Err(e) => {
                eprintln!(
                    "[{who}] no JetStream KV for the lease {key} ({e}): {then} (single instance; VEJAS_CLUSTER is not set)"
                );
                return Some(None);
            }
        }
    };
    if failing {
        eprintln!(
            "[{who}] lease {key}: the bucket {name} opened after {:.0} s; it stands by for the lease",
            first_try.elapsed().as_secs_f64()
        );
    }
    Some(Some(bucket))
}

/// How a wait for the lease of a unit of one part ended.
enum Acquired {
    Held(Lease),
    /// `alive` went false first.
    Stopped,
    /// The bucket is gone ([`Bucket::there`]): the caller opens it again,
    /// which makes it again.
    Gone,
}

/// Block until this instance holds `key`, the lease of a unit of one part.
/// A take that fails for another reason than a holder, while the bucket is
/// gone, ends the wait ([`Acquired::Gone`]): deleted while no instance held
/// the key, it is made again by none of them otherwise. Takes that fail so
/// for a TTL while the bucket is there are said, once, on the log and to
/// `hear`, which is told None once a take is stored or a holder is seen.
fn take_as(
    bucket: &Bucket,
    key: &str,
    who: &str,
    id: &str,
    alive: impl Fn() -> bool,
    hear: &dyn Fn(Option<&str>),
) -> Acquired {
    let name = bucket_name();
    let share = Share::start(bucket, Keys::One(key.to_string()), who, id);
    let mut looked = Instant::now().checked_sub(RETRY).unwrap_or_else(Instant::now);
    // the log and `hear` have it that the bus does not write the key
    let mut said = false;
    loop {
        if !alive() {
            return Acquired::Stopped; // dropped: what its thread took meanwhile is released
        }
        // taken, or taken and already lost, which the caller learns from it
        let lost = share.inner.lost.load(Ordering::SeqCst);
        let took = share.inner.state().held.values().next().map(|part| part.took);
        if lost || took.is_some() {
            let holding = format!("{}-{:016x}", took.unwrap_or(0), crate::trace::seed());
            if said {
                hear(None);
            }
            return Acquired::Held(Lease { share, holding, made: bucket.made });
        }
        if looked.elapsed() >= RETRY && share.inner.refused.swap(false, Ordering::SeqCst) {
            looked = Instant::now();
            match bucket.there() {
                Some(false) => {
                    eprintln!(
                        "[{who}] lease {key}: the bucket {name} is gone, so no instance can take the lease: it is made again"
                    );
                    if said {
                        hear(None);
                    }
                    return Acquired::Gone;
                }
                Some(true) if !said => {
                    let refused = share.inner.state().untaken.clone();
                    if let Some((_, error)) = refused.filter(|(since, _)| since.elapsed() >= bucket.ttl) {
                        said = true;
                        let why = format!(
                            "lease {key}: the bus does not write it ({error}): no instance can take it while this lasts"
                        );
                        eprintln!("[{who}] {why}, and this one tries again every second");
                        hear(Some(&why));
                    }
                }
                Some(true) => {}
                // with the bus away, that is what is said
                None => share.inner.state().untaken = None,
            }
        } else if said && share.inner.state().refused_at.contains_key(&0) {
            said = false;
            eprintln!("[{who}] lease {key}: it is written again: another instance holds it");
            hear(None);
        }
        thread::sleep(TICK);
    }
}

/// [`take_as`], for the tests: the lease, or None.
#[cfg(test)]
fn acquire_as(bucket: &Bucket, key: &str, who: &str, id: &str, alive: impl Fn() -> bool) -> Option<Lease> {
    match take_as(bucket, key, who, id, alive, &|_| {}) {
        Acquired::Held(lease) => Some(lease),
        Acquired::Stopped | Acquired::Gone => None,
    }
}

/// The lease of a unit of one part, held by this instance. Its thread renews
/// it; dropping it releases it, so that a stand-by takes it at once.
pub struct Lease {
    share: Share,
    /// What names this holding ([`Lease::holding`]).
    holding: String,
    /// When the bucket it was taken in was made ([`Lease::made`]).
    made: Option<i128>,
}

impl Lease {
    /// What names this holding of the key, its own and no other's: the
    /// revision the take stored, then 64 random bits, `41-9f3a2c1b0e7d6a54`.
    /// The revision alone would not do: a bucket made again numbers its
    /// writes from 1 again, and two holdings, one before and one after,
    /// could have the same one. It names a holding and orders none: a later
    /// holding can have a lower revision. A unit names with it what a holder
    /// that stalled past its TTL could still reach, so that two holdings
    /// never share it: a detect unit names its consumer and its snapshot
    /// after it. Its revision is 0 for a lease lost before it was taken,
    /// which [`Lease::lost`] says.
    pub fn holding(&self) -> &str {
        &self.holding
    }

    /// When the bucket the lease was taken in was made, in nanoseconds since
    /// the epoch. A lease taken again in a bucket of another time is one on
    /// a bus that came back without what it held.
    pub fn made(&self) -> Option<i128> {
        self.made
    }

    /// True once the lease is lost: another instance holds it, or it aged
    /// out while this one stalled. The unit stops, and stands by again with
    /// [`stand_by`]. It looks at the date of the last renewal itself, so that
    /// the answer does not hang on the lease's thread, which a log that takes
    /// no line can hold.
    pub fn lost(&self) -> bool {
        self.share.inner.is_lost()
    }

    /// Its unit runs on when the lease is lost, and stands by for it again
    /// ([`again`]): the line of the loss says so.
    pub fn goes_on(&self) {
        self.share.inner.goes_on.store(true, Ordering::SeqCst);
    }

    /// Renew the lease now, and say whether it holds: false once it is lost,
    /// which [`Lease::lost`] then says too. One write of its key, which waits
    /// for a renewal already on the bus ([`Share::renew`]): for a holder that
    /// must know at once, such as one whose next holder may have deleted what
    /// it reads.
    pub fn fence(&self) -> bool {
        let Some(held) = self.share.running().into_iter().next() else {
            return false;
        };
        self.share.renew(held)
    }

    /// [`Lease::lost`], for another thread to ask. Once the lease is dropped
    /// it says false, so that a watcher that outlives it never stops what runs
    /// after it.
    pub fn watcher(&self) -> impl Fn() -> bool + Send + 'static {
        let inner = self.share.inner.clone();
        move || !inner.stop.load(Ordering::SeqCst) && inner.is_lost()
    }
}

/// A part this instance holds, from the time it took it. A part lost and
/// taken again is another `Held`, so that its owner starts it again from its
/// last commit: each take in the process has a number of its own ([`TAKES`]),
/// in the same bucket or in one made again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Held {
    pub part: u32,
    taken: u64,
}

/// The parts of a unit, shared among the instances that run it (ADR-0044,
/// point 2). Its thread renews what it holds, a write per part every third of
/// a TTL, keeps this instance's member key, and takes free parts up to its
/// share. It never waits on the bus: each write is on its way while the
/// thread goes on. Its owner runs what [`Share::running`] says:
///
///   - a part that comes in it starts from its last commit;
///   - a part that leaves it stops; then, if [`Share::renew`] says the lease
///     still holds, the owner commits and [`Share::release`]s it. If not, the
///     part was lost and nothing is committed. A part given up and not
///     released within a TTL is renewed no more, and ages out;
///   - before each commit, [`Share::renew`] fences: false, and the part is
///     lost;
///   - [`Share::failed`] and [`Share::worked`] say how its work goes: three
///     TTLs of failures and the part is given up, for another instance to try.
///
/// [`Share::running`], [`Share::failed`], [`Share::worked`] and
/// [`Share::set_parts`] never wait on the bus. [`Share::renew`] and
/// [`Share::release`] write one key, and wait at most for a write of that
/// part already on the bus. Dropping the share releases what it still holds
/// and deletes its member key and its marks: the owner stops and commits
/// every part first, never from async code.
pub struct Share {
    inner: Arc<Inner>,
}

impl Share {
    /// Run `unit`'s share on this instance. It takes nothing until
    /// [`Share::set_parts`] says how many parts there are. `unit` is any name:
    /// its keys carry it escaped, as `token` escapes an instance id, so that
    /// two names never share keys.
    ///
    /// A unit that was a singleton and becomes a share changes its keys, `u`
    /// for `u.p`: during a rolling upgrade, an instance of the earlier release
    /// would hold `u` and run it while this one shares `u.p`. A new unit has
    /// no such keys; one that replaces a singleton waits for the last earlier
    /// instance to stop.
    pub fn join(bucket: &Bucket, unit: &str, who: &str) -> Share {
        Share::join_as(bucket, unit, who, instance_id())
    }

    fn join_as(bucket: &Bucket, unit: &str, who: &str, id: &str) -> Share {
        Share::start(bucket, Keys::Share(token(unit)), who, id)
    }

    fn start(bucket: &Bucket, keys: Keys, who: &str, id: &str) -> Share {
        let parts = u32::from(matches!(keys, Keys::One(_)));
        let inner = Arc::new(Inner {
            kv: bucket.kv.clone(),
            ttl: bucket.ttl,
            id: id.to_string(),
            token: token(id),
            who: who.to_string(),
            keys,
            state: Mutex::new(State { parts, ..State::default() }),
            idle: Condvar::new(),
            stop: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            refused: AtomicBool::new(false),
            goes_on: AtomicBool::new(false),
            #[cfg(test)]
            paused: AtomicBool::new(false),
            #[cfg(test)]
            said: Mutex::new(Vec::new()),
        });
        let renewing = inner.clone();
        thread::Builder::new()
            .name("lease".into())
            .spawn(move || renewing.run())
            .expect("a thread for the leases");
        Share { inner }
    }

    /// The unit has `parts` parts now (a topic's partitions, read again every
    /// 30 s). Until it is said, this instance is no member of the share. A
    /// part the unit no longer has leaves [`Share::running`] at once.
    pub fn set_parts(&self, parts: u32) {
        let now = Instant::now();
        let mut gone = Vec::new();
        {
            let mut state = self.inner.state();
            state.parts = parts;
            let beyond: Vec<u32> = state.marks.range(parts..).map(|(&part, _)| part).collect();
            for part in beyond {
                state.marks.remove(&part);
                state.unmark.insert(part);
            }
            for (&index, part) in state.held.iter_mut() {
                if index >= parts && part.give_up.is_none() {
                    part.give_up = Some((GiveUp::Gone, now));
                    gone.push(index);
                }
            }
        }
        for index in gone {
            eprintln!(
                "[{}] lease {}: the unit has {} now; this one stops and is released",
                self.inner.who,
                self.inner.keys.part(index),
                counted(parts, "part")
            );
        }
    }

    /// What the owner runs: the parts held and not given up. The owner asks
    /// it often, and stops and releases what leaves it: a part given up stays
    /// renewed for a TTL, time for its owner to commit, and then ages out.
    /// A part past its deadline is not among them, whether or not the thread
    /// has seen it.
    pub fn running(&self) -> Vec<Held> {
        self.inner.look();
        self.inner
            .state()
            .held
            .iter()
            .filter(|(_, part)| part.give_up.is_none())
            .map(|(&part, held)| Held { part, taken: held.taken })
            .collect()
    }

    /// Who holds each part, as this instance's view of the bucket saw it at
    /// the thread's last pass, this instance among them: a part no instance
    /// holds is not in it. None while the view cannot say, and for a unit of
    /// one part. It never waits on the bus.
    pub fn holders(&self) -> Option<BTreeMap<u32, String>> {
        self.inner.state().holders.clone()
    }

    /// Renew `held` now, before a commit: the fence. False if the lease is
    /// lost; the owner then commits nothing. While the bus answers with an
    /// error that says nothing of the key, it is asked again, until the
    /// lease's deadline at the latest.
    ///
    /// A fence costs one write of the part's key, and a message to the watch
    /// of every member: commit at a pace that keeps those in proportion. It
    /// narrows the window between the renewal and the commit and cannot close
    /// it: a member that stalls right after its fence commits late, so a late
    /// commit must stay harmless (an offset that moves back, a duplicate).
    pub fn renew(&self, held: Held) -> bool {
        let inner = &self.inner;
        loop {
            // Past its deadline, after a stall, a part is lost before any
            // write: another instance may hold its key now (`Inner::renewed`).
            inner.look();
            let (state, revision) = inner.claim(inner.state(), held);
            drop(state);
            let Some(revision) = revision else { return false };
            let fence = Fence { inner, held };
            let sent = Instant::now();
            let result = inner.kv.update(&inner.keys.part(held.part), inner.id.as_bytes(), revision);
            fence.done();
            let (answer, undo) = {
                let mut state = inner.state();
                match inner.renewed(&mut state, held, sent, result) {
                    Renewed::Held => (Some(true), None),
                    Renewed::Again => (None, None),
                    Renewed::Lost(lost, revision) => {
                        // said by the thread, which names the holder from its view
                        state.unsaid.push(lost);
                        (Some(false), revision)
                    }
                    Renewed::NotHeld(revision) => (Some(false), revision),
                }
            };
            inner.idle.notify_all();
            if let Some(revision) = undo {
                inner.undo(inner.keys.part(held.part), revision);
            }
            if let Some(held_still) = answer {
                return held_still;
            }
            // cut short when the thread finds the part lost
            drop(inner.idle.wait_timeout_while(inner.state(), RETRY, |state| state.holds(held)));
        }
    }

    /// Release `held`, once its owner has stopped it and committed. Nothing
    /// if it is not held any more.
    pub fn release(&self, held: Held) {
        let inner = &self.inner;
        let (mut state, revision) = inner.claim(inner.state(), held);
        let Some(revision) = revision else { return };
        state.held.remove(&held.part);
        drop(state);
        inner.idle.notify_all();
        inner.release(held.part, revision);
    }

    /// The work of `held` failed (a fetch): after three TTLs of nothing but
    /// failures, the part is given up, as soon as another member is there to
    /// try it.
    pub fn failed(&self, held: Held) {
        let mut state = self.inner.state();
        if state.holds(held) {
            if let Some(part) = state.held.get_mut(&held.part) {
                part.failing.get_or_insert_with(Instant::now);
            }
        }
    }

    /// The work of `held` succeeded: it is not failing, and a part taken
    /// above this instance's share counts in it from now on.
    pub fn worked(&self, held: Held) {
        let mut state = self.inner.state();
        if state.holds(held) {
            if let Some(part) = state.held.get_mut(&held.part) {
                part.failing = None;
                part.above = false;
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
    /// Release what is held, each part on the revision its key holds, and
    /// delete the member key and the marks, all at once. It writes to the
    /// bus: never drop a share from async code.
    fn drop(&mut self) {
        let inner = &self.inner;
        // the thread sends nothing once it sees `stop`, waits for what it
        // has out, and releases at once what that took
        inner.stop.store(true, Ordering::SeqCst);
        let mut state = inner.state();
        let until = Instant::now() + DRAIN;
        while state.held.values().any(|part| part.busy) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            state = inner.idle.wait_timeout(state, left).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
        }
        let held = std::mem::take(&mut state.held);
        let mut marks: BTreeSet<u32> = std::mem::take(&mut state.marks).into_keys().collect();
        marks.append(&mut state.unmark);
        let member = state.member;
        drop(state);
        // a release says how it went; the member key and the marks go quietly
        let (back, came) = mpsc::channel::<(Option<String>, Result<u64, String>)>();
        let mut writes: Vec<(Option<String>, KvWrite)> = held
            .iter()
            .map(|(&index, part)| {
                let key = inner.keys.part(index);
                (Some(key.clone()), KvWrite::DeleteIf(key, part.revision))
            })
            .collect();
        if member {
            writes.push((None, KvWrite::Delete(inner.member_key())));
        }
        writes.extend(marks.iter().map(|&index| (None, KvWrite::Delete(inner.marker_key(index)))));
        for (said, write) in writes {
            let back = back.clone();
            inner.kv.send(&[], write, move |outcome, _| {
                let _ = back.send((said, outcome));
            });
        }
        drop(back);
        let until = Instant::now() + DRAIN;
        while let Ok((said, outcome)) = came.recv_timeout(until.saturating_duration_since(Instant::now())) {
            if let Some(key) = said {
                inner.say_released(&key, outcome.map(|_| ()));
            }
        }
    }
}

/// How the keys of a unit are named.
enum Keys {
    /// One part, under the unit's own key: a singleton (ADR-0020).
    One(String),
    /// Part `p` under `{unit}.{p}`, the members under `{unit}.member.`, the
    /// marks under `{unit}.failing.`; `unit` is a [`token`].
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

/// `n` things, said as a person would: `1 part`, `4 parts`.
fn counted(n: u32, thing: &str) -> String {
    if n == 1 {
        format!("1 {thing}")
    } else {
        format!("{n} {thing}s")
    }
}

/// The member key of instance `id` in the share of `unit`.
fn member_key(unit: &str, id: &str) -> String {
    format!("{unit}.member.{}", token(id))
}

/// The mark instance `id` keeps on `part` of `unit`, which it gave up
/// because its work kept failing there.
fn marker_key(unit: &str, part: u32, id: &str) -> String {
    format!("{unit}.failing.{part}.{}", token(id))
}

/// The sequence the server says a key is at, in its error for a write on
/// another revision: 0 when the key holds nothing, as once it aged out.
fn last_sequence(error: &str) -> Option<u64> {
    let (_, after) = error.rsplit_once("wrong last sequence: ")?;
    after.split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
}

/// A name as a key token: letters, digits, `_` and `-` as they are, any other
/// byte as `=` and two hex digits. Two names never give one token, and a
/// token has no dot.
fn token(name: &str) -> String {
    let mut token = String::with_capacity(name.len());
    for byte in name.bytes() {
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
    /// Its work kept failing for three TTLs, and another member is there.
    Failing,
    /// The unit no longer has it.
    Gone,
}

struct Part {
    /// The number of the take in this process ([`TAKES`]), which names this
    /// holding here.
    taken: u64,
    /// The revision the take stored ([`Lease::holding`]).
    took: u64,
    revision: u64,
    /// When the write that last stored its key for this holder went out: the
    /// last step of the take, or the last renewal that came back. The key
    /// ages out a TTL after the server stored it, which is later.
    renewed: Instant,
    /// Given up, why and when.
    give_up: Option<(GiveUp, Instant)>,
    /// Since when its work has failed without a success.
    failing: Option<Instant>,
    /// A write of its key is on the bus: no other starts before it is back.
    busy: bool,
    /// The renewal that failed since the last that came back, saying nothing
    /// of the key: when, and the bus's error.
    failed: Option<(Instant, String)>,
    /// Taken above this instance's share, for another instance's mark, and
    /// its work has not succeeded here yet: it counts in no share, and goes
    /// to a live member without a mark on it that has room (amendment A).
    above: bool,
}

/// The number the next take of a key in this process gets ([`Part::taken`]).
static TAKES: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct State {
    parts: u32,
    held: BTreeMap<u32, Part>,
    /// This instance's marks: the parts it gave up for failing, each with the
    /// end of its cool-down. Until then it does not take the part again, and
    /// renews the mark with its member key; then it deletes the mark.
    marks: BTreeMap<u32, Instant>,
    /// Marks whose cool-down ended, to delete.
    unmark: BTreeSet<u32>,
    /// By part, the revision its key held when a take was refused, and since
    /// when this instance has seen that one.
    refused_at: BTreeMap<u32, (u64, Instant)>,
    /// Parts that a fence or a look found lost, for the thread to say.
    unsaid: Vec<Lost>,
    /// The lines of renewals that came back late: no line is written while
    /// this state is locked, since a log that takes none would hold the lock.
    late: Vec<String>,
    /// Since when every take failed for another reason than a holder, and
    /// the last error.
    untaken: Option<(Instant, String)>,
    /// The member key was written.
    member: bool,
    /// When the last write of it that the bus took was sent.
    member_at: Option<Instant>,
    /// Who holds each part, as the thread's view of the bucket saw it last.
    /// None while the view cannot say: its watch down, or not caught up.
    holders: Option<BTreeMap<u32, String>>,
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
    /// The id as a key token.
    token: String,
    who: String,
    keys: Keys,
    /// Never locked across a call to the bus.
    state: Mutex<State>,
    /// Signalled when a part's write comes back.
    idle: Condvar,
    /// The owner let the unit go: its thread takes and renews nothing more.
    stop: AtomicBool,
    /// A unit of one part lost its lease, and does not take it again.
    lost: AtomicBool,
    /// Set for a lease whose unit runs on when it is lost ([`Lease::goes_on`]).
    goes_on: AtomicBool,
    /// A take failed for another reason than another holder's: the bucket
    /// may be gone ([`take_as`]).
    refused: AtomicBool,
    #[cfg(test)]
    paused: AtomicBool,
    /// Tests: the lines that said a lease was lost, taken over or renewed late.
    #[cfg(test)]
    said: Mutex<Vec<String>>,
}

/// What a write of the thread's is for.
#[derive(Clone, Copy)]
enum Write {
    Renew(Held),
    /// A free part; true when above the share, for another instance's mark.
    /// Some when it is a takeover of a key that stood unrenewed that long.
    Take(u32, bool, Option<Duration>),
    Member,
    Mark,
    /// The delete of a mark whose cool-down ended.
    Unmark,
}

/// A write of the thread's on the bus.
struct Out {
    write: Write,
    key: String,
    sent: Instant,
}

/// A write's number, its outcome, and when the write that made it went out.
type Back = (u64, Result<u64, String>, Instant);

/// The writes of the thread's on the bus, by number, and the channel their
/// outcomes come back on.
struct Outs {
    out: HashMap<u64, Out>,
    next: u64,
    back: mpsc::Sender<Back>,
    came: mpsc::Receiver<Back>,
}

impl Outs {
    fn new() -> Outs {
        let (back, came) = mpsc::channel();
        Outs { out: HashMap::new(), next: 0, back, came }
    }

    fn has(&self, key: &str) -> bool {
        self.out.values().any(|out| out.key == key)
    }
}

/// A part whose renewal failed.
struct Lost {
    index: u32,
    /// From the last renewal to the loss.
    after: Duration,
    /// The bus's last error; None when no renewal came back by the deadline.
    error: Option<String>,
}

/// What became of a part when a write of its key came back.
enum Renewed {
    /// Still held, and renewed.
    Held,
    /// The write failed without a word of the key, before the deadline: the
    /// part is held still, and its renewal is tried again.
    Again,
    /// The key is another's or gone, or the write failed or went out past the
    /// part's deadline: the part is lost, and its owner must stop it. Some revision when the write renewed
    /// its key all the same: its sender deletes it.
    Lost(Lost, Option<u64>),
    /// The part is not held any more. Some revision when the write renewed
    /// its key all the same: its sender deletes it, so that no key is left
    /// for a TTL.
    NotHeld(Option<u64>),
}

/// A fence's claim on its part, from the claim to the write's return. If the
/// write never returns, as when it panics (a fence called from async code),
/// dropping this clears the part's `busy` flag: else the thread would renew
/// the part no more, and the next claim on it would wait for good.
struct Fence<'a> {
    inner: &'a Inner,
    held: Held,
}

impl Fence<'_> {
    /// The write came back: [`Inner::renewed`] clears the flag, under the
    /// lock, after which the thread may mark the part busy again.
    fn done(self) {
        std::mem::forget(self);
    }
}

impl Drop for Fence<'_> {
    fn drop(&mut self) {
        let mut state = self.inner.state();
        if let Some(part) = state.held.get_mut(&self.held.part).filter(|part| part.taken == self.held.taken) {
            part.busy = false;
        }
        drop(state);
        self.inner.idle.notify_all();
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A lease is renewed at a third of the TTL, well inside it, so that a
    /// slow write never lets it age out under a live holder.
    fn every(&self) -> Duration {
        self.ttl / 3
    }

    /// How long after the last renewal that came back a part counts as lost,
    /// error or not: the TTL less a fifth of it, 8 s at the default TTL.
    ///
    /// The server stored that renewal after it went out, which is when its
    /// time was taken, and the key ages out a TTL after it is stored: another
    /// instance can take the part no sooner. The fifth (2 s at the default
    /// TTL) is for what comes after the deadline: this thread sees it within
    /// a tick (0.2 s), and an owner that looks at `running` or `lost` every
    /// 0.2 s stops within half a second, as the runtime's supervisor does.
    /// One slow renewal, due a third of a TTL after the last, has close to
    /// half a TTL to come back. When every answer is slow, the renewals go out
    /// back to back and each has about 0.4 TTL (the module's doc). Below a
    /// TTL of 3.5 s the fifth is shorter than those 0.7 s, and a holder cut
    /// off may run a moment past its key: the bucket says so as it opens.
    fn deadline(&self) -> Duration {
        self.ttl - self.ttl / 5
    }

    fn share(&self) -> Option<&str> {
        match &self.keys {
            Keys::One(_) => None,
            Keys::Share(unit) => Some(unit),
        }
    }

    fn member_key(&self) -> String {
        match &self.keys {
            Keys::One(key) => key.clone(),
            Keys::Share(unit) => member_key(unit, &self.id),
        }
    }

    fn marker_key(&self, part: u32) -> String {
        marker_key(self.share().unwrap_or_default(), part, &self.id)
    }

    /// Wait until no write of `held` is on the bus, and mark one: the
    /// revision it writes on, None if `held` is not held any more.
    fn claim<'a>(&'a self, mut state: MutexGuard<'a, State>, held: Held) -> (MutexGuard<'a, State>, Option<u64>) {
        loop {
            match state.held.get_mut(&held.part) {
                Some(part) if part.taken == held.taken => {
                    if !part.busy {
                        part.busy = true;
                        let revision = part.revision;
                        return (state, Some(revision));
                    }
                }
                _ => return (state, None),
            }
            state = self.idle.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// The thread of a unit: every tick, take in the writes that came back
    /// and send those due; every second, take free parts up to the share; at
    /// each renewal of the member key, give up the excess. It never waits on
    /// the bus: each write is on its way while the thread goes on, and a part
    /// is renewed when it is due whatever else is out.
    fn run(self: Arc<Self>) {
        let mut view = self.share().map(|unit| View::new(unit, self.ttl));
        let mut outs = Outs::new();
        let mut came = Vec::new();
        let mut lost = Vec::new();
        let mut next_try = Instant::now();
        let mut next_member = Instant::now();
        let mut said = None;
        while !self.stop.load(Ordering::SeqCst) {
            came.extend(outs.came.try_iter());
            lost.extend(self.collect(&mut outs, std::mem::take(&mut came)));
            #[cfg(test)]
            if self.paused.load(Ordering::SeqCst) {
                thread::sleep(TICK);
                continue;
            }
            let now = Instant::now();
            lost.extend(self.overdue(now));
            let mut marked = false;
            self.abandon(now);
            self.end_marks(now);
            let mut members = 1;
            let mut keep = false;
            let mut take = now >= next_try;
            if let Some(view) = view.as_mut() {
                let parts = self.state().parts;
                if parts == 0 {
                    take = false; // no member until the unit says how many parts it has
                } else {
                    keep = now >= next_member;
                    if keep {
                        next_member = now + self.every();
                    }
                    let written = self.state().member_at;
                    view.refresh(&self.kv, &self.who, &self.token, written);
                    let holders = (0..parts)
                        .map(|part| view.holder(part).map(|holder| holder.map(|id| (part, id.to_string()))))
                        .collect::<Option<Vec<_>>>()
                        .map(|seen| seen.into_iter().flatten().collect());
                    self.state().holders = holders;
                    members = view.members(&self.token);
                    let ready = view.ready(now, self.ttl);
                    // alone, a failing part is kept; with another member it
                    // goes, before the shares are looked at
                    if !(ready && members == 1) {
                        marked = self.give_up_failing(now);
                    }
                    if keep && ready {
                        self.give_up_excess(members, view, now);
                        if said != Some((members, parts)) {
                            said = Some((members, parts));
                            let share = parts.div_ceil(members as u32);
                            eprintln!(
                                "[{}] lease {}: {} share {}, {share} at most each",
                                self.who,
                                view.unit,
                                counted(members as u32, "instance"),
                                counted(parts, "part")
                            );
                        }
                    }
                    take &= ready;
                }
            } else {
                marked = self.give_up_failing(now);
            }
            // each holder named from the view as this pass refreshed it, so
            // that a part another instance took within the tick is named for it
            for part in lost.drain(..) {
                self.say_lost(&part, view.as_ref());
            }
            if take {
                next_try = now + RETRY;
            }
            self.send(now, keep || marked, take.then_some(members), view.as_ref(), &mut outs);
            // until the tick, or sooner when a write comes back: a fence
            // waiting on a renewal of its part goes on at once
            came.extend(outs.came.recv_timeout(TICK));
        }
        // the owner let the unit go: what is out comes back, within DRAIN,
        // and what it took is released at once
        let until = Instant::now() + DRAIN;
        while came.len() < outs.out.len() {
            match outs.came.recv_timeout(until.saturating_duration_since(Instant::now())) {
                Ok(back) => came.push(back),
                Err(_) => break,
            }
        }
        lost.extend(self.collect(&mut outs, came));
        for part in &lost {
            self.say_lost(part, view.as_ref());
        }
    }

    /// Send what is due and not already out: the renewals, the member key and
    /// the marks when `keep` says so, and the free parts to take when `take`
    /// says how many members share them.
    fn send(&self, now: Instant, keep: bool, take: Option<usize>, view: Option<&View>, outs: &mut Outs) {
        let mut what: Vec<(Write, KvWrite)> = Vec::new();
        {
            let mut state = self.state();
            if self.stop.load(Ordering::SeqCst) {
                return;
            }
            for (&index, part) in state.held.iter_mut() {
                let paused = part.failed.as_ref().is_some_and(|(at, _)| now.duration_since(*at) < RETRY);
                if !part.busy && !paused && now.duration_since(part.renewed) >= self.every() {
                    part.busy = true;
                    let held = Held { part: index, taken: part.taken };
                    what.push((Write::Renew(held), KvWrite::Update(self.keys.part(index), part.revision)));
                }
            }
            if keep && self.share().is_some() {
                let member = self.member_key();
                if !outs.has(&member) {
                    what.push((Write::Member, KvWrite::Put(member)));
                }
                for &index in state.marks.keys() {
                    let mark = self.marker_key(index);
                    if !outs.has(&mark) {
                        what.push((Write::Mark, KvWrite::Put(mark)));
                    }
                }
            }
            // a mark's delete waits for a put of it still out: the two would
            // race, and the put could come last
            let unmark: Vec<u32> = state.unmark.iter().copied().filter(|&index| !outs.has(&self.marker_key(index))).collect();
            for index in unmark {
                state.unmark.remove(&index);
                what.push((Write::Unmark, KvWrite::Delete(self.marker_key(index))));
            }
            if let Some(members) = take {
                let taking: BTreeSet<u32> = outs
                    .out
                    .values()
                    .filter_map(|sent| match sent.write {
                        Write::Take(index, ..) => Some(index),
                        _ => None,
                    })
                    .collect();
                for (index, above) in self.free(&mut state, members, view, &taking) {
                    let key = self.keys.part(index);
                    // A holder that has not written for a TTL counts its
                    // lease lost: a key still there then is nobody's, and a
                    // compare-and-set takes it.
                    let unrenewed = state.refused_at.get(&index).map(|&(revision, since)| (revision, now.duration_since(since)));
                    what.push(match unrenewed {
                        Some((revision, stood)) if stood >= self.ttl + UNRENEWED => {
                            (Write::Take(index, above, Some(stood)), KvWrite::Update(key, revision))
                        }
                        _ => (Write::Take(index, above, None), KvWrite::Create(key)),
                    });
                }
            }
        }
        let sent = Instant::now();
        for (write, kv_write) in what {
            let key = match &kv_write {
                KvWrite::Create(key) | KvWrite::Update(key, _) | KvWrite::Put(key) | KvWrite::Delete(key) | KvWrite::DeleteIf(key, _) => key.clone(),
            };
            let (number, back) = (outs.next, outs.back.clone());
            outs.next += 1;
            outs.out.insert(number, Out { write, key, sent });
            self.kv.send(self.id.as_bytes(), kv_write, move |outcome, stored| {
                let _ = back.send((number, outcome, stored));
            });
        }
    }

    /// Take in the writes that came back, and say which parts were lost, for
    /// the thread to say with its view. A write that took something after the
    /// owner let the unit go is undone at once, as is a take whose answer
    /// came back past the deadline: nothing is left behind for a TTL.
    fn collect(&self, outs: &mut Outs, came: Vec<Back>) -> Vec<Lost> {
        let back: Vec<(Out, Result<u64, String>, Instant)> = came
            .into_iter()
            .filter_map(|(number, result, stored)| Some((outs.out.remove(&number)?, result, stored)))
            .collect();
        let (mut acquired, mut late, mut slow) = (Vec::new(), Vec::new(), Vec::new());
        let mut lost = std::mem::take(&mut self.state().unsaid);
        if back.is_empty() {
            self.say_late();
            return lost;
        }
        {
            let mut state = self.state();
            let stopped = self.stop.load(Ordering::SeqCst);
            for (sent, result, stored) in back {
                match (sent.write, result) {
                    (Write::Renew(held), result) => match self.renewed(&mut state, held, sent.sent, result) {
                        Renewed::Held | Renewed::Again | Renewed::NotHeld(None) => {}
                        Renewed::Lost(part, revision) => {
                            lost.push(part);
                            if let Some(revision) = revision {
                                late.push((sent.key, revision));
                            }
                        }
                        Renewed::NotHeld(Some(revision)) => late.push((sent.key, revision)),
                    },
                    (Write::Member | Write::Mark, Ok(revision)) if stopped => late.push((sent.key, revision)),
                    (Write::Member, result) => {
                        if result.is_ok() {
                            (state.member, state.member_at) = (true, Some(sent.sent));
                        }
                    }
                    (Write::Mark | Write::Unmark, _) => {}
                    (Write::Take(..), Ok(revision)) if stopped || self.lost.load(Ordering::SeqCst) => {
                        late.push((sent.key, revision))
                    }
                    // dated from the write that stored the key, the last step
                    // of a create over a deleted key: the key ages out a TTL
                    // after it
                    (Write::Take(..), Ok(revision)) if stored.elapsed() >= self.deadline() => {
                        slow.push((sent.key.clone(), stored.elapsed()));
                        late.push((sent.key, revision));
                    }
                    (Write::Take(index, above, stood), Ok(revision)) => {
                        state.refused_at.remove(&index);
                        state.untaken = None;
                        state.held.insert(
                            index,
                            Part {
                                taken: TAKES.fetch_add(1, Ordering::SeqCst),
                                took: revision,
                                revision,
                                renewed: stored,
                                give_up: None,
                                failing: None,
                                busy: false,
                                failed: None,
                                above,
                            },
                        );
                        acquired.push((sent.key, above, stood));
                    }
                    // taken by another meanwhile, or the bucket is gone
                    (Write::Take(index, ..), Err(e)) => match last_sequence(&e) {
                        // the key is there: since when at this revision
                        Some(revision) => {
                            state.untaken = None;
                            let seen = state.refused_at.entry(index).or_insert((revision, Instant::now()));
                            if seen.0 != revision {
                                *seen = (revision, Instant::now());
                            }
                        }
                        // a bucket made again counts its revisions anew
                        None => {
                            state.refused_at.remove(&index);
                            let since = state.untaken.take().map_or_else(Instant::now, |(since, _)| since);
                            state.untaken = Some((since, e));
                            self.refused.store(true, Ordering::SeqCst);
                        }
                    },
                }
            }
        }
        self.idle.notify_all();
        self.say_late();
        for (key, above, stood) in acquired {
            if let Some(stood) = stood {
                let line = format!(
                    "[{}] lease {key}: its holder has not renewed it for {:.0} s though the bus keeps it (its date is ahead of the bus's clock): taken over",
                    self.who,
                    stood.as_secs_f64()
                );
                eprintln!("{line}");
                #[cfg(test)]
                self.said.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(line);
            }
            eprintln!("[{}] lease acquired: {key} ({})", self.who, self.id);
            if above {
                eprintln!(
                    "[{}] lease {key}: taken above this instance's share, since another instance gave it up for failing; it counts in this instance's share once its work succeeds here",
                    self.who
                );
            }
        }
        for (key, after) in slow {
            eprintln!(
                "[{}] lease {key}: taken, but the answer came {:.1} s after the write that took it, too late to run it ({:.1} s at most); it is deleted at once",
                self.who,
                after.as_secs_f64(),
                self.deadline().as_secs_f64()
            );
        }
        for (key, revision) in late {
            self.undo(key, revision);
        }
        lost
    }

    /// Write the lines of the late renewals, once the state is free.
    fn say_late(&self) {
        let lines = std::mem::take(&mut self.state().late);
        for line in lines {
            eprintln!("{line}");
            #[cfg(test)]
            self.said.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(line);
        }
    }

    /// Whether a unit of one part lost its lease, as of now.
    fn is_lost(&self) -> bool {
        self.look();
        self.lost.load(Ordering::SeqCst)
    }

    /// Count lost what is past its deadline now, for whoever asks: a lock and
    /// a comparison. The thread says it.
    fn look(&self) {
        let mut state = self.state();
        let overdue = self.overdue_in(&mut state, Instant::now());
        state.unsaid.extend(overdue);
    }

    /// The parts whose last renewal that came back is older than the
    /// deadline: lost, whatever is still on the bus for them. A write that
    /// renews one late comes back to a part not held, and its key is deleted.
    fn overdue(&self, now: Instant) -> Vec<Lost> {
        self.overdue_in(&mut self.state(), now)
    }

    fn overdue_in(&self, state: &mut State, now: Instant) -> Vec<Lost> {
        let deadline = self.deadline();
        let mut lost = Vec::new();
        let late: Vec<u32> = state
            .held
            .iter()
            .filter(|(_, part)| now.duration_since(part.renewed) >= deadline)
            .map(|(&index, _)| index)
            .collect();
        for index in late {
            if let Some(part) = state.held.remove(&index) {
                let error = part.failed.map(|(_, error)| error);
                lost.push(Lost { index, after: now.duration_since(part.renewed), error });
            }
        }
        if !lost.is_empty() {
            if self.share().is_none() {
                self.lost.store(true, Ordering::SeqCst);
            }
            self.idle.notify_all();
        }
        lost
    }

    /// Delete a key this instance wrote and does not hold, on the revision it
    /// wrote: sent, never waited for.
    fn undo(&self, key: String, revision: u64) {
        self.kv.send(&[], KvWrite::DeleteIf(key, revision), |_, _| {});
    }

    /// Free parts to take, lowest first, up to `ceil(P / M)`. Above it,
    /// those another instance gave up for failing, when no live member
    /// without a mark on the part is below its share: such a member takes it
    /// within its own (amendment A). Never a part of this instance's own
    /// marks: it cools down. A unit of one part tries its key, once lost no
    /// more.
    fn free(&self, state: &mut State, members: usize, view: Option<&View>, taking: &BTreeSet<u32>) -> Vec<(u32, bool)> {
        if self.lost.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let share = state.parts.div_ceil(members.max(1) as u32) as usize;
        let mut room = share.saturating_sub(state.running() + taking.len());
        let mut free = Vec::new();
        for index in 0..state.parts {
            if state.held.contains_key(&index) || state.marks.contains_key(&index) || taking.contains(&index) {
                continue;
            }
            if view.is_some_and(|view| view.taken(index)) {
                continue;
            }
            if room > 0 {
                room -= 1;
                free.push((index, false));
            } else if view.is_some_and(|view| {
                view.failing_elsewhere(index, &self.token) && !view.room_elsewhere(index, &self.token, share)
            }) {
                free.push((index, true));
            }
        }
        free
    }

    /// A write of `held`'s key came back, sent at `sent`. Refused on its
    /// revision, another instance wrote the key since, or the bucket aged it
    /// out: the part is lost, and its owner must stop it. Any other error says
    /// nothing of the key: the part is held until its deadline.
    fn renewed(&self, state: &mut State, held: Held, sent: Instant, result: Result<u64, String>) -> Renewed {
        let index = held.part;
        let Some(part) = state.held.get_mut(&index).filter(|part| part.taken == held.taken) else {
            return Renewed::NotHeld(result.ok());
        };
        part.busy = false;
        let last = part.renewed;
        match result {
            // Gone out past the deadline, the part held all along: the owner
            // stalled between its look and its write. The key may have aged
            // out meanwhile and been taken by another instance, in a bucket
            // made again where the revision this one held names another's
            // write, which the compare-and-set then took for its own. Lost,
            // and the write undone.
            Ok(revision) if sent.saturating_duration_since(last) >= self.deadline() => {
                state.held.remove(&index);
                if self.share().is_none() {
                    self.lost.store(true, Ordering::SeqCst);
                }
                let error = format!("renewed {:.1} s after the write before it, past its deadline", sent.saturating_duration_since(last).as_secs_f64());
                Renewed::Lost(Lost { index, after: last.elapsed(), error: Some(error) }, Some(revision))
            }
            Ok(revision) => {
                part.revision = revision;
                part.renewed = sent;
                part.failed = None;
                // from the write before it going out to this one coming back:
                // the longest the key may have gone unwritten
                let gap = last.elapsed();
                if gap > self.ttl / 2 {
                    state.late.push(format!(
                        "[{}] lease renewed late: {}: the renewal came back {:.1} s after the one before it went out, with a TTL of {:.0} s",
                        self.who,
                        self.keys.part(index),
                        gap.as_secs_f64(),
                        self.ttl.as_secs_f64()
                    ));
                }
                Renewed::Held
            }
            Err(error) if last_sequence(&error).is_none() && last.elapsed() < self.deadline() => {
                part.failed = Some((Instant::now(), error));
                Renewed::Again
            }
            Err(error) => {
                state.held.remove(&index);
                if self.share().is_none() {
                    self.lost.store(true, Ordering::SeqCst);
                }
                Renewed::Lost(Lost { index, after: last.elapsed(), error: Some(error) }, None)
            }
        }
    }

    /// The line of a lost lease: when, what became of the key, what stops.
    /// The holder is named from the share's view of its keys, when it is
    /// open: the thread never waits on the bus to name it. A singleton has
    /// no view, and says only whether another instance wrote its key.
    fn say_lost(&self, lost: &Lost, view: Option<&View>) {
        let key = self.keys.part(lost.index);
        let now = match &lost.error {
            None => format!(
                "no renewal came back since, and the key may age out {:.0} s after the last one",
                self.ttl.as_secs_f64()
            ),
            Some(error) if error.contains("wrong last sequence") => {
                match (last_sequence(error), view.and_then(|view| view.holder(lost.index))) {
                    (Some(0), _) => "the key aged out".to_string(),
                    (_, Some(Some(holder))) if holder != self.id => format!("{holder} holds it now"),
                    (_, Some(None)) => "no instance holds it now".to_string(),
                    _ => "another instance wrote it since; this one does not know which".to_string(),
                }
            }
            Some(error) => format!("the bus did not take it ({error})"),
        };
        let then = match self.share() {
            None if self.goes_on.load(Ordering::SeqCst) => {
                "no cluster is declared: the source goes on, and takes the lease again once the bus answers"
            }
            None => "the unit stops and stands by again",
            Some(_) => "the part stops on this instance",
        };
        let line = format!(
            "[{}] lease lost: {key}, {:.1} s after its last renewal: {now}; {then}",
            self.who,
            lost.after.as_secs_f64()
        );
        eprintln!("{line}");
        #[cfg(test)]
        self.said.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(line);
    }

    /// The compare-and-delete: never what another instance wrote since.
    fn release(&self, index: u32, revision: u64) {
        let key = self.keys.part(index);
        self.say_released(&key, self.kv.delete_if(&key, revision));
    }

    fn say_released(&self, key: &str, result: Result<(), String>) {
        match result {
            Ok(()) => eprintln!("[{}] lease released: {key}", self.who),
            Err(e) => eprintln!("[{}] lease release failed for {key}: {e}", self.who),
        }
    }

    /// Give up the parts that failed for three TTLs, and mark them. True if
    /// one was: its mark goes out at once. Not called while the view of a
    /// share says this instance is alone.
    fn give_up_failing(&self, now: Instant) -> bool {
        let mut given = Vec::new();
        {
            let mut state = self.state();
            for (&index, part) in state.held.iter_mut() {
                let Some(since) = part.failing else { continue };
                if part.give_up.is_none() && now.duration_since(since) >= self.ttl * FAILING_TTLS {
                    part.give_up = Some((GiveUp::Failing, now));
                    given.push((index, now.duration_since(since)));
                }
            }
            if self.share().is_some() {
                for &(index, _) in &given {
                    state.marks.insert(index, now + self.ttl * FAILING_TTLS);
                    state.unmark.remove(&index);
                }
            }
        }
        for (index, failing) in &given {
            eprintln!(
                "[{}] lease {}: its work has failed for {:.0} s; it stops and is released, so that another instance can try it",
                self.who,
                self.keys.part(*index),
                failing.as_secs_f64()
            );
        }
        !given.is_empty() && self.share().is_some()
    }

    /// A part given up a TTL ago and still not released is renewed no more:
    /// it ages out, and its owner's fence fails from then on.
    fn abandon(&self, now: Instant) {
        let mut dropped = Vec::new();
        {
            let mut state = self.state();
            let late: Vec<u32> = state
                .held
                .iter()
                .filter(|(_, part)| !part.busy && part.give_up.is_some_and(|(_, at)| now.duration_since(at) >= self.ttl))
                .map(|(&index, _)| index)
                .collect();
            for index in late {
                if state.held.remove(&index).is_some() {
                    dropped.push(index);
                }
            }
        }
        if dropped.is_empty() {
            return;
        }
        self.idle.notify_all();
        for index in dropped {
            eprintln!(
                "[{}] lease {}: given up a TTL ago and not released by its owner; it is renewed no more, and ages out",
                self.who,
                self.keys.part(index)
            );
        }
    }

    /// The marks whose cool-down ended: renewed no more, and deleted. The part
    /// is then one like any other for this instance, taken within its share.
    fn end_marks(&self, now: Instant) {
        let ended: Vec<u32> = {
            let mut state = self.state();
            let ended: Vec<u32> = state.marks.iter().filter(|(_, until)| **until <= now).map(|(&index, _)| index).collect();
            for index in &ended {
                state.marks.remove(index);
                state.unmark.insert(*index);
            }
            ended
        };
        for index in ended {
            eprintln!(
                "[{}] lease {}: three TTLs since it was given up for failing; its mark is deleted, and this instance may take it again",
                self.who,
                self.keys.part(index)
            );
        }
    }

    /// More parts running than `ceil(P / M)`: the highest are given up, but
    /// for those another instance gave up for failing, which this one keeps.
    /// A part taken above the share counts only once its work succeeded here
    /// (amendment A): until then no part of this instance's is given up for
    /// it, and it is given up itself when a live member without a mark on it
    /// has room, which takes it within its share.
    fn give_up_excess(&self, members: usize, view: &View, now: Instant) {
        let (mut given, mut moved) = (Vec::new(), Vec::new());
        let (parts, share) = {
            let mut state = self.state();
            let parts = state.parts;
            let share = parts.div_ceil(members.max(1) as u32) as usize;
            let counted = state.held.values().filter(|part| part.give_up.is_none() && !part.above).count();
            let mut excess = counted.saturating_sub(share);
            for (&index, part) in state.held.iter_mut().rev() {
                if part.give_up.is_some() {
                    continue;
                }
                if part.above {
                    if view.room_elsewhere(index, &self.token, share) {
                        part.give_up = Some((GiveUp::Excess, now));
                        moved.push(index);
                    }
                } else if excess > 0 && !view.failing_elsewhere(index, &self.token) {
                    part.give_up = Some((GiveUp::Excess, now));
                    excess -= 1;
                    given.push(index);
                }
            }
            (parts, share)
        };
        for index in given {
            eprintln!(
                "[{}] lease {}: more than this instance's share ({share} of {parts} parts, {members} instances); it stops and is released",
                self.who,
                self.keys.part(index)
            );
        }
        for index in moved {
            eprintln!(
                "[{}] lease {}: taken above this instance's share and not yet run here with success; another instance with room and no mark on it takes it, so it stops and is released",
                self.who,
                self.keys.part(index)
            );
        }
    }
}

/// What a share's thread knows of its unit: each key under it that holds a
/// value, with its holder and when it was written. A key not written again
/// within the TTL aged out of the bucket, and leaves the view too.
///
/// The thread never waits on it: the watch opens on a thread of its own, and
/// each refresh takes what has come. While the watch is down the view keeps
/// what it saw, which ages out: the instance then counts itself alone, and
/// tries the parts it does not hold.
///
/// A watch can be there and give nothing: the server that carries it may stop
/// following the bucket. This instance writes its own member key there, so a
/// watch that does not give it for a TTL hears nothing, and is opened again.
struct View {
    unit: String,
    ttl: Duration,
    watch: Option<bus::KvWatch>,
    opening: Option<mpsc::Receiver<Result<bus::KvWatch, String>>>,
    next_open: Instant,
    /// By key, without the unit: `3`, `member.<instance>`,
    /// `failing.<p>.<instance>`.
    seen: HashMap<String, Seen>,
    /// It has delivered what the bucket held when it opened.
    caught_up: bool,
    /// Since when it has not been caught up.
    behind: Option<Instant>,
    /// "Cannot be watched" was said, and not "watched again".
    down: bool,
    /// When the watch that is open was opened.
    opened: Option<Instant>,
    /// When this instance's own member key, as a watch gave it, was written.
    own_at: Option<Instant>,
    /// "Gives nothing" was said, and its own key not seen since.
    deaf: bool,
}

/// A key of a share, as its view saw it.
struct Seen {
    /// Its last write, by this host's clock.
    at: Instant,
    /// Its first write that this view saw, each write since coming within a
    /// TTL of the one before; for a key found as the watch opened, its last.
    since: Instant,
    /// The instance id of its holder, which every key of a share holds.
    holder: String,
}

impl View {
    fn new(unit: &str, ttl: Duration) -> View {
        View {
            unit: unit.to_string(),
            ttl,
            watch: None,
            opening: None,
            next_open: Instant::now(),
            seen: HashMap::new(),
            caught_up: false,
            behind: None,
            down: false,
            opened: None,
            own_at: None,
            deaf: false,
        }
    }

    /// Whether the watch is to be opened again: for a TTL it has not given this
    /// instance's own member key, which was written meanwhile. `written` is
    /// when the last write of it that the bus took was sent.
    fn hears_nothing(&self, now: Instant, written: Option<Instant>) -> bool {
        let Some(opened) = self.opened else { return false };
        let since = self.own_at.map_or(opened, |at| at.max(opened));
        now.saturating_duration_since(since) >= self.ttl
            && written.is_some_and(|at| at > since && now.saturating_duration_since(at) < self.ttl)
    }

    /// Give the watch up: a new one is opened at once, from the keys there are.
    fn close(&mut self, now: Instant) {
        self.watch = None;
        self.opened = None;
        self.caught_up = false;
        self.next_open = now;
    }

    fn refresh(&mut self, kv: &bus::Kv, who: &str, token: &str, written: Option<Instant>) {
        let (now, ttl) = (Instant::now(), self.ttl);
        if !self.caught_up {
            self.behind.get_or_insert(now);
        }
        if self.watch.is_none() && self.opening.is_none() && now >= self.next_open {
            let (sent, opened) = mpsc::channel();
            let (kv, unit) = (kv.clone(), self.unit.clone());
            match thread::Builder::new().name("lease-watch".into()).spawn(move || {
                let _ = sent.send(kv.watch_under(&unit));
            }) {
                Ok(_) => self.opening = Some(opened),
                Err(e) => self.cannot(&format!("no thread to open it: {e}"), now, who),
            }
        }
        if let Some(opening) = &self.opening {
            match opening.try_recv() {
                Ok(Ok(watch)) => {
                    self.opening = None;
                    self.watch = Some(watch);
                    self.opened = Some(now);
                    self.seen.clear();
                    if self.down {
                        self.down = false;
                        eprintln!("[{who}] lease {}: the share's keys are watched again", self.unit);
                    }
                }
                Ok(Err(e)) => {
                    self.opening = None;
                    self.cannot(&e, now, who);
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.opening = None;
                    self.cannot("it did not open", now, who);
                }
            }
        }
        let (prefix, own) = (format!("{}.", self.unit), format!("member.{token}"));
        while let Some(watch) = self.watch.as_mut() {
            match watch.next_change(Duration::ZERO) {
                Ok(Some(change)) => {
                    let key = change.key.strip_prefix(&prefix).unwrap_or(&change.key).to_string();
                    if change.put {
                        // what the watch finds as it opens was written before:
                        // dated from its write, so that a key about to age
                        // out is not taken for a fresh one
                        let at = if self.caught_up { now } else { now.checked_sub(change.age.min(ttl)).unwrap_or(now) };
                        let holder = String::from_utf8_lossy(&change.value).into_owned();
                        if key == own {
                            self.own_at = self.own_at.max(Some(at));
                            // a write that came after the watch opened
                            self.deaf &= self.opened.is_none_or(|opened| at <= opened);
                        }
                        match self.seen.get_mut(&key) {
                            Some(seen) => {
                                seen.at = at;
                                seen.holder = holder;
                            }
                            None => {
                                self.seen.insert(key, Seen { at, since: at, holder });
                            }
                        }
                    } else {
                        self.seen.remove(&key);
                    }
                    if change.pending == 0 && !self.caught_up {
                        self.caught_up = true;
                        self.behind = None;
                    }
                }
                Ok(None) => break,
                // opened again at once, from the keys there are
                Err(_) => self.close(now),
            }
        }
        // after what has come was taken: a thread that was held hears it first
        if self.hears_nothing(now, written) {
            // it is given the same time to catch up as the first one
            self.close(now);
            self.behind = None;
            if !self.deaf {
                self.deaf = true;
                eprintln!(
                    "[{who}] lease {}: the watch of the share's keys gives nothing, not even this instance's own key: it is opened again",
                    self.unit
                );
            }
        }
        self.seen.retain(|_, seen| seen.at.elapsed() < ttl);
    }

    /// The watch cannot be opened: try again in a second, and say it once.
    fn cannot(&mut self, why: &str, now: Instant, who: &str) {
        self.next_open = now + RETRY;
        if !self.down {
            self.down = true;
            eprintln!(
                "[{who}] lease {}: the share's keys cannot be watched ({why}); this instance shares by the keys it saw within the TTL, then alone, and tries the parts it does not hold",
                self.unit
            );
        }
    }

    /// Whether the view knows enough to share by: caught up with the bucket,
    /// or behind for longer than a share waits for it.
    fn ready(&self, now: Instant, ttl: Duration) -> bool {
        self.caught_up || self.behind.is_some_and(|since| now.duration_since(since) >= CATCH_UP.min(ttl / 4))
    }

    /// The members alive, this instance among them; `me` is its token.
    fn members(&self, me: &str) -> usize {
        self.others(me).count() + 1
    }

    /// The live members but `me`, by token.
    fn others<'a>(&'a self, me: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.seen
            .keys()
            .filter_map(|key| key.strip_prefix("member."))
            .filter(move |member| *member != me)
    }

    fn taken(&self, part: u32) -> bool {
        self.seen.contains_key(&part.to_string())
    }

    /// Who holds `part`, when the view can say: the watch is open and has
    /// caught up. Some(None) when no instance holds it.
    fn holder(&self, part: u32) -> Option<Option<&str>> {
        if self.watch.is_none() || !self.caught_up {
            return None;
        }
        Some(self.seen.get(&part.to_string()).map(|seen| seen.holder.as_str()))
    }

    /// `member` marked `part`, and its mark is younger than three TTLs: one
    /// older counts for nobody, as one left by an instance that never deleted
    /// it.
    fn marked_by(&self, part: u32, member: &str) -> bool {
        self.seen
            .get(&format!("failing.{part}.{member}"))
            .is_some_and(|seen| seen.since.elapsed() < self.ttl * FAILING_TTLS)
    }

    /// Another instance than `me` gave `part` up because its work kept
    /// failing there, within three TTLs.
    fn failing_elsewhere(&self, part: u32, me: &str) -> bool {
        let prefix = format!("failing.{part}.");
        self.seen
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix))
            .any(|member| member != me && self.marked_by(part, member))
    }

    /// A live member but `me`, with no mark on `part`, holds fewer parts than
    /// `share`: it takes `part` within its own share.
    fn room_elsewhere(&self, part: u32, me: &str, share: usize) -> bool {
        self.others(me).any(|member| !self.marked_by(part, member) && self.holds(member) < share)
    }

    /// How many parts `member`, a token, holds.
    fn holds(&self, member: &str) -> usize {
        self.seen
            .iter()
            .filter(|(key, seen)| key.parse::<u32>().is_ok() && token(&seen.holder) == member)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::live::Server;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn a_flag_takes_1_true_0_or_false_and_names_any_other_value() {
        for (value, on) in [("1", true), ("true", true), ("0", false), ("false", false)] {
            assert_eq!(flag_value("VEJAS_X", value), Ok(on), "{value:?}");
        }
        for value in ["yes", "TRUE", "on", "1 ", " 1", "", "2"] {
            let why = flag_value("VEJAS_X", value).expect_err(value);
            assert!(why.starts_with(&format!("VEJAS_X is {value:?}: ")), "{why}");
        }
        assert_eq!(flag("VEJAS_TEST_A_FLAG_NOBODY_SETS"), Ok(false));
    }

    #[test]
    fn queue_key_is_namespaced_and_sanitised() {
        assert_eq!(queue_key("amqp", "DEV.QUEUE.1"), "amqp_source_DEV_QUEUE_1");
        assert_eq!(queue_key("amqp", "orders"), "amqp_source_orders");
        assert_eq!(queue_key("mq", "DEV.QUEUE.1"), "mq_source_DEV_QUEUE_1");
        assert_eq!(queue_key("mq", "orders"), "mq_source_orders");
    }

    /// A singleton's key is letters, digits and `_`: the runtime's unit token,
    /// or a queue key. Every key of a share has a dot, and a token none, so
    /// that a member key and a mark are keys of the share. Two unit names, or
    /// two instance ids, never give one token.
    #[test]
    fn a_share_keeps_its_keys_apart_from_a_singletons() {
        let unit = Keys::Share(token("connector_kafka"));
        assert_eq!(unit.part(0), "connector_kafka.0");
        assert_eq!(unit.part(11), "connector_kafka.11");
        assert_eq!(member_key("connector_kafka", "host.example.com-42"), "connector_kafka.member.host=2Eexample=2Ecom-42");
        assert_eq!(marker_key("connector_kafka", 3, "B"), "connector_kafka.failing.3.B");
        assert_eq!(Keys::One("connector_tick".into()).part(0), "connector_tick");
        for name in ["a.b", "a_b", "a=2Eb", "a b", "é", "A", "a-1", "orders.v1"] {
            assert!(!token(name).contains('.'), "{name}");
        }
        let names = ["a.b", "a_b", "a=2Eb", "a=b", "a=3Db", "orders.v1", "orders_v1"];
        let tokens: BTreeSet<String> = names.iter().map(|name| token(name)).collect();
        assert_eq!(tokens.len(), names.len(), "two names never give one token: {tokens:?}");
        assert_eq!(Keys::Share(token("orders.v1")).part(0), "orders=2Ev1.0");
    }

    /// A view that saw `key`, held by `holder`, first written `ago` ago and
    /// renewed since.
    fn saw(view: &mut View, key: &str, holder: &str, ago: Duration) {
        let since = Instant::now() - ago;
        view.seen.insert(key.into(), Seen { at: Instant::now(), since, holder: holder.into() });
    }

    /// A view whose watch does not give this instance's own key for a TTL,
    /// while the bus takes that key, is opened again, once a TTL.
    #[test]
    fn a_view_that_does_not_hear_its_own_key_is_opened_again_once_a_ttl() {
        let ttl = Duration::from_secs(3);
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut view = View::new("u", ttl);
        // no watch is open: there is none to give up
        assert!(!view.hears_nothing(at(9000), Some(at(8000))));
        // one that gives the key as it is written, each second
        view.opened = Some(start);
        for second in 1..20 {
            view.own_at = Some(at(second * 1000));
            assert!(!view.hears_nothing(at(second * 1000 + 500), Some(at(second * 1000))), "{second}");
        }
        // one that gives it no more: the key was given last at 19 s
        assert!(!view.hears_nothing(at(21_900), Some(at(21_000))), "within a TTL");
        assert!(view.hears_nothing(at(22_000), Some(at(21_000))));
        // not when the key is not written either: the bus is away
        assert!(!view.hears_nothing(at(30_000), Some(at(19_000))));
        assert!(!view.hears_nothing(at(30_000), Some(at(26_000))));
        assert!(!view.hears_nothing(at(30_000), None));
        // given up, then opened again: it has its own TTL
        view.close(at(22_000));
        assert!(!view.hears_nothing(at(26_000), Some(at(25_000))));
        view.opened = Some(at(22_000));
        assert!(!view.hears_nothing(at(24_900), Some(at(24_000))));
        assert!(view.hears_nothing(at(25_000), Some(at(24_000))));
    }

    /// The members a view counts: the member keys seen, this instance always.
    /// The marks it sees are another instance's or this one's.
    #[test]
    fn a_view_counts_the_members_it_saw_and_itself() {
        let mut view = View::new("u", Duration::from_secs(1));
        let me = token("A");
        assert_eq!(view.members(&me), 1, "alone, before its own key is seen");
        for (key, holder) in [("member.A", "A"), ("member.B", "B"), ("3", "B"), ("member.C", "C"), ("failing.1.B", "B"), ("failing.2.A", "A")] {
            saw(&mut view, key, holder, Duration::ZERO);
        }
        assert_eq!(view.members(&me), 3);
        assert!(view.taken(3) && !view.taken(0));
        assert!(view.failing_elsewhere(1, &me), "B gave part 1 up");
        assert!(!view.failing_elsewhere(2, &me), "this instance gave part 2 up");
        assert!(view.failing_elsewhere(2, &token("B")));
        assert!(!view.failing_elsewhere(0, &me));
    }

    /// A mark counts for three TTLs from the first write of it the view saw,
    /// renewed or not: one older counts for nobody.
    #[test]
    fn a_mark_older_than_three_ttls_counts_for_nobody() {
        let mut view = View::new("u", Duration::from_secs(1));
        let me = token("A");
        saw(&mut view, "failing.1.B", "B", Duration::from_millis(2900));
        saw(&mut view, "failing.2.B", "B", Duration::from_millis(3100));
        assert!(view.failing_elsewhere(1, &me), "younger than three TTLs");
        assert!(!view.failing_elsewhere(2, &me), "older: as if there were none");
    }

    /// A marked part is taken above a share only when no live member without
    /// a mark on it is below its share: that member takes it within its own.
    #[test]
    fn a_member_with_room_and_no_mark_takes_a_marked_part() {
        let mut view = View::new("u", Duration::from_secs(1));
        let b = token("B");
        // P = 2, M = 3, share 1: A gave part 0 up, B holds part 1, C none
        for (key, holder) in [("member.A", "A"), ("member.B", "B"), ("member.C", "C"), ("1", "B"), ("failing.0.A", "A")] {
            saw(&mut view, key, holder, Duration::ZERO);
        }
        assert!(view.room_elsewhere(0, &b, 1), "C has room: B leaves part 0 to it");
        assert_eq!(view.holds(&token("C")), 0);
        assert_eq!(view.holds(&b), 1);
        // C marked part 0 too: nobody but B can take it
        saw(&mut view, "failing.0.C", "C", Duration::ZERO);
        assert!(!view.room_elsewhere(0, &b, 1), "A and C marked it: B takes it above its share");
        // a mark older than three TTLs counts for nobody: C has room again
        saw(&mut view, "failing.0.C", "C", Duration::from_secs(4));
        assert!(view.room_elsewhere(0, &b, 1));
        // a holder is counted by its id's token
        saw(&mut view, "member.h=2Ex", "h.x", Duration::ZERO);
        saw(&mut view, "0", "h.x", Duration::ZERO);
        assert_eq!(view.holds("h=2Ex"), 1);
    }

    /// The holder a lost lease's line names: from the view, only when its
    /// watch is open and caught up; the server's error says when the key
    /// aged out.
    #[test]
    fn a_lost_part_is_named_from_the_view_and_the_error() {
        let mut view = View::new("u", Duration::from_secs(1));
        saw(&mut view, "0", "B", Duration::ZERO);
        assert_eq!(view.holder(0), None, "no watch: the view cannot say");
        assert_eq!(last_sequence("wrong last revision: wrong last sequence: wrong last sequence: 0 (code 400, error code 10071)"), Some(0));
        assert_eq!(last_sequence("failed to update: wrong last sequence: 17 (code 400, error code 10071)"), Some(17));
        assert_eq!(last_sequence("timed out"), None);
    }

    /// A bucket whose TTL is under 4 s says so as it opens, with the margin
    /// its holders stop in, and still opens.
    #[test]
    fn a_ttl_under_four_seconds_is_said() {
        let line = short_ttl(Duration::from_secs(3)).expect("3 s is said");
        assert!(line.contains("its TTL is 3 s") && line.contains("stops 0.6 s before"), "{line}");
        assert!(short_ttl(Duration::from_secs(1)).is_some());
        assert_eq!(short_ttl(Duration::from_secs(4)), None);
        assert_eq!(short_ttl(Duration::from_secs(10)), None);
    }

    /// A bucket whose TTL is under 4 s says so as it opens. It says so once
    /// per process, so the test sees that a bucket said it, its own at least.
    #[test]
    #[ignore]
    fn a_bucket_under_four_seconds_says_so_as_it_opens() {
        let server = Server::start();
        let _bucket = bucket_at(&server.url(), 3);
        assert!(SAID_SHORT.get().is_some(), "the bucket said nothing of its TTL");
    }

    /// The bucket at `url`, with a TTL of `secs`.
    fn bucket_at(url: &str, secs: u64) -> Bucket {
        let js = bus::connect(url).unwrap().jetstream();
        let made = js.key_value(&bus::KvConfig {
            bucket: bucket_name().into(),
            max_age: Duration::from_secs(secs),
            history: 1,
            ..Default::default()
        });
        assert!(made.is_some(), "the bucket");
        let bucket = Bucket::open(&js, "test").expect("the bucket opens");
        assert_eq!(bucket.ttl, Duration::from_secs(secs), "the TTL is the bucket's own age");
        bucket
    }

    /// The bucket on a server of the test's own.
    fn bucket(server: &Server, secs: u64) -> Bucket {
        bucket_at(&server.url(), secs)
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

    /// A unit's key names it in full: units whose runtime token is one have
    /// keys of their own, apart from every token and from a share's keys.
    #[test]
    fn a_units_key_names_it_in_full() {
        assert_eq!(unit_key("detect:seq"), "detect=3Aseq");
        let names = ["detect:a-b", "detect:a_b", "detect:a.b", "detect:pkg:x", "detect:pkg_x"];
        let keys: BTreeSet<String> = names.iter().map(|name| unit_key(name)).collect();
        assert_eq!(keys.len(), names.len(), "{keys:?}");
        for key in &keys {
            assert!(!key.contains('.') && key.contains('='), "{key}");
        }
    }

    // Against a real server, like every test that needs one: excluded from the
    // default run. Run: cargo test lease::tests -- --ignored

    /// A lease names its holding with the revision its key was taken at and
    /// a random number, which its renewals leave as they are. No other
    /// holding of the key has the same name, by the same instance or another,
    /// in the same bucket or in one made again, whose revisions start again
    /// at 1: there two holdings can have the same revision.
    #[test]
    #[ignore]
    fn a_unit_that_runs_on_takes_its_lease_again_unless_another_holds_it() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        let within = || {
            let until = Instant::now() + Duration::from_secs(10);
            move || Instant::now() < until
        };
        // a key that aged out, then one of its own, which ages out first
        for key in ["unit_r", "unit_s"] {
            if key == "unit_s" {
                bucket.kv.create(key, b"A").expect("its own key");
            }
            let lease = again_as(&js, key, "test", "A", within()).expect("A takes it");
            assert_eq!(holder(&bucket, key).as_deref(), Some("A"));
            assert!(lease.share.inner.goes_on.load(Ordering::SeqCst));
        }
        bucket.kv.create("unit_t", b"B").expect("another holds it");
        let began = Instant::now();
        assert!(again_as(&js, "unit_t", "test", "A", within()).is_none());
        assert!(began.elapsed() < Duration::from_secs(5), "it gives up, and does not wait: {:?}", began.elapsed());
        assert_eq!(holder(&bucket, "unit_t").as_deref(), Some("B"));
    }

    #[test]
    #[ignore]
    fn a_key_that_another_of_the_same_id_renews_is_not_taken_again() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        let other = acquire_as(&bucket, "unit_t", "test", "A", || true).expect("the other holds it");
        let began = Instant::now();
        let alive = || began.elapsed() < Duration::from_secs(20);
        assert!(again_as(&js, "unit_t", "test", "A", alive).is_none());
        assert!(began.elapsed() < Duration::from_secs(5), "it gives up: {:?}", began.elapsed());
        assert!(!other.lost());
    }

    #[test]
    #[ignore]
    fn a_unit_that_is_over_takes_no_lease_again() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        // over from the start, and over once the bus has answered
        for on_for in [0, 2] {
            let asked = Cell::new(0);
            let alive = || asked.replace(asked.get() + 1) < on_for;
            assert!(again_as(&js, "unit_o", "test", "A", alive).is_none());
            assert_eq!(holder(&bucket, "unit_o"), None, "{on_for}");
        }
    }

    #[test]
    #[ignore]
    fn each_holding_of_a_key_has_a_name_of_its_own() {
        let name = bucket_name();
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = acquire_as(&bucket, "unit_t", "test", "A", || true).expect("A holds it");
        let first = a.holding().to_string();
        thread::sleep(Duration::from_millis(1500));
        assert!(!a.lost(), "renewed");
        assert_eq!(a.holding(), first, "a renewal keeps the name");
        drop(a);
        let b = acquire_as(&bucket, "unit_t", "test", "B", || true).expect("B holds it after the release");
        assert_ne!(b.holding(), first);
        drop(b);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        js.delete_stream(&format!("KV_{name}")).expect("the bucket deleted");
        let again = bucket_at(&server.url(), 2);
        let c = acquire_as(&again, "unit_t", "test", "A", || true).expect("A holds it in the bucket made again");
        let revision = |name: &str| name.split('-').next().unwrap().to_string();
        assert_eq!(revision(c.holding()), revision(&first), "the bucket made again numbers its writes from 1 again");
        assert_ne!(c.holding(), first);
    }

    /// A bridge that was running goes on where it was: while an instance of
    /// an older release holds the queue's key, the new one stands by, and it
    /// takes its own key once that one is free.
    #[test]
    #[ignore]
    fn a_bridge_waits_for_the_holder_of_its_former_key() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let former = queue_key("mq", "DEV.QUEUE.1");
        let key = bridge_key("mq", "DEV.QUEUE.1", "connector:vx.orders", "QM1");
        let old = acquire_as(&bucket, &former, "test", "old", || true).expect("the older one holds it");
        let js = bus::connect(&server.url()).unwrap().jetstream();
        let until = Instant::now() + Duration::from_millis(2500);
        let new = stand_by_as(&js, &key, Some(&former), "test", "new", true, || Instant::now() < until, &|_| {}, UNLEASED);
        assert!(new.is_none() && holder(&bucket, &key).is_none(), "the new one took nothing");
        drop(old);
        let until = Instant::now() + Duration::from_secs(10);
        let new = stand_by_as(&js, &key, Some(&former), "test", "new", true, || Instant::now() < until, &|_| {}, UNLEASED);
        assert!(matches!(new, Some(Singleton::Leased(_))), "the new one holds its own key");
        assert_eq!(holder(&bucket, &key).as_deref(), Some("new"));
        assert!(holder(&bucket, &former).is_none(), "the former key is not taken again");
    }

    /// A holder whose thread stalled past its deadline finds its lease lost
    /// at its next fence, though its key is still there to renew: past the
    /// deadline another instance may hold the key, in a bucket made again
    /// where the revision this one holds names another's write.
    #[test]
    #[ignore]
    fn a_fence_past_the_deadline_finds_the_lease_lost() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = acquire_as(&bucket, "unit_d", "test", "A", || true).expect("A holds it");
        assert!(a.fence(), "within its deadline");
        a.share.pause(true);
        // past the deadline (1.6 s), within the TTL (2 s)
        thread::sleep(Duration::from_millis(1800));
        assert!(!a.fence(), "past its deadline: lost");
        assert!(a.lost());
        a.share.pause(false);
    }

    /// A holder whose thread stands, as one that waits on a log that nobody
    /// reads, counts its lease lost all the same once its deadline is past:
    /// whoever asks reads the date of the last renewal.
    #[test]
    #[ignore]
    fn a_holder_whose_thread_stands_loses_its_lease_at_its_deadline() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let asked = acquire_as(&bucket, "unit_p", "test", "A", || true).expect("A holds it");
        let watched = acquire_as(&bucket, "unit_q", "test", "A", || true).expect("A holds it");
        let watcher = watched.watcher();
        let share = Share::join_as(&bucket, "topic", "test", "A");
        share.set_parts(1);
        until("the part is taken", Duration::from_secs(10), || !share.running().is_empty());
        let held = share.running()[0];
        for share in [&asked.share, &watched.share, &share] {
            share.pause(true);
        }
        // past the deadline (1.6 s), within the TTL (2 s)
        thread::sleep(Duration::from_millis(1800));
        assert!(asked.lost(), "the holder that asks");
        assert!(watcher(), "the watcher");
        assert!(share.running().is_empty(), "the part is run no more");
        assert!(!share.renew(held), "the owner that commits is refused");
    }

    /// A renewal that comes back late is said once the lease's state is free:
    /// a log that takes no line holds nobody who asks about the lease.
    #[test]
    #[ignore]
    fn no_line_is_written_while_the_leases_state_is_held() {
        let server = Server::start();
        let bucket = bucket(&server, 10);
        let a = acquire_as(&bucket, "unit_w", "test", "A", || true).expect("A holds it");
        a.share.pause(true);
        thread::sleep(Duration::from_millis(300));
        // the write before this one went out more than half a TTL ago
        a.share.inner.state().held.get_mut(&0).expect("held").renewed -= Duration::from_secs(6);
        thread::scope(|scope| {
            // a log that takes no line, let go as soon as the answer is there:
            // the other tests of this process write on it too
            let log = crate::said::taking_no_line();
            let fence = scope.spawn(|| a.fence());
            let free = (0..100).any(|_| {
                thread::sleep(Duration::from_millis(10));
                fence.is_finished() && a.share.inner.state.try_lock().is_ok()
            });
            drop(log);
            assert!(free, "the fence waits for the log, or the state is held while a line waits to be written");
            assert!(fence.join().expect("the fence"), "the lease holds");
        });
        until("the late renewal is said", Duration::from_secs(2), || {
            a.share.inner.said.lock().unwrap().iter().any(|line| line.contains("lease renewed late"))
        });
    }

    /// The bucket's stream with `max_bytes` as its limit.
    fn limit(url: &str, max_bytes: i64) {
        let bus = bus::connect_own(url).unwrap();
        let stream = format!("KV_{}", bucket_name());
        let ask = |subject: String, body: String| {
            let answer = bus.request(&subject, body, Duration::from_secs(5)).unwrap();
            serde_json::from_slice::<serde_json::Value>(&answer.data).unwrap()
        };
        let mut config = ask(format!("$JS.API.STREAM.INFO.{stream}"), String::new())["config"].take();
        config["max_bytes"] = max_bytes.into();
        let updated = ask(format!("$JS.API.STREAM.UPDATE.{stream}"), config.to_string());
        assert!(updated.get("error").is_none(), "{updated}");
    }

    /// A stand-by for `key`, and what it says to its `hear`.
    fn heard(url: &str, key: &'static str, former: Option<&'static str>) -> (mpsc::Receiver<Option<String>>, Arc<AtomicBool>) {
        let (tell, told) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let js = bus::connect(url).unwrap().jetstream();
        thread::spawn(move || {
            let alive = || !stopped.load(Ordering::SeqCst);
            let hear = |why: Option<&str>| {
                let _ = tell.send(why.map(str::to_string));
            };
            // held until the test is over
            let held = stand_by_as(&js, key, former, "test", "B", true, alive, &hear, UNLEASED);
            while alive() {
                thread::sleep(TICK);
            }
            drop(held);
        });
        (told, stop)
    }

    /// A stand-by whose takes the bus refuses for a TTL says so, once, and
    /// says its end: the key taken, or another instance seen to hold it.
    #[test]
    #[ignore]
    fn a_stand_by_says_that_the_bus_does_not_write_its_lease() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        for (key, other) in [("unit_f", false), ("unit_g", true)] {
            limit(&server.url(), 1);
            let (told, stop) = heard(&server.url(), key, None);
            let why = told.recv_timeout(Duration::from_secs(10)).expect("said").expect("why");
            assert!(why.contains(&format!("lease {key}: the bus does not write it (")), "{why}");
            assert_eq!(holder(&bucket, key), None);
            assert!(told.recv_timeout(Duration::from_secs(3)).is_err(), "said once");
            limit(&server.url(), -1);
            if other {
                bucket.kv.create(key, b"A").expect("another takes it");
            }
            assert_eq!(told.recv_timeout(Duration::from_secs(5)).expect("its end"), None);
            assert_eq!(holder(&bucket, key).as_deref(), Some(if other { "A" } else { "B" }));
            stop.store(true, Ordering::SeqCst);
        }
    }

    /// A bucket that the server refuses to this user, or refuses to let it
    /// make, is asked for once, and not again at each second.
    #[test]
    #[ignore]
    fn a_bucket_that_the_user_may_not_open_is_not_asked_for_again_and_again() {
        let config = std::env::temp_dir().join(format!("vejas-lease-may-not-{}.conf", std::process::id()));
        let stream = format!("KV_{}", bucket_name());
        let user = |name: &str, verbs: &[&str]| {
            let deny: Vec<String> = verbs.iter().map(|verb| format!("\"$JS.API.STREAM.{verb}.{stream}\"")).collect();
            format!("{{ user: {name}, password: {name}, permissions: {{ publish: {{ deny: [{}] }} }} }}", deny.join(", "))
        };
        let users = [user("b", &["INFO", "CREATE"]), user("c", &["CREATE"])].join(", ");
        std::fs::write(&config, format!("authorization {{ users: [ {users} ] }}\n")).unwrap();
        let server = Server::start_with(&["-c", config.to_str().unwrap()]);
        // each request that is refused waits for its answer: one at a time
        let refusals = |user: &str| {
            let js = bus::connect_own(&format!("nats://{user}:{user}@127.0.0.1:{}", server.port())).unwrap().jetstream();
            let over = AtomicBool::new(false);
            thread::scope(|scope| {
                let run = scope.spawn(|| again_as(&js, "unit_r", "test", "B", || !over.load(Ordering::SeqCst)).is_none());
                let (mut since, mut refused) = (Instant::now(), 0);
                let mut watched = Instant::now() + Duration::from_secs(60);
                while Instant::now() < watched {
                    if js.refuses_to_open(bucket_name(), since) {
                        if refused == 0 {
                            watched = Instant::now() + Duration::from_secs(14);
                        }
                        (since, refused) = (Instant::now(), refused + 1);
                    }
                    thread::sleep(Duration::from_millis(20));
                }
                over.store(true, Ordering::SeqCst);
                assert!(run.join().unwrap(), "no lease is taken");
                refused
            })
        };
        let (both, making) = thread::scope(|scope| {
            let both = scope.spawn(|| refusals("b"));
            (both.join(), refusals("c"))
        });
        let _ = std::fs::remove_file(config);
        assert_eq!((both.unwrap(), making), (2, 1));
    }

    /// The same for the key of an older release that the bus does not give.
    #[test]
    #[ignore]
    fn a_stand_by_says_that_the_former_key_cannot_be_read() {
        let config = std::env::temp_dir().join(format!("vejas-lease-{}.conf", std::process::id()));
        let may = r#"publish: { deny: ["$JS.API.DIRECT.GET.>", "$JS.API.STREAM.MSG.GET.>"] }"#;
        std::fs::write(
            &config,
            format!("authorization {{ users: [ {{ user: a, password: a }}, {{ user: b, password: b, permissions: {{ {may} }} }} ] }}\nno_auth_user: a\n"),
        )
        .unwrap();
        let server = Server::start_with(&["-c", config.to_str().unwrap()]);
        let _made = bucket(&server, 2);
        let blind = format!("nats://b:b@127.0.0.1:{}", server.port());
        let (told, stop) = heard(&blind, "unit_new", Some("unit_old"));
        let why = told.recv_timeout(Duration::from_secs(30)).expect("said").expect("why");
        stop.store(true, Ordering::SeqCst);
        let _ = std::fs::remove_file(config);
        assert!(why.contains("the bus does not give unit_old, the key of an older release ("), "{why}");
    }

    /// What a renewal that came back does to a part, on the state alone: an
    /// error that says nothing of the key keeps it, the next renewal that is
    /// stored renews it, errors up to the deadline lose it with the last one,
    /// and a refusal on the revision loses it at once.
    #[test]
    #[ignore]
    fn an_error_that_says_nothing_of_the_key_keeps_the_part_until_its_deadline() {
        let server = Server::start();
        let bucket = bucket(&server, 3);
        let no_stream = || Err("no stream found for given subject".to_string());
        let taken = |key: &str| {
            let lease = acquire_as(&bucket, key, "test", "A", || true).expect("A holds it");
            lease.share.pause(true);
            // a renewal on its way comes back
            thread::sleep(Duration::from_millis(300));
            let held = lease.share.running()[0];
            (lease, held)
        };
        let renewed = |lease: &Lease, held: Held, result| {
            let inner = &lease.share.inner;
            let mut state = inner.state();
            let outcome = inner.renewed(&mut state, held, Instant::now(), result);
            (outcome, state.held.get(&0).map(|part| (part.revision, part.failed.is_some(), part.busy)))
        };

        let (a, held) = taken("unit_h");
        let (outcome, part) = renewed(&a, held, no_stream());
        assert!(matches!(outcome, Renewed::Again));
        let revision = part.expect("held still").0;
        assert_eq!(part, Some((revision, true, false)));
        assert!(!a.lost());
        let (outcome, part) = renewed(&a, held, Ok(revision + 1));
        assert!(matches!(outcome, Renewed::Held));
        assert_eq!(part, Some((revision + 1, false, false)));

        assert!(matches!(renewed(&a, held, no_stream()).0, Renewed::Again));
        thread::sleep(a.share.inner.deadline());
        let lost = a.share.inner.overdue(Instant::now()).pop().expect("lost at the deadline");
        assert_eq!(lost.error.as_deref(), Some("no stream found for given subject"));
        assert!(a.lost());

        let (b, held) = taken("unit_i");
        let (outcome, part) = renewed(&b, held, Err("wrong last sequence: 9".to_string()));
        assert!(matches!(outcome, Renewed::Lost(..)));
        assert_eq!(part, None);
        assert!(b.lost());
    }

    /// The bucket deleted under its holder, so that each renewal is answered
    /// by an error that says nothing of the key: the fence asks again and says
    /// false only at the deadline, and the line of the loss gives the error.
    #[test]
    #[ignore]
    fn a_renewal_answered_by_an_error_is_tried_until_the_deadline() {
        let server = Server::start();
        let bucket = bucket(&server, 4);
        let a = acquire_as(&bucket, "unit_j", "test", "A", || true).expect("A holds it");
        let last = a.share.inner.state().held[&0].renewed;
        bus::connect(&server.url()).unwrap().jetstream().delete_stream(&format!("KV_{}", bucket_name())).expect("the bucket deleted");
        assert!(!a.fence(), "not held on an error");
        assert!(last.elapsed() >= a.share.inner.deadline(), "asked again until the deadline: {:?}", last.elapsed());
        assert!(a.lost());
        until("the loss is said", Duration::from_secs(2), || !a.share.inner.said.lock().unwrap().is_empty());
        let said = a.share.inner.said.lock().unwrap().join("\n");
        assert!(said.contains("the bus did not take it ("), "{said}");
    }

    /// A bucket deleted while no instance holds the key: the instance that
    /// stands by for it says so, makes it again, and takes the key. Before,
    /// it tried to take the key in a bucket that was no more, for good.
    #[test]
    #[ignore]
    fn a_bucket_deleted_while_no_one_holds_the_key_is_made_again() {
        let name = bucket_name();
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        // another instance holds it, and stops without a word
        bucket.kv.create("unit_g", b"other").expect("another holds it");
        let (tx, rx) = mpsc::channel();
        let waiting = bucket.clone();
        thread::spawn(move || {
            let _ = tx.send(matches!(take_as(&waiting, "unit_g", "test", "B", || true, &|_| {}), Acquired::Gone));
        });
        thread::sleep(Duration::from_millis(500));
        js.delete_stream(&format!("KV_{name}")).expect("the bucket deleted");
        assert!(rx.recv_timeout(Duration::from_secs(10)).expect("the wait ends"), "it ends on the bucket gone");
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(matches!(stand_by_as(&js, "unit_g", None, "test", "B", true, || true, &|_| {}, UNLEASED), Some(Singleton::Leased(_))));
        });
        assert!(rx.recv_timeout(Duration::from_secs(10)).expect("a stand-by ends"), "the lease is taken in the bucket made again");
    }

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
        // each view names the holder of every part, its own and the other's
        let named = |holders: &[&str]| Some(holders.iter().enumerate().map(|(part, id)| (part as u32, id.to_string())).collect());
        until("both views name the holders", Duration::from_secs(5), || {
            a.holders() == named(&["A", "A", "B", "B"]) && b.holders() == named(&["A", "A", "B", "B"])
        });

        // B leaves: it stops, commits and releases its parts, then lets the unit go
        for held in std::mem::take(&mut runs_b) {
            assert!(b.renew(held));
            b.release(held);
        }
        drop(b);
        let start = Instant::now();
        until("A takes all four again", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1, 2, 3]);
        assert!(start.elapsed() < Duration::from_millis(2500), "at once, not after a TTL: {:?}", start.elapsed());
        until("A's view names it for the four", Duration::from_secs(5), || a.holders() == named(&["A", "A", "A", "A"]));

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

    /// P = 1 on one instance: its work fails for five TTLs, and it keeps the
    /// part, with no mark. A second instance comes: the part is given up,
    /// marked, and run by that one.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_lone_instance_keeps_its_failing_part_until_another_comes() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_l", "test", "A");
        a.set_parts(1);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes the part", Duration::from_secs(5), || own(&a, &mut runs_a) == [0]);
        let held = *runs_a.first().unwrap();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(5) {
            a.failed(held);
            assert!(a.running().contains(&held), "a lone instance keeps its failing part");
            assert_eq!(holder(&bucket, "kafka_l.failing.0.A"), None, "and marks nothing");
            thread::sleep(Duration::from_millis(100));
        }
        let b = Share::join_as(&bucket, "kafka_l", "test", "B");
        b.set_parts(1);
        until("A gives the part up for B", Duration::from_secs(5), || {
            a.failed(held);
            !own(&a, &mut runs_a).contains(&0)
        });
        until("A marks it", Duration::from_secs(1), || holder(&bucket, "kafka_l.failing.0.A").is_some());
        until("B runs it", Duration::from_secs(5), || own(&b, &mut runs_b) == [0]);
        assert_eq!(holder(&bucket, "kafka_l.0").as_deref(), Some("B"));
    }

    /// P = 2 on one instance: part 0 fails for four TTLs, part 1 works. When a
    /// second instance comes, part 0 moves and part 1 does not. A's thread is
    /// held while B joins, so that the pass that first sees B also looks at
    /// the shares.
    #[test]
    #[ignore = "starts a nats-server"]
    fn the_failing_part_of_a_lone_instance_moves_and_the_healthy_one_stays() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_2", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        // one owner round of A's: part 0 fails, part 1 works
        let round = |runs: &mut BTreeSet<Held>| {
            let on = own(&a, runs);
            for held in runs.iter() {
                if held.part == 0 {
                    a.failed(*held);
                } else {
                    a.worked(*held);
                }
            }
            on
        };
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(8) {
            assert_eq!(round(&mut runs_a), [0, 1], "a lone instance keeps both");
            thread::sleep(Duration::from_millis(100));
        }
        a.pause(true);
        let paused = Instant::now();
        thread::sleep(TICK * 2); // a pass under way ends
        let b = Share::join_as(&bucket, "kafka_2", "test", "B");
        b.set_parts(2);
        until("B is a member", Duration::from_secs(5), || holder(&bucket, "kafka_2.member.B").is_some());
        // until A's member key is due, its parts renewed from here
        while paused.elapsed() < Duration::from_millis(900) {
            for held in runs_a.iter() {
                assert!(a.renew(*held));
            }
            thread::sleep(Duration::from_millis(100));
        }
        a.pause(false);
        until("A gives part 0 up", Duration::from_secs(5), || !round(&mut runs_a).contains(&0));
        until("B takes it", Duration::from_secs(5), || {
            round(&mut runs_a);
            own(&b, &mut runs_b) == [0]
        });
        let steady = Instant::now();
        while steady.elapsed() < Duration::from_secs(2) {
            assert_eq!((round(&mut runs_a), own(&b, &mut runs_b)), (vec![1], vec![0]), "part 1 stays on A");
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// P = M = 2, and part 0 fails on A only (amendment A). A gives it up; B
    /// takes it above its share, since A's mark names it, and gives its own
    /// part up instead: the two swap, and nothing moves after, past A's
    /// cool-down, when A deletes its mark. Without the mark B would leave
    /// part 0, and A would take it back to fail again.
    #[test]
    #[ignore]
    fn a_part_that_fails_on_one_instance_moves_and_stays() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_m", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        let b = Share::join_as(&bucket, "kafka_m", "test", "B");
        b.set_parts(2);
        until("one each", Duration::from_secs(10), || (own(&a, &mut runs_a), own(&b, &mut runs_b)) == (vec![0], vec![1]));
        // one owner round: part 0 fails on A, everything else works
        let round = |runs_a: &mut BTreeSet<Held>, runs_b: &mut BTreeSet<Held>| {
            let on = (own(&a, runs_a), own(&b, runs_b));
            for held in runs_a.iter() {
                if held.part == 0 {
                    a.failed(*held);
                } else {
                    a.worked(*held);
                }
            }
            for held in runs_b.iter() {
                b.worked(*held);
            }
            on
        };
        let start = Instant::now();
        until("A gives part 0 up", Duration::from_secs(5), || !round(&mut runs_a, &mut runs_b).0.contains(&0));
        let given = start.elapsed();
        assert!(given >= Duration::from_millis(2900), "after three TTLs of failures: {given:?}");
        // its thread sends the mark once the part is given up
        until("A marks it", Duration::from_secs(1), || holder(&bucket, "kafka_m.failing.0.A").is_some());
        until("B takes part 0 and A part 1", Duration::from_secs(6), || {
            round(&mut runs_a, &mut runs_b) == (vec![1], vec![0])
        });
        // stable past A's cool-down of three TTLs: A never runs part 0 again
        let steady = Instant::now();
        while steady.elapsed() < Duration::from_secs(5) {
            assert_eq!(round(&mut runs_a, &mut runs_b), (vec![1], vec![0]), "no part moves");
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(holder(&bucket, "kafka_m.0").as_deref(), Some("B"));
        assert_eq!(holder(&bucket, "kafka_m.1").as_deref(), Some("A"));
        // the cool-down is over: A deleted its mark, and B's part 0 is an
        // ordinary part
        assert!(bucket.kv.get("kafka_m.failing.0.A").unwrap().is_none(), "the mark ends with the cool-down");
    }

    /// The same with the highest part, which the excess would give up first:
    /// part 1 fails on B. A takes it above its share and gives up part 0, its
    /// lowest, instead of the part it just took.
    #[test]
    #[ignore]
    fn the_highest_part_that_fails_moves_and_stays() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_h", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        let b = Share::join_as(&bucket, "kafka_h", "test", "B");
        b.set_parts(2);
        until("one each", Duration::from_secs(10), || (own(&a, &mut runs_a), own(&b, &mut runs_b)) == (vec![0], vec![1]));
        // one owner round: part 1 fails on B, everything else works
        let round = |runs_a: &mut BTreeSet<Held>, runs_b: &mut BTreeSet<Held>| {
            let on = (own(&a, runs_a), own(&b, runs_b));
            for held in runs_a.iter() {
                a.worked(*held);
            }
            for held in runs_b.iter() {
                if held.part == 1 {
                    b.failed(*held);
                } else {
                    b.worked(*held);
                }
            }
            on
        };
        until("B gives part 1 up", Duration::from_secs(5), || !round(&mut runs_a, &mut runs_b).1.contains(&1));
        until("A takes part 1 and B part 0", Duration::from_secs(6), || {
            round(&mut runs_a, &mut runs_b) == (vec![1], vec![0])
        });
        let steady = Instant::now();
        while steady.elapsed() < Duration::from_secs(4) {
            assert_eq!(round(&mut runs_a, &mut runs_b), (vec![1], vec![0]), "no part moves");
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// P = 1, and a member B played by the test: its member key, and nothing
    /// more. A's work fails for three TTLs, and the part is given up and
    /// marked. The instance does not take it again for three
    /// TTLs, its cool-down; then it deletes the mark and takes the part again,
    /// within its share. A share dropped while it cools down deletes its mark.
    #[test]
    #[ignore]
    fn a_mark_ends_with_its_cool_down() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let stop = Arc::new(AtomicBool::new(false));
        let b = {
            let (kv, stop) = (bucket.kv.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let _ = kv.put("kafka_c.member.B", b"B");
                    thread::sleep(Duration::from_millis(200));
                }
            })
        };
        thread::sleep(Duration::from_millis(300));
        let a = Share::join_as(&bucket, "kafka_c", "test", "A");
        a.set_parts(1);
        let mut runs = BTreeSet::new();
        until("A takes the part", Duration::from_secs(5), || own(&a, &mut runs) == [0]);
        let given_up = |runs: &mut BTreeSet<Held>| {
            let start = Instant::now();
            loop {
                if own(&a, runs).is_empty() {
                    return Instant::now();
                }
                for held in runs.iter() {
                    a.failed(*held);
                }
                assert!(start.elapsed() < Duration::from_secs(6), "never given up");
                thread::sleep(Duration::from_millis(50));
            }
        };
        let given = given_up(&mut runs);
        // its thread sends the mark once the part is given up
        until("A marks it", Duration::from_secs(1), || holder(&bucket, "kafka_c.failing.0.A").is_some());
        until("A takes it again", Duration::from_secs(6), || own(&a, &mut runs) == [0]);
        let back = given.elapsed();
        assert!(back >= Duration::from_millis(2850), "not before three TTLs: {back:?}");
        assert!(back <= Duration::from_millis(4800), "at its next try once they are over: {back:?}");
        until("the mark is deleted", Duration::from_secs(1), || holder(&bucket, "kafka_c.failing.0.A").is_none());
        // once more, and A is dropped while it cools down
        given_up(&mut runs);
        until("A marks it again", Duration::from_secs(1), || holder(&bucket, "kafka_c.failing.0.A").is_some());
        drop(a);
        assert!(holder(&bucket, "kafka_c.failing.0.A").is_none(), "the mark is deleted with the share");
        stop.store(true, Ordering::SeqCst);
        b.join().unwrap();
    }

    /// A's own mark holds for its whole cool-down, above its share too. P = 2,
    /// and a member B played by the test: its member key, and a mark on part
    /// 0. A gave part 0 up and holds part 1, its share; B's mark would let A
    /// take part 0 above it, but A's own does not, until its cool-down ends.
    /// Then A takes it, and gives part 1 up once part 0 works there.
    #[test]
    #[ignore]
    fn an_instance_never_takes_its_own_marked_part_above_its_share() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let played: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(vec!["kafka_a.member.B"]));
        let stop = Arc::new(AtomicBool::new(false));
        let b = {
            let (kv, played, stop) = (bucket.kv.clone(), played.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    for key in played.lock().unwrap().iter() {
                        let _ = kv.put(key, b"B");
                    }
                    thread::sleep(Duration::from_millis(200));
                }
            })
        };
        thread::sleep(Duration::from_millis(300));
        let a = Share::join_as(&bucket, "kafka_a", "test", "A");
        a.set_parts(2);
        let mut runs = BTreeSet::new();
        until("A takes part 0, its share of one", Duration::from_secs(5), || own(&a, &mut runs) == [0]);
        let start = Instant::now();
        let given = loop {
            if !own(&a, &mut runs).contains(&0) {
                break Instant::now();
            }
            for held in runs.iter() {
                a.failed(*held);
            }
            assert!(start.elapsed() < Duration::from_secs(8), "never given up");
            thread::sleep(Duration::from_millis(50));
        };
        // B gave part 0 up too
        played.lock().unwrap().push("kafka_a.failing.0.B");
        until("A takes part 1, within its share", Duration::from_secs(3), || own(&a, &mut runs) == [1]);
        while given.elapsed() < Duration::from_millis(5600) {
            assert_eq!(own(&a, &mut runs), [1], "A took part 0 during its cool-down");
            thread::sleep(Duration::from_millis(50));
        }
        // B marks it again, a mark younger than three TTLs when A's cool-down
        // ends: A then takes part 0 above its share
        played.lock().unwrap().pop();
        bucket.kv.delete("kafka_a.failing.0.B").unwrap();
        thread::sleep(Duration::from_millis(100));
        played.lock().unwrap().push("kafka_a.failing.0.B");
        until("A takes part 0 once its cool-down is over", Duration::from_secs(4), || own(&a, &mut runs).contains(&0));
        let back = given.elapsed();
        assert!(back >= Duration::from_millis(5800), "not before three TTLs: {back:?}");
        until("and gives part 1 up for it once it works", Duration::from_secs(3), || {
            let on = own(&a, &mut runs);
            for held in runs.iter() {
                a.worked(*held);
            }
            on == [0]
        });
        stop.store(true, Ordering::SeqCst);
        b.join().unwrap();
    }

    /// P = 2, M = 3, a share of one: A holds part 0, B part 1, C none. Part 0
    /// fails on A. C, below its share and with no mark on it, takes it; B,
    /// at its share, leaves it to C and keeps its healthy part.
    #[test]
    #[ignore]
    fn a_member_with_room_takes_a_marked_part() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_r3", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b, mut runs_c) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        let b = Share::join_as(&bucket, "kafka_r3", "test", "B");
        b.set_parts(2);
        until("one each", Duration::from_secs(10), || (own(&a, &mut runs_a), own(&b, &mut runs_b)) == (vec![0], vec![1]));
        let c = Share::join_as(&bucket, "kafka_r3", "test", "C");
        c.set_parts(2);
        thread::sleep(Duration::from_millis(1500)); // every member counts C
        let start = Instant::now();
        loop {
            let on = (own(&a, &mut runs_a), own(&b, &mut runs_b), own(&c, &mut runs_c));
            assert_eq!(on.1, [1], "B keeps part 1: {on:?}");
            if on.2 == [0] {
                break;
            }
            for held in runs_a.iter() {
                a.failed(*held);
            }
            assert!(start.elapsed() < Duration::from_secs(7), "C never took part 0: {on:?}");
            thread::sleep(Duration::from_millis(50));
        }
        let steady = Instant::now();
        while steady.elapsed() < Duration::from_secs(2) {
            assert_eq!(
                (own(&a, &mut runs_a), own(&b, &mut runs_b), own(&c, &mut runs_c)),
                (vec![], vec![1], vec![0]),
                "no part moves"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// The same with C played by the test: a member key, and nothing more.
    /// While C lives, B leaves part 0 to it and the part waits; once C leaves,
    /// B takes the part above its share, and once it works there gives part 1
    /// up, which A takes.
    #[test]
    #[ignore]
    fn a_member_at_its_share_leaves_a_marked_part_to_one_with_room() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let stop = Arc::new(AtomicBool::new(false));
        let c = {
            let (kv, stop) = (bucket.kv.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let _ = kv.put("kafka_q.member.C", b"C");
                    thread::sleep(Duration::from_millis(200));
                }
                kv.delete("kafka_q.member.C").unwrap();
            })
        };
        thread::sleep(Duration::from_millis(300));
        let a = Share::join_as(&bucket, "kafka_q", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes part 0, its share of one", Duration::from_secs(5), || own(&a, &mut runs_a) == [0]);
        let b = Share::join_as(&bucket, "kafka_q", "test", "B");
        b.set_parts(2);
        until("B takes part 1", Duration::from_secs(5), || own(&b, &mut runs_b) == [1]);
        let start = Instant::now();
        let given = loop {
            if !own(&a, &mut runs_a).contains(&0) {
                break Instant::now();
            }
            for held in runs_a.iter() {
                a.failed(*held);
            }
            assert!(start.elapsed() < Duration::from_secs(8), "never given up");
            thread::sleep(Duration::from_millis(50));
        };
        while given.elapsed() < Duration::from_millis(2500) {
            assert_eq!(own(&b, &mut runs_b), [1], "B keeps part 1 and leaves part 0 to C");
            assert_eq!(holder(&bucket, "kafka_q.0"), None, "part 0 waits for C");
            thread::sleep(Duration::from_millis(50));
        }
        // C leaves: no member with room is left but A, which marked part 0
        stop.store(true, Ordering::SeqCst);
        c.join().unwrap();
        until("B takes part 0 above its share and, once it works, gives part 1 up", Duration::from_secs(3), || {
            let on = own(&b, &mut runs_b);
            for held in runs_b.iter() {
                b.worked(*held);
            }
            on == [0]
        });
        assert!(given.elapsed() < Duration::from_secs(6), "within A's mark");
        until("A takes part 1", Duration::from_secs(3), || own(&a, &mut runs_a) == [1]);
    }

    /// Another writer takes part 0 of A's two. The line that says so names
    /// the holder from A's view, never by asking the bus, which here would not
    /// answer (a user denied `$JS.API.STREAM.MSG.GET` and `DIRECT.GET`: each
    /// such request waits 10 s for its timeout). Meanwhile the thread renews
    /// part 1 on time, and nobody else can take it.
    #[test]
    #[ignore]
    fn a_lost_part_is_named_without_asking_the_bus() {
        let conf = std::env::temp_dir().join(format!("vejas-lease-noget-{}.conf", std::process::id()));
        std::fs::write(
            &conf,
            "authorization {\n  users = [\n    { user: \"admin\", password: \"admin\" }\n    { user: \"noget\", password: \"noget\", permissions: { publish: { deny: [\"$JS.API.STREAM.MSG.GET.>\", \"$JS.API.DIRECT.GET.>\"] } } }\n  ]\n}\n",
        )
        .unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let admin = bucket_at(&format!("nats://admin:admin@127.0.0.1:{}", server.port()), 2);
        let noget = bucket_at(&format!("nats://noget:noget@127.0.0.1:{}", server.port()), 2);
        let a = Share::join_as(&noget, "kafka_g", "test", "A");
        a.set_parts(2);
        until("A takes both", Duration::from_secs(8), || a.running().len() == 2);
        let part1 = *a.running().iter().find(|held| held.part == 1).unwrap();
        admin.kv.put("kafka_g.0", b"X").unwrap();
        until("A loses part 0", Duration::from_secs(3), || !a.running().iter().any(|held| held.part == 0));
        // three TTLs, in which a thread waiting 10 s for a name would let
        // part 1 age out
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(6) {
            assert!(a.running().contains(&part1), "part 1 is kept");
            assert!(admin.kv.create("kafka_g.1", b"Z").is_err(), "nobody else can take part 1");
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// A fence from async code panics, as the module's doc says. Its part is
    /// not left busy: the thread renews it again, and a fence from a thread
    /// of the owner's holds.
    #[test]
    #[ignore]
    fn a_fence_that_panics_leaves_its_part_to_the_thread() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_p", "test", "A");
        a.set_parts(1);
        until("A takes the part", Duration::from_secs(5), || a.running().len() == 1);
        let held = a.running()[0];
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let fenced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(async { a.renew(held) })));
        assert!(fenced.is_err(), "a fence from async code panics");
        let part = || a.inner.state().held.get(&0).map(|part| (part.revision, part.busy));
        let (before, busy) = part().expect("still held");
        assert!(!busy, "not left busy");
        until("the thread renews it again", Duration::from_secs(2), || part().is_some_and(|(revision, _)| revision != before));
        assert!(a.renew(held), "a fence from a thread holds");
    }

    /// A unit's name is escaped in its keys, as a token: `orders.v1` would
    /// otherwise put its parts under the unit `orders`.
    #[test]
    #[ignore]
    fn a_unit_name_is_escaped_in_its_keys() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "orders.v1", "test", "A");
        a.set_parts(1);
        until("A takes the part", Duration::from_secs(5), || a.running().len() == 1);
        assert_eq!(holder(&bucket, "orders=2Ev1.0").as_deref(), Some("A"));
        until("its member key", Duration::from_secs(2), || holder(&bucket, "orders=2Ev1.member.A").is_some());
        assert_eq!(holder(&bucket, "orders.v1.0"), None);
    }

    /// A part given up and never released by its owner is renewed for a TTL,
    /// time to commit, then no more: it ages out.
    #[test]
    #[ignore]
    fn a_part_its_owner_never_releases_ages_out() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_r", "test", "A");
        a.set_parts(2);
        until("A takes both", Duration::from_secs(5), || a.running().len() == 2);
        a.set_parts(1);
        let start = Instant::now();
        assert_eq!(a.running().iter().map(|held| held.part).collect::<Vec<_>>(), [0], "part 1 stops at once");
        thread::sleep(Duration::from_millis(800));
        assert!(holder(&bucket, "kafka_r.1").is_some(), "renewed while its owner may still commit");
        until("part 1 ages out", Duration::from_secs(4), || holder(&bucket, "kafka_r.1").is_none());
        assert!(start.elapsed() >= Duration::from_millis(1300), "not before a TTL: {:?}", start.elapsed());
        assert_eq!(holder(&bucket, "kafka_r.0").as_deref(), Some("A"), "part 0 is renewed as before");
    }

    /// A bucket that keeps its keys a minute, for instances that take its
    /// TTL to be `secs`: a key outlives that as one dated ahead of the bus's
    /// clock does.
    fn keeping_bucket(server: &Server, secs: u64) -> Bucket {
        let mut bucket = bucket(server, 60);
        bucket.ttl = Duration::from_secs(secs);
        bucket
    }

    #[test]
    #[ignore]
    fn a_kept_key_that_nobody_renews_is_taken_over_by_one_stand_by() {
        let server = Server::start();
        let bucket = keeping_bucket(&server, 2);
        bucket.kv.create("solo_d", b"dead").expect("the dead holder's key");
        let start = Instant::now();
        let stand_by = |id: &'static str| {
            let bucket = bucket.clone();
            thread::spawn(move || acquire_as(&bucket, "solo_d", "test", id, || start.elapsed() < Duration::from_secs(10)))
        };
        let (b, c) = (stand_by("B"), stand_by("C"));
        until("one takes it", Duration::from_secs(8), || holder(&bucket, "solo_d").is_some_and(|id| id != "dead"));
        assert!(start.elapsed() >= Duration::from_secs(5), "not before a TTL and three seconds: {:?}", start.elapsed());
        let taker = holder(&bucket, "solo_d").expect("held");
        let (b, c) = (b.join().unwrap(), c.join().unwrap());
        assert_eq!((b.is_some(), c.is_some()), (taker == "B", taker == "C"), "one has it, and keeps it");
        let lease = b.or(c).expect("held");
        assert!(!lease.lost());
        let said = lease.share.inner.said.lock().unwrap().join("\n");
        assert!(said.contains("lease solo_d: its holder has not renewed it for"), "{said}");
    }

    #[test]
    #[ignore]
    fn a_kept_key_that_is_renewed_is_never_taken() {
        let server = Server::start();
        let bucket = keeping_bucket(&server, 2);
        let a = acquire_as(&bucket, "solo_h", "test", "A", || true).expect("A holds it");
        let start = Instant::now();
        let got = acquire_as(&bucket, "solo_h", "test", "B", || start.elapsed() < Duration::from_secs(8));
        assert!(got.is_none(), "A renews it for four TTLs");
        assert!(!a.lost());
        drop(a);
        // an earlier release writes with `update`, at its pace
        let mut revision = bucket.kv.create("solo_e", b"old").expect("the earlier release acquires");
        thread::scope(|s| {
            s.spawn(|| {
                for _ in 0..12 {
                    thread::sleep(Duration::from_millis(660));
                    revision = bucket.kv.update("solo_e", b"old", revision).expect("it renews");
                }
            });
            let start = Instant::now();
            let got = acquire_as(&bucket, "solo_e", "test", "B", || start.elapsed() < Duration::from_millis(7800));
            assert!(got.is_none(), "the earlier release holds it");
        });
        assert_eq!(holder(&bucket, "solo_e").as_deref(), Some("old"));
    }

    #[test]
    #[ignore]
    fn a_kept_part_of_a_dead_member_is_taken() {
        let server = Server::start();
        let bucket = keeping_bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_d", "test", "A");
        a.set_parts(2);
        until("A takes both", Duration::from_secs(5), || a.running().len() == 2);
        a.crash();
        let b = Share::join_as(&bucket, "kafka_d", "test", "B");
        b.set_parts(2);
        until("B takes both", Duration::from_secs(16), || b.running().len() == 2);
        assert_eq!(holder(&bucket, "kafka_d.0").as_deref(), Some("B"));
        assert_eq!(holder(&bucket, "kafka_d.1").as_deref(), Some("B"));
    }

    /// The server stalls while the links stay up (SIGSTOP): every request
    /// times out, and the bucket cannot be opened. In a cluster a singleton
    /// stands by, and takes its lease once the server is back and the
    /// holder's key aged out; alone it runs unleased, as it always did.
    #[test]
    #[ignore]
    fn a_clustered_singleton_stands_by_while_the_server_is_frozen() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let js = bus::connect(&server.url()).unwrap().jetstream();
        let a = acquire_as(&bucket, "solo", "test", "A", || true).expect("A holds it");
        server.freeze(true);
        let frozen = Instant::now();
        let stop = Arc::new(AtomicBool::new(false));
        let clustered = {
            let (js, stop) = (js.clone(), stop.clone());
            thread::spawn(move || stand_by_as(&js, "solo", None, "test", "B", true, || !stop.load(Ordering::SeqCst), &|_| {}, UNLEASED))
        };
        let alone = {
            let js = js.clone();
            thread::spawn(move || stand_by_as(&js, "solo_alone", None, "test", "C", false, || true, &|_| {}, UNLEASED))
        };
        let alone = alone.join().unwrap();
        assert!(matches!(alone, Some(Singleton::Unleased)), "alone, a failed open runs unleased");
        eprintln!("the open failed after {:.1} s", frozen.elapsed().as_secs_f64());
        thread::sleep(Duration::from_millis(1500));
        let still = !clustered.is_finished();
        if !still {
            stop.store(true, Ordering::SeqCst);
        }
        assert!(still, "in a cluster it stands by, and runs nothing");
        server.freeze(false);
        let thawed = Instant::now();
        until("B takes the lease once the server is back", Duration::from_secs(20), || clustered.is_finished());
        let got = clustered.join().unwrap();
        assert!(matches!(got, Some(Singleton::Leased(_))), "under its lease");
        eprintln!("B leads {:.1} s after the server came back", thawed.elapsed().as_secs_f64());
        assert_eq!(holder(&bucket, "solo").as_deref(), Some("B"));
        assert!(a.lost(), "A lost its lease while the server was stopped");
    }

    /// The server stalls (SIGSTOP) under a singleton and a share's part, with
    /// a TTL of 3 s: no renewal comes back, and none fails before the
    /// client's 5 s. Each holder counts its lease lost before its key could
    /// age out, at the deadline, a fifth of a TTL before: in a partition
    /// where the others reach the server, it stops before another instance
    /// can take the part.
    #[test]
    #[ignore]
    fn a_holder_stops_before_its_key_can_age_out() {
        let server = Server::start();
        let bucket = bucket(&server, 3);
        let one = acquire_as(&bucket, "solo_d", "test", "A", || true).expect("A holds it");
        let share = Share::join_as(&bucket, "kafka_d", "test", "A");
        share.set_parts(1);
        until("A takes the part", Duration::from_secs(5), || share.running().len() == 1);
        // the time of the last renewal that came back, while the part is held
        let renewed = |share: &Share| share.inner.state().held.get(&0).map(|part| part.renewed);
        server.freeze(true);
        let start = Instant::now();
        let (mut last, mut lost): ([Option<Instant>; 2], [Option<Duration>; 2]) = ([None; 2], [None; 2]);
        while start.elapsed() < Duration::from_secs(5) && lost.iter().any(Option::is_none) {
            for (i, held) in [&one.share, &share].into_iter().enumerate() {
                match renewed(held) {
                    Some(at) => last[i] = Some(at),
                    None if lost[i].is_none() => lost[i] = last[i].map(|at| at.elapsed()),
                    None => {}
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(one.lost(), "the singleton says it lost its lease");
        assert!(share.running().is_empty(), "the part left running()");
        server.freeze(false);
        for (what, after) in ["the singleton", "the part"].into_iter().zip(lost) {
            let after = after.unwrap_or_else(|| panic!("{what}: not lost within 5 s of the freeze"));
            assert!(after >= Duration::from_millis(2350), "{what}: lost {after:?} after its last renewal, before the deadline");
            assert!(after < Duration::from_secs(3), "{what}: lost {after:?} after its last renewal, past the TTL");
        }
    }

    /// The share's watch cannot open: the server never answers its consumer
    /// request (a user without `$JS.API.CONSUMER.CREATE`), each try waits for
    /// the client's timeout. The thread that renews never waits on it: the
    /// parts are taken and kept, none lost.
    #[test]
    #[ignore]
    fn a_share_keeps_its_parts_while_its_watch_cannot_open() {
        let conf = std::env::temp_dir().join(format!("vejas-lease-nowatch-{}.conf", std::process::id()));
        std::fs::write(
            &conf,
            "authorization {\n  users = [\n    { user: \"nowatch\", password: \"nowatch\", permissions: { publish: { deny: [\"$JS.API.CONSUMER.CREATE.>\"] } } }\n  ]\n}\n",
        )
        .unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()]);
        let _ = std::fs::remove_file(&conf);
        let bucket = bucket_at(&format!("nats://nowatch:nowatch@127.0.0.1:{}", server.port()), 2);
        let a = Share::join_as(&bucket, "kafka_w", "test", "A");
        a.set_parts(2);
        let mut runs = BTreeSet::new();
        until("A takes both, watch or not", Duration::from_secs(5), || own(&a, &mut runs) == [0, 1]);
        let held = a.running();
        // past an open's timeout of 10 s, and several TTLs
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(13) {
            assert_eq!(a.running(), held, "renewed all along: no part lost and taken again");
            thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(holder(&bucket, "kafka_w.0").as_deref(), Some("A"));
    }

    /// The bus stalls under a share of two parts. Its owner's calls that take
    /// only the lock never wait on the bus, the two renewals go out together,
    /// and the thread never waits on a write: both parts are lost at once, at
    /// the deadline, and not when a write gives up 5 s after it went out.
    #[test]
    #[ignore]
    fn an_owner_never_waits_on_the_bus() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_o", "test", "A");
        a.set_parts(2);
        until("A takes both", Duration::from_secs(5), || a.running().len() == 2);
        let held = a.running();
        server.freeze(true);
        let start = Instant::now();
        let mut slowest = Duration::ZERO;
        let mut left: BTreeMap<u32, Duration> = BTreeMap::new();
        while start.elapsed() < Duration::from_secs(9) && left.len() < 2 {
            let asked = Instant::now();
            let running = a.running();
            for held in &held {
                a.worked(*held);
            }
            slowest = slowest.max(asked.elapsed());
            for held in &held {
                if !running.contains(held) {
                    left.entry(held.part).or_insert(start.elapsed());
                }
            }
            thread::sleep(Duration::from_millis(20));
        }
        server.freeze(false);
        assert!(slowest < Duration::from_millis(100), "running() and worked() waited {slowest:?}");
        assert_eq!(left.len(), 2, "both parts lost while the bus did not answer: {left:?}");
        let (first, last) = (left[&0].min(left[&1]), left[&0].max(left[&1]));
        assert!(last - first < Duration::from_secs(1), "lost together, not one timeout apart: {left:?}");
        // the last renewal that came back went out before the freeze: the
        // deadline falls 1.6 s after it at the latest, seen within a tick
        assert!(last < Duration::from_secs(3), "lost at the deadline, not when a write gave up: {left:?}");
    }

    /// A newcomer finds the keys of a member that crashed just before. It
    /// dates them from their writes, not from its join: it takes the part
    /// once the key aged out, not a TTL after it joined.
    #[test]
    #[ignore]
    fn a_newcomer_dates_the_keys_it_finds_by_their_writes() {
        let server = Server::start();
        let bucket = bucket(&server, 4);
        let a = Share::join_as(&bucket, "kafka_n", "test", "A");
        a.set_parts(1);
        until("A takes the part", Duration::from_secs(5), || a.running().len() == 1);
        // crash A right after a renewal: its key ages out a TTL later
        let revision = || a.inner.state().held.get(&0).map(|part| part.revision);
        let before = revision();
        until("A renews", Duration::from_secs(4), || revision() != before);
        let crashed = Instant::now();
        a.crash();
        thread::sleep(Duration::from_millis(3000));
        let b = Share::join_as(&bucket, "kafka_n", "test", "B");
        b.set_parts(1);
        until("B takes the part", Duration::from_secs(8), || b.running().len() == 1);
        let took = crashed.elapsed();
        assert!(took >= Duration::from_millis(3900), "not before A's key aged out: {took:?}");
        assert!(took < Duration::from_millis(6000), "once it aged out, not a TTL after B joined: {took:?}");
    }

    /// P = M = 2, and part 0 fails on both instances (amendment A). Each
    /// takes it in turn, A again once its cool-down is over. B takes it above
    /// its share and keeps part 1 all along: a part taken so counts in the
    /// share only once it works there.
    #[test]
    #[ignore]
    fn a_part_that_fails_everywhere_moves_no_healthy_part() {
        let server = Server::start();
        let bucket = bucket(&server, 1);
        let a = Share::join_as(&bucket, "kafka_e", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        let b = Share::join_as(&bucket, "kafka_e", "test", "B");
        b.set_parts(2);
        until("one each", Duration::from_secs(10), || (own(&a, &mut runs_a), own(&b, &mut runs_b)) == (vec![0], vec![1]));
        let mut turns = vec!["A"];
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(12) {
            let on = (own(&a, &mut runs_a), own(&b, &mut runs_b));
            // one owner round: part 0 fails wherever it runs, part 1 works
            for (share, runs) in [(&a, &runs_a), (&b, &runs_b)] {
                for held in runs.iter() {
                    if held.part == 0 {
                        share.failed(*held);
                    } else {
                        share.worked(*held);
                    }
                }
            }
            assert!(on.1.contains(&1) && !on.0.contains(&1), "part 1 stays on B: {on:?}");
            let with = if on.0.contains(&0) { Some("A") } else if on.1.contains(&0) { Some("B") } else { None };
            if let Some(now) = with {
                if turns.last() != Some(&now) {
                    turns.push(now);
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(turns.len() >= 3, "part 0 tried in turn, A, B, then A again: {turns:?}");
        assert_eq!(holder(&bucket, "kafka_e.1").as_deref(), Some("B"));
    }

    /// A part taken above the share, whose work has not succeeded there, goes
    /// to a live member without a mark on it that has room. P = 2: A holds
    /// part 0, B part 1, and part 0 fails on A. With no one else, B takes it
    /// above its share and keeps part 1. Then C comes, played by the test: a
    /// member key and nothing more. B gives part 0 up for it, within A's
    /// cool-down.
    #[test]
    #[ignore]
    fn a_part_taken_above_the_share_goes_to_a_member_with_room() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_t", "test", "A");
        a.set_parts(2);
        let (mut runs_a, mut runs_b) = (BTreeSet::new(), BTreeSet::new());
        until("A takes both", Duration::from_secs(5), || own(&a, &mut runs_a) == [0, 1]);
        let b = Share::join_as(&bucket, "kafka_t", "test", "B");
        b.set_parts(2);
        until("one each", Duration::from_secs(10), || (own(&a, &mut runs_a), own(&b, &mut runs_b)) == (vec![0], vec![1]));
        let start = Instant::now();
        let given = loop {
            if !own(&a, &mut runs_a).contains(&0) {
                break Instant::now();
            }
            for held in runs_a.iter() {
                a.failed(*held);
            }
            assert!(start.elapsed() < Duration::from_secs(8), "never given up");
            thread::sleep(Duration::from_millis(50));
        };
        until("B takes part 0 above its share", Duration::from_secs(3), || own(&b, &mut runs_b) == [0, 1]);
        let both = Instant::now();
        while both.elapsed() < Duration::from_millis(1500) {
            assert_eq!(own(&b, &mut runs_b), [0, 1], "B keeps part 1: part 0 has not worked there");
            thread::sleep(Duration::from_millis(50));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let c = {
            let (kv, stop) = (bucket.kv.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let _ = kv.put("kafka_t.member.C", b"C");
                    thread::sleep(Duration::from_millis(200));
                }
                kv.delete("kafka_t.member.C").unwrap();
            })
        };
        until("B gives part 0 up for C", Duration::from_secs(3), || own(&b, &mut runs_b) == [1]);
        assert_eq!(holder(&bucket, "kafka_t.0"), None, "released, for C");
        let after = given.elapsed();
        stop.store(true, Ordering::SeqCst);
        c.join().unwrap();
        assert!(after < Duration::from_secs(6), "within A's cool-down: {after:?}");
    }

    /// A lost part is named from the view as the pass that says it refreshed
    /// it. A's thread stalls; meanwhile another writer takes part 0, and A's
    /// fence finds the part lost. Once the thread goes on, the line names
    /// that writer, which A's view sees only then.
    #[test]
    #[ignore]
    fn a_lost_part_is_named_from_the_view_of_its_pass() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let a = Share::join_as(&bucket, "kafka_v", "test", "A");
        a.set_parts(1);
        until("A takes the part", Duration::from_secs(5), || a.running().len() == 1);
        let held = a.running()[0];
        thread::sleep(Duration::from_millis(500)); // its view has caught up
        a.pause(true);
        thread::sleep(TICK * 2);
        bucket.kv.put("kafka_v.0", b"X").unwrap();
        assert!(!a.renew(held), "the fence finds the part lost");
        thread::sleep(TICK * 3); // the stalled thread takes the loss in
        a.pause(false);
        let said = || a.inner.said.lock().unwrap().clone();
        until("A says the part is lost", Duration::from_secs(2), || !said().is_empty());
        assert!(said()[0].contains("X holds it now"), "{:?}", said());
    }

    /// The server stops giving a share's watches what is written, and goes on
    /// saying that they are there. Each instance opens its own again, sees the
    /// other's parts again, and keeps the parts it held.
    #[test]
    #[ignore]
    fn a_share_whose_watch_gives_nothing_opens_it_again() {
        let server = Server::start();
        let bucket = bucket(&server, 2);
        let (a, b) = (Share::join_as(&bucket, "kafka_d", "test", "A"), Share::join_as(&bucket, "kafka_d", "test", "B"));
        a.set_parts(4);
        b.set_parts(4);
        let held = || (a.running(), b.running());
        let seen = |share: &Share| share.inner.state().holders.as_ref().map_or(0, BTreeMap::len);
        until("two parts each", Duration::from_secs(20), || held().0.len() == 2 && held().1.len() == 2);
        until("each sees the four", Duration::from_secs(5), || seen(&a) == 4 && seen(&b) == 4);
        let before = held();

        let bus = bus::connect_own(&server.url()).unwrap();
        let stream = format!("KV_{}", bucket_name());
        let ask = |subject: String, body: &'static str| {
            let answer = bus.request(&subject, body, Duration::from_secs(5)).unwrap();
            serde_json::from_slice::<serde_json::Value>(&answer.data).unwrap()
        };
        let names = ask(format!("$JS.API.CONSUMER.NAMES.{stream}"), "");
        let names = names["consumers"].as_array().expect("consumers");
        assert_eq!(names.len(), 2, "one watch each");
        for name in names {
            let subject = format!("$JS.API.CONSUMER.PAUSE.{stream}.{}", name.as_str().unwrap());
            let paused = ask(subject, r#"{"pause_until":"2099-01-01T00:00:00Z"}"#);
            assert_eq!(paused["paused"], true, "{paused}");
        }
        until("the views run out", Duration::from_secs(10), || seen(&a) < 4 && seen(&b) < 4);
        until("each sees the four again", Duration::from_secs(20), || seen(&a) == 4 && seen(&b) == 4);
        assert_eq!(held(), before, "nothing changed hands");
    }

    /// A link to `upstream` whose answers come late: what the client sends
    /// goes through at once, and what the server sends comes `delay` ms late,
    /// in order, the delay read as each piece arrives. Its port.
    fn slow_proxy(upstream: u16, delay: Arc<AtomicU64>) -> u16 {
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for client in listener.incoming() {
                let (Ok(client), Ok(server)) = (client, TcpStream::connect(("127.0.0.1", upstream))) else { continue };
                let (mut from_client, mut to_server) = (client.try_clone().unwrap(), server.try_clone().unwrap());
                thread::spawn(move || {
                    let _ = std::io::copy(&mut from_client, &mut to_server);
                });
                let (mut from_server, mut to_client) = (server, client);
                let (pieces, due) = mpsc::channel::<(Instant, Vec<u8>)>();
                let delay = delay.clone();
                thread::spawn(move || {
                    let mut buf = [0u8; 65536];
                    loop {
                        let n = match from_server.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        let at = Instant::now() + Duration::from_millis(delay.load(Ordering::SeqCst));
                        if pieces.send((at, buf[..n].to_vec())).is_err() {
                            break;
                        }
                    }
                });
                thread::spawn(move || {
                    for (at, piece) in due {
                        thread::sleep(at.saturating_duration_since(Instant::now()));
                        if to_client.write_all(&piece).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        port
    }

    /// The bucket on `server`, with a TTL of `secs`, through a link whose
    /// answers come late, and that link's delay, none yet.
    fn slow_bucket(server: &Server, secs: u64) -> (Bucket, Arc<AtomicU64>) {
        let delay = Arc::new(AtomicU64::new(0));
        let port = slow_proxy(server.port(), delay.clone());
        (bucket_at(&format!("nats://127.0.0.1:{port}"), secs), delay)
    }

    /// A renewal is dated from its send, not from its answer: the server
    /// stored it as it came, and the key ages out a TTL after. At a TTL of
    /// 3 s one renewal's answer comes 0.9 s late, and the server stops before
    /// the next one: the holder counts its lease lost 2.4 s after that
    /// renewal went out, before its key can age out. Dated from its answer it
    /// would run until 3.3 s.
    #[test]
    #[ignore]
    fn a_renewal_is_dated_from_its_send() {
        let server = Server::start();
        let _made = bucket(&server, 3);
        let (slow, delay) = slow_bucket(&server, 3);
        let a = acquire_as(&slow, "solo_r", "test", "A", || true).expect("A holds it");
        let renewed = || a.share.inner.state().held.get(&0).map(|part| part.renewed);
        let before = renewed();
        until("A renews", Duration::from_secs(3), || renewed() != before);
        let last = renewed().expect("held");
        // the next renewal goes out a third of a TTL after this one, within a
        // tick; the server answers it at once, the link 0.9 s later, and the
        // server stops before the renewal after it
        delay.store(900, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(1500).saturating_sub(last.elapsed()));
        server.freeze(true);
        until("the late answer comes back", Duration::from_secs(2), || renewed().is_some_and(|at| at != last));
        let sent = Instant::now() - Duration::from_millis(900);
        until("A counts its lease lost", Duration::from_secs(3), || a.lost());
        let after = sent.elapsed();
        server.freeze(false);
        assert!(after >= Duration::from_millis(2300), "lost {after:?} after the renewal went out, before the deadline");
        assert!(after < Duration::from_millis(2900), "lost {after:?} after the renewal went out: its key ages out 3 s after");
    }

    /// A renewal that comes back to a lease its holder counted lost is
    /// undone. The server stops (SIGSTOP) under a singleton, at a TTL of 3 s,
    /// and the holder counts its lease lost at the deadline. The server goes
    /// on and stores the renewal that waited, which would keep the key 3 s
    /// more with nobody running the unit: its holder deletes it as it comes
    /// back.
    #[test]
    #[ignore]
    fn a_late_renewal_of_a_lost_lease_is_undone() {
        let server = Server::start();
        let bucket = bucket(&server, 3);
        let a = acquire_as(&bucket, "solo_u", "test", "A", || true).expect("A holds it");
        let renewed = || a.share.inner.state().held.get(&0).map(|part| part.renewed);
        let before = renewed();
        until("A renews", Duration::from_secs(3), || renewed() != before);
        let last = renewed().expect("held");
        server.freeze(true);
        until("A counts its lease lost", Duration::from_secs(4), || a.lost());
        server.freeze(false);
        let thawed = last.elapsed();
        assert!(thawed < Duration::from_millis(2900), "the server goes on before the key could age out: {thawed:?}");
        until("the key is gone", Duration::from_secs(1), || holder(&bucket, "solo_u").is_none());
    }

    /// A take over a deleted key is three round trips: an update on revision
    /// 0, the key's entry, an update on the delete marker's revision. It is
    /// dated from the last, the write that took the key. At a TTL of 3 s,
    /// with every answer 0.88 s late, it comes back 2.6 s after its first
    /// step, past the deadline of 2.4 s, and 0.88 s after the write that took
    /// the key: the holder keeps it, its renewals going out back to back.
    #[test]
    #[ignore]
    fn a_take_over_a_deleted_key_is_dated_from_the_write_that_took_it() {
        let server = Server::start();
        let direct = bucket(&server, 3);
        let (slow, delay) = slow_bucket(&server, 3);
        drop(acquire_as(&direct, "solo_m", "test", "A", || true).expect("A takes it"));
        assert_eq!(holder(&direct, "solo_m"), None, "released: a delete marker");
        delay.store(880, Ordering::SeqCst);
        let start = Instant::now();
        let b = acquire_as(&slow, "solo_m", "test", "B", || start.elapsed() < Duration::from_secs(6)).expect("B takes it");
        let took = start.elapsed();
        assert!(!b.lost(), "B holds it");
        assert!(took >= Duration::from_millis(2640), "three round trips: {took:?}");
        let held = Instant::now();
        while held.elapsed() < Duration::from_secs(3) {
            assert!(!b.lost(), "renewed, each answer 0.88 s late");
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(holder(&direct, "solo_m").as_deref(), Some("B"));
    }

    /// A take whose answer comes back past the deadline, counted from the
    /// write that took the key, is not held: its key is deleted as the answer
    /// comes, and not left a TTL with nobody running the unit. TTL 4 s, every
    /// answer 3.4 s late, past the deadline of 3.2 s. Once the link is fast
    /// again, the next take holds.
    #[test]
    #[ignore]
    fn a_take_that_comes_back_past_the_deadline_is_undone() {
        let server = Server::start();
        let direct = bucket(&server, 4);
        let (slow, delay) = slow_bucket(&server, 4);
        delay.store(3400, Ordering::SeqCst);
        let b = thread::spawn(move || acquire_as(&slow, "solo_l", "test", "B", || true));
        until("B's take lands", Duration::from_secs(2), || holder(&direct, "solo_l").is_some());
        let landed = Instant::now();
        until("its key is deleted", Duration::from_secs(5), || holder(&direct, "solo_l").is_none());
        let gone = landed.elapsed();
        delay.store(0, Ordering::SeqCst);
        assert!(gone < Duration::from_millis(3800), "deleted as the answer came, not aged out 4 s after the take: {gone:?}");
        let lease = b.join().unwrap().expect("B takes it at last");
        assert!(!lease.lost(), "B's late take was never held, and the next one holds");
    }
}
