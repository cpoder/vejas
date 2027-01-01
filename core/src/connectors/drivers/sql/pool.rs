//! The connections of the services of `sql-rpc`: at most `CONNECTIONS_MAX` of
//! one service open at once on an instance, the calls past it waiting. An idle
//! one is used again, and closed after 60 seconds.

use std::collections::HashMap;
use std::sync::{Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::client::{Connection, Described};
use super::types::Type;

/// How long a connection stays open with nothing to do.
pub(super) const IDLE: Duration = Duration::from_secs(60);

/// What makes connections one service's: a change of any of it makes new ones.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Key {
    pub(super) service: String,
    pub(super) url: String,
    pub(super) user: String,
    pub(super) password: String,
    /// `TLS`, `CA`, `CLIENT_CERT` and `CLIENT_KEY`.
    pub(super) tls: (bool, Option<String>, Option<String>, Option<String>),
}

/// An open connection, with what it was told about its statements and about
/// the types that they name.
pub(super) struct Session {
    pub(super) connection: Connection,
    pub(super) described: HashMap<String, Described>,
    pub(super) types: HashMap<u32, Type>,
}

impl Session {
    pub(super) fn new(connection: Connection) -> Session {
        Session { connection, described: HashMap::new(), types: HashMap::new() }
    }
}

struct Idle {
    session: Session,
    since: Instant,
}

#[derive(Default)]
struct Pool {
    /// The connections open or being opened, idle ones included.
    open: usize,
    idle: Vec<Idle>,
}

#[derive(Default)]
struct Pools {
    of: HashMap<Key, Pool>,
    /// The thread that closes the idle ones runs.
    reaping: bool,
}

static POOLS: LazyLock<Mutex<Pools>> = LazyLock::new(Default::default);
/// Said when a connection was given back or closed.
static FREED: Condvar = Condvar::new();

fn pools() -> MutexGuard<'static, Pools> {
    POOLS.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pools {
    /// `closed` connections of `key` are open no more. A service that has none
    /// is forgotten, and its password with it.
    fn closed(&mut self, key: &Key, closed: usize) {
        if let Some(pool) = self.of.get_mut(key) {
            pool.open = pool.open.saturating_sub(closed);
            if pool.open == 0 {
                self.of.remove(key);
            }
        }
    }
}

/// One of the connections that a service may have: counted until it is
/// dropped, or given back.
pub(super) struct Slot {
    /// None once it is given back.
    key: Option<Key>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            pools().closed(&key, 1);
            FREED.notify_all();
        }
    }
}

/// A slot of `key`, of `max`, and the idle connection that holds it if there
/// is one to use again. With `fresh` the caller opens its own. None when no
/// slot came free by `until`.
pub(super) fn take(key: &Key, max: usize, fresh: bool, until: Instant) -> Option<(Slot, Option<Session>)> {
    let slot = || Slot { key: Some(key.clone()) };
    let mut held = pools();
    loop {
        let pool = held.of.entry(key.clone()).or_default();
        if !fresh {
            if let Some(Idle { mut session, .. }) = pool.idle.pop() {
                drop(held);
                // the server may have ended it while it was idle
                if session.connection.at_rest() {
                    return Some((slot(), Some(session)));
                }
                // closed without the lock: a close writes to its server
                drop(session);
                held = pools();
                held.closed(key, 1);
                continue;
            }
        }
        if pool.open < max {
            pool.open += 1;
            drop(held);
            return Some((slot(), None));
        }
        // an idle one gives its place to the one to be opened
        if let Some(idle) = pool.idle.pop() {
            drop(held);
            drop(idle);
            return Some((slot(), None));
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        held = FREED.wait_timeout(held, left).unwrap_or_else(PoisonError::into_inner).0;
    }
}

/// Keeps `session` for the next call.
pub(super) fn give(mut slot: Slot, session: Session) {
    let Some(key) = slot.key.take() else { return };
    let mut held = pools();
    held.of.entry(key).or_default().idle.push(Idle { session, since: Instant::now() });
    if !held.reaping {
        held.reaping = std::thread::Builder::new().name("sql-idle".into()).spawn(reaper).is_ok();
    }
    drop(held);
    FREED.notify_all();
}

/// Closes the idle connections of `key`: after one failed for the system's
/// sake, they may lead where it led.
pub(super) fn drain(key: &Key) {
    let mut held = pools();
    let Some(pool) = held.of.get_mut(key) else { return };
    let idle = std::mem::take(&mut pool.idle);
    held.closed(key, idle.len());
    drop(held);
    drop(idle);
    FREED.notify_all();
}

/// Closes what has been idle for [`IDLE`] at `now`, and forgets a service
/// with no connection. When the next one is due, if one is idle.
fn reap(held: &mut Pools, now: Instant, closed: &mut Vec<Idle>) -> Option<Instant> {
    let mut next: Option<Instant> = None;
    for pool in held.of.values_mut() {
        let (old, young): (Vec<Idle>, Vec<Idle>) =
            std::mem::take(&mut pool.idle).into_iter().partition(|idle| now.saturating_duration_since(idle.since) >= IDLE);
        pool.open = pool.open.saturating_sub(old.len());
        closed.extend(old);
        pool.idle = young;
        for idle in &pool.idle {
            let due = idle.since + IDLE;
            next = Some(next.map_or(due, |next| next.min(due)));
        }
    }
    held.of.retain(|_, pool| pool.open > 0);
    next
}

/// The one thread that closes idle connections. It ends when none is idle.
fn reaper() {
    loop {
        let mut closed = Vec::new();
        let mut held = pools();
        let next = reap(&mut held, Instant::now(), &mut closed);
        held.reaping = next.is_some();
        drop(held);
        // closed without the lock: a close writes to its server
        drop(closed);
        FREED.notify_all();
        let Some(next) = next else { return };
        std::thread::sleep(next.saturating_duration_since(Instant::now()));
    }
}

/// Whether something is kept of the service `name`.
#[cfg(test)]
pub(super) fn known(name: &str) -> bool {
    pools().of.keys().any(|key| key.service == name)
}

/// The idle connections of the service `name` are made as old as `by`, and
/// what is due is closed: how many of its connections stay open.
#[cfg(test)]
pub(super) fn aged(name: &str, by: Duration) -> usize {
    let mut closed = Vec::new();
    let mut held = pools();
    for (key, pool) in &mut held.of {
        if key.service == name {
            pool.idle.iter_mut().for_each(|idle| idle.since = Instant::now() - by);
        }
    }
    reap(&mut held, Instant::now(), &mut closed);
    let open = held.of.iter().filter(|(key, _)| key.service == name).map(|(_, pool)| pool.open).sum();
    drop(held);
    open
}
