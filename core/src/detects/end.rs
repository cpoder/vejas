//! How an attempt ends, and the snapshot it takes then.

use super::*;

/// How an attempt of a detect unit ended, when it ended without an error.
pub(crate) enum Ended {
    /// Asked to stop: the unit was removed or changed, or the process stops.
    Stopped,
    /// Its lease was lost: it stands by again, with no restart counted.
    LeaseLost,
}

/// The snapshot an attempt takes as it ends, on a stop or with its consumer
/// gone, for a unit that acked or fired a timer since its last one: at what
/// it acked, so that the next start replays none of it. It says on the log
/// what it did, and why it took none: a message waits for its dead letter,
/// which a snapshot past it would skip; the connection to the bus is down,
/// which the write would wait for; or the store refused it. The next start
/// then replays what was acked since the snapshot before.
#[allow(clippy::too_many_arguments)]
pub(crate) fn snapshot_as_it_ends(
    nc: &bus::Bus,
    store: &SnapshotStore,
    unit: &str,
    version: &str,
    stream_created: Option<i64>,
    program: &varpulis_engine::Program,
    acked_max: u64,
    waiting: usize,
    why: &str,
) -> bool {
    let none = |what: String| {
        eprintln!(
            "[vejas] {unit}: {why}: no last snapshot, {what}: the next start replays what it acked since \
             the snapshot before"
        );
        false
    };
    if waiting > 0 {
        return none(format!("{waiting} message(s) wait for their dead letter"));
    }
    if !nc.connected() {
        return none("the connection to the bus is down".into());
    }
    match snapshot_unit(store, unit, version, stream_created, program, acked_max) {
        Ok(()) => {
            eprintln!("[vejas] {unit}: {why}: its last snapshot stands for stream seq {acked_max}");
            true
        }
        Err(e) => none(e),
    }
}
