//! How an attempt ends, and the snapshot it takes then.

use super::*;

/// How an attempt of a detect unit ended, when it ended without an error.
pub(crate) enum Ended {
    /// Asked to stop: the unit was removed or changed, or the process stops.
    Stopped,
    /// Its lease was lost: it stands by again, with no restart counted.
    LeaseLost,
    /// The engine or the runtime refuses the unit's file, `source`, at load.
    Refused { why: String, source: String },
}

/// The snapshot an attempt takes as it ends, `why`, for a unit that owes one:
/// where its engine stands, so that the next start replays none of it, and
/// how far it read the stream, for the next start to count from. The
/// letters that wait are tried once more first. It says on the log what it
/// did, and why it took none: a message waits for its dead letter, which a
/// snapshot past it would skip; the connection to the bus is down, which the
/// write would wait for; or the store refused it. The next start then
/// replays what was acked since the snapshot before.
pub(super) fn snapshot_as_it_ends(
    unit: &Attempt,
    begun: &Begun,
    at: &mut Books,
    program: &varpulis_engine::Program,
    guard: &mut PanicGuard,
    why: &str,
) {
    let name = &unit.handle.spec.name;
    if unit.store.is_none() {
        return;
    }
    at.look(unit, begun, true);
    if !at.owed() {
        return;
    }
    let none = |what: String| {
        eprintln!(
            "[vejas] {name}: {why}: no last snapshot, {what}: the next start replays what it acked since \
             the snapshot before"
        );
    };
    if !unit.nc.connected() {
        return none("the connection to the bus is down".into());
    }
    if let Err(refusal) = at.letters.write(unit, begun, guard) {
        return none(format!("{} message(s) wait for their dead letter: {refusal}", at.letters.len()));
    }
    match at.snapshot(unit, begun, program, guard) {
        Ok(()) => eprintln!("[vejas] {name}: {why}: its last snapshot stands for stream seq {}", at.stand.seq),
        Err(e) => none(e),
    }
}
