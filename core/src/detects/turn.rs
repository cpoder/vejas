//! The turns of an attempt: each waits for a message or a deadline, feeds
//! what came, and fires the timers that came due.

use super::*;

/// Snapshot bookkeeping: the highest acked stream sequence, the
/// messages left for redelivery (a snapshot must not stand for a
/// sequence with an unprocessed message below it), acks since the
/// last snapshot and when it was taken.
/// A snapshot stands for what is below the consumer's start, until
/// a message is acked; one taken after a timer fired, with no ack
/// since the start, stands for that.
/// The messages left for redelivery are known by their stream
/// sequence and stored time (`MessageMark`): a message at the
/// same sequence of a stream made again, which this attempt may
/// not have seen go, is another one.
pub(super) struct Books {
    pub(super) acked_max: u64,
    pub(super) position_known: bool,
    pub(super) retrying: std::collections::BTreeSet<MessageMark>,
    /// For a unit with a store, what each letter of `retrying` takes to
    /// be written again without its redelivery.
    pub(super) held: BTreeMap<MessageMark, HeldLetter>,
    pub(super) acks_since_snapshot: u64,
    /// A timer fired since the last snapshot: its schedule moved.
    pub(super) timers_moved: bool,
    pub(super) last_snapshot: Instant,
}

/// Take one turn after the other until the attempt ends.
#[allow(clippy::too_many_arguments)]
pub(super) fn turns(
    unit: &Attempt,
    begun: &Begun,
    mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
    rx: &std::sync::mpsc::Receiver<bus::Message>,
    gone: &Arc<Mutex<Option<String>>>,
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Ended, String> {
    let Attempt { handle, nc, js, subj_root, stem, version, timed, consumes, lease, store, .. } = *unit;
    let Settings { snapshot_every, snapshot_every_acks, idle_grace, .. } = *unit.settings;
    let Begun { stream_created, start, first_floor, mut replaying, .. } = *begun;
    // Once the lease is lost, the unit feeds nothing more: another
    // instance may hold it, and feed the same messages.
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    let (acked_max, position_known) = snapshot_base(start, first_floor, consumes);
    let mut at = Books {
        acked_max,
        position_known,
        retrying: std::collections::BTreeSet::new(),
        held: BTreeMap::new(),
        acks_since_snapshot: 0,
        timers_moved: false,
        last_snapshot: Instant::now(),
    };
    // The last `fire_due` failed and said so in `last_error`.
    let mut timers_failed = false;
    let mut clock_watch = ClockWatch::default();
    // A message the engine has taken in is not fed to it again, where
    // it would count twice: a batch the bus does not confirm starts
    // the unit again (see `confirm_alerts`), and a copy is acked.
    let mut outbox = nc.batch_stored(&subj_root);
    // Messages read and not fed yet: a batch that holds a message the
    // engine panicked on ends before it, and the rest waits here, ahead
    // of the channel.
    let mut carry: std::collections::VecDeque<bus::Message> = std::collections::VecDeque::new();
    // At most this many messages a batch. A test can make it fewer,
    // to know where a batch ends (`faults`).
    #[cfg(not(feature = "test-faults"))]
    let batch_max = 256;
    #[cfg(feature = "test-faults")]
    let batch_max = faults::batch_max(256);
    loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            // A clean stop: what is acked is in the snapshot, so a
            // restart replays nothing. The lease is released once
            // this attempt ends, after that snapshot: the next
            // holder starts at once, from it.
            if let Some(store) = &store {
                if (at.acks_since_snapshot > 0 || (at.timers_moved && at.position_known))
                    && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, at.acked_max, at.retrying.len(), "it stops")
                {
                    guard.snapshot_at(at.acked_max);
                }
            }
            return Ok(Ended::Stopped);
        }
        // The lease is lost: what was fed is settled (the batch
        // before), and nothing more is fed. The last snapshot
        // stands for what this holder acked, under its own
        // holding's object: no other holder's is overwritten, and
        // a start restores the furthest of its version
        // (`connectors::restore_choice`). The unit then stands by
        // again.
        if lease_lost() {
            eprintln!("[vejas] {}: its lease is lost: it feeds nothing more, and stands by", handle.spec.name);
            if let Some(store) = &store {
                if (at.acks_since_snapshot > 0 || (at.timers_moved && at.position_known))
                    && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, at.acked_max, at.retrying.len(), "its lease is lost")
                {
                    guard.snapshot_at(at.acked_max);
                }
            }
            // Its consumer stays: what it acked is where the next
            // holder starts when no snapshot of its version
            // stands there, and that holder deletes it once it
            // read it.
            return Ok(Ended::LeaseLost);
        }
        // Wait for a message or the next deadline, whichever comes
        // first: a deadline never passes unseen, and the loop never
        // spins (a deadline is always past the timers' clock). While
        // the backlog of the start replays, the timers wait for it.
        let mut wait = Duration::from_millis(500);
        if timed && replaying == 0 {
            if let Some(due) = program.next_deadline() {
                let left = (due - varpulis_engine::Utc::now()).to_std().unwrap_or(Duration::ZERO);
                wait = wait.min(left);
            }
        }
        // A batch is whatever has arrived: wait for one message, take
        // the rest without waiting, bounded.
        let got = match carry.pop_front().map(Ok).unwrap_or_else(|| rx.recv_timeout(wait)) {
            Ok(m) => Some(m),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                // nothing more to read: the start's backlog is replayed
                replaying = 0;
                // a quiet unit still says the losses it held back
                losses.report(&handle.spec.name, &program, &js, &subj_root);
                // Nothing to feed: close what time has closed on
                // quiet sources. Those emits stand for no message,
                // so there is nothing to ack; a crash before the
                // next snapshot replays and closes them again.
                if idle_grace.is_some() && !lease_lost() {
                    match program.tick() {
                        Ok(emits) if !emits.is_empty() => {
                            publish_unprompted(&mut outbox, &js, &handle.spec.name, &emits, &subj_root, &stem, &version, false)?;
                        }
                        Ok(_) => {}
                        Err(e) => eprintln!("[vejas] {}: tick: {e}", handle.spec.name),
                    }
                }
                None
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                // A stop ends the reader too, and a lost lease:
                // the top of the loop takes the last snapshot.
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) || lease_lost() {
                    continue;
                }
                let Some(why) = gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() else {
                    return Err("the consumer reader stopped".into());
                };
                // Under a lease, the next holder deletes every
                // consumer of the unit but its own: a holder that
                // stalled past its lease finds its consumer gone
                // as it wakes, before its lease's thread may say
                // the lease is lost. A renewal now says it: when
                // it fails, the lease is lost.
                if lease.as_ref().is_some_and(|held| !held.fence()) {
                    continue;
                }
                // The consumer is gone, alone or with its stream: a
                // snapshot of what the unit acked keeps its state,
                // and the next start makes the consumer again after
                // it, or reads a stream made again from its first
                // message, as that snapshot names the stream it read.
                if let Some(store) = &store {
                    if (at.acks_since_snapshot > 0 || (at.timers_moved && at.position_known))
                        && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, at.acked_max, at.retrying.len(), "its consumer is gone")
                    {
                        guard.snapshot_at(at.acked_max);
                    }
                }
                return Err(why);
            }
        };
        if let Some(first) = got {
            let round_t0 = Instant::now();
            let mut batch = vec![first];
            while batch.len() < batch_max {
                match carry.pop_front().map(Ok).unwrap_or_else(|| rx.try_recv()) {
                    Ok(m) => batch.push(m),
                    Err(_) => break,
                }
            }
            // A message the engine panicked on goes alone, in a batch
            // of its own: what came before it is settled first, its
            // alerts confirmed and its acks sent, and the message
            // waits for a snapshot that stands for all of it (below).
            let suspect_at = if guard.message.any() {
                batch.iter().position(|m| guard.panics_on(MessageMark::of(m)) > 0)
            } else {
                None
            };
            if let Some(at) = suspect_at {
                for m in batch.split_off(at.max(1)).into_iter().rev() {
                    carry.push_front(m);
                }
            }
            replaying = replaying.saturating_sub(batch.len() as u64);
            if let Some(ended) = feed(unit, begun, batch, round_t0, &mut outbox, &mut at, program, losses, guard)? {
                return Ok(ended);
            }
        }
        // The timers that came due fire after what has arrived is
        // processed, and their alerts go out as a tick's do. Late, a
        // timer fires once and the periods it skipped are a loss.
        if timed && replaying == 0 && !lease_lost() {
            let now = varpulis_engine::Utc::now();
            clock_watch.check(&handle.spec.name, timers_clock, now, &js, &subj_root);
            if program.next_deadline().is_some_and(|due| due <= now) {
                match program.fire_due(now) {
                    Ok(emits) => {
                        if !emits.is_empty() {
                            publish_unprompted(&mut outbox, &js, &handle.spec.name, &emits, &subj_root, &stem, &version, true)?;
                        }
                        if timers_failed {
                            timers_failed = false;
                            set_state(&handle, |st| {
                                if st.last_error.as_deref().is_some_and(|e| e.starts_with("timers: ")) {
                                    st.last_error = None;
                                }
                            });
                        }
                    }
                    Err(e) => {
                        eprintln!("[vejas] {}: timers at {}: {e}", handle.spec.name, now.to_rfc3339());
                        set_state(&handle, |st| st.last_error = Some(format!("timers: {e}")));
                        timers_failed = true;
                    }
                }
                timers_clock = Some(now);
                at.timers_moved = true;
                losses.report(&handle.spec.name, &program, &js, &subj_root);
                if let Some(store) = &store {
                    if snapshot_due(
                        at.position_known,
                        at.acks_since_snapshot,
                        !at.retrying.is_empty(),
                        at.last_snapshot.elapsed(),
                        snapshot_every_acks,
                        snapshot_every,
                    ) {
                        match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, at.acked_max) {
                            Ok(()) => {
                                at.acks_since_snapshot = 0;
                                at.timers_moved = false;
                                at.last_snapshot = Instant::now();
                                guard.snapshot_at(at.acked_max);
                            }
                            Err(e) => eprintln!("[vejas] {}: snapshot: {e} (the next timer tries again)", handle.spec.name),
                        }
                    }
                }
            }
        }
    }
}
