//! The turns of an attempt: each waits for a message or a deadline, feeds
//! what came, and fires the timers that came due.

use super::*;

/// What an attempt keeps for its snapshots: where its engine stands, and how
/// far that moved since the last one. A snapshot stands for every message up
/// to there: each was taken in, or is a dead letter.
pub(super) struct Books {
    pub(super) stand: Stand,
    /// The messages taken since the last snapshot.
    pub(super) messages: u64,
    /// The state moved since the last snapshot with no message behind it: a
    /// timer fired, or silence closed what raised an alert. An alert raised
    /// so is raised again by a start from before it.
    pub(super) moved: bool,
    /// The dead letters the queue refused: no snapshot is taken past them.
    pub(super) letters: Letters<Unwritten>,
    /// The last try at a snapshot, which says when the next one can come.
    pace: Pace,
    /// How many the store refused since the last it took.
    pub(super) refused: u32,
    /// When the unit last asked how far it read the stream ([`Books::look`]).
    last_look: Instant,
    /// How far the last snapshot says that the unit read.
    saved: u64,
    /// The last turn found nothing to feed: the engine has all that the
    /// reader handed over.
    idle: bool,
    /// The silence since the last message taken.
    pub(super) quiet: Quiet,
    /// It said that its consumer cannot be asked ([`Books::all_is_read`]).
    unasked: bool,
    left: Left,
}

/// The consumers of former holders whose removal got no answer at the start,
/// asked for again while the attempt runs. What is left when it ends is said.
struct Left {
    unit: String,
    stream: String,
    names: std::collections::VecDeque<String>,
    asked: Instant,
}

impl Left {
    /// One round: once `fence` says that the key is still held, ask `remove`
    /// for each, up to the first that fails, which goes last: the loop waits
    /// for one removal that gets no answer, at most.
    fn round(&mut self, fence: impl FnOnce() -> bool, mut remove: impl FnMut(&str) -> Result<(), String>) {
        self.asked = Instant::now();
        if self.names.is_empty() || !fence() {
            return;
        }
        while let Some(name) = self.names.pop_front() {
            if remove(&name).is_err() {
                self.names.push_back(name);
                return;
            }
        }
    }
}

impl Drop for Left {
    fn drop(&mut self) {
        if self.names.is_empty() {
            return;
        }
        eprintln!(
            "[vejas] {}: the consumers of a former holder stay on {}, as the bus did not answer: {}; the next start removes them",
            self.unit,
            self.stream,
            Vec::from_iter(self.names.iter().map(String::as_str)).join(", "),
        );
    }
}

/// How many snapshot cadences pass between two looks at how far the unit read
/// the stream, the loop's ([`Books::look`]) and that of a reader that is not
/// behind ([`Reach`]): a minute, at five seconds each.
pub(super) const LOOK_EVERY: u32 = 12;

impl Books {
    fn new(unit: &Attempt, begun: &Begun) -> Self {
        Books {
            left: Left {
                unit: unit.handle.spec.name.clone(),
                stream: unit.stream.to_string(),
                names: begun.left.iter().cloned().collect(),
                asked: Instant::now(),
            },
            stand: begun.place.stand,
            messages: 0,
            moved: begun.owes,
            letters: Letters::default(),
            pace: Pace::new(Instant::now()),
            refused: 0,
            last_look: Instant::now(),
            saved: begun.place.stand.read_to(),
            idle: false,
            quiet: Quiet::new(),
            unasked: false,
        }
    }

    /// The engine was fed this message.
    pub(super) fn take(&mut self, mark: MessageMark) {
        self.stand.take(mark);
        self.messages += 1;
        self.quiet.ends();
    }

    /// The message is a dead letter that the engine never took: the silence
    /// goes on, after the same message.
    pub(super) fn pass(&mut self, mark: MessageMark) {
        self.stand.pass(mark);
        self.messages += 1;
    }

    /// A snapshot is owed: the state moved since the last one.
    pub(super) fn owed(&self) -> bool {
        self.moved || self.messages > 0
    }

    /// Ask how far the unit read the stream, for its snapshots to say it: the
    /// next start counts from there what the stream let go. The stream says
    /// first where it ends, then the consumer whether it holds anything
    /// more. Not while a message waits to be fed: the consumer counts it as
    /// acked once the stream let it go. As the attempt ends it is worth a
    /// snapshot; while it runs, only once most of the stream came after what
    /// the last one says, so that a quiet unit takes few.
    pub(super) fn look(&mut self, unit: &Attempt, begun: &Begun, ends: bool) {
        let Attempt { nc, js, stream, consumes, .. } = *unit;
        if !self.idle || !consumes || !nc.connected() {
            return;
        }
        self.last_look = Instant::now();
        let Ok(now) = js.stream_state(stream) else { return };
        let Ok(consumer) = js.consumer_info(stream, &begun.consumer) else { return };
        if all_read(&consumer, self.letters.len()) {
            self.stand = self.stand.looked_to(now.last_seq);
        }
        self.moved |= self.stand.read_to() > self.saved && (ends || is_old(self.saved, &now));
    }

    /// Take a snapshot where the engine stands. The second one in a row that
    /// the store refuses is said in `last_error` too: a restart would replay
    /// all that came since the last it took.
    pub(super) fn snapshot(
        &mut self,
        unit: &Attempt,
        begun: &Begun,
        program: &varpulis_engine::Program,
        guard: &mut PanicGuard,
    ) -> Result<(), String> {
        let Attempt { handle, version, store, settings, .. } = *unit;
        let Some(store) = store else { return Ok(()) };
        const SAID: &str = "snapshot: ";
        let began = Instant::now();
        let taken = snapshot_unit(store, &handle.spec.name, version, begun.place.stream_created, program, &self.stand);
        let stored = taken.as_ref().ok().copied();
        self.tried(&handle.spec.name, began, Instant::now(), stored, settings.snapshot_every);
        match &taken {
            Ok(_) => {
                if self.refused > 1 {
                    health::trouble(&handle.spec.name, "snapshots", None);
                }
                self.refused = 0;
                self.messages = 0;
                self.moved = false;
                self.saved = self.stand.read_to();
                guard.snapshot_at(self.stand.seq);
            }
            Err(e) => {
                self.refused += 1;
                if self.refused > 1 {
                    let said = format!("{SAID}{e}: {} in a row, a restart replays what came since the last one taken", self.refused);
                    health::trouble(&handle.spec.name, "snapshots", Some(&said));
                }
            }
        }
        taken.map(drop)
    }

    /// A try at a snapshot ran from `began` to `ended`: the next one waits for
    /// its pause. `stored` is the size of the snapshot that it stored.
    fn tried(&mut self, unit: &str, began: Instant, ended: Instant, stored: Option<usize>, every: Duration) {
        self.pace.tried(began, ended);
        if let Some(said) = stored.and_then(|bytes| self.pace.slow(bytes, every)) {
            eprintln!("[vejas] {unit}: {said}");
        }
    }
}

impl Books {
    /// Whether what the stream held as the attempt began is read: the engine
    /// stands at the stream's end of then, or the consumer says that it holds
    /// nothing more.
    fn caught_up(&mut self, unit: &Attempt, begun: &Begun) -> bool {
        self.stand.seq >= begun.place.stream_end || self.all_is_read(unit, begun).is_some()
    }

    /// What the bus says of the unit's consumer, once it holds nothing more
    /// for the unit. Silence does not say it, as a slow bus is silent too, and
    /// so is one that is away. A bus back without its last writes says it of a
    /// consumer that stands past the stream's end, whose messages it will
    /// never bring: its word counts on the connection where the stream was
    /// checked, still the one in use once it answered. A consumer that cannot
    /// be asked says nothing, once on the log.
    pub(super) fn all_is_read(&mut self, unit: &Attempt, begun: &Begun) -> Option<Value> {
        let Attempt { handle, nc, js, stream, .. } = *unit;
        let connection = js.connections();
        if !nc.connected() || begun.checked_on.load(Ordering::SeqCst) != connection {
            return None;
        }
        match js.consumer_info(stream, &begun.consumer) {
            Ok(consumer) => (js.connections() == connection && all_read(&consumer, self.letters.len())).then_some(consumer),
            Err(e) => {
                if !std::mem::replace(&mut self.unasked, true) {
                    eprintln!(
                        "[vejas] {}: its consumer does not say what it still holds ({e}): its timers, and what silence \
                         closes, wait until it does",
                        handle.spec.name
                    );
                }
                None
            }
        }
    }
}

/// Take one turn after the other until the attempt ends.
#[allow(clippy::too_many_arguments)]
pub(super) fn turns(
    unit: &Attempt,
    begun: &Begun,
    mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
    rx: &std::sync::mpsc::Receiver<bus::Message>,
    // messages read and not fed yet: a batch that holds a message the engine
    // panicked on ends before it, and the rest waits here, ahead of the
    // channel, as does what a stop left of a batch
    carry: &mut std::collections::VecDeque<bus::Message>,
    gone: &Arc<Mutex<Option<String>>>,
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Ended, String> {
    let Attempt { handle, nc, js, stream, subj_root, timed, consumes, stateful, lease, store, .. } = *unit;
    let Settings { snapshot_every, snapshot_every_acks, .. } = *unit.settings;
    // Once the lease is lost, the unit feeds nothing more: another
    // instance may hold it, and feed the same messages.
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    let mut at = Books::new(unit, begun);
    // the snapshot of the start counts as a try
    if let Some((began, ended, stored)) = begun.tried {
        at.tried(&handle.spec.name, began, ended, stored, snapshot_every);
    }
    // The backlog the consumer holds at the start: a timer waits until it is
    // read, so that a replayed event comes before the beats that came due
    // while the unit was down.
    let mut live = !(stateful && consumes) || at.caught_up(unit, begun);
    // The last `fire_due` failed and said so in `last_error`.
    let mut timers_failed = false;
    let mut clock_watch = ClockWatch::default();
    // A message the engine has taken in is not fed to it again, where
    // it would count twice: a batch the bus does not confirm starts
    // the unit again (see `confirm_alerts`), and a copy is acked.
    let mut outbox = nc.batch_stored(&subj_root);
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
            snapshot_as_it_ends(unit, begun, &mut at, program, guard, "it stops");
            return Ok(Ended::Stopped);
        }
        // The lease is lost: what was fed is settled (the batch
        // before), and nothing more is fed. The last snapshot
        // stands for what this holder acked, under its own
        // holding's object: no other holder's is overwritten, and
        // the furthest decides of a start (`choice`). The unit then
        // stands by again.
        if lease_lost() {
            eprintln!("[vejas] {}: its lease is lost: it feeds nothing more, and stands by", handle.spec.name);
            snapshot_as_it_ends(unit, begun, &mut at, program, guard, "its lease is lost");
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
        if let Some(left) = at.letters.wait() {
            wait = wait.min(left);
        }
        if timed && live {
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
                live = live || at.caught_up(unit, begun);
                if live && !lease_lost() {
                    at.nothing_came(unit, begun, program, &mut outbox)?;
                }
                // a quiet unit still says the losses it held back
                losses.report(&handle.spec.name, &program, &js, &subj_root);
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
                // The consumer is gone, alone or with its stream, or a
                // delivery never came, or the stream lost what was
                // read: a snapshot of what the unit acked keeps its
                // state, and the next start makes the consumer again
                // after it, on the stream as it finds it (`place`), past
                // a message that no delivery brings (`pass_unreadable`).
                guard.looks = true;
                snapshot_as_it_ends(unit, begun, &mut at, program, guard, "it starts again");
                return Err(why);
            }
        };
        at.idle = got.is_none();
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
            if let Some(ended) = feed(unit, begun, batch, carry, round_t0, &mut outbox, &mut at, program, losses, guard)? {
                return Ok(ended);
            }
            live = live || at.stand.seq >= begun.place.stream_end;
        }
        // The timers that came due fire after what has arrived is
        // processed, and their alerts go out as a tick's do. Late, a
        // timer fires once and the periods it skipped are a loss.
        if timed && live && !lease_lost() {
            let now = varpulis_engine::Utc::now();
            clock_watch.check(&handle.spec.name, timers_clock, now, &js, &subj_root);
            if program.next_deadline().is_some_and(|due| due <= now) {
                match program.fire_due(now) {
                    Ok(emits) => {
                        if !emits.is_empty() {
                            Unprompted::hold(&mut outbox, unit, &emits, None, true)?.publish(&mut outbox, unit)?;
                        }
                        if timers_failed {
                            timers_failed = false;
                            health::trouble(&handle.spec.name, "timers", None);
                        }
                    }
                    Err(e) => {
                        eprintln!("[vejas] {}: timers at {}: {e}", handle.spec.name, now.to_rfc3339());
                        health::passing(&handle.spec.name, "timers", &format!("timers: {e}"));
                        timers_failed = true;
                    }
                }
                timers_clock = Some(now);
                at.moved = true;
                losses.report(&handle.spec.name, &program, &js, &subj_root);
            }
        }
        if !lease_lost() {
            at.letters.write_due(unit, begun, guard);
        }
        if stateful && at.last_look.elapsed() >= snapshot_every.saturating_mul(LOOK_EVERY) {
            at.look(unit, begun, false);
        }
        // busy or not, as often as the unit looks
        if !at.left.names.is_empty() && !lease_lost() && at.left.asked.elapsed() >= snapshot_every.saturating_mul(LOOK_EVERY) {
            let fence = || lease.as_ref().is_some_and(|held| held.fence());
            at.left.round(fence, |name| js.remove_consumer(stream, name));
        }
        // Whatever the turn did, a snapshot is taken here once one is due:
        // after a batch, a timer, an alert that silence raised, or nothing
        // at all, for what the turns before moved.
        let due = store.is_some()
            && at.owed()
            && at.letters.is_empty()
            && at.pace.due(Instant::now(), at.messages, at.refused, snapshot_every_acks, snapshot_every);
        if due {
            if let Err(e) = at.snapshot(unit, begun, program, guard) {
                let next = at.pace.wait(snapshot_every).as_secs();
                eprintln!("[vejas] {}: snapshot: {e} (the next try is in {next} s)", handle.spec.name);
            }
        }
    }
}

#[cfg(test)]
mod left_tests {
    use super::*;

    fn left(names: &[&str]) -> Left {
        let names = names.iter().map(|name| name.to_string()).collect();
        Left { unit: "detect:pair".into(), stream: "VEJAS".into(), names, asked: Instant::now() }
    }

    /// Nothing is asked once the key is lost. A round stops at the first
    /// removal that fails, which the next one asks last.
    #[test]
    fn a_round_asks_under_the_fence_and_stops_where_the_bus_fails() {
        let mut left = left(&["a", "b", "c"]);
        let mut asked = Vec::new();
        left.round(|| false, |name| {
            asked.push(name.to_string());
            Ok(())
        });
        assert_eq!((asked.len(), left.names.len()), (0, 3));
        left.round(|| true, |name| {
            asked.push(name.to_string());
            if name == "b" { Err("no answer".into()) } else { Ok(()) }
        });
        assert_eq!(asked, ["a", "b"]);
        assert_eq!(Vec::from_iter(&left.names), ["c", "b"]);
        left.round(|| true, |_| Ok(()));
        assert!(left.names.is_empty());
    }
}
