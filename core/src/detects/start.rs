//! The start of an attempt: the snapshot it restores, where it reads from,
//! and the consumer it makes.

use super::*;

/// What a start found of the unit as it was.
pub(super) struct Restored {
    pub(super) resume_seq: Option<u64>,
    pub(super) restored: bool,
    pub(super) snapshot_stream: Option<i64>,
    pub(super) timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
}

/// Restore the unit's snapshot into its engine, or say what is dropped, and
/// start its timers.
pub(super) fn restore(
    unit: &Attempt,
    heads: &[connectors::Head],
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Restored, String> {
    let Attempt { handle, js, subj_root, version, timed, consumes, store, .. } = *unit;
    let Settings { idle_grace, .. } = *unit.settings;
    let version: &str = version;
    let mut resume_seq: Option<u64> = None;
    let mut restored = false;
    // The bus stream the restored snapshot's sequence is of, when the
    // snapshot says.
    let mut snapshot_stream: Option<i64> = None;
    // The timers' clock: never earlier than this, or they stall (see
    // `ClockWatch`). Read off the snapshot restored, else the start.
    let mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>> = None;
    if let Some(store) = &store {
        // The furthest of this version's is restored, whichever
        // holding stored it (`connectors::restore_choice`). Else the
        // furthest of another version's says what is dropped.
        let chosen = connectors::restore_choice(&heads, &version).or_else(|| connectors::furthest_other(&heads, &version));
        let snap = match chosen {
            Some(head) => Some(connectors::snapshot_get(&store.objects, &head.object)?.ok_or_else(|| {
                format!("its snapshot {} is gone since it was listed: the start tries again", head.object)
            })?),
            None => None,
        };
        match snap {
            Some(snap) if *snap.version == *version && !guard.drops(&SnapshotMark::of(&snap)) => {
                guard.restoring = Some(SnapshotMark::of(&snap));
                #[cfg(feature = "test-faults")]
                faults::restore(&handle.spec.name);
                let back = program.restore(&snap.state);
                guard.restoring = None;
                back.map_err(|e| format!("restore snapshot: {e}"))?;
                eprintln!(
                    "[vejas] {}: restored its snapshot ({} bytes, stream seq {}, taken {}s ago)",
                    handle.spec.name,
                    snap.state.len(),
                    snap.seq,
                    now_secs().saturating_sub(snap.taken_at)
                );
                resume_seq = Some(snap.seq + 1);
                restored = true;
                snapshot_stream = snap.stream_created;
                guard.snapshot_at(snap.seq);
                if timed {
                    timers_clock = timer_clock_of(&snap.state);
                }
            }
            Some(snap) => {
                // What that program held is dropped: never in silence.
                let streams = reset_streams(&snap.state, &program);
                if *snap.version == *version {
                    eprintln!(
                        "[vejas] {}: its snapshot (stream seq {}) panicked twice as it was restored: dropped, \
                         {streams} stream(s) start again without what they held",
                        handle.spec.name, snap.seq
                    );
                } else {
                    eprintln!(
                        "[vejas] {}: its snapshot is of another version of the program ({} ≠ {}): ignored, \
                         {streams} stream(s) start again without what they held",
                        handle.spec.name, snap.version, version
                    );
                }
                if streams > 0 {
                    losses.reset(&handle.spec.name, streams, &js, &subj_root);
                }
            }
            None => {}
        }
    }
    // After the restore: a restored window's sources start counting
    // their silence from now.
    program.set_idle_grace(idle_grace);
    // Timers run on the wall clock, which the host owns (TimerClock::Host).
    // The first `fire_due` starts their schedules and fires nothing; a
    // restored schedule needs none, and the loop fires what came due
    // while the unit was down: once, the periods it missed counted.
    if timed && program.next_deadline().is_none() {
        let now = varpulis_engine::Utc::now();
        program.fire_due(now).map_err(|e| format!("start the timers: {e}"))?;
        timers_clock = Some(now);
    }
    // A program without a consumer has no stream position to stand for.
    if !consumes {
        resume_seq = None;
    }
    Ok(Restored { resume_seq, restored, snapshot_stream, timers_clock })
}

/// Where an attempt begins: the consumer it made, and where it stands.
pub(super) struct Begun {
    pub(super) consumer: String,
    pub(super) stream_created: Option<i64>,
    pub(super) start: Option<u64>,
    pub(super) first_floor: Option<u64>,
    pub(super) replaying: u64,
}

/// Make the unit's consumer where its engine stands, delete the others it
/// read, and take a first snapshot when it restored none. None: its lease was
/// lost meanwhile.
pub(super) fn begin(
    unit: &Attempt,
    heads: &[connectors::Head],
    from: &Restored,
    program: &varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Option<Begun>, String> {
    let Attempt { handle, js, stream, subj_root, version, filters, durable, timed, consumes, stateful, lease, holding, store, .. } = *unit;
    let Restored { resume_seq, restored, snapshot_stream, .. } = *from;
    // The bus stream as it is now, for a unit that keeps a position on
    // it: where it starts and ends, and which stream it is. Read before
    // the consumer is made: should the stream be made again in between,
    // the snapshots of this attempt name the stream before, and the
    // next start reads the new one from its first message, a repeat
    // and not a gap.
    let bus_now = if consumes && stateful { js.stream_state(&stream).ok() } else { None };
    // A snapshot names the stream its sequence is of. When another
    // stream of the same name was made since, that sequence says
    // nothing of this one: the unit keeps its state and reads this
    // stream from its first message. A snapshot taken before
    // snapshots named their stream cannot tell, nor can a start that
    // cannot read the stream: either resumes after its sequence.
    let remade = match (resume_seq, snapshot_stream, bus_now.and_then(|st| st.created)) {
        (Some(_), Some(was), Some(now)) => was != now,
        _ => false,
    };
    // A program with state has its consumer made again at each start,
    // after what its engine holds: the snapshot's sequence, else where
    // the unit's readers got to (below). A message the consumer
    // delivers a second time is then one this engine took in, and it
    // is not fed again (see the batch below). A stateless program
    // keeps its consumer, which other instances may share: a message
    // delivered again alerts again.
    //
    // Under a lease, the consumer is its holding's own
    // (`holding_consumer`), and the unit deletes every other one it
    // read, once it is sure it holds its key. A holder that stalled
    // past its lease, and wakes, pulls and acks on a consumer that
    // is gone: never on this one, whose messages it would take from
    // this holder. Without a lease it is the durable, as before
    // leases.
    let consumer = match &holding {
        Some(holding) => holding_consumer(&durable, holding),
        None => durable.clone(),
    };
    let theirs = readers(unit)?;
    // Where the unit's readers got to on the stream as it is now: the
    // furthest sequence of it a snapshot stands for, of any version,
    // and the furthest a consumer of the unit acked, of any holding.
    // A start that restores nothing begins after it: a holder that
    // lost its lease leaves its consumer to tell it, and what was
    // read before it is not read again.
    let known: Option<u64> = connectors::furthest_seq(&heads, bus_now.and_then(|st| st.created))
        .into_iter()
        .chain(theirs.iter().map(|c| c.floor))
        .max();
    let start = match resume_seq {
        Some(_) if remade => Some(bus_now.map_or(1, |st| st.first_seq.max(1))),
        Some(seq) => Some(seq),
        None if stateful && consumes => known.map(|seq| seq + 1),
        None => None,
    };
    // A snapshot of a stream made again since that does not name its
    // stream can still stand past the stream's end. The consumer
    // starts at that end, where the server would start it anyway: its
    // config then holds where it starts, which its ack floor is read
    // from (`JetStream::ack_floor`), and the snapshots that follow
    // stand for this stream's sequences. What the stream holds below
    // that end is not read.
    let asked = start;
    let start = start.map(|seq| bus_now.map_or(seq, |st| seq.min(st.last_seq.saturating_add(1))));
    let made_again = remade || start < asked;
    if remade {
        let at = resume_seq.map_or(0, |seq| seq.saturating_sub(1));
        eprintln!(
            "[vejas] {}: the bus stream {stream} was made again since its snapshot at stream seq {at}: \
             the unit keeps its state and reads the new stream from seq {}; what the old stream \
             held after seq {at}, if anything, was not read",
            handle.spec.name,
            start.unwrap_or(1),
        );
        losses.reset(&handle.spec.name, 1, &js, &subj_root);
    }
    if made_again {
        guard.stream_made_again();
    }
    // The stream the snapshots of this attempt stand for: the one read
    // above, else the one the snapshot named.
    let stream_created = bus_now.and_then(|st| st.created).or(snapshot_stream);
    // A unit with state names itself in its consumer's metadata, and
    // its holding under a lease: the next holder finds by them the
    // consumers it reads the floors of and deletes, and a replay of a
    // dead letter the consumer that reads now.
    let mut metadata: Vec<(&str, &str)> = Vec::new();
    if stateful {
        metadata.push(("vejas_unit", &handle.spec.name));
    }
    if let Some(holding) = &holding {
        metadata.push(("vejas_term", holding));
    }
    let create = |start: Option<u64>| {
        js.create_pull_consumer_as(&stream, &consumer, &filters, connectors::ack_wait(), start, None, &metadata)
    };
    let kept_from = kept_from(unit, &theirs, known)?;
    // The unit's other consumers, which go once this attempt's is
    // made (below). Unleased, none that a holding made: it may be
    // the consumer of a holder that runs now, beside this one.
    let others: Vec<&str> = theirs
        .iter()
        .filter(|c| c.name != consumer && (holding.is_some() || c.holding.is_none()))
        .map(|c| c.name.as_str())
        .collect();
    match start {
        _ if !consumes => {
            // A unit that dropped its `.from()`s leaves no consumer
            // behind to hold the stream's messages for it.
            let _ = js.delete_consumer(&stream, &durable);
            if restored {
                metrics::observe_restore(&handle.spec.name, 0);
            }
        }
        Some(seq) => {
            // The server cannot move an existing consumer: re-create it.
            let _ = js.delete_consumer(&stream, &consumer);
            create(Some(seq))?;
            if resume_seq.is_some() {
                metrics::observe_restore(&handle.spec.name, seq);
            }
        }
        None => create(kept_from)?,
    }
    // The unit's other consumers go, now that this attempt's holds
    // where it starts: under a lease, once a renewal says this holder
    // still holds its key (`Lease::fence`). What it deletes it listed
    // before that renewal, when no holding after its own had made a
    // consumer: a holder that stalls past its lease between the
    // renewal and the deletes deletes none of the next holder's. A
    // consumer a holder reads that goes all the same (by hand, say)
    // only starts its attempt again: its reader finds it gone, and
    // the attempt restores its snapshot (#125). What it fed since is
    // fed again, a duplicate and never a loss.
    if !others.is_empty() {
        if lease.as_ref().is_some_and(|held| !held.fence()) {
            return Ok(None);
        }
        for name in &others {
            let _ = js.delete_consumer(&stream, name);
        }
    }
    // Where the consumer acked everything, as it starts. The messages
    // the guard keeps up to there never come back: it forgets them
    // (ADR-0015, Amendment E).
    let floor_now = if consumes { js.ack_floor(&stream, &consumer).ok() } else { None };
    if let Some(floor) = floor_now {
        guard.message.acked_to(floor);
    }
    // A first snapshot at the consumer's position, so a crash before the
    // first cadence still replays from here rather than resuming past
    // events the state never saw. That position is never below the
    // consumer's start: the snapshot stands for no message the
    // consumer will not deliver. A snapshot restored of a stream made
    // again since names the stream that was, or stands past this
    // one's end: the restored state gets one too, at this stream's
    // position, naming this stream.
    let mut first_floor: Option<u64> = None;
    if let (Some(store), true) = (&store, !restored || made_again) {
        let floor = if consumes { floor_now } else { Some(0) };
        let at = snapshot_base(start, floor, consumes).0;
        match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, at) {
            Ok(()) => {
                first_floor = floor;
                guard.snapshot_at(at);
            }
            Err(e) => eprintln!("[vejas] {}: first snapshot: {e}", handle.spec.name),
        }
    }
    // The backlog the consumer holds at the start: a timer waits until
    // it is replayed, so a replayed event comes before the beats that
    // came due while the unit was down (see the loop).
    let replaying: u64 = if timed && consumes {
        js.consumer_info(&stream, &consumer).ok().and_then(|i| i["num_pending"].as_u64()).unwrap_or(0)
    } else {
        0
    };
    Ok(Some(Begun { consumer, stream_created, start, first_floor, replaying }))
}

/// Every consumer the unit read, with where each acked: those its
/// metadata names, of any holding and version, and its durable.
/// Read before any of them goes. For a unit with state, a listing
/// that fails fails the attempt, which starts again: the unit never
/// starts where it cannot tell what its readers acked. A stateless
/// unit reads its durable alone, as it did before units with state
/// took a lease, and says so: it then deletes no consumer a version
/// with state left, and where it has no durable yet, it starts
/// after the furthest snapshot alone.
fn readers(unit: &Attempt) -> Result<Vec<UnitConsumer>, String> {
    let Attempt { handle, js, stream, durable, stateful, .. } = *unit;
    let theirs = match js.consumers(&stream) {
        Ok(all) => unit_consumers(&all, &handle.spec.name, &durable),
        Err(e) if stateful => {
            return Err(format!(
                "the consumers of {stream} cannot be listed ({e}): a unit with state lists them at each \
                 start, which takes the permission to publish to $JS.API.CONSUMER.LIST.{stream}"
            ))
        }
        Err(e) => {
            eprintln!(
                "[vejas] {}: the consumers of {stream} cannot be listed ({e}): it reads its durable {durable} \
                 alone, as before units with state took a lease (to list them takes the permission to \
                 publish to $JS.API.CONSUMER.LIST.{stream})",
                handle.spec.name
            );
            let info: Vec<Value> = js.consumer_info(&stream, &durable).ok().into_iter().collect();
            unit_consumers(&info, &handle.spec.name, &durable)
        }
    };
    Ok(theirs)
}

/// A stateless unit's durable is made again with the start it has,
/// which the server cannot change: it keeps its place, and takes
/// the unit's subjects as they are now. Where there is none yet,
/// and a version with state read the stream, it starts after where
/// the unit's readers got to, not from the stream's first message:
/// the unit alerts on what came since, as the version before would
/// have. Another runtime that still runs that version stands by,
/// or has its consumer made again.
fn kept_from(unit: &Attempt, theirs: &[UnitConsumer], known: Option<u64>) -> Result<Option<u64>, String> {
    let Attempt { handle, js, stream, durable, consumes, stateful, .. } = *unit;
    let kept_from = if stateful || !consumes {
        None
    } else if theirs.iter().any(|c| c.name == *durable) {
        js.consumer_info(&stream, &durable)
            .ok()
            .filter(|info| info["config"]["deliver_policy"] == "by_start_sequence")
            .and_then(|info| info["config"]["opt_start_seq"].as_u64())
    } else {
        // the snapshots a version with state left of the stream as
        // it is now, which a stateless unit reads none of otherwise
        let now = js.stream_state(&stream).ok().and_then(|st| st.created);
        let kept = js.stream_state_if_any(&format!("OBJ_{}", connectors::DETECT_STATE_BUCKET)).ok().flatten().is_some();
        let heads = match kept.then(|| connectors::open_state_store(&js)).flatten() {
            Some(objects) => connectors::snapshot_heads(&objects, &handle.spec.name)?,
            None => Vec::new(),
        };
        connectors::furthest_seq(&heads, now).into_iter().chain(known).max().map(|seq| seq + 1)
    };
    Ok(kept_from)
}
