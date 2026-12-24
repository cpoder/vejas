//! A batch: each of its messages is fed to the engine, their alerts are
//! confirmed, the messages are acked, and a snapshot is taken when one is due.

use super::*;

/// Feed the messages of a batch, then settle them. An end when the attempt
/// ends at one of them.
#[allow(clippy::too_many_arguments)]
pub(super) fn feed(
    unit: &Attempt,
    begun: &Begun,
    batch: Vec<bus::Message>,
    round_t0: Instant,
    outbox: &mut bus::Batch,
    at: &mut Books,
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Option<Ended>, String> {
    let Attempt { handle, js, subj_root, stem, version, sources, stateful, lease, store, .. } = *unit;
    let Settings { snapshot_every, snapshot_every_acks, .. } = *unit.settings;
    let Begun { consumer, stream_created, .. } = begun;
    let stream_created = *stream_created;
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    let mut to_ack: Vec<(bus::Message, u64)> = Vec::new();
    // The runs that alerted, recorded once their alerts are confirmed.
    let mut alerted: Vec<Alerted> = Vec::new();
    for msg in batch {
        // On a stop, or once the lease is lost, what was
        // fed is settled below and the rest is not fed:
        // un-acked, it is delivered again to whoever reads
        // the consumer next, and the last snapshot stands
        // for what was fed.
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) || lease_lost() {
            break;
        }
        let mark = MessageMark::of(&msg);
        let seq = mark.seq;
        // A dead letter no snapshot stands for yet, replayed
        // after a restart: acked, and not fed again, however
        // many messages panicked since (ADR-0015, Amendment D).
        if guard.skips(mark) {
            to_ack.push((msg, seq));
            continue;
        }
        // A second delivery, of an ack lost or late: the engine of
        // a program with state took the message in, its consumer
        // being made at this start, so it is acked and not fed.
        // One nak'd when its dead letter failed was never taken in.
        if stateful
            && msg.delivery().is_some_and(|d| d.delivered > 1)
            && !at.retrying.contains(&mark)
        {
            to_ack.push((msg, seq));
            continue;
        }
        // The consumer's filters are the `.from()` subjects, so one
        // matches; the first declared wins when two overlap.
        let Some(event_type) = sources
            .iter()
            .find(|(topic, _)| connectors::subject_matches(topic, &msg.subject))
            .map(|(_, event_type)| event_type.as_str())
        else {
            return Err(format!(
                "received {} which no `.from()` subject matches: consumer `{consumer}` \
                 is not the one this unit created",
                msg.subject
            ));
        };
        let t0 = Instant::now();
        // The hop continues the trace of the message that closed
        // or fed a window; what it emits carries it on (ADR-0034).
        let hop = trace::Hop::begin(trace::of(&msg));
        let carried = hop.context();
        let observing = metrics::observing();
        let start_nanos = metrics::now_nanos();
        // The program decodes the payload itself: its decoder
        // interns field names and event types once per program,
        // not once per message (21.6 → 5.4 µs an event). The
        // time the message's headers give is weighed with the
        // payload's own in the same pass (ADR-0044, point 4).
        let hint = time_hint(
            msg.header(vejas_connector::envelope::TIME),
            msg.header(vejas_connector::envelope::TIME_SOURCE),
        );
        // The engine panicked on this message twice, each time
        // on the state the snapshot and the replay rebuilt: it
        // is not fed a third time. A dead letter, then a
        // snapshot that stands for it, then its ack: a restart
        // starts after it (ADR-0015, Amendment D). It is alone
        // in its batch, and what came before it is settled.
        let panics = guard.panics_on(mark);
        if panics >= PanicGuard::LIMIT && guard.message.trips() {
            wait_at(unit, &msg, seq);
            // the top of the loop stops, or stands by: the
            // message is not acked, and the next start has it
            break;
        }
        if panics >= PanicGuard::LIMIT {
            letter_of_a_panic(unit, begun, msg, mark, panics, &hop, &carried, observing, start_nanos, at, program, guard)?;
            continue;
        }
        if panics > 0 {
            if let Some(ended) = snapshot_before(unit, begun, seq, at, program, guard)? {
                return Ok(Some(ended));
            }
        }
        // Which message the engine takes in, for the supervisor
        // to read if it panics (`PanicGuard`), and what gives
        // it back then.
        guard.message.take(mark, Some(msg.keeper()));
        #[cfg(feature = "test-faults")]
        faults::feed(&msg.data);
        let fed = program.feed_json_with_time(event_type, &msg.data, hint);
        guard.message.put_down();
        if panics > 0 {
            guard.passed(mark);
        }
        losses.report(&handle.spec.name, &program, &js, &subj_root);
        match fed {
            Err(varpulis_engine::Error::Event(e)) => {
                not_an_event(unit, begun, &msg, mark, e, &hop, &carried, observing, start_nanos, at, guard);
            }
            Err(e) => {
                engine_failed(unit, begun, &msg, mark, e, &hop, &carried, observing, start_nanos, t0, guard)?;
                to_ack.push((msg, seq));
            }
            Ok(emits) => {
                // a run passed: no dead letter in a row stands
                guard.message.ran();
                let first = outbox.held();
                let (subjects, parked) = match hold_alerts(outbox, &emits, &subj_root, &stem, &carried) {
                    Ok(subjects) => (subjects, Vec::new()),
                    Err(error) => {
                        park_run(&js, &handle.spec.name, &emits, &subj_root, &stem, &error, &version, &carried)?;
                        (Vec::new(), vec![error])
                    }
                };
                alerted.push(Alerted {
                    emits: first..outbox.held(),
                    msg,
                    seq,
                    subjects,
                    parked,
                    hop,
                    start_nanos,
                    secs: t0.elapsed().as_secs_f64(),
                    observing,
                });
            }
        }
    }
    settle(unit, alerted, to_ack, round_t0, outbox, at)?;
    if let Some(store) = &store {
        if snapshot_due(
            at.acks_since_snapshot > 0 || (at.timers_moved && at.position_known),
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
                Err(e) => eprintln!(
                    "[vejas] {}: snapshot: {e} (the next batch tries again)",
                    handle.spec.name
                ),
            }
        }
    }
    Ok(None)
}

/// The last messages it wrote as dead letters for
/// their panics came in a row, with no run passing
/// since: the fault may be the unit's, and this
/// message is not written too. The unit waits at it,
/// unacked, its reader fetching nothing, until a
/// reload starts it again with a guard of its own, or
/// it stops (ADR-0015, Amendment E).
fn wait_at(unit: &Attempt, msg: &bus::Message, seq: u64) {
    let Attempt { handle, js, subj_root, lease, reader_waits, .. } = *unit;
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    let said = format!(
        "stream seq {seq}: the last {} messages the engine took in failed in a row, twice \
         each, and are dead letters, with no run passing since: the fault may be the \
         unit's, not the messages'. The unit waits at this one, which failed twice too, \
         and writes no dead letter more, until a reload",
        MessageGuard::IN_A_ROW
    );
    eprintln!("[vejas] {}: {said}", handle.spec.name);
    metrics::inc_breaker_trip(&handle.spec.name);
    set_state(&handle, |st| {
        st.status = "waiting".into();
        st.last_error = Some(said.clone());
    });
    // seen as a flow's hold is: the gauge, and the event
    let since = now_secs();
    metrics::set_held(&handle.spec.name, "", true);
    in_a_row_event(&js, &subj_root, &handle.spec.name, "held", &msg, seq, since);
    reader_waits.store(true, Ordering::SeqCst);
    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) && !lease_lost() {
        thread::sleep(Duration::from_millis(100));
    }
    in_a_row_event(&js, &subj_root, &handle.spec.name, "stopped", &msg, seq, since);
    metrics::set_held(&handle.spec.name, "", false);
}

/// The dead letter of a message the engine panicked on [`PanicGuard::LIMIT`]
/// times, then a snapshot that stands for it, then its ack.
#[allow(clippy::too_many_arguments)]
fn letter_of_a_panic(
    unit: &Attempt,
    begun: &Begun,
    msg: bus::Message,
    mark: MessageMark,
    panics: u32,
    hop: &trace::Hop,
    carried: &trace::Context,
    observing: bool,
    start_nanos: u128,
    at: &mut Books,
    program: &varpulis_engine::Program,
    guard: &mut PanicGuard,
) -> Result<(), String> {
    let Attempt { handle, js, stream, version, code_file, store, .. } = *unit;
    let Begun { consumer, stream_created, .. } = begun;
    let stream_created = *stream_created;
    let seq = mark.seq;
    let err = format!("the engine panicked on it {panics} times: {}", guard.text_of(seq));
    // Its run is counted failed once, as its letter is
    // first tried: a letter the queue refuses ends the
    // attempt, and the next one tries it again.
    if guard.message.refusals(seq) == 0 {
        metrics::observe(&handle.spec.name, false, 0, 0.0);
    }
    let stored = match letter_once(&js, &handle.spec.name, &msg.subject, i64::from(panics), &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark)) {
        Ok(stored) => stored,
        Err(de) => {
            guard.message.refused(seq);
            return Err(format!("{err}, and its dead letter failed: {de}"));
        }
    };
    eprintln!("[vejas] {}: stream seq {seq}: {err}: a dead letter", handle.spec.name);
    if stored {
        metrics::inc_dead_letter(&handle.spec.name);
    }
    // forgotten, and counted in the row (`MessageGuard::trips`)
    guard.message.wrote_letter(mark);
    if observing {
        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
        record::end(span.attr("vejas.dlq", true).failed(err.clone()), record::Extras::new().input(&msg.data));
    }
    record_trace(&handle.spec.name, &msg.subject, false, Some(format!("{err} — dead-lettered")),
        vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
    set_state(&handle, |st| st.last_error = Some(err));
    at.acked_max = at.acked_max.max(seq);
    at.position_known = true;
    // its ack, below, is one a snapshot has to stand for
    at.acks_since_snapshot += 1;
    if store.is_some() {
        guard.lettered(mark, false);
    }
    if let (Some(store), true) = (&store, at.retrying.is_empty()) {
        match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, at.acked_max) {
            Ok(()) => {
                at.acks_since_snapshot = 0;
                at.timers_moved = false;
                at.last_snapshot = Instant::now();
                guard.snapshot_at(at.acked_max);
            }
            Err(e) => eprintln!("[vejas] {}: snapshot after a dead letter: {e}", handle.spec.name),
        }
    }
    let _ = msg.ack();
    Ok(())
}

/// The engine panicked on this message once. A unit with
/// state feeds it again only once a snapshot stands for
/// every message before it: a second panic then restarts
/// the unit from that snapshot, and none of them is fed,
/// or alerts, again (ADR-0015, Amendment D). It is alone
/// in its batch, and what came before it is settled.
/// When that snapshot cannot be taken, the unit waits
/// here, its engine as the messages before it left it.
/// On a backoff it tries again what stands in the way:
/// the letters the queue refused, from the bytes it
/// holds, then the snapshot. It fetches, replays and
/// feeds nothing meanwhile. The message is never fed a
/// second time without that snapshot.
fn snapshot_before(
    unit: &Attempt,
    begun: &Begun,
    seq: u64,
    at: &mut Books,
    program: &varpulis_engine::Program,
    guard: &mut PanicGuard,
) -> Result<Option<Ended>, String> {
    let Attempt { handle, js, stream, version, lease, store, reader_waits, .. } = *unit;
    let Begun { consumer, stream_created, .. } = begun;
    let stream_created = *stream_created;
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    if let Some(store) = &store {
        let mut tries: u32 = 0;
        let mut pause = Duration::from_secs(1);
        let waited = Instant::now();
        let before = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last_error.clone();
        loop {
            for (s, h) in std::mem::take(&mut at.held) {
                let id = letter_id(&handle.spec.name, &version, &stream, s);
                match letter_once(&js, &handle.spec.name, &h.subject, h.attempts, &h.err, &h.payload, &version, Some(&h.carried), h.message, &consumer, &h.envelope, &id) {
                    Ok(stored) => {
                        if stored {
                            metrics::inc_dead_letter(&handle.spec.name);
                        }
                        // Written: a snapshot can stand for it, and the
                        // delivery its nak asked for is acked, not fed.
                        at.retrying.remove(&s);
                        guard.lettered(s, false);
                        at.acked_max = at.acked_max.max(s.seq);
                        at.position_known = true;
                        at.acks_since_snapshot += 1;
                    }
                    Err(_) => {
                        at.held.insert(s, h);
                    }
                }
            }
            let blocked = if !at.retrying.is_empty() {
                Some(format!(
                    "the dead letter queue refuses the letter of {} message(s) before it",
                    at.retrying.len()
                ))
            } else if at.acks_since_snapshot > 0 || (at.timers_moved && at.position_known) {
                match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, at.acked_max) {
                    Ok(()) => {
                        at.acks_since_snapshot = 0;
                        at.timers_moved = false;
                        at.last_snapshot = Instant::now();
                        guard.snapshot_at(at.acked_max);
                        None
                    }
                    Err(e) => Some(format!("the snapshot failed: {e}")),
                }
            } else {
                None
            };
            let Some(why) = blocked else { break };
            tries += 1;
            let said = format!(
                "stream seq {seq}: the engine panicked on it once, and it is fed again once a \
                 snapshot stands for the messages before it: {why}; the unit waits at it, and \
                 tries again in {} s",
                pause.as_secs()
            );
            eprintln!("[vejas] {}: {said}", handle.spec.name);
            set_state(&handle, |st| {
                st.status = "waiting".into();
                st.last_error = Some(said.clone());
            });
            reader_waits.store(true, Ordering::SeqCst);
            let until = Instant::now() + pause;
            while Instant::now() < until {
                if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                    // not acked: the next start has it again
                    return Ok(Some(Ended::Stopped));
                }
                // the same once the lease is lost: no snapshot
                // stands here, and the next holder has it again
                // from the last one
                if lease_lost() {
                    return Ok(Some(Ended::LeaseLost));
                }
                thread::sleep(Duration::from_millis(100));
            }
            pause = (pause * 2).min(Duration::from_secs(30));
        }
        if tries > 0 {
            reader_waits.store(false, Ordering::SeqCst);
            eprintln!(
                "[vejas] {}: stream seq {seq}: a snapshot stands for the messages before it, \
                 after {} s and {tries} tries: it is fed again",
                handle.spec.name,
                waited.elapsed().as_secs()
            );
            set_state(&handle, |st| {
                st.status = "running".into();
                st.last_error = before.clone();
            });
        }
    }
    Ok(None)
}

/// Not an event: permanent poison. Dead-letter it
/// (ADR-0015), publish before ack, nak if the DLQ
/// write fails.
#[allow(clippy::too_many_arguments)]
fn not_an_event(
    unit: &Attempt,
    begun: &Begun,
    msg: &bus::Message,
    mark: MessageMark,
    e: String,
    hop: &trace::Hop,
    carried: &trace::Context,
    observing: bool,
    start_nanos: u128,
    at: &mut Books,
    guard: &mut PanicGuard,
) {
    let Attempt { handle, js, stream, version, code_file, store, .. } = *unit;
    let Begun { consumer, .. } = begun;
    let seq = mark.seq;
    let err = format!("bad payload: {e}");
    eprintln!("[vejas] {}: {err}", handle.spec.name);
    let delivered =
        msg.delivery().map(|i| i.delivered).unwrap_or(1);
    metrics::observe(&handle.spec.name, false, 0, 0.0);
    let dead = letter_once(&js, &handle.spec.name, &msg.subject, delivered, &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark));
    match &dead {
        Ok(stored) => {
            if *stored {
                metrics::inc_dead_letter(&handle.spec.name);
            }
            let _ = msg.ack();
            at.retrying.remove(&mark);
            at.held.remove(&mark);
            if store.is_some() {
                guard.lettered(mark, false);
            }
            // acked: a snapshot can stand for it
            at.acked_max = at.acked_max.max(seq);
            at.position_known = true;
            at.acks_since_snapshot += 1;
        }
        Err(_) => {
            let _ = msg.nak();
            at.retrying.insert(mark);
            if store.is_some() {
                at.held.insert(mark, HeldLetter {
                    subject: msg.subject.clone(),
                    payload: msg.data.to_vec(),
                    envelope: msg.envelope(),
                    message: msg.delivery().map(|d| d.message()),
                    attempts: delivered,
                    err: err.clone(),
                    carried: carried.clone(),
                });
            }
        }
    }
    if observing {
        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
        record::end(
            if dead.is_ok() { span.attr("vejas.dlq", true) } else { span }.failed(err),
            record::Extras::new().input(&msg.data),
        );
    }
}

/// The engine took the event in before it failed:
/// delivered again, it would count twice. It is a
/// dead letter at once, and a replay of it is the
/// operator's choice.
#[allow(clippy::too_many_arguments)]
fn engine_failed(
    unit: &Attempt,
    begun: &Begun,
    msg: &bus::Message,
    mark: MessageMark,
    e: varpulis_engine::Error,
    hop: &trace::Hop,
    carried: &trace::Context,
    observing: bool,
    start_nanos: u128,
    t0: Instant,
    guard: &mut PanicGuard,
) -> Result<(), String> {
    let Attempt { handle, js, stream, version, code_file, store, .. } = *unit;
    let Begun { consumer, .. } = begun;
    let err = e.to_string();
    eprintln!("[vejas] {}: {err}", handle.spec.name);
    metrics::observe(&handle.spec.name, false, 0, t0.elapsed().as_secs_f64());
    let delivered = msg.delivery().map(|i| i.delivered).unwrap_or(1);
    // A replay feeds it again, so that the state rebuilt
    // holds it as the state before did; its letter is
    // written once.
    let stored = if guard.was_lettered(mark) {
        false
    } else {
        letter_once(&js, &handle.spec.name, &msg.subject, delivered, &err, &msg.data, &version, Some(&carried), msg.delivery().map(|d| d.message()), &consumer, &msg.envelope(), &letter_id(&handle.spec.name, &version, &stream, mark))
            .map_err(|de| format!("{err}, and its dead letter failed: {de}"))?
    };
    if stored {
        metrics::inc_dead_letter(&handle.spec.name);
    }
    if store.is_some() {
        guard.lettered(mark, true);
    }
    if observing {
        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
        record::end(span.attr("vejas.dlq", true).failed(err.clone()), record::Extras::new().input(&msg.data));
    }
    record_trace(&handle.spec.name, &msg.subject, false, Some(format!("{err} — dead-lettered at once: the engine has taken it in")),
        vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
    set_state(&handle, |st| st.last_error = Some(err));
    Ok(())
}

/// Confirm the alerts of a batch, record its runs, and ack its messages.
fn settle(
    unit: &Attempt,
    alerted: Vec<Alerted>,
    mut to_ack: Vec<(bus::Message, u64)>,
    round_t0: Instant,
    outbox: &mut bus::Batch,
    at: &mut Books,
) -> Result<(), String> {
    let Attempt { handle, nc, js, version, code_file, .. } = *unit;
    let processed_at = Instant::now();
    // Publish before ack, one round-trip per batch (ADR-0002).
    let confirmed = confirm_alerts(outbox, &js, &handle.spec.name, &version, |index| {
        alerted.iter().find(|a| a.emits.contains(&index)).map(|a| a.hop.context())
    });
    let refused = match confirmed {
        Ok(refused) => refused,
        Err(e) => {
            for a in &alerted {
                if a.observing {
                    let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos);
                    record::end(span.failed(e.clone()), record::Extras::new().input(&a.msg.data));
                }
                record_trace(&handle.spec.name, &a.msg.subject, false, Some(e.clone()), vec![],
                    connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
            }
            return Err(e);
        }
    };
    for a in alerted {
        let mut lost = a.parked;
        let held_back = lost.len();
        lost.extend(refused.iter().filter(|(index, _)| a.emits.contains(index)).map(|(_, e)| e.clone()));
        let stored = (a.subjects.len() - (lost.len() - held_back)) as u64;
        metrics::observe(&handle.spec.name, lost.is_empty(), stored, a.secs);
        let said = lost.first().map(|e| format!("{e} — the alert is a dead letter"));
        if a.observing && (a.hop.sampled || said.is_some()) {
            let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos)
                .attr("vejas.emits", stored);
            let extras = record::Extras::new().emits(a.subjects.clone()).input(&a.msg.data);
            match &said {
                None => record::end(span, extras),
                Some(e) => record::end(span.attr("vejas.dlq", true).failed(e.clone()), extras),
            }
        }
        if let Some(e) = &said {
            set_state(&handle, |st| st.last_error = Some(e.clone()));
        }
        record_trace(&handle.spec.name, &a.msg.subject, said.is_none(), said, a.subjects,
            connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
        to_ack.push((a.msg, a.seq));
    }
    let _ = nc.ack_all(to_ack.iter().map(|(m, _)| m));
    for (m, seq) in &to_ack {
        let mark = MessageMark::of(m);
        at.retrying.remove(&mark);
        at.held.remove(&mark);
        at.acked_max = at.acked_max.max(*seq);
        // a sequence acked is a position a snapshot can stand for
        at.position_known = true;
    }
    at.acks_since_snapshot += to_ack.len() as u64;
    metrics::observe_round(
        &handle.spec.name,
        0.0,
        (processed_at - round_t0).as_secs_f64(),
        processed_at.elapsed().as_secs_f64(),
    );
    Ok(())
}
