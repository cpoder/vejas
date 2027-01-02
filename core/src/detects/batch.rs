//! A batch: each of its messages is fed to the engine, their alerts are
//! confirmed, and the messages are acked.

use super::*;

/// Feed the messages of a batch, then settle them. An end when the attempt
/// ends at one of them.
#[allow(clippy::too_many_arguments)]
pub(super) fn feed(
    unit: &Attempt,
    begun: &Begun,
    batch: Vec<bus::Message>,
    carry: &mut std::collections::VecDeque<bus::Message>,
    round_t0: Instant,
    outbox: &mut bus::Batch,
    at: &mut Books,
    program: &mut varpulis_engine::Program,
    losses: &mut LossWatch,
    guard: &mut PanicGuard,
) -> Result<Option<Ended>, String> {
    let Attempt { handle, js, stream, subj_root, stem, version, sources, stateful, lease, .. } = *unit;
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    let mut to_ack: Vec<bus::Message> = Vec::new();
    // The runs that alerted, recorded once their alerts are confirmed, and
    // those of silence, before a message.
    let mut alerted: Vec<Alerted> = Vec::new();
    let mut silences: Vec<Unprompted> = Vec::new();
    // What is not fed because the unit ends here, in order.
    let mut unfed: Vec<bus::Message> = Vec::new();
    let mut batch = batch.into_iter();
    while let Some(msg) = batch.next() {
        // On a stop, or once the lease is lost, what was
        // fed is settled below and the rest is not fed:
        // un-acked, it is delivered again to whoever reads
        // the consumer next, and the last snapshot stands
        // for what was fed.
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) || lease_lost() {
            unfed.push(msg);
            break;
        }
        let mark = MessageMark::of(&msg);
        let seq = mark.seq;
        // A copy, of an ack lost or late: the engine of a program
        // with state took the message in, so it is acked and not fed.
        // One whose dead letter waits for the queue is not acked: its
        // letter is all that keeps it.
        if stateful && at.stand.has(mark) {
            if !at.letters.has(mark) {
                to_ack.push(msg);
            }
            continue;
        }
        // A dead letter no snapshot stands for yet, replayed
        // after a restart: acked, and not fed again, however
        // many messages panicked since (ADR-0015, Amendment D).
        if guard.skips(mark) {
            at.pass(mark);
            to_ack.push(msg);
            continue;
        }
        let Some(event_type) = event_type_of(sources, &msg.subject) else {
            // back to the bus, for an instance that reads it
            let _ = msg.nak_after(Duration::from_secs(1));
            return Err(format!(
                "received {} which no `.from()` subject matches: consumer `{}` \
                 was given other subjects",
                msg.subject,
                msg.consumer().unwrap_or(&begun.consumer)
            ));
        };
        let t0 = Instant::now();
        // The hop continues the trace of the message that closed
        // or fed a window; what it emits carries it on (ADR-0034).
        let hop = trace::Hop::of(&msg);
        let carried = hop.context();
        let observing = metrics::observing();
        let start_nanos = metrics::now_nanos();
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
            unfed.push(msg);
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
        // What silence had closed as the message came goes out first, and
        // is named after the message before it.
        let arrived = arrival(mark);
        silences.extend(at.silence_until(arrived, unit, program, outbox)?);
        let fed = give(program, event_type, &msg, arrived);
        guard.message.put_down();
        if panics > 0 {
            guard.passed(mark);
        }
        losses.report(&handle.spec.name, &program, &js, &subj_root);
        // The engine took it in, or it is a dead letter: either way the
        // unit stands past it, once this batch is settled.
        at.take(mark);
        match fed {
            Err(varpulis_engine::Error::Event(e)) => {
                not_an_event(unit, begun, msg, mark, e, &hop, &carried, observing, start_nanos, at, guard);
            }
            Err(e) => {
                engine_failed(unit, begun, msg, mark, e, &hop, &carried, observing, start_nanos, t0, at, guard);
            }
            Ok(emits) => {
                // a run passed: no dead letter in a row stands
                guard.message.ran();
                let first = outbox.held();
                let mut ids = AlertIds::of(&msg, stream, unit.place).filter(|_| !emits.is_empty());
                let (held, parked) = match hold_alerts(outbox, &emits, &subj_root, &stem, &carried, ids.as_mut()) {
                    Ok(mut held) => {
                        let stray = park_stray(&js, &handle.spec.name, &mut held, &version, &carried)?;
                        (held, stray)
                    }
                    Err(error) => {
                        park_run(&js, &handle.spec.name, &emits, &subj_root, &stem, &error, &version, &carried, ids.as_mut())?;
                        (Default::default(), vec![error])
                    }
                };
                alerted.push(Alerted {
                    emits: first..outbox.held(),
                    msg,
                    held,
                    parked,
                    hop,
                    start_nanos,
                    secs: t0.elapsed().as_secs_f64(),
                    observing,
                });
            }
        }
    }
    settle(unit, alerted, silences, to_ack, round_t0, outbox)?;
    for msg in unfed.into_iter().chain(batch).rev() {
        carry.push_front(msg);
    }
    Ok(None)
}

/// The type of what comes on `subject`. The consumers read the `.from()`
/// subjects, so one matches; those that overlap declare one type (`filters`).
pub(super) fn event_type_of<'a>(sources: &'a [(String, String)], subject: &str) -> Option<&'a str> {
    sources.iter().find(|(topic, _)| connectors::subject_matches(topic, subject)).map(|(_, event_type)| event_type.as_str())
}

/// Give the engine a message that came at `arrived`, as it comes and as a
/// rebuild reads it again (`rebuild`).
///
/// The program decodes the payload itself: its decoder interns field names
/// and event types once per program, not once per message (21.6 → 5.4 µs an
/// event). The time the message's headers give is weighed with the payload's
/// own in the same pass (ADR-0044, point 4).
pub(super) fn give(
    program: &mut varpulis_engine::Program,
    event_type: &str,
    msg: &bus::Message,
    arrived: varpulis_engine::DateTime<varpulis_engine::Utc>,
) -> Result<Vec<varpulis_engine::Emit>, varpulis_engine::Error> {
    #[cfg(feature = "test-faults")]
    faults::feed(&msg.data);
    if let Some(what) = not_one_event(&msg.data) {
        return Err(varpulis_engine::Error::Event(what));
    }
    let hint = time_hint(
        msg.header(vejas_connector::envelope::TIME),
        msg.header(vejas_connector::envelope::TIME_SOURCE),
    );
    program.feed_json_at(event_type, &msg.data, hint, arrived)
}

/// Why a payload that is JSON and no object is not an event. The engine says
/// it of a payload that is not JSON.
fn not_one_event(data: &[u8]) -> Option<String> {
    use serde_json::Value;
    // an object, almost always: the engine alone decodes it
    if data.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{') {
        return None;
    }
    let what = match serde_json::from_slice(data).ok()? {
        Value::Array(items) => format!("an array of {}", items.len()),
        Value::String(_) => "a text".into(),
        Value::Number(_) => "a number".into(),
        Value::Bool(_) => "a boolean".into(),
        Value::Null => "null".into(),
        Value::Object(_) => return None,
    };
    Some(format!("{what}: one message is one event"))
}

/// The last messages it wrote as dead letters for
/// their panics came in a row, with no run passing
/// since: the fault may be the unit's, and this
/// message is not written too. The unit waits at it,
/// unacked, its reader fetching nothing, until a
/// reload starts it again with a guard of its own, or
/// it stops (ADR-0015, Amendment E).
fn wait_at(unit: &Attempt, msg: &bus::Message, seq: u64) {
    let Attempt { handle, js, subj_root, lease, reader_waits, version, code_file, .. } = *unit;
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
    });
    health::trouble(&handle.spec.name, "row", Some(&said));
    // seen as a flow's hold is: the gauge, and the event
    let since = now_secs();
    metrics::set_held(&handle.spec.name, "", true);
    in_a_row_event(&js, &subj_root, &handle.spec.name, "held", &msg, seq, since);
    // the message's hop, as a held one has (ADR-0040)
    let hop = trace::Hop::of(msg);
    let preview = connectors::trace_preview(&msg.data);
    record_trace(&handle.spec.name, &msg.subject, false, Some(said.clone()), vec![], preview, None, Some(&hop), msg.delivery());
    if metrics::observing() {
        let span = hop_span(&hop, &handle.spec.name, &code_file, msg, &version, None, metrics::now_nanos());
        record::end(vejas_connector::hold::held_span(span, &said), record::Extras::new().input(&msg.data));
    }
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
    let consumer = msg.consumer().unwrap_or(&begun.consumer).to_string();
    let seq = mark.seq;
    let err = format!("the engine panicked on it {panics} times: {}", guard.text_of(seq));
    // Its run is counted failed once, as its letter is
    // first tried: a letter the queue refuses ends the
    // attempt, and the next one tries it again.
    if guard.message.refusals(seq) == 0 {
        metrics::observe(&handle.spec.name, false, 0, 0.0);
    }
    let stored = match letter_once(&js, &connectors::Died {
        unit: &handle.spec.name,
        subject: &msg.subject,
        attempts: i64::from(panics),
        error: &err,
        payload: &msg.data,
        version: &version,
        trace: Some(&carried),
        message: msg.delivery().map(|d| d.message()),
        consumer: &consumer,
        stored: msg.delivery().and_then(|d| d.stored),
        received: msg.received(),
        carried: &msg.envelope(),
    }, &letter_id(unit.place, &version, &stream, mark)) {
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
    // its ack, below, is one a snapshot has to stand for
    at.pass(mark);
    if store.is_some() {
        guard.lettered(mark, false);
    }
    if at.letters.is_empty() {
        if let Err(e) = at.snapshot(unit, begun, program, guard) {
            eprintln!("[vejas] {}: snapshot after a dead letter: {e}", handle.spec.name);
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
    let Attempt { handle, lease, store, reader_waits, .. } = *unit;
    let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
    if store.is_some() {
        let mut tries: u32 = 0;
        let mut pause = Duration::from_secs(1);
        let waited = Instant::now();
        loop {
            let blocked = match at.letters.write(unit, begun, guard) {
                Err(refusal) => Some(format!(
                    "the dead letter queue refuses the letter of {} message(s) before it: {refusal}",
                    at.letters.len()
                )),
                Ok(()) if at.owed() => {
                    at.snapshot(unit, begun, program, guard).err().map(|e| format!("the snapshot failed: {e}"))
                }
                Ok(()) => None,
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
            set_state(&handle, |st| st.status = "waiting".into());
            health::trouble(&handle.spec.name, "replay", Some(&said));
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
            set_state(&handle, |st| st.status = "running".into());
            health::trouble(&handle.spec.name, "replay", None);
        }
    }
    Ok(None)
}

/// The dead letter of a message the unit does not take in again, then its
/// ack: publish before ack. One the queue refuses is tried again, 1 s later,
/// then 2, 4 and so on up to 30. A unit with state goes on past the message
/// and keeps the letter ([`Letters`]). A stateless one gives the message back
/// for that long: it comes back to it, or to another instance.
fn letter(
    unit: &Attempt,
    begun: &Begun,
    msg: bus::Message,
    mark: MessageMark,
    err: &str,
    carried: &trace::Context,
    taken_in: bool,
    at: &mut Books,
    guard: &mut PanicGuard,
) -> bool {
    let Attempt { handle, js, stream, version, stateful, store, .. } = *unit;
    let name = &handle.spec.name;
    let delivered = msg.delivery().map_or(1, |d| d.delivered);
    // Others wait for the queue: it takes them in the stream's order.
    if !at.letters.is_empty() {
        at.letters.owe(mark, msg, err.to_string(), carried.clone(), taken_in);
        return false;
    }
    let written = letter_once(js, &connectors::Died {
        unit: name,
        subject: &msg.subject,
        attempts: delivered,
        error: err,
        payload: &msg.data,
        version,
        trace: Some(carried),
        message: msg.delivery().map(|d| d.message()),
        consumer: msg.consumer().unwrap_or(&begun.consumer),
        stored: msg.delivery().and_then(|d| d.stored),
        received: msg.received(),
        carried: &msg.envelope(),
    }, &letter_id(unit.place, version, stream, mark));
    match written {
        Ok(stored) => {
            if stored {
                metrics::inc_dead_letter(name);
            }
            if store.is_some() {
                guard.lettered(mark, taken_in);
            }
            let _ = msg.ack();
            health::trouble(name, "letters", None);
            true
        }
        Err(refusal) if stateful => {
            at.letters.owe(mark, msg, err.to_string(), carried.clone(), taken_in);
            at.letters.say(unit, &refusal);
            false
        }
        Err(refusal) => {
            let pause = refusal_pause(u32::try_from(delivered).unwrap_or(u32::MAX));
            let said = format!("{err}, and its dead letter failed: {refusal}; it is tried again in {} s", pause.as_secs());
            eprintln!("[vejas] {name}: stream seq {}: {said}", mark.seq);
            // given back: another instance, or a run that goes well, may
            // end it without a word here
            health::passing(name, "letters", &said);
            let _ = msg.nak_after(pause);
            false
        }
    }
}

/// Not an event: permanent poison, a dead letter (ADR-0015). Read again before
/// a snapshot stands for it, it has its letter already, and is only acked: its
/// time told the engine how long the others were silent, as the first one did.
#[allow(clippy::too_many_arguments)]
fn not_an_event(
    unit: &Attempt,
    begun: &Begun,
    msg: bus::Message,
    mark: MessageMark,
    e: String,
    hop: &trace::Hop,
    carried: &trace::Context,
    observing: bool,
    start_nanos: u128,
    at: &mut Books,
    guard: &mut PanicGuard,
) {
    let Attempt { handle, version, code_file, .. } = *unit;
    if guard.was_lettered(mark) {
        let _ = msg.ack();
        return;
    }
    let err = format!("bad payload: {e}");
    eprintln!("[vejas] {}: {err}", handle.spec.name);
    metrics::observe(&handle.spec.name, false, 0, 0.0);
    let span = observing.then(|| {
        (hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos), record::Extras::new().input(&msg.data))
    });
    let (subject, preview, delivery) = (msg.subject.clone(), connectors::trace_preview(&msg.data), msg.delivery());
    let dead = letter(unit, begun, msg, mark, &err, carried, true, at, guard);
    let said = if dead { format!("{err} — dead-lettered") } else { err.clone() };
    record_trace(&handle.spec.name, &subject, false, Some(said), vec![], preview, None, Some(hop), delivery);
    if let Some((span, extras)) = span {
        record::end(if dead { span.attr("vejas.dlq", true) } else { span }.failed(err), extras);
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
    msg: bus::Message,
    mark: MessageMark,
    e: varpulis_engine::Error,
    hop: &trace::Hop,
    carried: &trace::Context,
    observing: bool,
    start_nanos: u128,
    t0: Instant,
    at: &mut Books,
    guard: &mut PanicGuard,
) {
    let Attempt { handle, version, code_file, .. } = *unit;
    let err = e.to_string();
    eprintln!("[vejas] {}: {err}", handle.spec.name);
    metrics::observe(&handle.spec.name, false, 0, t0.elapsed().as_secs_f64());
    if observing {
        let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &version, None, start_nanos);
        record::end(span.attr("vejas.dlq", true).failed(err.clone()), record::Extras::new().input(&msg.data));
    }
    record_trace(&handle.spec.name, &msg.subject, false, Some(format!("{err} — dead-lettered at once: the engine has taken it in")),
        vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
    // A replay feeds it again, so that the state rebuilt
    // holds it as the state before did; its letter is
    // written once.
    if guard.was_lettered(mark) {
        let _ = msg.ack();
        return;
    }
    letter(unit, begun, msg, mark, &err, carried, true, at, guard);
}

/// Confirm the alerts of a batch, those of its messages and those of the
/// silences before them, record its runs, and ack its messages.
fn settle(
    unit: &Attempt,
    alerted: Vec<Alerted>,
    silences: Vec<Unprompted>,
    mut to_ack: Vec<bus::Message>,
    round_t0: Instant,
    outbox: &mut bus::Batch,
) -> Result<(), String> {
    let Attempt { handle, nc, js, version, code_file, .. } = *unit;
    let processed_at = Instant::now();
    // Publish before ack, one round-trip per batch (ADR-0002).
    let name = &handle.spec.name;
    let about = |index: usize| {
        if let Some(a) = alerted.iter().find(|a| a.emits.contains(&index)) {
            let message = Some((a.msg.subject.clone(), a.msg.delivery().map(|d| d.stream_seq)));
            return Some(About { trace: a.hop.context(), id: a.held.id(index - a.emits.start), message });
        }
        let silence = silences.iter().find(|s| s.emits.contains(&index))?;
        Some(About { trace: silence.hop.context(), id: silence.held.id(index - silence.emits.start), message: None })
    };
    // their messages stay in hand while alerts wait for the bus
    let in_hand: Vec<&bus::Message> = alerted.iter().map(|a| &a.msg).chain(&to_ack).collect();
    let confirmed = confirm_alerts(outbox, &js, name, &version, about, Some(&Waiter { unit, messages: &in_hand }));
    for silence in silences {
        silence.settled(unit, confirmed.as_ref());
    }
    let confirmed = match confirmed {
        Ok(confirmed) => confirmed,
        Err(e) => {
            for a in &alerted {
                metrics::observe(&handle.spec.name, false, 0, a.secs);
                if a.observing {
                    let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos);
                    let span = own_time(span, a.secs, false);
                    record::end(span.failed(e.clone()), record::Extras::new().input(&a.msg.data));
                }
                record_trace(&handle.spec.name, &a.msg.subject, false, Some(e.clone()), vec![],
                    connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
            }
            return Err(e);
        }
    };
    for mut a in alerted {
        let mut lost = a.parked;
        let held_back = lost.len();
        lost.extend(confirmed.parked.iter().filter(|(index, _)| a.emits.contains(index)).map(|(_, e)| e.clone()));
        let stored = (a.held.subjects.len() - (lost.len() - held_back)) as u64;
        metrics::observe(&handle.spec.name, lost.is_empty(), stored, a.secs);
        let said = lost.first().map(|e| format!("{e} — the alert is a dead letter"));
        // Those the stream held already: an earlier run of the message
        // raised them. In the record, sampled or not, as a flow's are.
        let copies = confirmed.copies(&a.emits);
        if a.observing && (a.hop.sampled || said.is_some() || !copies.is_empty()) {
            let span = hop_span(&a.hop, &handle.spec.name, &code_file, &a.msg, &version, None, a.start_nanos);
            let span = own_time(span, a.secs, true).attr("vejas.emits", stored);
            let span = if copies.is_empty() { span } else { span.attr("vejas.emit.duplicates", copies.len() as i64) };
            let options = a.held.options(&handle.spec.name, copies);
            let extras = record::Extras::new().emits(a.held.subjects.clone()).input(&a.msg.data).options(options);
            match &said {
                None => record::end(span, extras),
                Some(e) => record::end(span.attr("vejas.dlq", true).failed(e.clone()), extras),
            }
        }
        record_trace(&handle.spec.name, &a.msg.subject, said.is_none(), said, a.held.subjects,
            connectors::trace_preview(&a.msg.data), None, Some(&a.hop), a.msg.delivery());
        to_ack.push(a.msg);
    }
    let _ = nc.ack_all(&to_ack);
    metrics::observe_round(
        &handle.spec.name,
        0.0,
        (processed_at - round_t0).as_secs_f64(),
        processed_at.elapsed().as_secs_f64(),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn one_message_is_one_event() {
        let said = |data: &str| super::not_one_event(data.as_bytes());
        for (data, what) in [(r#"[{}, {}, {}]"#, "an array of 3"), ("\"failure\"", "a text"), (" 42", "a number"), ("true", "a boolean"), ("null", "null")] {
            assert_eq!(said(data), Some(format!("{what}: one message is one event")), "{data}");
        }
        // an object, and what is not JSON, are the engine's to read
        for data in [r#"{"a": 1}"#, "\n {}", "{", "plain words", ""] {
            assert_eq!(said(data), None, "{data}");
        }
    }
}
