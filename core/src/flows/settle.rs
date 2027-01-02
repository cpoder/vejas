//! What becomes of a run.

use super::*;

/// Settle the runs of a batch once it has been confirmed, and give back the
/// messages to ack: the runs that succeeded and the dead letters. A run whose
/// emits the stream stored succeeded, and is recorded so. A run with an emit
/// the stream refused for what it is ([`set_aside`]) failed as a run that errs
/// does: its message comes back after ack_wait, and is a dead letter once its
/// deliveries are spent (ADR-0015), or at once when no delivery could change
/// the refusal (a message over the stream's size limit), or when a person
/// released it; one whose letter the queue refuses is kept ([`Waiting`]). Its other emits may be stored
/// already, and are sent again with it (at least once). A batch that is not
/// confirmed acks none of its runs, and each redelivers.
pub(crate) fn settle(
    ran: Vec<Ran>,
    confirmed: &Result<bus::Answered, String>,
    unit: &Unit,
    guard: &mut MessageGuard,
    owed: &mut Waiting,
) -> Vec<bus::Message> {
    let name = &unit.handle.spec.name;
    let mut acked = Vec::with_capacity(ran.len());
    // each run's message is in hand as it is settled, for the supervisor to
    // read if it panics (`MessageGuard`), what answers for it being with the
    // round's (`MessageGuard::done`); none once they are
    for mut run in ran {
        guard.take(run.mark, None);
        let msg = &run.msg;
        let delivered = || msg.delivery().map(|i| i.delivered).unwrap_or(1);
        // Run alone, its last run, and still not confirmed: its letter says
        // so. A letter the bus does not take says nothing of the message.
        let never = confirmed.is_err() && run.alone && run.runs >= MAX_DELIVERIES;
        let failed = match confirmed {
            Err(e) if never => Some((format!("its emits were never confirmed: {e}"), false)),
            Err(e) => Some((format!("flush before ack failed: {e} (redelivers)"), false)),
            // one refused for the state of the bus says the least of the run
            Ok(answered) => answered
                .refused
                .iter()
                .filter(|r| run.emits.contains(&r.index))
                .min_by_key(|r| r.of_the_bus)
                .map(|r| (format!("publish {}: {}", r.subject, r.error), r.lasting)),
        };
        let Some((error, lasting)) = failed else {
            // a run passed: no dead letter in a row stands
            guard.ran();
            let emits = run.subjects.len() as u64;
            metrics::observe(name, true, emits, run.secs);
            // The emits the stream dropped for a copy it holds (ADR-0043):
            // a redelivery of a message whose run was stored, run again.
            // Counted, and in the record, sampled or not.
            let duplicates: Vec<usize> = match confirmed {
                Ok(answered) => answered
                    .duplicates
                    .iter()
                    .filter(|i| run.emits.contains(i))
                    .map(|i| i - run.emits.start)
                    .collect(),
                Err(_) => Vec::new(),
            };
            if !duplicates.is_empty() {
                metrics::inc_emit_duplicates(name, duplicates.len() as u64);
                if let Some(options) = run.options.as_mut() {
                    options.duplicates = duplicates.clone();
                }
            }
            // Its emits are stored: what it remembers is marked now. A mark
            // that fails leaves the run done, its emits out: a later copy of
            // the message is processed again, as it was before marks.
            let remembered = unit.memory.write(&run.marks);
            unit.memory.release(&run.marks);
            if let Err(e) = &remembered {
                eprintln!("[vejas] {name}: remember: {e}");
                health::passing(name, "memory", &format!("remember: {e}"));
            } else if !run.marks.is_empty() {
                health::trouble(name, "memory", None);
            }
            // a mark that was not written is in the record, sampled or not,
            // as a failed run is, and so is an emit dropped for a duplicate
            if run.observing && (run.hop.sampled || remembered.is_err() || !duplicates.is_empty()) {
                let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos);
                let span = own_time(span, run.secs, confirmed.is_ok()).attr("vejas.emits", emits);
                let span = received_attr(span, run.received);
                let span = if duplicates.is_empty() { span } else { span.attr("vejas.emit.duplicates", duplicates.len() as i64) };
                let span = match &run.held {
                    Some(note) => note.on(span),
                    None => span,
                };
                let span = match &remembered {
                    Ok(()) if run.marks.is_empty() => span,
                    Ok(()) => span.attr("vejas.remembered", run.marks.len() as i64),
                    Err(e) => span.attr("vejas.remember.error", e.clone()),
                };
                let extras = record::Extras::new()
                    .emits(run.subjects.clone())
                    .input(&msg.data)
                    .steps(run.steps)
                    .options(run.options)
                    .envelope(run.envelope);
                record::end(span, extras);
            }
            // The preview is derived from the stored event when /events is
            // read; serialising it here cost every message a second walk of
            // its JSON.
            record_trace(name, &msg.subject, true, None, run.subjects, String::new(), Some((&msg.data, &run.event)), Some(&run.hop), msg.delivery());
            acked.push(run.msg);
            continue;
        };
        metrics::observe(name, false, 0, run.secs);
        unit.memory.release(&run.marks);
        let mut said = error.clone();
        let mut dead_lettered = false;
        // An emit the stream refused fails the run, and its runs count; a
        // batch the bus did not confirm only redelivers.
        let delivered = delivered();
        let mut refused = None;
        if confirmed.is_ok() || never {
            eprintln!("[vejas] {name}: {error}");
            if lasting || run.released || run.runs >= MAX_DELIVERIES {
                let carried = run.hop.context();
                match dead_letter(unit, owed, msg, run.mark, run.runs, &error, &carried) {
                    Ok(()) => {
                        dead_lettered = true;
                        said = if lasting {
                            format!("{error} — dead-lettered at once: no delivery could change it")
                        } else {
                            format!("{error} — dead-lettered after {delivered} deliveries")
                        };
                    }
                    Err(de) => {
                        said = unwritten(&error, &de);
                        refused = Some((carried, de));
                    }
                }
            }
        }
        if run.observing {
            let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos);
            let span = own_time(span, run.secs, confirmed.is_ok());
            let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
            let span = received_attr(span, run.received);
            record::end(span.failed(error.clone()), record::Extras::new().input(&msg.data).steps(run.steps));
        }
        record_trace(name, &msg.subject, false, Some(said), vec![], String::new(), Some((&msg.data, &run.event)), Some(&run.hop), msg.delivery());
        if dead_lettered {
            acked.push(run.msg);
            continue;
        }
        // whatever leaves it to the bus: what its letter says, should the
        // stream let go of it first
        run.msg.because(&error);
        let end = if run.held.is_some() { End::LeftAfterHold } else { End::Left };
        unit.runs.ended(&run.msg, run.runs, end);
        if let Some((carried, refusal)) = refused {
            owed.keep(unit, run.msg, run.mark, run.runs, error, carried, refusal);
        }
    }
    guard.round_settled();
    acked
}

/// Settle the runs of a round so far, before its end (ADR-0002): the
/// stream's answers confirm their emits, then each run is settled, and the
/// messages of those settled are acked. A batch the bus does not confirm
/// acks none, and they redeliver. Runs whose emits the bus has no room for
/// now wait for it, once the others are settled ([`wait`]): what the flow has
/// in hand behind them is `behind`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn settle_ran(
    nc: &bus::Bus,
    batch: &mut bus::Batch,
    mut ran: Vec<Ran>,
    settled: &mut Settled,
    unit: &Unit,
    guard: &mut MessageGuard,
    keeping: &mut Keeping,
    owed: &mut Waiting,
    behind: Behind,
) -> After {
    let mut confirmed = batch.confirm_answered();
    if let Err(e) = &confirmed {
        eprintln!("[vejas] {}: flush before ack failed: {e} (batch redelivers)", unit.handle.spec.name);
    }
    #[cfg(feature = "test-faults")]
    faults::confirm(ran.iter().map(|r| &r.msg.data[..]));
    let unstored = set_aside(&mut ran, &mut confirmed);
    // a message that may have a mark runs alone
    let alone = ran.iter().any(|run| run.alone);
    let acked = settle(ran, &confirmed, unit, guard, owed);
    for done in &acked {
        settled.add(done);
    }
    if let Err(e) = nc.ack_all(&acked) {
        eprintln!("[vejas] {}: ack: {e} (redelivers)", unit.handle.spec.name);
    }
    if alone {
        unit.runs.acked(&acked);
    }
    let after = match unstored.is_empty() {
        true => After::Settled,
        false => wait(nc, batch, unstored, settled, unit, guard, owed, behind),
    };
    // settled, or given back, or the bus's to give again: kept no more
    keeping.settled();
    after
}

/// A message a flow panicked on twice, each time in an attempt of its own
/// (ADR-0015, Amendment E): it is not run a third time ([`letter_unrun`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn letter_after_panics(
    unit: &Unit,
    owed: &mut Waiting,
    msg: bus::Message,
    mark: MessageMark,
    panics: u32,
    guard: &mut MessageGuard,
    settled: &mut Settled,
) {
    let err = format!("the flow panicked on it {panics} times: {}", guard.text_of(mark.seq));
    letter_unrun(unit, owed, msg, mark, i64::from(panics), err, true, settled);
    // forgotten, and counted in the row (`MessageGuard::trips`), written or kept
    guard.wrote_letter(mark);
}

/// A message whose runs began and that is still there (`Runs`): it is not run
/// again ([`letter_unrun`]).
pub(crate) fn letter_unended(
    unit: &Unit,
    owed: &mut Waiting,
    msg: bus::Message,
    mark: MessageMark,
    runs: i64,
    settled: &mut Settled,
) {
    let err = format!("at least {runs} runs of it began, and the last did not end: the process stopped, or was stopped, during it, or its instance lost the bus: look for its output before you replay it");
    // its mark stands as it is: no one runs it again
    letter_unrun(unit, owed, msg, mark, runs, err, false, settled);
}

/// The dead letter of a flow's message, written once under the id that names
/// the message ([`letter_id`]): one whose ack was lost is followed by no second
/// one while the queue's duplicate window lasts, as the queue drops that one
/// for the copy it holds. Ok once a letter of the message is stored, and it is
/// counted once. While others wait for the queue, it is not tried: it goes
/// behind them ([`Waiting`]).
pub(crate) fn dead_letter(
    unit: &Unit,
    owed: &Waiting,
    msg: &bus::Message,
    mark: MessageMark,
    attempts: i64,
    error: &str,
    trace: &trace::Context,
) -> Result<(), String> {
    if let Some(refusal) = owed.refusal() {
        return Err(refusal.to_string());
    }
    // of the consumer that gave it, as its mark is (`Runs`)
    let consumer = msg.consumer().unwrap_or(unit.durable);
    write_letter(unit, msg, mark, attempts, error, trace, unit.version, consumer)
}

/// Write a flow's dead letter, and count it if it is stored now.
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_letter(
    unit: &Unit,
    msg: &bus::Message,
    mark: MessageMark,
    attempts: i64,
    error: &str,
    trace: &trace::Context,
    version: &Arc<str>,
    consumer: &str,
) -> Result<(), String> {
    let name = &unit.handle.spec.name;
    let id = letter_id(consumer, version, unit.stream, mark);
    let stored = letter_once(
        unit.js,
        &connectors::Died {
            unit: name,
            subject: &msg.subject,
            attempts,
            error,
            payload: &msg.data,
            version,
            trace: Some(trace),
            message: msg.delivery().map(|d| d.message()),
            consumer,
            stored: msg.delivery().and_then(|d| d.stored),
            received: msg.received(),
            carried: &msg.envelope(),
        },
        &id,
    )?;
    if stored {
        metrics::inc_dead_letter(name);
    }
    Ok(())
}

/// The dead letter of a message that is not run again ([`dead_letter`]), then
/// its ack; one the queue refuses is kept ([`Waiting`]). Its run is counted
/// failed and recorded once, here. `runs_again`: whoever reads a kept one
/// after a stop runs it once more, and its mark says so.
#[allow(clippy::too_many_arguments)]
fn letter_unrun(
    unit: &Unit,
    owed: &mut Waiting,
    msg: bus::Message,
    mark: MessageMark,
    attempts: i64,
    err: String,
    runs_again: bool,
    settled: &mut Settled,
) {
    let name = &unit.handle.spec.name;
    let seq = mark.seq;
    let hop = trace::Hop::of(&msg);
    let start_nanos = metrics::now_nanos();
    let written = dead_letter(unit, owed, &msg, mark, attempts, &err, &hop.context());
    let said = match &written {
        Ok(()) => {
            eprintln!("[vejas] {name}: stream seq {seq}: {err}: a dead letter");
            format!("{err} — dead-lettered")
        }
        Err(de) => unwritten(&err, de),
    };
    metrics::observe(name, false, 0, 0.0);
    if metrics::observing() {
        let span = hop_span(&hop, name, unit.file, &msg, unit.version, unit.overlay_of, start_nanos);
        let span = if written.is_ok() { span.attr("vejas.dlq", true) } else { span };
        record::end(span.failed(err.clone()), record::Extras::new().input(&msg.data));
    }
    record_trace(name, &msg.subject, false, Some(said), vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
    match written {
        Ok(()) => {
            let _ = msg.ack();
            settled.add(&msg);
            unit.runs.acked(std::slice::from_ref(&msg));
        }
        Err(refusal) => {
            if runs_again {
                unit.runs.ended(&msg, attempts, End::Left);
            }
            owed.keep(unit, msg, mark, attempts, err, hop.context(), refusal);
        }
    }
}

/// The letter of a run that died earlier, written now that the queue takes it,
/// in the trace: a hop under that run.
pub(crate) fn late_letter(unit: &str, file: &Arc<str>, msg: &bus::Message, version: &Arc<str>, died_in: &trace::Context, err: &str) {
    if metrics::observing() {
        let hop = trace::Hop::begin(Some(died_in.clone()));
        let span = hop_span(&hop, unit, file, msg, version, None, metrics::now_nanos());
        record::end(span.attr("vejas.dlq", true).failed(err.to_string()), record::Extras::new());
    }
}

/// A hop's time is its own: its span ends `secs` after it started, its run,
/// not when its round was done with. What the round then took to be confirmed
/// is an attribute of a confirmed one.
pub(crate) fn own_time(mut span: metrics::Span, secs: f64, confirmed: bool) -> metrics::Span {
    let settled = span.end_nanos;
    span.end_nanos = settled.min(span.start_nanos + (secs * 1e9) as u128);
    if !confirmed {
        return span;
    }
    let waited = (settled - span.end_nanos) / 1_000_000;
    span.attr("vejas.confirmed_after_ms", waited as u64)
}

/// The run's `vejas.received`, when it called `received()`: what it got.
pub(crate) fn received_attr(span: metrics::Span, received: Option<i64>) -> metrics::Span {
    match received.and_then(|millis| vjs::instant_text(millis).ok()) {
        Some(at) => span.attr("vejas.received", at),
        None => span,
    }
}

/// The span of one hop of a flow or detect unit on the bus (ADR-0034): kind
/// CONSUMER, its parent the span that published the message.
pub(crate) fn hop_span(
    hop: &trace::Hop,
    unit: &str,
    file: &Arc<str>,
    msg: &bus::Message,
    version: &Arc<str>,
    baseline: Option<&Arc<str>>,
    start_nanos: u128,
) -> metrics::Span {
    let mut span = metrics::Span::hop(hop, metrics::Kind::Consumer, unit, start_nanos)
        .messaging("process", &msg.subject)
        .attr("code.file.path", metrics::Attr::Computed(file.clone()));
    if !version.is_empty() {
        span = span.attr("vejas.flow.version", metrics::Attr::Computed(version.clone()));
    }
    if let Some(baseline) = baseline {
        span = span.attr("vejas.flow.baseline", metrics::Attr::Computed(baseline.clone()));
    }
    if let Some(d) = msg.delivery() {
        span = span
            .attr("messaging.message.id", d.stream_seq.to_string())
            .attr("vejas.delivery.attempt", d.delivered);
        if let Some(died) = d.replay_of {
            span = span.attr("vejas.replay_of", died.to_string());
        }
    }
    span
}

/// An `invoke` a hop made, as a span under the hop (or under the invoke that
/// made it).
pub(crate) fn invoke_span(unit: &str, invoked: vjs::InvokeSpan) -> metrics::Span {
    let mut span = metrics::Span::hop(&invoked.hop, metrics::Kind::Internal, unit, invoked.start_nanos)
        .attr("code.function.name", invoked.service.clone())
        .attr("code.file.path", invoked.file);
    span.name = format!("invoke {}", invoked.service);
    span.end_nanos = invoked.end_nanos;
    if let Some(age_ms) = invoked.kept_ms {
        span = span.attr("vejas.kept_ms", metrics::Attr::Int(i64::try_from(age_ms).unwrap_or(i64::MAX)));
    }
    match invoked.error {
        Some(e) => span.failed(e),
        None => span,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hop_ends_with_its_run_and_says_how_long_it_then_waited() {
        let span = || {
            let mut span = metrics::Span::hop(&trace::Hop::begin(None), metrics::Kind::Consumer, "flow:t", 1_000_000_000);
            span.end_nanos = 3_700_000_000;
            span
        };
        let confirmed = own_time(span(), 0.02, true);
        assert_eq!(confirmed.end_nanos, 1_020_000_000);
        let waited = confirmed.attrs.iter().find(|(key, _)| *key == "vejas.confirmed_after_ms").map(|(_, v)| v);
        assert!(matches!(waited, Some(metrics::Attr::Int(2680))));
        let lost = own_time(span(), 0.02, false);
        assert_eq!(lost.end_nanos, 1_020_000_000);
        assert!(lost.attrs.iter().all(|(key, _)| *key != "vejas.confirmed_after_ms"));
    }

    #[test]
    fn the_span_of_an_invoke_says_how_old_a_kept_answer_was() {
        let said = |kept_ms| {
            let invoked = vjs::InvokeSpan {
                hop: trace::Hop::begin(None),
                service: "default:rate".into(),
                file: "services/rate.vjs".into(),
                start_nanos: 1,
                end_nanos: 2,
                error: None,
                kept_ms,
            };
            let span = invoke_span("flow:t", invoked);
            span.attrs.into_iter().find(|(key, _)| *key == "vejas.kept_ms").map(|(_, value)| value)
        };
        assert!(said(None).is_none());
        assert!(matches!(said(Some(3200)), Some(metrics::Attr::Int(3200))));
    }

    #[test]
    fn a_span_says_when_its_message_arrived_of_a_run_that_asked() {
        let said = |received| {
            let span = metrics::Span::hop(&trace::Hop::begin(None), metrics::Kind::Consumer, "flow:t", 1_000_000_000);
            let span = received_attr(span, received);
            span.attrs.into_iter().find(|(key, _)| *key == "vejas.received").map(|(_, value)| value)
        };
        assert!(said(None).is_none());
        assert!(matches!(said(Some(1_798_763_952_123)), Some(metrics::Attr::Str(at)) if at == "2027-01-01T00:39:12.123Z"));
    }
}
