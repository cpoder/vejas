//! What becomes of a run.

use super::*;

/// Settle the runs of a batch once it has been confirmed, and give back the
/// messages to ack: the runs that succeeded and the dead letters. A run whose
/// emits the stream stored succeeded, and is recorded so. A run with an emit
/// the stream refused failed as a run that errs does: its message comes back
/// after ack_wait, and is a dead letter once its deliveries are spent
/// (ADR-0015), or at once when no delivery could change the refusal (a
/// message over the stream's size limit). Its other emits may be stored
/// already, and are sent again with it (at least once). A batch that is not
/// confirmed acks none of its runs, and each redelivers.
pub(crate) fn settle(ran: Vec<Ran>, confirmed: &Result<bus::Answered, String>, unit: &Unit, guard: &mut MessageGuard) -> Vec<bus::Message> {
    let name = &unit.handle.spec.name;
    let mut acked = Vec::with_capacity(ran.len());
    // whether the bucket of the runs takes a word: once it does not, the rest
    // of a round does not wait for it
    let mut marks = true;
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
            Ok(answered) => answered
                .refused
                .iter()
                .find(|r| run.emits.contains(&r.index))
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
                set_state(unit.handle, |st| st.last_error = Some(format!("remember: {e}")));
            }
            // a mark that was not written is in the record, sampled or not,
            // as a failed run is, and so is an emit dropped for a duplicate
            if run.observing && (run.hop.sampled || remembered.is_err() || !duplicates.is_empty()) {
                let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos)
                    .attr("vejas.emits", emits);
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
            record_trace(name, &msg.subject, true, None, run.subjects, String::new(), Some(run.event), Some(&run.hop), msg.delivery());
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
        let mut again = false;
        if confirmed.is_ok() || never {
            eprintln!("[vejas] {name}: {error}");
            set_state(unit.handle, |st| st.last_error = Some(error.clone()));
            if lasting || run.runs >= MAX_DELIVERIES {
                let carried = run.hop.context();
                let message = msg.delivery().map(|d| d.message());
                let stored = msg.delivery().and_then(|d| d.stored);
                match connectors::to_dlq(unit.js, &connectors::Died {
                    unit: name,
                    subject: &msg.subject,
                    attempts: run.runs,
                    error: &error,
                    payload: &msg.data,
                    version: unit.version,
                    trace: Some(&carried),
                    message,
                    consumer: unit.durable,
                    stored,
                    carried: &msg.envelope(),
                }) {
                    Ok(()) => {
                        dead_lettered = true;
                        metrics::inc_dead_letter(name);
                        said = if lasting {
                            format!("{error} — dead-lettered at once: no delivery could change it")
                        } else {
                            format!("{error} — dead-lettered after {delivered} deliveries")
                        };
                    }
                    Err(de) => {
                        said = format!("{error} — DLQ publish failed: {de}");
                        again = !never;
                    }
                }
            }
        }
        if run.observing {
            let span = hop_span(&run.hop, name, unit.file, msg, unit.version, unit.overlay_of, run.start_nanos);
            let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
            record::end(span.failed(error), record::Extras::new().input(&msg.data).steps(run.steps));
        }
        record_trace(name, &msg.subject, false, Some(said), vec![], String::new(), Some(run.event), Some(&run.hop), msg.delivery());
        if dead_lettered {
            acked.push(run.msg);
            continue;
        }
        let end = if run.held.is_some() { End::LeftAfterHold } else { End::Left };
        marks = marks && unit.runs.ended(&run.msg, run.runs, end);
        if again {
            let _ = run.msg.nak();
        }
    }
    guard.round_settled();
    acked
}

/// Settle the runs of a round so far, before its end (ADR-0002): the
/// stream's answers confirm their emits, then each run is settled, and the
/// messages of those settled are acked. A batch the bus does not confirm
/// acks none, and they redeliver.
pub(crate) fn settle_ran(
    nc: &bus::Bus,
    batch: &mut bus::Batch,
    ran: Vec<Ran>,
    settled: &mut Settled,
    unit: &Unit,
    guard: &mut MessageGuard,
    keeping: &mut Keeping,
) {
    let confirmed = batch.confirm_answered();
    if let Err(e) = &confirmed {
        eprintln!("[vejas] {}: flush before ack failed: {e} (batch redelivers)", unit.handle.spec.name);
    }
    #[cfg(feature = "test-faults")]
    faults::confirm(ran.iter().map(|r| &r.msg.data[..]));
    // a message that may have a mark runs alone
    let alone = ran.iter().any(|run| run.alone);
    let acked = settle(ran, &confirmed, unit, guard);
    for done in &acked {
        settled.add(done);
    }
    if let Err(e) = nc.ack_all(&acked) {
        eprintln!("[vejas] {}: ack: {e} (redelivers)", unit.handle.spec.name);
    }
    if alone {
        unit.runs.acked(&acked);
    }
    keeping.settled();
}

/// A message a flow panicked on twice, each time in an attempt of its own
/// (ADR-0015, Amendment E): it is not run a third time ([`letter_unrun`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn letter_after_panics(
    unit: &Unit,
    stream: &str,
    msg: &bus::Message,
    mark: MessageMark,
    panics: u32,
    guard: &mut MessageGuard,
    settled: &mut Settled,
) {
    let err = format!("the flow panicked on it {panics} times: {}", guard.text_of(mark.seq));
    let refused = guard.refusals(mark.seq);
    if letter_unrun(unit, stream, msg, mark, i64::from(panics), err, refused, settled) {
        // forgotten, and counted in the row (`MessageGuard::trips`)
        guard.wrote_letter(mark);
    } else {
        guard.refused(mark.seq);
    }
}

/// A message whose runs began and that is still there (`Runs`): it is not run
/// again ([`letter_unrun`]).
pub(crate) fn letter_unended(
    unit: &Unit,
    stream: &str,
    msg: &bus::Message,
    mark: MessageMark,
    runs: i64,
    settled: &mut Settled,
) {
    let err = format!("at least {runs} runs of it began, and the last did not end: the process stopped, or was stopped, during it");
    let refused = unit.runs.refusals(mark.seq);
    if !letter_unrun(unit, stream, msg, mark, runs, err, refused, settled) {
        unit.runs.refused(mark.seq);
    }
}

/// The dead letter of a message that is not run again, with a fixed id
/// (`letter_once`), then its ack: true once the letter is stored. A letter the
/// queue drops for a copy it holds is this message's own, as its id names the
/// message by its sequence and the time the stream stored it, and the message
/// is acked too. A letter the queue refuses leaves the message unacked: it
/// comes back a second later, then twice as late each time, up to 30 s, and
/// its letter is tried again. Its run is counted failed once, at the first
/// refusal or at the letter, and recorded at its first refusal and at its
/// letter. `refused_before`: the refusals so far.
#[allow(clippy::too_many_arguments)]
fn letter_unrun(
    unit: &Unit,
    stream: &str,
    msg: &bus::Message,
    mark: MessageMark,
    attempts: i64,
    err: String,
    refused_before: u32,
    settled: &mut Settled,
) -> bool {
    let name = &unit.handle.spec.name;
    let seq = mark.seq;
    let hop = trace::Hop::begin(trace::of(msg));
    let start_nanos = metrics::now_nanos();
    let id = letter_id(name, unit.version, stream, mark);
    let written = letter_once(
        unit.js,
        &connectors::Died {
            unit: name,
            subject: &msg.subject,
            attempts,
            error: &err,
            payload: &msg.data,
            version: unit.version,
            trace: Some(&hop.context()),
            message: msg.delivery().map(|d| d.message()),
            consumer: unit.durable,
            stored: msg.delivery().and_then(|d| d.stored),
            carried: &msg.envelope(),
        },
        &id,
    );
    let (said, recorded) = match &written {
        Ok(stored) => {
            if *stored {
                metrics::inc_dead_letter(name);
            }
            if refused_before == 0 {
                metrics::observe(name, false, 0, 0.0);
            }
            eprintln!("[vejas] {name}: stream seq {seq}: {err}: a dead letter");
            set_state(unit.handle, |st| st.last_error = Some(err.clone()));
            let _ = msg.ack();
            settled.add(msg);
            unit.runs.acked(std::slice::from_ref(msg));
            (format!("{err} — dead-lettered"), true)
        }
        Err(de) => {
            let tries = refused_before.saturating_add(1);
            let pause = Duration::from_secs(1u64 << (tries - 1).min(5)).min(Duration::from_secs(30));
            let said = format!("{err}, and its dead letter failed: {de}; it is tried again in {} s", pause.as_secs());
            eprintln!("[vejas] {name}: stream seq {seq}: {said}");
            set_state(unit.handle, |st| st.last_error = Some(said.clone()));
            let _ = msg.nak_after(pause);
            if tries == 1 {
                metrics::observe(name, false, 0, 0.0);
            }
            (said, tries == 1)
        }
    };
    if !recorded {
        return written.is_ok();
    }
    if metrics::observing() {
        let span = hop_span(&hop, name, unit.file, msg, unit.version, unit.overlay_of, start_nanos);
        let span = if written.is_ok() { span.attr("vejas.dlq", true) } else { span };
        record::end(span.failed(err), record::Extras::new().input(&msg.data));
    }
    record_trace(name, &msg.subject, false, Some(said), vec![], connectors::trace_preview(&msg.data), None, Some(&hop), msg.delivery());
    written.is_ok()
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
    match invoked.error {
        Some(e) => span.failed(e),
        None => span,
    }
}
