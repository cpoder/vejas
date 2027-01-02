//! A flow's loop.

use super::*;

pub(crate) mod hold;
mod room;
#[cfg(test)]
pub(crate) mod room_tests;
mod runs;
mod settle;
mod waiting;
pub(crate) use hold::*;
pub(crate) use room::*;
pub(crate) use runs::*;
pub(crate) use settle::*;
pub(crate) use waiting::*;
use vejas_connector::hold::{self as holds, Ended, Holder, HoldNote, Place};
use vejas_connector::{left, Host as _};
pub(crate) use vejas_connector::pull::Settled;

/// Native VejasScript flow: NATS pull consumer + in-process interpreter.
pub(crate) fn supervise_vjs(handle: Arc<Handle>, root: PathBuf) {
    let url = vejas_connector::bus_url!();
    let stream = vejas_connector::names::here().stream.clone();
    let subj_root = vejas_connector::names::here().root.clone();
    let mut delay = Duration::from_secs(1);
    // Which message the flow has in hand, and the one it panicked on: kept
    // across its attempts, which a panic ends (ADR-0015, Amendment E).
    let mut guard = MessageGuard::default();
    // The dead letters the queue refused, their messages in hand.
    let mut owed = Waiting::default();
    'outer: loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        health::run_starts(&handle.spec.name);
        let began = Instant::now();
        // A panic put on a message, and what gives that message back.
        let mut on_message = false;
        // The version could not be read.
        let mut unread = false;
        // It took its text and its source: what ends it then is no refusal to start.
        let mut started = false;
        let mut give_back: Vec<bus::Keeper> = Vec::new();
        let attempt = caught(|| -> Result<(), String> {
            let baseline = handle.text()?;
            // Cluster-wide overlay (ADR-0021): a promoted version overrides the
            // file iff it forked from exactly this baseline; a stale overlay
            // (baseline advanced) waits, and the file runs — git wins. The git baseline's hash when a promoted
            // version overrides it: the spans carry both (ADR-0034), the version
            // being the provenance key.
            let mut overlay_of: Option<Arc<str>> = None;
            let src = {
                let vconn = bus::connect(&url).ok().map(|bus| bus.jetstream());
                let vstore = vconn.as_ref().ok_or_else(|| "NATS unreachable".to_string()).and_then(versions::open_store);
                let rel = unit_rel(&root, &handle.spec.path).unwrap_or_default();
                // again when the watch of the versions told of another one
                // during the read
                let found = loop {
                    handle.reads_version();
                    let read = vstore.as_ref().map_err(String::clone);
                    let read = read.and_then(|store| versions::resolve_source_at(store, &rel, &baseline));
                    // in a cluster no answer is not "no version": the attempt
                    // fails, and tries again a second later
                    let found = versions::read_or(read, || (baseline.to_string(), versions::Outcome::Baseline, None))
                        .inspect_err(|_| unread = true)?;
                    if handle.has_read_version(found.2) {
                        break found;
                    }
                };
                let (s, outcome, _) = found;
                match outcome {
                    versions::Outcome::Overlay => {
                        overlay_of = Some(versions::hash_content(&baseline).into());
                        eprintln!("[vejas] {} on a promoted version (overlay)", handle.spec.name)
                    }
                    // no reader and no start evicts it: the version watch does,
                    // once it has waited (`versions::Waiting`)
                    versions::Outcome::Stale { .. } => eprintln!(
                        "[vejas] {}: its version waits, made from another file than the one \
                         deployed; the file runs",
                        handle.spec.name
                    ),
                    versions::Outcome::Baseline => {}
                }
                s
            };
            let prog = vjs::parse(&src)?;
            let configured = prog.configured.iter().map(|c| (c.name.clone(), c.value.clone())).collect();
            set_state(&handle, |st| st.configured = configured);
            let kept = vjs::Engine::shadow(root.clone(), handle.spec.pkg.clone()).kept_constants(&prog);
            for warning in prog.warnings.iter().chain(&kept).chain(&credential_warnings(&prog)) {
                eprintln!("[vejas] {}: {warning}", handle.spec.name);
            }
            // Another file keeps this flow's route: it does not run, and a
            // reload starts it again once that has changed (`reload_now`).
            if prog.api.is_some() {
                let refusals = route_refusals(&root).inspect_err(|_| unread = true)?;
                if let Some(why) = refusals.get(&handle.spec.path) {
                    eprintln!("[vejas] {}: {why}", handle.spec.name);
                    set_state(&handle, |st| {
                        st.status = "failed".into();
                        st.last_error.say(Some(why.clone()));
                    });
                    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(200));
                    }
                    return Ok(());
                }
            }
            // A flow that reads `unreadable` runs the messages that are not JSON
            // too; for the others they are dead letters (ADR-0039).
            let takes_unreadable = prog.reads_var("unreadable");
            // A flow that reads `envelope` is given its message's key, headers,
            // time and id (ADR-0042, point 3); the others pay nothing for it.
            let takes_envelope = prog.reads_var("envelope");
            // A flow whose emits set what a sink of this runtime has no place
            // for does not start (ADR-0043, point 3).
            refuse_what_no_sink_carries(&prog, &root, &handle.spec.pkg)?;
            // the version (content hash of the effective source) this flow runs —
            // tags any message it dead-letters (ADR-0021).
            let flow_version: Arc<str> = versions::hash_content(&src).into();
            // a message the flow panicked on in another version is forgotten
            guard.begin(&flow_version);
            let Some(source) = prog.source.clone() else {
                // An api-only / tool-only flow has no bus source: it is served
                // synchronously by the HTTP/API and MCP routers, not consumed
                // here. Park the supervisor (no consumer) instead of crash-
                // looping on the missing `source` — only a flow that is neither
                // is genuinely malformed.
                if prog.api.is_some() || prog.tool.is_some() {
                    let how = if prog.api.is_some() { "api" } else { "tool" };
                    started = true;
                    set_state(&handle, |st| {
                        st.status = format!("serving ({how})");
                        st.started_at = Some(now_secs());
                        st.last_error.say(None);
                    });
                    while RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(200));
                    }
                    return Ok(());
                }
                return Err("no `source` declaration".into());
            };
            let nc = bus::connect(&url)?;
            // before the first message: see `Bus::read_streams`
            nc.read_streams();
            let js = nc.jetstream();
            let _ = js.add_stream(&bus::StreamConfig::bus(&stream, &subj_root));
            let mut engine = vjs::Engine::live(root.clone(), handle.spec.pkg.clone());
            engine.allow(budget::run_time());
            // A flow that calls a service that holds its source takes one
            // message at a time across instances: while one instance holds a
            // message, the others wait (ADR-0040, point 3). Any other flow
            // gives the server's default back to a durable that had it.
            let mut one_at_a_time = engine.holds_its_source(&prog);
            // the durable that reads its source, made if none does, then bound
            let wanted = std::slice::from_ref(&source);
            let durable = vejas_connector::durable::shared(
                &js,
                &stream,
                &handle.spec.name,
                &reads(&handle.spec),
                wanted,
                connectors::ack_wait(),
                one_at_a_time.then_some(1),
                &|| Ok(None),
                &vejas_connector::durable::Load::of(handle.loaded, &baseline),
            )?
            .remove(0);
            // what it takes and does not ack is kept until it comes again
            let kept = left::of(&vejas_connector::bus_url!(), &stream, &handle.spec.name, &flow_version, left::Kind::Flow);
            kept.reads(&[(source.clone(), durable.clone())]);
            let sub = js.pull_durable(&stream, &durable, Some(&source))?.kept_for(&kept).alone();
            // A clean stop of the process waits for this attempt to end.
            let _owing = Owing::new(&handle.spec.name);
            // Where the consumer acked everything, as the attempt starts: the
            // messages the guard keeps up to there never come back, and it
            // forgets them (ADR-0015, Amendment E).
            if let Ok(floor) = js.ack_floor(&stream, &durable) {
                guard.acked_to(floor);
            }
            started = true;
            set_state(&handle, |st| {
                st.status = "running".into();
                st.started_at = Some(now_secs());
                st.last_error.say(None);
                st.reads = vec![source.clone()];
            });
            eprintln!(
                "[vejas] {} (vjs, native) consuming {source}",
                handle.spec.name
            );
            // What `seen` reads and `remember` marks (ADR-0039, point 4).
            let memory = memory::Bucket::of(&js, &handle.spec.name);
            engine.remember_in(Some(memory.clone()));
            // The flow's file as the record names it: a trace joins each
            // statement it ran with this file's code (ADR-0034, point 8).
            let code_file: Arc<str> = relative_to(&root, &handle.spec.path).into();
            // How often a message that comes back ran.
            let counted = Runs::of(&js);
            // What settling a run needs of this flow.
            let unit = Unit {
                handle: &handle,
                file: &code_file,
                version: &flow_version,
                overlay_of: overlay_of.as_ref(),
                js: &js,
                stream: &stream,
                durable: &durable,
                memory: &memory,
                runs: &counted,
            };
            // A flow that only computes keeps one pull request in flight ahead
            // of the round being processed. Without it every round began with ~2 ms of waiting for
            // its first message — request, round-trip, server delivery — while
            // this thread sat idle at ~50 % CPU; a Go client on the same
            // server pulls 72 k msgs/s with the same batch precisely because it
            // keeps the next request outstanding. The request for round N+1
            // leaves before round N is processed; its messages queue in the
            // subscription and are there when N is done. If the stream idles,
            // the outstanding request expires server-side like any other
            // (`PULL_EXPIRES_MS`) and its round comes back empty.
            //
            // A stop, of the flow or of the runtime, wherever it is seen: what
            // ran in the round is settled, and every other message the flow
            // took, the one in hand, the rest of its round and the round asked
            // for ahead, is given back to the bus at once, first to last. No
            // round is asked for after it.
            //
            // A flow that calls a system takes its messages one by one, and asks
            // for the next one once it is done with this one (ADR-0032). Rounds
            // of 64, and the next asked for ahead, would hold up to 128 messages
            // in the client while each one's calls run, and ack a round only at
            // its end: past `ack_wait`, the server delivers them again, here or
            // to another instance. A service edited live to call a system turns
            // this on from the round after its first call.
            //
            // A message whose run outlived `ack_wait` can still come back here,
            // when the server takes the next pull before the late ack: it takes
            // acks and pull requests on queues of their own. The loop knows the
            // messages it settled, and acks such a copy without running it.
            let mut one_by_one = engine.reaches_system(&prog);
            let mut settled = Settled::default();
            let mut batch = nc.batch_stored(&subj_root);
            // what holds a message while a system is down (ADR-0040)
            let (shown, alive) = (UnitHost::of(&handle, "running"), || RUNNING.load(Ordering::SeqCst) && !handle.stop.load(Ordering::SeqCst));
            let says = format!("[vejas] {}:", handle.spec.name);
            let holder = Holder {
                name: &handle.spec.name,
                says: &says,
                host: &shown,
                acts: &handle.acts,
                alive: &alive,
                place: Some(Place { js: &js, stream: &stream, durable: &durable, subj_root: &subj_root }),
            };
            if !alive() {
                return Ok(());
            }
            // What the flow keeps in progress (`Keeping`).
            let mut keeping = Keeping::default();
            // whether the runs had no room for its last message
            let mut no_room = false;
            // letters may wait from the attempt before
            owed.wait_for_room(&unit, &mut settled, &alive);
            let mut round = sub.round_of(if one_by_one { 1 } else { owed.room() })?;
            'rounds: loop {
                if !alive() {
                    // no message of this round is read yet
                    owed.give_back();
                    give_back_at_a_stop(None, &mut round, None);
                    break;
                }
                owed.write_due(&unit, &mut settled);
                if let Some(why) = sub.refusal_news() {
                    shown.trouble(&handle.spec.name, "pulls", why.as_deref());
                }
                engine.refresh(SERVICES_FRESH); // pick up live service edits
                let round_t0 = Instant::now();
                // While letters wait, nothing is asked for ahead: the flow
                // asks for no more than it has room to keep.
                let mut next = if one_by_one || !owed.is_empty() { None } else { Some(sub.ahead()?) };
                // Messages are processed as they arrive, not once the whole batch
                // has landed, so reading and working overlap instead of taking
                // turns.
                let fetch = &mut round;
                let mut fetched = 0usize;
                let mut first_at: Option<Instant> = None;
                // Emits are held and confirmed once a batch, before their source
                // messages are acked: the stream's answer to each one it stores,
                // all awaited together (ADR-0002). A run that succeeded is settled
                // then: acked and recorded, or failed if the stream refused one
                // of its emits.
                let mut ran: Vec<Ran> = Vec::new();
                loop {
                    // nothing in hand while the next message comes
                    guard.put_down();
                    let Some(msg) = fetch.next() else {
                        break;
                    };
                    fetched += 1;
                    first_at.get_or_insert_with(Instant::now);
                    // Which message the flow has in hand, for its supervisor to
                    // read if it panics (`MessageGuard`), and what gives it
                    // back then: from here until its run is settled.
                    let mark = MessageMark::of(&msg);
                    let seq = mark.seq;
                    guard.take(mark, Some(msg.keeper()));
                    // the replay of another unit's dead letter (ADR-0015 Amendment C)
                    if msg.replay_elsewhere(&handle.spec.name) {
                        let _ = msg.ack();
                        continue;
                    }
                    // Not the flow's: its durable was given another subject.
                    // Back to the bus, for an instance that reads it, and the
                    // flow starts again with a durable that reads its own.
                    if !connectors::subject_matches(&source, &msg.subject) {
                        let _ = msg.nak_after(Duration::from_secs(1));
                        guard.put_down();
                        if let After::Stopped = settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: None, round: &mut *fetch, ahead: &mut next }) {
                            break 'rounds;
                        }
                        give_back_the_rest(fetch, next.take(), Some(Duration::from_secs(1)));
                        return Err(format!(
                            "received {}, which this flow does not read ({source}): {durable} was given other \
                             subjects; it starts again",
                            msg.subject
                        ));
                    }
                    // a message this loop settled, delivered again (`Settled`)
                    if settled.holds(mark) {
                        let _ = msg.ack();
                        continue;
                    }
                    if !alive() {
                        guard.put_down();
                        if let After::Stopped = settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: Some(&msg), round: &mut *fetch, ahead: &mut next }) {
                            break 'rounds;
                        }
                        owed.give_back();
                        give_back_at_a_stop(Some(&msg), fetch, next.take());
                        break 'rounds;
                    }
                    // one whose letter waits is not run again
                    if owed.has(mark) {
                        owed.again(mark, msg);
                        continue;
                    }
                    if owed.full(ran.len()) {
                        guard.put_down();
                        match settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: Some(&msg), round: &mut *fetch, ahead: &mut next }) {
                            After::Stopped => break 'rounds,
                            After::Lost => continue,
                            After::Settled | After::Waited => {}
                        }
                        if owed.full(0) {
                            let _ = msg.nak();
                            give_back_the_rest(fetch, next.take(), None);
                            break;
                        }
                        guard.take(mark, Some(msg.keeper()));
                    }
                    // The flow panicked on this message twice, each time in an
                    // attempt of its own: it is not run a third time. A dead
                    // letter, then its ack (ADR-0015, Amendment E).
                    let panics = guard.panics_on(mark);
                    if panics >= MessageGuard::LIMIT && guard.trips() && !ran.is_empty() {
                        // What ran before it in its round is settled first: a
                        // run that passes there starts the count again, and
                        // the message is a dead letter as any other.
                        guard.put_down();
                        match settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: Some(&msg), round: &mut *fetch, ahead: &mut next }) {
                            After::Stopped => break 'rounds,
                            After::Lost => continue,
                            After::Settled | After::Waited => {}
                        }
                        guard.take(mark, Some(msg.keeper()));
                    }
                    if panics >= MessageGuard::LIMIT && guard.trips() {
                        // The last messages it wrote as dead letters for their
                        // panics came in a row, with no run passing since: the
                        // fault may be the flow's, or a service's, and this one
                        // is not written too. The flow holds it in progress, as
                        // it holds a message while a system is down (ADR-0040),
                        // and the messages after it go back to the bus, where
                        // another instance, which counts its own letters, may
                        // run them. A reload starts the flow again with a
                        // guard of its own; a person's release makes the
                        // message a dead letter, and the flow goes on.
                        guard.put_down();
                        keeping.hold(&msg);
                        let after = one_at_a_time_now(&js, &stream, &durable, &mut one_at_a_time, &handle.spec.name);
                        one_by_one = true;
                        give_back_the_rest(fetch, next.take(), after);
                        let ours = || alive() && keeping.ours();
                        if !hold_in_a_row(&Holder { alive: &ours, ..holder }, &unit, &msg, seq, &mut || owed.write_due(&unit, &mut settled)) {
                            if !alive() {
                                owed.give_back();
                            }
                            if given_back(&says, &mut keeping, &msg) {
                                break 'rounds;
                            }
                            continue;
                        }
                        guard.ran();
                        guard.take(mark, Some(msg.keeper()));
                    }
                    if panics >= MessageGuard::LIMIT {
                        letter_after_panics(&unit, &mut owed, msg, mark, panics, &mut guard, &mut settled);
                        keeping.done();
                        continue;
                    }
                    // The flow panicked on it once, or it comes back: it runs
                    // alone. What ran before it in the round is settled and
                    // acked first, and its own run is settled as soon as it
                    // ends, so that neither a second panic nor an emit the bus
                    // does not confirm takes anything else with it.
                    let delivered = msg.delivery().map(|i| i.delivered).unwrap_or(1);
                    let alone = panics > 0 || delivered > 1;
                    if alone {
                        guard.put_down();
                        match settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: Some(&msg), round: &mut *fetch, ahead: &mut next }) {
                            After::Stopped => break 'rounds,
                            After::Lost => continue,
                            After::Settled | After::Waited => {}
                        }
                        guard.take(mark, Some(msg.keeper()));
                    }
                    // The hop continues the trace the message carries, or starts
                    // one; its emits and its dead letter carry it on (ADR-0034).
                    let hop = trace::Hop::of(&msg);
                    let carried = hop.context();
                    // The hop's span goes to the exporter and the record; its
                    // invokes' spans to the exporter alone. A sampled-out hop
                    // builds no span, unless it fails.
                    let observing = metrics::observing();
                    let traced = metrics::tracing() && hop.sampled;
                    let start_nanos = metrics::now_nanos();
                    let mut not_json = false;
                    let event: Value = match serde_json::from_slice(&msg.data) {
                        Ok(v) => v,
                        Err(e) if takes_unreadable => {
                            not_json = true;
                            unreadable_event(&msg.data, &e)
                        }
                        Err(e) => {
                            // Not JSON: permanent poison. Dead-letter it (ADR-0015)
                            // — publish before ack, nak if the DLQ write fails.
                            let err = format!("bad json: {e}");
                            eprintln!("[vejas] {}: {err}", handle.spec.name);
                            let prev: String =
                                String::from_utf8_lossy(&msg.data).chars().take(160).collect();
                            metrics::observe(&handle.spec.name, false, 0, 0.0);
                            // tried this once: no later try can read it
                            let dead = dead_letter(&unit, &owed, &msg, mark, 1, &err, &carried);
                            let said = match &dead {
                                Ok(()) => format!("{err} — dead-lettered"),
                                Err(de) => unwritten(&err, de),
                            };
                            record_trace(&handle.spec.name, &msg.subject, false,
                                Some(said), vec![], prev, None, Some(&hop), msg.delivery());
                            if observing {
                                let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &flow_version, overlay_of.as_ref(), start_nanos);
                                record::end(
                                    if dead.is_ok() { span.attr("vejas.dlq", true) } else { span }.failed(err.clone()),
                                    record::Extras::new().input(&msg.data),
                                );
                            }
                            if alone {
                                guard.passed(mark);
                            }
                            match dead {
                                Ok(()) => {
                                    let _ = msg.ack();
                                    settled.add(&msg);
                                }
                                Err(de) => {
                                    counted.ended(&msg, 1, End::Left);
                                    owed.keep(&unit, msg, mark, 1, err, carried, de);
                                }
                            }
                            continue;
                        }
                    };
                    // In progress from before its first call until it is
                    // settled (ADR-0040).
                    if one_by_one {
                        keeping.run(&msg);
                    }
                    // Which run of the message this is. Five that began, with
                    // the message still there, are all it gets.
                    let runs = match counted.begin(&msg, delivered) {
                        Next::Run(runs) => runs,
                        Next::Unended(runs) => {
                            letter_unended(&unit, &mut owed, msg, mark, runs, &mut settled);
                            keeping.done();
                            guard.passed(mark);
                            continue;
                        }
                    };
                    let t0 = Instant::now();
                    // Each `invoke` leaves a span under the hop, while spans are exported.
                    engine.trace_under(traced.then_some(&hop));
                    // A system the run calls continues the message's trace (ADR-0032).
                    engine.carry(Some(carried.clone()));
                    // The record says which statements the event went through.
                    engine.record_steps(record::on());
                    // A `catch` waits for the delivery that spends a call's attempts.
                    engine.delivered(Some(runs));
                    // what `received()` gives: the same at each delivery and replay
                    engine.arrived(msg.received());
                    engine.not_json(not_json);
                    // Holding an emit is local, so a refusal is final for this message:
                    // it can never leave, however often it redelivers. That makes it
                    // a failed run, capped by MAX_DELIVERIES and dead-lettered, and
                    // the emits it held before the refusal go back out of the batch:
                    // a run's emits leave all together or not at all (ADR-0032).
                    let mut held = batch.held();
                    let emitting = Emitting::of(&msg, takes_envelope, &stream, &handle.spec.name);
                    let mut outcome = run_into(&prog, &event, &mut engine, &mut batch, &carried, &emitting);
                    #[cfg(feature = "test-faults")]
                    faults::run(&msg.data);
                    if traced {
                        for invoked in engine.take_spans() {
                            metrics::span(invoke_span(&handle.spec.name, invoked));
                        }
                    }
                    let mut steps = engine.take_steps();
                    let mut failure = if outcome.is_err() { engine.take_failure() } else { None };
                    // A call whose system is down, on a service that holds its
                    // source: the flow keeps the message in hand and tries it
                    // again until the system answers (ADR-0040). The hold ends
                    // with a run that passes, or with a failure that takes the
                    // path below as spent.
                    let mut hold_ended = false;
                    let mut held_note = None;
                    let down = match (&outcome, &failure) {
                        (Err(why), Some(failure)) => failure.down(why).map(|down| (down, failure.clone())),
                        _ => None,
                    };
                    if let Some((down, last)) = down {
                        keeping.hold(&msg);
                        counted.ended(&msg, runs, End::Held);
                        // One at a time from now on, across instances. Should the
                        // update fail, the messages given back below come back
                        // after an ack wait, not at once into a pull.
                        let after = one_at_a_time_now(&js, &stream, &durable, &mut one_at_a_time, &handle.spec.name);
                        // The messages after this one go back, those of the
                        // round asked for ahead too, and what already ran in
                        // the round is settled now, so that none waits on the
                        // hold unkept (ADR-0040). A flow that takes its
                        // messages in rounds (a service edited to call a
                        // system) can have both, in the round after its first
                        // call too: that round was asked for ahead, in rounds,
                        // before the call. A round of one has neither.
                        one_by_one = true;
                        give_back_the_rest(fetch, next.take(), after);
                        // the round's runs, not this message's; the hold
                        // below sees a stop, and keeps this message
                        guard.put_down();
                        settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: None, round: &mut *fetch, ahead: &mut next });
                        held = batch.held();
                        let Some(hand) = keeping.hand() else { unreachable!("a held message is kept") };
                        let mut holding = Holding {
                            unit: &handle.spec.name,
                            prog: &prog,
                            event: &event,
                            engine: &mut engine,
                            batch: &mut batch,
                            carried: &carried,
                            msg: &msg,
                            emitting: &emitting,
                            traced,
                            guard: &mut guard,
                            mark,
                            hand,
                            runs,
                            last,
                            flow: &unit,
                            owed: &mut owed,
                            settled: &mut settled,
                        };
                        let ours = || alive() && hand.ours();
                        let ended = holds::hold(&Holder { alive: &ours, ..holder }, down, &mut holding);
                        // the message's own again, as it is settled
                        guard.take(mark, Some(msg.keeper()));
                        match ended {
                            Ended::Over(ran, note) => {
                                outcome = ran.outcome;
                                steps = ran.steps;
                                failure = ran.failure;
                                hold_ended = ran.ended;
                                held_note = Some(note);
                                keeping.held_ran(ran.busy);
                            }
                            Ended::Stopped => {
                                if !alive() {
                                    owed.give_back();
                                }
                                if given_back(&says, &mut keeping, &msg) {
                                    break 'rounds;
                                }
                                continue;
                            }
                        }
                    }
                    // the run is over: its hop's time is up to here
                    let secs = t0.elapsed().as_secs_f64();
                    if no_room && !budget::crowded() {
                        no_room = false;
                        health::trouble(&handle.spec.name, "room", None);
                    }
                    match outcome {
                        Ok(mut ctx) => {
                            ran.push(Ran {
                                emits: held..batch.held(),
                                subjects: ctx.emits.iter().map(|(s, _)| s.clone()).collect(),
                                options: emitting.options(&mut ctx),
                                envelope: emitting.envelope.clone(),
                                received: engine.received_read(),
                                marks: {
                                    // a copy of the message in this round reads them
                                    memory.hold(&ctx.marks);
                                    ctx.marks
                                },
                                event,
                                hop,
                                steps,
                                start_nanos,
                                secs,
                                observing,
                                held: held_note,
                                mark,
                                alone,
                                runs,
                                msg,
                                released: false,
                            });
                            keeping.ran();
                            // settled with its round: until then, what
                            // answers for its message waits with the others
                            guard.done();
                        }
                        // The runs hold too much together: the message comes
                        // back, later each time, and no run of it is counted.
                        Err(e) if budget::crowded() => {
                            eprintln!("[vejas] {}: {e}", handle.spec.name);
                            // not here when it was held and is the flow's no more
                            if held_note.is_none() || keeping.ours() {
                                counted.ended(&msg, runs, End::Held);
                                let _ = msg.nak_after(budget::crowded_pause(delivered));
                                keeping.done();
                            } else {
                                keeping.forget();
                            }
                            no_room = true;
                            health::passing(&handle.spec.name, "room", &e);
                        }
                        Err(e) => {
                            eprintln!("[vejas] {}: {e}", handle.spec.name);
                            // what its letter says, if it is left to the bus
                            // and the stream lets go of it first
                            msg.because(&e);
                            // settled here; or not here, when it was held and
                            // is the flow's no more
                            if held_note.is_some() && !keeping.ours() {
                                keeping.forget();
                                continue;
                            }
                            metrics::observe(&handle.spec.name, false, 0, secs);
                            // poison guard: past MAX_DELIVERIES the message is
                            // dead-lettered (ADR-0015) rather than dropped; publish
                            // before ack, kept while the DLQ refuses (`Waiting`).
                            // A call that got no answer (ADR-0032): the message tries
                            // again at its next delivery, after the service's delay,
                            // while the service allows it; a call no later try can
                            // change, or whose attempts are spent, is a dead letter now,
                            // as is one with an emit over the server's size limit.
                            // A hold that ended on a failure no later try changes
                            // leaves it to the catch, which has run, or the DLQ now.
                            let spent = hold_ended
                                || emitting.too_large.get()
                                || failure.as_ref().is_some_and(|f| !f.retry || runs >= f.attempts);
                            let mut dead_lettered = false;
                            let mut refused = None;
                            // how a delivery that left it ends for its count
                            let left = if held_note.is_some() { End::LeftAfterHold } else { End::Left };
                            if runs >= MAX_DELIVERIES || spent {
                                match dead_letter(&unit, &owed, &msg, mark, runs, &e, &carried) {
                                    Ok(()) => {
                                        dead_lettered = true;
                                        record_trace(&handle.spec.name, &msg.subject, false,
                                            Some(format!("{e} — dead-lettered after {delivered} deliveries")),
                                            vec![], String::new(), Some((&msg.data, &event)), Some(&hop), msg.delivery());
                                        let _ = msg.ack();
                                        settled.add(&msg);
                                        counted.ended(&msg, runs, End::Settled);
                                    }
                                    Err(de) => {
                                        record_trace(&handle.spec.name, &msg.subject, false,
                                            Some(unwritten(&e, &de)),
                                            vec![], String::new(), Some((&msg.data, &event)), Some(&hop), msg.delivery());
                                        counted.ended(&msg, runs, left);
                                        refused = Some(de);
                                    }
                                }
                            } else {
                                record_trace(&handle.spec.name, &msg.subject, false, Some(e.clone()),
                                    vec![], String::new(), Some((&msg.data, &event)), Some(&hop), msg.delivery());
                                // no ack -> redelivery after ack_wait; after a call,
                                // after the service's delay
                                counted.ended(&msg, runs, left);
                                if let Some(failure) = &failure {
                                    let _ = msg.nak_after(failure.delay);
                                }
                            }
                            keeping.done();
                            if observing {
                                let span = hop_span(&hop, &handle.spec.name, &code_file, &msg, &flow_version, overlay_of.as_ref(), start_nanos);
                                // a failed run waits for no confirmation; its letter's write is not its time
                                let span = own_time(span, secs, false);
                                let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
                                let span = received_attr(span, engine.received_read());
                                let span = match &held_note {
                                    Some(note) => note.on(span),
                                    None => span,
                                };
                                record::end(span.failed(e.clone()), record::Extras::new().input(&msg.data).steps(steps));
                            }
                            if let Some(refusal) = refused {
                                owed.keep(&unit, msg, mark, runs, e, carried, refusal);
                            }
                        }
                    }
                    // Run alone: its emits confirmed and its message acked now,
                    // before the next message is taken. The confirmation and
                    // the acks are the round's, with no message in hand; the
                    // run is settled under its own slot (`settle`).
                    if alone {
                        guard.put_down();
                        match settle_ran(&nc, &mut batch, std::mem::take(&mut ran), &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: None, round: &mut *fetch, ahead: &mut next }) {
                            After::Stopped => break 'rounds,
                            After::Lost => continue,
                            After::Settled | After::Waited => guard.passed(mark),
                        }
                    }
                }
                // Publish-before-ack for the batch: the stream's answers confirm
                // every emit it stores (a round trip, any other), THEN the runs
                // are settled and their messages acked. A batch the bus does not
                // confirm acks none and redelivers; an emit the stream refused
                // fails its own run (nothing is lost; at-least-once, ADR-0002).
                // the round's confirmation and acks: no message in hand
                guard.put_down();
                metrics::observe_fetch(&handle.spec.name, fetched);
                let processed_at = Instant::now();
                let after = settle_ran(&nc, &mut batch, ran, &mut settled, &unit, &mut guard, &mut keeping, &mut owed, Behind { holder: &holder, hand: None, round: &mut *fetch, ahead: &mut next });
                if let After::Stopped = after {
                    break;
                }
                if !one_by_one && engine.made_a_call() {
                    one_by_one = true;
                }
                round = match next {
                    Some(next) => next,
                    None if !alive() => break,
                    None => {
                        owed.wait_for_room(&unit, &mut settled, &alive);
                        if !alive() {
                            break;
                        }
                        sub.round_of(if one_by_one { 1 } else { owed.room() })?
                    }
                };
                // what it waited for the bus is no time of its own
                if !matches!(after, After::Settled) {
                    continue;
                }
                let first = first_at.unwrap_or(processed_at);
                metrics::observe_round(
                    &handle.spec.name,
                    (first - round_t0).as_secs_f64(),
                    (processed_at - first).as_secs_f64(),
                    processed_at.elapsed().as_secs_f64(),
                );
            }
            owed.give_back();
            // The process ends once its flows have: what this one told the
            // server, its acks and what it gave back, gets there first.
            if let Err(e) = nc.read_by_the_server() {
                eprintln!("[vejas] {}: stop: {e}", handle.spec.name);
            }
            Ok(())
        });
        let failure = match attempt {
            Ok(Ok(())) => break 'outer,
            Ok(Err(e)) => {
                // a text that is refused runs nothing: said apart from a run that failed
                let what = if started { "" } else { "does not start: " };
                eprintln!("[vejas] {}: {what}{e}", handle.spec.name);
                e
            }
            Err(text) => {
                // The guard reads which message the flow had in hand: the
                // next attempt runs it once more, alone, or dead-letters it.
                metrics::inc_flow_panic(&handle.spec.name);
                let blamed = guard.panicked(&text);
                // a second soon, for the two tries a message gets; past
                // them (its letter's write) the backoff paces the restarts
                on_message = matches!(blamed, Some((_, panics)) if (1..=MessageGuard::LIMIT).contains(&panics));
                give_back = guard.give_back();
                let said = match blamed {
                    Some((seq, 0)) => format!(
                        "panic on the message at stream seq {seq}: {text}; not counted, the flow keeping {} such \
                         messages already: it starts again",
                        MessageGuard::KEPT
                    ),
                    Some((seq, panics)) if panics < MessageGuard::LIMIT => {
                        format!("panic on the message at stream seq {seq}: {text}; it runs once more, alone, after the restart")
                    }
                    Some((seq, _)) => {
                        format!("panic on the message at stream seq {seq}, again: {text}; it is a dead letter after the restart")
                    }
                    None => format!("panic with no message in hand: {text}; it starts again"),
                };
                eprintln!("[vejas] {}: {said}", handle.spec.name);
                format!("panic: {text}")
            }
        };
        set_state(&handle, |st| {
            st.status = "restarting".into();
            st.restarts += 1;
            st.last_error.say(Some(failure));
        });
        // a flow that ran a while since its last start starts again soon
        delay = after_a_run(delay, began.elapsed());
        // A panic put on a message starts the flow again after a second,
        // with no backoff: the guard bounds its restarts, two for each
        // message. The message goes back to the bus a second after the
        // failure, whatever the pause, after the runs before it in its round
        // that were not settled, and they come back at once, in that order,
        // rather than after their ack wait; the messages after it in its
        // round come back after theirs (`pause_after`).
        // A version that could not be read is asked for again a second
        // later, with no backoff either.
        pause_after(&handle, on_message || unread, &mut delay, give_back);
    }
    set_state(&handle, |st| {
        st.status = "stopped".into();
    });
}

/// A sink of a project that sends less than an emit may set (ADR-0043, point
/// 3): its name, its driver, the subject it reads (its manifest's, or its
/// driver's default), what it sends (what its manifest's `OPTIONS` or its
/// `SQL` names, else its driver's default), what its driver has a place for,
/// and for an http-out sink, which headers a flow sets that it leaves out.
pub(crate) struct SinkSends {
    name: String,
    driver: String,
    subject: String,
    sends: vejas_connector::Carries,
    can: vejas_connector::Carries,
    headers: Option<connectors::HttpOutHeaders>,
}

/// The sinks of a project that send less than all an emit may set. A sink
/// whose manifest says `OPTIONS = "body"` takes the body alone knowingly, and
/// is left out. Read again at most once a second: an `api` flow checks
/// them at each request.
pub(crate) fn sinks_that_drop(root: &Path) -> Arc<Vec<SinkSends>> {
    if cfg!(test) {
        // a test writes its project and reads it at once
        return Arc::new(sinks_read(root));
    }
    /// The project last read, when, and its sinks.
    type Read = Option<(PathBuf, Instant, Arc<Vec<SinkSends>>)>;
    static READ: OnceLock<Mutex<Read>> = OnceLock::new();
    let mut read = READ.get_or_init(|| Mutex::new(None)).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((at, when, sinks)) = read.as_ref() {
        if at == root && when.elapsed() < Duration::from_secs(1) {
            return sinks.clone();
        }
    }
    let sinks = Arc::new(sinks_read(root));
    *read = Some((root.to_path_buf(), Instant::now(), sinks.clone()));
    sinks
}

pub(crate) fn sinks_read(root: &Path) -> Vec<SinkSends> {
    use vejas_connector::{Carries, Sends};
    let subj_root = vejas_connector::names::here().root.clone();
    let mut out = Vec::new();
    let not_running = packages_not_running(root);
    for spec in scan_all(root).into_iter().filter(|s| matches!(s.kind, Kind::Connector)) {
        // the sink of a refused package reads nothing
        if spec.path.parent().and_then(Path::parent).is_some_and(|dir| not_running.contains_key(dir)) {
            continue;
        }
        let Ok(prog) = fs::read_to_string(&spec.path).map_err(|e| e.to_string()).and_then(|s| vjs::parse(&s)) else {
            continue;
        };
        let Some(driver) = prog.driver.as_deref().and_then(connectors::driver_for) else {
            continue;
        };
        if !driver.kind().starts_with("sink") {
            continue;
        }
        let literal = |name: &str| prog.surface.iter().find(|e| e.name == name).and_then(|e| e.value.as_str().map(str::to_string));
        let can = driver.carries();
        // a manifest whose OPTIONS cannot be read does not start: its
        // driver's default stands for it here
        let sends = match Carries::declared(literal("OPTIONS").as_deref(), can) {
            Ok(Some(Sends::Body)) => continue,
            // what its SQL names; one that is computed at run time may name
            // any part, and the sink names on its hop what it leaves out
            _ if prog.driver.as_deref() == Some("sql-out") => {
                let sql = prog.surface.iter().find(|e| e.name == "SQL" && prog.sets("SQL") == 1);
                let Some(parts) = sql.and_then(|e| connectors::parts_of_sql(&e.value)) else { continue };
                parts
            }
            Ok(Some(Sends::Parts(parts) | Sends::Only(parts))) => parts,
            Ok(None) | Err(_) => driver.carries_by_default(),
        };
        let Some(subject) = literal("SUBJECT").or_else(|| driver.default_subject().map(str::to_string)) else { continue };
        let subject = if subject.starts_with(&format!("{subj_root}.")) { subject } else { format!("{subj_root}.{subject}") };
        // the headers it sets itself, from what its manifest says before it
        // runs: a URL or a FORWARD_HEADERS computed at run time is read as
        // none, and the sink names on its hop what it leaves out
        let headers = (prog.driver.as_deref() == Some("http-out")).then(|| {
            connectors::HttpOutHeaders::of_names(
                &literal("URL").unwrap_or_default(),
                &prog.doc_names("HEADERS").unwrap_or_default(),
                literal("FORWARD_HEADERS").as_deref(),
            )
        });
        if (sends.key, sends.headers, sends.time) != (true, true, true) || headers.is_some() {
            out.push(SinkSends { name: spec.name, driver: prog.driver.clone().unwrap_or_default(), subject, sends, can, headers });
        }
    }
    out
}

/// Refuse a flow whose emit sets a part on a subject that a sink of its
/// project reads and does not send (ADR-0043, point 3): what the flow says
/// would not reach the system behind the sink, and nothing would tell. The
/// emits of the services it invokes by name are its own here, as they are
/// when it runs. A subject computed at run time escapes this; the sink names
/// what it did not send on its hop instead.
pub(crate) fn refuse_what_no_sink_carries(prog: &vjs::Program, root: &Path, pkg: &str) -> Result<(), String> {
    let sinks = sinks_that_drop(root);
    if sinks.is_empty() {
        return Ok(());
    }
    let mut emits: Vec<(String, vjs::OptionEmit)> = prog.option_emits().into_iter().map(|e| (String::new(), e)).collect();
    // the services it invokes, and theirs, each once
    if !prog.invokes.is_empty() {
        let mut engine = vjs::Engine::shadow(root.to_path_buf(), pkg.to_string());
        emits.extend(engine.services_option_emits(prog).into_iter().map(|(service, e)| (format!("service {service}, "), e)));
    }
    if emits.is_empty() {
        return Ok(());
    }
    let mut problems = Vec::new();
    for (place, emit) in &emits {
        let Some(subject) = &emit.subject else { continue };
        for sink in sinks.iter() {
            if !connectors::subject_matches(&sink.subject, subject) {
                continue;
            }
            // what the emit sets that the sink does not send, and whether its
            // driver has a place for it all the same
            let lost = [
                ("key", emit.sets.key && !sink.sends.key, sink.can.key),
                ("headers", emit.sets.headers && !sink.sends.headers, sink.can.headers),
                ("time", emit.sets.time && !sink.sends.time, sink.can.time),
            ];
            let dropped: Vec<&str> = lost.iter().filter(|(_, lost, _)| *lost).map(|(part, _, _)| *part).collect();
            // a header it sends the others of, named in the emit's text
            if dropped.is_empty() && sink.sends.headers {
                if let Some(headers) = &sink.headers {
                    for name in &emit.header_names {
                        if let Some(why) = headers.leaves_out(name) {
                            problems.push(format!(
                                "{place}line {}: this emit sets the header {name} of {subject}, which {} ({}) reads and does not send: {why}",
                                emit.line, sink.name, sink.driver
                            ));
                        }
                    }
                }
            }
            if dropped.is_empty() {
                continue;
            }
            let declarable = lost.iter().all(|(_, lost, can)| !lost || *can);
            let (sink_name, driver) = (&sink.name, &sink.driver);
            let them = if dropped.len() == 1 { "it" } else { "them" };
            // where its manifest names what it sends, and what "body" says there
            let (there, alone) = if driver == "sql-out" {
                let names: Vec<String> = dropped.iter().map(|part| format!("{{@{part}}}")).collect();
                (format!("its SQL, {}", names.join(" and ")), format!("leave {them} out"))
            } else {
                (format!("its OPTIONS if what it runs reads {them}"), "send the body alone".to_string())
            };
            problems.push(if declarable {
                format!(
                    "{place}line {}: this emit sets the {} of {subject}, which {sink_name} ({driver}) reads and does not send as its manifest stands: \
                     name {them} in {there}, set {them} only on a subject that carries {them}, or write OPTIONS = \"body\" in {sink_name}'s manifest to {alone}",
                    emit.line,
                    dropped.join(" and "),
                )
            } else {
                format!(
                    "{place}line {}: this emit sets the {} of {subject}, which {sink_name} ({driver}) reads and has no place for: \
                     set them only on a subject that carries them, or write OPTIONS = \"body\" in {sink_name}'s manifest to {alone}",
                    emit.line,
                    dropped.join(" and ")
                )
            });
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

/// What the load check says of an `api` flow (ADR-0043, point 3), kept a
/// second for each version of it: a request reads its file, but not the
/// services it invokes, again.
pub(crate) fn api_flow_refused(prog: &vjs::Program, root: &Path, path: &Path, version: &str) -> Result<(), String> {
    if cfg!(test) {
        // a test writes its project and asks at once
        return refuse_what_no_sink_carries(prog, root, &pkg_of_path(root, path));
    }
    type Said = HashMap<(PathBuf, String), (Instant, Result<(), String>)>;
    static SAID: OnceLock<Mutex<Said>> = OnceLock::new();
    let said = SAID.get_or_init(Default::default);
    let key = (path.to_path_buf(), version.to_string());
    if let Some((at, verdict)) = said.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key) {
        if at.elapsed() < Duration::from_secs(1) {
            return verdict.clone();
        }
    }
    let verdict = refuse_what_no_sink_carries(prog, root, &pkg_of_path(root, path));
    let mut said = said.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    said.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(1));
    said.insert(key, (Instant::now(), verdict.clone()));
    verdict
}

/// The event of a message that is not JSON, for a flow that reads `unreadable`
/// (ADR-0039): why it is not, and the message once, its text when its bytes
/// are UTF-8 text, its bytes in base64 when they are not: another encoding,
/// or UTF-8 of control characters as UTF-16 is, which the masks hide whole.
/// Once, so that the masks read the text (ADR-0017) and the event is no
/// larger than twice the message. A field like another, so a replay of the
/// event runs the same way.
pub(crate) fn unreadable_event(data: &[u8], error: &serde_json::Error) -> Value {
    use base64::Engine as _;
    let (text, base64) = match std::str::from_utf8(data) {
        Ok(text) if record::reads_as_text(data, false) => (Value::String(text.to_string()), Value::Null),
        _ => (Value::Null, Value::String(base64::engine::general_purpose::STANDARD.encode(data))),
    };
    json!({"unreadable": {"error": error.to_string(), "text": text, "base64": base64}})
}

/// A message a shadow run reads (time travel, the canary, a replay): its JSON,
/// or the event of one that is not JSON (ADR-0039).
pub(crate) enum Message {
    Json(Value),
    Unreadable(Value),
}

impl Message {
    pub(crate) fn of(data: &[u8]) -> Message {
        match serde_json::from_slice(data) {
            Ok(event) => Message::Json(event),
            Err(e) => Message::Unreadable(unreadable_event(data, &e)),
        }
    }

    pub(crate) fn event(&self) -> &Value {
        match self {
            Message::Json(event) | Message::Unreadable(event) => event,
        }
    }

    /// Whether a version of the flow runs it: one that does not read
    /// `unreadable` leaves a message that is not JSON to the dead letters.
    pub(crate) fn runs_in(&self, prog: &vjs::Program) -> bool {
        matches!(self, Message::Json(_)) || prog.reads_var("unreadable")
    }

    /// What a version of the flow does with it, `event` being the event as
    /// the shadow run reads it (`shadow_input`).
    pub(crate) fn shadow(
        &self,
        prog: &vjs::Program,
        event: &Value,
        root: &Path,
        pkg: &str,
        envelope: Option<&Value>,
        received: Option<i64>,
        call: &mut budget::Call,
    ) -> Value {
        if self.runs_in(prog) {
            shadow_emits(prog, event, root, pkg, envelope, received, call)
        } else {
            // no run: none was refused
            budget::not_crowded();
            json!({"emits": [], "error": "not JSON: a dead letter, since this version does not read `unreadable`"})
        }
    }
}

/// A run of a flow that succeeded, held until its batch is confirmed.
pub(crate) struct Ran {
    msg: bus::Message,
    /// Its message, as the flow's guard tells it (`MessageGuard`).
    mark: MessageMark,
    /// Where its emits are in the batch.
    emits: std::ops::Range<usize>,
    subjects: Vec<String>,
    /// What it remembers, marked once its emits are stored (ADR-0039).
    marks: Vec<(String, Duration)>,
    /// What its emits carried, and what its message did, for the record
    /// (ADR-0042).
    options: Option<record::EmitOptions>,
    envelope: Option<vejas_connector::Envelope>,
    /// What `received()` gave it, if it asked.
    received: Option<i64>,
    event: Value,
    hop: trace::Hop,
    steps: Option<vjs::Steps>,
    start_nanos: u128,
    secs: f64,
    observing: bool,
    /// The hold the run ended, when the flow held its message (ADR-0040).
    held: Option<HoldNote>,
    /// It ran alone, what was before it in its round settled already.
    alone: bool,
    /// Which run of its message it is (`Runs`).
    runs: i64,
    /// A person released its message while its emits waited for the bus: it is
    /// a dead letter now (ADR-0040, point 5).
    released: bool,
}

/// Run a flow over one event, holding its emits in `batch` for the round's
/// confirmation: a run's emits leave all together or not at all (ADR-0032).
/// Holding an emit is local, so a refusal is final for this message: it can
/// never leave, however often it redelivers. That makes it a failed run, and
/// the emits it held before the refusal go back out of the batch.
pub(crate) fn run_into(
    prog: &vjs::Program,
    event: &Value,
    engine: &mut vjs::Engine,
    batch: &mut bus::Batch,
    carried: &trace::Context,
    emitting: &Emitting,
) -> Result<vjs::Ctx, String> {
    let held = batch.held();
    let mut given = serde_json::Map::new();
    if let Some(envelope) = &emitting.envelope {
        given.insert("envelope".into(), envelope.to_value(emitting.subject));
    }
    let mut hashes = emitting.hashes.borrow_mut();
    hashes.clear();
    emitting.too_large.set(false);
    let outcome = vjs::run_with(prog, event, given, engine).and_then(|ctx| {
        let mut options = ctx.options.iter().peekable();
        for (n, (subj, payload)) in ctx.emits.iter().enumerate() {
            let bytes = serde_json::to_vec(payload).unwrap_or_default();
            let own = options.next_if(|(i, _)| *i == n).map(|(_, o)| o);
            // held; sent and confirmed once per batch
            let id = emitting.ids.as_ref().map(|ids| {
                let hash = emit_hash(subj, &bytes, own, None);
                hashes.push(hash);
                record::emit_id(ids, n, emitting.unit, hash)
            });
            publish_emit(batch, subj, bytes, carried, own, id).map_err(|e| {
                emitting.too_large.set(bus::over_the_limit(&e));
                format!("publish {subj}: {e}")
            })?;
        }
        Ok(ctx)
    });
    if outcome.is_err() {
        batch.rollback(held);
    }
    outcome
}

/// Hold one emit of a flow in the batch, in its trace: with its options, if it
/// set some, and under its id, if emits have ids (ADR-0042, ADR-0043).
pub(crate) fn publish_emit(
    batch: &mut bus::Batch,
    subject: &str,
    payload: impl Into<bytes::Bytes>,
    carried: &trace::Context,
    own: Option<&vejas_connector::Envelope>,
    id: Option<String>,
) -> Result<(), String> {
    if own.is_none() && id.is_none() {
        return batch.publish_traced(subject, payload, carried);
    }
    let mut envelope = own.cloned().unwrap_or_default();
    if id.is_some() {
        envelope.id = id;
    }
    batch.publish_with(subject, payload, carried, &envelope)
}

/// What a run of a bus flow is given beside its event, and what names its
/// emits (ADR-0042, ADR-0043).
pub(crate) struct Emitting<'a> {
    /// The key, headers, time and id of its message, for a flow that reads
    /// `envelope`.
    envelope: Option<vejas_connector::Envelope>,
    /// The subject its message came on, which `envelope` gives too.
    subject: &'a str,
    /// `<stream>:<sequence>` of its message: the id of its emit at `n` is
    /// `<ids>:<n>:<unit>:<hash>` (`record::emit_id`). None with emit ids
    /// off, or no stream sequence.
    ids: Option<String>,
    unit: &'a str,
    /// The hash of each emit of the last run, in order, for the record.
    hashes: std::cell::RefCell<Vec<u64>>,
    /// The last run made an emit over the server's size limit.
    too_large: std::cell::Cell<bool>,
}

impl<'a> Emitting<'a> {
    fn of(msg: &'a bus::Message, takes_envelope: bool, stream: &str, unit: &'a str) -> Emitting<'a> {
        Emitting {
            envelope: takes_envelope.then(|| msg.envelope()),
            subject: &msg.subject,
            ids: emit_ids_on()
                .then(|| msg.delivery().map(|d| format!("{stream}:{}", d.message())))
                .flatten(),
            unit,
            hashes: std::cell::RefCell::new(Vec::new()),
            too_large: Default::default(),
        }
    }

    /// What the record shows of the run's emits.
    fn options(&self, ctx: &mut vjs::Ctx) -> Option<record::EmitOptions> {
        Some(record::EmitOptions {
            unit: None,
            ids: self.ids.clone(),
            numbers: Vec::new(),
            hashes: self.hashes.take(),
            duplicates: Vec::new(),
            count: ctx.emits.len(),
            options: std::mem::take(&mut ctx.options),
        })
    }
}

/// The hash an emit's id ends with (ADR-0043): FNV-1a, 64 bits, of what the
/// emit publishes, its subject, its payload's bytes, its key, headers and
/// time, each with its length so that no two emits read alike. A fixed
/// algorithm with no seed: the same at every run, after a restart, and in
/// the next version, as an id must be. A redelivery that takes another
/// branch publishes another emit at the same place, and its id differs.
/// `stored` is when the stream stored the message, which an alert's hash
/// holds ([`AlertIds`]).
pub(crate) fn emit_hash(subject: &str, payload: &[u8], options: Option<&vejas_connector::Envelope>, stored: Option<i64>) -> u64 {
    use std::hash::Hasher;
    fn part(h: &mut fnv::FnvHasher, bytes: &[u8]) {
        h.write(&(bytes.len() as u64).to_le_bytes());
        h.write(bytes);
    }
    let mut h = fnv::FnvHasher::default();
    part(&mut h, subject.as_bytes());
    part(&mut h, payload);
    if let Some(options) = options {
        if let Some(key) = &options.key {
            h.write(b"k");
            part(&mut h, key.as_bytes());
        }
        for (name, value) in &options.headers {
            h.write(b"h");
            part(&mut h, name.as_bytes());
            part(&mut h, value.as_bytes());
        }
        if let Some(time) = options.time {
            h.write(b"t");
            h.write(&time.to_le_bytes());
        }
    }
    if let Some(stored) = stored {
        h.write(b"s");
        h.write(&stored.to_le_bytes());
    }
    h.finish()
}

/// Whether the emits of bus flows, and the alerts that a message raises in a
/// detect unit, carry an id (ADR-0043): on unless `VEJAS_EMIT_IDS` says off.
pub(crate) fn emit_ids_on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        let value = env::var("VEJAS_EMIT_IDS").ok();
        record::switch("VEJAS_EMIT_IDS", value)
    })
}
