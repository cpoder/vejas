//! The rules' units.

use super::*;

/// What settling a run needs of the flow it ran in.
pub(crate) struct Unit<'a> {
    pub(crate) handle: &'a Handle,
    pub(crate) file: &'a Arc<str>,
    pub(crate) version: &'a Arc<str>,
    pub(crate) overlay_of: Option<&'a Arc<str>>,
    pub(crate) js: &'a bus::JetStream,
    pub(crate) durable: &'a str,
    pub(crate) memory: &'a memory::Bucket,
}

/// A message a detect unit's engine took in, and its alerts, held until the
/// batch is confirmed.
pub(crate) struct Alerted {
    msg: bus::Message,
    seq: u64,
    /// Where its alerts are in the batch.
    emits: std::ops::Range<usize>,
    /// Where its alerts went that the batch held.
    subjects: Vec<String>,
    /// Its alerts the batch could not hold, already dead letters.
    parked: Vec<String>,
    hop: trace::Hop,
    start_nanos: u128,
    secs: f64,
    observing: bool,
}

/// Hold the alerts of one run of a detect unit in the batch. They leave all
/// together or not at all (ADR-0032): the first one the batch will not hold, a
/// payload over the server's limit, takes the others back out, and is the error.
pub(crate) fn hold_alerts(
    outbox: &mut bus::Batch,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    carried: &trace::Context,
) -> Result<Vec<String>, String> {
    let first = outbox.held();
    let mut subjects = Vec::with_capacity(emits.len());
    for emit in emits {
        let subject = emit_subject(emit, subj_root, stem);
        if let Err(e) = outbox.publish_traced(&subject, emit.to_payload(), carried) {
            outbox.rollback(first);
            return Err(format!("publish {subject}: {e}"));
        }
        subjects.push(subject);
    }
    Ok(subjects)
}

/// The alerts of a run that the batch would not hold: none left, and each is a
/// dead letter, the one too large cut to fit (see `confirm_alerts`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn park_run(
    js: &bus::JetStream,
    unit: &str,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    error: &str,
    version: &str,
    carried: &trace::Context,
) -> Result<(), String> {
    for emit in emits {
        let subject = emit_subject(emit, subj_root, stem);
        connectors::emit_to_dlq(js, unit, &subject, error, &emit.to_payload(), version, Some(carried), &Default::default())
            .map_err(|de| format!("{error}, and its dead letter failed: {de} (the unit starts again)"))?;
        metrics::inc_dead_letter(unit);
    }
    eprintln!("[vejas] {unit}: {error}: none of the run's {} alerts left, each is a dead letter", emits.len());
    Ok(())
}

/// Confirm the alerts of a detect unit's batch. A message its engine has
/// taken in must not come back to it, where it would count twice, so an alert
/// is never sent again by delivering its message again. One the stream refuses
/// is a dead letter of its own (ADR-0015), whose replay publishes it where it
/// was going, and its message is acked. Gives back those, as their place in the
/// batch and the refusal. An error means the batch is not confirmed, or a
/// refused alert could not be kept: the unit starts again, with a new engine,
/// and its messages come back to it. A unit with a snapshot replays from it and
/// sends the alerts again (at least once, ADR-0031); one whose program keeps
/// state without a store starts empty, as after any crash.
pub(crate) fn confirm_alerts(
    outbox: &mut bus::Batch,
    js: &bus::JetStream,
    unit: &str,
    version: &str,
    trace_of: impl Fn(usize) -> Option<trace::Context>,
) -> Result<Vec<(usize, String)>, String> {
    let refused = outbox
        .confirm_each()
        .map_err(|e| format!("flush before ack failed: {e} (the unit starts again)"))?;
    let mut parked = Vec::with_capacity(refused.len());
    for r in refused {
        let error = format!("publish {}: {}", r.subject, r.error);
        connectors::emit_to_dlq(js, unit, &r.subject, &error, &r.payload, version, trace_of(r.index).as_ref(), &Default::default())
            .map_err(|de| format!("{error}, and its dead letter failed: {de} (the unit starts again)"))?;
        metrics::inc_dead_letter(unit);
        eprintln!("[vejas] {unit}: {error}: the alert is a dead letter");
        parked.push((r.index, error));
    }
    Ok(parked)
}

/// Where a detect unit publishes an emit: the subject its `.to()` names, else
/// `<root>.detect.<unit>.<stream>`.
pub(crate) fn emit_subject(emit: &varpulis_engine::Emit, subj_root: &str, stem: &str) -> String {
    emit.sink
        .as_ref()
        .and_then(|s| s.topic.clone())
        .unwrap_or_else(|| format!("{subj_root}.detect.{stem}.{}", emit.stream))
}

/// Publish what a detect unit's engine emitted with no message behind it:
/// windows that time closed on quiet sources (a tick), or the timers that came
/// due (`timer`). Each such run starts a trace of its own, and its alerts take
/// the path of an event's: held, confirmed, a dead letter when refused. There
/// is no message to ack, so a crash before the next snapshot replays and emits
/// them again.
#[allow(clippy::too_many_arguments)]
pub(crate) fn publish_unprompted(
    outbox: &mut bus::Batch,
    js: &bus::JetStream,
    unit: &str,
    emits: &[varpulis_engine::Emit],
    subj_root: &str,
    stem: &str,
    version: &Arc<str>,
    timer: bool,
) -> Result<(), String> {
    let hop = trace::Hop::begin(None);
    let carried = hop.context();
    let start_nanos = metrics::now_nanos();
    let (subjects, mut lost) = match hold_alerts(outbox, emits, subj_root, stem, &carried) {
        Ok(subjects) => (subjects, None),
        Err(error) => {
            park_run(js, unit, emits, subj_root, stem, &error, version, &carried)?;
            (Vec::new(), Some(error))
        }
    };
    // No message to deliver again stands behind them: see `confirm_alerts`.
    let confirmed = confirm_alerts(outbox, js, unit, version, |_| Some(carried.clone()));
    let dead = lost.is_some() || confirmed.as_ref().is_ok_and(|parked| !parked.is_empty());
    match &confirmed {
        Ok(parked) => {
            if let Some((_, e)) = parked.first() {
                lost.get_or_insert(e.clone());
            }
        }
        Err(e) => lost = Some(e.clone()),
    }
    if timer {
        metrics::observe_timer_emits(unit, emits.len() as u64);
    } else {
        metrics::observe_tick_emits(unit, emits.len() as u64);
    }
    if metrics::wants(hop.sampled, lost.is_some()) {
        let span = metrics::Span::hop(&hop, metrics::Kind::Producer, unit, start_nanos)
            .attr("vejas.flow.version", metrics::Attr::Computed(version.clone()))
            .attr("vejas.emits", emits.len() as u64);
        let span = if timer { span.attr("vejas.timer", true) } else { span };
        let span = if dead { span.attr("vejas.dlq", true) } else { span };
        record::end(
            match lost {
                Some(e) => span.failed(e),
                None => span,
            },
            record::Extras::new().emits(subjects),
        );
    }
    confirmed.map(|_| ())
}

/// Whether a detect unit takes its snapshot now: something moved since the
/// last one (a message acked, a timer fired), nothing waits for redelivery,
/// and the cadence is reached.
pub(crate) fn snapshot_due(moved: bool, acks: u64, retrying: bool, since: Duration, every_acks: u64, every: Duration) -> bool {
    moved && !retrying && (acks >= every_acks || since >= every)
}

/// Where a detect unit's snapshots start from: the stream sequence below the
/// consumer's start, raised to the floor its first snapshot recorded, and
/// whether that is a position a snapshot taken after a timer can stand for.
/// A unit without a consumer has no position to keep, so any will do.
pub(crate) fn snapshot_base(start: Option<u64>, first_floor: Option<u64>, consumes: bool) -> (u64, bool) {
    let below_start = start.map(|seq| seq.saturating_sub(1));
    let base = below_start.into_iter().chain(first_floor).max();
    (base.unwrap_or(0), base.is_some() || !consumes)
}

/// The timers' clock in an engine snapshot, if their schedules had started.
pub(crate) fn timer_clock_of(snapshot: &[u8]) -> Option<varpulis_engine::DateTime<varpulis_engine::Utc>> {
    let v: Value = serde_json::from_slice(snapshot).ok()?;
    let ns = v.get("timers")?.get("clock_ns")?.as_i64()?;
    Some(varpulis_engine::DateTime::from_timestamp_nanos(ns))
}

/// A wall clock that stepped back behind the timers' clock: nothing fires
/// until it catches up, by the size of the step. Said once an attempt, on the
/// log and, within the losses' once-a-minute limit, on `<root>.flow.events`.
#[derive(Default)]
pub(crate) struct ClockWatch {
    said: bool,
}

impl ClockWatch {
    fn check(
        &mut self,
        unit: &str,
        clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>>,
        now: varpulis_engine::DateTime<varpulis_engine::Utc>,
        js: &bus::JetStream,
        subj_root: &str,
    ) {
        let Some(step) = clock.filter(|c| now < *c).map(|c| (c - now).num_milliseconds()) else {
            return;
        };
        if self.said {
            return;
        }
        self.said = true;
        eprintln!(
            "[vejas] {unit}: the wall clock is {step} ms behind the timers' clock: \
             no timer fires until it catches up"
        );
        if metrics::clock_step_news(unit) {
            let event = json!({ "transition": "clock_back", "ts": now_secs(), "unit": unit, "step_ms": step });
            if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), serde_json::to_vec(&event).unwrap_or_default()) {
                eprintln!("[vejas] {unit}: clock_back event not published: {e}");
            }
        }
    }
}

/// The time a message's headers give a detect unit's engine (ADR-0044, point
/// 4), from the values of `Vejas-Time` and `Vejas-Time-Source`, read as the
/// connector crate reads every envelope's (`envelope::time_of`):
///
/// - `Vejas-Time` with `Vejas-Time-Source: field` overrides the payload: the
///   operator named that field at the source (kafka-in's `TIME_FIELD`), and
///   the choice wins over the time fields the payload happens to carry;
/// - `Vejas-Time` alone, the record's time, is a fallback: it comes after the
///   payload's time fields and before the arrival time;
/// - no header, or a value that is not an integer, gives no time: the
///   payload's fields, then the arrival time, as before. A header never
///   fails a message or makes a dead letter of it;
/// - a record's time below 0 gives none, as kafka-in reads a record's (Kafka
///   writes -1 for no time). A time read from a field counts whatever its
///   sign: it was a time in the payload;
/// - a time outside the engine's clocks, years 1677 to 2262, gives none.
///
/// Who can set them: a flow cannot set `Vejas-Time-Source`, a name of the
/// runtime's that an emit's options refuse at load (`vjs.rs`,
/// `a_literal_options_doc_is_checked_before_the_run`). It can set
/// `Vejas-Time`, an emit's `time`, which is a fallback. Anything that
/// publishes on the bus directly can set both: that is the bus's trust
/// boundary, the one that already lets it publish any event a detect reads.
pub(crate) fn time_hint(time: Option<&str>, source: Option<&str>) -> varpulis_engine::TimeHint {
    use varpulis_engine::{DateTime, TimeHint};
    let hint = match vejas_connector::envelope::time_of(time, source) {
        (Some(ms), true) => DateTime::from_timestamp_millis(ms).map(TimeHint::Override),
        (Some(ms), false) if ms >= 0 => DateTime::from_timestamp_millis(ms).map(TimeHint::Fallback),
        _ => None,
    };
    hint.unwrap_or_default().in_range()
}

/// A detect unit (ADR-0031): a VPL program run by the embedded Varpulis engine.
///
/// One durable pull consumer per unit, over every `.from()` subject, read by
/// one thread into one channel; the engine runs on this thread, in event
/// time, over the stream's order. Emits are published before the messages
/// that caused them are acked (ADR-0002), exactly as a flow's are. An emit
/// whose stream has a `.to(<connector>, topic: "...")` goes to that subject;
/// one without goes to `<subject root>.detect.<unit>.<stream>`.
///
/// Payloads follow the Varpulis connectors' rules: a string `event_type`
/// names the event type, else the `.from()` binding's. An event's time is
/// taken in this order (ADR-0044, point 4), and every `.within()` and window
/// is judged against it, not the clock:
///
/// 1. the message's `Vejas-Time` when its `Vejas-Time-Source` is `field`:
///    the operator named that field at the source (kafka-in's `TIME_FIELD`),
///    and the choice wins over the names a payload happens to use;
/// 2. the first of the payload's `@timestamp`, `ts`, `timestamp`, `UtcTime`
///    and `TimeCreated` that holds a time in its form (the detects page lists
///    the forms);
/// 3. the message's `Vejas-Time`, the record's time, so that a backlog read
///    after an outage keeps its order and spacing;
/// 4. the arrival time.
///
/// A payload whose time fields hold no time in their forms takes the
/// record's time when the message has one, counted in
/// `times_unreadable_replaced`; without one it goes at the latest time the
/// unit has read, marked `@time_unreadable` and counted in
/// `times_unreadable`. [`time_hint`] reads the two headers, and says who can
/// set them. They are stored in the stream with the message, so a replay
/// reads the same times and gives the same alerts.
///
/// The unit's own emits carry no `Vejas-Time` (`hold_alerts` publishes the
/// payload and the trace): a detect that reads another's alerts takes each
/// one's time from its `timestamp`, the time its pattern completed, and an
/// alert marked `@time_unreadable` stays marked.
///
/// State (windows, open sequences) lives in the engine. A unit with state
/// snapshots it and, after a crash, restores the snapshot and replays what
/// was acked since (ADR-0031, points 4 and 5); a stateless one (a
/// threshold, a filter) resumes at its ack floor, as a flow does.
///
/// A panic restarts the unit. One on a message gets that message fed once
/// more, once a snapshot stands for the messages before it, and a second one
/// on it makes it a dead letter; two on the restore of a snapshot drop it
/// ([`PanicGuard`], ADR-0015 Amendment D).
pub(crate) fn supervise_detect(handle: Arc<Handle>, root: PathBuf) {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let stream = env::var("VEJAS_STREAM").unwrap_or_else(|_| "VEJAS".into());
    let subj_root = env::var("VEJAS_SUBJECT_ROOT").unwrap_or_else(|_| "vx".into());
    // Snapshot cadence (ADR-0031 point 4): whichever comes first, at a batch
    // boundary with nothing left for redelivery.
    let snapshot_every = Duration::from_secs(
        env::var("VEJAS_SNAPSHOT_SECS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(5).max(1),
    );
    let snapshot_every_acks: u64 =
        env::var("VEJAS_SNAPSHOT_ACKS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000).max(1);
    // A window whose sources go quiet closes about this long after its end:
    // once a source has sent nothing for the grace, its event time moves on
    // with the wall clock (varpulis `Program::set_idle_grace`), at every
    // batch and on the ticks of an idle unit. 0 turns it off: the unit is
    // then judged in event time alone, like a replay.
    let idle_grace = match env::var("VEJAS_IDLE_CLOSE_SECS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(60) {
        0 => None,
        secs => Some(Duration::from_secs(secs)),
    };
    let mut delay = Duration::from_secs(1);
    // Where the unit panicked, kept across its attempts: a panic unwinds
    // everything an attempt holds.
    let mut guard = PanicGuard::default();
    'outer: loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break;
        }
        let began = Instant::now();
        // A panic put on a message, and what gives that message back.
        let mut on_message = false;
        let mut give_back: Vec<bus::Keeper> = Vec::new();
        let attempt = caught(|| -> Result<Ended, String> {
            after_the_attempt_stopping(&handle.spec.name);
            let src = fs::read_to_string(&handle.spec.path).map_err(|e| e.to_string())?;
            let mut program = compile_detect(&src)?;
            if let Some(max) = detect_max_runs() {
                program.set_max_runs(max);
            }
            let mut losses = LossWatch::new(&handle.spec.name);
            let version: Arc<str> = versions::hash_content(&src).into();
            guard.begin(&version);
            let code_file: Arc<str> = relative_to(&root, &handle.spec.path).into();
            let mut sources: Vec<(String, String)> = Vec::new();
            for b in program.sources() {
                let Some(subject) = b.topic_override.clone() else {
                    return Err(format!(
                        "`.from({}, ...)` names no topic: a detect unit consumes a bus subject, \
                         write `.from({}, topic: \"{subj_root}.some.subject\")`",
                        b.connector_name, b.connector_name
                    ));
                };
                sources.push((subject, b.event_type.clone()));
            }
            // A program of timers alone consumes nothing: it has no consumer.
            let timed = program.has_timers();
            let consumes = !sources.is_empty();
            if !consumes && !timed {
                return Err("no `.from(<connector>, topic: \"...\")` declaration and no `timer()`: nothing to run".into());
            }
            let stem = handle
                .spec
                .name
                .rsplit(':')
                .next()
                .unwrap_or(&handle.spec.name)
                .to_string();
            let nc = bus::connect(&url)?;
            // before the first message: see `Bus::read_streams`
            nc.read_streams();
            let js = nc.jetstream();
            let _ = js.add_stream(&bus::StreamConfig::bus(&stream, &subj_root));
            // One durable consumer per unit over every `.from()` subject, so the
            // engine sees the bus in stream order: a sequence across two subjects
            // is judged in the order the events were published, also when a
            // backlog is replayed after a restart. (One consumer per subject
            // delivered a backlog subject by subject, and a `->` across subjects
            // broke: e2e/detect D2, backlog round.) One reader thread pulls it
            // into one channel. Stop is shared: the unit's flag plus one for
            // this attempt, so a restart never leaves a stale reader behind.
            let attempt_stop = Arc::new(AtomicBool::new(false));
            let _stop_reader = StopOnDrop(attempt_stop.clone());
            // Set while the unit waits at a message for a snapshot: the reader
            // fetches nothing meanwhile.
            let reader_waits = Arc::new(AtomicBool::new(false));
            let (tx, rx) = std::sync::mpsc::channel::<bus::Message>();
            // Why the reader ended, when it was its consumer gone.
            let gone: Arc<Mutex<Option<String>>> = Arc::default();
            let durable = reads(&handle.spec);
            let filters: Vec<String> = sources.iter().map(|(s, _)| s.clone()).collect();
            // Snapshot and resume (ADR-0031 points 4-5), for a program with state
            // to keep — sequences, windows, joins. Its latest snapshot, if it is
            // this program's, is restored and the consumer resumes at the sequence
            // after it: everything acked since then replays, and a sequence that
            // closed in that window emits again — at least once, like every unit.
            // A snapshot of another version of the program is ignored: the state
            // of one program is not the state of another. A stateless program
            // keeps no snapshot and resumes at its ack floor, as a flow does.
            // A timer's schedule is state too: a restart resumes it where it
            // was rather than from the restart.
            let stateful = timed || program_is_stateful(&program);
            // A clean stop waits for the last snapshot of this attempt, then
            // for the release of its lease: `lease`, made after this, is
            // dropped before it.
            let _owing = stateful.then(|| Owing::new(&handle.spec.name));
            // A unit with state runs on one instance at a time (ADR-0020,
            // amendment of 2026-12-10): it stands by until it holds its key
            // in VEJAS_LEASES, as a singleton source does. Two instances that
            // both fed it would each see part of its events, and most of its
            // matches would be lost. In a cluster it never runs without its
            // key; alone, with no bucket, it runs unleased and the lease
            // module says so. A stateless unit shares its consumer with the
            // other instances that run it, with no lease.
            let lease = if stateful {
                set_state(&handle, |st| {
                    st.status = "standby".into();
                    st.consumer = None;
                });
                let unit = handle.clone();
                let alive = move || RUNNING.load(Ordering::SeqCst) && !unit.stop.load(Ordering::SeqCst);
                match lease::stand_by(&js, &lease::unit_key(&handle.spec.name), "vejas", alive) {
                    Some(lease::Singleton::Leased(held)) => Some(held),
                    Some(lease::Singleton::Unleased) => None,
                    None => return Ok(Ended::Stopped),
                }
            } else {
                None
            };
            // Once the lease is lost, the unit feeds nothing more: another
            // instance may hold it, and feed the same messages.
            let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
            // taken and lost at once: it has no holding to read or keep under
            if lease_lost() {
                return Ok(Ended::LeaseLost);
            }
            // What names this holding of the lease, its own and no other's:
            // its consumer and its snapshot's object are named after it.
            let holding = lease.as_ref().map(|held| held.holding().to_string());
            let store = if stateful {
                connectors::open_state_store(&js).map(|objects| SnapshotStore {
                    objects,
                    object: connectors::snapshot_object(&handle.spec.name, holding.as_deref()),
                    lease: lease.as_ref(),
                    pruned: std::cell::Cell::new(false),
                })
            } else {
                None
            };
            if stateful && store.is_none() {
                eprintln!(
                    "[vejas] {}: no snapshot store: open sequences are lost on a crash",
                    handle.spec.name
                );
            }
            let mut resume_seq: Option<u64> = None;
            let mut restored = false;
            // The bus stream the restored snapshot's sequence is of, when the
            // snapshot says.
            let mut snapshot_stream: Option<i64> = None;
            // The timers' clock: never earlier than this, or they stall (see
            // `ClockWatch`). Read off the snapshot restored, else the start.
            let mut timers_clock: Option<varpulis_engine::DateTime<varpulis_engine::Utc>> = None;
            // The unit's snapshots, each where it stands, of every holding
            // and version: read once, without their bytes.
            let heads = match &store {
                Some(store) => connectors::snapshot_heads(&store.objects, &handle.spec.name)?,
                None => Vec::new(),
            };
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
            // Every consumer the unit read, with where each acked: those its
            // metadata names, of any holding and version, and its durable.
            // Read before any of them goes. For a unit with state, a listing
            // that fails fails the attempt, which starts again: the unit never
            // starts where it cannot tell what its readers acked. A stateless
            // unit reads its durable alone, as it did before units with state
            // took a lease, and says so: it then deletes no consumer a version
            // with state left, and where it has no durable yet, it starts
            // after the furthest snapshot alone.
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
            // A stateless unit's durable is made again with the start it has,
            // which the server cannot change: it keeps its place, and takes
            // the unit's subjects as they are now. Where there is none yet,
            // and a version with state read the stream, it starts after where
            // the unit's readers got to, not from the stream's first message:
            // the unit alerts on what came since, as the version before would
            // have. Another runtime that still runs that version stands by,
            // or has its consumer made again.
            let kept_from = if stateful || !consumes {
                None
            } else if theirs.iter().any(|c| c.name == durable) {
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
                    return Ok(Ended::LeaseLost);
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
            let mut replaying: u64 = if timed && consumes {
                js.consumer_info(&stream, &consumer).ok().and_then(|i| i["num_pending"].as_u64()).unwrap_or(0)
            } else {
                0
            };
            // Without a consumer, the channel stays open and empty: the loop
            // only waits for its timers.
            let mut _no_reader = None;
            // The reader is part of the attempt: it stops pulling, and is
            // waited for, before the attempt ends, so that no reader of the
            // unit pulls once its supervisor has exited.
            let mut _reader: Option<Joined> = None;
            if !consumes {
                _no_reader = Some(tx);
            } else {
                let sub = js
                    .pull_durable(&stream, &consumer, None)
                    .map_err(|e| format!("{consumer}: {e}"))?;
                let stop = attempt_stop.clone();
                let waits = reader_waits.clone();
                let unit = handle.clone();
                let name = handle.spec.name.clone();
                let gone = gone.clone();
                // a lost lease ends the reader: it pulls nothing more
                let lost = lease.as_ref().map(|held| held.watcher());
                let reader = thread::spawn(move || {
                    while RUNNING.load(Ordering::SeqCst)
                        && !unit.stop.load(Ordering::SeqCst)
                        && !stop.load(Ordering::SeqCst)
                        && !lost.as_ref().is_some_and(|lost| lost())
                    {
                        if waits.load(Ordering::SeqCst) {
                            thread::sleep(Duration::from_millis(100));
                            continue;
                        }
                        match sub.round() {
                            Ok(round) => {
                                let mut n = 0usize;
                                for msg in round {
                                    n += 1;
                                    // the replay of another unit's dead letter
                                    // (ADR-0015 Amendment C)
                                    if msg.replay_elsewhere(&name) {
                                        let _ = msg.ack();
                                        continue;
                                    }
                                    if tx.send(msg).is_err() {
                                        return;
                                    }
                                }
                                metrics::observe_fetch(&name, n);
                            }
                            Err(e) => {
                                // A consumer deleted, alone or with its stream,
                                // delivers nothing again: the reader ends, and
                                // the attempt with it (below).
                                if sub.gone().is_some() {
                                    *gone.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(e);
                                    return;
                                }
                                eprintln!("[vejas] {name}: pull: {e}");
                                thread::sleep(Duration::from_secs(1));
                            }
                        }
                    }
                });
                _reader = Some(Joined(attempt_stop.clone(), Some(reader)));
            }
            set_state(&handle, |st| {
                st.status = "running".into();
                st.started_at = Some(now_secs());
                st.last_error = None;
                st.consumer = consumes.then(|| consumer.clone());
            });
            if consumes {
                eprintln!(
                    "[vejas] {} (vpl, embedded engine) consuming {}",
                    handle.spec.name,
                    sources.iter().map(|(s, _)| s.as_str()).collect::<Vec<_>>().join(", ")
                );
            } else {
                eprintln!("[vejas] {} (vpl, embedded engine) running its timers", handle.spec.name);
            }
            // Snapshot bookkeeping: the highest acked stream sequence, the
            // messages left for redelivery (a snapshot must not stand for a
            // sequence with an unprocessed message below it), acks since the
            // last snapshot and when it was taken.
            // A snapshot stands for what is below the consumer's start, until
            // a message is acked; one taken after a timer fired, with no ack
            // since the start, stands for that.
            // The messages left for redelivery are known by their stream
            // sequence and stored time (`MessageMark`): a message at the
            // same sequence of a stream made again, which this attempt may
            // not have seen go, is another one.
            let (mut acked_max, mut position_known) = snapshot_base(start, first_floor, consumes);
            let mut retrying: std::collections::BTreeSet<MessageMark> = std::collections::BTreeSet::new();
            // For a unit with a store, what each letter of `retrying` takes to
            // be written again without its redelivery.
            let mut held: BTreeMap<MessageMark, HeldLetter> = BTreeMap::new();
            let mut acks_since_snapshot: u64 = 0;
            // A timer fired since the last snapshot: its schedule moved.
            let mut timers_moved = false;
            // The last `fire_due` failed and said so in `last_error`.
            let mut timers_failed = false;
            let mut clock_watch = ClockWatch::default();
            let mut last_snapshot = Instant::now();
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
            let result = (|| -> Result<Ended, String> {
                loop {
                    if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
                        // A clean stop: what is acked is in the snapshot, so a
                        // restart replays nothing. The lease is released once
                        // this attempt ends, after that snapshot: the next
                        // holder starts at once, from it.
                        if let Some(store) = &store {
                            if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "it stops")
                            {
                                guard.snapshot_at(acked_max);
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
                            if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "its lease is lost")
                            {
                                guard.snapshot_at(acked_max);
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
                                if (acks_since_snapshot > 0 || (timers_moved && position_known))
                                    && snapshot_as_it_ends(&nc, store, &handle.spec.name, &version, stream_created, &program, acked_max, retrying.len(), "its consumer is gone")
                                {
                                    guard.snapshot_at(acked_max);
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
                                && !retrying.contains(&mark)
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
                                // The last messages it wrote as dead letters for
                                // their panics came in a row, with no run passing
                                // since: the fault may be the unit's, and this
                                // message is not written too. The unit waits at it,
                                // unacked, its reader fetching nothing, until a
                                // reload starts it again with a guard of its own, or
                                // it stops (ADR-0015, Amendment E).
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
                                // the top of the loop stops, or stands by: the
                                // message is not acked, and the next start has it
                                break;
                            }
                            if panics >= PanicGuard::LIMIT {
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
                                acked_max = acked_max.max(seq);
                                position_known = true;
                                // its ack, below, is one a snapshot has to stand for
                                acks_since_snapshot += 1;
                                if store.is_some() {
                                    guard.lettered(mark, false);
                                }
                                if let (Some(store), true) = (&store, retrying.is_empty()) {
                                    match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                        Ok(()) => {
                                            acks_since_snapshot = 0;
                                            timers_moved = false;
                                            last_snapshot = Instant::now();
                                            guard.snapshot_at(acked_max);
                                        }
                                        Err(e) => eprintln!("[vejas] {}: snapshot after a dead letter: {e}", handle.spec.name),
                                    }
                                }
                                let _ = msg.ack();
                                continue;
                            }
                            // The engine panicked on this message once. A unit with
                            // state feeds it again only once a snapshot stands for
                            // every message before it: a second panic then restarts
                            // the unit from that snapshot, and none of them is fed,
                            // or alerts, again (ADR-0015, Amendment D). It is alone
                            // in its batch, and what came before it is settled.
                            // When that snapshot cannot be taken, the unit waits
                            // here, its engine as the messages before it left it.
                            // On a backoff it tries again what stands in the way:
                            // the letters the queue refused, from the bytes it
                            // holds, then the snapshot. It fetches, replays and
                            // feeds nothing meanwhile. The message is never fed a
                            // second time without that snapshot.
                            if panics > 0 {
                                if let Some(store) = &store {
                                    let mut tries: u32 = 0;
                                    let mut pause = Duration::from_secs(1);
                                    let waited = Instant::now();
                                    let before = handle.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).last_error.clone();
                                    loop {
                                        for (s, h) in std::mem::take(&mut held) {
                                            let id = letter_id(&handle.spec.name, &version, &stream, s);
                                            match letter_once(&js, &handle.spec.name, &h.subject, h.attempts, &h.err, &h.payload, &version, Some(&h.carried), h.message, &consumer, &h.envelope, &id) {
                                                Ok(stored) => {
                                                    if stored {
                                                        metrics::inc_dead_letter(&handle.spec.name);
                                                    }
                                                    // Written: a snapshot can stand for it, and the
                                                    // delivery its nak asked for is acked, not fed.
                                                    retrying.remove(&s);
                                                    guard.lettered(s, false);
                                                    acked_max = acked_max.max(s.seq);
                                                    position_known = true;
                                                    acks_since_snapshot += 1;
                                                }
                                                Err(_) => {
                                                    held.insert(s, h);
                                                }
                                            }
                                        }
                                        let blocked = if !retrying.is_empty() {
                                            Some(format!(
                                                "the dead letter queue refuses the letter of {} message(s) before it",
                                                retrying.len()
                                            ))
                                        } else if acks_since_snapshot > 0 || (timers_moved && position_known) {
                                            match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                                Ok(()) => {
                                                    acks_since_snapshot = 0;
                                                    timers_moved = false;
                                                    last_snapshot = Instant::now();
                                                    guard.snapshot_at(acked_max);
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
                                                return Ok(Ended::Stopped);
                                            }
                                            // the same once the lease is lost: no snapshot
                                            // stands here, and the next holder has it again
                                            // from the last one
                                            if lease_lost() {
                                                return Ok(Ended::LeaseLost);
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
                                    // Not an event: permanent poison. Dead-letter it
                                    // (ADR-0015), publish before ack, nak if the DLQ
                                    // write fails.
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
                                            retrying.remove(&mark);
                                            held.remove(&mark);
                                            if store.is_some() {
                                                guard.lettered(mark, false);
                                            }
                                            // acked: a snapshot can stand for it
                                            acked_max = acked_max.max(seq);
                                            position_known = true;
                                            acks_since_snapshot += 1;
                                        }
                                        Err(_) => {
                                            let _ = msg.nak();
                                            retrying.insert(mark);
                                            if store.is_some() {
                                                held.insert(mark, HeldLetter {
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
                                Err(e) => {
                                    // The engine took the event in before it failed:
                                    // delivered again, it would count twice. It is a
                                    // dead letter at once, and a replay of it is the
                                    // operator's choice.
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
                                    to_ack.push((msg, seq));
                                }
                                Ok(emits) => {
                                    // a run passed: no dead letter in a row stands
                                    guard.message.ran();
                                    let first = outbox.held();
                                    let (subjects, parked) = match hold_alerts(&mut outbox, &emits, &subj_root, &stem, &carried) {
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
                        let processed_at = Instant::now();
                        // Publish before ack, one round-trip per batch (ADR-0002).
                        let confirmed = confirm_alerts(&mut outbox, &js, &handle.spec.name, &version, |index| {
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
                            retrying.remove(&mark);
                            held.remove(&mark);
                            acked_max = acked_max.max(*seq);
                            // a sequence acked is a position a snapshot can stand for
                            position_known = true;
                        }
                        acks_since_snapshot += to_ack.len() as u64;
                        metrics::observe_round(
                            &handle.spec.name,
                            0.0,
                            (processed_at - round_t0).as_secs_f64(),
                            processed_at.elapsed().as_secs_f64(),
                        );
                        if let Some(store) = &store {
                            if snapshot_due(
                                acks_since_snapshot > 0 || (timers_moved && position_known),
                                acks_since_snapshot,
                                !retrying.is_empty(),
                                last_snapshot.elapsed(),
                                snapshot_every_acks,
                                snapshot_every,
                            ) {
                                match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                    Ok(()) => {
                                        acks_since_snapshot = 0;
                                        timers_moved = false;
                                        last_snapshot = Instant::now();
                                        guard.snapshot_at(acked_max);
                                    }
                                    Err(e) => eprintln!(
                                        "[vejas] {}: snapshot: {e} (the next batch tries again)",
                                        handle.spec.name
                                    ),
                                }
                            }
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
                            timers_moved = true;
                            losses.report(&handle.spec.name, &program, &js, &subj_root);
                            if let Some(store) = &store {
                                if snapshot_due(
                                    position_known,
                                    acks_since_snapshot,
                                    !retrying.is_empty(),
                                    last_snapshot.elapsed(),
                                    snapshot_every_acks,
                                    snapshot_every,
                                ) {
                                    match snapshot_unit(store, &handle.spec.name, &version, stream_created, &program, acked_max) {
                                        Ok(()) => {
                                            acks_since_snapshot = 0;
                                            timers_moved = false;
                                            last_snapshot = Instant::now();
                                            guard.snapshot_at(acked_max);
                                        }
                                        Err(e) => eprintln!("[vejas] {}: snapshot: {e} (the next timer tries again)", handle.spec.name),
                                    }
                                }
                            }
                        }
                    }
                }
            })();
            result
        });
        let failure = match attempt {
            Ok(Ok(Ended::Stopped)) => break 'outer,
            // no restart and no pause: the next attempt stands by
            Ok(Ok(Ended::LeaseLost)) => {
                set_state(&handle, |st| {
                    st.status = "standby".into();
                    st.consumer = None;
                });
                delay = Duration::from_secs(1);
                continue 'outer;
            }
            Ok(Err(e)) => {
                eprintln!("[vejas] {}: {e}", handle.spec.name);
                e
            }
            Err(text) => {
                // The guard reads what the engine was taking in: the next
                // attempt feeds that message once more, or dead-letters it,
                // or drops the snapshot.
                metrics::inc_detect_panic(&handle.spec.name);
                let blame = guard.panicked(&text);
                on_message = matches!(blame, Blame::Message { panics, .. } if (1..=MessageGuard::LIMIT).contains(&panics));
                give_back = guard.message.give_back();
                eprintln!("[vejas] {}: {}", handle.spec.name, blame.said(&text));
                format!("panic: {text}")
            }
        };
        set_state(&handle, |st| {
            st.status = "restarting".into();
            st.restarts += 1;
            st.last_error = Some(failure);
        });
        // a batch the bus did not confirm starts the unit again: one
        // that ran a while since its last start starts again soon
        if began.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        // A panic put on a message starts the unit again after a second,
        // with no backoff: the guard bounds its restarts, two for each
        // message. The message in hand goes back to the bus a second after
        // the failure, whatever the pause, and comes back at once rather
        // than after its ack wait (`pause_after`).
        pause_after(&handle, on_message, &mut delay, give_back);
    }
    set_state(&handle, |st| {
        st.status = "stopped".into();
    });
}

/// What one program of a detect unit has lost without an error, each kind
/// the engine counts (`LossCounters`: a run never opened at the cap, a run
/// evicted, an event a filter could not judge, a timer period skipped because
/// the unit fired late, an evaluation cut at the call-depth limit, a value an
/// emit or an aggregate left out, an event with no usable time, an event
/// whose unreadable time took its message's record time, an event dropped
/// for coming late, a stream a start made begin again, a step a sequence's
/// run did not take because it was stamped before the run's latest event),
/// handed to `/metrics` and `/topology` as deltas, kind by kind through
/// `LossCounters::iter`: two programs of the same unit may
/// overlap for a moment across a reload, and each adds only what it lost
/// itself. Every loss but those of `metrics::COUNTED_ONLY` is also said on
/// the log and as a `losses` event on `<root>.flow.events`: the first, then
/// at most one a minute, and the last one held back is said once the minute
/// has passed.
pub(crate) struct LossWatch {
    last: metrics::Losses,
    flush_at: Option<Instant>,
}

impl LossWatch {
    fn new(unit: &str) -> Self {
        metrics::declare_detect(unit);
        LossWatch { last: metrics::Losses::default(), flush_at: None }
    }

    /// Cheap when nothing moved: one compare of the counters, no lock. A
    /// `Program` does not reload, so its `streams_reset` stays 0: the unit
    /// counts its own (`LossWatch::reset`).
    fn report(&mut self, unit: &str, program: &varpulis_engine::Program, js: &bus::JetStream, subj_root: &str) {
        let cur = program.losses();
        let said = if cur != self.last {
            let delta = cur.zip_with(self.last, u64::saturating_sub);
            self.last = cur;
            metrics::add_losses(unit, delta)
        } else if self.flush_at.is_some_and(|t| Instant::now() >= t) {
            metrics::flush_losses(unit)
        } else {
            return;
        };
        self.news(unit, said, js, subj_root);
    }

    /// `streams` streams start again without what they held: the unit
    /// dropped a snapshot of another version of its program, or one whose
    /// restore panicked twice (`PanicGuard`). Or the unit found the bus
    /// stream made again since its snapshot, counted once: it keeps its
    /// state and reads the new stream from its first message, past what the
    /// old one held after the snapshot.
    fn reset(&mut self, unit: &str, streams: u64, js: &bus::JetStream, subj_root: &str) {
        let mut delta = metrics::Losses::default();
        delta.streams_reset = streams;
        let said = metrics::add_losses(unit, delta);
        self.news(unit, said, js, subj_root);
    }

    fn news(&mut self, unit: &str, said: metrics::LossNews, js: &bus::JetStream, subj_root: &str) {
        self.flush_at = match said {
            metrics::LossNews::Say(total) => {
                say_losses(unit, total, js, subj_root);
                None
            }
            metrics::LossNews::Later(at) => Some(at),
            metrics::LossNews::Quiet => None,
        };
    }
}

pub(crate) fn say_losses(unit: &str, total: metrics::Losses, js: &bus::JetStream, subj_root: &str) {
    eprintln!("[vejas] {unit}: {}", losses_line(&total));
    let body = serde_json::to_vec(&losses_event(unit, &total)).unwrap_or_default();
    if let Err(e) = js.publish(&format!("{subj_root}.flow.events"), body) {
        eprintln!("[vejas] {unit}: losses event not published: {e}");
    }
}

/// The `losses` event of a unit on `<root>.flow.events`: each kind the engine
/// counts, with its total, zeros included.
pub(crate) fn losses_event(unit: &str, total: &metrics::Losses) -> Value {
    let mut event = json!({ "transition": "losses", "ts": now_secs(), "unit": unit });
    for (kind, n) in total.iter() {
        event[kind] = json!(n);
    }
    event
}

/// A unit's losses as `/topology` shows them: each kind the engine counts,
/// with its total, zeros included.
pub(crate) fn losses_json(total: &metrics::Losses) -> Value {
    total.iter().map(|(kind, n)| (kind.to_string(), json!(n))).collect()
}

/// The log line of a unit's losses: each kind it lost any of, with its total.
pub(crate) fn losses_line(total: &metrics::Losses) -> String {
    let kinds: Vec<String> = total.iter().filter(|(_, n)| *n > 0).map(|(kind, n)| format!("{kind}={n}")).collect();
    format!(
        "the engine lost without an error, since start: {} (see vejas_detect_losses_total)",
        kinds.join(" ")
    )
}

/// The streams a snapshot holds the state of: each one with a sequence, a
/// window or a join, listed whether it holds anything or not. `None` when the
/// snapshot is not JSON.
pub(crate) fn stateful_streams(state: &[u8]) -> Option<std::collections::BTreeSet<String>> {
    let v = serde_json::from_slice::<serde_json::Value>(state).ok()?;
    Some(
        ["sase_states", "window_states", "join_states"]
            .iter()
            .filter_map(|k| v.get(k).and_then(|m| m.as_object()))
            .flat_map(|m| m.keys().cloned())
            .collect(),
    )
}

/// How many streams start again without what they held when a unit drops
/// `old`, a snapshot of another version of its program: each stream that
/// `program`, the new version, keeps state for and `old` held the state of.
/// A stream the new version no longer declares is not counted, as the engine
/// counts a reload. A snapshot that is not JSON counts every stream the new
/// version keeps state for.
pub(crate) fn reset_streams(old: &[u8], program: &varpulis_engine::Program) -> u64 {
    let new = program.snapshot().ok().and_then(|s| stateful_streams(&s)).unwrap_or_default();
    match stateful_streams(old) {
        Some(old) => new.intersection(&old).count() as u64,
        None => new.len() as u64,
    }
}

/// `VEJAS_DETECT_MAX_RUNS`: how many runs a pattern of a detect unit keeps
/// open at once (per partition for a partitioned one). Unset, the engine's
/// default (10 000) holds. Past it, new runs are not opened and are counted
/// as `runs_dropped`. A value that is not a positive number is said once and
/// ignored.
pub(crate) fn detect_max_runs() -> Option<usize> {
    static SAID: AtomicBool = AtomicBool::new(false);
    let raw = env::var("VEJAS_DETECT_MAX_RUNS").ok()?;
    match raw.trim().parse::<usize>() {
        Ok(n) if n > 0 => Some(n),
        _ => {
            if !SAID.swap(true, Ordering::Relaxed) {
                eprintln!("[vejas] VEJAS_DETECT_MAX_RUNS={raw:?} is not a positive number: the engine's default holds");
            }
            None
        }
    }
}

/// How a detect unit's VPL is compiled: its `timer()`s run on the wall clock,
/// which the host owns and drives with `fire_due` (see `supervise_detect`).
pub(crate) fn detect_options() -> varpulis_engine::CompileOptions {
    varpulis_engine::CompileOptions::new().timer_clock(varpulis_engine::TimerClock::Host)
}

/// Compile a detect unit's VPL as the unit runs it.
pub(crate) fn compile_detect(src: &str) -> Result<varpulis_engine::Program, String> {
    varpulis_engine::Program::compile_with(src, &detect_options()).map_err(|e| e.to_string())
}

/// The verdict a detect unit would give its VPL at load (`vpl-check`, the MCP
/// `vejas_vpl_check`): the same options, so a `timer()` validates as it runs.
/// A program the engine takes comes with its warnings, one text each as the
/// engine writes it (`line:col: warning[CODE] message`, then its hint).
pub(crate) fn check_detect(src: &str) -> Result<Vec<String>, String> {
    varpulis_engine::Program::check_with(src, &detect_options()).map_err(|e| e.to_string())
}

/// Whether the program has state worth a snapshot: a sequence, a window or a
/// join. Read off a snapshot of the freshly compiled program: the engine lists
/// every such operator in it, with or without anything in flight. A snapshot
/// that is not JSON is taken as stateful.
pub(crate) fn program_is_stateful(program: &varpulis_engine::Program) -> bool {
    let Ok(bytes) = program.snapshot() else {
        return true;
    };
    stateful_streams(&bytes).map_or(true, |streams| !streams.is_empty())
}

/// How an attempt of a detect unit ended, when it ended without an error.
pub(crate) enum Ended {
    /// Asked to stop: the unit was removed or changed, or the process stops.
    Stopped,
    /// Its lease was lost: it stands by again, with no restart counted.
    LeaseLost,
}

/// Where an attempt of a detect unit keeps its snapshots: the store, and the
/// object of its holding of the lease, or of its name alone when it runs
/// unleased (`connectors::snapshot_object`).
pub(crate) struct SnapshotStore<'a> {
    objects: bus::Objects,
    object: String,
    /// The attempt's lease; none when it runs unleased, and then it deletes
    /// no snapshot.
    lease: Option<&'a lease::Lease>,
    /// The unit's snapshots behind the first this attempt stored are
    /// deleted (`connectors::snapshot_prune`).
    pruned: std::cell::Cell<bool>,
}

/// Take the unit's snapshot standing for stream sequence `seq` of the bus
/// stream `stream_created` names, and store it under the object of the
/// attempt's holding. Once the first is stored, those that stand behind it
/// go, of any holding and version, which no start restores again, once a
/// renewal says the attempt still holds its lease: once an attempt, as what
/// stands behind one a holder stored stays behind those that follow.
pub(crate) fn snapshot_unit(
    store: &SnapshotStore,
    unit: &str,
    version: &str,
    stream_created: Option<i64>,
    program: &varpulis_engine::Program,
    seq: u64,
) -> Result<(), String> {
    #[cfg(feature = "test-faults")]
    faults::snapshot()?;
    let t0 = Instant::now();
    let state = program.snapshot().map_err(|e| e.to_string())?;
    let bytes = state.len();
    let snap = connectors::Snapshot {
        version: version.to_string(),
        seq,
        taken_at: now_secs(),
        stream_created,
        state,
    };
    connectors::snapshot_put(&store.objects, &store.object, &snap)?;
    metrics::observe_snapshot(unit, seq, bytes, t0.elapsed().as_secs_f64());
    if !store.pruned.get() {
        let fence = || store.lease.is_some_and(|held| held.fence());
        let fence: Option<&dyn Fn() -> bool> = store.lease.map(|_| &fence as &dyn Fn() -> bool);
        match connectors::snapshot_prune(&store.objects, unit, &store.object, &snap, fence) {
            Ok(_) => store.pruned.set(true),
            Err(e) => eprintln!("[vejas] {unit}: {e} (its next snapshot tries again)"),
        }
    }
    Ok(())
}

/// The consumer a detect unit reads under the holding `holding` of its lease
/// (`lease::Lease::holding`), from its `durable`: `detect_seq` reads
/// `detect-seq-41-9f3a2c1b0e7d6a54`. No durable begins `detect-`, as every
/// detect unit's name begins `detect:`, and no two holdings have the same
/// name: it is never another holding's, nor another unit's, under a lease or
/// not.
pub(crate) fn holding_consumer(durable: &str, holding: &str) -> String {
    format!("detect-{}-{holding}", durable.strip_prefix("detect_").unwrap_or(durable))
}

/// One of the consumers of the bus stream a detect unit read.
pub(crate) struct UnitConsumer {
    pub(crate) name: String,
    /// The holding of the lease it was read under (`vejas_term`); none for
    /// the unit's durable, read unleased.
    pub(crate) holding: Option<String>,
    /// The stream sequence it acked everything up to (`bus::consumer_floor`).
    pub(crate) floor: u64,
    /// When the server made it.
    created: Option<std::time::SystemTime>,
}

/// Of the consumers `all` describes (`JetStream::consumers`), `unit`'s: those
/// whose metadata name it, of any holding, and `durable` unless its metadata
/// names another unit. The one made last first.
pub(crate) fn unit_consumers(all: &[Value], unit: &str, durable: &str) -> Vec<UnitConsumer> {
    let mut owned: Vec<UnitConsumer> = all
        .iter()
        .filter_map(|c| {
            let name = c["name"].as_str()?;
            let metadata = &c["config"]["metadata"];
            let ours = match metadata["vejas_unit"].as_str() {
                Some(of) => of == unit,
                None => name == durable,
            };
            ours.then(|| UnitConsumer {
                name: name.to_string(),
                holding: metadata["vejas_term"].as_str().map(str::to_string),
                floor: bus::consumer_floor(c),
                created: bus::consumer_created(c),
            })
        })
        .collect();
    owned.sort_by(|a, b| (b.created, &b.name).cmp(&(a.created, &a.name)));
    owned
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
