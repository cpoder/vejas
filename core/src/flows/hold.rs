//! The hold: a flow waits for a system that is down.

use super::*;

/// What a flow needs to hold a message and run it again (ADR-0040).
pub(crate) struct Holding<'a> {
    pub(crate) handle: &'a Handle,
    pub(crate) prog: &'a vjs::Program,
    pub(crate) event: &'a Value,
    pub(crate) engine: &'a mut vjs::Engine,
    pub(crate) batch: &'a mut bus::Batch,
    pub(crate) carried: &'a trace::Context,
    pub(crate) msg: &'a bus::Message,
    pub(crate) js: &'a bus::JetStream,
    pub(crate) stream: &'a str,
    pub(crate) durable: &'a str,
    pub(crate) subj_root: &'a str,
    pub(crate) emitting: &'a Emitting<'a>,
    pub(crate) traced: bool,
    /// The hold's generation once the flow is held, 0 while it tries in hand.
    pub(crate) generation: u64,
    /// The flow's guard, and the held message as it tells it: the message is
    /// in hand while it runs again, and only then (ADR-0015, Amendment E).
    pub(crate) guard: &'a mut MessageGuard,
    pub(crate) mark: MessageMark,
}

/// What became of a message a flow held (ADR-0040).
pub(crate) enum Held {
    /// The run that ended the hold: it passed, or it failed. `ended`: no later
    /// try changes its failure, so its catch has run or it is a dead letter
    /// now. Otherwise the failure takes today's path (a secret store that did
    /// not answer keeps the pace of deliveries).
    Ran {
        outcome: Result<vjs::Ctx, String>,
        steps: Option<vjs::Steps>,
        failure: Option<connectors::answer::Failure>,
        ended: bool,
        note: HoldNote,
    },
    /// The runtime or the flow stops: the message goes back to the bus now.
    Stopped,
}

/// What the trace record says of a hold: the service, how long the message
/// was in hand, its runs and the probes.
pub(crate) struct HoldNote {
    service: String,
    millis: u64,
    tries: i64,
    probes: u64,
}

impl HoldNote {
    pub(crate) fn on(&self, span: metrics::Span) -> metrics::Span {
        span.attr("vejas.hold.service", self.service.clone())
            .attr("vejas.hold.ms", self.millis)
            .attr("vejas.hold.tries", self.tries)
            .attr("vejas.hold.probes", self.probes)
    }
}

/// Why a held flow's wait ended.
pub(crate) enum Woken {
    Due,
    Stop,
    Release,
    ProbeNow,
}

/// Keeps a message in progress for as long as the flow holds it in hand
/// (ADR-0040): from its first failure until it is settled, through its runs,
/// its probes and their calls, each up to `TIMEOUT_MS`. A thread of its own
/// tells the bus every third of the `ack_wait`, so that no other instance is
/// given the message meanwhile. Dropped, it stops, before the message is
/// acked or given back.
pub(crate) struct InHand {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl InHand {
    pub(crate) fn keep(msg: &bus::Message) -> InHand {
        let keeper = msg.keeper();
        let wait = connectors::ack_wait();
        let wait = if wait.is_zero() { Duration::from_secs(30) } else { wait };
        let every = (wait / 3).max(Duration::from_millis(200));
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = thread::spawn(move || {
            let mut last: Option<Instant> = None;
            while !stopped.load(Ordering::SeqCst) {
                if last.is_none_or(|at| at.elapsed() >= every) {
                    let _ = keeper.in_progress();
                    last = Some(Instant::now());
                }
                thread::sleep(Duration::from_millis(50));
            }
        });
        InHand { stop, thread: Some(thread) }
    }
}

impl Drop for InHand {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Wait `pause` with the message in hand (`InHand` keeps it in progress). A
/// stop ends the wait at once; once the flow is held, so do a release and a
/// probe a person asked for.
pub(crate) fn hold_wait(h: &Holding, pause: Duration) -> Woken {
    let held = h.generation != 0;
    let until = Instant::now() + pause;
    loop {
        if !RUNNING.load(Ordering::SeqCst) || h.handle.stop.load(Ordering::SeqCst) {
            return Woken::Stop;
        }
        if held && h.handle.release.take(h.generation) {
            return Woken::Release;
        }
        if held && h.handle.probe_now.take(h.generation) {
            return Woken::ProbeNow;
        }
        let now = Instant::now();
        if now >= until {
            return Woken::Due;
        }
        thread::sleep((until - now).min(Duration::from_millis(100)));
    }
}

/// Run the held message again: its outcome, its steps, and the failure it
/// took, if it failed. A rerun is no delivery: a failure the hold does not
/// take (a service that says dead-letter, a secret store that did not
/// answer) counts the message's real deliveries for its catch.
pub(crate) fn run_again(
    h: &mut Holding,
) -> (Result<vjs::Ctx, String>, Option<vjs::Steps>, Option<connectors::answer::Failure>) {
    h.guard.take(h.mark, Some(h.msg.keeper()));
    h.engine.record_steps(record::on());
    h.engine.delivered(Some(h.msg.delivery().map(|d| d.delivered).unwrap_or(1)));
    let outcome = run_into(h.prog, h.event, h.engine, h.batch, h.carried, h.emitting);
    if h.traced {
        for invoked in h.engine.take_spans() {
            metrics::span(invoke_span(&h.handle.spec.name, invoked));
        }
    }
    let steps = h.engine.take_steps();
    let failure = if outcome.is_err() { h.engine.take_failure() } else { None };
    h.guard.put_down();
    (outcome, steps, failure)
}

/// Announce a hold's transition on `<root>.flow.events`, as dead letters are
/// on `<root>.dlq.events`: an ordinary subject a flow or a sink can page
/// someone from. It holds what the runtime wrote itself, never the payload.
pub(crate) fn hold_event(h: &Holding, transition: &str, service: &str, since: u64, probes: u64, status: Option<u16>) {
    let now = now_secs();
    let event = json!({
        "transition": transition, "ts": now, "unit": h.handle.spec.name,
        "service": service, "subject": h.msg.subject, "since": since,
        "held_secs": now.saturating_sub(since), "probes": probes, "status": status,
        "trace_id": format!("{:032x}", h.carried.trace_id),
    });
    let subject = format!("{}.flow.events", h.subj_root);
    let body = serde_json::to_vec(&event).unwrap_or_default();
    if let Err(e) = h.js.publish_traced(&subject, body, h.carried) {
        eprintln!("[vejas] {}: {transition} event not published: {e}", h.handle.spec.name);
    }
}

/// The flow's state while it holds: what `/topology` and `vejas_topology` say.
#[allow(clippy::too_many_arguments)]
pub(crate) fn hold_state(h: &Holding, service: &str, since: u64, error: &str, status: Option<u16>, tries: i64, probes: u64, next: Duration) {
    let behind = h
        .js
        .consumer_info(h.stream, h.durable)
        .ok()
        .and_then(|info| info["num_pending"].as_u64());
    let hold = json!({
        "service": service, "since": since, "last_error": error, "status": status,
        "tries": tries, "probes": probes, "next_probe_at": now_secs() + next.as_secs(),
        "behind": behind, "subject": h.msg.subject, "generation": h.generation,
    });
    set_state(h.handle, |st| {
        st.status = "held".into();
        st.hold = Some(hold);
        st.last_error = Some(error.to_string());
    });
}

/// The hold is over: the flow runs again.
pub(crate) fn hold_over(h: &Holding, service: &str) {
    metrics::set_held(&h.handle.spec.name, service, false);
    set_state(h.handle, |st| {
        st.status = "running".into();
        st.hold = None;
    });
}

/// Hold the message a run failed on because the system of `first.service`
/// did not answer (ADR-0040, point 2). The run is tried again in hand,
/// `DELAY_MS` apart, up to `ATTEMPTS` runs, with nothing announced. Then the
/// flow is held: it says so, and probes, after `DELAY_MS` and twice as long
/// each time up to `PROBE_MAX_MS`, the service that failed last: its
/// `HEALTH_URL` when it has one, the run itself otherwise. Probes are not
/// deliveries. The hold ends with the run that passes, a failure no later try
/// changes, a release, or a stop.
pub(crate) fn hold(h: &mut Holding, first: connectors::answer::Failure, error: String) -> Held {
    let connectors::answer::WhenDown::Hold(mut probe) = first.down.clone() else {
        // only a holding service's failure comes here
        return Held::Ran { outcome: Err(error), steps: None, failure: Some(first), ended: false, note: HoldNote { service: String::new(), millis: 0, tries: 1, probes: 0 } };
    };
    // The hold's waits, its probes and what it says are not the message's:
    // a panic there is put down to none. Its runs are (`run_again`).
    h.guard.put_down();
    let mut service = first.service.clone();
    let delay = first.delay.max(Duration::from_millis(1));
    let attempts = first.attempts.max(1);
    let started = Instant::now();
    let since = now_secs();
    let mut tries: i64 = 1;
    let mut probes: u64 = 0;
    let mut last = (error, first);
    let note = |service: &str, tries: i64, probes: u64| HoldNote {
        service: service.to_string(),
        millis: started.elapsed().as_millis() as u64,
        tries,
        probes,
    };
    // 1. In hand: a blip costs a delay and nothing else.
    while tries < attempts {
        if let Woken::Stop = hold_wait(h, delay) {
            return Held::Stopped;
        }
        tries += 1;
        let (outcome, steps, failure) = run_again(h);
        match failure {
            Some(f) if outcome.is_err() && f.holds() => {
                service = f.service.clone();
                last = (outcome.err().unwrap_or_default(), f);
            }
            failure => {
                let ended = failure.as_ref().is_none_or(|f| !f.retry);
                return Held::Ran { outcome, steps, failure, ended, note: note(&service, tries, probes) };
            }
        }
    }
    // 2. Held: said, and probed until the system answers.
    if let connectors::answer::WhenDown::Hold(p) = &last.1.down {
        probe = p.clone();
    }
    h.generation = (h.handle.holds.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff;
    eprintln!("[vejas] {}: held while {service} is down: {}", h.handle.spec.name, last.0);
    metrics::set_held(&h.handle.spec.name, &service, true);
    hold_event(h, "held", &service, since, probes, last.1.status);
    record_trace(&h.handle.spec.name, &h.msg.subject, false,
        Some(format!("{}, held while {service} is down", last.0)),
        vec![], String::new(), Some(h.event.clone()), None, h.msg.delivery());
    let mut pause = delay.min(probe.max);
    loop {
        hold_state(h, &service, since, &last.0, last.1.status, tries, probes, pause);
        match hold_wait(h, pause) {
            Woken::Stop => {
                hold_event(h, "stopped", &service, since, probes, last.1.status);
                hold_over(h, &service);
                return Held::Stopped;
            }
            Woken::Release => {
                // The held service answers with the failure it gave, and no
                // call is made to it: the catch takes it now, or the message
                // is a dead letter. Calls before it in the flow are made again.
                h.engine.releasing(Some(last.1.clone()));
                tries += 1;
                let (outcome, steps, failure) = run_again(h);
                h.engine.releasing(None);
                hold_event(h, "released", &service, since, probes, last.1.status);
                hold_over(h, &service);
                return Held::Ran { outcome, steps, failure, ended: true, note: note(&service, tries, probes) };
            }
            Woken::Due | Woken::ProbeNow => {}
        }
        probes += 1;
        metrics::inc_probe(&h.handle.spec.name);
        if probe.has_health() {
            if let Err(e) = probe.ask() {
                last.0 = format!("{service}: {e}");
                pause = (pause * 2).min(probe.max);
                continue;
            }
        }
        tries += 1;
        let (outcome, steps, failure) = run_again(h);
        match failure {
            Some(f) if outcome.is_err() && f.holds() => {
                if f.service != service {
                    // another system it calls is down now: probe that one
                    metrics::set_held(&h.handle.spec.name, &service, false);
                    service = f.service.clone();
                    metrics::set_held(&h.handle.spec.name, &service, true);
                }
                let moved = f.service != last.1.service;
                if let connectors::answer::WhenDown::Hold(p) = &f.down {
                    probe = p.clone();
                }
                pause = if moved {
                    // a new system down: its probes start again from its delay
                    f.delay.max(Duration::from_millis(1)).min(probe.max)
                } else {
                    (pause * 2).min(probe.max)
                };
                last = (outcome.err().unwrap_or_default(), f);
            }
            failure => {
                let ended = failure.as_ref().is_none_or(|f| !f.retry);
                // A failure no later try changes ends the hold too: its catch
                // has run, or the message is a dead letter, not resumed.
                let (transition, status) = if ended && outcome.is_err() {
                    ("failed", failure.as_ref().and_then(|f| f.status))
                } else {
                    ("resumed", None)
                };
                hold_event(h, transition, &service, since, probes, status);
                hold_over(h, &service);
                eprintln!("[vejas] {}: {service} answers again, {transition}", h.handle.spec.name);
                return Held::Ran { outcome, steps, failure, ended, note: note(&service, tries, probes) };
            }
        }
    }
}

/// One message at a time on the flow's durable from now on (ADR-0040, point
/// 3), while it holds one: the server delivers no new message of the durable
/// while that one is unacked. The messages the flow gives back are delivered
/// again whatever `max_ack_pending` says, to any instance, and another
/// instance that starts reading the flow gives the durable the server's
/// default back. Should the update fail, the delay after which the messages
/// the flow gives back come back: an ack wait, not at once into a pull.
pub(crate) fn one_at_a_time_now(
    js: &bus::JetStream,
    stream: &str,
    durable: &str,
    source: &[String],
    one_at_a_time: &mut bool,
    name: &str,
) -> Option<Duration> {
    if *one_at_a_time {
        return None;
    }
    match js.create_pull_consumer_with(stream, durable, source, connectors::ack_wait(), None, Some(1)) {
        Ok(_) => {
            *one_at_a_time = true;
            None
        }
        Err(e) => {
            eprintln!("[vejas] {name}: one message at a time not set on {durable}: {e}");
            Some(connectors::ack_wait().max(Duration::from_secs(1)))
        }
    }
}

/// Hold the message at `seq`, which the flow failed on twice after writing
/// the [`MessageGuard::IN_A_ROW`] before it as dead letters (ADR-0015,
/// Amendment E). The caller keeps it in progress. The flow says it holds,
/// in its status and its `hold`, and waits for a stop (a reload, or the
/// runtime's) or a person's release (ADR-0040, point 5): true for a release.
/// A probe asked for is taken, and probes nothing.
pub(crate) fn hold_in_a_row(
    handle: &Handle,
    msg: &bus::Message,
    seq: u64,
    js: &bus::JetStream,
    stream: &str,
    durable: &str,
    subj_root: &str,
) -> bool {
    let name = &handle.spec.name;
    let generation = (handle.holds.fetch_add(1, Ordering::SeqCst) + 1) & 0xffff_ffff;
    let since = now_secs();
    let said = format!(
        "stream seq {seq}: the last {} messages the flow took in failed in a row, twice each, and are dead letters, \
         with no run passing since: the fault may be the flow's, or a service's it calls, not the messages'. The \
         flow holds this one, which failed twice too, and the messages after it, until a reload, or a release that \
         makes it a dead letter too",
        MessageGuard::IN_A_ROW
    );
    eprintln!("[vejas] {name}: {said}");
    metrics::inc_breaker_trip(name);
    let behind = js.consumer_info(stream, durable).ok().and_then(|info| info["num_pending"].as_u64());
    let hold = json!({
        "since": since, "last_error": said, "subject": msg.subject, "stream_seq": seq,
        "in_a_row": MessageGuard::IN_A_ROW, "behind": behind, "generation": generation, "service": Value::Null,
    });
    set_state(handle, |st| {
        st.status = "held".into();
        st.last_error = Some(said.clone());
        st.hold = Some(hold);
    });
    // seen as an ADR-0040 hold is (point 4): the gauge, and the event
    metrics::set_held(name, "", true);
    in_a_row_event(js, subj_root, name, "held", msg, seq, since);
    let released = loop {
        if !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst) {
            break false;
        }
        if handle.release.take(generation) {
            break true;
        }
        if handle.probe_now.take(generation) {
            eprintln!("[vejas] {name}: stream seq {seq}: a probe asked for: the hold waits on no system, nothing to probe");
        }
        thread::sleep(Duration::from_millis(100));
    };
    set_state(handle, |st| {
        st.hold = None;
        if released {
            st.status = "running".into();
        }
    });
    in_a_row_event(js, subj_root, name, if released { "released" } else { "stopped" }, msg, seq, since);
    metrics::set_held(name, "", false);
    if released {
        eprintln!("[vejas] {name}: stream seq {seq}: released: it is a dead letter, and the flow goes on");
    }
    released
}

/// Announce on `<root>.flow.events` that a unit stopped at the message at
/// `seq` after the dead letters in a row before it (ADR-0015, Amendment E),
/// as an ADR-0040 hold is announced (point 4): `held` as it stops, then
/// `released` or `stopped` as that ends. No system is down: `service` is
/// null, and `in_a_row` says why. It holds what the runtime wrote itself,
/// never the payload.
pub(crate) fn in_a_row_event(js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str, msg: &bus::Message, seq: u64, since: u64) {
    let now = now_secs();
    let carried = trace::Hop::begin(trace::of(msg)).context();
    let event = json!({
        "transition": transition, "ts": now, "unit": unit, "service": Value::Null,
        "subject": msg.subject, "stream_seq": seq, "in_a_row": MessageGuard::IN_A_ROW,
        "since": since, "held_secs": now.saturating_sub(since), "probes": 0, "status": Value::Null,
        "trace_id": format!("{:032x}", carried.trace_id),
    });
    let subject = format!("{subj_root}.flow.events");
    let body = serde_json::to_vec(&event).unwrap_or_default();
    if let Err(e) = js.publish_traced(&subject, body, &carried) {
        eprintln!("[vejas] {unit}: {transition} event not published: {e}");
    }
}
