//! The hold: a flow waits for a system that is down. The waiting itself, and
//! what is seen of it, are the connector crate's, which a sink shares
//! (`vejas_connector::hold`).

use vejas_connector::clock::Moment;
use vejas_connector::hold::{Again, Down, Held, Hold, Holder, InHand, On, Over, Try, Woken};

use super::*;

/// What a flow needs to run a message again while it holds it (ADR-0040): the
/// tries of [`vejas_connector::hold::hold`].
pub(crate) struct Holding<'a> {
    pub(crate) unit: &'a str,
    pub(crate) prog: &'a vjs::Program,
    pub(crate) event: &'a Value,
    pub(crate) engine: &'a mut vjs::Engine,
    pub(crate) batch: &'a mut bus::Batch,
    pub(crate) carried: &'a trace::Context,
    pub(crate) msg: &'a bus::Message,
    pub(crate) emitting: &'a Emitting<'a>,
    pub(crate) traced: bool,
    /// The flow's guard, and the held message as it tells it: the message is
    /// in hand while it runs again, and only then (ADR-0015, Amendment E).
    /// The hold's waits, its probes and what it says are not the message's:
    /// a panic there is put down to none.
    pub(crate) guard: &'a mut MessageGuard,
    pub(crate) mark: MessageMark,
    /// The failure it holds on: what the held service answers with once a
    /// person releases the message.
    pub(crate) last: connectors::answer::Failure,
}

/// The run that ended a hold: it passed, or it failed.
pub(crate) struct Rerun {
    pub(crate) outcome: Result<vjs::Ctx, String>,
    pub(crate) steps: Option<vjs::Steps>,
    pub(crate) failure: Option<connectors::answer::Failure>,
    /// No later try changes its failure, so its catch has run or it is a dead
    /// letter now. Otherwise the failure takes the path of deliveries (a
    /// secret store that did not answer keeps their pace).
    pub(crate) ended: bool,
}

impl Holding<'_> {
    /// Run the held message again. A rerun is no delivery: a failure the hold
    /// does not take (a service that says dead-letter, a secret store that
    /// did not answer) counts the message's real deliveries for its catch.
    fn run(&mut self) -> Rerun {
        // Held on a refused credential: the declarations read their secrets
        // again, as between two messages.
        if matches!(self.last.status, Some(401 | 407)) {
            self.engine.refresh(SERVICES_FRESH);
        }
        self.guard.take(self.mark, Some(self.msg.keeper()));
        self.engine.record_steps(record::on());
        self.engine.delivered(Some(self.msg.delivery().map(|d| d.delivered).unwrap_or(1)));
        let outcome = run_into(self.prog, self.event, self.engine, self.batch, self.carried, self.emitting);
        if self.traced {
            for invoked in self.engine.take_spans() {
                metrics::span(invoke_span(self.unit, invoked));
            }
        }
        let steps = self.engine.take_steps();
        let failure = if outcome.is_err() { self.engine.take_failure() } else { None };
        self.guard.put_down();
        let ended = failure.as_ref().is_none_or(|f| !f.retry);
        Rerun { outcome, steps, failure, ended }
    }
}

impl Again for Holding<'_> {
    type End = Rerun;

    fn again(&mut self, _: Try) -> Result<Over<Rerun>, Down> {
        let ran = self.run();
        if let (Err(why), Some(failure)) = (&ran.outcome, &ran.failure) {
            if let Some(down) = failure.down(why) {
                self.last = failure.clone();
                return Err(down);
            }
        }
        // A failure no later try changes ends the hold too: its catch has
        // run, or the message is a dead letter, not resumed.
        let (transition, status) = if ran.ended && ran.outcome.is_err() {
            ("failed", ran.failure.as_ref().and_then(|f| f.status))
        } else {
            ("resumed", None)
        };
        Ok(Over { end: ran, transition, status })
    }

    /// The held service answers with the failure it gave, and no call is made
    /// to it: the catch takes it now, or the message is a dead letter. Calls
    /// before it in the flow are made again.
    fn release(&mut self, _: &Down) -> Rerun {
        self.engine.releasing(Some(self.last.clone()));
        let ran = self.run();
        self.engine.releasing(None);
        Rerun { ended: true, ..ran }
    }

    fn on(&self) -> On {
        held_on(self.msg, self.carried)
    }

    fn held(&mut self, hold: &Held) {
        let service = hold.service.as_deref().unwrap_or_default();
        record_trace(self.unit, &self.msg.subject, false,
            Some(format!("{}, held while {service} is down", hold.last_error)),
            vec![], String::new(), Some(self.event.clone()), None, self.msg.delivery());
    }
}

/// The message a unit holds on, as its state and its events name it.
fn held_on(msg: &bus::Message, carried: &trace::Context) -> On {
    On { subject: msg.subject.clone(), stream_seq: msg.delivery().map(|d| d.stream_seq), trace: carried.clone() }
}

/// Keep a message in progress for as long as the flow holds it in hand
/// (ADR-0040): from its first failure until it is settled, through its runs,
/// its probes and their calls, each up to `TIMEOUT_MS`. Told once now, as the
/// run that failed took some of its ack wait. Dropped, it stops, before the
/// message is acked or given back.
pub(crate) fn in_hand(msg: &bus::Message) -> InHand {
    let _ = msg.in_progress();
    let kept = InHand::start();
    let number = kept.keep(msg.keeper(), msg.since());
    // the run that failed lasted as long as the ack wait, or it came behind
    // others that did: its hold begins now all the same
    if !kept.ours() {
        kept.done(number);
        kept.keep(msg.keeper(), Moment::now());
    }
    kept
}

/// A hold ended with its message neither run through nor released. A stop
/// gives it back to the bus, first in line for the next holder: true. False
/// when it was the flow's no more ([`InHand::ours`]): nothing is said of it to
/// the bus, which gives it again, to this instance or another.
pub(crate) fn given_back(says: &str, kept: InHand, msg: &bus::Message) -> bool {
    let ours = kept.ours();
    // no in-progress after the bus is told
    drop(kept);
    if ours {
        let _ = msg.nak();
    } else {
        let seq = msg.delivery().map_or(0, |d| d.stream_seq);
        eprintln!("{says} the bus was not reached for most of an ack wait: the message it held, stream seq {seq}, is not run again here before the bus gives it again");
    }
    ours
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

/// Give back the messages a flow took behind the one it holds, first to last:
/// those left of its round, and those of the round it asked for `ahead`.
/// `after`: what [`one_at_a_time_now`] says.
pub(crate) fn give_back_the_rest(round: &mut bus::Round, ahead: Option<bus::Round>, after: Option<Duration>) {
    for rest in round.rest(ahead) {
        let _ = match after {
            Some(delay) => rest.nak_after(delay),
            None => rest.nak(),
        };
    }
}

/// Give back what a stopped flow took and did not run, first to last: the
/// message in `hand`, then the rest of its `round` and of the round it asked
/// for `ahead`. The rest is read before the first is given back, as a request
/// that still waits would take it again.
pub(crate) fn give_back_at_a_stop(hand: Option<&bus::Message>, round: &mut bus::Round, ahead: Option<bus::Round>) {
    let rest = round.rest(ahead);
    for msg in hand.into_iter().chain(&rest) {
        let _ = msg.nak();
    }
}

/// Hold the message at `seq`, which the flow failed on twice after writing
/// the [`MessageGuard::IN_A_ROW`] before it as dead letters (ADR-0015,
/// Amendment E). The caller keeps it in progress. The flow says it holds, as
/// it does while a system is down (ADR-0040, point 4), and waits for a stop (a
/// reload, or the runtime's) or a person's release (point 5): true for a
/// release, false once the holder is not alive. A probe asked for is taken,
/// and probes nothing.
pub(crate) fn hold_in_a_row(holder: &Holder, msg: &bus::Message, seq: u64) -> bool {
    let name = holder.name;
    let said = format!(
        "stream seq {seq}: the last {} messages the flow took in failed in a row, twice each, and are dead letters, \
         with no run passing since: the fault may be the flow's, or a service's it calls, not the messages'. The \
         flow holds this one, which failed twice too, and the messages after it, until a reload, or a release that \
         makes it a dead letter too",
        MessageGuard::IN_A_ROW
    );
    metrics::inc_breaker_trip(name);
    let on = held_on(msg, &trace::Hop::begin(trace::of(msg)).context());
    let mut hold = Hold::of(holder, None, &said, None, on);
    hold.state.in_a_row = Some(MessageGuard::IN_A_ROW);
    hold.say();
    hold.show(Duration::ZERO, 0);
    loop {
        match hold.wait(Duration::from_secs(3600), &mut |_| false) {
            Woken::Stop => {
                hold.over("stopped");
                return false;
            }
            Woken::Release => {
                hold.over("released");
                eprintln!("[vejas] {name}: stream seq {seq}: released: it is a dead letter, and the flow goes on");
                return true;
            }
            Woken::ProbeNow => {
                eprintln!("[vejas] {name}: stream seq {seq}: a probe asked for: the hold waits on no system, nothing to probe");
            }
            Woken::Due => {}
        }
    }
}

/// Announce on `<root>.flow.events` that a detect unit stopped at the message
/// at `seq` after the dead letters in a row before it (ADR-0015, Amendment E),
/// as a flow's hold is announced: `held` as it stops, then `stopped`. No
/// system is down: `service` is null, and `in_a_row` says why.
pub(crate) fn in_a_row_event(js: &bus::JetStream, subj_root: &str, unit: &str, transition: &str, msg: &bus::Message, seq: u64, since: u64) {
    let carried = trace::Hop::begin(trace::of(msg)).context();
    let held = Held {
        service: None,
        since,
        last_error: String::new(),
        status: None,
        tries: 1,
        probes: 0,
        next_probe_at: 0,
        behind: None,
        on: On { subject: msg.subject.clone(), stream_seq: Some(seq), trace: carried },
        in_a_row: Some(MessageGuard::IN_A_ROW),
        generation: 0,
        over: false,
    };
    held.announce(js, subj_root, unit, transition);
}
