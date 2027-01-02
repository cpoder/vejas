//! The emits the bus has no room for now: their runs are done, and wait until
//! the stream stores them, sent again as they were, while the flow holds on
//! the bus (ADR-0015, ADR-0040).

use std::collections::VecDeque;

use vejas_connector::clock::Moment;
use vejas_connector::hold::{Again, Down, Held, InHand, On, Over, Pace, Try, THE_BUS};

use super::*;

/// How a flow goes on once it settled what it ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum After {
    Settled,
    /// Settled once the stream stored the emits that waited for it.
    Waited,
    /// The flow stops: all that it had in hand is given back, first to last.
    Stopped,
    /// The bus was not reached for most of an ack wait: what the flow had in
    /// hand is its own no more, and the bus gives it again.
    Lost,
}

/// What a flow has in hand behind the runs it settles, which goes back to the
/// bus after them, should they wait.
pub(crate) struct Behind<'r, 'p> {
    pub(crate) holder: &'r Holder<'r>,
    /// The message it took and has not run: its own again once the wait is over.
    pub(crate) hand: Option<&'r bus::Message>,
    pub(crate) round: &'r mut bus::Round<'p>,
    pub(crate) ahead: &'r mut Option<bus::Round<'p>>,
}

/// A run whose emits the bus refused for its own state
/// ([`bus::Refused::of_the_bus`]), and nothing else.
pub(crate) struct Unstored {
    run: Ran,
    /// Its emits that are not stored yet, first to last, each with its place
    /// among the run's.
    emits: VecDeque<(usize, bus::Refused)>,
    /// Those the stream dropped for a duplicate, by their place in the batch.
    duplicates: Vec<usize>,
    /// Its message's number in the wait's [`InHand`].
    number: u64,
}

/// Take the runs out of a batch whose refused emits are all refused for the
/// state of the bus: what waits is those emits, not the runs ([`wait`]). A run
/// with an emit refused for what it is stays, and is settled as it is.
pub(crate) fn set_aside(ran: &mut Vec<Ran>, confirmed: &mut Result<bus::Answered, String>) -> Vec<Unstored> {
    let Ok(answered) = confirmed else { return Vec::new() };
    if !answered.refused.iter().any(|r| r.of_the_bus) {
        return Vec::new();
    }
    let mut unstored = Vec::new();
    let mut kept = Vec::with_capacity(ran.len());
    for run in ran.drain(..) {
        let mine = |r: &bus::Refused| run.emits.contains(&r.index);
        let mut refused = answered.refused.iter().filter(|r| mine(r)).peekable();
        if refused.peek().is_none() || !refused.all(|r| r.of_the_bus) {
            kept.push(run);
            continue;
        }
        let (emits, others) = std::mem::take(&mut answered.refused).into_iter().partition::<Vec<_>, _>(mine);
        answered.refused = others;
        let duplicates = answered.duplicates.iter().copied().filter(|i| run.emits.contains(i)).collect();
        let emits = emits.into_iter().map(|r| (r.index - run.emits.start, r)).collect();
        unstored.push(Unstored { run, emits, duplicates, number: 0 });
    }
    *ran = kept;
    unstored
}

/// Send the emits of these runs again until the stream has stored them all,
/// each run acked as soon as its last one is stored (ADR-0015). The flow
/// holds meanwhile, on the bus: what it has in hand stays in progress, and
/// what is behind these runs goes back to the bus once they are settled, or
/// with them, first to last, at a stop.
#[allow(clippy::too_many_arguments)]
pub(crate) fn wait(
    nc: &bus::Bus,
    batch: &mut bus::Batch,
    mut unstored: Vec<Unstored>,
    settled: &mut Settled,
    unit: &Unit,
    guard: &mut MessageGuard,
    owed: &mut Waiting,
    behind: Behind,
) -> After {
    let Behind { holder, hand: in_hand, round, ahead } = behind;
    for Unstored { run, .. } in &unstored {
        // the run is done, and counts none: what comes again at a stop runs
        // again, as the message did not fail
        run.msg.because("its run is done, and its emits waited for the bus");
        unit.runs.ended(&run.msg, run.runs, End::Held);
    }
    let hand = InHand::start();
    let keep = |msg: &bus::Message| {
        let _ = msg.in_progress();
        hand.keep(msg.keeper(), Moment::now())
    };
    for waits in &mut unstored {
        waits.number = keep(&waits.run.msg);
    }
    let in_hand = in_hand.map(|msg| (keep(msg), msg));
    let rest = round.rest(ahead.take());
    for msg in &rest {
        keep(msg);
    }
    let ours = || (holder.alive)() && hand.ours();
    let first = &unstored[0];
    let down = first.down();
    let began = Instant::now();
    let behind = in_hand.is_some() as u64 + rest.len() as u64;
    let unstored = VecDeque::from(unstored);
    let mut resending = Resending { nc, batch, unstored, settled, unit, guard, owed, hand: &hand, behind, began, tries: 1 };
    let ended = holds::hold(&Holder { alive: &ours, ..*holder }, down, &mut resending);
    let left = resending.unstored;
    for Unstored { run, .. } in &left {
        unit.memory.release(&run.marks);
    }
    match ended {
        // the message in hand is the flow's again, and the rest comes after it
        Ended::Over(..) => {
            if let Some((number, _)) = in_hand {
                hand.done(number);
            }
            hand.give_back();
            After::Waited
        }
        Ended::Stopped if !(holder.alive)() => {
            hand.give_back();
            After::Stopped
        }
        Ended::Stopped => {
            let seqs: Vec<String> = left.iter().map(|u| u.run.mark.seq.to_string()).collect();
            eprintln!(
                "{} the bus was not reached for most of an ack wait: the messages whose emits waited, stream seq {}, are not \
                 run again here before the bus gives them again",
                holder.says,
                seqs.join(", "),
            );
            After::Lost
        }
    }
}

impl Ran {
    /// Hold its emit at `n` in the batch again, as it was: the same subject,
    /// bytes, options, trace and id (ADR-0043).
    fn again(&self, batch: &mut bus::Batch, unit: &str, n: usize, emit: &bus::Refused) -> Result<(), String> {
        let (own, id) = match &self.options {
            Some(options) => {
                let own = options.options.iter().find(|(at, _)| *at == n).map(|(_, own)| own);
                let hash = options.hashes.get(n);
                (own, options.ids.as_deref().zip(hash).map(|(ids, hash)| record::emit_id(ids, n, unit, *hash)))
            }
            None => (None, None),
        };
        publish_emit(batch, &emit.subject, emit.payload.clone(), &self.hop.context(), own, id)
    }
}

impl Unstored {
    fn why(&self) -> String {
        self.emits.front().map_or_else(String::new, |(_, r)| format!("publish {}: {}", r.subject, r.error))
    }

    fn down(&self) -> Down {
        let pace = Pace::of_the_bus();
        Down { service: THE_BUS.to_string(), why: self.why(), status: None, after: None, pace, went_on: false }
    }
}

/// Emits that wait, and what settles their runs: the tries of
/// [`vejas_connector::hold::hold`].
struct Resending<'a, 'u> {
    nc: &'a bus::Bus,
    batch: &'a mut bus::Batch,
    unstored: VecDeque<Unstored>,
    settled: &'a mut Settled,
    unit: &'a Unit<'u>,
    guard: &'a mut MessageGuard,
    owed: &'a mut Waiting,
    hand: &'a InHand,
    /// What the flow has in hand behind them.
    behind: u64,
    began: Instant,
    /// How often the emits were sent, the run's own included.
    tries: i64,
}

impl Resending<'_, '_> {
    /// Settle a run whose emits are all stored, or one of which the bus
    /// refused for what it is (`refused`), or which a person released.
    fn settle(&mut self, waits: Unstored, refused: Option<bus::Refused>, at: Option<Try>) {
        let Unstored { mut run, duplicates, number, emits } = waits;
        let why = refused.as_ref().or(emits.front().map(|(_, r)| r)).map(|r| r.error.clone()).unwrap_or_default();
        run.held = Some(HoldNote {
            service: THE_BUS.to_string(),
            millis: self.began.elapsed().as_millis() as u64,
            tries: self.tries,
            probes: at.map_or(0, |at| at.probes),
            last_error: why,
        });
        let answered = bus::Answered { refused: refused.into_iter().collect(), duplicates };
        let acked = settle(vec![run], &Ok(answered), self.unit, self.guard, self.owed);
        self.hand.done(number);
        for msg in &acked {
            self.settled.add(msg);
        }
        if let Err(e) = self.nc.ack_all(&acked) {
            eprintln!("[vejas] {}: ack: {e} (redelivers)", self.unit.handle.spec.name);
        }
        self.unit.runs.acked(&acked);
    }
}

impl Again for Resending<'_, '_> {
    type End = ();

    /// Send each emit that waits, first to last, one at a time: one the bus
    /// still refuses for its own state ends the try, as a smaller one behind
    /// it must not go first.
    fn again(&mut self, at: Try) -> Result<Over<()>, Down> {
        let _busy = self.hand.busy();
        self.tries += 1;
        // an emit was stored in this try
        let mut went_on = false;
        while let Some(first) = self.unstored.front_mut() {
            let mut refused = None;
            while let Some((n, emit)) = first.emits.front() {
                let n = *n;
                let sent = first.run.again(self.batch, &self.unit.handle.spec.name, n, emit).map(|()| self.batch.confirm_sent_again());
                let answer = match sent {
                    // it can never leave, as the run's own refusal says
                    Err(error) => Some(bus::Refused {
                        index: first.run.emits.start + n,
                        subject: emit.subject.clone(),
                        lasting: bus::over_the_limit(&error),
                        of_the_bus: false,
                        error,
                        payload: emit.payload.clone(),
                    }),
                    // whether it is stored is not known: sent again, under its id
                    Ok(Err(e)) => return Err(Down { why: format!("publish {}: {e}", emit.subject), went_on, ..first.down() }),
                    Ok(Ok(answered)) => {
                        if !answered.duplicates.is_empty() {
                            first.duplicates.push(first.run.emits.start + n);
                        }
                        answered.refused.into_iter().next().map(|r| bus::Refused { index: first.run.emits.start + n, ..r })
                    }
                };
                match answer {
                    None => {
                        first.emits.pop_front();
                        went_on = true;
                    }
                    Some(r) if r.of_the_bus => {
                        if let Some((_, emit)) = first.emits.front_mut() {
                            *emit = r;
                        }
                        return Err(Down { went_on, ..first.down() });
                    }
                    Some(r) => {
                        refused = Some(r);
                        break;
                    }
                }
            }
            let Some(waits) = self.unstored.pop_front() else { break };
            self.settle(waits, refused, Some(at));
        }
        Ok(Over { end: (), transition: "resumed", status: None })
    }

    /// Each message whose emits wait is a dead letter, as its fifth run makes
    /// one.
    fn release(&mut self, _: &Down) -> Option<()> {
        let _busy = self.hand.busy();
        while let Some(mut waits) = self.unstored.pop_front() {
            waits.run.released = true;
            let start = waits.run.emits.start;
            let refused = waits.emits.pop_front().map(|(n, r)| bus::Refused { index: start + n, ..r });
            self.settle(waits, refused, None);
        }
        Some(())
    }

    /// The first message that waits.
    fn on(&self) -> On {
        match self.unstored.front() {
            Some(Unstored { run, .. }) => held_on(&run.msg, &run.hop.context()),
            None => On { subject: String::new(), stream_seq: None, trace: trace::Hop::begin(None).context() },
        }
    }

    fn held(&mut self, hold: &Held) {
        for Unstored { run, .. } in &self.unstored {
            let why = format!("{}, held until the bus stores it", hold.last_error);
            held_hop(self.unit, &run.msg, &run.hop.context().child(), why, String::new(), Some((&run.msg.data, &run.event)));
        }
    }

    fn woken(&mut self, _: Duration) -> bool {
        self.owed.write_due(self.unit, self.settled);
        false
    }

    fn behind(&self) -> u64 {
        (self.unstored.len() as u64).saturating_sub(1) + self.behind
    }
}
