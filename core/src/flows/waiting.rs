//! The dead letters a flow owes: those the queue refused, their messages in
//! hand until it takes them.

use vejas_connector::clock::Moment;
use vejas_connector::hold::InHand;
use vejas_connector::names::{self, Record};

use super::*;

/// The messages a flow keeps for their letters at most, and their bytes.
pub(crate) const KEPT: usize = 64;
pub(crate) const KEPT_BYTES: usize = 16 * 1024 * 1024;

/// What a run says whose letter the queue refused, the run's error `err` first.
pub(crate) fn unwritten(err: &str, refusal: &str) -> String {
    format!("{err}, and its dead letter failed: {refusal}; its message is kept in hand until the queue takes it")
}

/// How often the log says again that letters wait.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// A message that died, its letter not written yet: what the letter says of it.
struct Owed {
    msg: bus::Message,
    attempts: i64,
    err: String,
    /// What its run said ([`unwritten`]).
    said: String,
    trace: trace::Context,
    /// The version that ran it, and the consumer that gave it (`letter_id`).
    version: Arc<str>,
    consumer: String,
    /// Its number in the flow's [`InHand`].
    number: u64,
}

/// What a flow owes to the queue, kept by its supervisor across its attempts:
/// no message of them is run again, nor given to another instance, while the
/// flow runs.
#[derive(Default)]
pub(crate) struct Waiting {
    letters: Letters<Owed>,
    /// What keeps their messages in progress, made at the first.
    hand: Option<InHand>,
    bytes: usize,
    /// The queue's last answer, and when the log last said that they wait.
    refusal: String,
    said: Option<Instant>,
}

impl Waiting {
    pub(crate) fn is_empty(&self) -> bool {
        self.letters.is_empty()
    }

    pub(crate) fn has(&self, mark: MessageMark) -> bool {
        self.letters.has(mark)
    }

    /// Whether no more are kept, `more` being the runs that may die yet.
    pub(crate) fn full(&self, more: usize) -> bool {
        !self.is_empty() && (self.letters.len() + more >= KEPT || self.bytes >= KEPT_BYTES)
    }

    /// The messages a flow may ask for, each of which may be one more.
    pub(crate) fn room(&self) -> usize {
        KEPT.saturating_sub(self.letters.len()).clamp(1, bus::PULL_BATCH)
    }

    /// What the queue said of those that wait, when some do: a letter behind
    /// them is not tried before they are written.
    pub(crate) fn refusal(&self) -> Option<&str> {
        (!self.is_empty()).then_some(self.refusal.as_str())
    }

    /// Keep the message `msg`, the queue having refused its letter, or those
    /// before it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn keep(
        &mut self,
        unit: &Unit,
        msg: bus::Message,
        mark: MessageMark,
        attempts: i64,
        err: String,
        trace: trace::Context,
        refusal: String,
    ) {
        let _ = msg.in_progress();
        let number = self.hand.get_or_insert_with(InHand::start).keep(msg.keeper(), Moment::now());
        let consumer = msg.consumer().unwrap_or(unit.durable).to_string();
        self.bytes += msg.data.len();
        let said = unwritten(&err, &refusal);
        self.refusal = refusal;
        self.letters.keep(mark, Owed { msg, attempts, err, said, trace, version: unit.version.clone(), consumer, number });
        self.say(unit);
    }

    /// A message kept came again, the bus having heard nothing of it for an
    /// ack wait: this delivery is the one kept now.
    pub(crate) fn again(&mut self, mark: MessageMark, msg: bus::Message) {
        let (Some(owed), Some(hand)) = (self.letters.get_mut(mark), &self.hand) else { return };
        hand.done(owed.number);
        let _ = msg.in_progress();
        owed.number = hand.keep(msg.keeper(), Moment::now());
        std::mem::replace(&mut owed.msg, msg).done();
    }

    /// Keep them in progress anew once the bus was not reached for most of
    /// an ack wait: no other instance was given those it still holds.
    fn keep_in_progress(&mut self) {
        if self.hand.as_ref().is_none_or(InHand::ours) {
            return;
        }
        let hand = InHand::start();
        for owed in self.letters.each_mut() {
            let _ = owed.msg.in_progress();
            owed.number = hand.keep(owed.msg.keeper(), Moment::now());
        }
        self.hand = Some(hand);
    }

    /// Try them again once their time has come, first to last. One that the
    /// queue takes ends its message, in the trace too, whose run could not say
    /// that it became a letter.
    pub(crate) fn write_due(&mut self, unit: &Unit, settled: &mut Settled) {
        if self.is_empty() {
            return;
        }
        self.keep_in_progress();
        if !self.letters.due() {
            return;
        }
        let name = &unit.handle.spec.name;
        let Waiting { letters, hand, bytes, .. } = self;
        let written = letters.write_each(|mark, owed| {
            write_letter(unit, &owed.msg, mark, owed.attempts, &owed.err, &owed.trace, &owed.version, &owed.consumer)?;
            eprintln!("[vejas] {name}: stream seq {}: {}: a dead letter, now that the queue takes it", mark.seq, owed.err);
            health::reworded(name, &owed.said, format!("{} — dead-lettered", owed.err));
            late_letter(name, unit.file, &owed.msg, &owed.version, &owed.trace, &owed.err);
            let _ = owed.msg.ack();
            settled.add(&owed.msg);
            unit.runs.gone(&owed.msg);
            if let Some(hand) = hand {
                hand.done(owed.number);
            }
            *bytes -= owed.msg.data.len();
            Ok(())
        });
        match written {
            Ok(()) => {
                self.said = None;
                health::trouble(name, "letters", None);
            }
            Err(refusal) => {
                self.refusal = refusal;
                self.say(unit);
            }
        }
    }

    /// Say that letters wait, why, and until when: the unit's `last_error`,
    /// and a line at the first refusal, then every minute at most.
    fn say(&mut self, unit: &Unit) {
        let Some((mark, oldest)) = self.letters.first() else { return };
        let stream = names::stream_of(unit.js, Record::Letters).unwrap_or("of letters");
        let said = format!(
            "{}, and the dead-letter queue {stream} refuses its letter: {}; tried again in {} s, {} wait",
            oldest.err,
            self.refusal,
            self.letters.pause().as_secs(),
            self.letters.len(),
        );
        health::trouble(&unit.handle.spec.name, "letters", Some(&said));
        if self.said.is_none_or(|at| at.elapsed() >= SAID_EVERY) {
            eprintln!("[vejas] {}: stream seq {}: {said}", unit.handle.spec.name, mark.seq);
            self.said = Some(Instant::now());
        }
    }

    /// Say the letters that wait, which a new attempt of the flow does not
    /// know, then wait at the bound until the queue takes one or the flow stops.
    pub(crate) fn wait_for_room(&mut self, unit: &Unit, settled: &mut Settled, alive: &dyn Fn() -> bool) {
        self.say(unit);
        while self.full(0) && alive() {
            thread::sleep(self.letters.wait().unwrap_or_default().min(Duration::from_millis(100)));
            self.write_due(unit, settled);
        }
    }

    /// Give their messages back to the bus at a stop, first to last: whoever
    /// reads one next runs it once more, and writes its letter.
    pub(crate) fn give_back(&mut self) {
        if let Some(hand) = self.hand.take() {
            hand.give_back();
        }
        self.letters.clear();
        self.bytes = 0;
        self.said = None;
    }
}
