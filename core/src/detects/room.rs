//! The alerts the bus has no room for now: a detect unit holds on the bus and
//! sends them again, as they were, until the stream stores them, and asks its
//! engine for nothing meanwhile (ADR-0015, ADR-0040).

use std::collections::VecDeque;

use vejas_connector::clock::Moment;
use vejas_connector::hold::{self as holds, Again, Down, Ended, Held as Holding, Holder, InHand, On, Over, Pace, Place, Try, THE_BUS};

use super::*;

/// What a detect unit knows of an alert of its batch: enough to send it again
/// as it was, or to write its letter.
pub(crate) struct About {
    pub(crate) trace: trace::Context,
    /// Its id, when alerts have ids (ADR-0043).
    pub(crate) id: Option<String>,
    /// The subject and the sequence of the message that raised it: none for
    /// what silence closed, or a timer.
    pub(crate) message: Option<(String, Option<u64>)>,
}

/// Where a unit's alerts wait for the bus: the unit, and the messages whose
/// runs raised them, which stay in hand until they are stored.
pub(crate) struct Waiter<'a> {
    pub(super) unit: &'a Attempt<'a>,
    pub(crate) messages: &'a [&'a bus::Message],
}

/// What became of the alerts that waited: those the stream holds already, and
/// those it refused for what they are or that a stop ended, each a dead letter
/// with the reason.
#[derive(Default)]
pub(super) struct Waited {
    pub(super) duplicates: Vec<usize>,
    pub(super) parked: Vec<(usize, String)>,
}

impl Waiter<'_> {
    /// Send these alerts again until the stream stores them: one that is
    /// refused for what it is now is a dead letter. At a stop, each that still
    /// waits is a dead letter, whose replay publishes it where it was going,
    /// and its message is acked. An error means that they are not the unit's
    /// any more, as its lease or its messages are not, or that a letter could
    /// not be kept: the unit starts again, and its messages come back to it.
    pub(super) fn wait(&self, outbox: &mut bus::Batch, waiting: Vec<(About, bus::Refused)>) -> Result<Waited, String> {
        let Attempt { handle, js, stream, subj_root, durable, lease, reader_waits, version, .. } = *self.unit;
        let name = &handle.spec.name;
        let stops = || !RUNNING.load(Ordering::SeqCst) || handle.stop.load(Ordering::SeqCst);
        let lease_lost = || lease.as_ref().is_some_and(|held| held.lost());
        let hand = InHand::start();
        for msg in self.messages {
            // a letter of a message that raised one of these says that it ran
            let seq = msg.delivery().map(|d| d.message());
            let raised = |(about, _): &(About, bus::Refused)| {
                about.message.as_ref().is_some_and(|(subject, of)| *subject == msg.subject && *of == seq)
            };
            if waiting.iter().any(raised) {
                msg.because("its run is done, and its alert waited for the bus");
            }
            let _ = msg.in_progress();
            hand.keep(msg.keeper(), Moment::now());
        }
        // the reader brings nothing more meanwhile
        let before = reader_waits.swap(true, Ordering::SeqCst);
        let alive = || !stops() && !lease_lost() && hand.ours();
        let (shown, says) = (UnitHost::of(handle, "running"), format!("[vejas] {name}:"));
        let holder = Holder {
            name,
            says: &says,
            host: &shown,
            acts: &handle.acts,
            alive: &alive,
            place: Some(Place { js, stream, durable, subj_root }),
        };
        let mut resending = Resending {
            unit: self.unit,
            outbox,
            hand: &hand,
            left: waiting.into(),
            waited: Waited::default(),
            failed: None,
        };
        let down = resending.down();
        let ended = holds::hold(&holder, down, &mut resending);
        reader_waits.store(before, Ordering::SeqCst);
        let Resending { left, mut waited, failed, .. } = resending;
        if let Some(why) = failed {
            return Err(why);
        }
        if let Ended::Over(..) = ended {
            return Ok(waited);
        }
        if !stops() {
            let whose = if lease_lost() { "its lease was lost" } else { "its messages went back to the bus" };
            return Err(format!("{whose} while its alerts waited for the bus: they are raised again (the unit starts again)"));
        }
        for (about, refused) in left {
            let error = format!("publish {}: {}", refused.subject, refused.error);
            alert_letter(js, name, version, &refused.subject, &refused.payload, &error, Some(&about.trace), about.id.as_deref())?;
            eprintln!("[vejas] {name}: {error}: the unit stops, and the alert is a dead letter");
            waited.parked.push((refused.index, error));
        }
        Ok(waited)
    }
}

/// The tries of a unit's wait, for [`holds::hold`].
struct Resending<'a> {
    unit: &'a Attempt<'a>,
    outbox: &'a mut bus::Batch,
    hand: &'a InHand,
    /// The alerts not stored yet, first to last.
    left: VecDeque<(About, bus::Refused)>,
    waited: Waited,
    /// A letter that could not be kept.
    failed: Option<String>,
}

impl Resending<'_> {
    fn why(&self) -> String {
        self.left.front().map_or_else(String::new, |(_, r)| format!("publish {}: {}", r.subject, r.error))
    }

    fn down(&self) -> Down {
        let pace = Pace::of_the_bus();
        Down { service: THE_BUS.to_string(), why: self.why(), status: None, after: None, pace, went_on: false }
    }

    /// One alert the stream refuses for what it is: a dead letter of its own.
    fn letter(&mut self, about: &About, refused: &bus::Refused) -> Result<(), ()> {
        let Attempt { handle, js, version, .. } = *self.unit;
        let error = format!("publish {}: {}", refused.subject, refused.error);
        let letter = alert_letter(js, &handle.spec.name, version, &refused.subject, &refused.payload, &error, Some(&about.trace), about.id.as_deref());
        if let Err(why) = letter {
            self.failed = Some(why);
            return Err(());
        }
        eprintln!("[vejas] {}: {error}: the alert is a dead letter", handle.spec.name);
        self.waited.parked.push((refused.index, error));
        Ok(())
    }
}

impl Again for Resending<'_> {
    type End = ();

    /// Send each alert that waits again, first to last, one at a time: one the
    /// bus still refuses for its own state ends the try, so that none behind it
    /// goes first.
    fn again(&mut self, _: Try) -> Result<Over<()>, Down> {
        let _busy = self.hand.busy();
        let unit = &self.unit.handle.spec.name;
        // an alert was stored in this try
        let mut went_on = false;
        while let Some((about, refused)) = self.left.front() {
            let index = refused.index;
            let held = publish_emit(self.outbox, &refused.subject, refused.payload.clone(), &about.trace, None, about.id.clone());
            let answer = match held.map(|()| self.outbox.confirm_sent_again()) {
                Err(error) => Some(bus::Refused {
                    index,
                    subject: refused.subject.clone(),
                    lasting: bus::over_the_limit(&error),
                    of_the_bus: false,
                    error,
                    payload: refused.payload.clone(),
                }),
                // whether it is stored is not known: sent again, under its id
                Ok(Err(why)) => return Err(Down { why: format!("publish {}: {why}", refused.subject), went_on, ..self.down() }),
                Ok(Ok(answered)) => {
                    if !answered.duplicates.is_empty() {
                        metrics::inc_emit_duplicates(unit, 1);
                        self.waited.duplicates.push(index);
                    }
                    answered.refused.into_iter().next().map(|r| bus::Refused { index, ..r })
                }
            };
            match answer {
                None => {
                    self.left.pop_front();
                    went_on = true;
                }
                Some(r) if r.of_the_bus => {
                    if let Some((_, waits)) = self.left.front_mut() {
                        *waits = r;
                    }
                    return Err(Down { went_on, ..self.down() });
                }
                Some(r) => {
                    let Some((about, _)) = self.left.pop_front() else { break };
                    if self.letter(&about, &r).is_err() {
                        return Ok(Over { end: (), transition: "failed", status: None });
                    }
                }
            }
        }
        Ok(Over { end: (), transition: "resumed", status: None })
    }

    /// Each alert that waits is a dead letter now. The API asks it of no
    /// detect unit (`access::hold_act`), whose alerts only a stop ends.
    fn release(&mut self, _: &Down) -> Option<()> {
        while let Some((about, refused)) = self.left.pop_front() {
            if self.letter(&about, &refused).is_err() {
                break;
            }
        }
        Some(())
    }

    fn on(&self) -> On {
        match self.left.front() {
            Some((about, _)) => {
                let (subject, stream_seq) = about.message.clone().unwrap_or_default();
                On { subject, stream_seq, trace: about.trace.clone() }
            }
            None => On { subject: String::new(), stream_seq: None, trace: trace::Hop::begin(None).context() },
        }
    }

    /// The first alert that waits has a hop of its own, as a held message has
    /// (ADR-0040).
    fn held(&mut self, hold: &Holding) {
        let Some((about, _)) = self.left.front() else { return };
        let (subject, _) = about.message.clone().unwrap_or_default();
        let why = format!("{}, held until the bus stores it", hold.last_error);
        record_trace(&self.unit.handle.spec.name, &subject, false, Some(why), vec![], String::new(), None, Some(&about.trace.child()), None);
    }

    fn behind(&self) -> u64 {
        (self.left.len() as u64).saturating_sub(1)
    }
}
