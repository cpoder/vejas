//! The dead letters the queue refused, kept until it takes them.

use super::*;

/// A letter the queue refused: its message, acked once the letter is
/// written, and what the letter says of it.
pub(super) struct Unwritten {
    msg: bus::Message,
    err: String,
    carried: trace::Context,
    /// The engine took the message in before it failed on it
    /// (`PanicGuard::lettered`).
    taken_in: bool,
}

/// The letters the queue refused to a unit with state. The unit goes on past
/// their messages, and keeps those un-acked: a second delivery of one would
/// be a copy, which it does not feed. It takes no snapshot meanwhile, which
/// would stand past a message that nothing keeps: a start before the letters
/// are written reads their messages again, from the snapshot before.
impl Letters<Unwritten> {
    /// Keep a letter behind those that wait already.
    pub(super) fn owe(&mut self, mark: MessageMark, msg: bus::Message, err: String, carried: trace::Context, taken_in: bool) {
        self.keep(mark, Unwritten { msg, err, carried, taken_in });
    }

    /// Write the letters that wait, in the stream's order, and ack their
    /// messages. What the queue says of the first it refuses, if it does.
    pub(super) fn write(&mut self, unit: &Attempt, begun: &Begun, guard: &mut PanicGuard) -> Result<(), String> {
        let Attempt { handle, js, stream, version, .. } = *unit;
        let name = &handle.spec.name;
        self.write_each(|mark, kept| {
            let id = letter_id(unit.place, version, stream, mark);
            let (attempts, message) = kept.msg.delivery().map_or((1, None), |d| (d.delivered, Some(d.message())));
            let stored = letter_once(js, &connectors::Died {
                unit: name,
                subject: &kept.msg.subject,
                attempts,
                error: &kept.err,
                payload: &kept.msg.data,
                version,
                trace: Some(&kept.carried),
                message,
                consumer: kept.msg.consumer().unwrap_or(&begun.consumer),
                stored: kept.msg.delivery().and_then(|d| d.stored),
                received: kept.msg.received(),
                carried: &kept.msg.envelope(),
            }, &id)?;
            if stored {
                metrics::inc_dead_letter(name);
            }
            let _ = kept.msg.ack();
            guard.lettered(mark, kept.taken_in);
            eprintln!("[vejas] {name}: stream seq {}: {}: a dead letter, now that the queue takes it", mark.seq, kept.err);
            late_letter(name, unit.code_file, &kept.msg, version, &kept.carried, &kept.err);
            Ok(())
        })?;
        health::trouble(name, "letters", None);
        Ok(())
    }

    /// Try the letters again, once their time has come, and say what the
    /// queue answers.
    pub(super) fn write_due(&mut self, unit: &Attempt, begun: &Begun, guard: &mut PanicGuard) {
        if !self.due() {
            return;
        }
        if let Err(refusal) = self.write(unit, begun, guard) {
            self.say(unit, &refusal);
        }
    }

    /// Say that letters wait, why, and until when.
    pub(super) fn say(&self, unit: &Attempt, refusal: &str) {
        let Some((mark, kept)) = self.first() else { return };
        let said = format!(
            "{}, and its dead letter failed: {refusal}; it is tried again in {} s, with no snapshot until then",
            kept.err,
            self.pause().as_secs()
        );
        let more = match self.len() - 1 {
            0 => String::new(),
            n => format!(" ({n} more letter(s) wait behind it)"),
        };
        eprintln!("[vejas] {}: stream seq {}: {said}{more}", unit.handle.spec.name, mark.seq);
        health::trouble(&unit.handle.spec.name, "letters", Some(&said));
    }
}
