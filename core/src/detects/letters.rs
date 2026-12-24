//! The dead letters the queue refused, kept until it takes them.

use super::*;

/// How long a letter refused `tries` times waits for the next: 1 s, then 2,
/// 4 and so on up to 30, as a flow's.
pub(super) fn refusal_pause(tries: u32) -> Duration {
    Duration::from_secs(1u64 << tries.saturating_sub(1).min(5)).min(Duration::from_secs(30))
}

/// A letter the queue refused: its message, acked once the letter is
/// written, and what the letter says of it.
struct Kept {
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
#[derive(Default)]
pub(super) struct Letters {
    kept: BTreeMap<MessageMark, Kept>,
    /// The tries the queue refused in a row, and when the next one is.
    tries: u32,
    next: Option<Instant>,
}

impl Letters {
    pub(super) fn is_empty(&self) -> bool {
        self.kept.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.kept.len()
    }

    pub(super) fn has(&self, mark: MessageMark) -> bool {
        self.kept.contains_key(&mark)
    }

    /// How long until the next try, when letters wait.
    pub(super) fn wait(&self) -> Option<Duration> {
        self.next.map(|at| at.saturating_duration_since(Instant::now()))
    }

    /// Keep a letter behind those that wait already. The first one says when
    /// they are tried again.
    pub(super) fn keep(&mut self, mark: MessageMark, msg: bus::Message, err: String, carried: trace::Context, taken_in: bool) {
        self.kept.insert(mark, Kept { msg, err, carried, taken_in });
        if self.next.is_none() {
            self.put_off();
        }
    }

    fn put_off(&mut self) {
        self.tries = self.tries.saturating_add(1);
        self.next = Some(Instant::now() + refusal_pause(self.tries));
    }

    /// Write the letters that wait, in the stream's order, and ack their
    /// messages. It stops at the first the queue refuses, with its words.
    pub(super) fn write(&mut self, unit: &Attempt, begun: &Begun, guard: &mut PanicGuard) -> Result<(), String> {
        let Attempt { handle, js, stream, version, .. } = *unit;
        let name = &handle.spec.name;
        while let Some((&mark, kept)) = self.kept.first_key_value() {
            let id = letter_id(name, version, stream, mark);
            let (attempts, message) = kept.msg.delivery().map_or((1, None), |d| (d.delivered, Some(d.message())));
            let stored = match letter_once(js, &connectors::Died {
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
                carried: &kept.msg.envelope(),
            }, &id) {
                Ok(stored) => stored,
                Err(refusal) => {
                    self.put_off();
                    return Err(refusal);
                }
            };
            if stored {
                metrics::inc_dead_letter(name);
            }
            let _ = kept.msg.ack();
            guard.lettered(mark, kept.taken_in);
            eprintln!("[vejas] {name}: stream seq {}: {}: a dead letter, now that the queue takes it", mark.seq, kept.err);
            let err = kept.err.clone();
            set_state(handle, |st| st.last_error = Some(err));
            self.kept.pop_first();
        }
        self.tries = 0;
        self.next = None;
        Ok(())
    }

    /// Try the letters again, once their time has come, and say what the
    /// queue answers.
    pub(super) fn write_due(&mut self, unit: &Attempt, begun: &Begun, guard: &mut PanicGuard) {
        if self.next.is_none_or(|at| at > Instant::now()) {
            return;
        }
        if let Err(refusal) = self.write(unit, begun, guard) {
            self.say(unit, &refusal);
        }
    }

    /// Say that letters wait, why, and until when.
    pub(super) fn say(&self, unit: &Attempt, refusal: &str) {
        let Some((mark, kept)) = self.kept.first_key_value() else { return };
        let said = format!(
            "{}, and its dead letter failed: {refusal}; it is tried again in {} s, with no snapshot until then",
            kept.err,
            refusal_pause(self.tries).as_secs()
        );
        let more = match self.kept.len() - 1 {
            0 => String::new(),
            n => format!(" ({n} more letter(s) wait behind it)"),
        };
        eprintln!("[vejas] {}: stream seq {}: {said}{more}", unit.handle.spec.name, mark.seq);
        set_state(unit.handle, |st| st.last_error = Some(said));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_letter_waits_longer_each_time_up_to_thirty_seconds() {
        let pauses: Vec<u64> = (0..9).map(|tries| refusal_pause(tries).as_secs()).collect();
        assert_eq!(pauses, [1, 1, 2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(refusal_pause(u32::MAX).as_secs(), 30);
    }
}
