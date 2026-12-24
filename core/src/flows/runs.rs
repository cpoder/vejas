//! How often a message ran (ADR-0015). The server counts deliveries, and a
//! delivery is no run: a message given back at a stop never ran, and a run
//! that ends the process says nothing. A message that comes back gets a mark
//! before its run, in a bucket of the deployment's: how many runs of it began.
//! A message that passes at its first delivery costs no read and no write.

use std::cell::{Cell, RefCell};

use super::*;
use bus::KvWrite;

/// The runs of a message after which it is not run again.
const MOST: i64 = MAX_DELIVERIES;
/// The most a message waits for the bucket, before its run or after it.
const WITHIN: Duration = Duration::from_secs(2);
/// How long a mark stays when nothing removes it.
const KEPT: Duration = Duration::from_secs(7 * 24 * 3600);

/// What becomes of a message as it comes.
#[derive(Debug, PartialEq)]
pub(crate) enum Next {
    /// It runs, and this is its run of that number.
    Run(i64),
    /// That many runs of it began and it is still there: it is not run.
    Unended(i64),
}

/// How a delivery ended.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum End {
    /// Acked: a run that passed, or a dead letter.
    Settled,
    /// The run ended and the message will come again.
    Left,
    /// Held for a system that is down (ADR-0040), and given back: its run
    /// ended, and the hold counts none.
    GivenBack,
}

/// What the mark says from then on.
#[derive(Debug, PartialEq)]
pub(crate) enum Mark {
    Same,
    Gone,
    Says(i64),
}

/// `marked` asks what the mark holds, none being 0, and writes one more
/// unless it holds [`MOST`]; None when the bucket does not say, and the
/// deliveries are counted then. It is asked from the second delivery on.
pub(crate) fn next(delivered: i64, marked: impl FnOnce() -> Option<i64>) -> Next {
    if delivered < 2 {
        return Next::Run(delivered);
    }
    match marked() {
        Some(runs) if runs >= MOST => Next::Unended(runs),
        Some(runs) => Next::Run(runs + 1),
        None => Next::Run(delivered),
    }
}

/// `runs`: the number of the run that ended. A message that comes again with
/// all its runs counted and ended is run once more, as its letter was not
/// stored: the mark says one less, and no letter says that a run did not end.
pub(crate) fn after(delivered: i64, runs: i64, end: End) -> Mark {
    match end {
        End::Settled if delivered >= 2 => Mark::Gone,
        End::Left if delivered < 2 || runs >= MOST => Mark::Says(runs.min(MOST - 1)),
        End::GivenBack if delivered >= 2 => Mark::Says(runs - 1),
        _ => Mark::Same,
    }
}

fn delivered(msg: &bus::Message) -> i64 {
    msg.delivery().map_or(1, |d| d.delivered)
}

/// The marks of what one flow reads, in the deployment's bucket.
pub(crate) struct Runs<'a> {
    js: &'a bus::JetStream,
    durable: &'a str,
    bucket: bus::KvConfig,
    /// The bucket, once a mark was asked for.
    kept: RefCell<Option<bus::Kv>>,
    /// The message whose letter the queue refused last, and how many times.
    refused: Cell<(u64, u32)>,
}

/// The key of a message read through `consumer`: the consumer, the message's
/// stream sequence, and the second the stream stored it, which tells it from
/// the message a stream made again gives the same sequence. A character a key
/// does not take is written `=` and its bytes.
fn key(consumer: &str, seq: u64, stored: Option<i64>) -> String {
    let mut key = String::with_capacity(consumer.len() + 32);
    for byte in consumer.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' => key.push(byte as char),
            other => key.push_str(&format!("={other:02x}")),
        }
    }
    let second = stored.unwrap_or(0) / 1_000_000_000;
    key.push_str(&format!(".{seq}.{second}"));
    key
}

impl<'a> Runs<'a> {
    pub(crate) fn of(js: &'a bus::JetStream, durable: &'a str) -> Self {
        let bucket = bus::KvConfig {
            bucket: vejas_connector::names::here().runs.clone(),
            history: 1,
            max_age: KEPT,
            ..Default::default()
        };
        Runs { js, durable, bucket, kept: RefCell::default(), refused: Cell::default() }
    }

    fn key_of(&self, msg: &bus::Message) -> Option<String> {
        msg.delivery().map(|d| key(self.durable, d.stream_seq, d.stored))
    }

    /// Before the run of a message, at its delivery `delivered`, which the
    /// loop has read: a first one reads nothing more.
    pub(crate) fn begin(&self, msg: &bus::Message, delivered: i64) -> Next {
        next(delivered, || {
            let key = self.key_of(msg)?;
            let held = self.js.count_up(&mut self.kept.borrow_mut(), &self.bucket, &key, MOST as u64, WITHIN);
            held.map_err(|e| eprintln!("[vejas] the runs of a message are not counted: {e}")).ok().map(|n| n as i64)
        })
    }

    /// Once its delivery ended: false when the bucket did not take the word.
    pub(crate) fn ended(&self, msg: &bus::Message, runs: i64, end: End) -> bool {
        let mark = after(delivered(msg), runs, end);
        let Some(key) = (mark != Mark::Same).then(|| self.key_of(msg)).flatten() else { return true };
        let mut kept = self.kept.borrow_mut();
        match mark {
            Mark::Says(runs) => {
                let value = runs.max(0).to_string();
                let written = self.js.put_within(&mut kept, &self.bucket, &key, &value, WITHIN);
                written.map_err(|e| eprintln!("[vejas] the runs of a message are not counted: {e}")).is_ok()
            }
            // a mark that stays ends with its age: nothing waits for this one
            _ => {
                if let Some(kv) = kept.as_ref() {
                    kv.send(b"", KvWrite::Delete(key), |_, _| {});
                }
                true
            }
        }
    }

    /// The marks of messages that were acked go. Only a message that ran
    /// alone can have one: the others are not asked about.
    pub(crate) fn acked(&self, messages: &[bus::Message]) {
        for msg in messages {
            self.ended(msg, 0, End::Settled);
        }
    }

    /// How many times the queue refused the letter of the message at `seq`.
    pub(crate) fn refusals(&self, seq: u64) -> u32 {
        let (of, times) = self.refused.get();
        if of == seq { times } else { 0 }
    }

    pub(crate) fn refused(&self, seq: u64) {
        self.refused.set((seq, self.refusals(seq).saturating_add(1)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_runs_of_a_message_by_its_delivery_its_mark_and_how_its_run_ended() {
        use End::{GivenBack, Left, Settled};
        use Mark::{Gone, Same, Says};
        use Next::{Run, Unended};
        // delivered, what the mark holds (None: the bucket does not say),
        // what comes of it, how it ends, what the mark says then
        let table = [
            (1, None, Run(1), Settled, Same),
            (1, None, Run(1), Left, Says(1)),
            (1, None, Run(1), GivenBack, Same),
            // delivered and never run, or a run that said nothing
            (2, Some(0), Run(1), Settled, Gone),
            (2, Some(0), Run(1), Left, Same),
            (2, Some(1), Run(2), Left, Same),
            // held for a system that is down: its run counts none
            (2, Some(1), Run(2), GivenBack, Says(1)),
            (9, Some(0), Run(1), GivenBack, Says(0)),
            (6, Some(4), Run(5), Settled, Gone),
            // its five runs ended and its letter was not stored: once more
            (6, Some(4), Run(5), Left, Says(4)),
            // the bucket does not say: the deliveries are counted
            (2, None, Run(2), Settled, Gone),
            (7, None, Run(7), Left, Says(4)),
        ];
        for (delivered, mark, comes, end, says) in table {
            let got = next(delivered, || mark);
            assert_eq!(got, comes, "delivered {delivered}, mark {mark:?}");
            let Next::Run(runs) = got else { panic!() };
            assert_eq!(after(delivered, runs, end), says, "delivered {delivered}, mark {mark:?}, {end:?}");
        }
        assert_eq!(next(6, || Some(5)), Unended(5));
        assert_eq!(next(2, || Some(9)), Unended(9));
        // a first delivery asks nothing
        assert_eq!(next(1, || panic!("asked")), Run(1));
    }

    #[test]
    fn a_key_holds_what_makes_one_message_and_only_what_a_key_takes() {
        assert_eq!(key("flow_pay", 7, Some(1_700_000_000_123_456_789)), "flow_pay.7.1700000000");
        assert_eq!(key("flow_a.b é", 1, None), "flow_a=2eb=20=c3=a9.1.0");
        assert_ne!(key("flow_a-b", 1, None), key("flow_a_b", 1, None));
    }
}
