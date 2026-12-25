//! How often a message ran (ADR-0015). The server counts deliveries, and a
//! delivery is no run: a message given back at a stop never ran, and a run
//! that ends the process says nothing. A message that comes back gets a mark
//! before its run, in a bucket of the deployment's: how many runs of it began.
//! A message that passes at its first delivery costs no read and no write.

use std::cell::{Cell, RefCell};

use super::*;
use bus::{KvWrite, Number};

/// The runs of a message after which it is not run again.
const MOST: i64 = MAX_DELIVERIES;
/// The most a message waits for the bucket, before its run or after it.
const WITHIN: Duration = Duration::from_secs(2);
/// How long a bucket that did not answer, or refused, is not asked again: a
/// flow stands behind each wait for it.
const LEFT_ALONE: Duration = Duration::from_secs(30);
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
    /// A hold begins, for a system that is down (ADR-0040): the run that led
    /// to it ended, and the hold counts none. Said before the first wait, as
    /// a process that ends during the hold says nothing. Said too of a run
    /// that found no room among the runs, which counts none.
    Held,
    /// [`End::Left`] of the run that ended a hold: the mark came down as the
    /// hold began, and says this run again.
    LeftAfterHold,
}

/// What the mark says from then on.
#[derive(Clone, Copy, Debug, PartialEq)]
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
        End::LeftAfterHold => Mark::Says(runs.min(MOST - 1)),
        End::Held if delivered >= 2 => Mark::Says(runs - 1),
        _ => Mark::Same,
    }
}

fn delivered(msg: &bus::Message) -> i64 {
    msg.delivery().map_or(1, |d| d.delivered)
}

/// Since when the bucket has not answered: said once, and once it answers
/// again. Shared with the thread that hears of a mark nobody waits for.
#[derive(Clone, Default)]
struct Answers(Arc<Mutex<Option<Instant>>>);

impl Answers {
    fn since(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether the bucket is asked at `now`.
    fn asked(&self, now: Instant) -> bool {
        self.since().is_none_or(|since| now.saturating_duration_since(since) >= LEFT_ALONE)
    }

    /// What it answered at `now`, or none.
    fn heard<T>(&self, now: Instant, word: Result<T, String>) -> Option<T> {
        let mut since = self.since();
        match word {
            Ok(word) => {
                if since.take().is_some() {
                    eprintln!("[vejas] the runs of a message are counted again");
                }
                Some(word)
            }
            Err(e) => {
                if since.replace(now).is_none() {
                    eprintln!("[vejas] the runs of a message are not counted: {e}; deliveries are counted meanwhile");
                }
                None
            }
        }
    }
}

/// The marks of what one flow reads, in the deployment's bucket.
pub(crate) struct Runs<'a> {
    js: &'a bus::JetStream,
    bucket: bus::KvConfig,
    /// The bucket, once a mark was asked for.
    kept: RefCell<Option<bus::Kv>>,
    answers: Answers,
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
    pub(crate) fn of(js: &'a bus::JetStream) -> Self {
        let bucket = bus::KvConfig {
            bucket: vejas_connector::names::here().runs.clone(),
            history: 1,
            max_age: KEPT,
            ..Default::default()
        };
        Runs { js, bucket, kept: RefCell::default(), answers: Answers::default(), refused: Cell::default() }
    }

    /// The consumer is the one that gave the message: a flow may read through
    /// several, and each counts its own runs.
    fn key_of(&self, msg: &bus::Message) -> Option<String> {
        let consumer = msg.consumer()?;
        msg.delivery().map(|d| key(consumer, d.stream_seq, d.stored))
    }

    /// The bucket's word on the number of a key, or none ([`Answers`]).
    fn number(&self, key: &str, change: Number) -> Option<u64> {
        if !self.answers.asked(Instant::now()) {
            return None;
        }
        let held = self.js.number(&mut self.kept.borrow_mut(), &self.bucket, key, change, WITHIN);
        self.answers.heard(Instant::now(), held)
    }

    /// Before the run of a message, at its delivery `delivered`, which the
    /// loop has read: a first one reads nothing more.
    pub(crate) fn begin(&self, msg: &bus::Message, delivered: i64) -> Next {
        next(delivered, || {
            let key = self.key_of(msg)?;
            self.number(&key, Number::Up { most: MOST as u64 }).map(|held| held as i64)
        })
    }

    /// Once its delivery ended. Nothing waits for a mark that goes, nor for that of a first run that
    /// failed, once the bucket is open: the message comes back after its ack
    /// wait or its service's delay, and a flow that fails on every message
    /// keeps its pace. The other marks are written before the bus has the
    /// message back.
    pub(crate) fn ended(&self, msg: &bus::Message, runs: i64, end: End) {
        let mark = after(delivered(msg), runs, end);
        let Some(key) = (mark != Mark::Same).then(|| self.key_of(msg)).flatten() else { return };
        let first = delivered(msg) < 2;
        match (mark, self.kept.borrow().as_ref()) {
            (Mark::Says(runs), Some(kv)) if first => {
                if self.answers.asked(Instant::now()) {
                    let answers = self.answers.clone();
                    kv.send(runs.to_string().as_bytes(), KvWrite::Put(key), move |written, _| {
                        answers.heard(Instant::now(), written);
                    });
                }
                return;
            }
            // a mark that stays ends with its age
            (Mark::Gone, kept) => {
                if let Some(kv) = kept {
                    kv.send(b"", KvWrite::Delete(key), |_, _| {});
                }
                return;
            }
            _ => {}
        }
        let Mark::Says(runs) = mark else { return };
        self.number(&key, Number::Set(runs.max(0) as u64));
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
        use End::{Held, Left, LeftAfterHold, Settled};
        use Mark::{Gone, Same, Says};
        use Next::{Run, Unended};
        // delivered, what the mark holds (None: the bucket does not say),
        // what comes of it, how it ends, what the mark says then
        let table = [
            (1, None, Run(1), Settled, Same),
            (1, None, Run(1), Left, Says(1)),
            (1, None, Run(1), Held, Same),
            // delivered and never run, or a run that said nothing
            (2, Some(0), Run(1), Settled, Gone),
            (2, Some(0), Run(1), Left, Same),
            (2, Some(1), Run(2), Left, Same),
            // held for a system that is down: its run counts none
            (2, Some(1), Run(2), Held, Says(1)),
            (9, Some(0), Run(1), Held, Says(0)),
            // the run that ended a hold, to be tried again, counts
            (1, None, Run(1), LeftAfterHold, Says(1)),
            (2, Some(1), Run(2), LeftAfterHold, Says(2)),
            (6, Some(4), Run(5), LeftAfterHold, Says(4)),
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
    fn a_bucket_that_did_not_answer_is_left_alone_for_a_while() {
        let (answers, at) = (Answers::default(), Instant::now());
        assert!(answers.asked(at));
        assert_eq!(answers.heard::<u64>(at, Err("no answer".into())), None);
        assert!(!answers.asked(at + LEFT_ALONE - Duration::from_millis(1)));
        assert!(answers.asked(at + LEFT_ALONE));
        assert_eq!(answers.heard(at + LEFT_ALONE, Ok(3)), Some(3));
        assert!(answers.asked(at + LEFT_ALONE));
    }

    /// `cargo test flows:: -- --ignored`.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_message_has_a_key_and_a_letter_id_of_its_consumer() {
        let server = crate::flows::hold::tests::Server::start();
        let first = "flow_orders";
        let second = vejas_connector::durable::of_subject(first, "vx.in");
        let (one, two) = (server.message(first), server.message(&second));
        let runs = Runs::of(&server.js);
        let (one_key, two_key) = (runs.key_of(&one).unwrap(), runs.key_of(&two).unwrap());
        assert!(one_key.starts_with("flow_orders.1."), "{one_key}");
        assert!(two_key.starts_with(&format!("{second}.1.")), "{two_key}");
        let id = |msg: &bus::Message| letter_id(msg.consumer().unwrap(), "v1", "T", MessageMark::of(msg));
        assert_ne!(id(&one), id(&two));
    }

    #[test]
    fn a_key_holds_what_makes_one_message_and_only_what_a_key_takes() {
        assert_eq!(key("flow_pay", 7, Some(1_700_000_000_123_456_789)), "flow_pay.7.1700000000");
        assert_eq!(key("flow_a.b é", 1, None), "flow_a=2eb=20=c3=a9.1.0");
        assert_ne!(key("flow_a-b", 1, None), key("flow_a_b", 1, None));
    }
}
