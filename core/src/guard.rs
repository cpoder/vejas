//! Marks of the messages in hand, panics, and letters written once.

use super::*;

pub(crate) use vejas_connector::pull::MessageMark;

/// Which message a unit takes in now, and the ones it panicked on (ADR-0015,
/// Amendments D and E), kept by the unit's supervisor across the unit's
/// attempts: a panic unwinds everything an attempt holds, and the next
/// attempt reads here which message was in hand. A detect unit keeps one in
/// its [`PanicGuard`]; a flow keeps its own (`supervise_vjs`).
///
/// A message is the same message when it has the same stream sequence and
/// was stored at the same time, in the same version of the unit. After one
/// panic on it, the unit takes it in once more, alone, once the messages
/// before it are settled. After two, it is a dead letter, and is not taken
/// in again. A new version forgets them: each gets two tries of its own.
///
/// The guard keeps [`MessageGuard::KEPT`] such messages at most, and an
/// attempt starts by forgetting those the consumer acked since. When it
/// holds that many, it keeps the first in the stream: a panic on a message
/// before the last of them takes that one's place, and a panic on a message
/// after them all is not counted, the unit's backoff pacing its restarts
/// until one of them is settled.
///
/// It also counts the messages the unit wrote as dead letters for their
/// panics, in a row: see [`MessageGuard::trips`].
#[derive(Default)]
pub(crate) struct MessageGuard {
    /// The version the attempt runs.
    version: String,
    /// The message in hand: set as the unit takes it in, cleared once that
    /// returns. Its keeper answers for it after a panic.
    pub(crate) in_hand: Option<MessageMark>,
    keeper: Option<bus::Keeper>,
    /// What answers for the messages of the runs done in the round and not
    /// settled yet, in the order they were taken (a flow's).
    unsettled: Vec<bus::Keeper>,
    /// The messages the unit panicked on, by stream sequence.
    pub(crate) suspects: BTreeMap<u64, Suspect>,
    /// The messages written as dead letters for their panics since a run
    /// last passed.
    in_a_row: u32,
}

#[derive(Debug)]
pub(crate) struct Suspect {
    stored: Option<i64>,
    panics: u32,
    /// The last panic's text.
    text: String,
    /// The tries of its dead letter the queue refused.
    refused: u32,
}

impl MessageGuard {
    /// The panics on one message after which it is a dead letter.
    pub(crate) const LIMIT: u32 = 2;
    /// The messages the guard keeps at most.
    pub(crate) const KEPT: usize = 16;
    /// The dead letters in a row after which the unit holds.
    pub(crate) const IN_A_ROW: u32 = 3;

    /// An attempt starts on `version`. The messages of another version are
    /// forgotten, and so are the letters in a row: the unit's file changed,
    /// or a version was promoted. A reload starts a supervisor of its own,
    /// with a guard of its own.
    pub(crate) fn begin(&mut self, version: &str) {
        self.put_down();
        self.unsettled.clear();
        if self.version != version {
            self.suspects.clear();
            self.in_a_row = 0;
        }
        self.version = version.to_string();
    }

    /// The consumer acked every message up to `floor`: none of them comes
    /// back, and the guard forgets them.
    pub(crate) fn acked_to(&mut self, floor: u64) {
        self.suspects.retain(|&seq, _| seq > floor);
    }

    /// The message `mark` is in hand now, and `keeper` answers for it.
    pub(crate) fn take(&mut self, mark: MessageMark, keeper: Option<bus::Keeper>) {
        self.in_hand = Some(mark);
        self.keeper = keeper;
    }

    /// No message is in hand: a panic now is put down to none.
    pub(crate) fn put_down(&mut self) {
        self.in_hand = None;
        self.keeper = None;
    }

    /// The run of the message in hand is done, and is settled with its
    /// round: what answers for its message waits with the others until then.
    pub(crate) fn done(&mut self) {
        self.in_hand = None;
        self.unsettled.extend(self.keeper.take());
    }

    /// The runs done so far are settled, and no message is in hand.
    pub(crate) fn round_settled(&mut self) {
        self.put_down();
        self.unsettled.clear();
    }

    /// Whether the unit panicked on any message the guard keeps.
    pub(crate) fn any(&self) -> bool {
        !self.suspects.is_empty()
    }

    /// How many times the unit panicked on the message `mark`.
    pub(crate) fn panics_on(&self, mark: MessageMark) -> u32 {
        self.suspects
            .get(&mark.seq)
            .filter(|s| s.stored == mark.stored)
            .map_or(0, |s| s.panics)
    }

    /// The text of the last panic on the message at `seq`.
    pub(crate) fn text_of(&self, seq: u64) -> &str {
        self.suspects.get(&seq).map_or("", |s| s.text.as_str())
    }

    /// The unit took the message `mark` in again, and returned: it was not
    /// that message.
    pub(crate) fn passed(&mut self, mark: MessageMark) {
        if self.panics_on(mark) > 0 {
            self.suspects.remove(&mark.seq);
        }
    }

    /// The stream was made again: the messages kept are of the stream that
    /// was.
    fn forget(&mut self) {
        self.suspects.clear();
    }

    /// A run passed: no dead letter in a row stands.
    pub(crate) fn ran(&mut self) {
        self.in_a_row = 0;
    }

    /// The message `mark` is a dead letter for its panics: the guard forgets
    /// it, and counts it in the row.
    pub(crate) fn wrote_letter(&mut self, mark: MessageMark) {
        self.passed(mark);
        self.in_a_row = self.in_a_row.saturating_add(1);
    }

    /// Whether the unit holds the message it would write as a dead letter
    /// now, instead of writing it: the last [`MessageGuard::IN_A_ROW`]
    /// messages it wrote so were written with no run passing since the first
    /// of them. A fault outside the messages (a service edited, a system's
    /// answer, a secret) would otherwise send the stream into the dead
    /// letters, message after message, to be replayed out of their order. A
    /// held unit keeps them, in order, until someone acts.
    pub(crate) fn trips(&self) -> bool {
        self.in_a_row >= Self::IN_A_ROW
    }

    /// How many times the queue refused the dead letter of the message at
    /// `seq`.
    pub(crate) fn refusals(&self, seq: u64) -> u32 {
        self.suspects.get(&seq).map_or(0, |s| s.refused)
    }

    /// The queue refused the dead letter of the message at `seq` once more:
    /// how many times so far.
    pub(crate) fn refused(&mut self, seq: u64) -> u32 {
        self.suspects.get_mut(&seq).map_or(1, |s| {
            s.refused = s.refused.saturating_add(1);
            s.refused
        })
    }

    /// The attempt ended in a panic: put it down to the message in hand, if
    /// there was one. Its stream sequence, and the panics on it so far: none
    /// when the guard, full, does not count it.
    pub(crate) fn panicked(&mut self, text: &str) -> Option<(u64, u32)> {
        let mark = self.in_hand.take()?;
        if let Some(s) = self.suspects.get_mut(&mark.seq).filter(|s| s.stored == mark.stored) {
            s.panics += 1;
            s.text = text.to_string();
            return Some((mark.seq, s.panics));
        }
        // a message the guard does not keep, or another one at that
        // sequence, which takes its place
        if !self.suspects.contains_key(&mark.seq) && self.suspects.len() >= Self::KEPT {
            let last = self.suspects.keys().next_back().copied().unwrap_or(0);
            if mark.seq > last {
                return Some((mark.seq, 0));
            }
            self.suspects.remove(&last);
        }
        let suspect = Suspect { stored: mark.stored, panics: 1, text: text.to_string(), refused: 0 };
        self.suspects.insert(mark.seq, suspect);
        Some((mark.seq, 1))
    }

    /// What answers for the messages taken and not settled when the attempt
    /// ended, in the order they were taken, the one in hand last: the
    /// restart gives them back, so that they come back at once, in that
    /// order, instead of after their ack wait. The server ignores what it
    /// is told of a message acked since, which is not pending any more.
    pub(crate) fn give_back(&mut self) -> Vec<bus::Keeper> {
        let mut back = std::mem::take(&mut self.unsettled);
        back.extend(self.keeper.take());
        back
    }
}

/// What a detect unit's supervisor keeps, across the unit's attempts, of
/// where it panicked (ADR-0015, Amendment D). A panic unwinds the attempt and
/// the engine with it, whose state may hold half an update: the next attempt
/// rebuilds it from the snapshot and the replay, as after any restart, and
/// reads here which message ([`MessageGuard`]), or which snapshot, the engine
/// was taking in.
///
/// After one panic on a message the engine is fed it once more, alone in its
/// batch, once the messages before it are settled and, for a unit with
/// state, a snapshot stands for them. After two it is not fed again: it is a
/// dead letter. A snapshot whose restore panicked twice is not restored
/// again, and the state is rebuilt from the stream (`detects::rebuild`): a
/// message the engine panics on as the rebuild feeds it is passed by the next
/// one.
///
/// The guard also keeps the messages a unit with a store wrote as dead
/// letters since its last snapshot: a restart from an earlier snapshot
/// replays them, and none is written again, however many other messages
/// panicked since. One the engine never took in (it panicked on it twice, or
/// no delivery brings it) is acked without being fed. One the engine took in
/// before it failed is fed again, so that the state rebuilt holds it as the
/// state before did, and so is one whose payload is not an event: what silence
/// had closed as it came closes there again.
#[derive(Default)]
pub(crate) struct PanicGuard {
    /// The message the engine takes in now, and the one it panicked on.
    pub(crate) message: MessageGuard,
    /// The snapshot the engine restores now: set just before it restores
    /// it, cleared when the restore returns.
    pub(crate) restoring: Option<SnapshotMark>,
    /// The snapshot whose restore panicked, and how many times.
    bad_snapshot: Option<(SnapshotMark, u32)>,
    /// The message that a rebuild of the state feeds now: set and cleared as
    /// `restoring` is.
    pub(crate) rebuilding: Option<MessageMark>,
    /// Those the engine panicked on so: nothing else is held against them.
    passed_over: std::collections::HashSet<MessageMark>,
    /// The messages of this version written as dead letters, until a
    /// snapshot stands for them, by stream sequence, each with the time the
    /// stream stored it and whether the engine took it in.
    lettered: BTreeMap<u64, (Option<i64>, bool)>,
    /// The reader of the attempt before ended: the next start looks at the
    /// message that comes next, which may be one no delivery brings
    /// (`detects::start::pass_unreadable`).
    pub(crate) looks: bool,
    /// This attempt started past such a message: the unit gets further at
    /// each start of that kind, and the next one does not wait longer for it.
    pub(crate) got_past: bool,
}

/// A snapshot as the guard tells one from another: the version it was taken
/// of, the stream sequence it stands for, when it was taken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotMark {
    pub(crate) version: String,
    pub(crate) seq: u64,
    pub(crate) taken_at: u64,
}

impl SnapshotMark {
    pub(crate) fn of(snap: &connectors::Snapshot) -> Self {
        SnapshotMark { version: snap.version.to_string(), seq: snap.seq, taken_at: snap.taken_at }
    }
}

/// What a panic is put down to.
#[derive(Debug, PartialEq)]
pub(crate) enum Blame {
    /// The message at this stream sequence, for the `panics`-th time.
    Message { seq: u64, panics: u32 },
    /// The restore of the snapshot standing for this sequence, for the
    /// `panics`-th time.
    Restore { seq: u64, panics: u32 },
    /// The message at this stream sequence, fed as the state is rebuilt.
    Rebuild { seq: u64 },
    /// None of these: a timer, a tick, a snapshot taken.
    Elsewhere,
}

impl PanicGuard {
    /// The panics on one message after which it is a dead letter, and on the
    /// restore of one snapshot after which it is dropped.
    pub(crate) const LIMIT: u32 = MessageGuard::LIMIT;

    /// An attempt starts on `version`. A message of another version is
    /// forgotten, and so are its letters: the unit reloaded, or its file
    /// changed. Whether this is the first attempt on it.
    pub(crate) fn begin(&mut self, version: &str) -> bool {
        let first = self.message.version != version;
        if first {
            self.lettered.clear();
            self.passed_over.clear();
        }
        self.message.begin(version);
        self.restoring = None;
        self.rebuilding = None;
        first
    }

    /// The message `mark` is a dead letter, and the engine took it in or not:
    /// until a snapshot stands for it, a replay writes it again never, and
    /// feeds it again only if the engine took it in.
    pub(crate) fn lettered(&mut self, mark: MessageMark, taken_in: bool) {
        self.lettered.insert(mark.seq, (mark.stored, taken_in));
    }

    /// Whether the message `mark` is a dead letter no snapshot stands for. A
    /// message at its sequence stored at another time, in a stream made
    /// again that the attempt did not see, is another message.
    pub(crate) fn was_lettered(&self, mark: MessageMark) -> bool {
        self.lettered.get(&mark.seq).is_some_and(|&(stored, _)| stored == mark.stored)
    }

    /// Whether a replay acks the message `mark` without feeding it: a dead
    /// letter no snapshot stands for, which the engine never took in.
    pub(crate) fn skips(&self, mark: MessageMark) -> bool {
        self.lettered.get(&mark.seq) == Some(&(mark.stored, false))
    }

    /// Whether a rebuild of the state leaves the message `mark` out: one that
    /// the engine never took in, or panicked on in a rebuild.
    pub(crate) fn passes_over(&self, mark: MessageMark) -> bool {
        self.skips(mark) || self.passed_over.contains(&mark)
    }

    /// A snapshot stands for every message up to `seq`: no restart replays
    /// them.
    pub(crate) fn snapshot_at(&mut self, seq: u64) {
        self.lettered.retain(|&s, _| s > seq);
    }

    /// The stream was made again: the sequences kept are of the stream that
    /// was, the dead letters' and the suspect's.
    pub(crate) fn stream_made_again(&mut self) {
        self.lettered.clear();
        self.passed_over.clear();
        self.message.forget();
    }

    /// How many times the engine panicked on the message `mark`.
    pub(crate) fn panics_on(&self, mark: MessageMark) -> u32 {
        self.message.panics_on(mark)
    }

    /// The text of the last panic on the message at `seq`.
    pub(crate) fn text_of(&self, seq: u64) -> &str {
        self.message.text_of(seq)
    }

    /// The engine took the message `mark` in again, and returned: it was not
    /// that message.
    pub(crate) fn passed(&mut self, mark: MessageMark) {
        self.message.passed(mark);
    }

    /// The attempt ended in a panic: put it down to what the engine was
    /// taking in.
    pub(crate) fn panicked(&mut self, text: &str) -> Blame {
        if let Some((seq, panics)) = self.message.panicked(text) {
            return Blame::Message { seq, panics };
        }
        if let Some(mark) = self.restoring.take() {
            let seq = mark.seq;
            let panics = match &mut self.bad_snapshot {
                Some((m, n)) if *m == mark => {
                    *n += 1;
                    *n
                }
                _ => {
                    self.bad_snapshot = Some((mark, 1));
                    1
                }
            };
            return Blame::Restore { seq, panics };
        }
        if let Some(mark) = self.rebuilding.take() {
            self.passed_over.insert(mark);
            return Blame::Rebuild { seq: mark.seq };
        }
        Blame::Elsewhere
    }

    /// Whether `mark` is a snapshot whose restore panicked twice: the unit
    /// drops it.
    pub(crate) fn drops(&self, mark: &SnapshotMark) -> bool {
        self.bad_snapshot.as_ref().is_some_and(|(m, n)| m == mark && *n >= Self::LIMIT)
    }
}

impl Blame {
    /// The log line of a panic put down to this, `text` being the panic's.
    pub(crate) fn said(&self, text: &str) -> String {
        match *self {
            Blame::Message { seq, panics: 0 } => format!(
                "panic on the message at stream seq {seq}: {text}; not counted, the unit keeping {} such messages \
                 already: it starts again",
                MessageGuard::KEPT
            ),
            Blame::Message { seq, panics } if panics < PanicGuard::LIMIT => {
                format!("panic on the message at stream seq {seq}: {text}; it is fed once more after the restart")
            }
            Blame::Message { seq, .. } => {
                format!("panic on the message at stream seq {seq}, again: {text}; it is a dead letter after the restart")
            }
            Blame::Restore { seq, panics } if panics < PanicGuard::LIMIT => format!(
                "panic restoring its snapshot (stream seq {seq}): {text}; it is restored once more after the restart"
            ),
            Blame::Restore { seq, .. } => {
                format!("panic restoring its snapshot (stream seq {seq}), again: {text}; it is not restored again")
            }
            Blame::Rebuild { seq } => {
                format!("panic on the message at stream seq {seq} as its state is rebuilt: {text}; the next rebuild passes it")
            }
            Blame::Elsewhere => format!("panic with no message and no snapshot in hand: {text}; it starts again"),
        }
    }
}

/// The id of a unit's dead letter for a message, its `Nats-Msg-Id`
/// (ADR-0015, Amendments D and E): the unit, the version that wrote the
/// letter, and the message: its stream, its sequence there, and when the
/// stream stored it. A letter the queue drops for a copy it holds is then
/// the letter of this very message, never of another one a stream made
/// again gave the same sequence.
pub(crate) fn letter_id(unit: &str, version: &str, stream: &str, mark: MessageMark) -> String {
    let token = connectors::dlq_unit_token(unit);
    match mark.stored {
        Some(at) => format!("{token}:{version}:{stream}:{}:{at}", mark.seq),
        None => format!("{token}:{version}:{stream}:{}", mark.seq),
    }
}

/// A dead letter whose id is [`letter_id`], written once
/// (`connectors::to_dlq_once`): a detect unit's and a flow's.
pub(crate) fn letter_once(js: &bus::JetStream, died: &connectors::Died, id: &str) -> Result<bool, String> {
    #[cfg(feature = "test-faults")]
    faults::letter()?;
    connectors::to_dlq_once(js, died, id)
}
