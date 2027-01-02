//! Where a detect unit with state stands on its stream, and what follows
//! from it: pure functions, without the bus and without the engine.

use super::*;
use connectors::{Head, Position};

/// The numbers a consumer gives its deliveries: one more each time, from 1. A
/// unit with state makes its consumer at each start, so it knows the next
/// one. Another number says that a delivery never came, or that the bus lost
/// where the consumer was. A message not taken then comes later, behind
/// messages stored after it: the unit starts again after what its engine
/// holds, and reads the stream in order from there.
#[derive(Debug)]
pub(super) struct Order {
    next: u64,
}

impl Order {
    /// A consumer that has delivered nothing.
    pub(super) fn new() -> Self {
        Order { next: 1 }
    }

    /// The delivery in hand has this number. An error says what is missing.
    pub(super) fn take(&mut self, number: u64) -> Result<(), String> {
        let next = self.next;
        if number == next {
            self.next += 1;
            return Ok(());
        }
        Err(match number.checked_sub(next) {
            Some(1) => format!("delivery {next} of its consumer never came"),
            Some(_) => format!("deliveries {next} to {} of its consumer never came", number - 1),
            None => format!("the bus went back to delivery {number} of its consumer, after {}", next - 1),
        })
    }
}

/// Where the unit stands: at the last message of the stream that its engine
/// took in, or that is a dead letter.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Stand {
    /// How many times the stream lost its last messages and gave their
    /// sequences to others ([`Ground::CutBack`]): a sequence is compared
    /// with those of its own era only.
    pub(super) era: u64,
    /// The message's sequence; 0 before the first.
    pub(super) seq: u64,
    /// When the stream stored it, where something says it.
    pub(super) stored: Option<i64>,
    /// The latest time one of the messages it took was stored at. The bus's
    /// clock can step back: `stored` can then be earlier than this.
    latest: Option<i64>,
    /// How far on the stream the unit read all that was for it, when that is
    /// past `seq`: what is there was others'. It only says what the stream
    /// let go unread ([`aged_out`]); the unit reads from `seq` on.
    looked: u64,
    /// The last message its engine was fed: what silence raises is named
    /// after that one. A dead letter that the engine never took, or what the
    /// stream let go, moves the unit past it.
    pub(super) fed: MessageMark,
    /// The latest time its engine was told ([`connectors::Snapshot::told`]).
    pub(super) told: Option<i64>,
}

impl Stand {
    pub(super) fn at(era: u64, seq: u64, stored: Option<i64>) -> Self {
        Stand { era, seq, stored, latest: stored, looked: 0, fed: MessageMark { seq, stored }, told: None }
    }

    /// The last message its engine was fed, when the unit stands past it: a
    /// snapshot says it then.
    pub(super) fn fed_before(&self) -> Option<MessageMark> {
        Some(self.fed).filter(|fed| *fed != MessageMark { seq: self.seq, stored: self.stored })
    }

    /// The same place, with what a snapshot says of the last message fed.
    pub(super) fn with_fed(self, before: Option<MessageMark>) -> Self {
        Stand { fed: before.unwrap_or(self.fed), ..self }
    }

    /// The same place, once its engine was told this time.
    pub(super) fn told_by(self, told: Option<i64>) -> Self {
        Stand { told: self.told.max(told), ..self }
    }

    /// The same place, with all that was for the unit read up to `seq`.
    pub(super) fn looked_to(self, seq: u64) -> Self {
        Stand { looked: self.looked.max(seq), ..self }
    }

    /// How far the unit read all that was for it.
    pub(super) fn read_to(&self) -> u64 {
        self.looked.max(self.seq)
    }

    /// The same place, once the stream said when it stored the message there.
    pub(super) fn stored_at(self, found: Option<i64>) -> Self {
        let stored = self.stored.or(found);
        let fed = self.fed_before().unwrap_or(MessageMark { seq: self.seq, stored });
        Stand { stored, latest: self.latest.max(stored), fed, ..self }
    }

    /// Further on the same stream, with nothing left to read between.
    pub(super) fn moved_to(self, seq: u64, stored: Option<i64>) -> Self {
        Stand { seq, stored, ..self }
    }

    /// Back at `seq`, on a stream that gives the sequences after it again: the
    /// one of the last message fed too.
    pub(super) fn back_to(self, seq: u64, stored: Option<i64>) -> Self {
        Stand { era: self.era + 1, seq, stored, looked: 0, fed: MessageMark { seq, stored }, ..self }
    }

    /// The unit took this message already: it is a copy. A message at or
    /// before where the unit stands that was stored later than all it took is
    /// another one: the stream gave the sequence again.
    pub(super) fn has(&self, mark: MessageMark) -> bool {
        mark.seq <= self.seq
            && match (mark.stored, self.latest) {
                (Some(stored), Some(latest)) => stored <= latest,
                _ => true,
            }
    }

    /// The unit takes this message, and stands at it.
    pub(super) fn take(&mut self, mark: MessageMark) {
        self.pass(mark);
        self.fed = mark;
    }

    /// The unit goes past this message, which its engine does not take.
    pub(super) fn pass(&mut self, mark: MessageMark) {
        if mark.seq <= self.seq {
            self.era += 1;
            self.looked = 0;
            self.fed = mark;
        }
        self.seq = mark.seq;
        self.stored = mark.stored;
        self.latest = self.latest.max(mark.stored);
    }
}

/// The stream as it is `now` is another one than the one made at `created`,
/// which stored what the unit took last. Two names alone do not say it: the
/// servers of a cluster can each give one stream a time of its own. A stream
/// made before that message was stored, or that holds one stored no later, is
/// the stream that stored it.
fn another(stand: &Stand, created: Option<i64>, now: &bus::StreamState) -> bool {
    let (Some(before), Some(made)) = (created, now.created) else { return false };
    let since = now.first_stored.map_or(made, |first| first.min(made));
    before != made && stand.stored.is_none_or(|took| took < since)
}

/// Whether a version without state, whose consumers acked up to `seq` of the
/// stream as it is `now`, read after the snapshot that stands at `stand`. Its
/// consumers are of this stream: on one made since the snapshot, whatever the
/// two sequences.
pub(super) fn read_after(stand: &Stand, created: Option<i64>, now: &bus::StreamState, seq: u64) -> bool {
    another(stand, created, now) || seq > stand.seq
}

/// Where a unit begins, which stream that is of when something says it, and
/// how far something says that it read. At the snapshot that decides (`stand`,
/// of the stream made at `created`), unless a consumer of the unit acked
/// further on the stream as it is `now` (`floor`): then there, but the
/// snapshot still says how far it read, as the server moves a floor past what
/// the stream let go too. A unit that never ran begins before the first
/// message that the stream holds, or will hold.
pub(super) fn begins(
    stand: Option<Stand>,
    created: Option<i64>,
    floor: Option<u64>,
    now: &bus::StreamState,
) -> (Stand, Option<i64>, u64) {
    let of_now = stand.is_none_or(|stand| !another(&stand, created, now));
    match (stand, floor) {
        (Some(stand), floor) if floor.is_none_or(|floor| of_now && floor <= stand.seq) => (stand, created, stand.read_to()),
        (stand, Some(floor)) => match stand.filter(|_| of_now) {
            Some(before) => {
                let stand = Stand::at(before.era, floor, None).looked_to(before.looked);
                (stand, now.created, before.read_to())
            }
            None => (Stand::at(0, floor, None), now.created, floor),
        },
        (_, None) => {
            let before = now.first_seq.saturating_sub(1);
            (Stand::at(0, before, None), now.created, before)
        }
    }
}

/// What the stream says of where the unit stands ([`ground`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Ground {
    /// What the unit took is there, or cannot be compared any more: it went
    /// since, or nothing says when it was stored. The unit reads what follows.
    Same,
    /// Another stream was made under the same name. The unit reads it from
    /// its first message.
    Remade,
    /// The stream lost its last messages, the one the unit stands at with
    /// them, as after a power cut or once its files were put back: it gives
    /// their sequences to others. The unit reads what was stored after this
    /// time.
    CutBack(i64),
    /// The stream ends before where the unit stands, and nothing says when
    /// what the unit took was stored. The unit reads what comes after the
    /// stream's end; what the stream was given since is not told from what
    /// the unit took.
    PastEnd,
}

/// What the stream `now` says of a unit that stands at `stand` on the stream
/// made at `created`, given when the message at that sequence was stored
/// (`found`, none when the stream holds none there).
pub(super) fn ground(stand: &Stand, created: Option<i64>, now: &bus::StreamState, found: Option<i64>) -> Ground {
    if another(stand, created, now) {
        return Ground::Remade;
    }
    let same = match found {
        Some(stored) => stand.stored.is_none_or(|took| took == stored),
        None => stand.seq <= now.last_seq,
    };
    match stand.stored {
        _ if same => Ground::Same,
        Some(took) => Ground::CutBack(took),
        None => Ground::PastEnd,
    }
}

/// The sequences between the last one the unit read up to ([`begins`]) and
/// the stream's first message: what they held went before the unit read it.
pub(super) fn aged_out(read_to: u64, first_seq: u64) -> u64 {
    first_seq.saturating_sub(read_to.saturating_add(1))
}

/// How far the reader of a unit received all that was for it, to tell what
/// the stream let go first. A reader whose pull waits for each message misses
/// none, whatever others publish: what goes counts only while it is behind.
#[derive(Debug)]
pub(super) struct Reach {
    /// Up to there it received all that was for it, or `missed` said what
    /// went.
    place: u64,
    /// The messages it received after that.
    received: u64,
    /// Since then, more waited for it than it had received, or it was away.
    behind: bool,
    /// When its last round of pulls ended.
    round: Instant,
    /// When it last asked the stream, whether that answered or not.
    pub(super) asked: Instant,
    /// How often it asks while it is behind.
    every: Duration,
}

impl Reach {
    /// A reader that starts after `place`, on a stream whose first message
    /// was `first` as the unit was placed: what went before was said then.
    pub(super) fn after(place: u64, first: u64, every: Duration, now: Instant) -> Self {
        Reach { place, received: 0, behind: place >= first, round: now, asked: now, every }
    }

    /// A round of pulls takes less than a second. More than two after the
    /// last one, the reader was away: no pull waited for what came.
    fn away(&mut self, now: Instant) {
        self.behind |= now.duration_since(self.round) > Duration::from_secs(2);
    }

    /// It received the message at `seq`, and `more` waited behind that one.
    pub(super) fn receives(&mut self, seq: u64, more: u64, now: Instant) {
        self.away(now);
        self.received += 1;
        if more > 0 && !self.behind {
            (self.place, self.received, self.behind) = (seq, 0, true);
        }
    }

    /// A round of pulls ended, the reader's `last` or not: whether to ask the
    /// stream now. Seldom while the reader is not behind, only to know how
    /// far it got.
    pub(super) fn asks(&mut self, last: bool, now: Instant) -> bool {
        self.away(now);
        self.round = now;
        let since = now.duration_since(self.asked);
        if self.behind { last || since >= self.every } else { since >= self.every.saturating_mul(LOOK_EVERY) }
    }

    /// The server said that the consumer gave what it had up to `given`, with
    /// `more` left, and then that the stream starts at `first`: how many
    /// sequences went, at most, that the reader did not receive.
    pub(super) fn missed(&mut self, given: u64, more: u64, first: u64) -> u64 {
        let gone = first.saturating_sub(1);
        let place = self.place.max(given).max(gone);
        // As many as it can have received past what went are not among it.
        let had = self.received.saturating_sub(place - gone);
        let missed = if self.behind { gone.saturating_sub(self.place).saturating_sub(had) } else { 0 };
        (self.place, self.received, self.behind) = (place, 0, more > 0);
        missed
    }
}

/// More than half of what the stream holds `now` came after `read_to`, or it
/// holds nothing from before it any more.
pub(super) fn is_old(read_to: u64, now: &bus::StreamState) -> bool {
    read_to + 1 < now.first_seq + now.last_seq.saturating_sub(now.first_seq) / 2
}

/// Which of a unit's snapshots decides of a start.
#[derive(Debug, PartialEq)]
pub(super) enum Choice<'a> {
    /// The furthest is of the unit's program: it is restored.
    Restore(&'a Head),
    /// The furthest is of another version: nothing is restored, and the unit
    /// starts after it. What it read, and raised, under that version is not
    /// read again.
    After(&'a Head),
}

/// The snapshot names no stream, and stands at no message of one: its unit
/// read none, or nothing yet. It says of no stream where to start.
fn nowhere(at: &Position) -> bool {
    at.stream_created.is_none() && at.seq == 0
}

/// Whether a unit has snapshots and none of them stands on a stream, as those
/// of a rule of timers alone. One stored under the unit's `place` that does not
/// say its program can be of an earlier release, which did not say where it
/// stood, and one whose bytes are gone says nothing: neither counts.
pub(super) fn of_no_stream(heads: &[Head], place: &str) -> bool {
    let says_none = |head: &Head| nowhere(&head.at) && !head.gone && !(head.object == place && head.text.is_none());
    !heads.is_empty() && heads.iter().all(says_none)
}

/// Of a unit's snapshots, the one that decides of its start, whatever the
/// holding that took it, so that every start picks the same.
///
/// A unit that `reads` the stream made at `now` starts from the one that
/// stands furthest, whatever its version: those of the stream as it is now
/// before those of another one of its name, which a backup put back can have
/// made older. One that names no stream was taken by an earlier release: it
/// stands before the others, unless it was taken after all of them, by a
/// runtime put back to that release. At one place, one whose bytes are not
/// known to be gone, one of the program `version`, the one taken last, then
/// by the object's name.
///
/// For a unit that reads no stream, no place says anything: one of its
/// version comes first, whatever the others stand at.
pub(super) fn choice<'a>(heads: &'a [Head], version: &str, text: &str, reads: bool, now: Option<i64>) -> Option<Choice<'a>> {
    // a comment more or less is the same program; a snapshot that does not say
    // its text is told by its version
    let ours = |head: &Head| head.text.as_ref().map_or(head.version == version, |of| of == text);
    let named = heads.iter().filter(|head| head.at.stream_created.is_some()).map(|head| head.taken_at).max();
    let place = |head: &Head| {
        let since = head.at.stream_created.is_none() && !nowhere(&head.at) && named.is_none_or(|named| head.taken_at > named);
        (since, now.is_some() && head.at.stream_created == now, head.at)
    };
    let decides = match reads {
        true => heads.iter().max_by_key(|head| (place(head), !head.gone, ours(head), head.taken_at, &head.object)),
        false => heads.iter().max_by_key(|head| (ours(head), !head.gone, head.taken_at, &head.object)),
    }?;
    Some(if ours(decides) { Choice::Restore(decides) } else { Choice::After(decides) })
}

/// Where the snapshot that decides, one of `heads`, says that its unit
/// stands: none when it says of no stream where to start. One that names no
/// stream is in no era of those that name theirs: it stands past them, as it
/// was taken after them.
pub(super) fn stand_of(at: Position, stored: Option<i64>, heads: &[Head]) -> Option<Stand> {
    let past = |head: &Head| head.at.stream_created.map(|_| head.at.era + 1);
    let era = if at.stream_created.is_some() { at.era } else { heads.iter().filter_map(past).max().unwrap_or(0) };
    (!nowhere(&at)).then(|| Stand::at(era, at.seq, stored))
}

/// No try at a snapshot comes sooner after the last than this: nine times as
/// long as that one took, so that a rule gives a tenth of its time to its
/// snapshots. Never more than a minute, past 7 s of a snapshot: the alerts since
/// the last one are raised again after a crash, and a stream drops their copies
/// for two minutes.
fn pause(took: Duration) -> Duration {
    took.saturating_mul(9).min(Duration::from_secs(60))
}

/// When a unit's last try at a snapshot ended, and how long it took.
pub(super) struct Pace {
    ended: Instant,
    took: Duration,
    /// The longest time between two snapshots that was said.
    said: Option<Duration>,
}

impl Pace {
    pub(super) fn new(now: Instant) -> Self {
        Pace { ended: now, took: Duration::ZERO, said: None }
    }

    /// A try that began at `began` ended at `ended`, stored or refused.
    pub(super) fn tried(&mut self, began: Instant, ended: Instant) {
        self.ended = ended;
        self.took = ended.duration_since(began);
    }

    /// A snapshot is due, for a unit that owes one: once the pause after the
    /// last try is over, `every` after that try, or once `every_messages`
    /// messages moved the state since. Once the store refused one, the next
    /// try waits for its time.
    pub(super) fn due(&self, now: Instant, messages: u64, refused: u32, every_messages: u64, every: Duration) -> bool {
        let since = now.saturating_duration_since(self.ended);
        since >= pause(self.took) && (since >= every || (refused == 0 && messages >= every_messages))
    }

    /// How long after the last try the next one comes, when `every` asks
    /// for it.
    pub(super) fn wait(&self, every: Duration) -> Duration {
        every.max(pause(self.took))
    }

    /// What to say of the snapshot of `bytes` that the last try stored, when
    /// its pause is longer than `every`: once, and again each time the time
    /// between two snapshots has doubled.
    pub(super) fn slow(&mut self, bytes: usize, every: Duration) -> Option<String> {
        let pause = pause(self.took);
        let one_every = self.took + pause;
        if pause <= every || self.said.is_some_and(|said| one_every < said.saturating_mul(2)) {
            return None;
        }
        self.said = Some(one_every);
        Some(format!(
            "its snapshot takes {:.1} s ({:.1} MB): one every {:.0} s; after a crash the rule reads again what came \
             since the last one",
            self.took.as_secs_f64(),
            bytes as f64 / 1e6,
            one_every.as_secs_f64(),
        ))
    }
}

/// The consumer holds nothing more for the unit, by what the server says of
/// it: nothing to deliver, and no ack to wait for but those of `letters`
/// messages that wait for their dead letter.
pub(super) fn all_read(consumer: &Value, letters: usize) -> bool {
    consumer["num_pending"].as_u64() == Some(0)
        && consumer["num_ack_pending"].as_u64().is_some_and(|waiting| waiting <= letters as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where a snapshot taken at `stand` stands, on the stream made at `created`.
    fn position(stand: &Stand, created: i64) -> Position {
        Position { stream_created: Some(created), era: stand.era, seq: stand.seq }
    }

    fn mark(seq: u64, stored: i64) -> MessageMark {
        MessageMark { seq, stored: Some(stored) }
    }

    /// A stream made at `created`, whose first message, when it holds one, was
    /// stored then.
    fn stream(created: i64, first_seq: u64, last_seq: u64) -> bus::StreamState {
        let messages = if last_seq > 0 { (last_seq + 1).saturating_sub(first_seq) } else { 0 };
        let first_stored = (messages > 0).then_some(created);
        bus::StreamState { first_seq, last_seq, messages, consumers: 0, max_age: Duration::ZERO, created: Some(created), first_stored }
    }

    /// The same, its first message stored at `first`.
    fn holds_from(first: i64, stream: bus::StreamState) -> bus::StreamState {
        bus::StreamState { first_stored: Some(first), ..stream }
    }

    #[test]
    fn a_unit_takes_its_consumers_deliveries_one_after_the_other() {
        let mut order = Order::new();
        for number in 1..=40 {
            assert_eq!(order.take(number), Ok(()));
        }
        assert_eq!(order.take(42).unwrap_err(), "delivery 41 of its consumer never came");
        assert_eq!(order.take(105).unwrap_err(), "deliveries 41 to 104 of its consumer never came");
        assert_eq!(order.take(33).unwrap_err(), "the bus went back to delivery 33 of its consumer, after 40");
        assert_eq!(order.take(41), Ok(()), "what was refused was not taken");
        // the first deliveries of all can be missing too
        assert_eq!(Order::new().take(3).unwrap_err(), "deliveries 1 to 2 of its consumer never came");
    }

    #[test]
    fn a_copy_is_at_or_before_where_the_unit_stands_and_stored_no_later() {
        let mut stand = Stand::at(0, 28, Some(1_000));
        for (mark, copy, why) in [
            (mark(28, 1_000), true, "the message it stands at"),
            (mark(27, 990), true, "one before it"),
            (mark(29, 1_010), false, "the next one"),
            (mark(25, 1_500), false, "another message the stream gave an old sequence"),
            (mark(28, 1_500), false, "the same, at the sequence it stands at"),
            (mark(29, 900), false, "the next one, stored once the bus's clock stepped back"),
        ] {
            assert_eq!(stand.has(mark), copy, "{why}");
        }
        // once the clock stepped back, what came before the step is a copy still
        stand.take(mark(29, 900));
        assert!(stand.has(mark(28, 1_000)) && stand.has(mark(29, 900)));
        assert_eq!((stand.era, stand.seq, stand.stored), (0, 29, Some(900)));
        // a snapshot that does not say when its message was stored: the sequence alone
        let old = Stand::at(0, 28, None);
        assert!(old.has(mark(28, 5_000)) && !old.has(mark(29, 1)));
    }

    #[test]
    fn a_unit_that_goes_back_to_a_lower_sequence_stands_further_than_before() {
        let mut stand = Stand::at(0, 28, Some(1_000));
        let before = position(&stand, 7);
        stand.take(mark(25, 1_500));
        assert_eq!((stand.era, stand.seq), (1, 25));
        assert!(position(&stand, 7) > before);
        stand.take(mark(26, 1_600));
        assert_eq!((stand.era, stand.seq), (1, 26), "it goes on in that era");
        let cut = Stand::at(0, 28, Some(1_000)).back_to(20, Some(900));
        assert!(position(&cut, 7) > before, "a start on a stream cut back stands past the snapshots of before");
        assert!(position(&Stand::at(0, 1, None), 8) > position(&stand, 7), "a stream made later is further than any era of one before");
    }

    #[test]
    fn a_unit_stands_past_the_last_message_its_engine_was_fed() {
        let mut stand = Stand::at(0, 10, Some(1_000));
        assert_eq!((stand.fed, stand.fed_before()), (mark(10, 1_000), None), "where it stands");
        stand.pass(mark(11, 1_100));
        assert_eq!((stand.seq, stand.fed_before()), (11, Some(mark(10, 1_000))), "a dead letter that the engine never took");
        assert_eq!(stand.moved_to(40, None).fed_before(), Some(mark(10, 1_000)), "nor what the stream let go");
        assert_eq!(stand.stored_at(Some(7)).fed_before(), Some(mark(10, 1_000)));
        // its snapshot says it, and a start goes on from there
        assert_eq!(Stand::at(0, 11, Some(1_100)).with_fed(stand.fed_before()), stand);
        stand.take(mark(12, 1_200));
        assert_eq!((stand.fed, stand.fed_before()), (mark(12, 1_200), None), "the next message fed");
        assert_eq!(Stand::at(0, 12, Some(1_200)).with_fed(None), stand, "a snapshot that says none: where it stands");
        let old = Stand::at(0, 12, None).stored_at(Some(1_200));
        assert_eq!((old.fed, old.fed_before()), (mark(12, 1_200), None), "one that did not say when, once the stream said it");
        // a stream that gives its sequences again, or another one: the message
        // fed last is of the one before
        stand.pass(mark(13, 1_300));
        assert_eq!(stand.back_to(9, Some(900)).fed, mark(9, 900));
        stand.pass(mark(5, 2_000));
        assert_eq!((stand.era, stand.fed), (1, mark(5, 2_000)));
    }

    #[test]
    fn what_the_stream_says_of_where_the_unit_stands() {
        let stand = Stand::at(0, 28, Some(1_000));
        let unsaid = Stand::at(0, 28, None);
        for (stand, created, now, found, ground_, why) in [
            (stand, Some(7), stream(7, 1, 40), Some(1_000), Ground::Same, "the message it took is there"),
            (stand, Some(7), stream(7, 35, 40), None, Ground::Same, "it aged out, or was deleted: nothing to compare"),
            (stand, Some(7), stream(7, 1, 40), Some(1_500), Ground::CutBack(1_000), "another message has its sequence"),
            (stand, Some(7), stream(7, 1, 24), None, Ground::CutBack(1_000), "the stream ends before it"),
            (stand, Some(7), stream(1_200, 1, 40), Some(1_500), Ground::Remade, "the stream was made again"),
            (stand, Some(7), stream(1_200, 1, 24), None, Ground::Remade, "the same, and it ends before it"),
            (stand, Some(7), stream(1_200, 0, 0), None, Ground::Remade, "the same, and it holds nothing yet"),
            (unsaid, Some(7), stream(9, 1, 40), Some(1_500), Ground::Remade, "two names, and nothing says when what it took was stored"),
            (Stand::default(), Some(7), stream(9, 1, 40), None, Ground::Remade, "two names, and it took nothing yet"),
            // two servers can each name one stream: made before what it took
            // was stored, it is the one that stored it
            (stand, Some(7), stream(9, 1, 40), Some(1_000), Ground::Same, "another server names it, and the message it took is there"),
            (stand, Some(9), stream(7, 1, 40), Some(1_000), Ground::Same, "the same, back on the first server"),
            (stand, Some(7), stream(9, 35, 40), None, Ground::Same, "another server names it, and what it took aged out"),
            (stand, Some(7), stream(9, 1, 40), None, Ground::Same, "another server names it, and what it took was deleted alone"),
            (stand, Some(7), stream(9, 1, 24), None, Ground::CutBack(1_000), "another server names it, and it ends before what it took"),
            (stand, Some(7), stream(9, 1, 40), Some(1_500), Ground::CutBack(1_000), "not made again: it was there as what the unit took was stored"),
            // a backup put back on several servers: some name it by the time
            // of the restore, and its messages keep theirs
            (stand, Some(7), holds_from(500, stream(2_000, 1, 40)), Some(1_000), Ground::Same, "put back, with what it took"),
            (stand, Some(7), holds_from(1_000, stream(2_000, 28, 40)), Some(1_000), Ground::Same, "put back, from what it took on"),
            (stand, Some(7), holds_from(500, stream(2_000, 1, 24)), None, Ground::CutBack(1_000), "put back as it was before what it took"),
            (stand, None, stream(9, 1, 40), Some(1_000), Ground::Same, "its snapshot does not name its stream"),
            (unsaid, Some(7), stream(7, 1, 40), Some(1_500), Ground::Same, "nothing says when what it took was stored"),
            (unsaid, Some(7), stream(7, 1, 24), None, Ground::PastEnd, "the stream ends before it, and nothing says when"),
            (Stand::default(), Some(7), stream(7, 0, 0), None, Ground::Same, "it took nothing yet"),
        ] {
            assert_eq!(ground(&stand, created, &now, found), ground_, "{why}");
        }
    }

    #[test]
    fn a_unit_begins_at_its_snapshot_or_where_its_readers_got_to() {
        let (at, now, again) = (Stand::at(2, 28, Some(1_000)), stream(7, 1, 40), stream(1_200, 1, 40));
        let restored = holds_from(500, stream(2_000, 1, 40));
        for (stand, created, floor, now, begins_, why) in [
            (Some(at), Some(7), None, now, (at, Some(7), 28), "at its snapshot"),
            (Some(at), Some(7), Some(28), now, (at, Some(7), 28), "its readers acked no further"),
            (Some(at), Some(7), Some(33), now, (Stand::at(2, 33, None), Some(7), 28), "they acked further, or the stream let go of what waited"),
            (Some(at.looked_to(90)), Some(7), Some(33), now, (Stand::at(2, 33, None).looked_to(90), Some(7), 90), "it had read all that was for it, further on"),
            (Some(at.looked_to(90)), Some(5), Some(12), again, (Stand::at(0, 12, None), Some(1_200), 12), "its snapshot is of a stream before this one"),
            (Some(at), Some(5), None, again, (at, Some(5), 28), "the same, with no reader: `ground` says that the stream was made again"),
            (Some(at), Some(5), Some(12), now, (at, Some(5), 28), "another server names the stream, which stored what it took: as at its snapshot"),
            (Some(at), Some(5), Some(33), now, (Stand::at(2, 33, None), Some(7), 28), "the same, and its readers acked further"),
            (Some(at), Some(5), Some(12), restored, (at, Some(5), 28), "the stream was put back from a backup, by its time of then"),
            (Some(Stand::at(2, 28, None)), Some(5), Some(12), now, (Stand::at(0, 12, None), Some(7), 12), "two names, and nothing says when what it took was stored"),
            (None, None, Some(12), now, (Stand::at(0, 12, None), Some(7), 12), "it has no snapshot"),
        ] {
            assert_eq!(begins(stand, created, floor, &now), begins_, "{why}");
        }
    }

    #[test]
    fn a_version_without_state_read_after_a_snapshot_it_passed_or_of_a_former_stream() {
        let (at, now) = (Stand::at(0, 28, Some(1_000)), stream(7, 1, 40));
        for (stand, created, now, seq, after, why) in [
            (at, Some(7), now, 33, true, "further"),
            (at, Some(7), now, 28, false, "as far"),
            (at, Some(7), now, 12, false, "before"),
            (at, Some(5), stream(1_200, 1, 40), 12, true, "a stream made since, at a lower sequence"),
            (at, None, stream(1_200, 1, 40), 12, false, "a snapshot that names no stream"),
        ] {
            assert_eq!(read_after(&stand, created, &now, seq), after, "{why}");
        }
        // what it read is not what the stream let go unread
        let (_, _, read_to) = begins(Some(at.looked_to(33)), Some(7), Some(33), &stream(7, 30, 40));
        assert_eq!(aged_out(read_to, 30), 0);
    }

    /// A stream that holds nothing answers that it holds no message at the
    /// sequence asked, which is no fault and no loss.
    #[test]
    fn a_unit_that_took_nothing_has_lost_nothing_on_an_empty_or_a_purged_stream() {
        for (now, why) in [
            (stream(7, 0, 0), "a stream that never held a message"),
            (stream(7, 1, 0), "the same, once it was purged"),
            (stream(7, 41, 40), "a stream purged of its 40 messages"),
        ] {
            let (never_ran, created, read_to) = begins(None, None, None, &now);
            assert_eq!(ground(&never_ran, created, &now, None), Ground::Same, "{why}: a unit that never ran");
            assert_eq!(aged_out(read_to, now.first_seq), 0, "{why}: a unit that never ran");
            // one whose snapshot stands before the first message, at 0
            let (stands_at_0, created, _) = begins(Some(Stand::default()), Some(7), None, &now);
            assert_eq!(ground(&stands_at_0, created, &now, None), Ground::Same, "{why}: a unit that stands at 0");
            // the purge took what the unit had read all of
            assert_eq!(aged_out(Stand::at(0, 0, None).looked_to(now.last_seq).read_to(), now.first_seq), 0, "{why}: a unit that stands at 0, and read all that was for it");
        }
    }

    #[test]
    fn a_quiet_unit_read_the_stream_as_far_as_it_looked() {
        let mut stand = Stand::at(0, 30, Some(300)).looked_to(100);
        assert_eq!((stand.seq, stand.read_to()), (30, 100), "it stands at its last message, and read on");
        assert_eq!(stand.looked_to(60).read_to(), 100, "never less far");
        assert_eq!(aged_out(stand.read_to(), 90), 0, "31 to 89 were others'");
        assert_eq!(aged_out(stand.read_to(), 120), 19, "101 to 119 came after it looked");
        stand.take(mark(140, 1400));
        assert_eq!(stand.read_to(), 140);
        assert!(!stand.has(mark(120, 1500)), "where it looked says nothing of what it took");
        // the stream gives its sequences again: what was read there is void
        let back = Stand::at(0, 30, Some(300)).looked_to(100).back_to(28, None);
        assert_eq!(back.read_to(), 28);
        let mut again = Stand::at(0, 30, Some(300)).looked_to(100);
        again.take(mark(29, 900));
        assert_eq!((again.era, again.read_to()), (1, 29));
    }

    #[test]
    fn a_reader_behind_says_what_the_stream_let_go_before_it_received_it() {
        let (every, start) = (Duration::from_secs(5), Instant::now());
        // It starts after 100, on a stream that holds what comes next: it
        // receives `took` messages up to `given`, `more` are left, and the
        // stream then starts at `first`.
        for (took, given, more, first, missed, why) in [
            (0, 100, 0, 101, 0, "nothing came, and all it had read went"),
            (200, 300, 50, 50, 0, "behind, on what the stream holds still"),
            (400, 500, 0, 501, 0, "it received all of it before it went"),
            (200, 500, 9, 501, 200, "too slow: of 101 to 500, it received 200"),
            (400, 700, 9, 501, 200, "the same, and the last 200 of its 400 are there still"),
            (600, 900, 0, 501, 200, "it caught up since, past what went"),
            (0, 100, 0, 501, 400, "what waited for it went all at once"),
        ] {
            let mut reach = Reach::after(100, 40, every, start);
            for n in 1..=took {
                reach.receives(given - took + n, more + took - n, start);
            }
            assert_eq!(reach.missed(given, more, first), missed, "{why}");
            assert_eq!(reach.missed(given, more, first), 0, "{why}: said once");
        }
    }

    #[test]
    fn a_reader_with_a_pull_that_waits_misses_nothing_of_what_goes() {
        let (every, start) = (Duration::from_secs(5), Instant::now());
        let at = |secs: u64| start + Duration::from_secs(secs);
        // A unit that never ran: the stream's first message moves on before
        // it receives one, and that is not its loss.
        let mut reach = Reach::after(500, 501, every, start);
        assert!(!reach.asks(false, at(1)), "it is not behind: nothing to ask yet");
        reach.receives(900, 3, at(1));
        assert!(!reach.asks(false, at(3)), "behind for 2 s");
        assert!(reach.asks(false, at(5)), "every 5 s while it is behind");
        assert_eq!(reach.missed(900, 0, 851), 0, "what went before its first message was not its");
        reach.asked = at(5);
        // Quiet since, while others publish: it asks each minute how far it got.
        for secs in 6..65 {
            assert!(!reach.asks(false, at(secs)), "second {secs}");
        }
        assert!(!reach.asks(true, at(64)), "nor as it ends");
        assert!(reach.asks(false, at(65)));
        assert_eq!(reach.missed(5_000, 0, 4_001), 0, "what went was others'");
        reach.asked = at(65);
        // A burst: it has all up to the first message of it, whatever went.
        reach.receives(7_000, 99, at(66));
        assert!(reach.asks(true, at(66)), "behind, it asks as it ends");
        assert_eq!(reach.missed(7_000, 0, 7_100), 99, "the rest went before a pull took it");
        assert_eq!(reach.missed(7_000, 0, 9_000), 0, "and it is not behind any more");
        // Away for longer than the stream keeps, then one message.
        reach.receives(12_000, 0, at(80));
        assert!(reach.asks(false, at(80)));
        assert_eq!(reach.missed(12_000, 0, 11_001), 2_001, "at most: nothing says whose they were");
    }

    #[test]
    fn a_quiet_unit_owes_a_snapshot_once_most_of_the_stream_came_after_its_last() {
        // the stream holds 101 to 200
        let now = stream(1, 101, 200);
        assert!(is_old(30, &now), "it holds nothing of what the unit read");
        assert!(is_old(140, &now));
        assert!(!is_old(160, &now), "less than half came after it");
        assert!(!is_old(200, &now));
        // never written to, purged, and one message
        for now in [stream(1, 0, 0), stream(1, 201, 200), stream(1, 200, 200)] {
            assert!(!is_old(now.last_seq, &now), "{} to {}", now.first_seq, now.last_seq);
        }
        assert!(is_old(150, &stream(1, 201, 200)), "purged past it");
    }

    #[test]
    fn what_went_before_the_unit_read_it_is_counted_in_sequences() {
        assert_eq!(aged_out(40, 41), 0, "the next message is there");
        assert_eq!(aged_out(40, 1), 0);
        assert_eq!(aged_out(40, 96), 55, "41 to 95 went");
        assert_eq!(aged_out(0, 0), 0, "an empty stream");
        assert_eq!(aged_out(u64::MAX, 3), 0);
    }

    fn head(object: &str, version: &str, era: u64, seq: u64, taken_at: u64) -> Head {
        let at = Position { stream_created: Some(7), era, seq };
        Head { object: object.into(), version: version.into(), text: None, at, stored: None, taken_at, told: None, gone: false }
    }

    /// The same, of the stream made at `created`, or of none it names.
    fn of(created: Option<i64>, head: Head) -> Head {
        Head { at: Position { stream_created: created, ..head.at }, ..head }
    }

    #[test]
    fn a_snapshot_is_told_by_its_text_and_else_by_its_version() {
        let said = |text: &str, head: Head| Head { text: Some(text.into()), ..of(Some(7), head) };
        let heads = [said("t1", head("a", "v1", 0, 5, 1))];
        assert_eq!(choice(&heads, "v2", "t1", true, Some(7)), Some(Choice::Restore(&heads[0])), "a comment added");
        assert_eq!(choice(&heads, "v1", "t2", true, Some(7)), Some(Choice::After(&heads[0])));
        let before = [of(Some(7), head("a", "v1", 0, 5, 1))];
        assert_eq!(choice(&before, "v1", "t1", true, Some(7)), Some(Choice::Restore(&before[0])), "it says no text");
        assert_eq!(choice(&before, "v2", "t1", true, Some(7)), Some(Choice::After(&before[0])));
    }

    #[test]
    fn the_furthest_snapshot_decides_whatever_its_version() {
        let choice = |heads, version| choice(heads, version, "", true, Some(7));
        let (one, two) = (head("u/1", "v1", 0, 29, 100), head("u/2", "v2", 0, 120, 100));
        let heads = [one.clone(), two.clone()];
        assert_eq!(choice(&heads, "v2"), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&heads, "v1"), Some(Choice::After(&heads[1])), "a rule put back does not go back");
        // at one place, the version's own, whichever was taken last
        let heads = [head("u/1", "v1", 0, 29, 100), head("u/2", "v2", 0, 29, 160)];
        assert_eq!(choice(&heads, "v1"), Some(Choice::Restore(&heads[0])));
        assert_eq!(choice(&heads, "v2"), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&heads, "v3"), Some(Choice::After(&heads[1])), "of two others, the one taken last");
        // of the version's own at one place, the one taken last, then by name
        let heads = [head("u/1", "v1", 0, 29, 160), head("u/2", "v1", 0, 29, 100), head("u/3", "v1", 0, 29, 160)];
        assert_eq!(choice(&heads, "v1"), Some(Choice::Restore(&heads[2])));
        // whose bytes are there: one whose bytes are gone decides alone at its place
        let gone = Head { gone: true, ..heads[2].clone() };
        let heads = [heads[0].clone(), gone.clone(), head("u/4", "v1", 0, 28, 170)];
        assert_eq!(choice(&heads, "v1"), Some(Choice::Restore(&heads[0])));
        assert_eq!(choice(&heads[1..], "v1"), Some(Choice::Restore(&heads[1])));
        // a sequence of a later era is further than a higher one before it
        let heads = [head("u/1", "v1", 0, 28, 100), head("u/2", "v1", 1, 24, 100)];
        assert_eq!(choice(&heads, "v1"), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&[], "v1"), None);
    }

    /// A backup put back gives a stream the time it was first made at: older
    /// than one that was made meanwhile.
    #[test]
    fn a_snapshot_of_the_stream_as_it_is_now_comes_before_any_of_another() {
        let heads = [head("u/1", "v1", 0, 40, 100), of(Some(9), head("u/2", "v1", 0, 3, 160))];
        assert_eq!(choice(&heads, "v1", "", true, Some(7)), Some(Choice::Restore(&heads[0])));
        assert_eq!(choice(&heads, "v1", "", true, Some(9)), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&heads, "v1", "", true, Some(12)), Some(Choice::Restore(&heads[1])), "of two others, the one made last");
        assert_eq!(choice(&heads, "v1", "", true, None), Some(Choice::Restore(&heads[1])), "a server that does not say");
    }

    /// An earlier release keeps one snapshot that names no stream.
    #[test]
    fn a_snapshot_that_names_no_stream_decides_once_it_was_taken_after_the_others() {
        let named = head("u/1", "v1", 2, 123, 100);
        let before = [named.clone(), of(None, head("u", "v1", 0, 90, 80)), of(None, head("u/0", "v1", 0, 99, 100))];
        assert_eq!(choice(&before, "v1", "", true, Some(7)), Some(Choice::Restore(&before[0])), "an upgrade");
        let since = [named.clone(), of(None, head("u", "v1", 0, 240, 134)), of(Some(9), head("u/3", "v1", 0, 4, 90))];
        assert_eq!(choice(&since, "v1", "", true, Some(7)), Some(Choice::Restore(&since[1])), "a release put back since");
        // it stands past those that name the stream, in whatever era
        assert_eq!(stand_of(since[1].at, None, &since), Some(Stand::at(3, 240, None)));
        assert_eq!(stand_of(named.at, Some(9_000), &since), Some(Stand::at(2, 123, Some(9_000))));
        assert_eq!(stand_of(since[1].at, None, &since[1..2]), Some(Stand::at(0, 240, None)), "alone, the first era");
        // one of a unit that read no stream says of none where to start
        let nowhere = of(None, head("u/2", "v2", 0, 0, 500));
        let heads = [named, nowhere.clone()];
        assert_eq!(choice(&heads, "v1", "", true, Some(7)), Some(Choice::Restore(&heads[0])));
        assert_eq!(choice(&heads[1..], "v1", "", true, Some(7)), Some(Choice::After(&heads[1])));
        assert_eq!(stand_of(nowhere.at, None, &heads), None);
    }

    /// What an earlier release left stays beside the holder's own, which a
    /// start restores.
    #[test]
    fn a_holders_snapshot_comes_before_the_one_an_earlier_release_left_and_it_keeps() {
        let theirs = of(None, head("u", "v1", 0, 90, 80));
        let heads = [theirs.clone(), head("u/1", "v1", 0, 123, 100)];
        assert_eq!(choice(&heads, "v1", "", true, Some(7)), Some(Choice::Restore(&heads[1])));
        // whatever sequence theirs stands at, and on a stream made again
        let heads = [of(None, head("u", "v1", 0, 900, 80)), head("u/1", "v1", 0, 4, 100)];
        assert_eq!(choice(&heads, "v1", "", true, Some(7)), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&heads, "v1", "", true, Some(9)), Some(Choice::Restore(&heads[1])));
        // of a unit of timers alone, whose snapshots all name no stream
        let heads = [of(None, head("u", "v1", 0, 0, 80)), of(None, head("u/1", "v1", 0, 0, 100))];
        assert_eq!(choice(&heads, "v1", "", false, None), Some(Choice::Restore(&heads[1])));
    }

    #[test]
    fn a_unit_that_reads_no_stream_restores_the_last_snapshot_of_its_version() {
        let timer = |object: &str, version: &str, taken_at: u64| of(None, head(object, version, 0, 0, taken_at));
        let heads = [head("u/1", "v1", 0, 123, 100), timer("u/2", "v2", 130), timer("u/3", "v2", 160), timer("u/4", "v3", 190)];
        assert_eq!(choice(&heads, "v2", "", false, None), Some(Choice::Restore(&heads[2])));
        assert_eq!(choice(&heads, "v4", "", false, None), Some(Choice::After(&heads[3])), "none of its version");
        let gone = [heads[0].clone(), heads[1].clone(), Head { gone: true, ..heads[2].clone() }];
        assert_eq!(choice(&gone, "v2", "", false, None), Some(Choice::Restore(&gone[1])));
        assert_eq!(choice(&gone[2..], "v2", "", false, None), Some(Choice::Restore(&gone[2])));
        // the version that read the stream, put back
        assert_eq!(choice(&heads, "v1", "", true, Some(7)), Some(Choice::Restore(&heads[0])));
    }

    #[test]
    fn a_snapshot_waits_nine_times_as_long_as_the_last_took() {
        let (every, t0) = (Duration::from_secs(5), Instant::now());
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        // a try that took no time: the two causes alone decide
        let pace = Pace::new(t0);
        let due = |ms, messages, refused| pace.due(at(ms), messages, refused, 1_000, every);
        assert!(due(5_000, 1, 0));
        assert!(due(5_000, 0, 0), "a timer or silence moved the state");
        assert!(!due(4_999, 999, 0));
        assert!(due(1, 1_000, 0));
        assert!(!due(4_999, 5_000, 1), "the store refused the last one");
        assert!(due(5_000, 5_000, 3));
        // one that took 5 s, from 0 to 5 000: 45 s from its end
        let mut pace = Pace::new(t0);
        pace.tried(t0, at(5_000));
        let due = |ms, messages| pace.due(at(ms), messages, 0, 1_000, every);
        assert!(!due(49_999, 5_000), "the messages wait too, from the end of the try");
        assert!(due(50_000, 1_000));
        assert!(due(50_000, 1));
        // one that took 0.2 s: a pause of 1.8 s, then the causes as they are
        let mut pace = Pace::new(t0);
        pace.tried(t0, at(200));
        let due = |ms, messages| pace.due(at(ms), messages, 0, 1_000, every);
        assert!(!due(1_999, 1_000) && due(2_000, 1_000));
        assert!(!due(5_199, 999) && due(5_200, 999));
        // a minute at most
        let mut pace = Pace::new(t0);
        pace.tried(t0, at(60_000));
        assert!(!pace.due(at(119_999), 5_000, 0, 1_000, every));
        assert!(pace.due(at(120_000), 0, 0, 1_000, every));
        // a longer cadence is obeyed as it is
        assert!(!pace.due(at(359_999), 0, 0, 1_000, Duration::from_secs(300)));
    }

    /// An hour of made-up tries and messages, by the turns of a unit.
    #[test]
    fn a_tenth_of_an_hour_at_most_goes_to_snapshots() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut up_to = |most: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % most
        };
        let (every, turn) = (Duration::from_secs(5), Duration::from_millis(100));
        for longest in [20, 1_000, 6_600] {
            let t0 = Instant::now();
            let (mut pace, mut now, mut spent) = (Pace::new(t0), t0, Duration::ZERO);
            while now < t0 + Duration::from_secs(3600) {
                let took = Duration::from_millis(1 + up_to(longest));
                pace.tried(now, now + took);
                now += took;
                spent += took;
                let rate = up_to(2_000);
                let (ended, mut messages) = (now, 0);
                while !pace.due(now, messages, 0, 1_000, every) {
                    now += turn;
                    messages += rate;
                }
                let waited = now - ended;
                let pause = pause(took);
                assert!(waited >= pause && waited <= every.max(pause) + turn, "{waited:?} after a try of {took:?}");
            }
            assert!(spent * 10 <= now - t0, "{spent:?} of {:?}", now - t0);
        }
    }

    #[test]
    fn a_long_pause_is_said_once_and_again_when_it_has_doubled() {
        let (every, t0) = (Duration::from_secs(5), Instant::now());
        let mut pace = Pace::new(t0);
        let mut slow = |ms| {
            pace.tried(t0, t0 + Duration::from_millis(ms));
            pace.slow(220_000_000, every)
        };
        assert_eq!(slow(500), None, "a pause of 4.5 s");
        assert_eq!(
            slow(5_200).as_deref(),
            Some("its snapshot takes 5.2 s (220.0 MB): one every 52 s; after a crash the rule reads again what came since the last one")
        );
        assert_eq!(slow(43_900), None);
        assert!(slow(44_000).is_some());
        assert_eq!(slow(5_200), None);
    }

    #[test]
    fn the_start_is_over_when_the_consumer_holds_nothing_more() {
        let says = |pending: u64, waiting: u64| json!({"num_pending": pending, "num_ack_pending": waiting});
        assert!(all_read(&says(0, 0), 0));
        assert!(!all_read(&says(1, 0), 0), "one is still to deliver");
        assert!(!all_read(&says(0, 1), 0), "one is on its way, or not acked yet");
        assert!(all_read(&says(0, 2), 2), "two wait for their letter");
        assert!(!all_read(&json!({}), 0), "a server that says neither");
    }
}
