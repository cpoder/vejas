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
}

impl Stand {
    pub(super) fn at(era: u64, seq: u64, stored: Option<i64>) -> Self {
        Stand { era, seq, stored, latest: stored, looked: 0 }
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
        Stand { stored, latest: self.latest.max(stored), ..self }
    }

    /// Further on the same stream, with nothing left to read between.
    pub(super) fn moved_to(self, seq: u64, stored: Option<i64>) -> Self {
        Stand { seq, stored, ..self }
    }

    /// Back at `seq`, on a stream that gives the sequences after it again.
    pub(super) fn back_to(self, seq: u64, stored: Option<i64>) -> Self {
        Stand { era: self.era + 1, seq, stored, looked: 0, ..self }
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
        if mark.seq <= self.seq {
            self.era += 1;
            self.looked = 0;
        }
        self.seq = mark.seq;
        self.stored = mark.stored;
        self.latest = self.latest.max(mark.stored);
    }

    /// The same place, in the order a unit's snapshots are compared in.
    pub(super) fn position(&self, stream_created: Option<i64>) -> Position {
        Position { stream_created, era: self.era, seq: self.seq }
    }
}

/// Where a unit begins, and which stream that is of when something says it.
/// At the snapshot that decides (`stand`, of the stream made at `created`),
/// unless a consumer of the unit acked further on the stream as it is `now`
/// (`floor`): then there. A unit that never ran begins before the first
/// message that the stream holds, or will hold.
pub(super) fn begins(stand: Option<Stand>, created: Option<i64>, floor: Option<u64>, now: &bus::StreamState) -> (Stand, Option<i64>) {
    let of_now = created.is_none() || now.created.is_none() || created == now.created;
    match (stand, floor) {
        (Some(stand), floor) if floor.is_none_or(|floor| of_now && floor <= stand.seq) => (stand, created),
        (stand, Some(floor)) => {
            let before = stand.filter(|_| of_now).unwrap_or_default();
            (Stand::at(before.era, floor, None).looked_to(before.looked), now.created)
        }
        (_, None) => (Stand::at(0, now.first_seq.saturating_sub(1), None), now.created),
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
    if created.is_some() && now.created.is_some() && created != now.created {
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

/// The sequences between the last one the unit read up to
/// ([`Stand::read_to`]) and the stream's first message: what they held went
/// before the unit read it.
pub(super) fn aged_out(read_to: u64, first_seq: u64) -> u64 {
    first_seq.saturating_sub(read_to.saturating_add(1))
}

/// What a unit that stands at `stand` makes of a look at the stream as it is
/// `now`: how many sequences the stream let go before the unit read them, and
/// where it stands then. `all`: its consumer holds nothing more for it, asked
/// after the stream. `behind`: at the look before, it did. What a unit is
/// behind on can go all at once, and its consumer holds nothing more then
/// either; one that had read all, and has again, read what went between.
pub(super) fn looks(stand: Stand, now: &bus::StreamState, behind: bool, all: bool) -> (u64, Stand) {
    let went = if behind || !all { aged_out(stand.read_to(), now.first_seq) } else { 0 };
    let stand = if went > 0 { stand.looked_to(now.first_seq - 1) } else { stand };
    (went, if all { stand.looked_to(now.last_seq) } else { stand })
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

/// Of a unit's snapshots, the one that stands furthest, whatever its version;
/// at one place, one of the program `version`, then the one taken last, then
/// by the object's name, so that every start picks the same.
pub(super) fn choice<'a>(heads: &'a [Head], version: &str) -> Option<Choice<'a>> {
    let order = |head: &'a Head| (head.at, head.version == version, head.taken_at, &head.object);
    let furthest = heads.iter().max_by_key(|head| order(head))?;
    Some(if furthest.version == version { Choice::Restore(furthest) } else { Choice::After(furthest) })
}

/// A snapshot is due, for a unit that owes one: `every` after the last try,
/// or once `every_messages` messages moved the state since. Once the store
/// refused one, the next try waits for its time.
pub(super) fn due(messages: u64, since: Duration, refused: u32, every_messages: u64, every: Duration) -> bool {
    since >= every || (refused == 0 && messages >= every_messages)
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

    fn mark(seq: u64, stored: i64) -> MessageMark {
        MessageMark { seq, stored: Some(stored) }
    }

    fn stream(created: i64, first_seq: u64, last_seq: u64) -> bus::StreamState {
        bus::StreamState { first_seq, last_seq, messages: (last_seq + 1).saturating_sub(first_seq), max_age: Duration::ZERO, created: Some(created) }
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
        let before = stand.position(Some(7));
        stand.take(mark(25, 1_500));
        assert_eq!((stand.era, stand.seq), (1, 25));
        assert!(stand.position(Some(7)) > before);
        stand.take(mark(26, 1_600));
        assert_eq!((stand.era, stand.seq), (1, 26), "it goes on in that era");
        assert!(Stand::at(0, 1, None).position(Some(8)) > stand.position(Some(7)), "a stream made later is further than any era of one before");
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
            (stand, Some(7), stream(9, 1, 40), Some(1_500), Ground::Remade, "the stream was made again"),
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
        let (at, now) = (Stand::at(2, 28, Some(1_000)), stream(7, 1, 40));
        for (stand, created, floor, begins_, why) in [
            (Some(at), Some(7), None, (at, Some(7)), "at its snapshot"),
            (Some(at), Some(7), Some(28), (at, Some(7)), "its readers acked no further"),
            (Some(at), Some(7), Some(33), (Stand::at(2, 33, None), Some(7)), "they acked further, in the same era"),
            (Some(at.looked_to(90)), Some(7), Some(33), (Stand::at(2, 33, None).looked_to(90), Some(7)), "and it had read all that was for it, further on"),
            (Some(at.looked_to(90)), Some(5), Some(12), (Stand::at(0, 12, None), Some(7)), "its snapshot is of a stream before this one"),
            (Some(at), Some(5), None, (at, Some(5)), "the same, with no reader: `ground` says that the stream was made again"),
            (None, None, Some(12), (Stand::at(0, 12, None), Some(7)), "it has no snapshot"),
        ] {
            assert_eq!(begins(stand, created, floor, &now), begins_, "{why}");
        }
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
            let (never_ran, created) = begins(None, None, None, &now);
            assert_eq!(ground(&never_ran, created, &now, None), Ground::Same, "{why}: a unit that never ran");
            assert_eq!(aged_out(never_ran.seq, now.first_seq), 0, "{why}: a unit that never ran");
            // one whose snapshot stands before the first message, at 0
            let (stands_at_0, created) = begins(Some(Stand::default()), Some(7), None, &now);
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
    fn a_look_says_what_went_before_the_unit_read_it() {
        let at = Stand::at(0, 30, Some(300));
        // the stream holds 101 to 200, and the unit's last message was 30
        let now = stream(1, 101, 200);
        let looked = |behind, all| {
            let (went, stand) = looks(at, &now, behind, all);
            (went, stand.seq, stand.read_to())
        };
        assert_eq!(looked(false, true), (0, 30, 200), "quiet: what went was others', or purged once it was read");
        assert_eq!(looked(true, false), (70, 30, 100), "too slow: 31 to 100 went, and it goes on from there");
        assert_eq!(looked(false, false), (70, 30, 100), "behind since the last look, and by more than the stream keeps");
        assert_eq!(looked(true, true), (70, 30, 200), "what it was behind on went all at once: nothing is left to read");
        // the next look says it no more
        let (_, stand) = looks(at, &now, true, false);
        assert_eq!(looks(stand, &now, true, false), (0, stand));
        // behind on what the stream still holds
        assert_eq!(looks(Stand::at(0, 150, None), &now, true, false), (0, Stand::at(0, 150, None)));
        // a stream never written to, and a unit that took nothing
        assert_eq!(looks(Stand::at(0, 0, None), &stream(1, 0, 0), true, true), (0, Stand::at(0, 0, None)));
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
        Head { object: object.into(), version: version.into(), at: Position { stream_created: Some(7), era, seq }, stored: None, taken_at }
    }

    #[test]
    fn the_furthest_snapshot_decides_whatever_its_version() {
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
        // a sequence of a later era is further than a higher one before it
        let heads = [head("u/1", "v1", 0, 28, 100), head("u/2", "v1", 1, 24, 100)];
        assert_eq!(choice(&heads, "v1"), Some(Choice::Restore(&heads[1])));
        assert_eq!(choice(&[], "v1"), None);
    }

    #[test]
    fn a_snapshot_is_due_by_its_time_or_by_the_messages_and_after_a_refusal_by_its_time() {
        let (short, every) = (Duration::from_secs(1), Duration::from_secs(5));
        assert!(due(1, every, 0, 1_000, every));
        assert!(due(0, every, 0, 1_000, every), "a timer or silence moved the state");
        assert!(!due(999, short, 0, 1_000, every));
        assert!(due(1_000, short, 0, 1_000, every));
        assert!(!due(5_000, short, 1, 1_000, every), "the store refused the last one");
        assert!(due(5_000, every, 3, 1_000, every));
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
