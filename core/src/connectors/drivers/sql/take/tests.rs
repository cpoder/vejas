//! The record of a take, without a database; the last tests start a bus.

use std::collections::BTreeMap;

use vejas_connector::names;

use super::*;
use crate::flows::hold::tests::Server;

const PLACE: &str = "connector:shop.orders";

/// Of rows that nothing tells from others but their texts.
fn after(record: &Record, now: u64, texts: &[&str]) -> Record {
    record.next(now, Some(now), texts.iter().map(|text| (text.as_bytes(), Which::default())))
}

/// Of rows with a key each, and a text.
fn with_keys(record: &Record, now: u64, rows: &[(&str, &str)]) -> Record {
    record.next(now, Some(now), rows.iter().map(|(key, text)| (text.as_bytes(), which([Some(*key)].into_iter()))))
}

fn first(texts: &[&str]) -> Record {
    after(&Record::default(), 1_800_000_000_000_000, texts)
}

fn ids(record: &Record) -> Vec<String> {
    record.rows.iter().map(|row| row.id(PLACE)).collect()
}

fn undone(mut record: Record) -> Record {
    assert_eq!(record.undone(), 0);
    record
}

/// How many of these ids there are, each counted once.
fn distinct(ids: impl IntoIterator<Item = String>) -> usize {
    ids.into_iter().collect::<std::collections::BTreeSet<_>>().len()
}

/// The digest of its mark, its text and its rank, which Python computed here.
#[test]
fn an_id_says_the_unit_and_is_of_one_take() {
    let one = first(&[r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":1}"#]);
    let id = |hex: &str| format!("sql:{PLACE}:{hex}");
    assert_eq!(ids(&one)[0], id("4d62edbf52ca35b26cf24622a276c998"));
    assert_eq!(ids(&one)[2], id("c98e681f09b64b9a56db4561ada149f5"));
    // sent again on purpose: at a later time, at the same, and by a clock that
    // was set back
    let same = [r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":1}"#];
    let two = after(&one, one.mark + 1_000_000, &same);
    let three = after(&two, two.mark, &same);
    let four = after(&three, 5, &same);
    assert!(one.mark < two.mark && two.mark < three.mark && three.mark < four.mark);
    assert_eq!(distinct([&one, &two, &three, &four].into_iter().flat_map(ids)), 12);
}

#[test]
fn a_row_that_comes_again_has_the_id_that_it_had() {
    let one = undone(first(&["a", "b"]));
    let had = ids(&first(&["a", "b"]));
    let two = after(&one, one.mark + 1, &["c", "b", "a"]);
    assert_eq!(ids(&two)[1..], [had[1].clone(), had[0].clone()]);
    assert!(!had.contains(&ids(&two)[0]) && !two.owes());
    // both have come in a take that was committed
    let three = after(&two, two.mark + 1, &["a", "b"]);
    assert_eq!(distinct(ids(&two).into_iter().chain(ids(&three))), 5);
}

/// Rows that come again for ever are met, however long it is before the first
/// one that does, and however many takes their round has.
#[test]
fn a_turn_whose_rows_come_again_is_seen_whatever_their_round() {
    let texts = |take: u64| [format!("{take}a"), format!("{take}b")];
    let take = |texts: &[String]| first(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    for before in 0..40 {
        for round in 1..40 {
            let (mut given, mut takes) = (Round::default(), 0);
            loop {
                // one row of two is of the round, and the other is always new
                let [again, _] = texts(if takes < before { takes } else { before + (takes - before) % round });
                let next = take(&[again, format!("new {takes}")]);
                if given.has_one_of(&next) {
                    break;
                }
                given.add(&next);
                takes += 1;
                assert!(takes <= 2 * before.max(round) + round, "{round} takes after {before}: {takes}");
            }
            // and not before its time
            assert!(takes >= before + round, "{round} takes after {before}: {takes}");
        }
    }
}

#[test]
fn of_two_equal_rows_that_are_owed_each_has_an_id_of_its_own() {
    let had = ids(&first(&["x", "x"]));
    let one = undone(first(&["x", "x"]));
    // one of them, then the other
    let two = after(&one, one.mark + 1, &["x"]);
    assert_eq!(ids(&two), [had[0].clone()]);
    assert!(two.owes());
    let three = after(&two, two.mark + 1, &["x"]);
    assert_eq!(ids(&three), [had[1].clone()]);
    let four = after(&three, three.mark + 1, &["x", "x"]);
    assert_eq!(distinct(had.iter().cloned().chain(ids(&four))), 4);
    // both, with a third one that was not there
    let all = ids(&after(&one, one.mark + 1, &["x", "x", "x"]));
    assert_eq!(all[..2], had[..]);
    assert_eq!(distinct(all), 3);
}

#[test]
fn a_row_that_comes_again_two_takes_later_has_the_id_that_it_had() {
    let had = ids(&first(&["a", "b"]));
    let one = undone(first(&["a", "b"]));
    let two = after(&one, one.mark + 1, &["b", "c"]);
    let three = after(&two, two.mark + 1, &["d", "a"]);
    assert_eq!(ids(&three)[1], had[0]);
    assert!(two.owes() && !three.owes());
}

#[test]
fn a_take_that_is_undone_after_another_one_is_owed_with_it() {
    let had = ids(&first(&["a", "b", "c"]));
    let one = undone(first(&["a", "b", "c"]));
    let two = after(&one, one.mark + 1, &["a", "d"]);
    let also = ids(&two)[1].clone();
    let two = undone(two);
    let three = after(&two, two.mark + 1, &["d", "c", "b", "a"]);
    assert_eq!(ids(&three), [&also, &had[2], &had[1], &had[0]].map(String::clone));
}

/// A row that somebody removed, and that is sent again long after with the
/// same text, is another message.
#[test]
fn nothing_is_owed_once_a_take_gave_no_row() {
    let one = undone(first(&["a"]));
    assert!(one.owes());
    let none = one.settled();
    assert!(!none.owes() && none.rows.is_empty());
    let two = after(&none, 5, &["a"]);
    assert!(two.mark > one.mark);
    assert_ne!(ids(&two), ids(&first(&["a"])));
}

/// A row that changed after its take was undone never comes, and where others
/// come all the time no take is without a row.
#[test]
fn what_is_owed_ends_two_minutes_after_the_first_take_that_follows() {
    let had = ids(&first(&["a", "b"]));
    // nobody could take anything for a day
    let one = undone(first(&["a", "b"]));
    let one = after(&one, one.mark + 86_400_000_000, &["c"]);
    let later = |record: &Record, by: u64, text: &str| after(record, one.mark + by, &[text]);
    let two = later(&one, OWED_FOR, "b");
    assert!(ids(&two) == had[1..] && two.owes());
    // once more, and "a" is another row
    let three = later(&two, OWED_FOR + 1, "d");
    assert!(!three.owes() && ids(&later(&three, OWED_FOR + 2, "a")) != had[..1]);
    // a take that is undone begins the two minutes again, for all
    let again = later(&undone(two), 2 * OWED_FOR, "d");
    let again = Record::read(&again.clone().written(1 << 20).unwrap().0).unwrap();
    assert_eq!(ids(&later(&again, 3 * OWED_FOR, "a")), had[..1]);
}

/// Row 1 was published as "a" by a take that was undone, and then as "b": its
/// "a" is over, whatever became of the take of its "b".
#[test]
fn a_row_that_changed_back_has_another_id() {
    for committed in [true, false] {
        let first = with_keys(&Record::default(), 1, &[("1", "a"), ("2", "a")]);
        let had = ids(&first);
        let one = undone(first);
        let mut two = with_keys(&one, 2, &[("1", "b")]);
        let also = ids(&two);
        assert!(two.owes(), "row 2 is where it was");
        if !committed {
            two = undone(two);
        }
        let three = with_keys(&two, 3, &[("1", "a"), ("2", "a")]);
        // equal rows but for their keys have equal texts here, and the first
        // one that comes has the id that is owed
        assert_eq!((distinct(ids(&three)), ids(&three)[0] == had[1], three.owes()), (2, true, false), "{committed}");
        assert!(!had.contains(&ids(&three)[1]) && !also.contains(&ids(&three)[1]), "{committed}");
        // and back to "b": another one again
        let four = with_keys(&undone(three.clone()), 4, &[("1", "b")]);
        assert!(!also.contains(&ids(&four)[0]) && four.owed == [three.rows[0], three.rows[1]][1..], "{committed}");
    }
}

/// Of rows whose text has their key, as a row that a statement gives has.
fn of_keys(record: &Record, now: u64, rows: &[(&str, &str)]) -> Record {
    let texts: Vec<(&str, String)> = rows.iter().map(|(key, text)| (*key, format!("{key} {text}"))).collect();
    with_keys(record, now, &texts.iter().map(|(key, text)| (*key, text.as_str())).collect::<Vec<_>>())
}

/// The former ids of the row that has this key.
fn formers(record: &Record, key: &str) -> Vec<String> {
    record.former(PLACE).remove(&which([Some(key)].into_iter())).unwrap_or_default()
}

#[test]
fn a_row_that_changed_has_the_ids_of_its_former_states_the_oldest_first() {
    let one = of_keys(&Record::default(), 1, &[("1", "a"), ("2", "a")]);
    let had = ids(&one);
    assert!(formers(&one, "1").is_empty());
    let two = of_keys(&undone(one), 2, &[("1", "b"), ("2", "a")]);
    assert_eq!((formers(&two, "1"), formers(&two, "2")), (had[..1].to_vec(), vec![]));
    let also = ids(&two);
    assert_ne!(also[0], had[0]);
    // undone again, and changed again
    let three = of_keys(&undone(two), 3, &[("1", "c")]);
    assert_eq!(formers(&three, "1"), [had[0].clone(), also[0].clone()]);
    // and back: its first state is over, and is another message
    let four = of_keys(&undone(three.clone()), 4, &[("1", "a")]);
    assert_eq!(formers(&four, "1"), [had[0].clone(), also[0].clone(), ids(&three)[0].clone()]);
    assert!(!had.contains(&ids(&four)[0]));
    // a row without its key has no former state that anybody could tell
    assert!(after(&undone(first(&["a"])), 5, &["b"]).former(PLACE).is_empty());
}

/// Two rows of one key: what one of them said and neither says now is over, for
/// both of them.
#[test]
fn rows_of_one_key_have_their_former_ids_together() {
    let one = of_keys(&Record::default(), 1, &[("5", "bolt"), ("5", "nut")]);
    let had = ids(&one);
    let two = of_keys(&undone(one), 2, &[("5", "nail"), ("5", "nut")]);
    assert_eq!((formers(&two, "5"), ids(&two)[1].clone()), (had[..1].to_vec(), had[1].clone()));
}

#[test]
fn a_take_that_was_committed_keeps_of_its_keys_their_own_ids_alone() {
    let one = undone(of_keys(&Record::default(), 1, &[("1", "a"), ("2", "a")]));
    // committed: "1" is published under its former id, or after it
    let two = of_keys(&one, 2, &[("1", "b"), ("2", "a")]);
    assert_eq!(formers(&two, "1").len(), 1);
    let own = ids(&two)[..1].to_vec();
    let three = of_keys(&two, 3, &[("1", "c")]);
    assert_eq!((formers(&three, "1"), formers(&three, "2")), (own.clone(), vec![]));
    // and so where the next take gives no row
    let settled = two.settled();
    assert_eq!((formers(&settled, "1"), formers(&settled, "2"), settled.owes()), (own, vec![], false));
    // a take that gives no row again ends nothing more
    assert!(two.settles(&settled) && !settled.settles(&settled.settled()));
}

/// A row that a committed take published may have done so under a former id,
/// and what it was given itself may still be on its way.
#[test]
fn a_key_that_had_former_ids_keeps_those_of_the_rows_that_were_committed() {
    // lines of one order: one changes, and the other does not
    let one = of_keys(&Record::default(), 1, &[("5", "nut"), ("5", "bolt")]);
    let had = ids(&one);
    let two = of_keys(&undone(one), 2, &[("5", "nut"), ("5", "nail")]);
    assert_eq!(formers(&two, "5"), had[1..]);
    let three = of_keys(&two, 3, &[("5", "nut"), ("5", "screw")]);
    assert_eq!(formers(&three, "5"), ids(&two));
    // one row, undone as "a" and as "b", and committed as "b"
    let one = of_keys(&Record::default(), 1, &[("1", "a")]);
    let two = undone(of_keys(&undone(one), 2, &[("1", "b")]));
    let three = of_keys(&two, 3, &[("1", "b"), ("2", "a")]);
    let own = ids(&three)[..1].to_vec();
    assert_eq!(formers(&three.settled(), "1"), own);
    let four = of_keys(&three, 4, &[("1", "c")]);
    assert_eq!((formers(&four, "1"), formers(&four, "2")), (own, vec![]));
}

#[test]
fn what_was_owed_is_former_once_a_take_gave_no_row() {
    let one = of_keys(&Record::default(), 1, &[("1", "a")]);
    let had = ids(&one);
    let none = undone(one).settled();
    assert_eq!((formers(&none, "1"), none.owes()), (had.clone(), false));
    // kept as it is written
    assert_eq!(Record::read(&none.clone().written(1 << 20).unwrap().0).unwrap(), none);
    let two = of_keys(&none, 2, &[("1", "b")]);
    assert_eq!(formers(&two, "1"), had);
    // the first text again is another message, and goes the same way
    let three = of_keys(&undone(two.clone()), 3, &[("1", "a")]);
    assert_eq!(formers(&three, "1"), [had[0].clone(), ids(&two)[0].clone()]);
    assert_ne!(ids(&three), had);
}

#[test]
fn former_ids_end_with_what_is_owed() {
    let one = undone(of_keys(&Record::default(), 1_000, &[("1", "a")]));
    let two = of_keys(&one, 2_000, &[("2", "a")]);
    let two = undone(of_keys(&two, 2_001, &[("1", "b")]));
    let three = of_keys(&two, 3_000, &[("2", "b")]);
    assert_eq!(formers(&three.settled(), "1").len(), 2);
    let late = of_keys(&three.settled(), 3_000 + OWED_FOR + 1, &[("1", "c")]);
    assert!(late.former(PLACE).is_empty(), "{:?}", late.former(PLACE));
}

#[test]
fn former_ids_give_way_before_what_is_owed() {
    let keys: Vec<String> = (0..10).map(|n| n.to_string()).collect();
    let rows = |text: &'static str| keys.iter().map(|key| (key.as_str(), text)).collect::<Vec<_>>();
    let one = undone(of_keys(&Record::default(), 1, &rows("a")));
    let had = ids(&of_keys(&Record::default(), 1, &rows("a")));
    // 3 rows come changed, and 7 are owed as they were
    let mut two = of_keys(&one, 2, &rows("b")[..3]);
    let owed = two.owed.clone();
    assert_eq!(owed.len(), 7);
    let room = REST + 3 * ROW + 7 * ROW + 2 * PAST;
    let (written, gone) = two.written(room).unwrap();
    assert!(written.len() <= room, "{} bytes in {room}", written.len());
    assert_eq!((gone, &two.owed, formers(&two, "0").len(), formers(&two, "2")), (1, &owed, 0, had[2..3].to_vec()));
    // then what is owed, and no former id stays beside it
    let (_, gone) = two.written(REST + 3 * ROW + 6 * ROW).unwrap();
    assert_eq!((gone, two.owed.len(), two.former(PLACE).len()), (3, 6, 0));
    // never more of them than of rows that are owed
    let texts: Vec<(String, String)> = (0..OWED_MAX).map(|n| (n.to_string(), "a".to_string())).collect();
    let texts: Vec<(&str, &str)> = texts.iter().map(|(key, text)| (key.as_str(), text.as_str())).collect();
    let changed: Vec<(&str, &str)> = texts.iter().map(|(key, _)| (*key, "b")).collect();
    let two = undone(of_keys(&undone(of_keys(&Record::default(), 1, &texts)), 2, &changed));
    let mut three = of_keys(&two, 3, &changed.iter().map(|(key, _)| (*key, "c")).collect::<Vec<_>>());
    let (_, gone) = three.written(1 << 22).unwrap();
    assert_eq!((gone, three.former(PLACE).values().map(Vec::len).sum::<usize>()), (OWED_MAX, OWED_MAX));
}

/// The lines of an order that a statement gives with the order's key alone.
/// What one of them still says is owed, and they may come in two takes.
#[test]
fn rows_of_one_key_are_owed_as_long_as_one_says_the_same() {
    let first = with_keys(&Record::default(), 1, &[("5", "bolt"), ("5", "nut"), ("5", "nut"), ("6", "nail")]);
    let had = ids(&first);
    let one = undone(first);
    // all but one, which is equal to one that came
    let two = with_keys(&one, 2, &[("5", "nut"), ("5", "bolt")]);
    assert_eq!((ids(&two), &two.owed[..]), (vec![had[1].clone(), had[0].clone()], &one.owed[2..]));
    // another text, and no "nut" any more
    let three = with_keys(&two, 3, &[("5", "screw")]);
    assert_eq!(three.owed, one.owed[3..]);
    // a row without a key says nothing of the others
    let four = after(&three, 4, &["bolt"]);
    assert_eq!(four.owed, three.owed);
}

/// A key of several values is not that of other ones, nor of none.
#[test]
fn a_key_is_told_from_any_other() {
    let keys: [&[Option<&str>]; 8] = [&[Some("1"), Some("2")], &[Some("12"), Some("")], &[Some(""), Some("12")], &[Some("2"), Some("1")], &[Some("12")], &[None, Some("12")], &[None], &[Some("")]];
    let told: HashSet<Which> = keys.iter().map(|key| which(key.iter().copied())).collect();
    assert!(told.len() == keys.len() && !told.contains(&Which::default()), "{told:?}");
}

#[test]
fn a_take_that_gives_the_rows_of_the_last_one_is_known() {
    let one = first(&["a", "b", "b"]);
    for (texts, same) in [
        (&["b", "a", "b"][..], true),
        (&["a", "b", "b"], true),
        (&["a", "a", "b"], false),
        (&["a", "b"], false),
        (&["a", "b", "b", "b"], false),
        (&[], false),
    ] {
        assert_eq!(one.same_rows(&after(&one, one.mark + 1, texts)), same, "{texts:?}");
    }
}

#[test]
fn the_oldest_rows_that_are_owed_go_first() {
    let texts: Vec<String> = (0..OWED_MAX + 3).map(|n| n.to_string()).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let one = undone(first(&texts[..OWED_MAX - 2]));
    let had = ids(&first(&texts[..OWED_MAX - 2]));
    let mut two = after(&one, one.mark + 1, &texts[OWED_MAX - 2..]);
    let also = ids(&two);
    assert_eq!((two.undone(), two.owed.len()), (3, OWED_MAX));
    let three = ids(&after(&two, two.mark + 1, &texts));
    assert_eq!(three[3..], [&had[3..], &also[..]].concat());
    assert!(three[..3].iter().all(|id| !had.contains(id)));
}

/// A bus takes messages of 1 MiB unless its operator says otherwise.
#[test]
fn a_record_is_read_as_it_was_written_and_has_a_place_on_the_bus() {
    let texts: Vec<String> = (0..2 * OWED_MAX).map(|n| n.to_string()).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let one = undone(first(&texts[..OWED_MAX]));
    let largest = after(&one, LAST_MARK, &texts[OWED_MAX..]);
    let largest = Record { number: Some(u64::MAX), ..largest };
    let mut keyed = with_keys(&one, LAST_MARK - 1, &[("1", "x"), ("2", "y")]);
    assert_eq!(keyed.undone(), 2);
    let keyed = with_keys(&keyed, LAST_MARK, &[("1", "z")]);
    assert_eq!((keyed.rows.len(), keyed.owed.len()), (1, OWED_MAX - 1));
    for mut record in [Record::default(), first(&["a"]), one.settled(), one, largest, keyed] {
        let (written, gone) = record.clone().written(1 << 20).unwrap();
        assert!(written.len() <= 1 << 20 && gone == 0, "{} bytes", written.len());
        assert_eq!(Record::read(&written).unwrap(), record);
        // in less room, what is owed gives way, the oldest first
        let rows = record.rows.len();
        let room = REST + (rows + 5) * ROW;
        let (owed, past) = (record.owed.clone(), record.past.len());
        let (written, gone) = record.written(room).unwrap();
        assert!(written.len() <= room, "{} bytes in {room}", written.len());
        let read = Record::read(&written).unwrap();
        assert_eq!((read.rows.len(), &read.owed[..], gone), (rows, &owed[owed.len().saturating_sub(5)..], owed.len().saturating_sub(5) + past));
        if rows > 0 {
            let why = record.written(REST + rows * ROW - 1).unwrap_err();
            assert!(why.contains(&format!("{rows} rows")) && why.ends_with("put a smaller limit"), "{why}");
        }
    }
}

#[test]
fn a_record_that_is_damaged_says_so() {
    let good = first(&["a", "\n"]).written(1 << 20).unwrap().0;
    assert!(Record::read(&good).is_ok());
    let end = good.iter().position(|byte| *byte == b'\n').unwrap();
    let line: Value = serde_json::from_slice(&good[..end]).unwrap();
    let with = |name: &str, value: Value| {
        let mut line = line.clone();
        line[name] = value;
        [line.to_string().as_bytes(), &good[end..]].concat()
    };
    let damaged = [
        vec![],
        b"\n".into(),
        b"{".into(),
        b"{}\n".into(),
        b"[]\n".into(),
        good[1..].into(),
        good[..end].into(),
        good[..=end].into(),
        good[..good.len() - 1].into(),
        good[..good.len() - ROW].into(),
        [&good[..], &[7]].concat(),
        [&good[..], &[7; ROW]].concat(),
        with("mark", json!("1")),
        with("mark", json!(-1)),
        with("mark", json!(1.5)),
        with("mark", json!(LAST_MARK + 1)),
        with("since", Value::Null),
        with("number", json!("4")),
        with("number", json!(-4)),
        with("rows", Value::Null),
        with("rows", json!("2")),
        with("rows", json!(1)),
        with("rows", json!(u64::MAX)),
        with("owed", json!(1)),
        with("owed", json!([])),
    ];
    for record in damaged {
        assert!(Record::read(&record).is_err(), "{}", String::from_utf8_lossy(&record));
    }
}

/// A generator of numbers that is the same each time.
struct Drawn(u64);

impl Drawn {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 33) as usize % n
    }
}

/// Rows are put in a table, some with equal texts, taken some at a time in any
/// order, and each take is committed or undone; the one who takes them stops
/// now and then and goes on from what the bus holds.
///
/// The judge knows nothing of digests: no two rows that left the table did so
/// under one id, and no more ids were published of a text than rows of it left.
#[test]
fn in_drawn_histories_each_row_is_published_under_one_id() {
    for seed in 1..=400u64 {
        let mut drawn = Drawn(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let (mut record, mut now) = (Record::default(), 1_000);
        let mut table: Vec<String> = Vec::new();
        let mut published: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut left: Vec<(String, String)> = Vec::new();
        for step in 0..60 {
            // from here on the table is emptied, and nothing fails
            let last = step >= 50;
            let more = if last { 0 } else { drawn.below(4) };
            for _ in 0..more {
                table.push(format!("text {}", drawn.below(6)));
            }
            now = if drawn.below(9) == 0 { 10 } else { now + 1 };
            let most = if last { table.len() } else { drawn.below(5) };
            let mut taken: Vec<String> = Vec::new();
            while taken.len() < most && !table.is_empty() {
                taken.push(table.swap_remove(drawn.below(table.len())));
            }
            if taken.is_empty() {
                // a take of no row at all says nothing of the table
                if table.is_empty() {
                    record = record.settled();
                }
                continue;
            }
            let mut next = record.next(now, Some(step), taken.iter().map(|text| (text.as_bytes(), Which::default())));
            if drawn.below(4) == 0 {
                next = Record::read(&next.written(1 << 20).unwrap().0).unwrap();
            }
            for (text, id) in taken.iter().zip(ids(&next)) {
                published.entry(text.clone()).or_default().push(id);
            }
            if last || drawn.below(3) > 0 {
                left.extend(taken.into_iter().zip(ids(&next)));
            } else {
                table.append(&mut taken);
                assert_eq!(next.undone(), 0);
            }
            record = next;
        }
        assert!(table.is_empty() && !record.owes(), "seed {seed}");
        assert_eq!(distinct(left.iter().map(|(_, id)| id.clone())), left.len(), "seed {seed}: two rows under one id");
        for (text, ids) in published {
            let rows = left.iter().filter(|(of, _)| *of == text).count();
            assert_eq!(distinct(ids), rows, "seed {seed}: {text}");
        }
    }
}

/// The rows of a table with a key and a mark change and change back, and are
/// to be sent after each change; takes of some of them are committed or undone.
///
/// The judge knows nothing of what is owed. A row is published under the id of
/// its last message when the take of that one was undone and its text is the
/// same, unless a take has given no row since; and under a new one else. So
/// whoever drops the copies of an id has the last text of each row.
#[test]
fn in_drawn_histories_a_row_has_the_id_of_its_last_message_or_a_new_one() {
    for seed in 1..=400u64 {
        let mut drawn = Drawn(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut record = Record::default();
        // the text of each row, and whether it is to be sent
        let mut table = [(0, false); 5];
        // the text and the id of its last message, and whether that is owed
        let mut last: [Option<(usize, String, bool)>; 5] = Default::default();
        let (mut given, mut again) = (HashSet::new(), 0);
        for step in 0..80 {
            for _ in 0..drawn.below(4) {
                table[drawn.below(5)] = (drawn.below(3), true);
            }
            let mut due: Vec<usize> = (0..5).filter(|row| table[*row].1).collect();
            if due.is_empty() {
                record = record.settled();
                last.iter_mut().flatten().for_each(|last| last.2 = false);
                continue;
            }
            let taken: Vec<usize> = (0..=drawn.below(due.len())).map(|_| due.swap_remove(drawn.below(due.len()))).collect();
            let texts: Vec<String> = taken.iter().map(|row| format!("row {row} says {}", table[*row].0)).collect();
            let keys: Vec<String> = taken.iter().map(|row| row.to_string()).collect();
            let rows = texts.iter().zip(&keys).map(|(text, key)| (text.as_bytes(), which([Some(key.as_str())].into_iter())));
            record = record.next(step, Some(step), rows);
            let committed = drawn.below(2) == 0;
            for (row, id) in taken.iter().zip(ids(&record)) {
                let text = table[*row].0;
                let owed = last[*row].as_ref().filter(|last| last.2 && last.0 == text).map(|last| last.1.clone());
                match owed {
                    Some(owed) => assert_eq!(id, owed, "seed {seed}, step {step}: row {row} comes again"),
                    None => assert!(given.insert(id.clone()), "seed {seed}, step {step}: row {row} has a former id"),
                }
                again += usize::from(last[*row].as_ref().is_some_and(|last| last.1 == id));
                last[*row] = Some((text, id, !committed));
                table[*row].1 = !committed;
            }
            if !committed {
                assert_eq!(record.undone(), 0);
            }
            if drawn.below(4) == 0 {
                record = Record::read(&record.written(1 << 20).unwrap().0).unwrap();
            }
        }
        assert!(again > 3 && given.len() > 20, "seed {seed}: {again} and {}", given.len());
    }
}

/// What another instance wrote since is not written over, nor anything under
/// the keys of others.
#[test]
#[ignore = "starts a nats-server"]
fn a_record_is_written_over_the_one_that_was_read_and_no_other() {
    let server = Server::start();
    let bucket = open_offset_store(&server.js).unwrap();
    let others = [("schedule.connector=3Ashop=2Eorders", "{\"due\":1}"), ("sql.connector=3Aother", "not read"), ("places", "[]")];
    for (key, value) in others {
        bucket.put(key, value).unwrap();
    }
    let none = |why: String| panic!("{why}");
    let written = |record: &Record| record.clone().written(1 << 20).unwrap().0;
    let within = Duration::from_secs(5);
    let (mut one, mut two) = (Kept::of(&server.js, PLACE), Kept::of(&server.js, PLACE));
    assert!(one.write(b"{}\n", within).is_err(), "before it was read");
    assert_eq!((one.read(none).unwrap(), two.read(none).unwrap()), Default::default());
    let (a, b) = (first(&["a"]), first(&["b"]));
    one.write(&written(&a), within).unwrap();
    assert!(two.is_known() && two.write(&written(&b), within).is_err(), "the key was empty for it");
    assert!(!two.is_known());
    assert_eq!(two.read(none).unwrap(), a);
    two.write(&written(&b), within).unwrap();
    two.write(&written(&a), within).unwrap();
    assert!(one.write(&written(&b), within).is_err(), "the other one goes on");
    assert_eq!(one.read(none).unwrap(), a);

    // damaged, then deleted: as if there were none, and the next one is written
    let key = "sql.connector=3Ashop=2Eorders";
    bucket.put(key, "{\"mark\":").unwrap();
    let mut said = Vec::new();
    assert_eq!(one.read(|why| said.push(why)).unwrap(), Record::default());
    assert!(said.len() == 1 && said[0].contains(key) && said[0].contains("no first line"), "{said:?}");
    one.write(&written(&b), within).unwrap();
    bucket.delete(key).unwrap();
    assert_eq!(one.read(none).unwrap(), Record::default());
    one.write(&written(&a), within).unwrap();
    assert_eq!(two.read(none).unwrap(), a);

    for (key, value) in others {
        assert_eq!(bucket.entry(key).unwrap().unwrap().value, value, "{key}");
    }
    let keys: Vec<String> = server.js.open_key_value(&names::here().offsets).unwrap().keys().unwrap();
    assert_eq!(keys.len(), others.len() + 1, "{keys:?}");

    // a bus that does not answer is not waited for longer than it may be
    assert!(std::process::Command::new("kill").args(["-STOP", &server.pid().to_string()]).status().unwrap().success());
    // it may answer a last time once it is told to stop
    let (why, took) = loop {
        let began = std::time::Instant::now();
        if let Err(why) = two.write(&written(&b), Duration::from_millis(300)) {
            break (why, began.elapsed());
        }
    };
    assert!(why == "timed out" && !two.is_known() && took < Duration::from_secs(3), "{why} {took:?}");
}
