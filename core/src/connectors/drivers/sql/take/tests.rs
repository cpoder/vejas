//! The record of a take, without a database; the last tests start a bus.

use std::collections::BTreeMap;

use vejas_connector::names;

use super::*;
use crate::flows::hold::tests::Server;

const PLACE: &str = "connector:shop.orders";

fn after(record: &Record, now: u64, texts: &[&str]) -> Record {
    record.next(now, Some(now), texts.iter().map(|text| text.as_bytes()))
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
    let again = Record::read(again.clone().written(1 << 20).unwrap().0.as_bytes()).unwrap();
    assert_eq!(ids(&later(&again, 3 * OWED_FOR, "a")), had[..1]);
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
    for mut record in [Record::default(), first(&["a"]), one.settled(), one, largest] {
        let (written, gone) = record.clone().written(1 << 20).unwrap();
        assert!(written.len() <= 1 << 20 && gone == 0, "{} bytes", written.len());
        assert_eq!(Record::read(written.as_bytes()).unwrap(), record);
        // in less room, what is owed gives way, the oldest first
        let rows = record.rows.len();
        let room = REST + in_base64(rows * ROW) + in_base64(5 * ROW);
        let owed = record.owed.clone();
        let (written, gone) = record.written(room).unwrap();
        assert!(written.len() <= room, "{} bytes in {room}", written.len());
        let read = Record::read(written.as_bytes()).unwrap();
        assert_eq!((read.rows.len(), &read.owed[..], gone), (rows, &owed[owed.len().saturating_sub(5)..], owed.len().saturating_sub(5)));
        if rows > 0 {
            let why = record.written(REST + in_base64(rows * ROW) - 1).unwrap_err();
            assert!(why.contains(&format!("{rows} rows")) && why.ends_with("put a smaller limit"), "{why}");
        }
    }
}

#[test]
fn a_record_that_is_damaged_says_so() {
    let good = first(&["a"]).written(1 << 20).unwrap().0;
    let good: Value = serde_json::from_str(&good).unwrap();
    assert!(Record::read(good.to_string().as_bytes()).is_ok());
    let with = |name: &str, value: Value| {
        let mut record = good.clone();
        record[name] = value;
        record.to_string()
    };
    let short = B64.encode([7; ROW - 1]);
    let damaged = [
        String::new(),
        "{".into(),
        "[]".into(),
        "{}".into(),
        good.to_string()[1..].into(),
        with("mark", json!("1")),
        with("mark", json!(-1)),
        with("mark", json!(1.5)),
        with("mark", json!(LAST_MARK + 1)),
        with("since", Value::Null),
        with("number", json!("4")),
        with("number", json!(-4)),
        with("rows", Value::Null),
        with("rows", json!("é")),
        with("rows", json!(short)),
        with("owed", json!(["a"])),
        with("owed", json!(short)),
    ];
    for record in damaged {
        assert!(Record::read(record.as_bytes()).is_err(), "{record}");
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
            let mut next = record.next(now, Some(step), taken.iter().map(|text| text.as_bytes()));
            if drawn.below(4) == 0 {
                next = Record::read(next.written(1 << 20).unwrap().0.as_bytes()).unwrap();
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
    let (mut one, mut two) = (Kept::of(&server.js, PLACE), Kept::of(&server.js, PLACE));
    assert!(one.write("{}").is_err(), "before it was read");
    assert_eq!((one.read(none).unwrap(), two.read(none).unwrap()), Default::default());
    let (a, b) = (first(&["a"]), first(&["b"]));
    one.write(&written(&a)).unwrap();
    assert!(two.is_known() && two.write(&written(&b)).is_err(), "the key was empty for it");
    assert!(!two.is_known());
    assert_eq!(two.read(none).unwrap(), a);
    two.write(&written(&b)).unwrap();
    two.write(&written(&a)).unwrap();
    assert!(one.write(&written(&b)).is_err(), "the other one goes on");
    assert_eq!(one.read(none).unwrap(), a);

    // damaged, then deleted: as if there were none, and the next one is written
    let key = "sql.connector=3Ashop=2Eorders";
    bucket.put(key, "{\"mark\":").unwrap();
    let mut said = Vec::new();
    assert_eq!(one.read(|why| said.push(why)).unwrap(), Record::default());
    assert!(said.len() == 1 && said[0].contains(key) && said[0].contains("no JSON"), "{said:?}");
    one.write(&written(&b)).unwrap();
    bucket.delete(key).unwrap();
    assert_eq!(one.read(none).unwrap(), Record::default());
    one.write(&written(&a)).unwrap();
    assert_eq!(two.read(none).unwrap(), a);

    for (key, value) in others {
        assert_eq!(bucket.entry(key).unwrap().unwrap().value, value, "{key}");
    }
    let keys: Vec<String> = server.js.open_key_value(&names::here().offsets).unwrap().keys().unwrap();
    assert_eq!(keys.len(), others.len() + 1, "{keys:?}");
}
