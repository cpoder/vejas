//! The turns of a calendar: what is due at an instant, what is kept and what is
//! said. Every instant is handed in.

use serde_json::json;

use super::*;
use crate::vjs::times::instant;

fn at(text: &str) -> i64 {
    instant(text).unwrap()
}

/// Daily at 06:00 in Paris (05:00 UTC in January), the last turn that of `last`.
fn daily(missed: Missed, last: &str) -> At {
    At::new(Calendar::read("0 6 * * *", "Europe/Paris").unwrap(), missed, at(last))
}

const FIRST: &str = "2027-01-01T05:00:00Z";

/// The ticks that are due at `now`, each done at once, and the lines.
fn taken(turns: &mut At, now: &str) -> (Vec<i64>, Vec<String>) {
    let (mut due, mut said) = (Vec::new(), Vec::new());
    for _ in 0..2_000 {
        let step = turns.step(at(now));
        said.extend(step.say);
        match step.due {
            Some(tick) => {
                due.push(tick);
                turns.done(tick);
            }
            None if step.keep.is_none() => break,
            None => {}
        }
    }
    (due, said)
}

fn january(days: &[u32]) -> Vec<i64> {
    days.iter().map(|d| at(&format!("2027-01-{d:02}T05:00:00Z"))).collect()
}

#[test]
fn a_turn_is_due_at_the_calendars_time_and_not_before() {
    for missed in [Missed::Once, Missed::Last, Missed::All, Missed::None] {
        let mut turns = daily(missed, FIRST);
        assert_eq!(taken(&mut turns, "2027-01-02T04:59:59Z"), (vec![], vec![]), "{missed:?}");
        assert_eq!(taken(&mut turns, "2027-01-02T05:00:00Z"), (january(&[2]), vec![]), "{missed:?}");
        assert_eq!(turns.next, january(&[3])[0]);
    }
}

#[test]
fn what_was_missed_gives_one_turn_or_each_or_none() {
    let now = "2027-01-04T12:00:00Z";
    let (due, said) = taken(&mut daily(Missed::Once, FIRST), now);
    assert_eq!((due, said), (january(&[4]), vec![]));

    let (due, said) = taken(&mut daily(Missed::Last, FIRST), now);
    assert_eq!(due, january(&[4]));
    assert_eq!(said, ["missed 3 turns, from 2027-01-02 06:00 +01:00 to 2027-01-04 06:00 +01:00: one tick is sent, that of the last"]);
    // one that is late is not missed
    assert_eq!(taken(&mut daily(Missed::Last, FIRST), "2027-01-02T12:00:00Z"), (january(&[2]), vec![]));

    let (due, said) = taken(&mut daily(Missed::All, FIRST), now);
    assert_eq!((due, said), (january(&[2, 3, 4]), vec![]));

    let (due, said) = taken(&mut daily(Missed::None, FIRST), now);
    assert_eq!(due, Vec::<i64>::new());
    assert_eq!(said, ["passed over 3 turns, from 2027-01-02 06:00 +01:00 to 2027-01-04 06:00 +01:00 (MISSED \"none\")"]);
}

#[test]
fn none_takes_a_turn_that_is_a_minute_late_at_most() {
    assert_eq!(taken(&mut daily(Missed::None, FIRST), "2027-01-02T05:01:00Z"), (january(&[2]), vec![]));
    let mut turns = daily(Missed::None, FIRST);
    let step = turns.step(at("2027-01-02T05:01:00.001Z"));
    assert_eq!((step.due, step.keep), (None, Some(january(&[2])[0])));
    assert_eq!(step.say.unwrap(), "passed over 1 turn, from 2027-01-02 06:00 +01:00 to 2027-01-02 06:00 +01:00 (MISSED \"none\")");
    assert_eq!(turns.next, january(&[3])[0]);
    // those that are past are passed over, and the one of this minute is taken
    let (due, said) = taken(&mut daily(Missed::None, FIRST), "2027-01-04T05:00:30Z");
    assert_eq!((due, said.len()), (january(&[4]), 1));
}

#[test]
fn all_takes_a_thousand_at_most_and_says_what_it_left() {
    let every = Calendar::read("* * * * *", "UTC").unwrap();
    let start = at("2027-01-01T00:00:00Z");
    let mut turns = At::new(every, Missed::All, start);
    let (due, said) = taken(&mut turns, "2027-01-01T20:00:00Z");
    assert_eq!(due.len(), 1_000);
    assert_eq!((due[0], due[999]), (start + 201 * 60_000, start + 1_200 * 60_000));
    assert!(due.windows(2).all(|two| two[1] - two[0] == 60_000));
    assert_eq!(said, ["left out 200 turns, from 2027-01-01 00:01 +00:00 to 2027-01-01 03:20 +00:00: 1,000 ticks at most are sent for what was missed, the latest"]);
    // a thousand are all sent
    let (due, said) = taken(&mut At::new(turns.calendar.clone(), Missed::All, start), "2027-01-01T16:40:00Z");
    assert_eq!((due.len(), said.len()), (1_000, 0));
}

#[test]
fn a_record_ahead_of_the_clock_is_believed_for_a_day() {
    // the turn of the 3rd was done, the clock says the 2nd at noon
    let mut turns = daily(Missed::Once, "2027-01-03T05:00:00Z");
    assert_eq!(turns.step(at("2027-01-02T05:00:00Z")), Step::default());
    assert_eq!(turns.next, january(&[4])[0]);
    // more than a day: no record
    let mut turns = daily(Missed::All, "2027-01-03T05:00:00.001Z");
    let step = turns.step(at("2027-01-02T05:00:00Z"));
    assert_eq!((step.due, step.keep), (None, Some(january(&[2])[0])));
    assert_eq!(
        step.say.unwrap(),
        "the last turn is kept as of 2027-01-03 06:00 +01:00, more than a day ahead of the clock: it is left aside, and the next turn is 2027-01-03 06:00 +01:00"
    );
}

#[test]
fn the_line_of_a_start_says_the_next_turn() {
    let now = at("2027-01-02T12:00:00Z");
    assert_eq!(daily(Missed::Once, "2027-01-02T05:00:00Z").ahead(now), "2027-01-03 06:00 +01:00");
    assert_eq!(daily(Missed::All, FIRST).ahead(now), "now, one was missed");
    assert_eq!(daily(Missed::None, FIRST).ahead(now), "2027-01-03 06:00 +01:00");
}

#[test]
fn the_settings_of_a_beat_stand_together() {
    fn refused(values: Value) -> String {
        let map = values.as_object().unwrap();
        let set = map.keys().cloned().collect();
        written(&set, |name| map.get(name), None).err().unwrap_or_default()
    }
    let paris = "Europe/Paris";
    assert_eq!(refused(json!({"CRON": "0 6 * * *", "TIMEZONE": paris})), "");
    assert_eq!(refused(json!({"INTERVAL_SECS": 5, "CRON": null})), "");
    assert_eq!(
        refused(json!({"CRON": "0 6 * * *", "TIMEZONE": paris, "INTERVAL_SECS": 60})),
        "CRON and INTERVAL_SECS are both written: write one of the two"
    );
    assert!(refused(json!({"CRON": "0 6 * * *"})).starts_with("CRON is written without TIMEZONE"));
    assert_eq!(refused(json!({"TIMEZONE": paris})), "TIMEZONE is read with CRON alone: write CRON, or take TIMEZONE out");
    assert_eq!(refused(json!({"MISSED": "all"})), "MISSED is read with CRON alone: write CRON, or take MISSED out");
    assert_eq!(
        refused(json!({"CRON": "0 6 * * *", "TIMEZONE": paris, "MISSED": "first"})),
        "MISSED \"first\" is none of the three: write \"last\", \"all\" or \"none\""
    );
    assert!(refused(json!({"CRON": "@daily", "TIMEZONE": paris})).contains("`0 0 * * *`"));
    assert!(refused(json!({"CRON": "0 6 * * *", "TIMEZONE": "CET+1"})).starts_with("TIMEZONE \"CET+1\""));
    // one value alone, of a file that was refused already
    let cron = json!("0 6 * * *");
    let only = |name: &str| written(&Default::default(), |n| (n == "CRON").then_some(&cron), Some(name));
    assert_eq!((only("CRON"), only("TIMEZONE")), (Ok(()), Ok(())));
}
