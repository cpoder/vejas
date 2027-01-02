//! The calendar: what is read, what is refused and in which words, and the
//! instants. The drawn cases (`calendar_cases.jsonl`) are those of a second
//! way to the same answer: every minute of UTC turned into the clocks of the
//! zone.

use serde_json::{json, Value};

use super::*;
use crate::vjs::times::instant;

fn at(text: &str) -> i64 {
    instant(text).unwrap()
}

fn read(cron: &str, zone: &str) -> Calendar {
    Calendar::read(cron, zone).unwrap()
}

/// The first `n` turns after an instant, in UTC.
fn turns(cron: &str, zone: &str, from: &str, n: usize) -> Vec<String> {
    let calendar = read(cron, zone);
    let mut ms = at(from);
    (0..n)
        .map(|_| {
            ms = calendar.next_after(ms);
            Timestamp::from_millisecond(ms).unwrap().to_string()
        })
        .collect()
}

#[test]
fn the_fields_name_their_instants() {
    let rows: &[(&str, &str, &str, &[&str])] = &[
        ("0 6 * * MON-FRI", "Europe/Paris", "2027-01-01T06:00:00Z", &["2027-01-04T05:00:00Z", "2027-01-05T05:00:00Z"]),
        ("*/15 8-9 * * *", "UTC", "2027-01-01T09:40:00Z", &["2027-01-01T09:45:00Z", "2027-01-02T08:00:00Z"]),
        ("8-18/5 0 * * *", "UTC", "2027-01-01T00:00:00Z", &["2027-01-01T00:08:00Z", "2027-01-01T00:13:00Z", "2027-01-01T00:18:00Z", "2027-01-02T00:08:00Z"]),
        ("1,15,20-22 0 1 jan *", "UTC", "2027-06-01T00:00:00Z", &["2028-01-01T00:01:00Z", "2028-01-01T00:15:00Z", "2028-01-01T00:20:00Z"]),
        ("0 0 L * *", "UTC", "2027-01-31T00:00:00Z", &["2027-02-28T00:00:00Z", "2027-03-31T00:00:00Z"]),
        ("0 0 1,L 2 *", "UTC", "2028-01-01T00:00:00Z", &["2028-02-01T00:00:00Z", "2028-02-29T00:00:00Z"]),
        ("0 0 29 2 *", "UTC", "2096-03-01T00:00:00Z", &["2104-02-29T00:00:00Z"]),
        // January 2027 begins on a Friday: it has five of them, and four Mondays
        ("0 0 * * MON#1", "UTC", "2027-01-01T00:00:00Z", &["2027-01-04T00:00:00Z", "2027-02-01T00:00:00Z"]),
        ("0 0 * * FRI#5", "UTC", "2027-01-01T00:00:00Z", &["2027-01-29T00:00:00Z", "2027-04-30T00:00:00Z"]),
        ("0 0 * * MON#5", "UTC", "2027-01-01T00:00:00Z", &["2027-03-29T00:00:00Z"]),
        ("0 0 * * 0", "UTC", "2027-01-01T00:00:00Z", &["2027-01-03T00:00:00Z"]),
        ("0 0 * * 7", "UTC", "2027-01-01T00:00:00Z", &["2027-01-03T00:00:00Z"]),
        ("0 0 * * SAT-SUN", "UTC", "2027-01-01T00:00:00Z", &["2027-01-02T00:00:00Z", "2027-01-03T00:00:00Z", "2027-01-09T00:00:00Z"]),
        // the clocks skip 02:30 on the 28th of March: it is 03:30 that day
        ("30 2 * * *", "Europe/Paris", "2027-03-27T12:00:00Z", &["2027-03-28T01:30:00Z", "2027-03-29T00:30:00Z"]),
        // two minutes that come to one instant are one turn
        ("30 2,3 28 3 *", "Europe/Paris", "2027-03-27T12:00:00Z", &["2027-03-28T01:30:00Z", "2028-03-28T00:30:00Z"]),
        // the clocks show 02:30 twice on the 31st of October: the first of the two
        ("30 2 * * *", "Europe/Paris", "2027-10-30T12:00:00Z", &["2027-10-31T00:30:00Z", "2027-11-01T01:30:00Z"]),
        // both when the hour field begins by `*`
        ("30 * * * *", "Europe/Paris", "2027-10-30T23:40:00Z", &["2027-10-31T00:30:00Z", "2027-10-31T01:30:00Z", "2027-10-31T02:30:00Z"]),
        ("30 */1 * * *", "Europe/Paris", "2027-10-30T23:40:00Z", &["2027-10-31T00:30:00Z", "2027-10-31T01:30:00Z"]),
        ("30 0-23 * * *", "Europe/Paris", "2027-10-30T23:40:00Z", &["2027-10-31T00:30:00Z", "2027-10-31T02:30:00Z"]),
        // Samoa had no 30th of December 2011: that day and the next are one turn
        ("0 12 * 12 *", "Pacific/Apia", "2011-12-29T00:00:00Z", &["2011-12-29T22:00:00Z", "2011-12-30T22:00:00Z", "2012-11-30T22:00:00Z"]),
    ];
    for &(cron, zone, from, want) in rows {
        assert_eq!(turns(cron, zone, from, want.len()), want, "{cron} in {zone} after {from}");
    }
}

#[test]
fn the_last_instant_and_those_between() {
    let calendar = read("0 6 * * *", "Europe/Paris");
    let (first, last) = (at("2027-01-01T05:00:00Z"), at("2027-01-05T05:00:00Z"));
    assert_eq!(calendar.last_until(at("2027-01-05T05:00:00Z"), first), Some(last));
    assert_eq!(calendar.last_until(at("2027-01-05T04:59:59Z"), first), Some(at("2027-01-04T05:00:00Z")));
    // none after the one already taken
    assert_eq!(calendar.last_until(at("2027-01-05T06:00:00Z"), last), None);
    let mut between = Vec::new();
    calendar.between(first, last, |t| between.push(t));
    assert_eq!(between, ["02", "03", "04", "05"].map(|d| at(&format!("2027-01-{d}T05:00:00Z"))));
    // the days the clocks change: each instant once, in order
    let every = read("*/20 * * * *", "Australia/Lord_Howe");
    let (from, to) = (at("2027-04-03T00:00:00Z"), at("2027-04-05T00:00:00Z"));
    let (mut listed, mut stepped, mut ms) = (Vec::new(), Vec::new(), from);
    every.between(from, to, |t| listed.push(t));
    while every.next_after(ms) <= to {
        ms = every.next_after(ms);
        stepped.push(ms);
    }
    assert_eq!(listed, stepped);
    assert_eq!(every.last_until(to, from), listed.last().copied());
}

#[test]
fn what_is_refused_says_what_to_write() {
    let rows: &[(&str, &str)] = &[
        ("0 0 6 * * *", "CRON \"0 0 6 * * *\": five fields, the minute first: the seconds are not read"),
        ("0 0 6 * * * 2027", "five fields, the minute first: the seconds are not read"),
        ("0 6 * *", "4 fields where there are five: write minute, hour, day, month, day of the week"),
        ("", "0 fields where there are five"),
        ("@daily", "write the five fields that it means, `0 0 * * *`"),
        ("@hourly", "`0 * * * *`"),
        ("@reboot", "write the five fields, minute"),
        ("0 6 1 * MON", "write `*` in one (`MON#1` for the first Monday; for the days of either, two units)"),
        ("0 6 */2 * MON#1", "both other than `*`"),
        ("5/15 * * * *", "`5/15` steps from one number: write the range, `5-59/15`"),
        ("*/0 * * * *", "the step of `*/0` is none of the minute: write a number from 1 to 59"),
        ("*/90 * * * *", "the step of `*/90`"),
        ("* */24 * * *", "write a number from 1 to 23"),
        ("* * * * */7", "write a number from 1 to 6"),
        ("0 22-2 * * *", "the range 22-2 of the hour goes backwards: write its two parts, as `22-23,0-2`"),
        ("0 0 * * FRI-MON", "goes backwards: write its two parts, as `FRI-SAT,SUN-MON`"),
        ("60 * * * *", "60 is no minute: write a number from 0 to 59"),
        ("0 24 * * *", "24 is no hour"),
        ("0 0 0 * *", "0 is no day of the month: write a number from 1 to 31"),
        ("0 0 * 13 *", "13 is no month"),
        ("0 0 * * 8", "8 is no day of the week"),
        ("1,,2 * * * *", "an item of the minute is empty"),
        ("1- * * * *", "an item of the minute is empty"),
        ("0 0 * FOO *", "`FOO` is no month: write a number from 1 to 12, or one of JAN to DEC"),
        ("0 0 ? * *", "`?` is no day of the month"),
        ("0 0 * * MON#6", "write `MON#1` to `MON#5`"),
        ("0 0 * * 1#1", "write the day by its name before `#`, as `MON#1`"),
        ("0 0 L-3 * *", "`L` is no day of the month"),
        ("0 0 30 2 *", "it names no day of any year: change the day or the month"),
        ("0 0 31 4,6 *", "it names no day of any year"),
    ];
    for &(cron, want) in rows {
        let why = Calendar::read(cron, "UTC").expect_err(cron);
        assert!(why.starts_with(&format!("CRON \"{cron}\": ")) && why.contains(want), "{cron}: {why}");
        assert!(!why.contains('\n'), "{why}");
    }
    let why = Calendar::read("0 6 * * *", "Paris").unwrap_err();
    assert!(why.starts_with("TIMEZONE \"Paris\": no zone has that name"), "{why}");
}

#[test]
fn a_calendar_is_said_in_its_zone() {
    let calendar = read(" 0  6 * *\tMON-FRI ", "Europe/Paris");
    assert_eq!(calendar.text(), "0 6 * * MON-FRI Europe/Paris");
    assert_eq!(calendar.words(), "\"0 6 * * MON-FRI\" (Europe/Paris)");
    let turn = calendar.next_after(at("2027-01-01T06:00:00Z"));
    assert_eq!(calendar.shown(turn), "2027-01-04 06:00 +01:00");
    assert_eq!(calendar.date(turn), "2027-01-04");
    assert_eq!(read("0 0 * * *", "America/St_Johns").shown(0), "1969-12-31 20:30 -03:30");
    // the day of the zone, not that of UTC
    assert_eq!(read("30 0 * * *", "Europe/Paris").date(at("2027-01-03T23:30:00Z")), "2027-01-04");
    assert_eq!(read("0 0 * * *", "UTC").next_after(at("9999-12-30T00:00:00Z")), NEVER);
}

/// Each line is a calendar, an instant in milliseconds and, in `want`, the
/// instants that follow it. `VEJAS_CALENDAR_CASES` names another file of them.
#[test]
fn the_drawn_cases_give_their_instants() {
    let cases = match std::env::var("VEJAS_CALENDAR_CASES") {
        Ok(path) => std::fs::read_to_string(path).unwrap(),
        Err(_) => include_str!("calendar_cases.jsonl").to_string(),
    };
    let mut wrong = Vec::new();
    let mut count = 0;
    for line in cases.lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let text = |key: &str| case[key].as_str().unwrap();
        let calendar = Calendar::read(text("cron"), text("zone")).unwrap_or_else(|why| panic!("{line}: {why}"));
        let want: Vec<i64> = case["want"].as_array().unwrap().iter().map(|v| v.as_i64().unwrap()).collect();
        let from = case["from"].as_i64().unwrap();
        let mut ms = from;
        let next: Vec<i64> = want.iter().map(|_| {
            ms = calendar.next_after(ms);
            ms
        }).collect();
        let end = *want.last().unwrap();
        let mut between = Vec::new();
        calendar.between(from, end, |t| between.push(t));
        let last = calendar.last_until(end, from);
        count += 1;
        if next != want || between != want || last != Some(end) {
            wrong.push(json!({"case": line, "next": next, "between": between, "last": last}).to_string());
        }
    }
    let first: Vec<&String> = wrong.iter().take(5).collect();
    assert!(count >= 300 && wrong.is_empty(), "{} of {count} cases are wrong: {first:#?}", wrong.len());
}
