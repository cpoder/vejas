//! Cases by hand for each letter of a pattern, each refusal and each rule of
//! a zone, then drawn cases whose answers come from another implementation
//! (`times_cases.jsonl`).

use super::*;
use crate::vjs::written::Digits;
use serde_json::{json, Value};

fn at(text: &str) -> i64 {
    instant(text).unwrap()
}

fn written(text: &str, pattern: &str, place: &str) -> String {
    write_at(at(text), &Pattern::new(pattern).unwrap(), &zone(place).unwrap()).unwrap()
}

/// The instant that `pattern` reads in `text`, on the clocks of `place` when
/// the pattern holds no offset.
fn read_in(text: &str, pattern: &str, place: &str) -> Result<String, String> {
    let pattern = Pattern::new(pattern)?;
    let place = (!pattern.has_offset()).then(|| zone(place).unwrap());
    pattern.reads_instant(place.is_some())?;
    write_instant(read_instant(text, &pattern, place.as_ref())?)
}

#[test]
fn an_instant_is_read_from_rfc_3339_and_written_in_utc() {
    for (text, want) in [
        ("2026-11-27T11:15:00+01:00", "2026-11-27T10:15:00.000Z"),
        ("2026-11-27T10:15:00.123456789Z", "2026-11-27T10:15:00.123Z"),
        ("2026-11-27 10:15:00z", "2026-11-27T10:15:00.000Z"),
        ("2026-11-27T10:15:00.9999Z", "2026-11-27T10:15:00.999Z"),
        ("1969-12-31T23:59:59.999Z", "1969-12-31T23:59:59.999Z"),
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00.000Z"),
        ("9999-12-31T23:59:59.999Z", "9999-12-31T23:59:59.999Z"),
    ] {
        assert_eq!(write_instant(at(text)).unwrap(), want, "{text}");
    }
    let no_offset = "it has no offset: read it in its zone, `time(x, \"yyyy-MM-dd'T'HH:mm:ss\", \"Europe/Paris\")`";
    assert_eq!(instant("2026-11-27T11:15:00").unwrap_err(), no_offset);
    assert_eq!(instant("2026-11-27 11:15:00.5").unwrap_err(), no_offset);
    for text in ["", "2026-11-27", "27/11/2026", "2026-02-29T00:00:00Z", "2026-11-27T24:00:00Z", "2026-11-27T10:15Z"] {
        assert_eq!(instant(text).unwrap_err(), "it is no time as `2026-11-27T11:15:00+01:00` is one", "{text}");
    }
    assert_eq!(instant("0001-01-01T00:00:00+01:00").unwrap_err(), OUTSIDE);
    assert_eq!(instant("9999-12-31T23:59:59-01:00").unwrap_err(), OUTSIDE);
    assert_eq!(instant("0000-06-01T00:00:00Z").unwrap_err(), OUTSIDE);
}

#[test]
fn a_number_since_1970_is_an_instant() {
    let s = |n: Value, unit| {
        let Value::Number(n) = n else { panic!("{n} is no number") };
        since(unit).and_then(|unit| since_1970(&n, unit)).and_then(write_instant)
    };
    for (n, unit, want) in [
        (json!(0.0), "seconds", "1970-01-01T00:00:00.000Z"),
        (json!(1_795_774_500), "seconds", "2026-11-27T10:15:00.000Z"),
        (json!(1_795_774_500.123), "seconds", "2026-11-27T10:15:00.123Z"),
        (json!(1_795_774_500_123.0), "milliseconds", "2026-11-27T10:15:00.123Z"),
        (json!(0.0019), "seconds", "1970-01-01T00:00:00.001Z"),
        (json!(-0.0005), "seconds", "1969-12-31T23:59:59.999Z"),
        (json!(-1.001), "seconds", "1969-12-31T23:59:58.999Z"),
        (json!(-1), "milliseconds", "1969-12-31T23:59:59.999Z"),
        (json!(1.001), "seconds", "1970-01-01T00:00:01.001Z"),
        (json!(1_798_763_911.123999), "seconds", "2027-01-01T00:38:31.123Z"),
        (json!(1e-300), "seconds", "1970-01-01T00:00:00.000Z"),
        (json!(-1e-300), "milliseconds", "1969-12-31T23:59:59.999Z"),
    ] {
        assert_eq!(s(n.clone(), unit).as_deref(), Ok(want), "{n} {unit}");
    }
    for n in [json!(1e30), json!(1e300), json!(-1e300), json!(u64::MAX), json!(i64::MIN)] {
        for unit in ["seconds", "milliseconds"] {
            assert_eq!(s(n.clone(), unit).unwrap_err(), OUTSIDE, "{n} {unit}");
        }
    }
    assert_eq!(s(json!(1.0), "ms").unwrap_err(), "a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC");
}

#[test]
fn a_day_is_one_that_the_calendar_has() {
    assert_eq!(write_day(day("2024-02-29").unwrap()), "2024-02-29");
    assert_eq!(write_day(day("0001-01-01").unwrap()), "0001-01-01");
    for text in ["2026-02-29", "1900-02-29", "2026-13-01", "2026-04-31", "2026-00-10"] {
        assert_eq!(day(text).unwrap_err(), "the calendar has no such day", "{text}");
    }
    assert_eq!(day("0000-01-01").unwrap_err(), OUTSIDE);
    for text in ["2026-1-01", "2026/01/01", "2026-01-01T00:00:00Z", "+2026-01-0", ""] {
        assert_eq!(day(text).unwrap_err(), "it is no day as `2026-11-27` is one", "{text}");
    }
}

#[test]
fn each_letter_writes_and_reads() {
    // a Saturday, the third of January
    let t = "2026-01-03T04:05:06.789Z";
    for (pattern, want) in [
        ("yyyy", "2026"),
        ("yy", "26"),
        ("M", "1"),
        ("MM", "01"),
        ("MMM", "Jan"),
        ("d", "3"),
        ("dd", "03"),
        ("DDD", "003"),
        ("EEE", "Sat"),
        ("H", "4"),
        ("HH", "04"),
        ("h a", "4 AM"),
        ("hh a", "04 AM"),
        ("H:m", "4:5"),
        ("H:mm", "4:05"),
        ("H:m:s", "4:5:6"),
        ("m H d M", "5 4 3 1"),
        ("HH:mm:ss", "04:05:06"),
        ("HH:mm:ss.S", "04:05:06.7"),
        ("HH:mm:ss.SS", "04:05:06.78"),
        ("HH:mm:ss,SSS", "04:05:06,789"),
        ("HHmmssSSSSSSSSS", "040506789000000"),
        ("XXX", "Z"),
        ("XX", "Z"),
        ("'T' '' 'o''clock' ,.-/:é", "T ' o'clock ,.-/:é"),
        ("yyyyMMdd'T'HHmmss", "20260103T040506"),
        ("yyyy-MM-01", "2026-01-01"),
    ] {
        assert_eq!(written(t, pattern, "UTC"), want, "{pattern}");
    }
    assert_eq!(written("2026-01-03T00:00:00Z", "h a", "UTC"), "12 AM");
    assert_eq!(written("2026-01-03T12:00:00Z", "h a", "UTC"), "12 PM");
    assert_eq!(written("2026-01-03T13:00:00Z", "h a", "UTC"), "1 PM");
    assert_eq!(written(t, "HH:mm XXX", "Asia/Kolkata"), "09:35 +05:30");
    assert_eq!(written(t, "HH:mm XX", "Asia/Kolkata"), "09:35 +0530");
    assert_eq!(written(t, "HH:mm XXX", "America/New_York"), "23:05 -05:00");
    assert_eq!(written(t, "HH:mm XXX", "-00:00"), "04:05 Z");

    for (text, pattern, want) in [
        ("27/11/2026 11:15", "dd/MM/yyyy HH:mm", "2026-11-27T11:15:00.000Z"),
        ("7/1/2026", "d/M/yyyy", "2026-01-07T00:00:00.000Z"),
        ("17/12/2026", "d/M/yyyy", "2026-12-17T00:00:00.000Z"),
        ("68-01-01", "yy-MM-dd", "2068-01-01T00:00:00.000Z"),
        ("69-01-01", "yy-MM-dd", "1969-01-01T00:00:00.000Z"),
        ("27 Nov 2026", "dd MMM yyyy", "2026-11-27T00:00:00.000Z"),
        ("Fri 27 Nov 2026", "EEE dd MMM yyyy", "2026-11-27T00:00:00.000Z"),
        ("2026-060", "yyyy-DDD", "2026-03-01T00:00:00.000Z"),
        ("2024-366", "yyyy-DDD", "2024-12-31T00:00:00.000Z"),
        ("2026-060 03/01", "yyyy-DDD MM/dd", "2026-03-01T00:00:00.000Z"),
        ("20261127 12:00 AM", "yyyyMMdd hh:mm a", "2026-11-27T00:00:00.000Z"),
        ("20261127 12:00 PM", "yyyyMMdd hh:mm a", "2026-11-27T12:00:00.000Z"),
        ("20261127 1:05 PM", "yyyyMMdd h:mm a", "2026-11-27T13:05:00.000Z"),
        ("20261127 13:05 PM", "yyyyMMdd HH:mm a", "2026-11-27T13:05:00.000Z"),
        ("20261127 101500.9999999", "yyyyMMdd HHmmss.SSSSSSS", "2026-11-27T10:15:00.999Z"),
        ("20261127 101500.1236", "yyyyMMdd HHmmss.SSSS", "2026-11-27T10:15:00.123Z"),
        ("20261127 101500.5", "yyyyMMdd HHmmss.S", "2026-11-27T10:15:00.500Z"),
        ("2026-11-27T11:15:00+01:00", "yyyy-MM-dd'T'HH:mm:ssXXX", "2026-11-27T10:15:00.000Z"),
        ("20261127111500-0530", "yyyyMMddHHmmssXX", "2026-11-27T16:45:00.000Z"),
        ("20261127111500Z", "yyyyMMddHHmmssXX", "2026-11-27T11:15:00.000Z"),
        ("20261127é", "yyyyMMdd'é'", "2026-11-27T00:00:00.000Z"),
    ] {
        assert_eq!(read_in(text, pattern, "UTC").as_deref(), Ok(want), "{text} by {pattern}");
    }
}

#[test]
fn a_text_that_its_pattern_does_not_write_is_refused() {
    let date = "dd/MM/yyyy";
    for (text, pattern, want) in [
        ("27-11-2026", date, "its character 3 is not what the pattern writes there"),
        ("7/11/2026", date, "its character 1 does not begin `dd`"),
        (" 27/11/2026", date, "its character 1 does not begin `dd`"),
        ("27/11/26", date, "its character 7 does not begin `yyyy`"),
        ("27/11/2026 ", date, "it goes on after the pattern, at character 11"),
        ("é7/11/2026", date, "its character 1 does not begin `dd`"),
        ("29/02/2026", date, "the calendar has no such day"),
        ("31/04/2026", date, "the calendar has no such day"),
        ("01/01/0000", date, OUTSIDE),
        ("27 NOV 2026", "dd MMM yyyy", "its character 4 does not begin `MMM`"),
        ("Thu 27 Nov 2026", "EEE dd MMM yyyy", "that day is a Fri"),
        ("2026-366", "yyyy-DDD", "the year has no such day"),
        ("2026-000", "yyyy-DDD", "the year has no such day"),
        ("2026-060 03/02", "yyyy-DDD MM/dd", "its day of the year is not the day it writes"),
        ("20261127 2400", "yyyyMMdd HHmm", "the clock has no such time"),
        ("20261127 235960", "yyyyMMdd HHmmss", "the clock has no such time"),
        ("20261127 0060", "yyyyMMdd HHmm", "the clock has no such time"),
        ("20261127 13 PM", "yyyyMMdd hh a", "the clock has no such time"),
        ("20261127 00 AM", "yyyyMMdd hh a", "the clock has no such time"),
        ("20261127 13 AM", "yyyyMMdd HH a", "its AM or PM is not that of its hour"),
        ("20261127 10 am", "yyyyMMdd hh a", "its character 13 does not begin `a`"),
        ("20261127+24:00", "yyyyMMddXXX", "its character 9 does not begin `XXX`"),
        ("20261127+0100", "yyyyMMddXXX", "its character 9 does not begin `XXX`"),
        ("20261127z", "yyyyMMddXXX", "its character 9 does not begin `XXX`"),
    ] {
        assert_eq!(read_in(text, pattern, "UTC").unwrap_err(), want, "{text} by {pattern}");
    }
    // however long the text, what a pattern matches ends with the pattern
    let long = "1".repeat(262_144);
    assert_eq!(read_in(&long, date, "UTC").unwrap_err(), "its character 3 is not what the pattern writes there");
}

#[test]
fn a_pattern_that_would_be_wrong_in_silence_is_refused() {
    let refused = |pattern: &str| Pattern::new(pattern).unwrap_err();
    assert_eq!(refused("dd/mm/yyyy"), "`mm` is the minutes: the month is `MM`");
    assert_eq!(refused("yyyy-m-d"), "`m` is the minutes: the month is `M`");
    assert_eq!(refused("HH:MM"), "`MM` is the month: the minutes are `mm`");
    assert_eq!(refused("yyyy-MM-dd H'h'M"), "`M` writes a part that the pattern has already");
    assert_eq!(refused("dd H:M"), "`M` is the month: the minutes are `m`");
    assert_eq!(refused("hh:mm"), "`hh` is a clock of 12 hours: write `HH`, or add `a`");
    assert_eq!(refused("h"), "`h` is a clock of 12 hours: write `H`, or add `a`");
    // a part of a second where the seconds are meant
    for (pattern, letters, seconds) in [
        ("HH:mm:SS", "SS", "ss"),
        ("H:m:S", "S", "s"),
        ("HH:mm SSS", "SSS", "ss"),
        ("SSS", "SSS", "ss"),
    ] {
        let want = format!("`{letters}` is a part of a second: the seconds are `{seconds}`");
        assert_eq!(refused(pattern), want, "{pattern}");
    }
    for (pattern, letters, minutes) in [("HH:ss", "ss", "mm"), ("H:s", "s", "m"), ("ss", "ss", "mm")] {
        let want = format!("`{letters}` is the seconds: the minutes are `{minutes}`");
        assert_eq!(refused(pattern), want, "{pattern}");
    }
    // the minutes away from their hour are a month
    for (pattern, letters, month) in [
        ("yyyy-mm-dd HH", "mm", "MM"),
        ("dd/mm HH", "mm", "MM"),
        ("HH dd mm", "mm", "MM"),
        ("m d H", "m", "M"),
    ] {
        let want = format!("`{letters}` is the minutes: the month is `{month}`");
        assert_eq!(refused(pattern), want, "{pattern}");
    }
    for pattern in ["m H d M", "H:mm", "h'h'mm a", "mm HH", "HH:mm:ss.SSS"] {
        assert!(Pattern::new(pattern).is_ok(), "{pattern}");
    }
    let week_year = "`YYYY` is the year of a week, another one around the first of January: write `yyyy`";
    assert_eq!(refused("YYYY-MM-dd"), week_year);
    assert_eq!(refused("YYYY-ww"), week_year);
    for pattern in ["yyyy-ww", "w", "e"] {
        assert_eq!(refused(pattern), "weeks are not written yet", "{pattern}");
    }
    for pattern in ["DD/MM/yyyy", "D"] {
        assert_eq!(refused(pattern), "`DDD` is the day of the year, `dd` that of the month", "{pattern}");
    }
    for (pattern, run) in [("T", "T"), ("yyy", "yyy"), ("MMMM", "MMMM"), ("ddd", "ddd"), ("k", "k"), ("aa", "aa")] {
        let want = format!("`{run}` is no part of a pattern (a text that stands for itself goes between quotes, as `'T'`)");
        assert_eq!(refused(pattern), want);
    }
    assert_eq!(refused("yyyy-MM-dd'T"), "a quote is left open");
    assert_eq!(refused("yyyy yy"), "`yy` writes a part that the pattern has already");
    assert_eq!(refused("MM MMM"), "`MMM` writes a part that the pattern has already");
    assert_eq!(refused("HH hh a"), "`hh` writes a part that the pattern has already");
    assert_eq!(refused(""), "the pattern is empty");
    assert_eq!(refused(&"-".repeat(101)), "a pattern has 100 characters at most");
    assert!(Pattern::new(&"é".repeat(100)).is_ok());

    let reading = "a pattern to read needs a year, a month and a day (or `DDD`)";
    for pattern in ["MM/dd", "yyyy/dd", "yyyy/MM", "yyyy", "EEE yyyy-MM", "HH:mm"] {
        assert_eq!(Pattern::new(pattern).unwrap().reads_instant(true).unwrap_err(), reading, "{pattern}");
    }
    let two = |pattern: &str| Pattern::new(pattern).unwrap().reads_instant(true).unwrap_err();
    assert_eq!(two("yyyyMd"), "`M` reads one digit or two, and digits follow it: write `MM`");
    assert_eq!(two("d1/MM/yyyy"), "`d` reads one digit or two, and digits follow it: write `dd`");
    let offset = Pattern::new("yyyy-MM-ddXXX").unwrap();
    assert_eq!(offset.reads_instant(true).unwrap_err(), "the pattern holds the offset: leave the zone out");
    assert!(offset.reads_instant(false).is_ok());
    let local = Pattern::new("yyyy-MM-dd").unwrap();
    assert_eq!(local.reads_instant(false).unwrap_err(), "the pattern holds no offset: say the zone");
    for (pattern, letters) in [("yyyy-MM-dd HH", "HH"), ("yyyy-MM-dd XXX", "XXX"), ("mm HH", "mm"), ("a", "a")] {
        let pattern = Pattern::new(pattern).unwrap();
        let want = format!("`{letters}` is of the clock, and a day holds no hour");
        assert_eq!(pattern.reads_day().unwrap_err(), want);
        assert_eq!(pattern.writes_day().unwrap_err(), want);
    }
    // writing needs no year, and a single letter may be followed by digits
    assert!(Pattern::new("d/M").unwrap().writes_day().is_ok());
    assert!(Pattern::new("yyyyMd").unwrap().writes_day().is_ok());
}

#[test]
fn a_zone_is_a_name_utc_or_an_offset() {
    for name in ["UTC", "+00:00", "-23:59", "Europe/Paris", "America/Argentina/Buenos_Aires", "Etc/GMT+5"] {
        assert!(zone(name).is_ok(), "{name}");
    }
    let refused =
        "no zone has that name: one of the IANA database (\"Europe/Paris\"), \"UTC\", or an offset (\"+01:00\")";
    for name in ["", "Paris", "CEST", "+1", "+0100", "+24:00", "+01:60", "Etc/Unknown", "local", "Europe/Paris ", "Z"] {
        assert_eq!(zone(name).unwrap_err(), refused, "{name:?}");
    }
    assert_eq!(written("2026-07-01T00:00:00Z", "HH:mm XXX", "+05:45"), "05:45 +05:45");
}

#[test]
fn the_clocks_of_a_zone_are_read_and_written() {
    let local = "yyyy-MM-dd HH:mm";
    for (text, place, want) in [
        ("2026-01-15 12:00", "Europe/Paris", "2026-01-15T11:00:00.000Z"),
        ("2026-07-15 12:00", "Europe/Paris", "2026-07-15T10:00:00.000Z"),
        // skipped: as if the clocks had not moved yet, 03:30
        ("2026-03-29 02:30", "Europe/Paris", "2026-03-29T01:30:00.000Z"),
        // shown twice: the first of the two
        ("2026-10-25 02:30", "Europe/Paris", "2026-10-25T00:30:00.000Z"),
        ("2026-03-08 02:30", "America/New_York", "2026-03-08T07:30:00.000Z"),
        ("2026-11-01 01:30", "America/New_York", "2026-11-01T05:30:00.000Z"),
        ("2026-07-15 12:00", "Asia/Kolkata", "2026-07-15T06:30:00.000Z"),
        // Lord Howe moves by half an hour: from +10:30 to +11:00
        ("2026-10-04 02:15", "Australia/Lord_Howe", "2026-10-03T15:45:00.000Z"),
        ("2026-04-05 01:45", "Australia/Lord_Howe", "2026-04-04T14:45:00.000Z"),
        // a day that begins at 1:00
        ("2026-09-06 00:00", "America/Santiago", "2026-09-06T04:00:00.000Z"),
        ("2018-11-04 00:00", "America/Sao_Paulo", "2018-11-04T03:00:00.000Z"),
        // far past the last change that the database lists
        ("2150-07-15 12:00", "Europe/Paris", "2150-07-15T10:00:00.000Z"),
    ] {
        assert_eq!(read_in(text, local, place).as_deref(), Ok(want), "{text} in {place}");
    }
    assert_eq!(written("2026-03-29T01:30:00Z", local, "Europe/Paris"), "2026-03-29 03:30");
    // a day whose midnight the clocks skip begins at 1:00
    assert_eq!(read_in("2018-11-04", "yyyy-MM-dd", "America/Sao_Paulo").as_deref(), Ok("2018-11-04T03:00:00.000Z"));
    // Paris kept its own mean time until 1911, some seconds off a whole minute
    assert_eq!(written("1900-01-01T00:00:00Z", local, "Europe/Paris"), "1900-01-01 00:09");
    let t = write_at(at("1900-01-01T00:00:00Z"), &Pattern::new("XXX").unwrap(), &zone("Europe/Paris").unwrap());
    assert_eq!(t.unwrap_err(), "the zone was off UTC by a part of a minute then, which `XXX` cannot write");
    // the years end where the clocks of the zone say so
    let year = Pattern::new("yyyy").unwrap();
    assert_eq!(write_at(LAST, &year, &zone("+01:00").unwrap()).unwrap_err(), OUTSIDE);
    assert_eq!(write_at(FIRST, &year, &zone("-01:00").unwrap()).unwrap_err(), OUTSIDE);
    assert_eq!(write_at(LAST, &year, &zone("-01:00").unwrap()).as_deref(), Ok("9999"));
    assert_eq!(read_in("0001-01-01 00:00", local, "+01:00").unwrap_err(), OUTSIDE);
    assert_eq!(read_in("9999-12-31 23:59", local, "-01:00").unwrap_err(), OUTSIDE);
    // the last day of 9999, which often stands for "never", and its summers
    assert_eq!(read_in("9999-12-31 23:59", local, "Europe/Paris").as_deref(), Ok("9999-12-31T22:59:00.000Z"));
    assert_eq!(read_in("9999-07-15 12:00", local, "Europe/Paris").as_deref(), Ok("9999-07-15T10:00:00.000Z"));
    assert_eq!(written("9999-12-31T22:59:00Z", "EEE yyyy-MM-dd HH:mm XXX", "Europe/Paris"), "Fri 9999-12-31 23:59 +01:00");
    assert_eq!(written("9999-07-15T10:00:00Z", local, "Europe/Paris"), "9999-07-15 12:00");
    let short = Pattern::new("yy").unwrap();
    for text in ["1968-12-31T00:00:00Z", "2069-01-01T00:00:00Z"] {
        let refused = write_at(at(text), &short, &zone("UTC").unwrap()).unwrap_err();
        assert_eq!(refused, "`yy` writes the years 1969 to 2068, which it reads back: write `yyyy`");
    }
}

#[test]
fn what_is_written_is_read_back() {
    let patterns = [
        "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
        "dd/MMM/yyyy hh:mm:ss.SSS a XX",
        "EEE, d MMM yyyy H:mm:ss.SSS XXX",
        "yyyy DDD HHmmssSSSXX",
    ];
    for t in ["1969-01-01T00:00:00Z", "2026-03-29T01:00:00.001Z", "2026-10-25T00:59:59.999Z", "2067-12-31T23:59:59Z"] {
        for place in ["UTC", "Europe/Paris", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe"] {
            for pattern in patterns {
                let text = written(t, pattern, place);
                assert_eq!(read_in(&text, pattern, place), write_instant(at(t)), "{text} by {pattern}");
            }
        }
    }
}

#[test]
fn a_duration_is_a_number_and_one_unit() {
    let moved = |t: &str, by: &str, back| duration(by).and_then(|by| move_instant(at(t), by, back)).and_then(write_instant);
    let t = "2026-03-28T12:00:00Z";
    for (by, want) in [
        ("30s", "2026-03-28T12:00:30.000Z"),
        ("1 second", "2026-03-28T12:00:01.000Z"),
        ("15m", "2026-03-28T12:15:00.000Z"),
        ("2 minutes", "2026-03-28T12:02:00.000Z"),
        ("12h", "2026-03-29T00:00:00.000Z"),
        ("1 hour", "2026-03-28T13:00:00.000Z"),
        ("7d", "2026-04-04T12:00:00.000Z"),
        ("3 days", "2026-03-31T12:00:00.000Z"),
        ("2w", "2026-04-11T12:00:00.000Z"),
        (" 1 week ", "2026-04-04T12:00:00.000Z"),
        ("0d", "2026-03-28T12:00:00.000Z"),
    ] {
        assert_eq!(moved(t, by, false).as_deref(), Ok(want), "{by}");
    }
    assert_eq!(moved(t, "12h", true).as_deref(), Ok("2026-03-28T00:00:00.000Z"));
    let no_length = "a month has no length in hours: take the day first, `format(t, \"yyyy-MM-dd\", zone)`";
    assert_eq!(moved(t, "1 month", false).unwrap_err(), no_length);
    assert_eq!(moved(t, "2 years", true).unwrap_err(), no_length.replace("a month", "a year"));
    for by in ["", "d", "1", "-1d", "1.5h", "1d 12h", "1  day", "1mo", "1y", "1 Day", "1 sec", "+1d"] {
        assert_eq!(duration(by).unwrap_err(), NOT_A_DURATION, "{by:?}");
    }
    for by in ["9000000000w", "99999999999999999999d", "3000000 days"] {
        assert_eq!(moved(t, by, false).unwrap_err(), OUTSIDE, "{by}");
        assert_eq!(moved(t, by, true).unwrap_err(), OUTSIDE, "{by}");
    }

    let day_moved = |d: &str, by: &str, back| duration(by).and_then(|by| move_day(day(d)?, by, back)).map(write_day);
    for (d, by, back, want) in [
        ("2026-01-31", "1 month", false, "2026-02-28"),
        ("2024-01-31", "1 month", false, "2024-02-29"),
        ("2026-03-31", "1 month", true, "2026-02-28"),
        ("2024-02-29", "1 year", false, "2025-02-28"),
        ("2024-02-29", "4 years", false, "2028-02-29"),
        ("2026-12-31", "1d", false, "2027-01-01"),
        ("2027-01-01", "1 day", true, "2026-12-31"),
        ("2026-11-27", "2w", false, "2026-12-11"),
        ("2026-11-27", "30 days", false, "2026-12-27"),
    ] {
        assert_eq!(day_moved(d, by, back).as_deref(), Ok(want), "{d} {by}");
    }
    let hours = "a day holds no hour: move it by days, weeks, months or years";
    for by in ["12h", "24h", "1m", "60s"] {
        assert_eq!(day_moved("2026-01-01", by, false).unwrap_err(), hours, "{by}");
    }
    for (d, by, back) in [("9999-12-31", "1d", false), ("0001-01-01", "1d", true), ("0001-06-01", "1 year", true)] {
        assert_eq!(day_moved(d, by, back).unwrap_err(), OUTSIDE, "{d} {by}");
    }
    for by in ["99999999999999999999d", "9000000000 months", "20000 years"] {
        assert_eq!(day_moved("2026-01-01", by, false).unwrap_err(), OUTSIDE, "{by}");
    }
}

#[test]
fn from_one_to_another_is_counted_in_a_unit() {
    let b = |a: &str, b: &str, unit: &str| counted_in(unit).map(|one| between_instants(at(a), at(b), one));
    let (a, z) = ("2026-11-27T10:00:00Z", "2026-11-27T11:30:00Z");
    for (unit, want) in [("hours", 1.5), ("h", 1.5), ("minutes", 90.0), ("m", 90.0), ("s", 5400.0), ("ms", 5_400_000.0)] {
        assert_eq!(b(a, z, unit), Ok(want), "{unit}");
        assert_eq!(b(z, a, unit), Ok(-want), "{unit}");
    }
    assert_eq!(b("2026-01-01T00:00:00Z", "2026-01-08T00:00:00Z", "weeks"), Ok(1.0));
    assert_eq!(b("1970-01-01T00:00:00Z", "2026-11-27T10:15:00.5Z", "seconds"), Ok(1_795_774_500.5));
    let no_unit = "it is no unit: milliseconds, seconds, minutes, hours, days or weeks (ms, s, m, h, d, w)";
    for unit in ["months", "years", "day", "H", ""] {
        assert_eq!(counted_in(unit).unwrap_err(), no_unit, "{unit:?}");
    }
    let d = |a: &str, b: &str, unit: &str| between_days(day(a)?, day(b)?, counted_in(unit)?);
    assert_eq!(d("2026-03-28", "2026-03-30", "days"), Ok(2.0));
    assert_eq!(d("2026-03-30", "2026-03-28", "d"), Ok(-2.0));
    assert_eq!(d("2026-01-01", "2026-01-11", "weeks"), Ok(10.0 / 7.0));
    assert_eq!(d("0001-01-01", "9999-12-31", "days"), Ok(3_652_058.0));
    assert_eq!(d("2026-01-01", "2026-01-02", "hours").unwrap_err(), "two days are counted in days or weeks");
}

// ─────────────────────── cases from another implementation ───────────────────

/// What these functions give for a drawn case: `null` where they refuse it.
fn answer(case: &Value) -> Value {
    let text = |key: &str| case[key].as_str().unwrap_or_else(|| panic!("no {key} in {case}"));
    let number = |key: &str| case[key].as_i64().unwrap_or_else(|| panic!("no {key} in {case}"));
    let pattern = || Pattern::new(text("pattern")).unwrap();
    let found: Result<Value, String> = match text("op") {
        "write" => write_at(number("ms"), &pattern(), &zone(text("zone")).unwrap()).map(Value::from),
        "read" => {
            let place = case["zone"].as_str().map(|name| zone(name).unwrap());
            read_instant(text("text"), &pattern(), place.as_ref()).map(Value::from)
        }
        "day_write" => write_date(day(text("day")).unwrap(), &pattern()).map(Value::from),
        "day_read" => read_day(text("text"), &pattern()).map(|d| Value::from(write_day(d))),
        "move" => {
            let back = case["back"] == json!(true);
            duration(text("by")).and_then(|by| match case["day"].as_str() {
                Some(d) => move_day(day(d).unwrap(), by, back).map(|d| Value::from(write_day(d))),
                None => move_instant(number("ms"), by, back).map(Value::from),
            })
        }
        "between" => counted_in(text("unit")).and_then(|one| match case["day"].as_str() {
            Some(d) => between_days(day(d).unwrap(), day(text("to_day")).unwrap(), one).map(Value::from),
            None => Ok(Value::from(between_instants(number("ms"), number("to_ms"), one))),
        }),
        "number" => {
            let Value::Number(n) = &case["n"] else { panic!("no n in {case}") };
            Ok(Value::from(Digits::new(text("pattern")).unwrap().write(n)))
        }
        op => panic!("no such case: {op}"),
    };
    found.unwrap_or(Value::Null)
}

/// Each line is a case and, in `want`, what Python's `datetime` and `zoneinfo`
/// give for it. `VEJAS_TIMES_CASES` names another file of them.
#[test]
fn the_drawn_cases_give_their_answers() {
    let cases = match std::env::var("VEJAS_TIMES_CASES") {
        Ok(path) => std::fs::read_to_string(path).unwrap(),
        Err(_) => include_str!("times_cases.jsonl").to_string(),
    };
    let mut wrong = Vec::new();
    let mut count = 0;
    for line in cases.lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let (got, want) = (answer(&case), &case["want"]);
        let same = match (got.as_f64(), want.as_f64()) {
            (Some(got), Some(want)) => got == want,
            _ => got == *want,
        };
        count += 1;
        if !same {
            wrong.push(format!("{line} gave {got}"));
        }
    }
    let first: Vec<&String> = wrong.iter().take(20).collect();
    assert!(count >= 300 && wrong.is_empty(), "{} of {count} cases are wrong: {first:#?}", wrong.len());
}
