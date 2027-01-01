//! Instants, days, zones, patterns and durations: what a flow's functions on
//! dates compute (ADR-0053). Plain Rust types, no value of the language but its
//! numbers. There is no clock here, and nothing of the machine: the zone database is the one
//! built into the program.
//!
//! An instant is the milliseconds since 1970-01-01 UTC, in the years 1 to
//! 9999; a day is a date of the calendar. The reasons given for a refusal name
//! neither the value nor the zone: the caller says them as the language tells
//! a value.

use std::sync::OnceLock;

use jiff::civil::{Date, DateTime, Weekday};
use jiff::tz::{Offset, TimeZone, TimeZoneDatabase};
use jiff::{Span, Timestamp};
use serde_json::Number;
use vejas_connector::envelope::rfc3339_millis;

use super::written::every_digit;

/// `0001-01-01T00:00:00.000Z`.
const FIRST: i64 = -62_135_596_800_000;
/// `9999-12-31T23:59:59.999Z`.
const LAST: i64 = 253_402_300_799_999;

pub const OUTSIDE: &str = "it is past the years 1 to 9999";

/// The characters of a pattern, at most: what bounds the text it can read.
pub const PATTERN_MAX: usize = 100;

const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const WEEKDAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

// ──────────────────────────── instants and days ────────────────────────────

fn within(millis: i64) -> Result<i64, String> {
    if (FIRST..=LAST).contains(&millis) {
        Ok(millis)
    } else {
        Err(OUTSIDE.into())
    }
}

/// The instant an RFC 3339 text writes, its offset with it.
pub fn instant(text: &str) -> Result<i64, String> {
    match rfc3339_millis(text) {
        Some(millis) => within(millis),
        // what would be a time with an offset, if it had one
        None if text.len() <= 40 && rfc3339_millis(&format!("{text}Z")).is_some() => Err("it has no offset: read it \
             in its zone, `time(x, \"yyyy-MM-dd'T'HH:mm:ss\", \"Europe/Paris\")`"
            .into()),
        None => Err("it is no time as `2026-11-27T11:15:00+01:00` is one".into()),
    }
}

/// The milliseconds of 400 years: the calendar, its weekdays and the rules of
/// a zone's clocks come back the same after them.
const CYCLE: i64 = 146_097 * 86_400_000;

/// What the clocks of `zone` show at an instant, and their offset in seconds.
///
/// The library's instants stop two days short of the end of 9999, where a date
/// that stands for "never" is: the last years are looked up 400 years earlier.
fn shown(millis: i64, zone: &TimeZone) -> Result<(DateTime, i32), String> {
    let late = within(millis)? > LAST - CYCLE / 2;
    let at = if late { millis - CYCLE } else { millis };
    let at = Timestamp::from_millisecond(at).map_err(|_| OUTSIDE.to_string())?;
    let mut local = zone.to_datetime(at);
    if late {
        let year = local.year() + 400;
        local = local.with().year(year).build().map_err(|_| OUTSIDE.to_string())?;
    }
    Ok((local, zone.to_offset(at).seconds()))
}

/// The instant at which the clocks of `zone` show `local`: the one they would
/// have shown if they had not moved yet when they skip it, the first of the two
/// when they show it twice.
fn shown_at(local: DateTime, zone: &TimeZone) -> Result<i64, String> {
    let late = local.year() > 9000;
    let local = if late {
        local.with().year(local.year() - 400).build().map_err(|_| OUTSIDE.to_string())?
    } else {
        local
    };
    let at = zone.to_ambiguous_timestamp(local).compatible().map_err(|_| OUTSIDE.to_string())?;
    within(at.as_millisecond() + if late { CYCLE } else { 0 })
}

/// An instant as the language writes it: `2026-11-27T10:15:00.123Z`.
pub fn write_instant(millis: i64) -> Result<String, String> {
    let (t, _) = shown(millis, &TimeZone::UTC)?;
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        t.year(),
        t.month(),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.subsec_nanosecond() / 1_000_000
    ))
}

/// The units of a number of them since 1970.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Since {
    Seconds,
    Milliseconds,
}

pub fn since(unit: &str) -> Result<Since, String> {
    match unit {
        "seconds" => Ok(Since::Seconds),
        "milliseconds" => Ok(Since::Milliseconds),
        _ => Err("a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC".into()),
    }
}

/// Whether `text`, which is no unit that `since` takes, is a word for one:
/// read as a pattern, it would be refused for its letters.
pub fn meant_as_unit(text: &str) -> bool {
    const WORDS: [&str; 28] = [
        "s", "sec", "secs", "second", "seconds", "ms", "msec", "milli", "millis", "millisecond", "milliseconds",
        "us", "micros", "microsecond", "microseconds", "ns", "nanos", "nanosecond", "nanoseconds", "unix", "epoch",
        "timestamp", "minute", "minutes", "hour", "hours", "day", "days",
    ];
    WORDS.iter().any(|word| text.eq_ignore_ascii_case(word))
}

/// The instant `n` units after 1970-01-01 UTC. A part of a millisecond is
/// left out, toward the past as a fraction of a second is cut in a text. It is
/// cut on the digits the number is written with: a float times a thousand
/// would give 1.001 seconds one millisecond less.
pub fn since_1970(n: &Number, unit: Since) -> Result<i64, String> {
    let text = every_digit(n);
    let (negative, text) = match text.strip_prefix('-') {
        Some(text) => (true, text),
        None => (false, text.as_str()),
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    // the digits of a second that are milliseconds
    let places = match unit {
        Since::Seconds => 3,
        Since::Milliseconds => 0,
    };
    let kept = fraction.bytes().chain(std::iter::repeat(b'0')).take(places);
    let mut millis: i64 = 0;
    for digit in whole.bytes().chain(kept) {
        let more = millis.checked_mul(10).and_then(|m| m.checked_add(i64::from(digit - b'0')));
        millis = more.ok_or(OUTSIDE)?;
    }
    if negative {
        let left = fraction.bytes().skip(places).any(|d| d != b'0');
        millis = -millis - i64::from(left);
    }
    within(millis)
}

/// Whether `text` has the shape of a day, `2026-11-27`.
pub fn shaped_as_day(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() == 10 && b.iter().enumerate().all(|(i, c)| if i == 4 || i == 7 { *c == b'-' } else { c.is_ascii_digit() })
}

fn date(year: i32, month: u32, day: u32) -> Result<Date, String> {
    if !(1..=9999).contains(&year) {
        return Err(OUTSIDE.into());
    }
    let (month, day) = (i8::try_from(month).unwrap_or(0), i8::try_from(day).unwrap_or(0));
    Date::new(year as i16, month, day).map_err(|_| "the calendar has no such day".into())
}

/// A day written `2026-11-27`.
pub fn day(text: &str) -> Result<Date, String> {
    if !shaped_as_day(text) {
        return Err("it is no day as `2026-11-27` is one".into());
    }
    let n = |from: usize, to: usize| text[from..to].parse::<u32>().unwrap_or(0);
    date(n(0, 4) as i32, n(5, 7), n(8, 10))
}

pub fn write_day(d: Date) -> String {
    format!("{:04}-{:02}-{:02}", d.year(), d.month(), d.day())
}

// ───────────────────────────────── zones ─────────────────────────────────

/// `+01:00`, or `+0100` without the colon, in minutes.
fn offset_minutes(text: &[u8], colon: bool) -> Option<i32> {
    let sign = match text.first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let minutes_at = if colon { 4 } else { 3 };
    if text.len() != minutes_at + 2 || (colon && text[3] != b':') {
        return None;
    }
    let two = |at: usize| {
        let (a, b) = (text[at], text[at + 1]);
        (a.is_ascii_digit() && b.is_ascii_digit()).then(|| i32::from(a - b'0') * 10 + i32::from(b - b'0'))
    };
    let (h, m) = (two(1)?, two(minutes_at)?);
    (h <= 23 && m <= 59).then_some(sign * (h * 60 + m))
}

fn fixed(minutes: i32) -> Option<TimeZone> {
    Offset::from_seconds(minutes * 60).ok().map(TimeZone::fixed)
}

/// A zone by its name in the IANA database, `UTC`, or an offset (`+01:00`).
pub fn zone(name: &str) -> Result<TimeZone, String> {
    static DATABASE: OnceLock<TimeZoneDatabase> = OnceLock::new();
    let refused = || {
        "no zone has that name: one of the IANA database (\"Europe/Paris\"), \"UTC\", or an offset (\"+01:00\")"
            .to_string()
    };
    if name == "UTC" {
        return Ok(TimeZone::UTC);
    }
    if name.starts_with(['+', '-']) {
        return offset_minutes(name.as_bytes(), true).and_then(fixed).ok_or_else(refused);
    }
    let found = DATABASE.get_or_init(TimeZoneDatabase::bundled).get(name).map_err(|_| refused())?;
    if found.is_unknown() {
        return Err(refused());
    }
    Ok(found)
}

// ──────────────────────────────── patterns ───────────────────────────────

#[derive(Clone, Copy, PartialEq, Debug)]
enum Field {
    /// `yyyy`, or `yy`.
    Year(bool),
    /// `M` is 1, `MM` 2, `MMM` 3 letters.
    Month(u8),
    Day(u8),
    DayOfYear,
    Weekday,
    /// `H` or `HH`.
    Hour(u8),
    /// `h` or `hh`.
    Hour12(u8),
    Minute(u8),
    Second(u8),
    Fraction(u8),
    Half,
    /// `XXX` has the colon, `XX` not.
    Offset(bool),
}

impl Field {
    /// The letters that write it.
    fn letters(self) -> String {
        let (letter, n) = match self {
            Field::Year(long) => ('y', if long { 4 } else { 2 }),
            Field::Month(n) => ('M', n),
            Field::Day(n) => ('d', n),
            Field::DayOfYear => ('D', 3),
            Field::Weekday => ('E', 3),
            Field::Hour(n) => ('H', n),
            Field::Hour12(n) => ('h', n),
            Field::Minute(n) => ('m', n),
            Field::Second(n) => ('s', n),
            Field::Fraction(n) => ('S', n),
            Field::Half => ('a', 1),
            Field::Offset(colon) => ('X', if colon { 3 } else { 2 }),
        };
        std::iter::repeat_n(letter, usize::from(n)).collect()
    }

    /// What it says of a time: a pattern says each thing once.
    fn part(self) -> u8 {
        match self {
            Field::Year(_) => 0,
            Field::Month(_) => 1,
            Field::Day(_) => 2,
            Field::DayOfYear => 3,
            Field::Weekday => 4,
            Field::Hour(_) | Field::Hour12(_) => 5,
            Field::Minute(_) => 6,
            Field::Second(_) => 7,
            Field::Fraction(_) => 8,
            Field::Half => 9,
            Field::Offset(_) => 10,
        }
    }

    /// Whether it is of the clock or of a zone, which a day has not.
    fn of_the_clock(self) -> bool {
        self.part() >= 5
    }

    /// Whether digits write it.
    fn digits(self) -> bool {
        !matches!(self, Field::Month(3) | Field::Weekday | Field::Half | Field::Offset(_))
    }

    /// Whether it reads one digit or two, as the text has them.
    fn one_or_two(self) -> bool {
        matches!(
            self,
            Field::Month(1) | Field::Day(1) | Field::Hour(1) | Field::Hour12(1) | Field::Minute(1) | Field::Second(1)
        )
    }
}

#[derive(Debug)]
enum Item {
    Text(String),
    Part(Field),
}

/// A pattern of a date, read and looked at.
#[derive(Debug)]
pub struct Pattern {
    items: Vec<Item>,
}

fn field_of(letter: u8, n: usize) -> Result<Field, String> {
    let n8 = n.min(255) as u8;
    let found = match (letter, n) {
        (b'y', 4) => Field::Year(true),
        (b'y', 2) => Field::Year(false),
        (b'M', 1..=3) => Field::Month(n8),
        (b'd', 1 | 2) => Field::Day(n8),
        (b'D', 3) => Field::DayOfYear,
        (b'E', 3) => Field::Weekday,
        (b'H', 1 | 2) => Field::Hour(n8),
        (b'h', 1 | 2) => Field::Hour12(n8),
        (b'm', 1 | 2) => Field::Minute(n8),
        (b's', 1 | 2) => Field::Second(n8),
        (b'S', 1..=9) => Field::Fraction(n8),
        (b'a', 1) => Field::Half,
        (b'X', 3) => Field::Offset(true),
        (b'X', 2) => Field::Offset(false),
        (b'Y', _) => {
            return Err("`YYYY` is the year of a week, another one around the first of January: write `yyyy`".into())
        }
        (b'w' | b'e', _) => return Err("weeks are not written yet".into()),
        (b'D', 1 | 2) => return Err("`DDD` is the day of the year, `dd` that of the month".into()),
        _ => {
            // a few of them: the pattern may be long
            let run: String = std::iter::repeat_n(char::from(letter), n.min(12)).collect();
            return Err(format!(
                "`{run}` is no part of a pattern (a text that stands for itself goes between quotes, as `'T'`)"
            ));
        }
    };
    Ok(found)
}

impl Pattern {
    /// The pattern `text` writes, or why it writes none.
    pub fn new(text: &str) -> Result<Pattern, String> {
        if text.is_empty() {
            return Err("the pattern is empty".into());
        }
        if text.len() > PATTERN_MAX && text.chars().nth(PATTERN_MAX).is_some() {
            return Err(format!("a pattern has {PATTERN_MAX} characters at most"));
        }
        let mut items = Vec::new();
        let mut plain = String::new();
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\'' {
                // two quotes are one, inside quotes and outside
                if chars.next_if_eq(&'\'').is_some() {
                    plain.push('\'');
                    continue;
                }
                loop {
                    match chars.next() {
                        None => return Err("a quote is left open".into()),
                        Some('\'') if chars.next_if_eq(&'\'').is_some() => plain.push('\''),
                        Some('\'') => break,
                        Some(c) => plain.push(c),
                    }
                }
            } else if c.is_ascii_alphabetic() {
                let mut n = 1;
                while chars.next_if_eq(&c).is_some() {
                    n += 1;
                }
                if !plain.is_empty() {
                    items.push(Item::Text(std::mem::take(&mut plain)));
                }
                items.push(Item::Part(field_of(c as u8, n)?));
            } else {
                plain.push(c);
            }
        }
        if !plain.is_empty() {
            items.push(Item::Text(plain));
        }
        let pattern = Pattern { items };
        pattern.coherent()?;
        Ok(pattern)
    }

    fn fields(&self) -> impl Iterator<Item = Field> + '_ {
        self.items.iter().filter_map(|item| match item {
            Item::Part(field) => Some(*field),
            Item::Text(_) => None,
        })
    }

    fn has(&self, part: Field) -> bool {
        self.fields().any(|f| f.part() == part.part())
    }

    /// Refuses the parts that do not go together, each one a date that would
    /// be wrong with nothing said.
    fn coherent(&self) -> Result<(), String> {
        let mut seen = 0u16;
        let mut before = None;
        for field in self.fields() {
            if seen & (1 << field.part()) != 0 {
                return Err(format!("`{}` writes a part that the pattern has already", field.letters()));
            }
            seen |= 1 << field.part();
            if matches!(field, Field::Month(1 | 2)) && matches!(before, Some(Field::Hour(_) | Field::Hour12(_))) {
                let minutes = "m".repeat(field.letters().len());
                return Err(format!("`{}` is the month: the minutes are `{minutes}`", field.letters()));
            }
            before = Some(field);
        }
        let hour = self.has(Field::Hour(1));
        for field in self.fields() {
            match field {
                Field::Minute(n) if !hour => {
                    let month = "M".repeat(usize::from(n));
                    return Err(format!("`{}` is the minutes: the month is `{month}`", field.letters()));
                }
                Field::Hour12(_) if !self.has(Field::Half) => {
                    let (short, long) = (field.letters(), field.letters().to_uppercase());
                    return Err(format!("`{short}` is a clock of 12 hours: write `{long}`, or add `a`"));
                }
                _ => {}
            }
        }
        // what looks like a clock and is not one
        let fields: Vec<Field> = self.fields().collect();
        let is_hour = |at: Option<&Field>| matches!(at, Some(Field::Hour(_) | Field::Hour12(_)));
        for (i, field) in fields.iter().enumerate() {
            let before = i.checked_sub(1).and_then(|i| fields.get(i));
            let letters = field.letters();
            match field {
                // right after the hour, or first with the hour right after, as
                // in the order of a crontab
                Field::Minute(n) if !is_hour(before) && !(i == 0 && is_hour(fields.get(1))) => {
                    let month = "M".repeat(usize::from(*n));
                    return Err(format!("`{letters}` is the minutes: the month is `{month}`"));
                }
                Field::Second(n) if !self.has(Field::Minute(1)) => {
                    let minutes = "m".repeat(usize::from(*n));
                    return Err(format!("`{letters}` is the seconds: the minutes are `{minutes}`"));
                }
                Field::Fraction(n) if !matches!(before, Some(Field::Second(_))) => {
                    let seconds = "s".repeat(usize::from(*n).min(2));
                    return Err(format!("`{letters}` is a part of a second: the seconds are `{seconds}`"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Whether anything of a time is in it.
    pub fn has_a_part(&self) -> bool {
        self.fields().next().is_some()
    }

    /// Whether the pattern says its offset.
    pub fn has_offset(&self) -> bool {
        self.has(Field::Offset(true))
    }

    /// What a pattern that reads needs: a year, a month and a day, and digits
    /// that can be told apart.
    fn reads(&self) -> Result<(), String> {
        let year = self.has(Field::Year(true));
        let month_and_day = self.has(Field::Month(1)) && self.has(Field::Day(1));
        if !year || !(month_and_day || self.has(Field::DayOfYear)) {
            return Err("a pattern to read needs a year, a month and a day (or `DDD`)".into());
        }
        for pair in self.items.windows(2) {
            let Item::Part(field) = &pair[0] else { continue };
            let digit_next = match &pair[1] {
                Item::Part(next) => next.digits(),
                Item::Text(text) => text.starts_with(|c: char| c.is_ascii_digit()),
            };
            if field.one_or_two() && digit_next {
                let one = field.letters();
                return Err(format!("`{one}` reads one digit or two, and digits follow it: write `{one}{one}`"));
            }
        }
        Ok(())
    }

    /// Whether it reads an instant, with a zone beside it or not.
    pub fn reads_instant(&self, zoned: bool) -> Result<(), String> {
        self.reads()?;
        match (self.has_offset(), zoned) {
            (true, true) => Err("the pattern holds the offset: leave the zone out".into()),
            (false, false) => Err("the pattern holds no offset: say the zone".into()),
            _ => Ok(()),
        }
    }

    fn holds_no_hour(&self) -> Result<(), String> {
        match self.fields().find(|f| f.of_the_clock()) {
            Some(field) => Err(format!("`{}` is of the clock, and a day holds no hour", field.letters())),
            None => Ok(()),
        }
    }

    pub fn reads_day(&self) -> Result<(), String> {
        self.holds_no_hour()?;
        self.reads()
    }

    pub fn writes_day(&self) -> Result<(), String> {
        self.holds_no_hour()
    }
}

// ──────────────────────────────── reading ────────────────────────────────

/// What a pattern found in a text.
#[derive(Default)]
struct Found {
    year: u32,
    month: Option<u32>,
    day: Option<u32>,
    of_year: Option<u32>,
    weekday: Option<usize>,
    hour: u32,
    hour12: Option<u32>,
    afternoon: Option<bool>,
    minute: u32,
    second: u32,
    millis: u32,
    offset: Option<i32>,
}

/// The number at the head of `text`, of `least` to `most` digits.
fn take_number(text: &mut &[u8], least: usize, most: usize) -> Option<u32> {
    let n = text.iter().take(most).take_while(|b| b.is_ascii_digit()).count();
    if n < least {
        return None;
    }
    let (digits, rest) = text.split_at(n);
    *text = rest;
    Some(digits.iter().fold(0, |sum, d| sum * 10 + u32::from(d - b'0')))
}

fn take_name(text: &mut &[u8], names: &[&str]) -> Option<usize> {
    let at = names.iter().position(|name| text.starts_with(name.as_bytes()))?;
    *text = &text[names[at].len()..];
    Some(at)
}

fn take_offset(text: &mut &[u8], colon: bool) -> Option<i32> {
    if text.first() == Some(&b'Z') {
        *text = &text[1..];
        return Some(0);
    }
    let len = if colon { 6 } else { 5 };
    let minutes = offset_minutes(text.get(..len)?, colon)?;
    *text = &text[len..];
    Some(minutes)
}

fn take_field(text: &mut &[u8], field: Field, found: &mut Found) -> Option<()> {
    let digits = |n: u8| if n == 1 { (1, 2) } else { (2, 2) };
    let mut number = |(least, most): (usize, usize)| take_number(text, least, most);
    match field {
        Field::Year(true) => found.year = number((4, 4))?,
        Field::Year(false) => {
            let short = number((2, 2))?;
            found.year = if short <= 68 { 2000 + short } else { 1900 + short };
        }
        Field::Month(3) => found.month = Some(take_name(text, &MONTHS)? as u32 + 1),
        Field::Month(n) => found.month = Some(number(digits(n))?),
        Field::Day(n) => found.day = Some(number(digits(n))?),
        Field::DayOfYear => found.of_year = Some(number((3, 3))?),
        Field::Weekday => found.weekday = Some(take_name(text, &WEEKDAYS)?),
        Field::Hour(n) => found.hour = number(digits(n))?,
        Field::Hour12(n) => found.hour12 = Some(number(digits(n))?),
        Field::Minute(n) => found.minute = number(digits(n))?,
        Field::Second(n) => found.second = number(digits(n))?,
        Field::Fraction(n) => {
            // kept to the millisecond, the rest left out
            for place in 0..n {
                let digit = number((1, 1))?;
                if place < 3 {
                    found.millis += digit * [100, 10, 1][usize::from(place)];
                }
            }
        }
        Field::Half => found.afternoon = Some(take_name(text, &["AM", "PM"])? == 1),
        Field::Offset(colon) => found.offset = Some(take_offset(text, colon)?),
    }
    Some(())
}

/// What `pattern` reads in `text`, all of it.
fn read(text: &str, pattern: &Pattern) -> Result<Found, String> {
    let mut rest = text.as_bytes();
    let mut found = Found::default();
    let at = |rest: &[u8]| {
        // what is left begins on a character: all that was read is whole ones
        let read = text.len() - rest.len();
        text.get(..read).map_or(read, |head| head.chars().count()) + 1
    };
    for item in &pattern.items {
        let here = rest;
        match item {
            Item::Text(plain) => match rest.strip_prefix(plain.as_bytes()) {
                Some(after) => rest = after,
                None => return Err(format!("its character {} is not what the pattern writes there", at(here))),
            },
            Item::Part(field) => {
                if take_field(&mut rest, *field, &mut found).is_none() {
                    return Err(format!("its character {} does not begin `{}`", at(here), field.letters()));
                }
            }
        }
    }
    if !rest.is_empty() {
        return Err(format!("it goes on after the pattern, at character {}", at(rest)));
    }
    Ok(found)
}

impl Found {
    fn date(&self) -> Result<Date, String> {
        let found = match self.of_year {
            Some(n) => {
                let first = date(self.year as i32, 1, 1)?;
                let found = i16::try_from(n)
                    .ok()
                    .and_then(|n| first.with().day_of_year(n).build().ok())
                    .ok_or("the year has no such day")?;
                let month = self.month.is_some_and(|m| m != found.month() as u32);
                let day = self.day.is_some_and(|d| d != found.day() as u32);
                if month || day {
                    return Err("its day of the year is not the day it writes".into());
                }
                found
            }
            None => date(self.year as i32, self.month.unwrap_or(0), self.day.unwrap_or(0))?,
        };
        if self.weekday.is_some_and(|w| w != weekday(found)) {
            return Err(format!("that day is a {}", WEEKDAYS[weekday(found)]));
        }
        Ok(found)
    }

    fn clock(&self) -> Result<(i8, i8, i8), String> {
        let refused = || "the clock has no such time".to_string();
        let hour = match self.hour12 {
            Some(h) if (1..=12).contains(&h) => h % 12 + if self.afternoon == Some(true) { 12 } else { 0 },
            Some(_) => return Err(refused()),
            None => {
                if self.afternoon.is_some_and(|pm| pm != (self.hour >= 12)) {
                    return Err("its AM or PM is not that of its hour".into());
                }
                self.hour
            }
        };
        if hour > 23 || self.minute > 59 || self.second > 59 {
            return Err(refused());
        }
        Ok((hour as i8, self.minute as i8, self.second as i8))
    }
}

fn weekday(d: Date) -> usize {
    match d.weekday() {
        Weekday::Monday => 0,
        Weekday::Tuesday => 1,
        Weekday::Wednesday => 2,
        Weekday::Thursday => 3,
        Weekday::Friday => 4,
        Weekday::Saturday => 5,
        Weekday::Sunday => 6,
    }
}

/// The instant at which the clocks of `zone` showed what `text` writes, or the
/// one its own offset says (`shown_at` says which, where the clocks skip a
/// time or show it twice).
pub fn read_instant(text: &str, pattern: &Pattern, zone: Option<&TimeZone>) -> Result<i64, String> {
    let found = read(text, pattern)?;
    let (hour, minute, second) = found.clock()?;
    let nanos = found.millis as i32 * 1_000_000;
    let local = found.date()?.at(hour, minute, second, nanos);
    let zone = match (found.offset, zone) {
        (Some(minutes), _) => fixed(minutes).ok_or("its offset is none")?,
        (None, Some(zone)) => zone.clone(),
        (None, None) => return Err("the pattern holds no offset: say the zone".into()),
    };
    shown_at(local, &zone)
}

pub fn read_day(text: &str, pattern: &Pattern) -> Result<Date, String> {
    read(text, pattern)?.date()
}

// ──────────────────────────────── writing ────────────────────────────────

/// What a pattern writes of `d`, and of a clock and its offset in seconds when
/// there is one.
fn write(pattern: &Pattern, d: Date, clock: Option<(DateTime, i32)>) -> Result<String, String> {
    use std::fmt::Write;
    let mut out = String::new();
    // `n` for a single letter, two digits for a doubled one
    let number = |out: &mut String, width: u8, n: i32| {
        let _ = write!(out, "{n:0width$}", width = usize::from(width));
    };
    for item in &pattern.items {
        let field = match item {
            Item::Text(plain) => {
                out.push_str(plain);
                continue;
            }
            Item::Part(field) => *field,
        };
        match field {
            Field::Year(true) => number(&mut out, 4, d.year().into()),
            Field::Year(false) => {
                if !(1969..=2068).contains(&d.year()) {
                    return Err("`yy` writes the years 1969 to 2068, which it reads back: write `yyyy`".into());
                }
                number(&mut out, 2, i32::from(d.year() % 100));
            }
            Field::Month(3) => out.push_str(MONTHS[d.month() as usize - 1]),
            Field::Month(n) => number(&mut out, n, d.month().into()),
            Field::Day(n) => number(&mut out, n, d.day().into()),
            Field::DayOfYear => number(&mut out, 3, d.day_of_year().into()),
            Field::Weekday => out.push_str(WEEKDAYS[weekday(d)]),
            _ => {
                let Some((t, offset)) = clock else {
                    return Err(format!("`{}` is of the clock, and a day holds no hour", field.letters()));
                };
                match field {
                    Field::Hour(n) => number(&mut out, n, t.hour().into()),
                    Field::Hour12(n) => number(&mut out, n, i32::from((t.hour() + 11) % 12 + 1)),
                    Field::Minute(n) => number(&mut out, n, t.minute().into()),
                    Field::Second(n) => number(&mut out, n, t.second().into()),
                    Field::Fraction(n) => {
                        let millis = format!("{:03}000000", t.subsec_nanosecond() / 1_000_000);
                        out.push_str(&millis[..usize::from(n)]);
                    }
                    Field::Half => out.push_str(if t.hour() < 12 { "AM" } else { "PM" }),
                    Field::Offset(colon) => {
                        // a zone's local mean time, before it had a standard
                        // one, is off by seconds, which no offset writes
                        if offset % 60 != 0 {
                            return Err(format!(
                                "the zone was off UTC by a part of a minute then, which `{}` cannot write",
                                field.letters()
                            ));
                        }
                        if offset == 0 {
                            out.push('Z');
                        } else {
                            let (sign, off) = (if offset < 0 { '-' } else { '+' }, offset.abs() / 60);
                            let between = if colon { ":" } else { "" };
                            let _ = write!(out, "{sign}{:02}{between}{:02}", off / 60, off % 60);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(out)
}

/// What the clocks of `zone` show at an instant, written by `pattern`.
pub fn write_at(millis: i64, pattern: &Pattern, zone: &TimeZone) -> Result<String, String> {
    let (local, offset) = shown(millis, zone)?;
    if !(1..=9999).contains(&local.year()) {
        return Err(OUTSIDE.into());
    }
    write(pattern, local.date(), Some((local, offset)))
}

pub fn write_date(d: Date, pattern: &Pattern) -> Result<String, String> {
    write(pattern, d, None)
}

// ─────────────────────────────── durations ───────────────────────────────

/// The digits at the head of a duration and what follows them.
pub fn number_and_unit(text: &str) -> (&str, &str) {
    let text = text.trim();
    let digits = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    text.split_at(digits)
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Unit {
    Seconds,
    Minutes,
    Hours,
    Days,
    Weeks,
    Months,
    Years,
}

/// `30 days`: how many, and of what.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Move {
    n: i64,
    unit: Unit,
}

const NOT_A_DURATION: &str =
    "it is no duration: a whole number and one unit, as \"3 days\" or \"12h\" (s, m, h, d, w, or a word up to years)";

pub fn duration(text: &str) -> Result<Move, String> {
    let (number, unit) = number_and_unit(text);
    let unit = match unit.strip_prefix(' ').unwrap_or(unit) {
        "s" | "second" | "seconds" => Unit::Seconds,
        "m" | "minute" | "minutes" => Unit::Minutes,
        "h" | "hour" | "hours" => Unit::Hours,
        "d" | "day" | "days" => Unit::Days,
        "w" | "week" | "weeks" => Unit::Weeks,
        "month" | "months" => Unit::Months,
        "year" | "years" => Unit::Years,
        _ => return Err(NOT_A_DURATION.into()),
    };
    if number.is_empty() {
        return Err(NOT_A_DURATION.into());
    }
    // digits alone: what does not fit is past any date
    let n = number.parse::<i64>().unwrap_or(i64::MAX);
    Ok(Move { n, unit })
}

impl Unit {
    /// The milliseconds of one, a day being of 24 hours; none for a month or a
    /// year.
    fn millis(self) -> Option<i64> {
        Some(match self {
            Unit::Seconds => 1_000,
            Unit::Minutes => 60_000,
            Unit::Hours => 3_600_000,
            Unit::Days => 86_400_000,
            Unit::Weeks => 604_800_000,
            Unit::Months | Unit::Years => return None,
        })
    }
}

/// An instant moved by `by`, toward the past when `back`.
pub fn move_instant(at: i64, by: Move, back: bool) -> Result<i64, String> {
    let Some(one) = by.unit.millis() else {
        let what = if by.unit == Unit::Months { "a month" } else { "a year" };
        return Err(format!(
            "{what} has no length in hours: take the day first, `format(t, \"yyyy-MM-dd\", zone)`"
        ));
    };
    let span = by.n.checked_mul(one).ok_or(OUTSIDE)?;
    let moved = if back { at.checked_sub(span) } else { at.checked_add(span) };
    within(moved.ok_or(OUTSIDE)?)
}

/// A day moved by `by`: to a month that has not its number, the last day.
pub fn move_day(d: Date, by: Move, back: bool) -> Result<Date, String> {
    let n = if back { -by.n } else { by.n };
    let span = match by.unit {
        Unit::Days => Span::new().try_days(n),
        Unit::Weeks => Span::new().try_weeks(n),
        Unit::Months => Span::new().try_months(n),
        Unit::Years => Span::new().try_years(n),
        _ => return Err("a day holds no hour: move it by days, weeks, months or years".into()),
    };
    let moved = span.ok().and_then(|span| d.checked_add(span).ok()).ok_or(OUTSIDE)?;
    if moved.year() < 1 {
        return Err(OUTSIDE.into());
    }
    Ok(moved)
}

/// The unit `between` counts in, as its milliseconds.
pub fn counted_in(unit: &str) -> Result<i64, String> {
    Ok(match unit {
        "milliseconds" | "ms" => 1,
        "seconds" | "s" => 1_000,
        "minutes" | "m" => 60_000,
        "hours" | "h" => 3_600_000,
        "days" | "d" => 86_400_000,
        "weeks" | "w" => 604_800_000,
        _ => {
            return Err("it is no unit: milliseconds, seconds, minutes, hours, days or weeks (ms, s, m, h, d, w)".into())
        }
    })
}

/// From `a` to `b`, in units of `one` milliseconds.
pub fn between_instants(a: i64, b: i64, one: i64) -> f64 {
    (b - a) as f64 / one as f64
}

/// From one day to another, in days or weeks.
pub fn between_days(a: Date, b: Date, one: i64) -> Result<f64, String> {
    if one < 86_400_000 {
        return Err("two days are counted in days or weeks".into());
    }
    let days = a.duration_until(b).as_secs() / 86_400;
    Ok(between_instants(0, days * 86_400_000, one))
}

#[cfg(test)]
#[path = "times_tests.rs"]
mod tests;
