//! The calendar of a unit that takes turns: the five fields of `CRON` in the
//! zone of `TIMEZONE`, and the instants that they name. Every function takes
//! its instants: none reads the clock.

use std::collections::{BTreeSet, VecDeque};

use jiff::civil::{Date, DateTime};
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{Timestamp, ToSpan};

use crate::vjs::times;

/// No instant: a calendar has no turn after the year 9999.
pub(super) const NEVER: i64 = i64::MAX;

const MONTHS: [&str; 12] = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"];
const WEEKDAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];
const DAY_MS: i64 = 86_400_000;
/// The days of the calendar of 400 years, after which weekdays and month
/// lengths come back the same.
const CYCLE_DAYS: u32 = 146_097;
/// A change of the clocks moves a time by a day at most (Samoa skipped one), so
/// the days this far on either side are looked at together.
const NEAR_DAYS: i64 = 2;

#[derive(Clone, Debug)]
pub(super) struct Calendar {
    /// The five fields, one space between them.
    cron: String,
    zone_name: String,
    zone: TimeZone,
    minutes: u64,
    hours: u64,
    /// The hour field begins by `*`: a time shown twice gives two turns.
    every_hour: bool,
    /// Bits 1 to 31.
    days: u64,
    last_day: bool,
    months: u64,
    /// Bit 0 is Sunday.
    weekdays: u64,
    /// For each weekday, the ranks in the month (bits 1 to 5).
    ranks: [u8; 7],
    any_day: bool,
    any_weekday: bool,
}

/// One of the five fields.
#[derive(Clone, Copy)]
struct Field {
    name: &'static str,
    low: u32,
    high: u32,
    /// The names of its values, the first of them `low`.
    names: &'static [&'static str],
}

const MINUTE: Field = Field { name: "minute", low: 0, high: 59, names: &[] };
const HOUR: Field = Field { name: "hour", low: 0, high: 23, names: &[] };
const DAY: Field = Field { name: "day of the month", low: 1, high: 31, names: &[] };
const MONTH: Field = Field { name: "month", low: 1, high: 12, names: &MONTHS };
const WEEKDAY: Field = Field { name: "day of the week", low: 0, high: 7, names: &WEEKDAYS };

impl Field {
    /// A number of the field, or one of its names.
    fn value(&self, text: &str) -> Result<u32, String> {
        let (low, high, name) = (self.low, self.high, self.name);
        if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
            return match text.parse::<u32>() {
                Ok(n) if (low..=high).contains(&n) => Ok(n),
                _ => Err(format!("{text} is no {name}: write a number from {low} to {high}")),
            };
        }
        match self.names.iter().position(|n| n.eq_ignore_ascii_case(text)) {
            Some(i) => Ok(low + i as u32),
            None if text.is_empty() => Err(format!("an item of the {name} is empty: write a value, or take the comma or the sign out")),
            None if self.names.is_empty() => {
                Err(format!("`{text}` is no {name}: write a number from {low} to {high}, or `*`"))
            }
            None => Err(format!(
                "`{text}` is no {name}: write a number from {low} to {high}, or one of {} to {}",
                self.names[0],
                self.names[self.names.len() - 1]
            )),
        }
    }

    /// An item that is neither `L` nor `#`: the values it names, as bits.
    fn item(&self, item: &str) -> Result<u64, String> {
        let name = self.name;
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => (range, Some(step)),
            None => (item, None),
        };
        // 0 and 7 are both Sunday: `*` counts it once
        let (top, last) = if name == WEEKDAY.name { (7, 6) } else { (self.high, self.high) };
        let (first, end) = if range == "*" {
            (self.low, last)
        } else if let Some((first, end)) = range.split_once('-') {
            let from = self.value(first)?;
            let mut to = self.value(end)?;
            // `SAT-SUN`: Sunday ends a week as well as it begins one
            if top == 7 && to == 0 && from > 0 && end.eq_ignore_ascii_case("SUN") {
                to = 7;
            }
            if to < from {
                return Err(format!("the range {range} of the {name} goes backwards: write its two parts, as `{first}-{},{}-{end}`", self.end_name(last), self.end_name(self.low)));
            }
            (from, to)
        } else {
            let value = self.value(range)?;
            if step.is_some() {
                return Err(format!("`{item}` steps from one number: write the range, `{range}-{last}/{}`", step.unwrap_or_default()));
            }
            (value, value)
        };
        let step = match step {
            None => 1,
            Some(text) => {
                let most = last - self.low;
                match text.parse::<u32>() {
                    Ok(n) if n >= 1 && n <= most && text.bytes().all(|b| b.is_ascii_digit()) => n,
                    _ => {
                        return Err(format!(
                            "the step of `{item}` is none of the {name}: write a number from 1 to {most}"
                        ))
                    }
                }
            }
        };
        let mut bits = 0u64;
        for value in (first..=end).step_by(step as usize) {
            bits |= 1 << if top == 7 { value % 7 } else { value };
        }
        Ok(bits)
    }

    /// How a value is written in this field.
    fn end_name(&self, value: u32) -> String {
        match self.names.get((value - self.low) as usize) {
            Some(name) => (*name).to_string(),
            None => value.to_string(),
        }
    }

    fn bits(&self, text: &str) -> Result<u64, String> {
        text.split(',').try_fold(0, |bits, item| Ok(bits | self.item(item)?))
    }
}

/// What `@daily` and the like mean in five fields.
fn nickname(text: &str) -> Option<&'static str> {
    Some(match text.to_ascii_lowercase().as_str() {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * SUN",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        _ => return None,
    })
}

impl Calendar {
    /// The calendar of `CRON` and `TIMEZONE`, or the sentence that refuses
    /// one of them.
    pub(super) fn read(cron: &str, zone: &str) -> Result<Calendar, String> {
        let time_zone = times::zone(zone).map_err(|why| {
            format!("TIMEZONE \"{zone}\": {why}")
        })?;
        let mut calendar = Calendar::fields(cron).map_err(|why| format!("CRON \"{cron}\": {why}"))?;
        calendar.zone = time_zone;
        calendar.zone_name = zone.to_string();
        Ok(calendar)
    }

    fn fields(text: &str) -> Result<Calendar, String> {
        let fields: Vec<&str> = text.split_whitespace().collect();
        if let [one] = fields[..] {
            if one.starts_with('@') {
                return Err(match nickname(one) {
                    Some(means) => format!("{one} is not read: write the five fields that it means, `{means}`"),
                    None => format!("{one} is not read: write the five fields, minute, hour, day, month, day of the week"),
                });
            }
        }
        let &[minute, hour, day, month, weekday] = &fields[..] else {
            return Err(match fields.len() {
                6 | 7 => "five fields, the minute first: the seconds are not read".to_string(),
                n => format!("{n} fields where there are five: write minute, hour, day, month, day of the week, as `0 6 * * MON-FRI`"),
            });
        };
        let mut calendar = Calendar {
            cron: fields.join(" "),
            zone_name: String::new(),
            zone: TimeZone::UTC,
            minutes: MINUTE.bits(minute)?,
            hours: HOUR.bits(hour)?,
            every_hour: hour.starts_with('*'),
            days: 0,
            last_day: false,
            months: MONTH.bits(month)?,
            weekdays: 0,
            ranks: [0; 7],
            any_day: day == "*",
            any_weekday: weekday == "*",
        };
        for item in day.split(',') {
            if item.eq_ignore_ascii_case("L") {
                calendar.last_day = true;
            } else {
                calendar.days |= DAY.item(item)?;
            }
        }
        for item in weekday.split(',') {
            let Some((name, rank)) = item.split_once('#') else {
                calendar.weekdays |= WEEKDAY.item(item)?;
                continue;
            };
            let Some(value) = WEEKDAYS.iter().position(|n| n.eq_ignore_ascii_case(name)) else {
                return Err(format!("`{item}`: write the day by its name before `#`, as `MON#1`"));
            };
            match rank.parse::<u8>() {
                Ok(n @ 1..=5) => calendar.ranks[value] |= 1 << n,
                _ => return Err(format!("`{item}`: a month has a first to a fifth of a weekday: write `{name}#1` to `{name}#5`")),
            }
        }
        if !calendar.any_day && !calendar.any_weekday {
            return Err("the day of the month and the day of the week are both other than `*`: write `*` in one \
                        (`MON#1` for the first Monday; for the days of either, two units)"
                .to_string());
        }
        if !calendar.has_a_day() {
            return Err("it names no day of any year: change the day or the month".to_string());
        }
        Ok(calendar)
    }

    fn has_a_day(&self) -> bool {
        let mut date = jiff::civil::date(2000, 1, 1);
        for _ in 0..CYCLE_DAYS {
            if self.names(date) {
                return true;
            }
            let Ok(next) = date.tomorrow() else { break };
            date = next;
        }
        false
    }

    /// Whether the day fields name this day.
    fn names(&self, date: Date) -> bool {
        if self.months & (1 << date.month()) == 0 {
            return false;
        }
        let day = date.day();
        if !self.any_day {
            return self.days & (1 << day) != 0 || (self.last_day && day == date.days_in_month());
        }
        if self.any_weekday {
            return true;
        }
        let weekday = date.weekday().to_sunday_zero_offset() as usize;
        self.weekdays & (1 << weekday) != 0 || self.ranks[weekday] & (1 << ((day - 1) / 7 + 1)) != 0
    }

    /// The instants of one day of the local calendar, in no order.
    fn of_day(&self, date: Date, out: &mut impl Extend<i64>) {
        if !self.names(date) {
            return;
        }
        for hour in (0..24i8).filter(|h| self.hours & (1 << h) != 0) {
            for minute in (0..60i8).filter(|m| self.minutes & (1 << m) != 0) {
                let local = date.at(hour, minute, 0, 0);
                out.extend(self.instants(local).into_iter().flatten());
            }
        }
    }

    /// When the clocks of the zone show `local`: once, as if they had not moved
    /// yet when they skip it; the first time when they show it twice, and the
    /// second too when every hour is asked for.
    fn instants(&self, local: DateTime) -> [Option<i64>; 2] {
        let shown = self.zone.to_ambiguous_timestamp(local);
        let twice = self.every_hour && matches!(shown.offset(), AmbiguousOffset::Fold { .. });
        let first = shown.compatible().ok().map(Timestamp::as_millisecond);
        let second = if twice {
            self.zone.to_ambiguous_timestamp(local).later().ok().map(Timestamp::as_millisecond)
        } else {
            None
        };
        [first, second]
    }

    /// The day that the clocks of the zone show at an instant.
    fn local_date(&self, ms: i64) -> Date {
        let (low, high) = (Timestamp::MIN.as_millisecond(), Timestamp::MAX.as_millisecond());
        let at = Timestamp::from_millisecond(ms.clamp(low, high)).unwrap_or_default();
        self.zone.to_datetime(at).date()
    }

    /// The first instant after `ms`, or [`NEVER`].
    pub(super) fn next_after(&self, ms: i64) -> i64 {
        let Some(mut date) = self.local_date(ms).checked_sub(NEAR_DAYS.days()).ok().or(Some(Date::MIN)) else {
            return NEVER;
        };
        let (mut best, mut beyond) = (NEVER, None);
        let mut found = Vec::new();
        loop {
            self.of_day(date, &mut found);
            for at in found.drain(..).filter(|&at| at > ms) {
                best = best.min(at);
            }
            if best != NEVER && beyond.is_none() {
                beyond = Some(NEAR_DAYS);
            } else if let Some(left) = &mut beyond {
                *left -= 1;
            }
            if beyond == Some(0) {
                return best;
            }
            let Ok(next) = date.tomorrow() else { return best };
            date = next;
        }
    }

    /// The latest instant after `after` and up to `ms`.
    pub(super) fn last_until(&self, ms: i64, after: i64) -> Option<i64> {
        let mut date = self.local_date(ms).checked_add(NEAR_DAYS.days()).unwrap_or(Date::MAX);
        let floor = self.local_date(after).checked_sub(NEAR_DAYS.days()).unwrap_or(Date::MIN);
        let (mut best, mut beyond) = (None, None);
        let mut found = Vec::new();
        while date >= floor {
            self.of_day(date, &mut found);
            for at in found.drain(..).filter(|&at| at > after && at <= ms) {
                best = best.max(Some(at));
            }
            if best.is_some() && beyond.is_none() {
                beyond = Some(NEAR_DAYS);
            } else if let Some(left) = &mut beyond {
                *left -= 1;
            }
            if beyond == Some(0) {
                break;
            }
            let Ok(before) = date.yesterday() else { break };
            date = before;
        }
        best
    }

    /// Every instant after `after` and up to `until`, the oldest first, each
    /// once.
    pub(super) fn between(&self, after: i64, until: i64, mut each: impl FnMut(i64)) {
        self.walk(after, until, |at| {
            each(at);
            true
        });
    }

    /// How many instants are after `after` and up to `until`, counted no further
    /// than one past `most`.
    pub(super) fn count(&self, after: i64, until: i64, most: usize) -> usize {
        let mut count = 0;
        self.walk(after, until, |_| {
            count += 1;
            count <= most
        });
        count
    }

    /// The latest instants after `after` and up to `until`, `most` of them at
    /// most, the oldest first. Looked for from `until` backwards, over a span
    /// that grows until it holds enough.
    pub(super) fn latest(&self, after: i64, until: i64, most: usize) -> VecDeque<i64> {
        let mut span = DAY_MS;
        loop {
            let from = after.max(until.saturating_sub(span));
            let mut latest = VecDeque::new();
            self.between(from, until, |at| {
                latest.push_back(at);
                if latest.len() > most {
                    latest.pop_front();
                }
            });
            if latest.len() == most || from == after {
                return latest;
            }
            span = span.saturating_mul(4);
        }
    }

    /// [`Calendar::between`], until `each` says to stop.
    fn walk(&self, after: i64, until: i64, mut each: impl FnMut(i64) -> bool) {
        let mut date = self.local_date(after).checked_sub(NEAR_DAYS.days()).unwrap_or(Date::MIN);
        let end = self.local_date(until).checked_add(NEAR_DAYS.days()).unwrap_or(Date::MAX);
        let mut pending = BTreeSet::new();
        while date <= end {
            self.of_day(date, &mut pending);
            // no later day has an instant this early
            let midnight = self.zone.to_ambiguous_timestamp(date.at(0, 0, 0, 0)).compatible();
            let settled = midnight.map_or(i64::MIN, |t| t.as_millisecond() - NEAR_DAYS * DAY_MS);
            while let Some(&at) = pending.first() {
                if at >= settled {
                    break;
                }
                pending.pop_first();
                if at > after && at <= until && !each(at) {
                    return;
                }
            }
            let Ok(next) = date.tomorrow() else { break };
            date = next;
        }
        for at in pending.into_iter().filter(|&at| at > after && at <= until) {
            if !each(at) {
                return;
            }
        }
    }

    /// The calendar as a record keeps it.
    pub(super) fn text(&self) -> String {
        format!("{} {}", self.cron, self.zone_name)
    }

    /// The calendar as a log line says it.
    pub(super) fn words(&self) -> String {
        format!("\"{}\" ({})", self.cron, self.zone_name)
    }

    /// An instant as the clocks of the zone show it: `2027-01-04 06:00 +01:00`.
    pub(super) fn shown(&self, ms: i64) -> String {
        let Ok(at) = Timestamp::from_millisecond(ms) else { return "never".to_string() };
        let offset = self.zone.to_offset(at).seconds();
        let local = self.zone.to_datetime(at);
        let (sign, minutes) = (if offset < 0 { '-' } else { '+' }, offset.unsigned_abs() / 60);
        format!(
            "{} {:02}:{:02} {sign}{:02}:{:02}",
            local.date(),
            local.hour(),
            local.minute(),
            minutes / 60,
            minutes % 60
        )
    }

    /// An instant in RFC 3339, with the offset of the zone then.
    pub(super) fn rfc3339(&self, ms: i64) -> String {
        let shown = self.shown(ms);
        match shown.split(' ').collect::<Vec<_>>()[..] {
            [date, time, offset] => format!("{date}T{time}:00{offset}"),
            _ => shown,
        }
    }

    /// The day of an instant in the zone: `2027-01-04`.
    pub(super) fn date(&self, ms: i64) -> String {
        self.local_date(ms).to_string()
    }
}

#[cfg(test)]
#[path = "calendar_tests.rs"]
mod tests;
