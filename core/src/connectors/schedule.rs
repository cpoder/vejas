//! The schedule of a unit that takes turns, a poll or a timer: kept on the
//! bus, so that a restart, or another instance, goes on where it was. Its beat
//! is an interval or a calendar.

use std::collections::{BTreeSet, VecDeque};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use vejas_connector::clock::iso8601_utc;
use vejas_connector::drawn_id;
use vejas_connector::envelope::Envelope;
use vejas_connector::offsets::open_offset_store;
use vejas_connector::publish_answered;
use vejas_connector::settings::{setting, Kind as Takes, Setting, YEAR_SECS};

use crate::bus;
use crate::connectors::calendar::{Calendar, NEVER};
use crate::connectors::drivers::key_token;
use crate::connectors::Ctx;
use crate::health;
use crate::metrics::Kind;

/// How long a start waits for the bucket of the schedules to answer: a bus
/// that starts beside the runtime has it a few seconds late.
const START_WAIT: Duration = Duration::from_secs(30);
/// How often a wait looks at whether the unit is to stop.
const LOOK_MS: u64 = 250;
/// The longest pause between two tries of a message the bus does not take.
const MOST_PAUSE: Duration = Duration::from_secs(30);

/// When the first turn of a unit is due when the bus says nothing of one.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum First {
    AtOnce,
    AfterAnInterval,
}

/// When the next turn is due, in milliseconds since 1970: one interval after
/// the `last` one was. When that is past, the latest time of the same beat
/// that is not ahead, so one turn is due now however many were missed. Never
/// more than one interval ahead of `now`, whatever `last` says.
fn when(last: Option<u64>, now: u64, interval: u64, first: First) -> u64 {
    let ahead = now.saturating_add(interval);
    match last {
        None if first == First::AtOnce => now,
        None => ahead,
        Some(last) => match last.saturating_add(interval) {
            next if next > now => next.min(ahead),
            _ => last + (now - last) / interval * interval,
        },
    }
}

/// When the turn after the one of `due` is, once that one is done: the first
/// time of the same beat that is ahead of `now`, one interval away at most.
fn after(due: u64, now: u64, interval: u64) -> u64 {
    if due > now {
        return now.saturating_add(interval);
    }
    due.saturating_add(((now - due) / interval + 1).saturating_mul(interval))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// `INTERVAL_SECS` of a unit that takes turns, in seconds: no default in the
/// table, so that `CRON` can tell that it is not written.
pub(super) const fn interval(about: &'static str) -> Setting {
    setting("INTERVAL_SECS", Takes::Whole { least: 1, most: YEAR_SECS, default: None }, about)
}

/// The settings of a calendar, in the table of every unit that takes turns.
pub(super) const CRON: Setting = setting(
    "CRON",
    Takes::Text { default: None },
    "the turns at the times of a calendar, five fields: minute, hour, day, month, day of the week; not with INTERVAL_SECS",
);
pub(super) const TIMEZONE: Setting =
    setting("TIMEZONE", Takes::Text { default: None }, "the zone of CRON, as \"Europe/Paris\": needed with it");
/// The timer's alone.
pub(super) const MISSED: Setting = setting(
    "MISSED",
    Takes::Text { default: None },
    "what is done with turns of CRON that were missed: \"last\" (when unset), \"all\" or \"none\"",
);

/// What is done with the turns of a calendar that are past.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Missed {
    /// A poll: one turn now, however many were missed.
    Once,
    /// A timer's `"last"`: one tick, and a line when more than one was missed.
    Last,
    All,
    None,
}

/// When the turns of a unit come.
#[derive(Clone, Debug)]
pub(super) enum Beat {
    /// Every so many seconds, counted from the first start.
    Every(u64),
    At(Box<Calendar>, Missed),
}

impl From<u64> for Beat {
    fn from(secs: u64) -> Beat {
        Beat::Every(secs)
    }
}

impl Beat {
    /// As the line of a start says it.
    pub(super) fn words(&self) -> String {
        match self {
            Beat::Every(secs) => format!("every {secs}s"),
            Beat::At(calendar, _) => calendar.words(),
        }
    }
}

fn missed(text: &str) -> Result<Missed, String> {
    match text {
        "last" => Ok(Missed::Last),
        "all" => Ok(Missed::All),
        "none" => Ok(Missed::None),
        _ => Err(format!("MISSED \"{text}\" is none of the three: write \"last\", \"all\" or \"none\"")),
    }
}

/// What stands against the settings of a beat, by the names that are written.
fn together(written: impl Fn(&str) -> bool) -> Result<(), String> {
    if !written("CRON") {
        return match ["TIMEZONE", "MISSED"].into_iter().find(|name| written(name)) {
            Some(name) => Err(format!("{name} is read with CRON alone: write CRON, or take {name} out")),
            None => Ok(()),
        };
    }
    if written("INTERVAL_SECS") {
        return Err("CRON and INTERVAL_SECS are both written: write one of the two".to_string());
    }
    if !written("TIMEZONE") {
        return Err("CRON is written without TIMEZONE, and there is no default zone: write one, as \
                    `TIMEZONE = \"Europe/Paris\"`"
            .to_string());
    }
    Ok(())
}

/// The beat of a unit, from its settings: `CRON`, or `INTERVAL_SECS` and what
/// it is when unset. `missed_as` is what a calendar does without `MISSED`.
pub(super) fn beat(ctx: &Ctx, unset_secs: u64, missed_as: Missed) -> Result<Beat, String> {
    let config = &ctx.config;
    together(|name| config.0.contains_key(name))?;
    let Some(cron) = config.str("CRON") else {
        return Ok(Beat::Every(config.whole("INTERVAL_SECS").unwrap_or(unset_secs)));
    };
    let calendar = Calendar::read(&cron, &config.need("TIMEZONE")?)?;
    let missed = config.str("MISSED").map(|text| missed(&text)).transpose()?;
    Ok(Beat::At(Box::new(calendar), missed.unwrap_or(missed_as)))
}

/// [`beat`]'s refusals, on a file that is written: `set`, the names that it
/// sets, and `literal`, the values that it writes out. With `only` one name,
/// its value alone is looked at.
pub(super) fn written<'a>(
    set: &BTreeSet<String>,
    literal: impl Fn(&str) -> Option<&'a Value>,
    only: Option<&str>,
) -> Result<(), String> {
    if only.is_none() {
        together(|name| set.contains(name) && literal(name) != Some(&Value::Null))?;
    }
    let text = |name: &str| literal(name).and_then(Value::as_str).filter(|_| only.is_none_or(|one| one == name));
    let zone = literal("TIMEZONE").and_then(Value::as_str);
    if let Some(cron) = text("CRON") {
        // a zone that is computed, or refused below, does not hide the fields
        let zone = zone.filter(|zone| crate::vjs::times::zone(zone).is_ok()).unwrap_or("UTC");
        Calendar::read(cron, zone)?;
    }
    if let Some(zone) = text("TIMEZONE") {
        Calendar::read("0 0 * * *", zone)?;
    }
    text("MISSED").map_or(Ok(()), |text| missed(text).map(|_| ()))
}

/// The most ticks that are taken for what was missed.
const MOST_MISSED: usize = 1_000;
/// The most turns that a line counts: a record of years ago is not walked turn
/// by turn.
const MOST_COUNTED: usize = 10_000;
/// With `"none"`, a turn is on time when it is this much past at most.
const ON_TIME_MS: i64 = 60_000;
const DAY_MS: i64 = 86_400_000;
/// When a poll's turn of a calendar that is not over is taken again: after a
/// minute, then twice as long each time, half an hour at most.
const FIRST_AGAIN_MS: i64 = 60_000;
const MOST_AGAIN_MS: i64 = 1_800_000;

/// A turn that is to be taken again.
struct Again {
    due: i64,
    when: i64,
    pause: i64,
}

/// The turns of a calendar: what is due, from the instants alone.
struct At {
    calendar: Calendar,
    missed: Missed,
    /// When the last turn was due.
    last: i64,
    /// The first instant of the calendar after `last`.
    next: i64,
    /// What `"all"` has left to take.
    queue: VecDeque<i64>,
    again: Option<Again>,
    /// A last turn that was more than a day ahead of the clock, until a turn is
    /// over: it holds again if the clock was the one that was wrong.
    aside: Option<i64>,
}

/// What a look at the clock finds.
#[derive(Default, PartialEq, Debug)]
struct Step {
    /// A turn to take now: when it was due.
    due: Option<i64>,
    /// To be kept as the last turn's time.
    keep: Option<i64>,
    say: Option<String>,
}

impl At {
    fn new(calendar: Calendar, missed: Missed, last: i64) -> At {
        let next = calendar.next_after(last);
        At { calendar, missed, last, next, queue: VecDeque::new(), again: None, aside: None }
    }

    fn from(&mut self, last: i64) {
        self.last = last;
        self.next = self.calendar.next_after(last);
    }

    /// The turns from the next one up to `end`, as a line says them.
    fn turns(&self, end: i64) -> String {
        let count = self.calendar.count(self.last, end, MOST_COUNTED);
        let counted = if count > MOST_COUNTED {
            format!("more than {} turns", grouped(MOST_COUNTED))
        } else {
            format!("{} {}", grouped(count), if count == 1 { "turn" } else { "turns" })
        };
        format!("{counted}, from {} to {}", self.calendar.shown(self.next), self.calendar.shown(end))
    }

    /// What is done when the last turn and the clock are more than a day
    /// apart, and when they are no longer.
    fn clock(&mut self, now: i64) -> Option<Step> {
        let limit = now.saturating_add(DAY_MS);
        let (from, why) = match self.aside {
            Some(aside) if aside <= limit => {
                self.aside = None;
                // the clock was set when more than one turn is due and more than
                // a day has passed since the last: a turn that is only late
                // is not that, and what was left aside was the wrong one
                if self.calendar.next_after(self.next) > now || self.last > now.saturating_sub(DAY_MS) {
                    return Some(Step { due: None, keep: Some(self.last), say: None });
                }
                let why = format!(
                    "the turn of {}, which was left aside, is less than a day ahead of the clock, which says {}: it holds again",
                    self.calendar.shown(aside),
                    self.calendar.shown(now)
                );
                (aside, why)
            }
            _ if self.last > limit => {
                let why = format!(
                    "the last turn is kept as of {}, more than a day ahead of the clock, which says {}: it is left aside",
                    self.calendar.shown(self.last),
                    self.calendar.shown(now)
                );
                self.aside = self.aside.max(Some(self.last));
                (now, why)
            }
            _ => return None,
        };
        self.queue.clear();
        self.again = None;
        self.from(from);
        let say = Some(format!("{why}, and the next turn is {}", self.calendar.shown(self.next)));
        Some(Step { due: None, keep: Some(from), say })
    }

    fn step(&mut self, now: i64) -> Step {
        if let Some(step) = self.clock(now) {
            return step;
        }
        let mut step = Step::default();
        if let Some(&Again { due, when, .. }) = self.again.as_ref() {
            if now < self.calendar.next_after(due) {
                step.due = (now >= when).then_some(due);
                return step;
            }
            // the calendar's next time takes its place
            self.again = None;
            self.from(due);
        }
        if let Some(&due) = self.queue.front() {
            step.due = Some(due);
            return step;
        }
        if now < self.next {
            return step;
        }
        match self.missed {
            Missed::Once | Missed::Last => {
                let due = self.calendar.last_until(now, self.last).unwrap_or(self.next);
                if self.missed == Missed::Last && due > self.next {
                    step.say = Some(format!("missed {}: one tick is sent, that of the last", self.turns(due)));
                }
                step.due = Some(due);
            }
            Missed::All => {
                self.queue = self.calendar.latest(self.last, now, MOST_MISSED);
                if let Some(&first) = self.queue.front().filter(|&&first| first > self.next) {
                    let end = self.calendar.last_until(first - 1, self.last).unwrap_or(self.next);
                    step.say = Some(format!(
                        "left out {}: {} ticks at most are sent for what was missed, the latest",
                        self.turns(end),
                        grouped(MOST_MISSED)
                    ));
                }
                step.due = self.queue.front().copied().or(Some(self.next));
            }
            Missed::None => {
                // a turn that is a minute past at most is on time
                let old = now.saturating_sub(ON_TIME_MS + 1);
                if self.next > old {
                    step.due = Some(self.next);
                    return step;
                }
                let end = self.calendar.last_until(old, self.last).unwrap_or(self.next);
                step.say = Some(format!("passed over {} (MISSED \"none\")", self.turns(end)));
                step.keep = Some(end);
                self.from(end);
            }
        }
        step
    }

    fn done(&mut self, due: i64) {
        if self.queue.front() == Some(&due) {
            self.queue.pop_front();
        }
        self.again = None;
        self.from(due);
    }

    /// The turn of `due` is not over at `now`: it is taken again. The line that
    /// says when, unless the calendar's next time comes first.
    fn again(&mut self, due: i64, now: i64) -> Option<String> {
        let before = self.again.as_ref().filter(|again| again.due == due);
        let pause = before.map_or(FIRST_AGAIN_MS, |again| (again.pause * 2).min(MOST_AGAIN_MS));
        let when = now.saturating_add(pause);
        self.again = Some(Again { due, when, pause });
        (when < self.calendar.next_after(due)).then(|| {
            let shown = self.calendar.shown(when);
            let time = shown.get(11..16).unwrap_or(&shown);
            format!("the turn of {} is not over: it is taken again at {time}", self.calendar.shown(due))
        })
    }

    /// When something is next to be done.
    fn coming(&self) -> i64 {
        match (self.queue.front(), &self.again) {
            (Some(&due), _) => due,
            (None, Some(again)) => again.when.min(self.calendar.next_after(again.due)),
            (None, None) => self.next,
        }
    }

    /// When the next turn is, as the line of a start says it.
    fn ahead(&self, now: i64) -> String {
        if self.next <= now && self.missed != Missed::None {
            return "now, one was missed".to_string();
        }
        self.calendar.shown(self.calendar.next_after(now.max(self.last)))
    }
}

impl Drop for Schedule<'_> {
    fn drop(&mut self) {
        health::turns(&self.ctx.name, None);
    }
}

/// The next five turns of a calendar from `now`, as its zone's clocks show
/// them: what a check of a manifest answers.
pub(super) fn next_five(cron: &str, zone: &str, now: i64) -> Vec<String> {
    let Ok(calendar) = Calendar::read(cron, zone) else { return Vec::new() };
    let turns = std::iter::successors(Some(calendar.next_after(now)), |&ms| Some(calendar.next_after(ms)));
    turns.take(5).take_while(|&ms| ms != NEVER).map(|ms| calendar.shown(ms)).collect()
}

/// What is said of the record of another calendar than `calendar`, when it
/// keeps a turn.
fn replaced(record: &Value, calendar: &str) -> Option<String> {
    record["calendar"].as_str().filter(|&other| other != calendar)?;
    let turn = iso8601_utc(record["turn"].as_u64()? / 1000);
    Some(format!("the last turn, of {turn}, was taken with another calendar: the turns missed since are not looked at"))
}

pub(super) struct Schedule<'a> {
    ctx: &'a Ctx,
    js: &'a bus::JetStream,
    bucket: Option<bus::Kv>,
    /// The unit's key, among the offsets.
    key: String,
    /// What the unit's manifest says, as a digest: a record of another one is
    /// no record of this schedule.
    manifest: String,
    interval: u64,
    /// When the next turn is due.
    next: u64,
    /// The turns of a calendar: `interval` and `next` are then unused.
    at: Option<Box<At>>,
    /// When the last turn that was taken was due, which the record keeps too.
    last: Option<u64>,
    /// The bus not answering is said once.
    said: bool,
    /// The unit's failures as the turn started.
    errors: u64,
    /// The bus did not answer the start of a unit whose first turn is not at
    /// once: when the unit started, and when the record is asked for again.
    unasked: Option<(u64, Instant)>,
    /// What was said of a calendar that replaces another one.
    #[cfg(test)]
    heard: Vec<String>,
}

impl<'a> Schedule<'a> {
    pub(super) fn open(ctx: &'a Ctx, js: &'a bus::JetStream, beat: impl Into<Beat>, first: First) -> Schedule<'a> {
        let (interval_secs, at) = match beat.into() {
            Beat::Every(secs) => (secs, None),
            // it waits for the calendar, a poll too
            Beat::At(calendar, missed) => (1, Some(Box::new(At::new(*calendar, missed, 0)))),
        };
        let mut schedule = Schedule {
            ctx,
            js,
            bucket: None,
            key: format!("schedule.{}", key_token(&ctx.place)),
            manifest: ctx.host.manifest().to_string(),
            interval: interval_secs.max(1).saturating_mul(1000),
            next: 0,
            at,
            last: None,
            said: false,
            errors: 0,
            unasked: None,
            #[cfg(test)]
            heard: Vec::new(),
        };
        let started = now_ms();
        let until = Instant::now() + START_WAIT;
        let mut kept = schedule.kept();
        while kept.is_err() && Instant::now() < until && ctx.pause(Duration::from_secs(1)) {
            kept = schedule.kept();
        }
        let now = now_ms();
        let unkept = matches!(kept, Ok(None));
        let last = kept.unwrap_or_else(|why| {
            schedule.unanswered(&why);
            if schedule.at.is_some() || first == First::AfterAnInterval {
                schedule.unasked = Some((started, Instant::now()));
            }
            None
        });
        if let Some(at) = &mut schedule.at {
            at.from(last.map_or(started as i64, |last| i64::try_from(last).unwrap_or(i64::MAX)));
            // a clock that was wrong is said before the line of the start
            let step = at.clock(now as i64).unwrap_or_default();
            schedule.take(&step);
            // the first start is the calendar's last time, so that a unit that
            // is started again before its first turn loses none
            if unkept {
                schedule.keep(started);
            }
        } else {
            schedule.next = when(last, now, schedule.interval, first);
            // a unit that waits for its first turn counts it from its first
            // start, however often it is started again before it
            if unkept && first == First::AfterAnInterval {
                schedule.keep(now);
            }
        }
        ctx.host.works(&ctx.name);
        schedule.show();
        schedule
    }

    /// Tell `/topology` of the turns.
    fn show(&self) {
        let written = |ms: i64| match &self.at {
            Some(at) => at.calendar.rfc3339(ms),
            None => iso8601_utc(ms.max(0) as u64 / 1000),
        };
        let next = match &self.at {
            Some(at) => at.coming(),
            None => i64::try_from(self.next).unwrap_or(i64::MAX),
        };
        let last = self.last.map(|ms| written(i64::try_from(ms).unwrap_or(i64::MAX)));
        health::turns(&self.ctx.name, Some(health::Turns { next: written(next), last }));
    }

    /// `, next 2027-01-04 06:00 +01:00` for a calendar, nothing for an interval.
    pub(super) fn ahead(&self) -> String {
        self.at.as_ref().map_or(String::new(), |at| format!(", next {}", at.ahead(now_ms() as i64)))
    }

    fn take(&mut self, step: &Step) {
        if let Some(line) = &step.say {
            eprintln!("[{}] {line}", self.ctx.name);
        }
        if let Some(due) = step.keep {
            self.keep(due.max(0) as u64);
            self.show();
        }
    }

    /// Ask again for the record that a silent bus did not give at the start.
    fn ask_again(&mut self) {
        let Some((started, then)) = self.unasked else { return };
        if Instant::now() < then {
            return;
        }
        let Ok(record) = self.kept() else {
            self.unasked = Some((started, Instant::now() + Duration::from_secs(1)));
            return;
        };
        self.unasked = None;
        match (record, &mut self.at) {
            (Some(last), Some(at)) => at.from(i64::try_from(last).unwrap_or(i64::MAX)),
            // an interval that asks waits for its first turn
            (Some(last), None) => self.next = when(Some(last), now_ms(), self.interval, First::AfterAnInterval),
            _ => self.keep(started),
        }
        self.show();
    }

    /// Wait for the next turn: when it was due, or None when the unit is to
    /// stop.
    pub(super) fn wait(&mut self) -> Option<u64> {
        while self.ctx.alive() {
            self.ask_again();
            let now = now_ms();
            if let Some(at) = &mut self.at {
                let step = at.step(now as i64);
                let pause = (at.coming().saturating_sub(now as i64).max(1) as u64).min(LOOK_MS);
                self.take(&step);
                if let Some(due) = step.due {
                    self.errors = health::errors(&self.ctx.name);
                    return Some(due.max(0) as u64);
                }
                // what was passed over leaves a turn that may be due already
                if step.keep.is_none() {
                    thread::sleep(Duration::from_millis(pause));
                }
                continue;
            }
            // a clock that was set back does not put the turn off
            self.next = self.next.min(now.saturating_add(self.interval));
            if now >= self.next {
                self.errors = health::errors(&self.ctx.name);
                return Some(self.next + (now - self.next) / self.interval * self.interval);
            }
            thread::sleep(Duration::from_millis((self.next - now).min(LOOK_MS)));
        }
        None
    }

    /// A poll's turn of `due` is over, `left` saying what it left for later.
    /// With a calendar, one that left something, or in which something failed,
    /// is taken again, and the record stays where it is.
    pub(super) fn polled(&mut self, due: u64, left: Option<String>) {
        let failed = left.is_some() || health::errors(&self.ctx.name) != self.errors;
        match &mut self.at {
            Some(at) if failed => {
                if let Some(line) = at.again(due as i64, now_ms() as i64) {
                    let left = left.map_or(String::new(), |left| format!("; {left}"));
                    eprintln!("[{}] {line}{left}", self.ctx.name);
                }
                health::turn_ended(&self.ctx.name, self.errors);
                self.unasked = None;
                self.last = Some(due);
                self.show();
            }
            _ => self.done(due),
        }
    }

    /// The turn of `due` is done with, whatever came of it.
    pub(super) fn done(&mut self, due: u64) {
        self.unasked = None;
        health::turn_ended(&self.ctx.name, self.errors);
        match &mut self.at {
            Some(at) => at.done(due as i64),
            None => self.next = after(due, now_ms(), self.interval),
        }
        self.last = Some(due);
        self.show();
        self.keep(due);
    }

    fn bucket(&mut self) -> Result<&bus::Kv, String> {
        if self.bucket.is_none() {
            self.bucket = Some(open_offset_store(self.js)?);
        }
        Ok(self.bucket.as_ref().expect("opened above"))
    }

    /// When the last turn of this manifest was due, if the bus keeps one.
    fn kept(&mut self) -> Result<Option<u64>, String> {
        let key = self.key.clone();
        let kept = self.bucket()?.get(&key)?;
        let record: Option<Value> = kept.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        let (of, whose) = self.whose();
        if let Some(line) = record.as_ref().filter(|_| self.at.is_some()).and_then(|r| replaced(r, &whose)) {
            eprintln!("[{}] {line}", self.ctx.name);
            #[cfg(test)]
            self.heard.push(line);
        }
        let record = record.filter(|r| r[of] == whose.as_str());
        if let Some(at) = &mut self.at {
            at.aside = record.as_ref().and_then(|r| r["aside"].as_i64());
        }
        self.last = record.as_ref().and_then(|r| r["turn"].as_u64());
        Ok(record.and_then(|r| r["due"].as_u64()))
    }

    /// What a record must be of to be this schedule's: the manifest of an
    /// interval, which any edit changes, or the calendar, which only its own
    /// two settings do.
    fn whose(&self) -> (&'static str, String) {
        match &self.at {
            Some(at) => ("calendar", at.calendar.text()),
            None => ("manifest", self.manifest.clone()),
        }
    }

    fn keep(&mut self, due: u64) {
        let key = self.key.clone();
        let (of, whose) = self.whose();
        let mut record = json!({"due": due, of: whose, "turn": self.last});
        if let Some(aside) = self.at.as_ref().and_then(|at| at.aside) {
            record["aside"] = aside.into();
        }
        let record = record.to_string();
        match self.bucket().and_then(|bucket| bucket.put(&key, record)) {
            Ok(_) if std::mem::take(&mut self.said) => eprintln!("[{}] the schedule is kept again", self.ctx.name),
            Ok(_) => {}
            Err(why) => self.unanswered(&why),
        }
    }

    fn unanswered(&mut self, why: &str) {
        if !std::mem::replace(&mut self.said, true) {
            eprintln!(
                "[{}] the schedule is not kept, the bus does not answer ({why}): the turns go on, and a restart does not know of them all",
                self.ctx.name
            );
        }
    }
}

/// How a publish that waits for the bus ended.
pub(super) enum Through {
    Stored(bus::Stored),
    /// The bus takes this message at no later try.
    Refused(String),
    /// The unit is to stop, and the bus has not taken it.
    Stopped(String),
}

/// Publish, and try again, the same bytes and id, while the bus does not take
/// it and a later try may: after `pause`, then twice as long each time, 30 s
/// at most. The unit's last error says so meanwhile. With `once_more`, a stop
/// that comes between two tries is followed by one more, at once.
#[allow(clippy::too_many_arguments)]
pub(super) fn publish_waiting(
    ctx: &Ctx,
    js: &bus::JetStream,
    subject: &str,
    bytes: &[u8],
    envelope: &Envelope,
    mut pause: Duration,
    once_more: bool,
) -> Through {
    let mut waits = false;
    let mut stopped = false;
    let ended = loop {
        let (_, published) =
            publish_answered(&*ctx.host, &ctx.name, js, subject, bytes, None, Kind::Producer, envelope);
        let refusal = match published {
            Ok(stored) => break Through::Stored(stored),
            Err(refusal) if refusal.lasting => break Through::Refused(refusal.error),
            Err(refusal) => refusal,
        };
        if !std::mem::replace(&mut waits, true) {
            let why = format!("publish to {subject}: {}; it is tried again until the bus takes it", refusal.error);
            eprintln!("[{}] {why}", ctx.name);
            ctx.host.trouble(&ctx.name, "publish", Some(&why));
        }
        if stopped || !ctx.alive() {
            break Through::Stopped(refusal.error);
        }
        if ctx.pause(pause) {
            pause = (pause * 2).min(MOST_PAUSE);
        } else if once_more {
            stopped = true;
        } else {
            break Through::Stopped(refusal.error);
        }
    };
    if waits {
        ctx.host.trouble(&ctx.name, "publish", None);
    }
    ended
}

/// Publish what a turn brought ([`publish_waiting`]). What the bus refuses for
/// good is a failure that is said here, and the turn goes on.
pub(super) fn publish_through(ctx: &Ctx, js: &bus::JetStream, subject: &str, bytes: &[u8], envelope: &Envelope) -> Through {
    let through = publish_waiting(ctx, js, subject, bytes, envelope, Duration::from_millis(500), false);
    let Through::Refused(error) = through else { return through };
    refused(ctx, subject, format!("publish to {subject}: {error}; the bus takes this message at no later try"))
}

fn refused(ctx: &Ctx, subject: &str, why: String) -> Through {
    eprintln!("[{}] {why}", ctx.name);
    ctx.failed(subject, why.clone());
    Through::Refused(why)
}

/// Publish a page that was polled ([`publish_through`]). One over the bus's
/// size is refused.
pub(super) fn publish_page(ctx: &Ctx, js: &bus::JetStream, subject: &str, label: &str, bytes: &[u8]) -> Through {
    // an id of its own, so that a try the bus took without saying so is not
    // stored twice
    let envelope = Envelope { id: Some(drawn_id(&format!("poll:{}", ctx.place))), ..Envelope::default() };
    if !js.fits(bytes.len(), &envelope) {
        let why = format!(
            "{label}: a page of {} bytes, more than the bus takes ({} at most): ask for smaller pages",
            grouped(bytes.len()),
            grouped(js.room(&envelope))
        );
        return refused(ctx, subject, why);
    }
    publish_through(ctx, js, subject, bytes, &envelope)
}

/// `n` with its thousands apart: 1,048,576.
fn grouped(n: usize) -> String {
    let digits = n.to_string();
    let mut grouped = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (the last turn's due time, now, interval, first) and when the next is.
    #[test]
    fn a_turn_is_due_on_its_beat_and_one_interval_away_at_most() {
        use First::{AfterAnInterval as Waits, AtOnce};
        const MAX: u64 = u64::MAX;
        let rows: &[(Option<u64>, u64, u64, First, u64)] = &[
            (None, 1_000, 60, AtOnce, 1_000),
            (None, 1_000, 60, Waits, 1_060),
            (Some(1_000), 1_000, 60, AtOnce, 1_060),
            (Some(1_000), 1_001, 60, Waits, 1_060),
            (Some(1_000), 1_059, 60, AtOnce, 1_060),
            // past: due now, on the beat of the last one
            (Some(1_000), 1_060, 60, Waits, 1_060),
            (Some(1_000), 1_061, 60, Waits, 1_060),
            (Some(1_000), 1_119, 60, AtOnce, 1_060),
            // three intervals away give one turn
            (Some(1_000), 1_180, 60, Waits, 1_180),
            (Some(1_000), 1_199, 60, AtOnce, 1_180),
            (Some(0), 1_000_000, 60, Waits, 999_960),
            // a clock set back: one interval from now at most
            (Some(2_000), 1_000, 60, Waits, 1_060),
            (Some(2_000), 1_000, 60, AtOnce, 1_060),
            (Some(1_030), 1_000, 60, Waits, 1_060),
            (Some(1_000), 940, 60, Waits, 1_000),
            // whatever the record says
            (Some(MAX), 1_000, 60, Waits, 1_060),
            (Some(MAX - 1), 1_000, 60, AtOnce, 1_060),
            (Some(1_000), 1_000, MAX, Waits, MAX),
            (None, 1_000, MAX, Waits, MAX),
            (Some(0), MAX, 1, AtOnce, MAX),
        ];
        for &(last, now, interval, first, due) in rows {
            assert_eq!(when(last, now, interval, first), due, "{last:?} at {now}, every {interval}, {first:?}");
        }
    }

    #[test]
    fn after_a_turn_the_next_is_the_first_of_its_beat_ahead() {
        assert_eq!(after(1_000, 1_000, 60), 1_060);
        assert_eq!(after(1_000, 1_059, 60), 1_060);
        // a turn that took longer than the interval: those it covered are gone
        assert_eq!(after(1_000, 1_060, 60), 1_120);
        assert_eq!(after(1_000, 1_250, 60), 1_300);
        // the clock was set back during the turn
        assert_eq!(after(2_000, 1_000, 60), 1_060);
        assert_eq!(after(u64::MAX - 1, u64::MAX, 60), u64::MAX);
    }

    /// The bus not answering is said once, and so is that it answers again:
    /// the next time that it does not is said too.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_bus_that_answers_again_is_said() {
        let server = crate::flows::hold::tests::Server::start();
        let signal = |name: &str| std::process::Command::new("kill").args([name, &server.pid().to_string()]).status().unwrap();
        let ctx = Ctx {
            name: "connector:s".into(),
            place: "connector:s".into(),
            nats_url: String::new(),
            stream: String::new(),
            subj_root: "vx".into(),
            config: crate::connectors::Config(Default::default()),
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        };
        let mut schedule = Schedule::open(&ctx, &server.js, 60, First::AtOnce);
        schedule.done(1);
        assert!(!schedule.said && schedule.kept() == Ok(Some(1)));
        // it may answer a last time once it is told to stop, and comes back in
        // its time
        for (due, name, said) in [(2, "-STOP", true), (3, "-CONT", false), (4, "-STOP", true), (5, "-CONT", false)] {
            assert!(signal(name).success());
            let until = Instant::now() + Duration::from_secs(30);
            while schedule.said != said {
                assert!(Instant::now() < until, "{name}");
                schedule.done(due);
            }
            assert!(said || schedule.kept() == Ok(Some(due)));
        }
    }

    #[test]
    fn a_size_is_written_with_its_thousands_apart() {
        assert_eq!([0, 999, 1_000, 1_048_576].map(grouped), ["0", "999", "1,000", "1,048,576"]);
    }
}

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod calendar_tests;
