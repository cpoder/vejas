//! The schedule of a unit that takes turns, a poll or a timer: kept on the
//! bus, so that a restart, or another instance, goes on where it was.

use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use vejas_connector::envelope::Envelope;
use vejas_connector::offsets::open_offset_store;
use vejas_connector::publish_answered;

use crate::bus;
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
    /// The bus not answering is said once.
    said: bool,
    /// The unit's failures as the turn started.
    errors: u64,
}

impl<'a> Schedule<'a> {
    pub(super) fn open(ctx: &'a Ctx, js: &'a bus::JetStream, interval_secs: u64, first: First) -> Schedule<'a> {
        let mut schedule = Schedule {
            ctx,
            js,
            bucket: None,
            key: format!("schedule.{}", key_token(&ctx.place)),
            manifest: ctx.host.manifest().to_string(),
            interval: interval_secs.max(1).saturating_mul(1000),
            next: 0,
            said: false,
            errors: 0,
        };
        let until = Instant::now() + START_WAIT;
        let mut kept = schedule.kept();
        while kept.is_err() && Instant::now() < until && ctx.pause(Duration::from_secs(1)) {
            kept = schedule.kept();
        }
        let now = now_ms();
        let unkept = matches!(kept, Ok(None));
        let last = kept.unwrap_or_else(|why| {
            schedule.unanswered(&why);
            None
        });
        schedule.next = when(last, now, schedule.interval, first);
        // a unit that waits for its first turn counts it from its first start,
        // however often it is started again before it
        if unkept && first == First::AfterAnInterval {
            schedule.keep(now);
        }
        ctx.host.works(&ctx.name);
        schedule
    }

    /// Wait for the next turn: when it was due, or None when the unit is to
    /// stop.
    pub(super) fn wait(&mut self) -> Option<u64> {
        while self.ctx.alive() {
            let now = now_ms();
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

    /// The turn of `due` went through.
    pub(super) fn done(&mut self, due: u64) {
        health::turn_ended(&self.ctx.name, self.errors);
        self.next = after(due, now_ms(), self.interval);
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
        Ok(record.filter(|r| r["manifest"] == self.manifest.as_str()).and_then(|r| r["due"].as_u64()))
    }

    fn keep(&mut self, due: u64) {
        let key = self.key.clone();
        let record = json!({"due": due, "manifest": self.manifest}).to_string();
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
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let envelope = Envelope { id: Some(format!("poll:{}:{nanos}", ctx.place)), ..Envelope::default() };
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
