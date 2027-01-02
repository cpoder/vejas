//! The turns of a calendar: what is due at an instant, what is kept and what is
//! said. Every instant is handed in.

use serde_json::json;

use crate::flows::hold::tests::Server;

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
    // the ticks are read in the queue: to take each is a walk of the calendar
    let queued = |now: &str| {
        let mut turns = At::new(every.clone(), Missed::All, start);
        let step = turns.step(at(now));
        let queue = Vec::from(turns.queue);
        assert_eq!(step.due, queue.first().copied());
        (queue, step.say)
    };
    let (due, said) = queued("2027-01-01T20:00:00Z");
    assert_eq!(due.len(), 1_000);
    assert_eq!((due[0], due[999]), (start + 201 * 60_000, start + 1_200 * 60_000));
    assert!(due.windows(2).all(|two| two[1] - two[0] == 60_000));
    assert_eq!(said.unwrap(), "left out 200 turns, from 2027-01-01 00:01 +00:00 to 2027-01-01 03:20 +00:00: 1,000 ticks at most are sent for what was missed, the latest");
    // a thousand are all sent
    let (due, said) = queued("2027-01-01T16:40:00Z");
    assert_eq!((due.len(), said), (1_000, None));
}

#[test]
fn a_record_ahead_of_the_clock_is_believed_for_a_day() {
    // the turn of the 3rd was done, the clock says the 2nd at noon
    let mut turns = daily(Missed::Once, "2027-01-03T05:00:00Z");
    assert_eq!(turns.step(at("2027-01-02T05:00:00Z")), Step::default());
    assert_eq!(turns.next, january(&[4])[0]);
    // more than a day: left aside
    let mut turns = daily(Missed::All, "2027-01-03T05:00:00.001Z");
    let step = turns.step(at("2027-01-02T05:00:00Z"));
    assert_eq!((step.due, step.keep), (None, Some(january(&[2])[0])));
    assert_eq!(
        step.say.unwrap(),
        "the last turn is kept as of 2027-01-03 06:00 +01:00, more than a day ahead of the clock, which says 2027-01-02 06:00 +01:00: it is left aside, and the next turn is 2027-01-03 06:00 +01:00"
    );
}

/// The clock of a machine that starts a year late, set right some time after.
#[test]
fn what_was_left_aside_holds_again_once_the_clock_is_right() {
    let done = "2027-01-04T05:00:00Z";
    for missed in [Missed::Once, Missed::Last, Missed::All, Missed::None] {
        let mut turns = daily(missed, done);
        assert_eq!(taken(&mut turns, "2026-01-04T12:00:00Z").0, Vec::<i64>::new());
        assert_eq!((turns.aside, turns.last), (Some(at(done)), at("2026-01-04T12:00:00Z")), "{missed:?}");
        // a second step back does not lose it
        assert_eq!(taken(&mut turns, "2025-01-04T12:00:00Z").0, Vec::<i64>::new());
        assert_eq!(turns.aside, Some(at("2026-01-04T12:00:00Z")).max(Some(at(done))), "{missed:?}");
        let step = turns.step(at("2027-01-04T05:00:10Z"));
        assert_eq!((step.due, step.keep, turns.aside), (None, Some(at(done)), None), "{missed:?}");
        assert_eq!(
            step.say.unwrap(),
            "the turn of 2027-01-04 06:00 +01:00, which was left aside, is less than a day ahead of the clock, which says 2027-01-04 06:00 +01:00: it holds again, and the next turn is 2027-01-05 06:00 +01:00"
        );
        // nothing was missed, and nothing is sent twice
        assert_eq!(taken(&mut turns, "2027-01-04T06:00:00Z"), (vec![], vec![]), "{missed:?}");
    }
    // a day before it, no sooner
    let mut turns = daily(Missed::All, done);
    taken(&mut turns, "2026-01-04T12:00:00Z");
    let aside = turns.aside;
    turns.step(at("2027-01-03T04:59:59Z"));
    assert_eq!(turns.aside, aside);
    let step = turns.step(at("2027-01-03T05:00:00Z"));
    assert_eq!((step.keep, turns.aside), (Some(at(done)), None));
}

/// A machine with no battery for its clock starts in 1970, takes turns there,
/// and is then set right.
#[test]
fn turns_of_a_wrong_clock_do_not_lose_what_was_left_aside() {
    let done = "2027-01-04T05:00:00Z";
    let minute = |missed| At::new(Calendar::read("* * * * *", "UTC").unwrap(), missed, at(done));
    for missed in [Missed::Once, Missed::Last, Missed::All, Missed::None] {
        let mut turns = minute(missed);
        taken(&mut turns, "1970-01-01T00:00:00Z");
        assert!(!taken(&mut turns, "1970-01-01T00:05:00Z").0.is_empty(), "{missed:?}");
        assert_eq!(turns.aside, Some(at(done)), "{missed:?}");
        let (due, said) = taken(&mut turns, "2027-01-04T05:00:30Z");
        assert_eq!((due, said.len(), turns.aside), (vec![], 1, None), "{missed:?}: {said:?}");
        assert_eq!(taken(&mut turns, "2027-01-04T05:01:00Z"), (vec![at("2027-01-04T05:01:00Z")], vec![]), "{missed:?}");
    }
    // set right an hour after the record: what is missing is counted from the record
    let mut turns = minute(Missed::All);
    taken(&mut turns, "1970-01-01T00:00:00Z");
    taken(&mut turns, "1970-01-01T00:05:00Z");
    assert_eq!(taken(&mut turns, "2027-01-04T06:00:30Z").0.len(), 60);
    let mut turns = minute(Missed::Last);
    taken(&mut turns, "1970-01-01T00:00:00Z");
    taken(&mut turns, "1970-01-01T00:05:00Z");
    let (due, said) = taken(&mut turns, "2027-01-04T06:00:30Z");
    assert_eq!((due, said.len()), (vec![at("2027-01-04T06:00:00Z")], 2));
    assert!(said[1].starts_with("missed 60 turns, from 2027-01-04 05:01 +00:00"), "{said:?}");
}

#[test]
fn a_record_a_year_ahead_that_was_the_wrong_one_is_dropped_when_the_clock_reaches_it() {
    for missed in [Missed::Once, Missed::Last, Missed::All, Missed::None] {
        let mut turns = daily(missed, "2028-01-02T05:00:00Z");
        assert_eq!(taken(&mut turns, "2027-01-01T05:00:00Z").1.len(), 1);
        // the calendar's own times: 06:00 in Paris is not one hour of UTC all year
        let mut days = 0;
        while turns.next <= at("2028-01-05T05:00:00Z") {
            let day = turns.next;
            let shown = turns.calendar.rfc3339(day);
            assert_eq!(taken(&mut turns, &shown), (vec![day], vec![]), "{missed:?} {shown}");
            days += 1;
        }
        assert_eq!(days, 369, "{missed:?}");
        assert_eq!(turns.aside, None);
    }
}

/// A turn that is only late is not a clock that was set: the record that was
/// wrong is dropped all the same.
#[test]
fn a_late_turn_does_not_bring_back_a_record_that_was_the_wrong_one() {
    let wrong = "2028-01-02T05:00:00Z";
    for missed in [Missed::Once, Missed::Last, Missed::All, Missed::None] {
        // a turn every five minutes, fifteen each, through the day before the record
        let mut turns = At::new(Calendar::read("*/5 * * * *", "UTC").unwrap(), missed, at("2027-12-31T23:00:00Z"));
        turns.aside = Some(at(wrong));
        let mut now = at("2027-12-31T23:10:00Z");
        while now <= at("2028-01-01T06:00:00Z") {
            for _ in 0..3 {
                let step = turns.step(now);
                assert!(!step.say.is_some_and(|said| said.contains("left aside")), "{missed:?}");
                assert!(turns.last <= now, "{missed:?}: {}", turns.calendar.rfc3339(turns.last));
                if let Some(due) = step.due {
                    turns.done(due);
                    break;
                }
            }
            now += 900_000;
        }
        assert_eq!(turns.aside, None, "{missed:?}");
        // a weekly turn, two minutes late as the day before the record begins
        let weekly = Calendar::read("0 6 * * MON", "UTC").unwrap();
        let mut turns = At::new(weekly, missed, at("2027-12-27T06:00:00Z"));
        turns.aside = Some(at("2028-01-04T06:02:00Z"));
        let step = turns.step(at("2028-01-03T06:02:00Z"));
        assert_eq!((step.keep, step.say, turns.aside), (Some(at("2027-12-27T06:00:00Z")), None, None), "{missed:?}");
    }
}

/// A record of years ago is not walked turn by turn.
#[test]
fn what_was_missed_since_1970_is_counted_no_further_than_ten_thousand() {
    for (missed, ticks, line) in [
        (Missed::Last, 1, "missed more than 10,000 turns, from 1970-01-01 00:01 +00:00 to 2027-01-04 05:00 +00:00"),
        (Missed::All, 1_000, "left out more than 10,000 turns, from 1970-01-01 00:01 +00:00 to 2027-01-03 12:20 +00:00"),
        (Missed::None, 1, "passed over more than 10,000 turns, from 1970-01-01 00:01 +00:00 to 2027-01-04 04:58 +00:00"),
    ] {
        let mut turns = At::new(Calendar::read("* * * * *", "UTC").unwrap(), missed, 0);
        let started = std::time::Instant::now();
        let step = turns.step(at("2027-01-04T05:00:00Z"));
        let took = started.elapsed();
        println!("{missed:?}: {took:?}");
        assert!(step.say.as_deref().is_some_and(|said| said.starts_with(line)), "{:?}", step.say);
        let queued = if missed == Missed::All { turns.queue.len() } else { usize::from(step.due.or(step.keep).is_some()) };
        assert_eq!(queued, ticks);
        // turn by turn would take minutes: a busy machine takes seconds
        assert!(took.as_secs() < 30, "{missed:?}: {took:?}");
    }
}

/// The daily turn of the 2nd, which fails until `through`: when it is taken.
fn failing(turns: &mut At, tries: usize) -> (Vec<String>, Vec<String>) {
    let due = january(&[2])[0];
    let (mut now, mut taken, mut said) = (due, Vec::new(), Vec::new());
    assert_eq!(turns.step(now).due, Some(due));
    for _ in 0..tries {
        said.extend(turns.again(due, now));
        let when = turns.coming();
        assert_eq!(turns.step(when - 1), Step::default());
        now = when;
        assert_eq!(turns.step(now).due, Some(due));
        taken.push(turns.calendar.shown(now)[11..16].to_string());
    }
    (taken, said)
}

#[test]
fn a_turn_that_is_not_over_is_taken_again_after_longer_and_longer() {
    let mut turns = daily(Missed::Once, FIRST);
    let (taken, said) = failing(&mut turns, 8);
    // 1, 2, 4, 8, 16 minutes, then 30 at most
    assert_eq!(taken, ["06:01", "06:03", "06:07", "06:15", "06:31", "07:01", "07:31", "08:01"]);
    assert_eq!(said[0], "the turn of 2027-01-02 06:00 +01:00 is not over: it is taken again at 06:01");
    // the one that goes through ends it
    turns.done(january(&[2])[0]);
    assert_eq!((turns.coming(), turns.next), (january(&[3])[0], january(&[3])[0]));
    assert_eq!(turns.step(january(&[3])[0] - 1), Step::default());
    assert_eq!(
        turns.again(january(&[3])[0], january(&[3])[0]).as_deref(),
        Some("the turn of 2027-01-03 06:00 +01:00 is not over: it is taken again at 06:01")
    );
}

#[test]
fn the_calendars_next_time_takes_the_place_of_a_turn_that_is_not_over() {
    let mut turns = daily(Missed::Once, FIRST);
    let (due, next) = (january(&[2])[0], january(&[3])[0]);
    assert_eq!(turns.step(due).due, Some(due));
    // nothing is said of it: the calendar's time comes first
    assert_eq!(turns.again(due, next - 1), None);
    assert_eq!(turns.coming(), next);
    assert_eq!(turns.step(next), Step { due: Some(next), keep: None, say: None });
    // which is taken again after a minute, as any first try
    turns.again(next, next);
    assert_eq!(turns.coming(), next + 60_000);
    // one that was never over, and the unit did not look for days
    assert_eq!(turns.step(at("2027-01-07T12:00:00Z")).due, Some(january(&[7])[0]));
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

/// A unit that takes the turns of `0 0 1 1 *`: none comes
/// while a test runs.
fn unit() -> Ctx {
    Ctx {
        name: "connector:c".into(),
        place: "connector:c".into(),
        nats_url: String::new(),
        stream: String::new(),
        subj_root: "vx".into(),
        config: crate::connectors::Config(Default::default()),
        running: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        host: crate::connectors::host(),
        acts: Default::default(),
        health: None,
        durable_as: None,
        load: vejas_connector::durable::Load::now(),
    }
}

fn yearly() -> Beat {
    Beat::At(Box::new(Calendar::read("0 0 1 1 *", "UTC").unwrap()), Missed::Once)
}

const KEY: &str = "schedule.connector=3Ac";

fn put(server: &Server, record: Value) {
    open_offset_store(&server.js).unwrap().put(KEY, record.to_string()).unwrap();
}

fn record(server: &Server) -> Value {
    let kept = open_offset_store(&server.js).unwrap().get(KEY).unwrap();
    kept.map_or(Value::Null, |bytes| serde_json::from_slice(&bytes).unwrap())
}

#[test]
#[ignore = "starts a nats-server"]
fn a_turn_that_is_not_over_leaves_the_record() {
    let server = Server::start();
    let ctx = unit();
    let old = now_ms() - 2 * 400 * DAY_MS as u64;
    put(&server, json!({"due": old, "calendar": "0 0 1 1 * UTC"}));
    let mut schedule = Schedule::open(&ctx, &server.js, yearly(), First::AtOnce);
    // the turn that is past: it is there at once
    assert!(schedule.at.as_ref().is_some_and(|at| at.next < now_ms() as i64));
    let due = schedule.wait().unwrap();
    // nothing left and nothing failed, in the second test of the two
    schedule.polled(due, Some("a file waits".into()));
    assert_eq!(record(&server)["due"], old);
    ctx.failed("vx.c", "no answer".into());
    schedule.polled(due, None);
    assert_eq!(record(&server)["due"], old);
    schedule.errors = health::errors(&ctx.name);
    schedule.polled(due, None);
    assert_eq!(record(&server)["due"], due);
}

#[test]
#[ignore = "starts a nats-server"]
fn what_is_left_aside_is_in_the_record() {
    let server = Server::start();
    let ctx = unit();
    let (now, day) = (now_ms() as i64, DAY_MS);
    put(&server, json!({"due": now + 3 * day, "calendar": "0 0 1 1 * UTC"}));
    let schedule = Schedule::open(&ctx, &server.js, yearly(), First::AtOnce);
    drop(schedule);
    assert_eq!(record(&server)["aside"], now + 3 * day);
    let left = record(&server);
    // another start reads it, and leaves it there
    Schedule::open(&ctx, &server.js, yearly(), First::AtOnce).keep(1);
    assert_eq!(record(&server)["aside"], left["aside"]);
    // the clock is right: less than a day before it
    put(&server, json!({"due": now - 400 * day, "aside": now + day / 2, "calendar": "0 0 1 1 * UTC"}));
    drop(Schedule::open(&ctx, &server.js, yearly(), First::AtOnce));
    let after = record(&server);
    assert_eq!((&after["due"], &after["aside"]), (&json!(now + day / 2), &Value::Null));
}

/// A bus that answers only after the start has stopped waiting for it: what it
/// says then holds, and "no record" is kept as of the start.
fn silent_at_the_start(kept: Option<u64>) -> (Option<u64>, u64, Value) {
    let record = kept.map(|due| json!({"due": due, "calendar": "0 0 1 1 * UTC"}));
    let (due, started, record, _) = silent(record, yearly(), First::AtOnce);
    (due, started, record)
}

/// The same for a unit of this beat, and the record that the bus has.
fn silent(kept: Option<Value>, beat: Beat, first: First) -> (Option<u64>, u64, Value, Vec<String>) {
    let server = Server::start();
    let ctx = unit();
    open_offset_store(&server.js).unwrap();
    if let Some(kept) = kept {
        put(&server, kept);
    }
    let pid = server.pid().to_string();
    let signal = move |name: &str| assert!(std::process::Command::new("kill").args([name, &pid]).status().unwrap().success());
    signal("-STOP");
    let started = now_ms();
    let running = std::sync::Arc::clone(&ctx.running);
    let opened = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let start_is_over = std::sync::Arc::clone(&opened);
    let bus = thread::spawn(move || {
        while !start_is_over.load(std::sync::atomic::Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(100));
        }
        // silent long enough for what is asked after the start to fail too: a
        // request waits 10 s
        thread::sleep(Duration::from_secs(25));
        signal("-CONT");
        // a wait that has no turn to give ends with the unit
        thread::sleep(Duration::from_secs(20));
        running.store(false, std::sync::atomic::Ordering::SeqCst);
    });
    let mut schedule = Schedule::open(&ctx, &server.js, beat, first);
    opened.store(true, std::sync::atomic::Ordering::SeqCst);
    let due = schedule.wait();
    bus.join().unwrap();
    (due, started, record(&server), schedule.heard.clone())
}

#[test]
#[ignore = "starts a nats-server"]
fn a_record_that_a_silent_bus_gives_late_holds() {
    let old = now_ms() - 2 * 400 * DAY_MS as u64;
    let (due, started, _) = silent_at_the_start(Some(old));
    assert!(due.is_some_and(|due| due > old && due < started), "{due:?}");
}

#[test]
#[ignore = "starts a nats-server"]
fn no_record_is_kept_as_of_the_start() {
    let (due, started, record) = silent_at_the_start(None);
    assert_eq!(due, None);
    let kept = record["due"].as_u64().unwrap();
    assert!(kept >= started && kept < started + 1_000, "{record}");
}

const HOUR_MS: u64 = 3_600_000;

#[test]
#[ignore = "starts a nats-server"]
fn a_timer_takes_the_beat_of_a_record_that_a_silent_bus_gives_late() {
    let old = now_ms() - 2 * HOUR_MS - HOUR_MS / 2;
    let record = json!({"due": old, "manifest": unit().host.manifest().to_string()});
    let (due, started, ..) = silent(Some(record), Beat::from(3600), First::AfterAnInterval);
    // the tick that fell due while nothing ran, on the beat of the record
    assert_eq!(due, Some(old + 2 * HOUR_MS), "started at {started}");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_timer_with_no_record_is_kept_as_of_the_start() {
    let (due, started, record, _) = silent(None, Beat::from(3600), First::AfterAnInterval);
    assert_eq!(due, None);
    let kept = record["due"].as_u64().unwrap();
    assert!(kept >= started && kept < started + 1_000, "{record}");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_turn_ends_the_question_for_the_record() {
    let server = Server::start();
    let ctx = unit();
    open_offset_store(&server.js).unwrap();
    let old = now_ms() - 2 * HOUR_MS;
    put(&server, json!({"due": old, "manifest": ctx.host.manifest().to_string()}));
    let signal = |name: &str| assert!(std::process::Command::new("kill").args([name, &server.pid().to_string()]).status().unwrap().success());
    signal("-STOP");
    let mut schedule = Schedule::open(&ctx, &server.js, Beat::from(2), First::AfterAnInterval);
    let due = schedule.wait().unwrap();
    schedule.done(due);
    let next = schedule.next;
    signal("-CONT");
    thread::sleep(Duration::from_secs(2));
    schedule.ask_again();
    assert_eq!((schedule.next, schedule.last), (next, Some(due)));
}

/// 2027-01-02T11:02:00Z
const TURN_MS: u64 = 1_798_887_720_000;
const REPLACED: &str =
    "the last turn, of 2027-01-02T11:02:00Z, was taken with another calendar: the turns missed since are not looked at";

#[test]
fn the_record_of_another_calendar_is_said_by_its_turn() {
    let ours = "0 0 1 1 * UTC";
    let said = |record: Value| replaced(&record, ours);
    assert_eq!(said(json!({"due": 1, "calendar": "0 6 * * * UTC", "turn": TURN_MS})).as_deref(), Some(REPLACED));
    // no turn was taken with it, it is this calendar's, or it is an interval's
    assert_eq!(said(json!({"due": 1, "calendar": "0 6 * * * UTC", "turn": null})), None);
    assert_eq!(said(json!({"due": 1, "calendar": ours, "turn": TURN_MS})), None);
    assert_eq!(said(json!({"due": 1, "manifest": "m", "turn": TURN_MS})), None);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_calendar_that_replaces_another_says_so_once() {
    let server = Server::start();
    let ctx = unit();
    put(&server, json!({"due": TURN_MS, "calendar": "0 6 * * * UTC", "turn": TURN_MS}));
    let mut schedule = Schedule::open(&ctx, &server.js, yearly(), First::AtOnce);
    let running = std::sync::Arc::clone(&ctx.running);
    let stop = thread::spawn(move || {
        thread::sleep(Duration::from_secs(2));
        running.store(false, std::sync::atomic::Ordering::SeqCst);
    });
    assert_eq!(schedule.wait(), None);
    stop.join().unwrap();
    assert_eq!(schedule.heard, [REPLACED]);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_calendar_that_replaces_another_says_so_when_a_silent_bus_gives_the_record() {
    let record = json!({"due": TURN_MS, "calendar": "0 6 * * * UTC", "turn": TURN_MS});
    let (.., heard) = silent(Some(record), yearly(), First::AtOnce);
    assert_eq!(heard, [REPLACED]);
}
