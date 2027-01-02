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

#[test]
fn a_turn_that_is_over_ends_what_was_left_aside() {
    let mut turns = daily(Missed::All, "2027-01-04T05:00:00Z");
    taken(&mut turns, "2026-01-04T04:00:00Z");
    assert_eq!(taken(&mut turns, "2026-01-04T05:00:00Z").0, [at("2026-01-04T05:00:00Z")]);
    assert_eq!(turns.aside, None);
}

/// The daily turn of the 2nd, which fails until `through`: when it is taken.
fn failing(turns: &mut At, tries: usize) -> (Vec<String>, Vec<String>) {
    let due = january(&[2])[0];
    let (mut now, mut taken, mut said) = (due, Vec::new(), Vec::new());
    assert_eq!(turns.step(now).due, Some(due));
    for _ in 0..tries {
        said.push(turns.again(due, now));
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
    assert_eq!(turns.again(january(&[3])[0], january(&[3])[0]), "the turn of 2027-01-03 06:00 +01:00 is not over: it is taken again at 06:01");
}

#[test]
fn the_calendars_next_time_takes_the_place_of_a_turn_that_is_not_over() {
    let mut turns = daily(Missed::Once, FIRST);
    let (due, next) = (january(&[2])[0], january(&[3])[0]);
    assert_eq!(turns.step(due).due, Some(due));
    assert_eq!(
        turns.again(due, next - 1),
        "the turn of 2027-01-02 06:00 +01:00 is not over: the turn of 2027-01-03 06:00 +01:00 takes its place"
    );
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
    let server = Server::start();
    let ctx = unit();
    open_offset_store(&server.js).unwrap();
    if let Some(due) = kept {
        put(&server, json!({"due": due, "calendar": "0 0 1 1 * UTC"}));
    }
    let pid = server.pid().to_string();
    let signal = move |name: &str| assert!(std::process::Command::new("kill").args([name, &pid]).status().unwrap().success());
    signal("-STOP");
    let started = now_ms();
    let running = std::sync::Arc::clone(&ctx.running);
    let bus = thread::spawn(move || {
        thread::sleep(START_WAIT + Duration::from_secs(12));
        signal("-CONT");
        // a wait that has no turn to give ends with the unit
        thread::sleep(Duration::from_secs(20));
        running.store(false, std::sync::atomic::Ordering::SeqCst);
    });
    let mut schedule = Schedule::open(&ctx, &server.js, yearly(), First::AtOnce);
    let due = schedule.wait();
    bus.join().unwrap();
    (due, started, record(&server))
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
