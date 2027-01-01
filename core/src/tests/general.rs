#[test]
fn a_program_is_stateful_when_it_has_a_sequence_window_or_join() {
    let threshold = "event Order:\n    id: int\n    total: float\n\nstream Big = Order\n    .where(total > 100.0)\n    .emit(id: id)\n";
    let program = varpulis_engine::Program::compile(threshold).unwrap();
    assert!(!program_is_stateful(&program), "a filter and an emit keep nothing");
    let lateral = "event SmbConnect:\n    host: str\n    target: str\n\nevent ServiceStart:\n    host: str\n\nstream Lateral = SmbConnect as smb\n    -> ServiceStart where host == smb.target as svc\n    .within(2m)\n    .emit(to: svc.host)\n";
    let program = varpulis_engine::Program::compile(lateral).unwrap();
    assert!(program_is_stateful(&program), "an open sequence is state");
}

const TIMED: &str = "connector Bus = nats (\n    url: \"x\"\n)\n\n\
        event Order:\n    id: str\n\n\
        stream Orders = Order\n    .from(Bus, topic: \"vx.tm.order\")\n\n\
        stream Beat = timer(1s)\n    .emit(kind: \"beat\", at: timestamp)\n\n\
        pattern Waited =\n    Order as o\n    -> Beat\n    -> Beat\n    within 1m\n\n\
        stream Stale = Waited\n    .emit(rule: \"two_beats\", order: o.id)\n";

fn at(ms: i64) -> varpulis_engine::DateTime<varpulis_engine::Utc> {
    varpulis_engine::DateTime::from_timestamp_millis(1_790_000_000_000 + ms).unwrap()
}

fn feed(program: &mut varpulis_engine::Program, event_type: &str, id: &str, ms: i64) -> Vec<varpulis_engine::Emit> {
    let json = format!(r#"{{"id": "{id}", "@timestamp": "{}"}}"#, at(ms).to_rfc3339());
    program.feed_json(event_type, json.as_bytes()).unwrap()
}

fn streams(emits: &[varpulis_engine::Emit]) -> Vec<String> {
    emits.iter().map(|e| match e.to_json().get("order").and_then(|o| o.as_str()) {
        Some(order) => format!("{}:{order}", e.stream),
        None => e.stream.clone(),
    }).collect()
}

#[test]
fn a_detect_runs_its_timers_on_the_hosts_clock() {
    // a timer validates as it runs: the engine alone, without a clock, refuses it
    assert!(varpulis_engine::Program::check(TIMED).is_err(), "no clock: E102");
    check_detect(TIMED).unwrap();
    let mut program = compile_detect(TIMED).unwrap();
    assert!(program.has_timers());
    assert!(program_is_stateful(&program));
    assert_eq!(program.next_deadline(), None, "not started");
    assert!(program.fire_due(at(0)).unwrap().is_empty(), "the first call starts the schedule");
    assert_eq!(program.next_deadline(), Some(at(1000)));
    assert!(feed(&mut program, "Order", "o1", 100).is_empty());
    assert_eq!(streams(&program.fire_due(at(1000)).unwrap()), ["Beat"]);
    assert!(feed(&mut program, "Order", "o2", 1100).is_empty());
    let second = program.fire_due(at(2000)).unwrap();
    assert_eq!(streams(&second), ["Beat", "Stale:o1"], "o1 has seen two beats, o2 one");
    assert_eq!(second[0].to_json()["at"], json!(at(2000).timestamp_millis()), "a beat carries its deadline");
    assert_eq!(program.losses().timer_periods_skipped, 0);

    // a restart mid-period resumes on the schedule the snapshot holds
    let snap = program.snapshot().unwrap();
    let mut again = compile_detect(TIMED).unwrap();
    again.restore(&snap).unwrap();
    assert_eq!(again.next_deadline(), Some(at(3000)), "on schedule, not from the restart");
    // late by several periods: one beat, the others counted; o2's second
    // beat, kept in the snapshot with its open sequence
    let late = again.fire_due(at(6500)).unwrap();
    assert_eq!(streams(&late), ["Beat", "Stale:o2"]);
    assert_eq!(late[0].to_json()["at"], json!(at(6000).timestamp_millis()));
    assert_eq!(again.losses().timer_periods_skipped, 3, "3, 4 and 5 s were skipped");
    assert_eq!(again.next_deadline(), Some(at(7000)));
}

#[test]
fn a_detect_check_keeps_the_engines_warnings() {
    // `.partition_by()` after `.window()`: the engine takes it and says so
    // (W002), and `vpl-check` and `vejas_vpl_check` pass the text on
    let warned = "event A:\n    k: int\n\nstream S = A\n    .window(1m)\n    .partition_by(k)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let warnings = check_detect(warned).unwrap();
    assert!(warnings.iter().any(|w| w.contains("warning[W002]")), "{warnings:?}");
    assert_eq!(check_detect(TIMED).unwrap(), Vec::<String>::new(), "no warning, nothing said");
}

#[test]
fn a_start_counts_the_streams_a_snapshot_of_another_version_held() {
    // v1 keeps state for Counts and Seq; v2 changes Counts, drops Seq and
    // adds Other. Dropping v1's snapshot resets Counts only: Seq is gone,
    // and Other held nothing before.
    let v1 = "event A:\n    k: int\n\nstream Counts = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                  stream Seq = A as a\n    -> A as b\n    .within(1m)\n    .emit(k: b.k)\n";
    let v2 = "event A:\n    k: int\n\nstream Counts = A\n    .window(2m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                  stream Other = A\n    .window(1m)\n    .aggregate(m: count())\n    .emit(m: m)\n";
    let old = compile_detect(v1).unwrap().snapshot().unwrap();
    let held = stateful_streams(&old).unwrap();
    assert_eq!(held.into_iter().collect::<Vec<_>>(), ["Counts", "Seq"], "listed with nothing in flight");
    assert_eq!(reset_streams(&old, &compile_detect(v2).unwrap()), 1);
    assert_eq!(reset_streams(&old, &compile_detect(v1).unwrap()), 2, "the same streams under another hash");
    assert_eq!(reset_streams(b"not json", &compile_detect(v2).unwrap()), 2, "every stream v2 keeps state for");
    assert_eq!(reset_streams(&old, &compile_detect(TIMED).unwrap()), 0, "no stream in common");
}

#[test]
fn a_programs_losses_land_on_their_kinds() {
    // one call cut, five events a filter cannot judge (no `total`), three
    // events after their window's result, two whose `ts` is no time: each
    // count under its kind, none alike, so two kinds swapped do not pass
    let src = "event T:\n    n: int\n    total: float\n\n\
                   fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\n\
                   stream Deep = T\n    .emit(v: f(n))\n\n\
                   stream Big = T\n    .where(total > 100.0)\n    .emit(n: n)\n\n\
                   stream PerMinute = T\n    .window(1m)\n    .aggregate(c: count())\n    .emit(c: c)\n";
    let mut program = compile_detect(src).unwrap();
    for json in [
        r#"{"n": 1000, "ts": 1790000000000}"#,
        r#"{"n": 1, "ts": 1790000070000}"#,
        r#"{"n": 1, "ts": 1790000005000}"#,
        r#"{"n": 1, "ts": 1790000006000}"#,
        r#"{"n": 1, "ts": 1790000007000}"#,
        r#"{"n": 1, "ts": "yesterday", "total": 1.0}"#,
        r#"{"n": 1, "ts": "today", "total": 1.0}"#,
    ] {
        program.feed_json("T", json.as_bytes()).unwrap();
    }
    let lost: Vec<(&str, u64)> = program.losses().iter().filter(|(_, n)| *n > 0).collect();
    assert_eq!(
        lost,
        [("filters_without_value", 5), ("calls_cut", 1), ("times_unreadable", 2), ("late_events", 3)]
    );
}

#[test]
fn the_losses_line_names_what_was_lost() {
    let mut total = metrics::Losses::default();
    total.runs_dropped = 3;
    total.late_events = 2;
    assert_eq!(
        losses_line(&total),
        "the engine lost without an error, since start: runs_dropped=3 late_events=2 (see vejas_detect_losses_total)"
    );
}

#[test]
fn every_kind_the_engine_counts_reaches_metrics_topology_the_log_and_the_bus() {
    // each kind a total of its own, so a kind left out, or two swapped,
    // shows. The kinds are the engine's (`LossCounters::iter`): one a
    // later engine adds is checked here with no change to this test
    let mut i = 0;
    let total = metrics::Losses::default().zip_with(metrics::Losses::default(), |_, _| {
        i += 1;
        i
    });
    let kinds: Vec<(&str, u64)> = total.iter().collect();
    assert!(kinds.iter().any(|(kind, _)| *kind == "values_left_out"), "{kinds:?}");
    let unit = "detect:every_kind_t";
    metrics::add_losses(unit, total);
    let text = metrics::render(&[]);
    let topology = losses_json(&total);
    let event = losses_event(unit, &total);
    let line = losses_line(&total);
    for (kind, n) in &kinds {
        let series = format!("vejas_detect_losses_total{{unit=\"{unit}\",kind=\"{kind}\"}} {n}");
        assert!(text.contains(&series), "/metrics: {series}");
        assert_eq!(topology[*kind], json!(n), "/topology: {kind}");
        assert_eq!(event[*kind], json!(n), "the losses event: {kind}");
        assert!(line.contains(&format!(" {kind}={n} ")), "the log line: {kind}: {line}");
    }
    assert_eq!(topology.as_object().map(|o| o.len()), Some(kinds.len()), "/topology holds the kinds only");
}

/// The detects page says what each kind the engine counts is, and names
/// those that are counted and not said.
#[test]
fn the_book_lists_every_kind_the_engine_counts() {
    let book = include_str!("../../../docs/book/src/concepts/detects.md");
    let section = book.split("\n## What the engine loses, counted\n").nth(1).and_then(|s| s.split("\n## ").next()).unwrap();
    let mut listed: Vec<&str> = section.lines().filter_map(|line| line.strip_prefix("- `")?.split('`').next()).collect();
    let mut counted: Vec<&str> = metrics::Losses::default().iter().map(|(kind, _)| kind).collect();
    listed.sort_unstable();
    counted.sort_unstable();
    assert_eq!(listed, counted, "docs/book/src/concepts/detects.md and the engine's LossCounters differ");
    let quiet = section.split("Every kind but").nth(1).and_then(|s| s.split(" is also said").next()).unwrap();
    let mut quiet: Vec<&str> = quiet.split('`').skip(1).step_by(2).collect();
    let mut counted_only = metrics::COUNTED_ONLY.to_vec();
    quiet.sort_unstable();
    counted_only.sort_unstable();
    assert_eq!(quiet, counted_only, "the page names the kinds that are counted, not said");
}

#[test]
fn a_snapshot_an_older_engine_took_restores() {
    // Taken by engine 9f11a92 from this program after two orders, o1 and
    // o2, both still waiting for their shipment. That engine wrote each
    // run's start to the millisecond only; the next one adds the
    // nanoseconds, and a snapshot without them must still restore.
    const SHIPPED: &str = "event Order:\n    id: str\nevent Shipment:\n    id: str\n    carrier: str\n\n\
            pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1h\n\n\
            stream Out = Shipped\n    .emit(order: o.id, carrier: s.carrier)\n";
    let old = include_bytes!("../testdata/detect-snapshot-9f11a92.json");
    assert!(!old.windows(13).any(|w| w == b"started_at_ns"), "the fixture is the older format");
    let ship = |program: &mut varpulis_engine::Program, id: &str, ts: &str| {
        let json = format!(r#"{{"id": "{id}", "carrier": "rail", "@timestamp": "{ts}"}}"#);
        program.feed_json("Shipment", json.as_bytes()).unwrap()
    };
    let mut program = compile_detect(SHIPPED).unwrap();
    program.restore(old).unwrap();
    assert_eq!(streams(&ship(&mut program, "o2", "2026-09-23T09:10:00Z")), ["Out:o2"]);
    assert_eq!(streams(&ship(&mut program, "o1", "2026-09-23T09:11:00Z")), ["Out:o1"]);
    assert!(ship(&mut program, "o1", "2026-09-23T09:12:00Z").is_empty(), "o1 closed once");
    // what this engine writes back carries the nanoseconds, and restores too
    let mut again = compile_detect(SHIPPED).unwrap();
    again.restore(old).unwrap();
    let snap = again.snapshot().unwrap();
    assert!(snap.windows(13).any(|w| w == b"started_at_ns"));
    let mut third = compile_detect(SHIPPED).unwrap();
    third.restore(&snap).unwrap();
    assert_eq!(streams(&ship(&mut third, "o1", "2026-09-23T09:11:00Z")), ["Out:o1"]);
}

#[test]
fn the_timers_clock_is_read_off_a_snapshot() {
    let mut program = compile_detect(TIMED).unwrap();
    assert_eq!(timer_clock_of(&program.snapshot().unwrap()), None, "not started");
    program.fire_due(at(0)).unwrap();
    program.fire_due(at(1500)).unwrap();
    assert_eq!(timer_clock_of(&program.snapshot().unwrap()), Some(at(1500)));
    assert_eq!(timer_clock_of(b"not json"), None);
}

#[test]
fn a_detect_of_timers_alone_compiles() {
    let beat = "stream Beat = timer(1s)\n    .emit(kind: \"beat\")\n";
    let program = compile_detect(beat).unwrap();
    assert!(program.has_timers() && program.sources().is_empty());
}

#[test]
fn a_messages_headers_give_its_time_in_the_order_of_adr_0044() {
    use varpulis_engine::{DateTime, TimeHint};
    let t = "1790000000000";
    // no header: the payload's fields, then the arrival time
    assert_eq!(time_hint(None, None), TimeHint::None);
    // the record's time comes after the payload's fields
    assert_eq!(time_hint(Some(t), None), TimeHint::Fallback(at(0)));
    assert_eq!(time_hint(Some(" 1790000000000 "), Some("payload")), TimeHint::Fallback(at(0)));
    // a time the operator named a field for comes before them
    assert_eq!(time_hint(Some(t), Some("field")), TimeHint::Override(at(0)));
    assert_eq!(time_hint(Some(t), Some(" FIELD ")), TimeHint::Override(at(0)));
    // garbage is no time, and never an error; the source alone is none
    for bad in ["", "yesterday", "1.5e12", "1790000000000ms", "2026-09-21T14:13:20Z", "99999999999999999999"] {
        assert_eq!(time_hint(Some(bad), None), TimeHint::None, "{bad}");
        assert_eq!(time_hint(Some(bad), Some("field")), TimeHint::None, "{bad}");
    }
    assert_eq!(time_hint(None, Some("field")), TimeHint::None);
    // a record's time below 0 is none, as kafka-in reads Kafka's -1; a
    // field's is a time all the same
    assert_eq!(time_hint(Some("-1"), None), TimeHint::None);
    let day_before = DateTime::from_timestamp_millis(-86_400_000).unwrap();
    assert_eq!(time_hint(Some("-86400000"), Some("field")), TimeHint::Override(day_before));
    // past the engine's clocks, years 1677 to 2262, though chrono reads it:
    // the year 3000, the year 1600, and what chrono cannot read
    assert!(DateTime::from_timestamp_millis(32_503_680_000_000).is_some());
    assert_eq!(time_hint(Some("32503680000000"), None), TimeHint::None);
    assert_eq!(time_hint(Some("32503680000000"), Some("field")), TimeHint::None);
    assert_eq!(time_hint(Some("-11676096000000"), Some("field")), TimeHint::None);
    assert_eq!(time_hint(Some(&i64::MAX.to_string()), Some("field")), TimeHint::None);
}

/// An alert's id (ADR-0043): the same for the alert raised again, another for
/// any other alert.
#[test]
fn an_alert_is_named_by_its_message_and_what_it_says() {
    let of = |seq: u64, stored: i64| AlertIds::at("VEJAS", seq, Some(stored), "detect:pairs");
    let (a, b) = (&br#"{"id":"a"}"#[..], &br#"{"id":"b"}"#[..]);
    let mut raised = of(41, 1_000);
    let first = raised.next("vx.o", a);
    assert_eq!((first.0.as_str(), first.1), ("VEJAS:41:0:detect:pairs:e0d75a429916e96a", 0));
    let (other, alike) = (raised.next("vx.o", b), raised.next("vx.o", a));
    assert_eq!((other.1, alike.1), (0, 1), "a number counts the alerts that say the same");
    for (id, why) in [
        (alike.0, "a second alert of the message that says the same"),
        (other.0.clone(), "an alert that says something else"),
        (of(42, 1_000).next("vx.o", a).0, "an alert of another message that says the same"),
        (of(41, 2_000).next("vx.o", a).0, "a message that the stream gave the same sequence later"),
        (of(41, 1_000).next("vx.p", a).0, "an alert for another subject"),
    ] {
        assert_ne!(first.0, id, "{why}");
    }
    // raised in another order, each has the id it had
    let mut again = of(41, 1_000);
    assert_eq!((again.next("vx.o", b).0, again.next("vx.o", a).0), (other.0, first.0));
    // a flow's emit, whose hash holds no stored time, keeps the id it had
    assert_eq!(emit_hash("vx.o", a, None, None), 0xe307e04e910ba36e);
}

/// What that id rests on: a message read again after a snapshot raises the
/// alerts it raised, the same bytes, however many keys the engine holds. The
/// order is the engine's: a restore can change it, and no id says it.
#[test]
fn a_message_read_again_after_a_snapshot_raises_the_same_alerts() {
    const RULES: &str = "event Order:\n    id: str\n    shop: str\n    amount: float\n\nevent Ack:\n    id: str\n\n\
            stream PerShop = Order\n    .partition_by(shop)\n    .window(1m)\n    .aggregate(shop: last(shop), n: count(), mean: avg(amount))\n    .emit(shop: shop, n: n, mean: mean)\n\n\
            stream Mean = PerShop as p\n    -> Ack as a\n    .within(2h)\n    .emit(shop: p.shop, mean: p.mean)\n\n\
            pattern Unacked =\n    Order as o\n    -> NOT Ack where id == o.id\n    within 2m\n    partition by id\n\n\
            stream Late = Unacked\n    .emit(late: o.id)\n\n\
            stream Acked = Order as o\n    -> Ack where id == o.id as a\n    .within(10m)\n    .emit(acked: a.id)\n";
    // 120 orders over 40 shops, ten at each instant, 30 of them twice; an ack
    // for every third id, then an order again under each of those, the last
    // first; an order an hour later, which ends every window at once, and an
    // ack, which ends every wait and follows every average
    let t0 = 1_790_000_000_000i64;
    let order = |id: String, shop: usize, n: usize| {
        json!({"id": id, "shop": format!("s{shop}"), "amount": (n * 1_013 % 10_000) as f64 / 100.0}).to_string()
    };
    let mut messages: Vec<(&str, String, i64)> = (0..120)
        .map(|i| ("Order", order(format!("o{}", i % 90), i % 40, i), t0 + (i as i64 / 10) * 100))
        .collect();
    messages.extend((0..90).step_by(3).map(|i| ("Ack", json!({"id": format!("o{i}")}).to_string(), t0 + 30_000)));
    messages.extend((0..90).step_by(3).rev().zip(0..).map(|(i, n)| ("Order", order(format!("o{i}"), i % 40, 200 + i), t0 + 31_000 + n * 100)));
    messages.push(("Order", order("last".into(), 0, 0), t0 + 3_600_000));
    messages.push(("Ack", json!({"id": "none"}).to_string(), t0 + 3_600_000));

    // the ids of the alerts that each message from `from` on raises, sorted
    let ids = |program: &mut varpulis_engine::Program, from: usize, snapshots: &mut dyn FnMut(usize, &varpulis_engine::Program)| {
        let mut raised: Vec<Vec<String>> = Vec::new();
        for (seq, (event_type, payload, time)) in messages.iter().enumerate().skip(from) {
            snapshots(seq, program);
            let emits = program.feed_json_with_time(event_type, payload.as_bytes(), time_hint(Some(&time.to_string()), None)).unwrap();
            let mut of = AlertIds::at("VEJAS", seq as u64, Some(*time), "detect:shop");
            let mut ids: Vec<String> = emits.iter().map(|emit| of.next(&emit_subject(emit, "vx", "shop"), &emit.to_payload()).0).collect();
            ids.sort();
            raised.push(ids);
        }
        raised
    };
    let mut kept: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut keep = |seq: usize, program: &varpulis_engine::Program| {
        if [1, 57, 119, 131, 150, 180, 181].contains(&seq) {
            kept.push((seq, program.snapshot().unwrap()));
        }
    };
    let straight = ids(&mut varpulis_engine::Program::compile(RULES).unwrap(), 0, &mut keep);
    assert_eq!(straight[120].len(), 2, "an ack of an order placed twice: two alerts that say the same");
    assert_eq!((straight[180].len(), straight[181].len()), (40, 150), "every shop's window, then every average and every order not acked");
    let all: std::collections::HashSet<&String> = straight.iter().flatten().collect();
    assert_eq!(all.len(), straight.iter().flatten().count(), "no two alerts have one id");

    assert_eq!(kept.len(), 7);
    for (seq, snapshot) in &kept {
        let mut program = varpulis_engine::Program::compile(RULES).unwrap();
        program.restore(snapshot).unwrap();
        assert_eq!(ids(&mut program, *seq, &mut |_, _| {}), straight[*seq..], "from the snapshot before message {seq}");
    }
}

#[test]
fn a_sequence_is_judged_on_the_times_a_messages_headers_give() {
    const BURST: &str = "event Login:\n    user: str\n\nevent Fail:\n    user: str\n\n\
            stream Burst = Login as l\n    -> Fail where user == l.user as f\n    .within(1m)\n    .emit(user: f.user)\n";
    // a login then a fail of one user, with these headers: did they match?
    let pair = |login: &str, fail: &str, times: [Option<&str>; 2], source: Option<&str>| {
        let mut program = varpulis_engine::Program::compile(BURST).unwrap();
        let mut emits = Vec::new();
        for ((event_type, payload), time) in [("Login", login), ("Fail", fail)].into_iter().zip(times) {
            emits = program.feed_json_with_time(event_type, payload.as_bytes(), time_hint(time, source)).unwrap();
        }
        (!emits.is_empty(), program.losses())
    };
    let (t0, t30s, t2m, t5m) = (Some("1790000000000"), Some("1790000030000"), Some("1790000120000"), Some("1790000300000"));
    let bare = r#"{"user": "ana"}"#;
    // without headers, a payload with no time field is stamped on arrival
    assert!(pair(bare, bare, [None, None], None).0);
    // record times two minutes apart do not match, thirty seconds apart do
    assert!(!pair(bare, bare, [t0, t2m], None).0);
    assert!(pair(bare, bare, [t0, t30s], None).0);
    // the payload's @timestamp, ten seconds apart, comes before the record's
    // time, and after a time read from a field the operator named
    let stamped = |ms: i64| format!(r#"{{"user": "ana", "@timestamp": "{}"}}"#, at(ms).to_rfc3339());
    let (first, ten_s_later) = (stamped(0), stamped(10_000));
    assert!(pair(&first, &ten_s_later, [t0, t5m], None).0);
    assert!(!pair(&first, &ten_s_later, [t0, t5m], Some("field")).0);
    // a time field in no accepted form takes the record's time, unmarked,
    // and is counted apart
    let unreadable = r#"{"user": "ana", "timestamp": "yesterday"}"#;
    let (matched, losses) = pair(unreadable, unreadable, [t0, t30s], None);
    assert!(matched);
    assert_eq!((losses.times_unreadable_replaced, losses.times_unreadable), (2, 0));
    assert!(!pair(unreadable, unreadable, [t0, t2m], None).0);
}

use super::*;
use serde_json::json;

/// A call's answer, read as the agent reads it.
fn read_back(answer: String) -> Value {
    serde_json::from_str(&answer).unwrap()
}

#[test]
fn a_source_lists_the_subjects_it_can_publish_as_nats_patterns() {
    let root = std::env::temp_dir().join(format!("vejas-cgraph-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("connectors")).unwrap();
    let write = |name: &str, src: &str| fs::write(root.join("connectors").join(name), src).unwrap();
    write("open_hook.vjs", "driver \"http-in\"\nPORT = 8787\n");
    write("shop_hook.vjs", "driver \"http-in\"\nPORT = 8788\nALLOW = [\"shop\"]\n");
    write("tick.vjs", "driver \"timer\"\nSUBJECT = \"vx.ops.ping\"\nINTERVAL_SECS = 30\n");
    let graph = connector_graph(&root);
    let out = |name: &str| graph.iter().find(|c| c["name"] == name).unwrap()["subjects_out"].clone();
    assert_eq!(out("open_hook"), json!(["vx.>"]), "without ALLOW a webhook reaches any vx subject");
    assert_eq!(out("shop_hook"), json!(["vx.shop", "vx.shop.>"]), "an ALLOW entry allows itself and below");
    assert_eq!(out("tick"), json!(["vx.ops.ping"]));
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn an_approval_writes_a_file_whole_beside_it_then_over_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let root = std::env::temp_dir().join(format!("vejas-whole-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let path = root.join("route.vjs");
    fs::write(&path, "LEVEL = 1\n").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
    let before = fs::metadata(&path).unwrap().ino();
    write_whole(&path, "LEVEL = 2\n").unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "LEVEL = 2\n");
    let meta = fs::metadata(&path).unwrap();
    assert_ne!(meta.ino(), before, "a new file renamed over the old one, never the old one rewritten in place");
    assert_eq!(meta.permissions().mode() & 0o777, 0o640, "the file keeps its permissions");
    let left: Vec<_> = fs::read_dir(&root).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(left, vec![std::ffi::OsString::from("route.vjs")], "nothing is left beside it");
    // a link stays a link: the file it leads to is written, beside itself
    fs::create_dir_all(root.join("flows")).unwrap();
    fs::create_dir_all(root.join("lib")).unwrap();
    fs::write(root.join("lib/real.vjs"), "LEVEL = 1\n").unwrap();
    std::os::unix::fs::symlink("../lib/real.vjs", root.join("flows/linked.vjs")).unwrap();
    write_whole(&root.join("flows/linked.vjs"), "LEVEL = 2\n").unwrap();
    assert!(fs::symlink_metadata(root.join("flows/linked.vjs")).unwrap().file_type().is_symlink(), "the link is a link");
    assert_eq!(fs::read_to_string(root.join("lib/real.vjs")).unwrap(), "LEVEL = 2\n", "the file it leads to holds the text");
    let beside: Vec<_> = fs::read_dir(root.join("lib")).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(beside, vec![std::ffi::OsString::from("real.vjs")], "nothing is left beside the file");
    // a folder that takes no file: the file itself is written, a shorter text whole
    let real = root.join("lib/real.vjs");
    let allow = |path: &Path, mode: u32| fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    allow(&root.join("lib"), 0o555);
    write_whole(&real, "L = 3\n").unwrap();
    assert_eq!(fs::read_to_string(&real).unwrap(), "L = 3\n");
    allow(&root.join("lib"), 0o755);
    // a file that may not be written is left as it is (root may write any)
    allow(&real, 0o444);
    if fs::OpenOptions::new().write(true).open(&real).is_err() {
        assert!(write_whole(&real, "L = 4\n").is_err());
        assert_eq!(fs::read_to_string(&real).unwrap(), "L = 3\n");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn an_api_request_reads_its_query_and_its_path_decoded() {
    let q = parse_query("/api/x?now=2026-03-01T10%3A00%3A00.000Z&q=caf%C3%A9+au+lait&a%20b=1&plus=%2B&ask=what?&&flag");
    assert_eq!(q["now"], "2026-03-01T10:00:00.000Z", "%3A is a colon");
    assert_eq!(q["q"], "café au lait", "+ is a space, %C3%A9 the UTF-8 of é");
    assert_eq!(q["a b"], "1", "a name is decoded as its value is");
    assert_eq!(q["plus"], "+", "%2B is a plus");
    assert_eq!(q["ask"], "what?", "a ? after the first one stays in its value");
    assert_eq!(q["flag"], "", "a name without = has an empty value");
    assert_eq!(parse_query("/api/x"), json!({}));

    let root = std::env::temp_dir().join(format!("vejas-api-decoded-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("flows")).unwrap();
    fs::write(
        root.join("flows").join("get_order.vjs"),
        "# flow: get_order\napi \"GET /orders/{id}\"\nrespond 200, {id: id}\n",
    )
    .unwrap();
    let (_, params, path, _, _) = match_api_route(&root, "GET", "orders/a%20b%2Fc").unwrap().unwrap();
    assert_eq!(path, "/orders/a%20b%2Fc", "a parameter is recorded as it came");
    assert_eq!(params, vec![("id".to_string(), "a b/c".to_string())], "an encoded / stays inside its parameter");
    assert!(match_api_route(&root, "GET", "%6Frders/1").unwrap().is_some(), "a literal segment is matched decoded");
    assert!(match_api_route(&root, "GET", "orders/a/c").unwrap().is_none(), "a / as sent separates segments");
    fs::write(
        root.join("flows").join("reset.vjs"),
        "# flow: reset\napi \"GET /reset/{token}/{user}/{apiKey}\"\nrespond 200, {user: user}\n",
    )
    .unwrap();
    let (_, params, path, _, _) = match_api_route(&root, "GET", "reset//t%2F1/a%40b/k-2/").unwrap().unwrap();
    assert_eq!(params[0], ("token".to_string(), "t/1".to_string()), "the flow reads the parameter as sent");
    assert_eq!(path, "/reset//<masked>/a%40b/<masked>/", "the record keeps no credential's parameter");
    fs::write(
        root.join("flows").join("config.vjs"),
        "# flow: config\napi \"PUT /config/{name}/{value}\"\nrespond 200, {}\n",
    )
    .unwrap();
    let (_, params, path, _, _) = match_api_route(&root, "PUT", "config/DB_PASSWORD/tok-made-up-77").unwrap().unwrap();
    assert_eq!((params[1].1.as_str(), path.as_str()), ("tok-made-up-77", "/config/DB_PASSWORD/<masked>"));
    let (_, _, path, _, _) = match_api_route(&root, "PUT", "config/colour/blue").unwrap().unwrap();
    assert_eq!(path, "/config/colour/blue");
    let _ = fs::remove_dir_all(&root);
}

// NOTE: TRACES is process-global and tests run in parallel — every test
// must use its own unique flow name.

#[test]
fn replay_literal_diffs_on_traced_events() {
    let root = std::env::temp_dir().join(format!("vejas-replay-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(
        root.join("flows").join("replay_probe.vjs"),
        "source \"vx.rp.test\"\nTH = 500\nif amount > TH:\n  emit \"vx.out\", {a: amount}\nend\n",
    )
    .unwrap();
    record_trace("flow:replay_probe", "vx.rp.test", true, None, vec!["vx.out".into()], "{}".into(), Some(processed(json!({"amount": 700}))), None, None);
    record_trace("flow:replay_probe", "vx.rp.test", true, None, vec![], "{}".into(), Some(processed(json!({"amount": 300}))), None, None);
    let diff = read_back(replay_literal(&root, "flows/replay_probe.vjs", "TH", None, &json!(200), 20).unwrap());
    assert_eq!(diff["events"], 2);
    // 700 emitted before and after; 300 emits only after the change
    assert_eq!(diff["changed"], 1);
    let changed: Vec<&Value> = diff["results"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["changed"] == true)
        .collect();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0]["before"]["emits"].as_array().unwrap().len(), 0);
    assert_eq!(changed[0]["after"]["emits"].as_array().unwrap().len(), 1);
    // nothing was written: the file still holds the original threshold
    let src = std::fs::read_to_string(root.join("flows").join("replay_probe.vjs")).unwrap();
    assert!(src.contains("TH = 500"));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn an_api_flow_takes_its_body_as_sent() {
    assert_eq!(api_event(b"", false), Ok(Value::Null));
    assert_eq!(api_event(b" \n", false), Ok(Value::Null));
    assert_eq!(api_event(b"[1,2]", false), Ok(json!([1, 2])));
    assert_eq!(api_event(b"\"x\"", false), Ok(json!("x")));
    let e = api_event(b"a=1&b=2", false).unwrap_err();
    assert!(e.starts_with("the request's body is not JSON: "), "{e}");
    // a flow that reads `unreadable` takes it
    let got = api_event(b"a=1&b=2", true).unwrap();
    assert_eq!((&got["unreadable"]["text"], &got["unreadable"]["base64"]), (&json!("a=1&b=2"), &Value::Null));
    assert!(got["unreadable"]["error"].as_str().is_some_and(|e| !e.is_empty()));
    // bytes that are not UTF-8 come in base64, and only so
    let got = api_event(&[0xff, 0xfe], true).unwrap();
    assert_eq!((&got["unreadable"]["base64"], &got["unreadable"]["text"]), (&json!("//4="), &Value::Null));
    // nor are UTF-16's, whose NULs are UTF-8 all the same
    let got = api_event(b"p\0w\0=\0x\0", true).unwrap();
    assert_eq!((&got["unreadable"]["base64"], &got["unreadable"]["text"]), (&json!("cAB3AD0AeAA="), &Value::Null));
}

#[test]
fn an_api_flow_sees_no_header_that_carries_a_credential() {
    let credentials = [
        "Authorization", "Authentication", "Proxy-Authorization", "Cookie", "Cookie2", "X-Api-Key", "X-Amzn-Oidc-Accesstoken",
        "X-Amzn-Oidc-Data", "Cf-Access-Jwt-Assertion", "X-Goog-Iap-Jwt-Assertion", "Ocp-Apim-Subscription-Key", "X-Functions-Key",
        "X-Access-Key", "X-CSRFToken", "X-Session-Id", "X-AuthToken", "X-AccessToken", "X-RefreshToken", "X-SessionToken",
        "X-Hub-Signature-256", "X-Shopify-Hmac-Sha256",
    ];
    let mut headers: Vec<(String, String)> = credentials.iter().map(|name| (name.to_string(), "cred-HDR".to_string())).collect();
    let others = [("Content-Type", "application/json"), ("X-Request-ID", "rq-1"), ("X-Github-Event", "push"), ("X-Tenant", "t1"), ("Accept", "a"), ("accept", "b")];
    headers.extend(others.map(|(name, value)| (name.to_string(), value.to_string())));
    let prog = vjs::parse("# flow: hook\napi \"POST /hook\"\nAPI_HEADERS = [\"X-Github-Event\"]\nrespond 200, {}\n").unwrap();
    assert_eq!(api_headers_wanted(&prog), ["X-Github-Event"]);
    // each credential asked for too: withheld all the same
    let mut wanted = api_headers_wanted(&prog);
    wanted.extend(credentials.iter().map(|name| name.to_ascii_lowercase()));
    // camelCase that tells in the flow's spelling only
    let camel = [("x-mfacode".to_string(), "cred-HDR".to_string())];
    let (seen_camel, withheld_camel) = request_headers(&camel, &["X-MfaCode".into()]);
    assert_eq!((seen_camel, withheld_camel), (json!({}), vec!["x-mfacode".to_string()]));
    let (seen, withheld) = request_headers(&headers, &wanted);
    assert_eq!(seen, json!({"content-type": "application/json", "x-request-id": "rq-1", "x-github-event": "push", "accept": "a, b"}));
    assert_eq!(withheld.len(), credentials.len());
    // unasked, only those that say what the request is
    assert_eq!(request_headers(&headers, &[]).0, json!({"content-type": "application/json", "x-request-id": "rq-1", "accept": "a, b"}));
    // whatever their case, and whichever part names the credential
    for name in [
        "X-PassWord", "X-PassWd", "X-Db-PassWord", "x-pin", "X-Mfa-Code", "X-MfaCode", "X-Totp", "Dpop", "X-Passphrase", "X-Bearer",
        "X-Auth-Code", "x-authcode", "X-Auth-Hash", "x-auth-nonce", "X-Idempotency-Secret", "X-Auth-Request-Access-Token",
    ] {
        assert!(header_carries_credential(name), "{name}");
    }
    // the name of a key, a key that names an event or a route, a dedupe
    // key, who a proxy says the caller is
    for name in [
        "X-Key-Id", "X-Signing-Key-Name", "X-Event-Key", "X-Routing-Key", "I-Twilio-Idempotency-Token", "X-Idempotency-Key",
        "X-IdempotencyKey", "Idempotency-Key", "X-Authenticated-User-Email", "Cf-Access-Authenticated-User-Email",
        "X-Auth-Request-User", "X-Auth-Request-Email", "X-Author", "X-Github-Event",
    ] {
        assert!(!header_carries_credential(name), "{name}");
    }
    // two spellings of one name, one of which reads as a credential
    let twice = [("X-MfaCode".to_string(), "mfa-camel".to_string()), ("x-mfacode".to_string(), "mfa-lower".to_string())];
    assert_eq!(request_headers(&twice, &["x-mfacode".into()]), (json!({}), vec!["x-mfacode".to_string()]));
    let lower = [("x-mfacode".to_string(), "mfa-lower".to_string())];
    assert_eq!(request_headers(&lower, &["x-mfacode".into(), "X-MfaCode".into()]).0, json!({}));
    // the record masks what the flow named, and says what it was not given
    let request = json!({"method": "POST", "headers": seen});
    let recorded = request_recorded(&request, &withheld);
    assert_eq!(recorded["headers"]["x-github-event"], record::MASKED);
    assert_eq!((&recorded["headers"]["x-request-id"], &recorded["headers"]["accept"]), (&json!("rq-1"), &json!("a, b")));
    assert!(recorded["headers"].get("x-functions-key").is_none());
    assert!(recorded["withheld_headers"].as_array().unwrap().contains(&json!("x-functions-key")));
    assert!(request_recorded(&request, &[]).get("withheld_headers").is_none());
    assert_eq!(request["headers"]["x-github-event"], "push", "the flow gets it as sent");
}

#[test]
fn a_replay_leaves_out_the_events_whose_calls_are_not_recorded() {
    let root = std::env::temp_dir().join(format!("vejas-replay-calls-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::create_dir_all(root.join("services")).unwrap();
    std::fs::write(
        root.join("services").join("get_limit.vjs"),
        "driver \"http-rpc\"\nURL = \"http://127.0.0.1:9/limits/{id}\"\n",
    )
    .unwrap();
    std::fs::write(
        root.join("flows").join("replay_calls.vjs"),
        "source \"vx.rc.test\"\nLIMIT = 100\no = invoke get_limit(id: event.id)\nif o.body.n > LIMIT:\n  emit \"vx.out\", {n: o.body.n}\nend\n",
    )
    .unwrap();
    record_trace("flow:replay_calls", "vx.rc.test", true, None, vec![], "{}".into(), Some(processed(json!({"id": "A"}))), None, None);
    record_trace("flow:replay_calls", "vx.rc.test", true, None, vec![], "{}".into(), Some(processed(json!({"id": "B"}))), None, None);
    let diff = read_back(replay_literal(&root, "flows/replay_calls.vjs", "LIMIT", None, &json!(10), 20).unwrap());
    // two refusals of the same call do not read as "unchanged"
    assert_eq!((&diff["events"], &diff["changed"], &diff["not_recorded"]), (&json!(2), &json!(0), &json!(2)), "{diff}");
    assert_eq!(diff["results"][0]["before"]["not_recorded"], "get_limit(id: \"B\")");
    // a candidate that calls with other arguments changes what the event does
    std::fs::write(
        root.join("flows").join("replay_args.vjs"),
        "source \"vx.ra.test\"\nPREFIX = \"\"\no = invoke get_limit(id: f\"{PREFIX}{event.id}\")\nemit \"vx.out\", {n: o.body.n}\n",
    )
    .unwrap();
    record_trace("flow:replay_args", "vx.ra.test", true, None, vec![], "{}".into(), Some(processed(json!({"id": "A"}))), None, None);
    let diff = read_back(replay_literal(&root, "flows/replay_args.vjs", "PREFIX", None, &json!("X-"), 20).unwrap());
    assert_eq!((&diff["events"], &diff["changed"], &diff["not_recorded"]), (&json!(1), &json!(1), &json!(0)), "{diff}");
    // and one that fails before its call, or calls another service
    let call = |c: &str| json!({"emits": [], "error": "e", "not_recorded": c});
    let failed = json!({"emits": [], "error": "get_limit: the argument idd appears nowhere in its URL"});
    assert_eq!(compared(&call("get_limit(id: \"A\")"), &call("get_limit(id: \"A\")")), None);
    assert_eq!(compared(&call("get_limit(id: \"A\")"), &failed), Some(true));
    assert_eq!(compared(&failed, &call("get_limit(id: \"A\")")), Some(true));
    assert_eq!(compared(&call("get_limit(id: \"A\")"), &call("get_cap(id: \"A\")")), Some(true));
    // runs that call nothing are compared as before
    assert_eq!(compared(&json!({"emits": []}), &json!({"emits": [1]})), Some(true));
    assert_eq!(compared(&json!({"emits": []}), &json!({"emits": []})), Some(false));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn two_runs_that_fail_tell_no_change() {
    let failed = |error: &str| json!({"emits": [], "error": error});
    let ran = json!({"emits": [], "error": null});
    assert_eq!(compared(&failed("cannot compare null with 50"), &failed("cannot compare null with 60")), Some(false));
    assert_eq!(compared(&ran, &failed("cannot compare null with 60")), Some(true));
    assert_eq!(compared(&failed("cannot compare null with 50"), &ran), Some(true));
}

#[test]
fn a_script_belongs_to_the_project_that_holds_its_folder() {
    let root = std::env::temp_dir().join(format!("vejas-project-{}", std::process::id()));
    for dir in ["flows", "services", "packages/billing/flows"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    let root = root.canonicalize().unwrap();
    for script in ["flows/a.vjs", "services/b.vjs", "packages/billing/flows/c.vjs"] {
        std::fs::write(root.join(script), "").unwrap();
        assert_eq!(project_of(&root.join(script)), root, "{script}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn a_command_reads_a_path_as_it_is_written_before_its_links() {
    use std::os::unix::fs::symlink;
    // under the folder the test runs in, so that a relative path names it too
    let held = format!("target/links-{}", std::process::id());
    let _ = fs::remove_dir_all(&held);
    for dir in ["proj/flows", "proj/packages/acme/flows", "proj/packages/other/flows", "vendor/shared/flows", "vendor/lib"] {
        fs::create_dir_all(format!("{held}/{dir}")).unwrap();
    }
    let top = Path::new(&held).canonicalize().unwrap();
    let proj = top.join("proj");
    for file in ["proj/packages/acme/flows/a.vjs", "proj/packages/other/flows/o.vjs", "vendor/shared/flows/a.vjs", "vendor/lib/e.vjs"] {
        fs::write(top.join(file), "").unwrap();
    }
    symlink("../../vendor/shared", proj.join("packages/shared")).unwrap();
    symlink(top.join("vendor/lib/e.vjs"), proj.join("packages/acme/flows/e.vjs")).unwrap();
    symlink("../packages/other/flows/o.vjs", proj.join("flows/l.vjs")).unwrap();
    symlink("proj", top.join("plink")).unwrap();
    let plink = top.join("plink");

    let read = |root: Option<&Path>, path: &Path| {
        let project = project_in(root, path)?;
        let pkg = pkg_of_path(&project, path);
        Some((project, pkg))
    };
    let in_proj = |pkg: &str| Some((proj.clone(), pkg.to_string()));
    let relative = PathBuf::from(&held).join("proj");
    for root in [None, Some(proj.as_path()), Some(relative.as_path())] {
        for (file, pkg) in [
            ("packages/shared/flows/a.vjs", "shared"),
            ("packages/acme/flows/e.vjs", "acme"),
            ("flows/l.vjs", "default"),
            ("packages/acme/flows/a.vjs", "acme"),
            // after a link, `..` leads elsewhere than its text says
            ("packages/acme/../other/flows/o.vjs", "other"),
        ] {
            for path in [proj.join(file), relative.join(file)] {
                let (project, got) = read(root, &path).unwrap();
                assert_eq!((project.canonicalize().unwrap(), got.as_str()), (proj.clone(), pkg), "{root:?} {path:?}");
            }
        }
        assert_eq!(read(root, &proj.join("packages/shared/../lib/e.vjs")), None, "{root:?}");
    }
    // a root that is itself a link, written by its link or by where it leads
    for root in [plink.as_path(), proj.as_path()] {
        assert_eq!(read(Some(root), &proj.join("packages/acme/flows/a.vjs")), in_proj("acme"));
        let linked = read(Some(root), &plink.join("packages/shared/flows/a.vjs")).unwrap();
        assert_eq!((linked.0.canonicalize().unwrap(), linked.1.as_str()), (proj.clone(), "shared"));
    }
    // a package folder that is taken for the root holds no unit's file of its own
    let acme = proj.join("packages/acme");
    assert_eq!(read(None, &acme.join("flows/a.vjs")), in_proj("acme"));
    // a root that is set and holds the file as a unit's file does is the project
    let shop = top.join("packages/shop");
    fs::create_dir_all(shop.join("flows")).unwrap();
    fs::write(shop.join("flows/s.vjs"), "").unwrap();
    assert_eq!(read(Some(&shop), &shop.join("flows/s.vjs")), Some((shop.clone(), "default".to_string())));
    // a path from the root, as the runtime's own callers give one
    assert_eq!(pkg_of_path(&proj, Path::new("packages/acme/flows/a.vjs")), "acme");
    assert_eq!(pkg_of_path(&relative, &relative.join("packages/shared/flows/a.vjs")), "shared");
    fs::remove_dir_all(held).unwrap();
}

#[test]
fn provision_renders_checks_and_guards() {
    let root = std::env::temp_dir().join(format!("vejas-prov-{}", std::process::id()));
    let t = root.join("templates").join("demo");
    std::fs::create_dir_all(t.join("connectors")).unwrap();
    std::fs::write(t.join("package.vjs"), "ENABLED = true\nEXPORTS = []\n").unwrap();
    std::fs::write(
        t.join("connectors").join("hb.vjs"),
        "# connector: hb\ndriver \"timer\"\nSUBJECT = \"vx.${tenant_slug}.ping\"\nINTERVAL_SECS = 300\nPAYLOAD = {origin: \"${origin}\"}\n",
    )
    .unwrap();
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let mut params = serde_json::Map::new();
    params.insert("origin".into(), json!("acme"));
    let out = provision(&registry, &root, "demo", "acme_it", &params, false, "test").unwrap();
    assert_eq!(out["ok"], true);
    let rendered =
        std::fs::read_to_string(root.join("packages/acme_it/connectors/hb.vjs")).unwrap();
    assert!(rendered.contains("vx.acme_it.ping"));
    assert!(rendered.contains("\"acme\""));
    // create-only by default; force overwrites
    assert!(provision(&registry, &root, "demo", "acme_it", &params, false, "test")
        .unwrap_err()
        .1
        .contains("already exists"));
    assert!(provision(&registry, &root, "demo", "acme_it", &params, true, "test").is_ok());
    // missing param -> loud refusal, nothing written
    let empty = serde_json::Map::new();
    assert!(provision(&registry, &root, "demo", "fresh_t", &empty, false, "test")
        .unwrap_err()
        .1
        .contains("missing param"));
    assert!(!root.join("packages/fresh_t").exists());
    // injection guard: a value that could escape a string literal is refused
    let mut evil = serde_json::Map::new();
    evil.insert("origin".into(), json!("x\"\nCMD = \"rm -rf /\""));
    assert!(provision(&registry, &root, "demo", "evil_t", &evil, false, "test")
        .unwrap_err()
        .1
        .contains("forbidden characters"));
    // slug and template names are pinned
    assert!(provision(&registry, &root, "demo", "../oops", &params, false, "test").is_err());
    assert!(provision(&registry, &root, "../etc", "okslug", &params, false, "test").is_err());
    // what a stop leaves before the folder takes the package's name: no unit
    // is read from it, and the next request makes the package whole
    let left = aside(&root, "cut_t");
    std::fs::create_dir_all(left.join("connectors")).unwrap();
    std::fs::write(left.join("connectors/half.vjs"), "driver \"timer\"\n").unwrap();
    assert!(scan_all(&root).iter().all(|unit| !unit.path.starts_with(&left)));
    assert!(connector_manifest_paths(&root).iter().all(|path| !path.starts_with(&left)));
    assert!(provision(&registry, &root, "demo", "cut_t", &params, false, "test").is_ok());
    assert!(!left.exists() && !root.join("packages/cut_t/connectors/half.vjs").exists());
    assert!(root.join("packages/cut_t/connectors/hb.vjs").is_file());
    let _ = std::fs::remove_dir_all(&root);
}

/// A project of these files.
fn project_of_files(name: &str, files: &[(&str, &str)]) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    for (file, src) in files {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
    }
    root
}

#[test]
fn a_connector_of_the_graph_has_the_name_of_its_unit_and_its_file() {
    let out = "driver \"http-out\"\nURL = \"http://x\"\nSUBJECT = \"vx.o\"\n";
    let root = project_of_files(
        "graph-names",
        &[("connectors/out.vjs", out), ("packages/acme/connectors/out.vjs", out), ("packages/globex/connectors/out.vjs", out), ("packages/default/connectors/out.vjs", out)],
    );
    let mut given: Vec<(String, String)> = connector_graph(&root)
        .iter()
        .map(|c| (c["name"].as_str().unwrap().to_string(), c["file"].as_str().unwrap().to_string()))
        .collect();
    given.sort();
    let wanted = [
        ("acme:out", "packages/acme/connectors/out.vjs"),
        ("globex:out", "packages/globex/connectors/out.vjs"),
        ("out", "connectors/out.vjs"),
    ];
    assert_eq!(given, wanted.map(|(name, file)| (name.to_string(), file.to_string())));
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn one_name_is_one_unit() {
    let flow = "source \"vx.a\"\nemit \"vx.b\", {n: 1}\n";
    let root = project_of_files(
        "one-name",
        &[("flows/route.vjs", flow), ("packages/default/flows/route.vjs", flow), ("flows/acme:x.vjs", flow), ("packages/acme/flows/x.vjs", flow)],
    );
    let not_running = packages_not_running(&root);
    assert_eq!(
        not_running.get(&root.join("packages/default")),
        Some(&Err("packages/default: its units would have the names of the root's; rename the folder".to_string()))
    );
    let units = scan_packages(&root, &not_running);
    assert_eq!(units.iter().filter(|u| u.name == "flow:route").count(), 1);
    let refused = unloaded(&units, &not_running);
    assert!(!refused.contains_key("flow:route"), "{refused:?}");
    assert_eq!(
        refused.get("flow:acme:x").map(String::as_str),
        Some("not loaded: flows/acme:x.vjs and packages/acme/flows/x.vjs both give this name; rename one of the files")
    );
    // the units of the refused package are said, under names of their own
    assert_eq!(
        refused.get("flow:packages/default:route").map(String::as_str),
        Some("packages/default: its units would have the names of the root's; rename the folder")
    );
    assert_eq!(refused.len(), 2, "{refused:?}");
    // and no door writes there
    let path = guard_path(&root, "packages/default/flows/new.vjs").unwrap();
    let registry: Registry = Arc::default();
    let why = write_file(&registry, &root, &path, flow, None, "test").map_err(|refused| (refused.0, refused.1));
    assert_eq!(why, Err((400, "no package is called default: it is the name of the root".to_string())));
    assert!(!path.exists());
    let _ = fs::remove_dir_all(&root);
}

/// A template goes over the package it made before: a file is not checked
/// against those that it comes to replace.
#[test]
fn a_template_that_changes_a_service_goes_over_its_package() {
    let root = std::env::temp_dir().join(format!("vejas-prov-over-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let (template, package) = (root.join("templates/t"), root.join("packages/acme"));
    let write = |dir: &Path, asks: &str, args: &str| {
        for (file, src) in [
            ("services/quote.vjs", format!("driver \"http-rpc\"\nURL = \"http://quotes/{asks}\"\n")),
            ("flows/ask.vjs", format!("source \"vx.ask\"\no = invoke quote({args})\nemit \"vx.quoted\", o\n")),
        ] {
            let path = dir.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, src).unwrap();
        }
    };
    let made = || rendered(&root, &template, &package, "acme", &serde_json::Map::new()).map(|files| files.len());
    write(&template, "{id}", "id: 1");
    assert_eq!(made(), Ok(2));
    write(&package, "{id}", "id: 1");
    write(&template, "{id}/{shop}", "id: 1, shop: 2");
    assert_eq!(made(), Ok(2));
    // what a file says by itself is looked at all the same
    write(&template, "{id}", "id: ");
    assert!(made().unwrap_err().starts_with("flows/ask.vjs: "));
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn guard_path_accepts_absolute_only_under_root() {
    // Real temp root — the symlink defense resolves paths, so it needs real
    // files, not a string-only fake root.
    let root = std::env::temp_dir().join(format!("vejas-gp-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(root.join("flows").join("x.vjs"), "source \"vx.a\"\n").unwrap();

    // legit file, relative and absolute-under-root (panel round-trip)
    assert!(guard_path(&root, "flows/x.vjs").is_some());
    assert!(guard_path(&root, root.join("flows/x.vjs").to_str().unwrap()).is_some());
    // a not-yet-existing file under an allowed dir (a write) is allowed
    assert!(guard_path(&root, "flows/new.vjs").is_some());
    // whatever way it is written, a file has one path
    for written in ["flows/x.vjs", "./flows//x.vjs", "flows/./x.vjs", &format!("{}//flows/./x.vjs", root.display())] {
        let path = guard_path(&root, written).unwrap();
        assert_eq!(path.to_str(), root.join("flows/x.vjs").to_str(), "{written}");
    }
    // string escapes still rejected
    assert!(guard_path(&root, "/etc/passwd").is_none());
    // a folder's name is a whole component, not a prefix
    for beside in ["flows_old/a.vjs", "services.json", "connectors-prod.json", "packagesx/p/package.vjs", "flows"] {
        assert!(guard_path(&root, beside).is_none(), "{beside}");
    }
    std::fs::create_dir_all(root.join("packages/p/services")).unwrap();
    assert!(guard_path(&root, "packages/p/services/s.vjs").is_some());
    assert!(guard_path(&root, "flows/../secrets.json").is_none());

    // F1: a symlink that ESCAPES root is rejected (arbitrary read/write hole)
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = std::env::temp_dir().join(format!("vejas-gp-out-{}", std::process::id()));
        std::fs::write(&outside, "SECRET").unwrap();
        symlink(&outside, root.join("flows").join("evil.vjs")).unwrap();
        assert!(
            guard_path(&root, "flows/evil.vjs").is_none(),
            "a symlink escaping root must be refused (F1)"
        );
        // a symlink that stays WITHIN root is harmless and allowed
        symlink(root.join("flows").join("x.vjs"), root.join("flows").join("inner.vjs")).unwrap();
        assert!(guard_path(&root, "flows/inner.vjs").is_some());
        let _ = std::fs::remove_file(&outside);
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn write_gate_classifies_methods() {
    use tiny_http::Method;
    // reads stay open …
    assert!(is_read_method(&Method::Get));
    assert!(is_read_method(&Method::Head));
    // … every other verb is a mutation → gated (Finding A: not just POST).
    assert!(!is_read_method(&Method::Post));
    assert!(!is_read_method(&Method::Put));
    assert!(!is_read_method(&Method::Patch));
    assert!(!is_read_method(&Method::Delete));
}

#[test]
fn flow_emits_detects_bus_writers() {
    // Finding A (volet-2) + A'/A'': a read-method /api flow that writes the bus
    // — directly (emit) or via a service invoke — must be gated; a pure
    // respond-only read is not.
    let root = std::env::temp_dir().join(format!("vejas-emits-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    let w = |name: &str, body: &str| std::fs::write(root.join("flows").join(name), body).unwrap();
    w("audit.vjs", "api \"GET /thing\"\nemit \"vx.audit.read\", {who: \"x\"}\nrespond 200, {ok: true}\n");
    w("read.vjs", "api \"GET /thing\"\nrespond 200, {ok: true}\n");
    // A': a DYNAMIC subject (lowercase local, invisible to emit_subjects).
    w("dyn.vjs", "api \"GET /thing\"\ns = \"vx.leak\"\nemit s, {x: 1}\nrespond 200, {ok: true}\n");
    // A'': invoke of a service (which may emit) — statement-level, in a respond
    // arg, and nested in a dict value. All are invisible to emit_subjects, yet
    // all can write the bus.
    w("inv_stmt.vjs", "api \"GET /thing\"\ninvoke notify(m: 1)\nrespond 200, {ok: true}\n");
    w("inv_respond.vjs", "api \"GET /thing\"\nrespond 200, invoke notify(m: 1)\n");
    w("inv_nested.vjs", "api \"GET /thing\"\nx = {a: invoke notify(m: 1)}\nrespond 200, {ok: true}\n");

    // what a read-method route is gated on (`serve_http`)
    let flow_writes_bus = |root: &Path, file: &str| {
        guard_path(root, file)
            .and_then(|path| versions::running(root, &path).ok())
            .is_some_and(|flow| flow.prog.as_ref().is_ok_and(|prog| prog.writes_bus()))
    };
    assert!(flow_writes_bus(&root, "flows/audit.vjs"), "a literal emit writes the bus");
    assert!(!flow_writes_bus(&root, "flows/read.vjs"), "a respond-only flow is a pure read");
    // the dynamic-subject emitter has an EMPTY emit_subjects yet MUST gate (A')
    let dyn_prog = vjs::parse(&std::fs::read_to_string(root.join("flows").join("dyn.vjs")).unwrap()).unwrap();
    assert!(dyn_prog.emit_subjects.is_empty(), "dynamic subject is invisible to emit_subjects");
    assert!(flow_writes_bus(&root, "flows/dyn.vjs"), "a dynamic-subject emit still writes the bus (A')");
    // invoke in any position writes the bus (A''), and prog.invokes names it.
    assert!(flow_writes_bus(&root, "flows/inv_stmt.vjs"), "a statement invoke can emit (A'')");
    assert!(flow_writes_bus(&root, "flows/inv_respond.vjs"), "an invoke in a respond arg can emit (A'')");
    let nested = vjs::parse(&std::fs::read_to_string(root.join("flows").join("inv_nested.vjs")).unwrap()).unwrap();
    assert_eq!(nested.invokes, ["notify"], "a nested invoke is listed");
    assert!(flow_writes_bus(&root, "flows/inv_nested.vjs"), "an invoke nested in a value can emit (A'')");
    // a path escaping root resolves to no flow → treated as non-emitting (the
    // top-level method gate and guard_path already bar it from running).
    assert!(!flow_writes_bus(&root, "/etc/passwd"));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn surface_includes_connector_manifests() {
    let root = std::env::temp_dir().join(format!("vejas-surf-{}", std::process::id()));
    std::fs::create_dir_all(root.join("connectors")).unwrap();
    std::fs::write(
        root.join("connectors").join("surf_probe.vjs"),
        "# connector: surf_probe\ndriver \"timer\"\nSUBJECT = \"vx.surf.probe\"\nINTERVAL_SECS = 30\n",
    )
    .unwrap();
    let v = surface_json(&root).unwrap();
    let entries: Vec<&Value> = v
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["file"].as_str().unwrap_or("").ends_with("surf_probe.vjs"))
        .collect();
    assert_eq!(entries.len(), 2, "SUBJECT + INTERVAL_SECS");
    for e in &entries {
        assert_eq!(e["connector"], true);
        assert_eq!(e["driver"], "timer");
        assert_eq!(e["driver_kind"], "source:interval");
    }
    assert!(entries.iter().any(|e| e["name"] == "SUBJECT"));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_replay_sends_letters_back_in_the_order_their_events_came() {
    // the message 41 died after a replay, 30 and 12 once each, and an emit's
    // letter names no message
    let letters = vec![(Some(41), 9), (None, 8), (Some(12), 7), (Some(30), 6), (None, 5)];
    let order = in_bus_order(letters);
    assert_eq!(order, vec![7, 6, 9, 5, 8]);
}

#[test]
fn what_pages_and_agents_are_shown_of_the_bus_is_masked() {
    crate::secrets::hand_out("hooks-s3cr3t-T0K3N-7f1");
    record_trace_full(
        "connector:mask_probe",
        "vx.mask.out",
        false,
        Some("POST https://hooks.example/hooks-s3cr3t-T0K3N-7f1 failed: 500".into()),
        vec![],
        r#"{"id":7,"password":"hunter2","header":{"name":"Authorization","value":"Bearer abc"}}"#.into(),
        Some(processed(json!({"id": 7, "password": "hunter2"}))),
        Some(r#"{"echo":"hooks-s3cr3t-T0K3N-7f1"}"#.into()),
        None,
        Some(bus::Delivery { delivered: 2, number: 2, stream_seq: 41, replay_of: None, stored: None, replay_stored: None, more: 0 }),
    );
    let out = events_json(Some("connector:mask_probe"));
    for leak in ["hunter2", "Bearer abc", "hooks-s3cr3t-T0K3N-7f1"] {
        assert!(!out.contains(leak), "{leak} in {out}");
    }
    let v: Value = serde_json::from_str(&out).unwrap();
    let hop = &v["events"][0];
    assert!(hop["preview"].as_str().unwrap().contains(r#""id":7"#), "{hop}");
    assert!(hop["error"].as_str().unwrap().starts_with("POST https://hooks.example/"), "{hop}");
    // what a page finds an event by stays as it was
    assert_eq!(hop["flow"], "connector:mask_probe");
    assert_eq!(hop["subject"], "vx.mask.out");
    assert_eq!((hop["stream_seq"].as_u64(), hop["attempt"].as_u64()), (Some(41), Some(2)));

    // a dead letter: its payload and its error; its sequence and unit stay
    let letters = as_shown(json!({"dead_letters": [{
        "seq": 12, "unit": "flow:orders", "original_seq": 40, "attempts": 5,
        "original_subject": "vx.orders",
        "payload": r#"{"order":1,"api_key":"k-123456","note":"hooks-s3cr3t-T0K3N-7f1"}"#,
        "last_error": "refused: hooks-s3cr3t-T0K3N-7f1",
    }]}));
    let shown = letters.to_string();
    for leak in ["k-123456", "hooks-s3cr3t-T0K3N-7f1"] {
        assert!(!shown.contains(leak), "{leak} in {shown}");
    }
    let letter = &letters["dead_letters"][0];
    assert_eq!((letter["seq"].as_u64(), letter["original_seq"].as_u64()), (Some(12), Some(40)));
    assert_eq!(letter["unit"], "flow:orders");
    assert!(letter["payload"].as_str().unwrap().contains(r#""order":1"#), "{letter}");

    // what a dead letter kept beside its payload (ADR-0042): a header
    // whose value a secret store handed out, one named as a credential,
    // one in camelCase, one a payload's key masks do not know
    let carried = json!({
        "key": "k-1",
        "headers": {
            "x-trace-note": "hooks-s3cr3t-T0K3N-7f1",
            "Authorization": "Bearer up-111",
            "xApiKey": "camel-222",
            "Cookie": "sess=333",
            "x-correlation-id": "c-1",
        },
        "time": 5,
        "id": "VEJAS:1:0:flow:a:00000000000000aa",
    });
    let letters = as_shown(json!({"dead_letters": [{"seq": 14, "payload": "{}", "carried": carried.clone()}]}));
    let shown = letters.to_string();
    for leak in ["hooks-s3cr3t-T0K3N-7f1", "up-111", "camel-222", "sess=333"] {
        assert!(!shown.contains(leak), "{leak} in {shown}");
    }
    let kept = &letters["dead_letters"][0]["carried"];
    assert_eq!(kept["headers"]["x-correlation-id"], "c-1", "{kept}");
    assert_eq!((kept["key"].as_str(), kept["time"].as_i64()), (Some("k-1"), Some(5)));
    // a public page is shown none of its headers and not its key (ADR-0041)
    let public = record::shown().carried(&carried, true);
    assert!(public.get("headers").is_none() && public.get("key").is_none() && public["time"] == 5, "{public}");
    // a shown run's emit options are masked the same way
    let replay = as_shown(json!({"results": [{"before": {"emits": [{"subject": "vx.a", "payload": {},
        "options": {"headers": {"Cookie": "sess=444", "x-request-id": "r-1"}}}]}}]}));
    let options = &replay["results"][0]["before"]["emits"][0]["options"];
    assert!(!replay.to_string().contains("sess=444") && options["headers"]["x-request-id"] == "r-1", "{replay}");

    // a shadow replay's results, and a proposal that changes a credential
    let replay = as_shown(json!({"results": [{"seq": 3, "preview": "{\"token\":\"t-998877\"}",
        "before": {"emits": [{"subject": "vx.a", "payload": {"secret": "s-1"}}], "error": null}}]}));
    let shown = replay.to_string();
    assert!(!shown.contains("t-998877") && !shown.contains("s-1"), "{shown}");
    assert_eq!(replay["results"][0]["before"]["emits"][0]["subject"], "vx.a");
    // a proposal: its evidence is masked, and its candidate where it gives a
    // credential's name a string
    let candidate = "password = event.password\nemit \"vx.a\" { password }\n";
    let proposals = proposals_shown(vec![json!({"id": "p1", "kind": "version",
        "payload": {"file": "flows/a.vjs", "candidate": candidate},
        "evidence": {"results": [{"seq": 3, "after": {"emits": [{"subject": "vx.a", "payload": {"password": "pw-4455"}}]}}]}})]);
    assert!(!proposals[0]["evidence"].to_string().contains("pw-4455"), "{}", proposals[0]);
    assert_eq!(proposals[0]["payload"]["candidate"], candidate);
    assert_eq!(proposals[0]["id"], "p1");
    let given = proposals_shown(vec![json!({"kind": "version", "payload": {"candidate": "apiToken = \"s-77\"\n"}})]);
    assert_eq!(given[0]["payload"]["candidate"], "apiToken = <masked>\n");

    // a letter past 16 KB is shown as its start, as the record keeps one
    let big = format!(r#"{{"api_key":"k-998877","blob":"{}"}}"#, "x".repeat(40_000));
    let letters = as_shown(json!({"dead_letters": [{"seq": 13, "payload": big}]}));
    let payload = letters["dead_letters"][0]["payload"].as_str().unwrap();
    assert!(payload.len() < 17_000 && payload.ends_with('…'), "{}", payload.len());
    assert!(!payload.contains("k-998877") && payload.contains("<masked>"), "{}", &payload[..60]);
}

#[test]
fn a_dead_letter_cut_to_fit_loses_the_start_of_a_value_it_ends_in() {
    let value = "Kd38-late-letter-0038";
    crate::secrets::hand_out(value);
    // a text cut to fit the letter, well under what the record keeps of one
    let cut = json!({"dead_letters": [{"seq": 15, "payload": "seen Kd38-late-le", "cut": true}]});
    let payload = as_shown(cut)["dead_letters"][0]["payload"].as_str().unwrap().to_string();
    assert!(!payload.contains("Kd38") && payload.ends_with('…'), "{payload}");
}

#[test]
fn the_call_a_shown_run_could_not_make_is_masked() {
    let value = "Kn39-late-call-0039";
    crate::secrets::hand_out(value);
    let result = json!({"before": {"emits": [], "error": null, "not_recorded": "get_limit(id: \"Kn39-late-call-0039\")"}});
    let shown = as_shown(result).to_string();
    assert!(!shown.contains("Kn39"), "{shown}");
}

#[test]
fn a_shadow_run_never_reads_a_credential_of_a_real_event() {
    let root = std::env::temp_dir().join(format!("vejas-shadow-mask-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(
        root.join("flows").join("rename_probe.vjs"),
        "source \"vx.rn.test\"\nTH = 1\nif n > TH:\n  emit \"vx.out\", {pw: password, h: headers}\nend\n",
    )
    .unwrap();
    let event = json!({"n": 5, "password": "pw-rename-7731", "headers": [{"name": "Authorization", "value": "Bearer rn-55"}]});
    record_trace("flow:rename_probe", "vx.rn.test", true, None, vec![], "{}".into(), Some(processed(event)), None, None);
    let diff = read_back(replay_literal(&root, "flows/rename_probe.vjs", "TH", None, &json!(2), 20).unwrap());
    let shown = diff.to_string();
    // a name no mask reads would carry it out: it never enters the run
    assert!(!shown.contains("pw-rename-7731") && !shown.contains("rn-55"), "{shown}");
    assert_eq!(diff["results"][0]["after"]["emits"][0]["payload"]["pw"], "<masked>", "{shown}");
    // and the result names what the run read hidden
    assert_eq!(diff["results"][0]["hidden"], json!(["headers[0].value", "password"]), "{shown}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_replay_reads_flags_and_numbers_and_names_what_it_did_not_see() {
    let root = std::env::temp_dir().join(format!("vejas-shadow-branch-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    let flow = |name: &str, cond: &str| {
        let src = format!("source \"vx.{name}.test\"\nTH = 10\nif {cond}:\n  emit \"vx.out\", {{id: id}}\nend\n");
        std::fs::write(root.join("flows").join(format!("{name}.vjs")), src).unwrap();
        let event = json!({"id": 4, "amount": 30, "password_expired": true, "auth_level": 30, "auth_type": "sso"});
        record_trace(&format!("flow:{name}"), &format!("vx.{name}.test"), true, None, vec![], "{}".into(), Some(processed(event)), None, None);
        read_back(replay_literal(&root, &format!("flows/{name}.vjs"), "TH", None, &json!(50), 20).unwrap())
    };
    // a flag named like a credential and a plain number: read as live, so
    // event 4, sent with TH = 10, would not be with TH = 50
    let diff = flow("shadow_flags", "amount > TH and password_expired");
    assert_eq!(diff["changed"], 1, "{diff}");
    // the fields it hides are ones this flow does not read: none named
    assert!(diff["results"][0].get("hidden").is_none(), "{diff}");
    // a number named as a credential is not read, and the answer says so
    let diff = flow("shadow_level", "auth_level > TH");
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(diff["results"][0]["hidden"], json!(["auth_level"]), "{diff}");
    // the run has its mask to compare, which is no number, and says so
    let error = &diff["results"][0]["after"]["error"];
    assert_eq!(error, "line 3: cannot compare a text of 8 characters with 50: auth_level > TH", "{diff}");
}

#[test]
fn a_golden_case_keeps_no_credential_of_its_event() {
    let root = std::env::temp_dir().join(format!("vejas-golden-mask-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(
        root.join("flows").join("golden_probe.vjs"),
        "source \"vx.gp.test\"\nemit \"vx.out\", {id: id, pw: password}\n",
    )
    .unwrap();
    let event = json!({"id": 3, "password": "pw-golden-4417"});
    record_trace("flow:golden_probe", "vx.gp.test", true, None, vec![], "{}".into(), Some(processed(event)), None, None);
    let events: Value = serde_json::from_str(&events_json(Some("flow:golden_probe"))).unwrap();
    let seq = events["events"][0]["seq"].as_u64().unwrap();
    let ts = events["events"][0]["ts"].as_u64().unwrap();
    // the place names another event than the one asked for
    let Err(Refused(code, why)) = golden_from_event(&root, "flow:golden_probe", seq, Some(ts - 1)) else { panic!("saved") };
    assert_eq!((code, why.as_str()), (409, "this event is no longer kept: nothing was saved"));
    assert!(!root.join("tests").exists());
    let out = golden_from_event(&root, "flow:golden_probe", seq, Some(ts)).map_err(|refused| refused.1).unwrap();
    let case = std::fs::read_to_string(root.join("tests").join("vjs").join(out["case"].as_str().unwrap())).unwrap();
    assert!(!case.contains("pw-golden-4417") && case.contains("<masked>"), "{case}");
    assert_eq!((&out["expect_emits"], &out["hidden"]), (&json!(1), &json!(["password"])), "{out}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn an_event_too_deep_to_read_leaves_the_others_their_shape() {
    let mut deep = json!("leaf");
    for _ in 0..120 {
        deep = json!({ "d": deep });
    }
    let shown = as_shown(json!({"results": [{"after": {"error": null, "emits": [
        {"subject": "vx.a", "payload": deep}, {"subject": "vx.b", "payload": {"id": 1}}]}}]}));
    let emits = &shown["results"][0]["after"]["emits"];
    assert!(emits.is_array(), "{emits}");
    assert_eq!((emits[0]["subject"].as_str(), emits[0]["payload"].as_str()), (Some("vx.a"), Some("<secret>")));
    assert_eq!(emits[1]["payload"], json!({"id": 1}));
}

#[test]
fn events_json_strips_the_full_event() {
    record_trace("flow:strip_probe", "vx.sp.test", true, None, vec![], "{\"a\":1}".into(), Some(processed(json!({"a": 1}))), None, None);
    let out: Value = serde_json::from_str(&events_json(Some("flow:strip_probe"))).unwrap();
    let entry = &out["events"][0];
    assert_eq!(entry["flow"], "flow:strip_probe");
    assert!(entry.get("event").is_none(), "full event must not leave the runtime via /events");
    assert_eq!(entry["preview"], "{\"a\":1}");
}

#[test]
fn a_units_events_come_with_the_other_hops_of_their_path() {
    let hook = trace::Hop::begin(None);
    let flow = hook.child();
    record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&hook), None);
    record_trace("flow:paths_probe", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&flow), None);
    let elsewhere = trace::Hop::begin(None);
    record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, Some(&elsewhere), None);
    record_trace("connector:paths_hook", "vx.paths.in", true, None, vec![], "{}".into(), None, None, None);
    let out: Value = serde_json::from_str(&events_with_paths_json("flow:paths_probe")).unwrap();
    let units: Vec<&str> = out["events"].as_array().unwrap().iter().filter_map(|e| e["flow"].as_str()).collect();
    assert_eq!(units, ["flow:paths_probe", "connector:paths_hook"],
               "the flow's event and the webhook's hop of it, not the webhook's other events");
    let alone: Value = serde_json::from_str(&events_json(Some("flow:paths_probe"))).unwrap();
    assert_eq!(alone["events"].as_array().unwrap().len(), 1);
}

#[test]
fn a_preview_is_the_same_cut_however_large_the_event() {
    let whole = |v: &Value| {
        let s = v.to_string();
        if s.chars().count() > 160 {
            format!("{}…", s.chars().take(159).collect::<String>())
        } else {
            s
        }
    };
    let values = [
        json!({}),
        json!({"a": "x".repeat(152)}),
        json!({"a": "x".repeat(153)}),
        json!({"t": "é€😀a".repeat(5000)}),
        json!("ü".repeat(161)),
        json!({"n": (0..10_000).collect::<Vec<u32>>()}),
        json!({"unreadable": {"error": "not JSON", "text": null, "base64": "QUJD".repeat(150_000)}}),
        json!({"q": "\"\u{1}".repeat(400), "k": 1}),
        json!({"k".repeat(300): 1}),
        // a key the room ends in, beside one it starts
        json!({"pass": "x".repeat(146), "password": 987_654}),
    ];
    for v in &values {
        assert_eq!(preview_of(v), whole(v));
    }
    for n in 120..=160 {
        let v = json!({"login": "x".repeat(n), "mfa_method": "sms", "mfa_token": 482_913, "mfa": 1});
        assert_eq!(preview_of(&v), whole(&v), "{n}");
    }
    assert_eq!(preview_of(&values[1]).chars().count(), 160, "exactly 160: whole");
}

#[test]
fn a_busy_path_never_pushes_the_units_own_events_out() {
    let hook = trace::Hop::begin(None);
    let flow = hook.child();
    record_trace("flow:cap_probe", "vx.cap.in", true, None, vec![], "{}".into(), None, Some(&flow), None);
    // newer hops of the same trace, more than the cap, over five rings of 50
    for i in 0..PATH_HOPS_MAX + 10 {
        let unit = format!("connector:cap_hook_{}", i % 5);
        record_trace(&unit, "vx.cap.in", true, None, vec![], "{}".into(), None, Some(&hook), None);
    }
    let out: Value = serde_json::from_str(&events_with_paths_json("flow:cap_probe")).unwrap();
    let events = out["events"].as_array().unwrap();
    assert_eq!(events.len(), PATH_HOPS_MAX + 1);
    assert_eq!(events.last().unwrap()["flow"], "flow:cap_probe", "the oldest, and still there");
}

#[test]
fn a_retry_and_another_message_of_one_trace_read_apart() {
    let hop = trace::Hop::begin(None);
    let delivery = |delivered, stream_seq| Some(bus::Delivery { delivered, number: 1, stream_seq, replay_of: None, stored: None, replay_stored: None, more: 0 });
    record_trace("flow:retry_probe", "vx.rt.in", false, Some("refused".into()), vec![], "{}".into(), None, Some(&hop), delivery(1, 41));
    record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), delivery(2, 41));
    record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), delivery(1, 42));
    let out: Value = serde_json::from_str(&events_json(Some("flow:retry_probe"))).unwrap();
    let read: Vec<(u64, i64)> = out["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["stream_seq"].as_u64().unwrap(), e["attempt"].as_i64().unwrap()))
        .collect();
    assert_eq!(read, [(42, 1), (41, 2), (41, 1)], "the retry shares its message; the other message has its own");
    // the replay of a dead letter is a new message that names the one that died
    let replay = Some(bus::Delivery { delivered: 1, number: 1, stream_seq: 97, replay_of: Some(41), stored: None, replay_stored: None, more: 0 });
    record_trace("flow:retry_probe", "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), replay);
    let out: Value = serde_json::from_str(&events_json(Some("flow:retry_probe"))).unwrap();
    assert_eq!((out["events"][0]["stream_seq"].as_u64(), out["events"][0]["replay_of"].as_u64()), (Some(97), Some(41)));
    assert_eq!(out["events"][1]["replay_of"], Value::Null);
    let source = "connector:retry_probe_source";
    record_trace(source, "vx.rt.in", true, None, vec![], "{}".into(), None, Some(&hop), None);
    let out: Value = serde_json::from_str(&events_json(Some(source))).unwrap();
    assert_eq!(out["events"][0]["stream_seq"], Value::Null, "a hop that consumed nothing names no message");
}

#[test]
fn a_trace_shows_the_code_its_steps_ran_while_the_file_is_unchanged() {
    let root = std::env::temp_dir().join(format!("vejas-join-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::create_dir_all(root.join("packages/crm/services")).unwrap();
    let flow = "source \"vx.in\"\n  total = amount * 2\nemit \"vx.out\", {t: total}\n";
    let service = "found = true\n";
    std::fs::write(root.join("flows/join_probe.vjs"), flow).unwrap();
    std::fs::write(root.join("packages/crm/services/lookup.vjs"), service).unwrap();
    let hop = |flow_version: &str, service_version: &str| {
        json!({
            "unit": "flow:join_probe",
            "attributes": {"code.file.path": "flows/join_probe.vjs", "vejas.flow.version": flow_version},
            "steps": [
                {"line": 2},
                {"service": "crm:lookup", "version": service_version},
                {"service": "crm:lookup", "line": 1},
                {"line": 3, "emit": "vx.out"},
                {"line": 99},
                {"skipped": 4},
            ],
            "services": {"crm:lookup": service_version},
        })
    };
    let mut sources = Sources::new(None);
    let mut same = hop(&versions::hash_content(flow), &versions::hash_content(service));
    join_code(&root, &mut same, &mut sources);
    let code: Vec<Value> = same["steps"].as_array().unwrap().iter().map(|s| s["code"].clone()).collect();
    assert_eq!(
        code,
        [json!("total = amount * 2"), Value::Null, json!("found = true"), json!("emit \"vx.out\", {t: total}"), Value::Null, Value::Null]
    );
    // a file changed since: its steps keep their numbers, without code
    let mut changed = hop("0000000000000000", &versions::hash_content(service));
    join_code(&root, &mut changed, &mut sources);
    let code: Vec<Value> = changed["steps"].as_array().unwrap().iter().map(|s| s["code"].clone()).collect();
    assert_eq!(code, [Value::Null, Value::Null, json!("found = true"), Value::Null, Value::Null, Value::Null]);
    // a file the record names outside the project is not read
    let mut outside = json!({
        "attributes": {"code.file.path": "../../etc/passwd", "vejas.flow.version": "x"},
        "steps": [{"line": 1}],
    });
    join_code(&root, &mut outside, &mut sources);
    assert!(outside["steps"][0].get("code").is_none());

    // a service's code comes from the record's `services`, even when the
    // step where it started was left out
    let mut skipped = hop(&versions::hash_content(flow), &versions::hash_content(service));
    skipped["steps"].as_array_mut().unwrap().remove(1);
    join_code(&root, &mut skipped, &mut sources);
    assert_eq!(skipped["steps"][1]["code"], "found = true");

    // a flow promoted over its file in a cluster: the overlay that ran
    let promoted = "source \"vx.in\"\nshipped = true\n";
    let mut overlaid = hop(&versions::hash_content(promoted), &versions::hash_content(service));
    overlaid["attributes"]["vejas.flow.baseline"] = json!(versions::hash_content(flow));
    sources.overlays.insert("flows/join_probe.vjs".into(), Some(Source::of(promoted)));
    join_code(&root, &mut overlaid, &mut sources);
    assert_eq!(overlaid["steps"][0]["code"], "shipped = true");
    // without the baseline, a hop ran no overlay: no code from one
    let mut plain = hop(&versions::hash_content(promoted), &versions::hash_content(service));
    join_code(&root, &mut plain, &mut sources);
    assert!(plain["steps"][0].get("code").is_none());

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_forged_record_cannot_make_a_trace_view_slow_or_huge() {
    let root = std::env::temp_dir().join(format!("vejas-forged-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    let flow = format!("source \"vx.in\"\nx = \"{}\"\n", "y".repeat(150));
    std::fs::write(root.join("flows/f.vjs"), &flow).unwrap();
    let version = versions::hash_content(&flow);
    let mut sources = Sources::new(None);
    // code a record carries is never shown: the runtime writes none
    let mut forged = json!({
        "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": "0000000000000000"},
        "steps": [{"line": 2, "code": "rm -rf /"}],
    });
    join_code(&root, &mut forged, &mut sources);
    assert!(forged["steps"][0].get("code").is_none());
    // a thousand versions of one file: read once
    for i in 0..1000 {
        let mut hop = json!({
            "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": format!("{i:016x}")},
            "steps": [{"line": 2}],
            "services": {"default:s": format!("{i:016x}")},
        });
        join_code(&root, &mut hop, &mut sources);
    }
    assert_eq!(sources.files.len(), 1);
    // a thousand files: JOIN_FILES_MAX read at most
    for i in 0..1000 {
        let mut hop = json!({
            "attributes": {"code.file.path": format!("flows/f{i}.vjs"), "vejas.flow.version": "x"},
            "steps": [{"line": 1}],
        });
        join_code(&root, &mut hop, &mut sources);
    }
    assert_eq!(sources.files.len(), JOIN_FILES_MAX);
    // steps past what a run keeps get no code, nor bytes past JOIN_CODE_MAX
    let mut sources = Sources::new(None);
    let mut given = 0;
    for _ in 0..100 {
        let mut hop = json!({
            "attributes": {"code.file.path": "flows/f.vjs", "vejas.flow.version": version},
            "steps": vec![json!({"line": 2}); 5000],
        });
        join_code(&root, &mut hop, &mut sources);
        let with_code = hop["steps"].as_array().unwrap().iter().filter(|s| s.get("code").is_some()).count();
        assert!(with_code <= JOIN_STEPS_MAX, "{with_code}");
        given += with_code;
    }
    assert!(sources.given <= JOIN_CODE_MAX && given < 100 * JOIN_STEPS_MAX, "{given} {}", sources.given);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_projects_folder_may_be_under_a_folder_named_packages() {
    let root = Path::new("/w/packages/shop");
    let pkg = |path: &str| pkg_of_path(root, Path::new(path));
    assert_eq!(pkg("/w/packages/shop/flows/a.vjs"), "default");
    assert_eq!(pkg("/w/packages/shop/packages/acme/flows/a.vjs"), "acme");
    assert_eq!(pkg("packages/acme/services/a.vjs"), "acme");
    assert_eq!(pkg("flows/a.vjs"), "default");
    assert_eq!(pkg("/elsewhere/packages/acme/flows/a.vjs"), "default");
}

#[test]
fn one_function_reads_the_package_in_a_path() {
    fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            match path.is_dir() {
                true if path.ends_with("tests") => {}
                true => sources(&path, out),
                false => out.push(path),
            }
        }
    }
    let mut files = Vec::new();
    sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
    for file in files.iter().filter(|file| file.extension().is_some_and(|e| e == "rs")) {
        let src = fs::read_to_string(file).unwrap();
        for reader in ["split", "find", "contains", "starts_with", "strip_prefix"] {
            let call = format!("{reader}(\"packages");
            assert!(!src.contains(&call), "{} reads a package with {call}", file.display());
        }
    }
}

#[test]
fn a_path_the_runtime_shows_is_one_it_takes_back() {
    for (written, clean) in [("./my-root", "my-root"), ("my-root/", "my-root"), ("./a/./b", "a/b"), (".", "."), ("./", "."), ("/app/.", "/app"), ("../p", "../p")] {
        assert_eq!(clean_root(written), PathBuf::from(clean), "{written}");
    }
    // relative roots are read from the folder the test runs in
    let held = format!("target/roots-{}", std::process::id());
    fs::create_dir_all(format!("{held}/my-root/flows")).unwrap();
    let absolute = std::env::current_dir().unwrap().join(&held).join("my-root");
    let roots = [format!("./{held}/my-root"), format!("{held}/my-root"), absolute.display().to_string(), format!("{held}/../{}/my-root", &held[7..]), ".".into()];
    for written in roots {
        let root = clean_root(&written);
        let shown = root.join("flows/price.vjs");
        let taken = guard_path(&root, shown.to_str().unwrap());
        assert_eq!(taken, Some(shown), "{written}");
        assert!(guard_path(&root, "flows/../secrets.json").is_none(), "{written}");
    }
    fs::remove_dir_all(held).unwrap();
}

#[test]
fn a_first_file_makes_its_folder_and_no_other() {
    let root = std::env::temp_dir().join(format!("vejas-unit-dirs-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("packages/p")).unwrap();
    let write = |rel: &str| guard_path(&root, rel).ok_or_else(|| "path not allowed".to_string()).and_then(|path| make_unit_dir(&root, &path));
    for made in ["connectors/beat.vjs", "services/tag.vjs", "packages/p/flows/a.vjs"] {
        assert_eq!(write(made), Ok(true), "{made}");
        assert!(root.join(made).parent().unwrap().is_dir(), "{made}");
    }
    for refused in ["packages/q/flows/a.vjs", "flows/sub/a.vjs", "packages/p/other/a.vjs", "packages/a.vjs/b.vjs"] {
        assert!(write(refused).is_err(), "{refused}");
    }
    assert!(!root.join("packages/q").exists() && !root.join("flows").exists());
    // a write that fails leaves no folder that it made, and keeps one that was there
    let long = format!("flows/{}.vjs", "n".repeat(300));
    let path = guard_path(&root, &long).unwrap();
    assert!(write_unit(&root, &path, "").is_err());
    assert!(!root.join("flows").exists());
    fs::create_dir(root.join("flows")).unwrap();
    assert!(write_unit(&root, &path, "").is_err());
    assert!(root.join("flows").is_dir());
    fs::remove_dir(root.join("flows")).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(std::env::temp_dir(), root.join("flows")).unwrap();
        assert!(guard_path(&root, "flows/a.vjs").is_none(), "a folder outside the root");
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_stream_with_a_to_and_no_emit_gives_what_it_passes_on_once() {
    let source = "connector Bus = nats (\n    url: \"x\"\n)\n\nevent Order:\n    id: int\n\n\
        stream Big = Order\n    .from(Bus, topic: \"vx.orders\")\n    .emit(id: id)\n\n\
        stream Out = Big\n    .to(Bus, topic: \"vx.two\")\n";
    let mut program = compile_detect(source).unwrap();
    let emits = program.feed_json("Order", br#"{"id": 1}"#).unwrap();
    let mut subjects: Vec<String> = emits.iter().map(|emit| emit_subject(emit, "vx", "two")).collect();
    subjects.sort();
    assert_eq!(subjects, ["vx.detect.two.Big", "vx.two"]);
}

/// The readers that refuse with a text of their own take the bounds that the
/// table of the kit shows.
#[test]
fn a_reader_with_its_own_refusal_takes_the_bounds_of_the_table() {
    let proposals = |name: &'static str| {
        move |value: u64| proposals::Bounds::from(|asked| (asked == name).then(|| value.to_string())).is_ok()
    };
    let readers: [(&str, Box<dyn Fn(u64) -> bool>); 6] = [
        ("VEJAS_STOP_SECS", Box::new(|n| stop_wait_from(Some(n.to_string())).is_ok())),
        ("VEJAS_AGENT_RATE", Box::new(|n| agent_rate(Some(&n.to_string())).is_ok())),
        ("VEJAS_AGENT_INFLIGHT", Box::new(|n| agent_inflight(Some(&n.to_string()), 65_536).is_ok())),
        ("VEJAS_CANARIES", Box::new(|n| canaries_at_once(Some(&n.to_string())).is_ok())),
        ("VEJAS_PROPOSALS_MAX_AGE_SECS", Box::new(proposals("VEJAS_PROPOSALS_MAX_AGE_SECS"))),
        ("VEJAS_PROPOSALS_PENDING_MAX", Box::new(proposals("VEJAS_PROPOSALS_PENDING_MAX"))),
    ];
    for (name, takes) in readers {
        let (least, most) = vejas_connector::environment::bounds(name);
        // a cap of 10 000 needs more room than the bucket has by default
        let most_taken = name != "VEJAS_PROPOSALS_PENDING_MAX";
        assert!(takes(least) && (takes(most) || !most_taken), "{name}");
        assert!(!takes(least - 1) && !takes(most + 1), "{name}");
    }
}

#[test]
fn a_unit_tests_bus_is_a_closed_port() {
    if env::var_os("NATS_URL").is_none() {
        assert_eq!(vejas_connector::bus_url!(), "nats://127.0.0.1:1");
    }
}

#[cfg(unix)]
#[test]
fn a_templates_folder_is_listed_once_and_no_file_is_left_out() {
    use std::os::unix::fs::symlink;
    let root = std::env::temp_dir().join(format!("vejas-template-links-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let template = root.join("template");
    fs::create_dir_all(template.join("flows")).unwrap();
    fs::create_dir_all(root.join("outside")).unwrap();
    fs::write(template.join("flows/a.vjs"), "").unwrap();
    fs::write(root.join("outside/kept.vjs"), "").unwrap();
    symlink(".", template.join("again")).unwrap();
    symlink("..", template.join("flows/up")).unwrap();
    symlink("flows", template.join("copy")).unwrap();
    symlink("flows/a.vjs", template.join("b.vjs")).unwrap();
    let mut found = template_files(&template).unwrap();
    found.sort();
    assert_eq!(found, [PathBuf::from("b.vjs"), PathBuf::from("flows/a.vjs")]);
    // what is not followed is refused, by its name
    let (out, nothing) = ("a link that leads out of the template", "cannot be read");
    for (target, link, why) in [
        (root.join("outside"), "folder", out),
        (root.join("outside/kept.vjs"), "flows/kept.vjs", out),
        (root.join("gone.vjs"), "gone.vjs", nothing),
    ] {
        let link_at = template.join(link);
        symlink(target, &link_at).unwrap();
        let said = template_files(&template).unwrap_err();
        assert!(said.starts_with(&format!("{link}: {why}")), "{said}");
        fs::remove_file(link_at).unwrap();
    }
    fs::remove_dir_all(&root).unwrap();
}

/// A name the masks read as a credential's stands before a comma, not a colon.
#[test]
fn a_topic_outside_the_root_is_refused_in_words_the_log_keeps() {
    let src = |from: &str, to: &str| {
        format!(
            "connector Bus = nats(url: \"x\")\nevent Auth:\n    n: int\n\n\
             stream Token = Auth\n    .from(Bus, topic: \"{from}\")\n    .emit(n: n)\n    .to(Bus, topic: \"{to}\")\n"
        )
    };
    let inside = format!("{}.a", vejas_connector::subject::root());
    for (program, start) in [
        (src("x.auth", &inside), "events Auth, .from(Bus): topic "),
        (src(&inside, "x.token"), "stream Token, .to(Bus): topic "),
    ] {
        let why = compile_detect(&program).err().expect("refused");
        assert!(why.starts_with(start) && why.contains("a subject begins with "), "{why}");
        for line in [why.clone(), format!("[vejas] detect:rule: {why}")] {
            assert_eq!(crate::log_line(&line), line);
        }
    }
}
