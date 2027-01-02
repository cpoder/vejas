//! A detect unit whose alerts wait for room on the bus, run whole against a
//! server of its own.

use std::sync::atomic::AtomicUsize;
use crate::flows::room_tests::{out_takes, take_out_away_and_back, starts_again_once_one_is_stored, until, Kit, Run};

use super::*;

const HEAD: &str = r#"connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float
"#;

/// An alert for each order over 100.
const BIG: &str = r#"
stream Big = Order
    .where(total > 100.0)
    .emit(id: id, total: total)
    .to(Bus, topic: "vx.out.big")
"#;

/// What gives a program a state: a count that no order of these tests reaches.
const COUNTED: &str = r#"
stream Often = Order
    .partition_by(id)
    .window(5m)
    .aggregate(id: last(id), n: count())
    .where(n >= 3)
    .emit(id: id, n: n)
    .to(Bus, topic: "vx.out.often")
"#;

fn detect(kit: &Kit, name: &str, rules: &str) -> Run {
    fs::create_dir_all(kit.root.join("detects")).unwrap();
    let path = kit.root.join("detects").join(format!("{name}.vpl"));
    let source = format!("{HEAD}\nstream Orders = Order\n    .from(Bus, topic: \"vx.s.{name}\")\n{rules}");
    fs::write(&path, source).unwrap();
    kit.unit(&format!("detect:{name}"), path, Kind::Detect)
}

fn orders(kit: &Kit, name: &str, ids: std::ops::RangeInclusive<usize>) {
    for n in ids {
        kit.js.publish(&format!("vx.s.{name}"), format!(r#"{{"id":"o{n}","total":150.0}}"#)).unwrap();
    }
}

fn alerts(kit: &Kit) -> Vec<String> {
    kit.stored("OUT", "vx.out.>").iter().map(|(_, v)| v["id"].as_str().unwrap_or_default().to_string()).collect()
}

fn ids(all: std::ops::RangeInclusive<usize>) -> Vec<String> {
    all.map(|n| format!("o{n}")).collect()
}

fn sorted(mut all: Vec<String>) -> Vec<String> {
    all.sort();
    all
}

/// A rule of timers alone read no stream: edited to read a subject, it starts
/// at its load. Made one of timers again and then back, it goes on from where
/// it had read.
#[test]
#[ignore = "starts a nats-server"]
fn a_rule_of_timers_that_takes_up_a_subject_starts_at_its_load() {
    let kit = Kit::start();
    fs::create_dir_all(kit.root.join("detects")).unwrap();
    let beats = || {
        let path = kit.root.join("detects/edited.vpl");
        let rule = "stream Beat = timer(1s)\n    .emit(id: \"beat\")\n    .to(Bus, topic: \"vx.out.beat\")\n";
        fs::write(&path, format!("{HEAD}\n{rule}")).unwrap();
        kit.unit("detect:edited", path, Kind::Detect)
    };
    let raised = || {
        let all = kit.stored("OUT", "vx.out.big");
        sorted(all.iter().map(|(_, v)| v["id"].as_str().unwrap_or_default().to_string()).collect())
    };
    let beaten = || kit.stored("OUT", "vx.out.beat").len();
    let run_timers = || {
        let before = beaten();
        let mut unit = beats().start();
        until(20, "a beat", || beaten() > before + 1);
        unit.stop();
    };
    // with a state, as the rule of timers has
    let reading = format!("{BIG}{COUNTED}");
    run_timers();
    orders(&kit, "edited", 1..=5);
    std::thread::sleep(Duration::from_millis(200));
    let mut unit = detect(&kit, "edited", &reading).start();
    until(20, "it runs", || unit.handle.state.lock().unwrap().status == "running");
    orders(&kit, "edited", 6..=6);
    until(20, "the sixth", || !raised().is_empty());
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(raised(), ids(6..=6));
    unit.stop();

    run_timers();
    orders(&kit, "edited", 7..=7);
    let mut unit = detect(&kit, "edited", &reading).start();
    until(20, "the seventh", || raised().len() >= 2);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(raised(), ids(6..=7), "what it had not read, and nothing it had");
    unit.stop();
}

/// Room after some seconds, longer than an ack wait: each alert once, and
/// none again once the unit starts anew.
#[test]
#[ignore = "starts a nats-server"]
fn a_detect_unit_waits_for_room_and_raises_each_alert_once() {
    let kit = Kit::start();
    let unit = detect(&kit, "room", &format!("{BIG}{COUNTED}"));
    orders(&kit, "room", 1..=300);
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!((alerts(&kit).len(), kit.letters()), (0, 0));
    kit.free();
    until(90, "all stored", || alerts(&kit).len() >= 300);
    assert_eq!(alerts(&kit), ids(1..=300));
    // each was taken once, however long the wait
    until(20, "all counted", || unit.ran() >= 300);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!((unit.ran(), kit.letters(), unit.hold()), (300, 0, None));
    unit.stop();
    let mut sent = kit.nc.subscribe("vx.out.>").unwrap();
    kit.nc.read_by_the_server().unwrap();
    unit.go();
    assert!(sent.next_timeout(Duration::from_secs(6)).is_err(), "an alert was raised again");
    unit.stop();
}

/// A unit without state, whose messages come back while it waits: no second
/// alert is stored.
#[test]
#[ignore = "starts a nats-server"]
fn a_unit_without_state_stores_no_second_alert() {
    let kit = Kit::start();
    let unit = detect(&kit, "stateless", BIG);
    orders(&kit, "stateless", 1..=300);
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    std::thread::sleep(Duration::from_secs(6));
    kit.free();
    until(90, "all stored", || alerts(&kit).len() >= 300);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(sorted(alerts(&kit)), sorted(ids(1..=300)));
    assert_eq!(kit.letters(), 0);
    unit.stop();
}

/// The message of an alert that waits stays in the unit's hand: past its ack
/// wait, the bus gives it to nobody who asks.
#[test]
#[ignore = "starts a nats-server"]
fn the_message_of_a_waiting_alert_is_given_to_nobody() {
    let kit = Kit::start();
    let unit = detect(&kit, "kept", BIG);
    orders(&kit, "kept", 1..=1);
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    std::thread::sleep(Duration::from_secs(5));
    let asks = kit.js.pull_durable("VEJAS", "detect_kept", None).unwrap();
    let given = asks.round().unwrap().count();
    let info = kit.consumer("detect:kept");
    assert_eq!((given, &info["num_redelivered"]), (0, &serde_json::json!(0)), "{info}");
    kit.free();
    until(30, "stored", || alerts(&kit) == ids(1..=1));
    unit.stop();
}

#[test]
#[ignore = "starts a nats-server"]
fn a_detect_unit_asks_again_at_once_after_a_try_that_stored_something() {
    let kit = Kit::start();
    let unit = detect(&kit, "again", BIG);
    orders(&kit, "again", 1..=2);
    kit.js.publish("vx.fill.x", "x").unwrap();
    out_takes(&kit, 1);
    let mut unit = unit.start();
    unit.held();
    starts_again_once_one_is_stored(&kit, &unit, || alerts(&kit).len());
    unit.stop();
}

#[test]
#[ignore = "starts a nats-server"]
fn an_alert_sent_again_waits_for_a_stream_that_was_removed() {
    let kit = Kit::start();
    let unit = detect(&kit, "gone", BIG);
    orders(&kit, "gone", 1..=3);
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    take_out_away_and_back(&kit, &unit);
    until(30, "all stored", || alerts(&kit).len() >= 3 && unit.hold().is_none());
    assert_eq!((alerts(&kit), kit.letters()), (ids(1..=3), 0));
    unit.stop();
}

/// A stop during the wait: each alert that waited is a letter, and the unit
/// that starts again raises none of them; those behind are raised.
#[test]
#[ignore = "starts a nats-server"]
fn a_stop_makes_a_letter_of_each_alert_that_waits() {
    let kit = Kit::start();
    let unit = detect(&kit, "stopped", &format!("{BIG}{COUNTED}"));
    orders(&kit, "stopped", 1..=10);
    kit.fill();
    let mut unit = unit.start();
    unit.held();
    unit.stop();
    let letters = kit.letters();
    assert!(letters > 0);
    kit.free();
    unit.go();
    until(30, "the rest", || alerts(&kit).len() + letters >= 10);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(kit.letters(), letters);
    assert_eq!(alerts(&kit), ids(letters + 1..=10));
    unit.stop();
}

/// The lease lost during the wait: no letter, and the next holder raises each
/// alert once.
#[test]
#[ignore = "starts a nats-server"]
fn a_lease_lost_during_the_wait_leaves_the_alerts_to_the_next_holder() {
    let kit = Kit::start();
    let unit = detect(&kit, "lease", &format!("{BIG}{COUNTED}"));
    orders(&kit, "lease", 1..=10);
    kit.fill();
    let mut unit = unit.start();
    let first = unit.held()["generation"].as_u64();
    let leases = format!("KV_{}", vejas_connector::names::here().leases);
    kit.api(&format!("STREAM.PURGE.{leases}"), String::new());
    until(60, "the unit holds again, started anew", || {
        unit.hold().is_some_and(|h| h["generation"].as_u64() != first)
    });
    assert_eq!(kit.letters(), 0);
    kit.free();
    until(60, "all stored", || alerts(&kit).len() >= 10);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!((alerts(&kit), kit.letters()), (ids(1..=10), 0));
    unit.stop();
}

/// An alert that no message raised, a window that time closed, waits like the
/// others.
#[test]
#[ignore = "starts a nats-server"]
fn an_alert_that_silence_raised_waits_too() {
    let kit = Kit::start();
    let few = r#"
stream Few = Order
    .window(2s)
    .aggregate(id: last(id), n: count())
    .emit(id: id, n: n)
    .to(Bus, topic: "vx.out.few")
"#;
    let unit = detect(&kit, "silence", few);
    // the kit keeps the other live tests of units away meanwhile
    std::env::set_var("VEJAS_IDLE_CLOSE_SECS", "2");
    orders(&kit, "silence", 1..=3);
    kit.fill();
    let mut unit = unit.start();
    let held = unit.held();
    assert_eq!((held["subject"].as_str(), held["stream_seq"].as_u64()), (Some(""), None), "{held}");
    kit.free();
    until(30, "stored", || !alerts(&kit).is_empty());
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!((alerts(&kit), kit.letters()), (ids(3..=3), 0));
    unit.stop();
    std::env::remove_var("VEJAS_IDLE_CLOSE_SECS");
}

/// The `Nats-Msg-Id` of each alert `OUT` holds, in its order.
fn msg_ids(kit: &Kit) -> Vec<String> {
    use base64::Engine as _;
    let (mut all, mut from) = (Vec::new(), 1);
    while let Some(held) = kit.js.next_message("OUT", "vx.out.>", from).unwrap() {
        from = held.sequence + 1;
        let headers = base64::engine::general_purpose::STANDARD.decode(held.headers.unwrap_or_default()).unwrap();
        let id = String::from_utf8_lossy(&headers).lines().find_map(|l| l.strip_prefix("Nats-Msg-Id: ").map(String::from));
        all.push(id.unwrap_or_default());
    }
    all
}

/// A rule loaded as `was` and renamed `now`: its file, as the last load gave
/// it, under either name.
fn load(kit: &Kit, name: &str) -> Run {
    let path = kit.root.join("detects").join(format!("{name}.vpl"));
    let text = crate::connectors::places::digest(&fs::read_to_string(&path).unwrap());
    let unit = format!("detect:{name}");
    crate::connectors::places::FILES.given([(unit.clone(), text)].into(), Default::default());
    kit.unit(&unit, path, Kind::Detect)
}

/// The snapshots stay as they are: their stream takes nothing more.
fn no_more_snapshots(kit: &Kit) {
    let all = kit.api("STREAM.NAMES", String::new());
    let name = all["streams"].as_array().unwrap().iter().filter_map(Value::as_str).find(|name| name.starts_with("OBJ_")).unwrap();
    let mut config = kit.api(&format!("STREAM.INFO.{name}"), String::new())["config"].clone();
    config["sealed"] = true.into();
    kit.api(&format!("STREAM.UPDATE.{name}"), config.to_string());
}

/// An alert of a renamed rule is sent again, once there is room, under the id
/// it had: a run that starts again from the snapshot before raises it under
/// that id too, and the stream holds one copy. `first` raises one alert under
/// the former name, `then` publishes what raises the second.
fn a_renamed_rule_keeps_its_ids(was: &str, rules: &str, first: impl Fn(&Kit), then: impl Fn(&Kit), said: &str) {
    let kit = Kit::start();
    detect(&kit, was, rules);
    let mut unit = load(&kit, was).start();
    first(&kit);
    until(30, "stored under the former name", || msg_ids(&kit).len() == 1);
    unit.stop();
    no_more_snapshots(&kit);
    let now = format!("{was}-renamed");
    let files = kit.root.join("detects");
    fs::rename(files.join(format!("{was}.vpl")), files.join(format!("{now}.vpl"))).unwrap();
    then(&kit);
    kit.fill();
    let mut unit = load(&kit, &now).start();
    unit.held();
    kit.free();
    until(60, "the alert that waited is stored", || msg_ids(&kit).len() == 2);
    let stored = msg_ids(&kit);
    let place = format!(":0:detect:{was}:");
    assert!(stored.iter().all(|id| id.contains(&place)) && stored[1].starts_with(&format!("{said}{place}")), "{stored:?}");
    // the lease is taken away: the run starts again from the snapshot before
    let mut sent = kit.nc.subscribe("vx.out.>").unwrap();
    kit.nc.read_by_the_server().unwrap();
    let leases = format!("KV_{}", vejas_connector::names::here().leases);
    kit.api(&format!("STREAM.PURGE.{leases}"), String::new());
    assert!(sent.next_timeout(Duration::from_secs(60)).is_ok(), "no alert was raised again");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(msg_ids(&kit), stored);
    unit.stop();
}

#[test]
#[ignore = "starts a nats-server"]
fn an_alert_of_a_renamed_rule_sent_again_has_the_id_it_had() {
    a_renamed_rule_keeps_its_ids(
        "placed",
        &format!("{BIG}{COUNTED}"),
        |kit| orders(kit, "placed", 1..=1),
        |kit| orders(kit, "placed", 2..=2),
        "VEJAS:2",
    );
}

#[test]
#[ignore = "starts a nats-server"]
fn an_alert_of_a_renamed_rule_that_silence_raised_keeps_its_id_too() {
    let few = r#"
stream Few = Order
    .window(2s)
    .aggregate(id: last(id), n: count())
    .emit(id: id, n: n)
    .to(Bus, topic: "vx.out.few")
"#;
    std::env::set_var("VEJAS_IDLE_CLOSE_SECS", "2");
    a_renamed_rule_keeps_its_ids(
        "quiet",
        few,
        |kit| orders(kit, "quiet", 1..=1),
        |kit| orders(kit, "quiet", 2..=2),
        "VEJAS:2:t",
    );
    std::env::remove_var("VEJAS_IDLE_CLOSE_SECS");
}

/// Two alerts alike for an order over 100 that follows two small ones, five
/// times the size of its id.
const TWINS: &str = r#"
stream Twins = Order where total < 100.0 as a
    -> Order where total > 100.0 as b
    .within(1h)
    .emit(a: b.id, b: b.id, c: b.id, d: b.id, e: b.id)
    .to(Bus, topic: "vx.out.big")
"#;

/// A message read twice, whose two alerts alike are refused for themselves
/// both times: one dead letter for each of the two. `refuse` makes the refusal,
/// `id` is the order's.
fn letters_of_a_message_read_twice(name: &str, id: &str, refuse: impl Fn(&Kit)) {
    let kit = Kit::start();
    let mut unit = detect(&kit, name, &TWINS).start();
    until(30, "it reads", || kit.api("STREAM.INFO.VEJAS", String::new())["state"]["consumer_count"].as_u64() >= Some(1));
    unit.stop();
    no_more_snapshots(&kit);
    refuse(&kit);
    unit.go();
    for (id, total) in [("first", 1), ("second", 2), (id, 150)] {
        let order = format!(r#"{{"id":"{id}","total":{total}.0}}"#);
        kit.js.publish(&format!("vx.s.{name}"), order).unwrap();
    }
    until(30, "two letters", || kit.letters() == 2);
    let mut sent = kit.nc.subscribe(&format!("{}.>", crate::flows::room_tests::letters_stream().1)).unwrap();
    kit.nc.read_by_the_server().unwrap();
    let leases = format!("KV_{}", vejas_connector::names::here().leases);
    kit.api(&format!("STREAM.PURGE.{leases}"), String::new());
    assert!(sent.next_timeout(Duration::from_secs(60)).is_ok(), "no letter was written again");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(kit.letters(), 2);
    unit.stop();
}

#[test]
#[ignore = "starts a nats-server"]
fn an_alert_the_stream_refuses_for_good_has_one_letter() {
    letters_of_a_message_read_twice("refused", "o1", |kit| {
        let mut config = kit.api("STREAM.INFO.OUT", String::new())["config"].clone();
        config["max_msg_size"] = 16.into();
        kit.api("STREAM.UPDATE.OUT", config.to_string());
    });
}

#[test]
#[ignore = "starts a nats-server"]
fn an_alert_over_the_limit_of_a_message_has_one_letter() {
    letters_of_a_message_read_twice("large", &"x".repeat(250_000), |_| {});
}

/// A server in front of `upstream` that swallows the first removal of the
/// consumer `name`: it gets no answer. Its URL, and how many it swallowed.
fn swallows_one_removal(upstream: &str, name: &str) -> (String, Arc<AtomicUsize>) {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let upstream = upstream.trim_start_matches("nats://").to_string();
    let removal = format!("CONSUMER.DELETE.VEJAS.{name} ");
    let swallowed = Arc::new(AtomicUsize::new(0));
    let count = swallowed.clone();
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let server = TcpStream::connect(&upstream).unwrap();
            let (mut from_server, mut to_client) = (server.try_clone().unwrap(), client.try_clone().unwrap());
            std::thread::spawn(move || std::io::copy(&mut from_server, &mut to_client));
            let (removal, count) = (removal.clone(), count.clone());
            std::thread::spawn(move || {
                let (mut from_client, mut to_server) = (BufReader::new(client), server);
                let mut line = Vec::new();
                while from_client.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
                    let text = String::from_utf8_lossy(&line).into_owned();
                    if text.starts_with("PUB ") || text.starts_with("HPUB ") {
                        let size: usize = text.split_whitespace().last().unwrap().parse().unwrap();
                        let mut body = vec![0; size + 2];
                        if from_client.read_exact(&mut body).is_err() {
                            return;
                        }
                        line.extend(body);
                    }
                    if !(text.contains(&removal) && count.fetch_add(1, Ordering::SeqCst) == 0) && to_server.write_all(&line).is_err() {
                        return;
                    }
                    line.clear();
                }
            });
        }
    });
    (url, swallowed)
}

/// The removal of a former holder's consumer that got no answer at the start
/// is asked again while the unit runs.
#[test]
#[ignore = "starts a nats-server"]
fn the_consumer_of_a_former_holder_is_removed_while_the_unit_runs() {
    let kit = Kit::start();
    std::env::set_var("VEJAS_SNAPSHOT_SECS", "1");
    let consumers = || -> Vec<String> {
        let all = kit.api("CONSUMER.NAMES.VEJAS", String::new());
        all["consumers"].as_array().into_iter().flatten().filter_map(|c| c.as_str().map(String::from)).collect()
    };
    let mut unit = detect(&kit, "former", &format!("{BIG}{COUNTED}")).start();
    until(30, "it reads", || consumers().len() == 1);
    unit.stop();
    let old = consumers().remove(0);
    let (url, swallowed) = swallows_one_removal(&std::env::var("NATS_URL").unwrap(), &old);
    std::env::set_var("NATS_URL", url);
    unit.go();
    let restarts = || unit.handle.state.lock().unwrap().restarts;
    until(60, "the removal is asked", || swallowed.load(Ordering::SeqCst) == 1);
    // not from the start: a server of an earlier test may have had the port of
    // this one, and its connection takes a second or two to find this one there
    let before = restarts();
    // the removal has no answer, and the start goes on
    until(60, "the unit runs", || unit.handle.state.lock().unwrap().status == "running");
    assert!(consumers().contains(&old));
    until(60, "the former consumer is gone", || !consumers().contains(&old));
    assert_eq!(restarts(), before);
    unit.stop();
    std::env::remove_var("VEJAS_SNAPSHOT_SECS");
}
