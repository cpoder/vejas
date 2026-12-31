use super::*;

/// A holding's consumer is never a durable, nor another unit's or
/// holding's.
#[test]
fn a_holdings_consumer_is_no_other_units() {
    assert_eq!(holding_consumer("detect_seq", "41-00000000000000ff"), "detect-seq-41-00000000000000ff");
    assert_eq!(holding_consumer("detect_pkg_x", "3-0a"), "detect-pkg_x-3-0a");
    // `login-2.vpl`, which reads its durable, and `login.vpl` under a holding
    let durable = "detect:login-2".replace([':', '.'], "_");
    assert_ne!(holding_consumer("detect_login", "2-0a"), durable);
    // a bucket made again takes revision 1 again: two holdings, two names
    assert_ne!(holding_consumer("detect_seq", "1-0a"), holding_consumer("detect_seq", "1-0b"));
}

/// A consumer that says a place is of the unit at that place, whoever it
/// names; one that names a unit and says no place is of that name's; one that
/// says neither is of the unit whose durable it is.
#[test]
fn a_consumer_is_of_the_place_it_says() {
    let ours = |name: &str, metadata: Value| {
        let all = [json!({"name": name, "config": {"metadata": metadata}})];
        !unit_consumers(&all, "detect:b", "detect:a", "detect_b").is_empty()
    };
    let rows = [
        ("our place, under another name", "x", json!({"vejas_unit": "detect:a", "vejas_place": "detect:a"}), true),
        ("another's place, under our name", "x", json!({"vejas_unit": "detect:b", "vejas_place": "detect:b"}), false),
        ("another's place, our durable", "detect_b", json!({"vejas_unit": "detect:b", "vejas_place": "detect:b"}), false),
        ("no place, our name", "x", json!({"vejas_unit": "detect:b"}), true),
        ("no place, the name of our place", "x", json!({"vejas_unit": "detect:a"}), false),
        ("neither, our durable", "detect_b", json!({}), true),
        ("neither, another's durable", "detect_a", json!({}), false),
    ];
    for (what, name, metadata, is) in rows {
        assert_eq!(ours(name, metadata), is, "{what}");
    }
}

/// A unit's consumers are those its metadata names, of any holding, and
/// its durable unless another unit's metadata is on it: a durable that
/// only looks like one of its holdings' is another unit's. The one the
/// server made last comes first, each with what it acked.
#[test]
fn a_unit_owns_the_consumers_its_metadata_names_and_its_durable() {
    let held = |name: &str, unit: &str, holding: &str, created: &str, floor: u64| {
        json!({"name": name, "created": created, "ack_floor": {"stream_seq": floor},
               "config": {"metadata": {"vejas_unit": unit, "vejas_term": holding}}})
    };
    let all = vec![
        held("detect-seq-400-aa", "detect:seq", "400-aa", "2026-12-10T10:00:00Z", 282),
        held("detect-seq-1-bb", "detect:seq", "1-bb", "2026-12-10T10:05:00Z", 585),
        json!({"name": "detect_seq", "created": "2026-12-10T09:00:00Z", "config": {}, "ack_floor": {"stream_seq": 12}}),
        json!({"name": "detect_seq-9", "config": {}}),
        held("detect-pkg_x-3-cc", "detect:pkg:x", "3-cc", "2026-12-10T10:00:00Z", 0),
        json!({"name": "detect_pkg_x", "config": {"metadata": {"vejas_unit": "detect:pkg_x"}}}),
        json!({"name": "flow_orders", "config": {}}),
    ];
    let names = |unit: &str, durable: &str| -> Vec<String> {
        unit_consumers(&all, unit, unit, durable).into_iter().map(|c| c.name).collect()
    };
    let seq = unit_consumers(&all, "detect:seq", "detect:seq", "detect_seq");
    assert_eq!(
        seq.iter().map(|c| (c.name.as_str(), c.holding.as_deref(), c.floor)).collect::<Vec<_>>(),
        [("detect-seq-1-bb", Some("1-bb"), 585), ("detect-seq-400-aa", Some("400-aa"), 282), ("detect_seq", None, 12)],
        "the one made last first, whatever its revision"
    );
    assert_eq!(names("detect:seq-9", "detect_seq-9"), ["detect_seq-9"]);
    assert_eq!(names("detect:pkg:x", "detect_pkg_x"), ["detect-pkg_x-3-cc"]);
    assert_eq!(names("detect:pkg_x", "detect_pkg_x"), ["detect_pkg_x"]);
    assert!(names("detect:other", "detect_other").is_empty());
    // only a version with state holds what a consumer acked: a durable of a
    // subject is one of a unit without state
    let of_subject = vejas_connector::durable::of_subject("detect_seq", "vx.a");
    let acked = |name: &str| {
        json!({"name": name, "ack_floor": {"consumer_seq": 4, "stream_seq": 40},
               "config": {"metadata": {"vejas_unit": "detect:seq"}}})
    };
    let held: Vec<(String, bool)> = unit_consumers(&[acked(&of_subject), acked("detect-seq-1-bb")], "detect:seq", "detect:seq", "detect_seq")
        .into_iter()
        .map(|c| (c.name, c.held))
        .collect();
    assert_eq!(held.len(), 2);
    for (name, held) in held {
        assert_eq!(held, name != of_subject, "{name}");
    }
}

/// Two units whose names give the same durable are both refused at load
/// when both read the bus: a flow with a `source`, a detect unit with a
/// `.from()`. One that reads none runs beside the other. A flow refused
/// serves no api route and no tool.
#[test]
fn units_that_read_the_same_durable_are_not_loaded() {
    let root = std::env::temp_dir().join(format!("vejas-clashes-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let write = |file: &str, src: &str| {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
    };
    let reads = |topic: &str| {
        format!(
            "connector Bus = nats (\n    url: \"the bus is NATS_URL\"\n)\n\nevent Opened:\n    id: str\n\n\
                 stream Opens = Opened\n    .from(Bus, topic: \"{topic}\")\n\n\
                 stream Seen = Opened\n    .emit(id: id)\n    .to(Bus, topic: \"vx.seen\")\n"
        )
    };
    let beats = "connector Bus = nats (\n    url: \"the bus is NATS_URL\"\n)\n\n\
                     stream Beat = timer(1s)\n    .emit(kind: \"beat\")\n    .to(Bus, topic: \"vx.beat\")\n";
    // detect units: two that read the bus; one that does beside one of
    // timers alone; a dot and an underscore
    write("detects/pkg_x.vpl", &reads("vx.a"));
    write("packages/pkg/detects/x.vpl", &reads("vx.b"));
    write("detects/pkg_y.vpl", beats);
    write("packages/pkg/detects/y.vpl", &reads("vx.c"));
    write("detects/a.b.vpl", &reads("vx.d"));
    write("detects/a_b.vpl", &reads("vx.e"));
    write("detects/seq.vpl", &reads("vx.f"));
    // flows: two that only answer their api; two that read the bus, one
    // of them with an api and a tool too
    write("flows/pkg_a.vjs", "api \"GET /a/{id}\"\nrespond 200, {id: id}\n");
    write("packages/pkg/flows/a.vjs", "api \"GET /b/{id}\"\nrespond 200, {id: id}\n");
    write("flows/pkg_s.vjs", "source \"vx.s\"\napi \"GET /s/{id}\"\ntool \"answers s\"\nrespond 200, {id: id}\n");
    write("packages/pkg/flows/s.vjs", "source \"vx.t\"\nemit \"vx.u\", {}\n");
    write("flows/seq.vjs", "source \"vx.g\"\nemit \"vx.h\", {}\n");
    // connectors: two sinks; two sources, and a source beside a sink
    let (sink, source) = ("driver \"http-out\"\nSUBJECT = \"vx.i\"\nURL = \"http://h\"\n", "driver \"timer\"\nSUBJECT = \"vx.j\"\nINTERVAL_SECS = 5\n");
    for (path, text) in [("to-erp", sink), ("to_erp", sink), ("t-a", source), ("t_a", source), ("u-a", source), ("u_a", sink)] {
        write(&format!("connectors/{path}.vjs"), text);
    }
    let clashes = durable_clashes(&scan_all(&root));
    let mut refused: Vec<(&str, &str)> = clashes.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
    refused.sort_unstable();
    assert_eq!(
        refused,
        [
            ("connector:to-erp", "connector:to_erp"),
            ("connector:to_erp", "connector:to-erp"),
            ("detect:a.b", "detect:a_b"),
            ("detect:a_b", "detect:a.b"),
            ("detect:pkg:x", "detect:pkg_x"),
            ("detect:pkg_x", "detect:pkg:x"),
            ("flow:pkg:s", "flow:pkg_s"),
            ("flow:pkg_s", "flow:pkg:s"),
        ]
    );
    // a flow not loaded serves no api route and no tool, as /topology
    // says it runs nothing; the flows loaded serve theirs
    assert!(match_api_route(&root, "GET", "s/1").unwrap().is_none(), "the api of a flow not loaded is served");
    assert!(match_api_route(&root, "GET", "a/1").unwrap().is_some() && match_api_route(&root, "GET", "b/1").unwrap().is_some());
    assert_eq!(flow_tool_file(&root, "flow_pkg_s"), Ok(None), "the tool of a flow not loaded is served");
    fs::remove_file(root.join("packages/pkg/flows/s.vjs")).unwrap();
    assert!(match_api_route(&root, "GET", "s/1").unwrap().is_some(), "loaded once the other is gone");
    assert!(flow_tool_file(&root, "flow_pkg_s").is_ok_and(|file| file.is_some()));
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_stop_waits_for_what_owes_its_end_and_no_longer_than_its_bound() {
    let slow = Owing::new("detect:slow");
    let sink = Owing::new("connector:slow_out");
    let quick = Owing::new("detect:quick");
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        drop(quick);
    });
    let t0 = Instant::now();
    // two kinds that are owed share one bound
    assert_eq!(ends_owed_by(t0 + Duration::from_millis(400)), ["detect:slow", "connector:slow_out"]);
    assert!(t0.elapsed() >= Duration::from_millis(400) && t0.elapsed() < Duration::from_millis(700));
    drop((slow, sink));
    let t0 = Instant::now();
    assert!(ends_owed_by(t0 + Duration::from_secs(5)).is_empty());
    assert!(t0.elapsed() < Duration::from_millis(100));
}

#[test]
fn a_stop_waits_as_long_as_vejas_stop_secs_says() {
    let of = |set: &str| stop_wait_from(Some(set.to_string()));
    for unset in [stop_wait_from(None), of(""), of(" ")] {
        assert_eq!(unset, Ok(Duration::from_secs(5)));
    }
    assert_eq!(of("1"), Ok(Duration::from_secs(1)));
    assert_eq!(of(" 600 "), Ok(Duration::from_secs(600)));
    for bad in ["0", "601", "1.5", "-1", "30s"] {
        assert!(of(bad).is_err_and(|why| why.contains("VEJAS_STOP_SECS")), "{bad:?}");
    }
    assert_eq!(
        cut_at_stop("flow:pay", 5),
        "[vejas] flow:pay: not ended 5 s after the stop (VEJAS_STOP_SECS): the message it runs is run again at the next start"
    );
    assert!(cut_at_stop("detect:fraud", 5).contains("no last snapshot"));
    assert!(cut_at_stop("connector:orders_out", 5).contains("may be written twice"));
}

#[test]
fn a_panic_in_an_attempt_comes_back_as_an_error() {
    assert_eq!(contained(|| Ok(())), Ok(()));
    assert_eq!(contained(|| Err("plain".into())), Err("plain".to_string()));
    let err = contained(|| panic!("boom {}", 7)).unwrap_err();
    assert_eq!(err, "panic: boom 7");
    // `caught` tells the two apart, which a detect unit's guard needs
    assert_eq!(caught(|| -> Result<(), String> { Err("plain".into()) }), Ok(Err("plain".to_string())));
    assert_eq!(caught(|| -> Result<(), String> { panic!("boom {}", 8) }), Err("boom 8".to_string()));
}

/// A message as the guards tell it in these tests: its sequence, stored
/// at a time of its own.
fn m(seq: u64) -> MessageMark {
    MessageMark { seq, stored: Some(1_000 + seq as i64) }
}

/// A flow acks a copy of a message it settled without running it, and
/// runs the message at the same stream sequence of a stream made again
/// under the same name, which its attempt may not have seen.
#[test]
fn a_message_settled_is_told_by_its_stored_time_too() {
    let mut settled = Settled::default();
    for seq in 1..=5 {
        settled.keep(m(seq));
    }
    assert!(settled.holds(m(3)), "a copy of a message settled: acked, not run again");
    assert!(!settled.holds(MessageMark { seq: 3, stored: Some(9_000) }), "the message at seq 3 of the stream made again: run");
    for seq in 6..=(5 + Settled::KEPT as u64) {
        settled.keep(m(seq));
    }
    assert!(!settled.holds(m(5)) && settled.holds(m(6)), "the last KEPT are remembered");
}

/// What a supervisor takes goes back a second after the failure, before
/// the rest of its backoff (ADR-0015, Amendment E).
#[test]
fn what_an_attempt_took_goes_back_within_a_second() {
    let s = Duration::from_secs;
    assert_eq!(pause_plan(true, s(8)), (s(1), s(0)), "a panic on a message: a second, no backoff");
    assert_eq!(pause_plan(false, s(1)), (s(1), s(0)));
    assert_eq!(pause_plan(false, s(4)), (s(1), s(3)), "given back after a second, then the backoff's rest");
    assert_eq!(pause_plan(false, s(30)), (s(1), s(29)));
}

/// A flow or a connector that ran for a minute starts again a second after
/// it fails, however long it waited before.
#[test]
fn a_unit_that_ran_a_minute_starts_again_after_a_second() {
    let s = Duration::from_secs;
    assert_eq!(after_a_run(s(30), s(59)), s(30));
    assert_eq!(after_a_run(s(30), s(60)), s(1));
}

/// The suspect rule of a detect unit (ADR-0015, Amendment D): a message is
/// the one the engine panicked on when it has the same stream sequence and
/// time in the same version of the program, and a reload forgets it.
#[test]
fn a_suspect_is_the_same_message_in_the_same_version() {
    let mut guard = PanicGuard::default();
    guard.begin("v1");
    guard.message.take(m(7), None);
    assert_eq!(guard.panicked("boom"), Blame::Message { seq: 7, panics: 1 });
    assert_eq!(guard.message.in_hand, None, "the slot is read once");
    assert_eq!(guard.panics_on(m(7)), 1, "same message, same version");
    assert_eq!(guard.panics_on(m(8)), 0, "another sequence");

    // the next attempt, on the same version: the same message panics again
    guard.begin("v1");
    assert_eq!(guard.panics_on(m(7)), 1, "an attempt of the same version keeps it");
    guard.message.take(m(7), None);
    assert_eq!(guard.panicked("boom again"), Blame::Message { seq: 7, panics: 2 });
    assert_eq!(guard.panics_on(m(7)), PanicGuard::LIMIT);
    assert_eq!(guard.text_of(7), "boom again");

    // another version: it gets its own two tries
    guard.begin("v2");
    assert_eq!(guard.panics_on(m(7)), 0, "the same message in another version");
    guard.message.take(m(7), None);
    assert_eq!(guard.panicked("boom"), Blame::Message { seq: 7, panics: 1 }, "counted from one");
}

#[test]
fn a_suspect_fed_without_a_panic_is_forgotten_and_another_one_is_kept_beside_it() {
    let mut guard = PanicGuard::default();
    guard.begin("v1");
    guard.message.take(m(7), None);
    guard.panicked("boom");
    guard.passed(m(7));
    assert_eq!(guard.panics_on(m(7)), 0, "it went through on its second feed");

    guard.message.take(m(7), None);
    guard.panicked("boom");
    guard.message.take(m(9), None);
    assert_eq!(guard.panicked("boom"), Blame::Message { seq: 9, panics: 1 });
    assert_eq!(guard.panics_on(m(7)), 1, "two at once, each its own count");
    assert_eq!(guard.panics_on(m(9)), 1);

    // a panic with nothing in hand blames nothing, and keeps them
    assert_eq!(guard.panicked("tick"), Blame::Elsewhere);
    assert_eq!(guard.panics_on(m(9)), 1);
}

/// Two messages a unit panics on in turn (ADR-0015, Amendment E): each is
/// counted, and neither takes the other's place. With one suspect at a
/// time, they took each other's, and neither was ever a dead letter.
#[test]
fn two_messages_that_panic_in_turn_are_each_counted() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    guard.take(m(1), None);
    assert_eq!(guard.panicked("boom"), Some((1, 1)));
    guard.begin("v1");
    guard.take(m(2), None);
    assert_eq!(guard.panicked("boom"), Some((2, 1)));
    guard.begin("v1");
    guard.take(m(1), None);
    assert_eq!(guard.panicked("boom"), Some((1, 2)), "the second on seq 1");
    assert_eq!(guard.panics_on(m(1)), MessageGuard::LIMIT);
    assert_eq!(guard.panics_on(m(2)), 1);
    // the same for a detect unit, whose guard holds this one
    let mut detect = PanicGuard::default();
    detect.begin("v1");
    for seq in [1, 2, 1] {
        detect.message.take(m(seq), None);
        detect.panicked("boom");
        detect.begin("v1");
    }
    assert_eq!(detect.panics_on(m(1)), PanicGuard::LIMIT);
    assert_eq!(detect.panics_on(m(2)), 1);
}

/// A stream deleted and made again gives its sequences to other messages
/// (ADR-0015, Amendment E): the message the unit panicked on twice at
/// seq 3 of the stream that was is not the one at seq 3 now, which runs.
#[test]
fn a_message_stored_at_another_time_is_another_message() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    for _ in 0..2 {
        guard.take(m(3), None);
        guard.panicked("boom");
        guard.begin("v1");
    }
    assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT);
    let again = MessageMark { seq: 3, stored: Some(9_999) };
    assert_eq!(guard.panics_on(again), 0, "the same sequence, stored at another time");
    // a panic on it is its own first, and takes the other's place
    guard.take(again, None);
    assert_eq!(guard.panicked("boom"), Some((3, 1)));
    assert_eq!(guard.panics_on(m(3)), 0);
    assert_eq!(guard.panics_on(again), 1);
    // so are their dead letters' ids
    assert_ne!(letter_id("flow:relay", "v1", "VEJAS", m(3)), letter_id("flow:relay", "v1", "VEJAS", again));
}

/// The guard forgets the messages its consumer acked (ADR-0015,
/// Amendment E): none of them comes back.
#[test]
fn the_guard_forgets_what_the_consumer_acked() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    for seq in [4, 6, 9] {
        guard.take(m(seq), None);
        guard.panicked("boom");
    }
    guard.acked_to(6);
    assert_eq!((guard.panics_on(m(4)), guard.panics_on(m(6)), guard.panics_on(m(9))), (0, 0, 1));
    assert!(guard.any());
    guard.acked_to(9);
    assert!(!guard.any());
}

/// The guard keeps sixteen messages at most, the first in the stream
/// (ADR-0015, Amendment E): a panic on one after them all is not counted,
/// and one before the last takes its place.
#[test]
fn the_guard_keeps_the_first_messages_in_the_stream() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    for seq in 1..=MessageGuard::KEPT as u64 {
        guard.take(m(seq * 10), None);
        assert_eq!(guard.panicked("boom"), Some((seq * 10, 1)));
    }
    let last = MessageGuard::KEPT as u64 * 10;
    guard.take(m(last + 1), None);
    assert_eq!(guard.panicked("boom"), Some((last + 1, 0)), "after them all: not counted");
    assert_eq!(guard.panics_on(m(last + 1)), 0);
    assert_eq!(guard.panics_on(m(last)), 1, "the last kept stays");
    guard.take(m(5), None);
    assert_eq!(guard.panicked("boom"), Some((5, 1)), "before them: counted");
    assert_eq!(guard.panics_on(m(last)), 0, "in the place of the last");
    assert_eq!(guard.suspects.len(), MessageGuard::KEPT);
    // one kept panics again: counted, the guard full or not
    guard.take(m(10), None);
    assert_eq!(guard.panicked("boom"), Some((10, 2)));
}

/// The breaker (ADR-0015, Amendment E): three dead letters for their
/// panics, with no run passing since the first, and the unit holds the
/// next one. A run that passes, or another version, starts the row again.
#[test]
fn three_letters_in_a_row_hold_the_next_and_a_run_that_passes_starts_again() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    for seq in 1..=3 {
        assert!(!guard.trips());
        guard.take(m(seq), None);
        guard.panicked("boom");
        guard.take(m(seq), None);
        guard.panicked("boom");
        guard.wrote_letter(m(seq));
        assert_eq!(guard.panics_on(m(seq)), 0, "a letter written is forgotten");
    }
    assert!(guard.trips(), "a fourth is held");
    guard.begin("v1");
    assert!(guard.trips(), "an attempt of the same version keeps the row");
    guard.ran();
    assert!(!guard.trips(), "a run that passes ends it");
    for seq in 4..=6 {
        guard.wrote_letter(m(seq));
    }
    assert!(guard.trips());
    guard.begin("v2");
    assert!(!guard.trips(), "and so does another version");
    assert!(!MessageGuard::default().trips(), "a reload starts a guard of its own");
}

#[test]
fn a_refused_letter_is_counted_for_its_message() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    guard.take(m(5), None);
    guard.panicked("boom");
    assert_eq!(guard.refusals(5), 0);
    assert_eq!((guard.refused(5), guard.refused(5)), (1, 2));
    assert_eq!(guard.refusals(5), 2);
    assert_eq!(guard.refused(6), 1, "a message the guard does not keep: a first");
}

#[test]
fn a_dead_letter_is_kept_until_a_snapshot_stands_for_it() {
    let mut guard = PanicGuard::default();
    guard.begin("v1");
    guard.lettered(m(7), false);
    guard.lettered(m(8), true);
    // another message panics, and the unit starts again
    guard.message.take(m(9), None);
    assert_eq!(guard.panicked("boom"), Blame::Message { seq: 9, panics: 1 });
    guard.begin("v1");
    assert!(guard.skips(m(7)), "the replay acks it unfed, however many messages panicked since");
    assert!(!guard.skips(m(8)) && guard.was_lettered(m(8)), "the engine took it in: fed again, not written again");
    let other = MessageMark { seq: 7, stored: Some(9_000) };
    assert!(!guard.skips(other) && !guard.was_lettered(other), "the message at seq 7 of a stream made again unseen is fed");
    assert_eq!(guard.panics_on(m(9)), 1, "the suspect is another message");
    guard.snapshot_at(6);
    assert!(guard.skips(m(7)), "a snapshot below it does not stand for it");
    guard.snapshot_at(7);
    assert!(!guard.was_lettered(m(7)) && guard.was_lettered(m(8)), "a snapshot at it does");
    guard.lettered(m(12), false);
    guard.begin("v2");
    assert!(!guard.was_lettered(m(12)) && !guard.was_lettered(m(8)), "a new version forgets them");
    guard.lettered(m(3), false);
    guard.message.take(m(4), None);
    assert_eq!(guard.panicked("boom"), Blame::Message { seq: 4, panics: 1 });
    guard.stream_made_again();
    assert!(!guard.was_lettered(m(3)), "and so does a stream made again");
    assert_eq!(guard.panics_on(m(4)), 0, "whose message 4 is another message");
}

#[test]
fn a_snapshot_whose_restore_panics_twice_is_dropped() {
    let mark = SnapshotMark { version: "v1".into(), seq: 40, taken_at: 1_000 };
    let mut guard = PanicGuard::default();
    guard.begin("v1");
    guard.restoring = Some(mark.clone());
    assert_eq!(guard.panicked("boom"), Blame::Restore { seq: 40, panics: 1 });
    assert!(!guard.drops(&mark), "restored once more");
    guard.begin("v1");
    guard.restoring = Some(mark.clone());
    assert_eq!(guard.panicked("boom"), Blame::Restore { seq: 40, panics: 2 });
    assert!(guard.drops(&mark));
    let later = SnapshotMark { taken_at: 1_005, ..mark.clone() };
    assert!(!guard.drops(&later), "a snapshot taken since is another one");
    assert_eq!(guard.panics_on(m(40)), 0, "a restore is not a message");
}

#[test]
fn a_message_that_panics_as_the_state_is_rebuilt_is_passed_by_the_next_rebuild_alone() {
    let mut guard = PanicGuard::default();
    guard.begin("v1");
    guard.lettered(m(2), false);
    guard.lettered(m(3), true);
    guard.rebuilding = Some(m(7));
    assert_eq!(guard.panicked("boom"), Blame::Rebuild { seq: 7 });
    guard.begin("v1");
    assert!(guard.passes_over(m(7)) && guard.passes_over(m(2)));
    assert!(!guard.passes_over(m(3)), "the engine took that dead letter in");
    assert!(!guard.passes_over(MessageMark { stored: Some(1), ..m(7) }), "another message at its sequence");
    assert!(!guard.skips(m(7)) && guard.panics_on(m(7)) == 0, "no dead letter, and nothing held against it as it comes");
    assert_eq!(guard.panicked("boom"), Blame::Elsewhere, "the mark went with its attempt");
    guard.begin("v2");
    assert!(!guard.passes_over(m(7)), "another version may take it in");
}

#[test]
fn a_dead_letter_id_names_the_unit_the_version_and_the_message() {
    let at = MessageMark { seq: 42, stored: Some(1_793_984_542_000_000_000) };
    assert_eq!(letter_id("detect:seq", "abc123", "VEJAS", at), "detect_seq:abc123:VEJAS:42:1793984542000000000");
    assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc124", "VEJAS", at));
    assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc123", "OTHER", at));
    let later = MessageMark { stored: Some(1_793_984_542_000_000_001), ..at };
    assert_ne!(letter_id("detect:seq", "abc123", "VEJAS", at), letter_id("detect:seq", "abc123", "VEJAS", later));
    // a message whose delivery says no time
    assert_eq!(letter_id("detect:seq", "abc123", "VEJAS", MessageMark { seq: 42, stored: None }), "detect_seq:abc123:VEJAS:42");
    // a flow's, the same way (ADR-0015, Amendment E)
    assert_eq!(letter_id("flow:relay", "abc123", "VEJAS", at), "flow_relay:abc123:VEJAS:42:1793984542000000000");
    assert_ne!(letter_id("flow:relay", "abc123", "VEJAS", at), letter_id("detect:relay", "abc123", "VEJAS", at));
}

/// The guard a flow keeps across its attempts (ADR-0015, Amendment E):
/// a panic is put down to the message in hand, and a second one on it
/// makes it a dead letter.
#[test]
fn a_flow_guard_puts_a_panic_down_to_the_message_in_hand() {
    let mut guard = MessageGuard::default();
    guard.begin("v1");
    assert_eq!(guard.panicked("boom"), None, "nothing in hand");
    guard.take(m(3), None);
    guard.put_down();
    assert_eq!(guard.panicked("boom"), None, "put down before the panic");
    assert_eq!(guard.panics_on(m(3)), 0);

    guard.take(m(3), None);
    assert_eq!(guard.panicked("boom"), Some((3, 1)));
    assert_eq!(guard.in_hand, None, "the slot is read once");
    // the restart: the same version keeps it, and it runs alone again
    guard.begin("v1");
    assert_eq!(guard.panics_on(m(3)), 1);
    guard.take(m(3), None);
    assert_eq!(guard.panicked("boom again"), Some((3, 2)));
    guard.begin("v1");
    assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT, "a dead letter at its next delivery");
    assert_eq!(guard.text_of(3), "boom again");

    // a message that panicked once and then ran alone with no panic
    guard.take(m(5), None);
    guard.panicked("boom");
    guard.begin("v1");
    guard.take(m(5), None);
    guard.passed(m(5));
    assert_eq!(guard.panics_on(m(5)), 0, "it was not that message");
    assert_eq!(guard.panics_on(m(3)), MessageGuard::LIMIT, "the other one is kept");

    // a reload, or a promote: the new version gets two tries of its own
    guard.take(m(6), None);
    guard.panicked("boom");
    guard.begin("v2");
    assert_eq!(guard.in_hand, None);
    assert_eq!(guard.panics_on(m(6)), 0);
    // a supervisor started again starts with none
    assert_eq!(MessageGuard::default().panics_on(m(6)), 0);
}

#[test]
fn a_background_loop_starts_again_after_a_panic() {
    let (tx, rx) = std::sync::mpsc::channel();
    let runs = AtomicU64::new(0);
    background("test-loop", move || {
        let n = runs.fetch_add(1, Ordering::SeqCst);
        tx.send(n).unwrap();
        if n == 0 {
            panic!("no thread to give");
        }
    });
    let timeout = Duration::from_secs(10);
    assert_eq!(rx.recv_timeout(timeout), Ok(0));
    assert_eq!(rx.recv_timeout(timeout), Ok(1), "the loop came back");
}

#[test]
fn a_slot_comes_back_when_its_thread_panics() {
    let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let slot = connectors::Slot::try_take(&open, 1).unwrap();
    assert!(connectors::Slot::try_take(&open, 1).is_none(), "the bound holds");
    let _ = thread::spawn(move || {
        let _slot = slot;
        panic!("in the handler");
    })
    .join();
    assert!(connectors::Slot::try_take(&open, 1).is_some(), "the slot came back");
}

/// A route and a tool are those of the files that run: not of a `_` file, of
/// a package switched off, or of one whose manifest is refused.
#[test]
fn a_package_that_does_not_run_serves_nothing() {
    let root = std::env::temp_dir().join(format!("vejas-packages-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let write = |file: &str, src: &str| {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
    };
    // a package, its manifest, and what is said of it when it is refused
    let packages: [(&str, Option<&str>, Option<&str>); 14] = [
        ("bare", None, None),
        ("silent", Some("NAME = \"silent\"\n"), None),
        ("on", Some("ENABLED = true\n"), None),
        ("off", Some("ENABLED = false\n"), None),
        ("text", Some("ENABLED = \"false\"\n"), Some("ENABLED is true or false, not \"false\"")),
        ("twice", Some("ENABLED = true\nENABLED = false\n"), Some("line 2: the constant ENABLED is written twice, first on line 1")),
        ("broken", Some("ENABLED = \n"), Some("line ")),
        ("close", Some("enabled = false\n"), Some("enabled is no name of a manifest; did you mean ENABLED?")),
        ("short", Some("ENABLE = false\n"), Some("ENABLE is no name of a manifest; did you mean ENABLED?")),
        ("export", Some("EXPORT = [\"a\"]\n"), Some("EXPORT is no name of a manifest; did you mean EXPORTS?")),
        ("one", Some("EXPORTS = \"a\"\n"), Some("EXPORTS is a list of texts, not \"a\"")),
        ("mixed", Some("EXPORTS = [\"a\", 1]\n"), Some("EXPORTS is a list of texts, not [")),
        ("made", Some("EXPORTS = [upper(\"a\")]\n"), Some("EXPORTS is a list of texts, written once as it is")),
        ("noted", Some("OWNER = \"ops\"\nREPORTS = 2\nEXPORTS = []\n"), None),
    ];
    for (pkg, manifest, _) in packages {
        if let Some(manifest) = manifest {
            write(&format!("packages/{pkg}/package.vjs"), manifest);
        }
        for dir in ["flows", "services"] {
            let name = format!("{pkg}_{dir}");
            write(&format!("packages/{pkg}/{dir}/{dir}.vjs"), &format!("api \"GET /{name}\"\ntool \"t\"\nrespond 200, {{}}\n"));
        }
        write(&format!("packages/{pkg}/flows/_draft.vjs"), "api \"GET /draft\"\nrespond 200, {}\n");
    }
    let runs = ["bare", "noted", "on", "silent"];
    let mut served: Vec<String> =
        serving_files(&root).iter().map(|(path, _)| unit_rel(&root, path).unwrap()).collect();
    served.sort();
    let wanted: Vec<String> = runs
        .iter()
        .flat_map(|pkg| ["flows", "services"].map(|dir| format!("packages/{pkg}/{dir}/{dir}.vjs")))
        .collect();
    assert_eq!(served, wanted);
    for (pkg, _, _) in packages {
        let found = match_api_route(&root, "GET", &format!("{pkg}_services")).unwrap();
        assert_eq!(found.is_some(), runs.contains(&pkg), "{pkg}");
    }
    assert!(match_api_route(&root, "GET", "draft").unwrap().is_none());
    let tools: Vec<String> = flow_tools(&root).unwrap().0.into_iter().map(|(name, _, _)| name).collect();
    assert_eq!(tools.len(), 8, "{tools:?}");
    // the units of a refused package are listed, each with the reason
    let not_running = packages_not_running(&root);
    let all = scan_all(&root);
    let refused = unloaded(&all, &not_running);
    for (pkg, _, said) in packages {
        let unit = format!("flow:{pkg}:flows");
        assert_eq!(all.iter().any(|spec| spec.name == unit), pkg != "off", "{pkg}");
        match said {
            Some(said) => {
                let why = &refused[&unit];
                assert!(why.starts_with(&format!("packages/{pkg}/package.vjs: {said}")), "{why}");
            }
            None => assert!(!refused.contains_key(&unit), "{pkg}"),
        }
    }
    let _ = fs::remove_dir_all(&root);
}

/// A literal wins over a parameter, from the left; of two files with one
/// verb and one shape, the first keeps the route and the other is refused.
#[test]
fn one_route_has_one_flow() {
    let root = std::env::temp_dir().join(format!("vejas-routes-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let write = |file: &str, src: &str| {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
    };
    let api = |route: &str| format!("api \"{route}\"\ntool \"t\"\nrespond 200, {{}}\n");
    write("flows/a_user.vjs", &api("GET /users/{id}"));
    write("flows/b_search.vjs", &api("GET /users/search"));
    write("flows/c_again.vjs", &api("GET /users/{uid}"));
    write("flows/d_delete.vjs", &api("DELETE /users/{uid}"));
    write("flows/e_left.vjs", &api("GET /{y}/b/c"));
    write("flows/f_right.vjs", &api("GET /a/{x}/c"));
    write("packages/pkg/flows/g.vjs", &api("GET /users/search"));
    write("services/h.vjs", "api \"POST /quiet\"\nx = 1\n");
    let served = |method: &str, rel: &str| {
        let found = match_api_route(&root, method, rel).unwrap();
        found.map(|(file, params, _, _, _)| (Path::new(&file).file_stem().unwrap().to_string_lossy().into_owned(), params.len()))
    };
    assert_eq!(served("GET", "users/search"), Some(("b_search".into(), 0)));
    assert_eq!(served("GET", "users/7"), Some(("a_user".into(), 1)));
    assert_eq!(served("DELETE", "users/search"), Some(("d_delete".into(), 1)));
    assert_eq!(served("GET", "a/b/c"), Some(("f_right".into(), 1)));
    assert_eq!(served("GET", "z/b/c"), Some(("e_left".into(), 1)));
    let refused: Vec<(String, String)> = route_refusals(&root)
        .unwrap()
        .into_iter()
        .map(|(path, why)| (unit_rel(&root, &path).unwrap(), why))
        .collect();
    let want = |file: &str, why: &str| (file.to_string(), why.to_string());
    assert_eq!(
        refused,
        [
            want("flows/c_again.vjs", "its route, GET /users/{uid}, is that of flow:a_user"),
            want("packages/pkg/flows/g.vjs", "its route, GET /users/search, is that of flow:b_search"),
        ]
    );
    assert_eq!(flow_tools(&root).unwrap().0.len(), 5);
    let doc = openapi_json(&root, None).unwrap();
    assert_eq!(doc["paths"]["/users/{id}"]["get"]["operationId"], "a_user");
    assert!(doc["paths"]["/users/{uid}"]["get"].is_null());
    assert_eq!(doc["paths"]["/users/search"]["get"]["operationId"], "b_search");
    // a flow with no `respond` answers 202
    let responses = &doc["paths"]["/quiet"]["post"]["responses"];
    assert!(responses["200"].is_null() && !responses["202"].is_null(), "{responses}");
    let _ = fs::remove_dir_all(&root);
}

/// The description of the API lists what each flow answers: the statuses its
/// `respond`s write, wherever they are, and `default` for one it computes.
#[test]
fn openapi_lists_the_statuses_a_flow_answers() {
    let root = std::env::temp_dir().join(format!("vejas-statuses-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("flows")).unwrap();
    let write = |name: &str, code: &str| fs::write(root.join(format!("flows/{name}.vjs")), code).unwrap();
    write(
        "written",
        "api \"POST /written\"\nAPI_RESPONSE = {id: \"string\"}\nif event.a:\n    respond 404, {}\nelse:\n    for x in event.xs:\n        respond 500, {}\n    end\n    try:\n        respond 201, {}\n    catch e:\n        respond 400, {}\n    end\nend\nif event.b:\n    respond 299, {}\nend\n",
    );
    write("computed", "api \"GET /computed\"\nif event.a:\n    respond event.status, {}\nelse:\n    respond 409, {}\nend\n");
    write("both", "api \"GET /both\"\nif event.a:\n    respond event.status, {}\nelse:\n    respond 200, {}\nend\n");
    let doc = openapi_json(&root, None).unwrap();
    let said = |path: &str, method: &str| {
        let responses = doc["paths"][path][method]["responses"].as_object().unwrap();
        responses
            .iter()
            .map(|(status, r)| (status.clone(), r["description"].as_str().unwrap().to_string(), !r["content"].is_null()))
            .collect::<Vec<_>>()
    };
    let row = |status: &str, description: &str, typed: bool| (status.to_string(), description.to_string(), typed);
    assert_eq!(
        said("/written", "post"),
        [
            row("201", "Created", true),
            row("299", "Unknown", false),
            row("400", "Bad Request, or the body is not JSON", false),
            row("404", "Not Found", false),
            row("500", "Internal Server Error, or flow error", false),
        ]
    );
    assert_eq!(
        said("/computed", "get"),
        [
            row("400", "The body is not JSON", false),
            row("409", "Conflict", false),
            row("500", "Flow error", false),
            row("default", "The status that the flow computes", true),
        ]
    );
    assert_eq!(said("/both", "get")[0], row("200", "OK", true));
    assert_eq!(said("/both", "get")[3], row("default", "The status that the flow computes", false));
    let typed = &doc["paths"]["/written"]["post"]["responses"]["201"]["content"]["application/json"]["schema"];
    assert_eq!(typed["properties"]["id"]["type"], "string", "{typed}");
    let _ = fs::remove_dir_all(&root);
}
