//! The answers in `answers/` are those of real servers (2.14.11), cut to what
//! is read, one file for each state of a cluster.

use super::*;

const FOUR: &[&str] = &["INVOICES", "KV_PRICES", "KV_STOCK", "ORDERS"];

/// The cluster in the state of `answers`, seen from m1, its runtimes ready.
fn seen(answers: &str, streams: Option<&[&str]>) -> Seen {
    seen_from("m1", answers, streams)
}

fn seen_from(me: &str, answers: &str, streams: Option<&[&str]>) -> Seen {
    let all: Value = serde_json::from_str(answers).unwrap();
    let answers = Answers {
        servers: all["servers"].as_array().unwrap().clone(),
        kept: all["kept"].as_array().unwrap().clone(),
        streams: streams.map(|names| names.iter().map(|name| name.to_string()).collect()),
        // a durable that a machine that is up has, one that none has, a reader of the moment
        consumers: [("ORDERS", "flow_ship"), ("ORDERS", all["alone"].as_str().unwrap_or("flow_ship")), ("ORDERS", "WsXly2qd")]
            .map(|(stream, name)| (stream.to_string(), name.to_string()))
            .into(),
        groups: all["groups"].as_array().cloned().unwrap_or_default(),
        dialled: all["dialled"].as_array().into_iter().flatten().filter_map(|name| name.as_str().map(String::from)).collect(),
    };
    let address = if me == "m1" { "10.0.0.2" } else { "10.0.0.3" };
    let mut seen = Seen::of(&answers, &Machine { name: me.into(), address: address.parse().unwrap() }, 3);
    for machine in seen.machines.iter_mut().filter(|m| m.address.is_some()) {
        machine.runtime = Runtime::Ready;
    }
    seen
}

macro_rules! state {
    ($name:literal) => {
        include_str!(concat!("answers/", $name, ".json"))
    };
}

fn sentence(seen: &Seen) -> String {
    seen.said().lines().next().unwrap().to_string()
}

#[test]
fn all_is_well() {
    let seen = seen(state!("three"), Some(FOUR));
    assert_eq!(
        seen.said(),
        "3 machines, all up. 4 streams with three copies, all current.\n  \
         m1  10.0.0.2  up      ready   (this machine)\n  \
         m2  10.0.0.3  up      ready\n  \
         m3  10.0.0.4  up      ready\n"
    );
    assert!(seen.well());
}

#[test]
fn a_cluster_that_is_being_built_runs_nothing_before_its_third_machine() {
    let one = seen(state!("one"), None);
    assert_eq!(sentence(&one), "1 machine of 3 is up. Nothing runs before three are: each stream has three copies.");
    assert!(!one.well());
    // with five copies asked from the start, three machines are not enough
    let mut three: Value = serde_json::from_str(state!("three")).unwrap();
    for kept in three["kept"].as_array_mut().unwrap() {
        kept["data"].as_object_mut().unwrap().remove("account_details");
    }
    let list = |key: &str| three[key].as_array().unwrap().clone();
    let answers = Answers { servers: list("servers"), kept: list("kept"), streams: Some(Vec::new()), consumers: Vec::new(), groups: Vec::new(), dialled: Vec::new() };
    let me = Machine { name: "m1".into(), address: "10.0.0.2".parse().unwrap() };
    let five = Seen::of(&answers, &me, 5);
    assert_eq!(sentence(&five), "3 machines of 5 are up. Nothing runs before five are: each stream has five copies.");
    assert!(five.lacks() && !five.well());
    assert!(!Seen::of(&answers, &me, 3).lacks());
    // both runtimes are ready, and nothing can be stored
    let two = seen(state!("two-two-runtimes"), Some(&["NOTES"]));
    assert_eq!(sentence(&two), "2 machines of 3 are up. Nothing runs before three are: each stream has three copies.");
    assert!(!two.well());
}

#[test]
fn one_machine_of_three_is_lost() {
    for (answers, streams) in [
        // the stream that the lost machine led has no leader yet
        (state!("gone-1s"), "\nNo copy leads KV_PRICES: ask again in a few seconds.\n"),
        (state!("gone-10s"), "\n4 streams with three copies: those on m1 and m2 are current.\n"),
    ] {
        let seen = seen(answers, Some(FOUR));
        let said = seen.said();
        assert_eq!(sentence(&seen), "2 machines of 3 are up. If another one stops, everything waits.", "{said}");
        assert!(said.contains("\n  m3            gone    last heard "), "{said}");
        assert!(said.contains(streams), "{said}");
        let to_do = "\nOn m3: `docker compose up -d`, then `docker compose logs nats`.\n\
                     Replace m3, if it is lost: `vejas-runtime cluster invite --in-place-of m3`.\n";
        assert!(said.ends_with(to_do), "{said}");
        assert!(!seen.well());
    }
}

#[test]
fn a_stream_whose_only_copy_is_on_the_lost_machine_is_named() {
    let names = ["INVOICES", "KV_PRICES", "KV_STOCK", "LABELS", "ORDERS"];
    let with = |more: &[&'static str]| sentence(&seen(state!("hidden"), Some(&[&names[..], more].concat())));
    assert!(with(&["TAXES"]).contains(" LABELS and TAXES wait for one that is not. "));
    assert!(with(&["TAXES", "A", "B", "C"]).contains(" 5 streams wait for one that is not. "));
    let seen = seen(state!("hidden"), Some(&names));
    assert_eq!(
        sentence(&seen),
        "2 machines of 3 are up. LABELS waits for one that is not. If another one stops, everything waits."
    );
    assert!(seen.said().contains("\nLABELS has no copy on a machine that is up: it waits.\n"), "{}", seen.said());
}

#[test]
fn a_machine_that_is_left_alone_waits_for_a_second() {
    for answers in [state!("alone-15s"), state!("alone-restarted")] {
        let seen = seen(answers, None);
        let said = seen.said();
        assert_eq!(sentence(&seen), "1 machine of 3 is up. Everything waits until two are.", "{said}");
        assert!(!said.contains("current"), "{said}");
        assert!(!said.contains("cluster forget") && !said.contains("Replace"), "without a leader nothing is forgotten: {said}");
        assert!(!seen.well());
    }
}

/// Two are started again and the third is not: nobody has its name, which is
/// found from what the bus makes of it.
#[test]
fn a_machine_that_no_server_has_seen_is_still_named() {
    let seen = seen(state!("two-back"), Some(FOUR));
    let said = seen.said();
    assert!(said.contains("\n  m3            gone\n"), "{said}");
    assert_eq!(peer_id("m3"), "LuIoXmBr");
}

#[test]
fn a_copy_that_is_late_is_said_before_another_machine_stops() {
    let seen = seen(state!("catch-a"), Some(FOUR));
    assert_eq!(sentence(&seen), "Wait before another one stops: m3 still takes what the others have.");
    assert!(seen.said().contains("those on m1 and m2 are current, those on m3 not yet."), "{}", seen.said());
    assert!(!seen.well());
}

#[test]
fn a_stream_with_one_copy_is_named_and_the_cluster_is_well() {
    let names = ["INVOICES", "KV_PRICES", "KV_STOCK", "LABELS", "ORDERS"];
    let seen = seen(state!("three-one-copy"), Some(&names));
    assert_eq!(sentence(&seen), "3 machines, all up.");
    let said = seen.said();
    assert!(said.contains("\n4 streams with three copies, all current.\nLABELS has one copy, not three: "), "{said}");
    assert!(seen.well());
}

#[test]
fn a_runtime_that_takes_no_request_is_said() {
    let mut seen = seen(state!("three"), Some(FOUR));
    seen.machines[1].runtime = Runtime::Silent;
    assert_eq!(sentence(&seen), "3 machines are up, but the runtime of m2 does not answer.");
    assert!(seen.said().contains("\nOn m2: `docker compose up -d`, then `docker compose logs vejas`.\n"));
    assert!(!seen.well());
    seen.machines[2].runtime = Runtime::NotReady("the bus does not answer".into());
    assert_eq!(sentence(&seen), "3 machines are up, but the runtimes of m2 and m3 are not ready.");
    seen.machines[0].runtime = Runtime::Silent;
    assert_eq!(sentence(&seen), "3 machines are up, but no runtime is ready: no flow runs.");
}

/// A runtime that has only the published versions to read waits for the machine
/// that is missing: there is nothing to do about it.
#[test]
fn a_runtime_that_reads_the_versions_waits_with_the_bus() {
    let unread = |seen: &mut Seen| seen.machines[1].runtime = Runtime::NotReady("the published versions are not read yet".into());
    let log = "On m2: `docker compose up -d`, then `docker compose logs vejas`.";
    let mut three = seen(state!("three"), Some(FOUR));
    assert!(!three.lacks() && three.well());
    unread(&mut three);
    assert!(!three.lacks() && !three.well());
    assert_eq!(sentence(&three), "3 machines are up, but the runtime of m2 is not ready.");
    assert!(three.said().contains(log), "{}", three.said());
    let mut two = seen(state!("two-two-runtimes"), Some(FOUR));
    unread(&mut two);
    assert!(two.lacks());
    assert!(two.said().contains("not ready: the published versions are not read yet") && !two.said().contains(log), "{}", two.said());
}

/// The last words of an `invite` wait for what ends by itself, and not for a
/// machine that is missing, nor for a runtime that is not asked.
#[test]
fn what_ends_by_itself_is_waited_for() {
    let mut three = seen(state!("three"), Some(FOUR));
    assert!(three.well() && !three.settles());
    three.machines[2].runtime = Runtime::Silent;
    assert!(three.settles());
    for machine in &mut three.machines {
        machine.runtime = Runtime::AsksCertificate;
    }
    assert!(!three.well() && !three.settles());
    three.led = false;
    assert!(three.settles(), "{}", three.said());
    for (name, settles) in [(state!("gone-1s"), true), (state!("gone-10s"), false), (state!("one"), false), (state!("lost-two-one-came"), false)] {
        let seen = seen(name, Some(FOUR));
        assert_eq!(seen.settles(), settles, "{}", seen.said());
    }
}

#[test]
fn without_the_names_of_the_streams_nothing_is_called_current() {
    let seen = seen(state!("three"), None);
    assert_eq!(sentence(&seen), "3 machines, all up.");
    assert!(seen.said().contains("The bus did not give the list of its streams: ask again."), "{}", seen.said());
    assert!(!seen.well());
}

#[test]
fn why_nothing_answers() {
    let said = [Quiet::Unreached("10.0.0.2:4222: refused".into()), Quiet::Refused, Quiet::Mute].map(|quiet| quiet.said());
    assert!(said[0].starts_with("No server that this folder knows can be reached (10.0.0.2:4222: refused)"));
    assert!(said[1].starts_with("A server refuses the password of cluster.json"));
    assert!(said[2].starts_with("A server takes the connection and tells `sys` nothing"));
}

/// `answers` without what the machine `name` said, as when it is gone.
fn without(answers: &str, name: &str) -> String {
    let mut all: Value = serde_json::from_str(answers).unwrap();
    all["servers"].as_array_mut().unwrap().retain(|server| server["data"]["server_name"] != name);
    all["kept"].as_array_mut().unwrap().retain(|kept| kept["server"]["name"] != name);
    all.to_string()
}

/// The place that a new machine gets, as "m3 beside m1 m2, of 3".
fn place(answers: &str, streams: Option<&[&str]>, instead: Option<&str>) -> Result<String, String> {
    let place = seen(answers, streams).place(instead, false)?;
    assert!(place.others.iter().all(|other| other.address.is_ipv4()));
    let others: Vec<String> = place.others.into_iter().map(|other| other.name).collect();
    Ok(format!("{} beside {}, of {}", place.name, others.join(" "), place.servers))
}

#[test]
fn a_new_machine_has_a_name_that_none_had() {
    // while the cluster is built the bus has no leader, or keeps nothing
    assert_eq!(place(state!("one"), None, None), Ok("m2 beside m1, of 3".into()));
    assert_eq!(place(state!("two-two-runtimes"), None, None), Ok("m3 beside m1 m2, of 3".into()));
    assert_eq!(place(state!("three"), Some(FOUR), None), Ok("m4 beside m1 m2 m3, of 4".into()));
    // a copy that is late stops none that comes besides
    assert_eq!(place(state!("catch-a"), Some(FOUR), None), Ok("m4 beside m1 m2 m3, of 4".into()));
    // the highest number counts, and a name of another kind has none
    for (names, new) in [(["m1", "m7", "north"], "m8"), (["m1", "m12", "m3"], "m13"), (["m1", "m-9", "m"], "m2"), (["m1", "m99999999999", "M8"], "m2")] {
        let mut seen = seen(state!("three"), Some(FOUR));
        seen.machines.iter_mut().zip(names).for_each(|(machine, name)| machine.name = name.into());
        assert_eq!(seen.place(None, false).unwrap().name, new, "{names:?}");
    }
}

#[test]
fn the_name_of_the_highest_number_is_given_again_once_forgotten() {
    let seen = seen(state!("three"), Some(FOUR));
    assert!(seen.highest("m3") && !seen.highest("m2") && !seen.highest("m1"));
    assert!(seen.highest("m7") && !seen.highest("north"), "a name of no number is never given");
}

#[test]
fn a_new_machine_takes_the_place_of_one_that_is_lost_under_a_name_of_its_own() {
    assert_eq!(place(state!("gone-10s"), Some(FOUR), Some("m3")), Ok("m4 beside m1 m2, of 3".into()));
    assert_eq!(place(&with_a_fourth(Some(true)).to_string(), Some(FOUR), Some("m3")), Ok("m5 beside m1 m2 m4, of 4".into()));
    // the stream whose only copy it had is said, and does not stop it
    let names = ["INVOICES", "KV_PRICES", "KV_STOCK", "LABELS", "ORDERS"];
    assert_eq!(place(state!("hidden"), Some(&names), Some("m3")), Ok("m4 beside m1 m2, of 3".into()));
    assert_eq!(seen(state!("hidden"), Some(&names)).hidden, Some(vec!["LABELS".to_string()]));
}

#[test]
fn a_machine_that_is_down_is_started_or_replaced_first() {
    assert_eq!(
        place(state!("gone-10s"), Some(FOUR), None).unwrap_err(),
        "m3 is gone, and a new machine needs every other. There first: `docker compose up -d`. \
         If m3 is lost, the new machine takes its place: `vejas-runtime cluster invite --in-place-of m3`"
    );
    assert_eq!(
        place(state!("gone-10s"), Some(FOUR), Some("m2")).unwrap_err(),
        "m2 is up. If it is to be replaced, there first: `docker compose down`"
    );
    assert_eq!(
        place(state!("three"), Some(FOUR), Some("m7")).unwrap_err(),
        "the bus knows no machine m7, only m1, m2 and m3. A new machine that replaces none is invited without --in-place-of"
    );
    // two are gone, whether the bus names them or not
    for (answers, instead) in [(state!("alone-15s"), None), (state!("alone-restarted"), None), (state!("alone-15s"), Some("m2"))] {
        let why = place(answers, None, instead).unwrap_err();
        assert!(["m2 is gone", "m3 is gone too", "the bus knows no machine m2", "1 machine of 3 is up."].iter().any(|line| why.starts_with(line)), "{why}");
        assert!(!why.contains("cluster forget"), "without a leader nothing is forgotten: {why}");
    }
    // this machine's own server, from another's answers
    let here = place(&without(state!("three"), "m1"), Some(FOUR), None).unwrap_err();
    assert_eq!(here, "the server of this machine does not answer. Here: `docker compose up -d`, then invite");
}

/// What the servers of "gone-10s" say once a fourth machine is there: m3 is
/// gone, m2 leads them. `counts`: it counts m4, which has all it decided or not.
fn with_a_fourth(counts: Option<bool>) -> Value {
    let mut all: Value = serde_json::from_str(state!("gone-10s")).unwrap();
    all["servers"].as_array_mut().unwrap().push(serde_json::json!({"data": {"server_name": "m4", "host": "10.0.0.5"}}));
    for kept in all["kept"].as_array_mut().unwrap() {
        let meta = &mut kept["data"]["meta_cluster"];
        meta["cluster_size"] = 4.into();
        if let (Some(current), Some(others)) = (counts, meta["replicas"].as_array_mut()) {
            others.push(serde_json::json!({"name": "m4", "current": current, "active": 500_000_000, "peer": peer_id("m4")}));
        }
    }
    let m4 = serde_json::json!({"server": {"name": "m4"}, "data": {"meta_cluster": {"leader": "m2", "cluster_size": 4}}});
    all["kept"].as_array_mut().unwrap().push(m4);
    all
}

/// Change each group of `all`, the servers' own (`None`) or that of a stream,
/// as each machine tells it.
fn change(all: &mut Value, mut each: impl FnMut(&str, Option<&str>, &mut Value)) {
    for kept in all["kept"].as_array_mut().unwrap() {
        let teller = kept["server"]["name"].as_str().unwrap().to_string();
        each(&teller, None, &mut kept["data"]["meta_cluster"]);
        for account in kept["data"]["account_details"].as_array_mut().into_iter().flatten() {
            for stream in account["stream_detail"].as_array_mut().unwrap() {
                let name = stream["name"].as_str().unwrap().to_string();
                each(&teller, Some(&name), stream);
            }
        }
    }
}

/// Change a stream and each of its consumers.
fn with_consumers(stream: &mut Value, mut each: impl FnMut(&mut Value)) {
    each(stream);
    for consumer in stream["consumer_detail"].as_array_mut().into_iter().flatten() {
        each(consumer);
    }
}

fn leaving(all: &Value, name: &str, successor: Option<&str>) -> Leaving {
    seen(&all.to_string(), Some(FOUR)).leaving(name, successor, &|_| false)
}

#[test]
fn a_machine_that_is_lost_can_be_forgotten_once_three_others_are_up() {
    let all = with_a_fourth(Some(true));
    let can = Leaving::Can("LuIoXmBr".into());
    assert_eq!(leaving(&all, "m3", None), can);
    assert_eq!(leaving(&all, "m3", Some("m4")), can);
    assert_eq!((leaving(&all, "m2", None), leaving(&all, "m7", None)), (Leaving::Up, Leaving::Unknown));
    let seen_now = seen(&all.to_string(), Some(FOUR));
    assert!(seen_now.said().ends_with("\nForget m3, if it is lost: `vejas-runtime cluster forget m3`.\n"), "{}", seen_now.said());
    assert!(!seen_now.said().contains("--in-place-of"));
    assert_eq!(seen_now.names(), "m1, m2, m3 and m4");
    // the leader was started after m3 was gone: it knows it by its id alone
    let mut unheard = all.clone();
    change(&mut unheard, |_, _, group| {
        for peer in group["replicas"].as_array_mut().into_iter().flatten().filter(|peer| peer["name"] == "m3") {
            peer["name"] = "Server name unknown at this time (peerID: LuIoXmBr)".into();
            peer["active"] = 0.into();
        }
    });
    assert_eq!(leaving(&unheard, "m3", None), can);
}

/// A leader that dies while it removes a machine leaves the streams naming it.
#[test]
fn a_stream_that_names_a_machine_no_longer_counted_is_asked_once_it_is_led_and_current() {
    // the servers count m3 no more; `alter` changes a stream as its servers tell it
    let of = |alter: &dyn Fn(&str, &mut Value)| {
        let mut all = with_a_fourth(Some(true));
        change(&mut all, |_, stream, group| match stream {
            Some(stream) => alter(stream, group),
            None => {
                if let Some(others) = group["replicas"].as_array_mut() {
                    others.retain(|peer| peer["name"] != "m3");
                }
            }
        });
        leaving(&all, "m3", None)
    };
    let asked = |names: &[&str]| Leaving::Named(names.iter().map(|name| name.to_string()).collect());
    assert_eq!(of(&|_, _| {}), asked(FOUR));
    let without_a_leader = |stream: &str, group: &mut Value| {
        if stream == "ORDERS" {
            group["cluster"]["leader"] = Value::Null;
        }
    };
    assert_eq!(of(&without_a_leader), asked(&FOUR[..3]));
    let waits = "INVOICES still names m3, and no copy leads it or one of its copies is late: ask again in a few seconds";
    assert_eq!(of(&|_, group| group["cluster"]["leader"] = Value::Null), Leaving::Not(waits.into()));
    let late = |_: &str, group: &mut Value| {
        for peer in group["cluster"]["replicas"].as_array_mut().unwrap() {
            peer["current"] = false.into();
        }
    };
    assert_eq!(of(&late), Leaving::Not(waits.into()));
    // a consumer alone names it: its stream is asked
    let by_its_consumers = |_: &str, group: &mut Value| {
        group["cluster"]["replicas"].as_array_mut().unwrap().retain(|peer| peer["name"] != "m3");
    };
    assert_eq!(of(&by_its_consumers), asked(&["ORDERS"]));
}

/// Each copy that only the lost machine could complete keeps it, and so does
/// each sign that it is there.
#[test]
fn a_machine_is_not_forgotten_while_it_can_be_needed() {
    let of = |streams: bool, alter: &dyn Fn(&str, &mut Value)| {
        let mut all = with_a_fourth(Some(true));
        change(&mut all, |teller, stream, group| {
            if stream.is_some() == streams && stream.is_none_or(|stream| stream == "ORDERS") {
                alter(teller, group);
            }
        });
        leaving(&all, "m3", None)
    };
    let not = |why: &str| Leaving::Not(why.into());
    let first = "a new machine first, `vejas-runtime cluster invite --in-place-of m3`";
    let three: Value = serde_json::from_str(state!("gone-10s")).unwrap();
    assert_eq!(leaving(&three, "m3", None), not(&format!("three are to be up without m3, one for each copy of a stream, and 2 are: {first}")));
    assert_eq!(
        of(true, &|_, stream| stream["config"]["num_replicas"] = 5.into()),
        not(&format!("five are to be up without m3, one for each copy of a stream, and 3 are: {first}"))
    );
    assert_eq!(
        of(true, &|_, stream| stream["cluster"]["leader"] = Value::Null),
        not("no copy leads ORDERS, and m3 may have it: ask again in a few seconds")
    );
    let late = |_: &str, stream: &mut Value| {
        for peer in stream["cluster"]["replicas"].as_array_mut().unwrap() {
            peer["current"] = false.into();
        }
    };
    let Leaving::Not(why) = of(true, &late) else { panic!("a copy is late") };
    assert!(why.ends_with(" still takes what the others have, and m3 may have it: ask again in a few seconds"), "{why}");
    assert_eq!(
        of(false, &|_, meta| meta["leader"] = Value::Null),
        not("3 machines of 4 are up. They are choosing a leader: ask again in a few seconds.")
    );
    let heard = |nanos: u64| {
        of(false, &|_, meta| {
            for peer in meta["replicas"].as_array_mut().into_iter().flatten().filter(|peer| peer["name"] == "m3") {
                peer["active"] = nanos.into();
            }
        })
    };
    let just = "m3 was heard 2 s ago: ask again in a few seconds. If it is to go, there first: `docker compose down`";
    assert_eq!(heard(2_000_000_000), not(just));
    assert_eq!(heard(5_000_000_000), Leaving::Can("LuIoXmBr".into()));
    // its successor is among them first, with all that they decided
    for counts in [None, Some(false)] {
        assert_eq!(leaving(&with_a_fourth(counts), "m3", Some("m4")), not("the servers do not count m4 yet"));
    }
    assert_eq!(seen(&with_a_fourth(Some(true)).to_string(), None).leaving("m3", None, &|_| true), {
        not("the bus did not give the list of its streams, and m3 may have it: ask again in a few seconds")
    });
}

/// What the lost machine alone has a copy of goes with it only when a person
/// has read its name.
#[test]
fn what_has_its_only_copy_on_a_lost_machine_is_named_first() {
    let mut all = with_a_fourth(Some(true));
    all["alone"] = "one5".into();
    let names = ["INVOICES", "KV_PRICES", "KV_STOCK", "LABELS", "ORDERS"];
    let mut seen = seen(&all.to_string(), Some(&names));
    let only = ["LABELS".to_string(), "the consumer one5 of ORDERS".to_string()];
    assert_eq!(seen.hidden, Some(only.to_vec()), "a reader of the moment is not among them");
    let why = "LABELS and the consumer one5 of ORDERS have no copy on a machine that is up, and m3 may have the only one: \
               if its disk can be read, start m3 again. If not, they begin again with nothing: \
               `vejas-runtime cluster forget m3 --with-its-only-copies`";
    assert_eq!(seen.leaving("m3", None, &|_| false), Leaving::Not(why.into()));
    let one = "LABELS has no copy on a machine that is up, and m3 may have the only one: if its disk can be read, start m3 again. \
               If not, it begins again with nothing: `vejas-runtime cluster forget m3 --with-its-only-copies`";
    assert_eq!(seen.leaving("m3", None, &|kept| kept == only[1]), Leaving::Not(one.into()));
    assert_eq!(seen.leaving("m3", None, &|kept| only.iter().any(|said| said == kept)), Leaving::Can("LuIoXmBr".into()));
    assert!(seen.said().contains("\nThe consumer one5 of ORDERS has no copy on a machine that is up: it waits.\n"), "{}", seen.said());
    seen.hidden = Some(vec![only[1].clone()]);
    assert!(seen.said().starts_with("3 machines of 4 are up. The consumer one5 of ORDERS waits for one that is not. "), "{}", seen.said());
    for name in ["WsXly2qd", "6xjK3Z6w", "7ZglBsze_1", "YQVVaKqU_12"] {
        assert!(of_the_moment(name), "{name}");
    }
    for name in ["invoices", "Invoices", "one5", "flow_copy", "wsXly2qdZ", "invoices_1", "7ZglBsze_", "7ZglBsze_x1", "one5_1"] {
        assert!(!of_the_moment(name), "{name}");
    }
}

/// An empty machine has a vote: it comes once the others have everything.
#[test]
fn a_successor_waits_for_the_copies_of_the_others() {
    let first = |answers: &str, streams: Option<&[&str]>, instead: &str| {
        let why = place(answers, streams, Some(instead)).unwrap_err();
        why.strip_suffix(", and the new machine begins empty: ask again in a few seconds").unwrap_or(&why).to_string()
    };
    assert_eq!(first(state!("gone-1s"), Some(FOUR), "m3"), "no copy leads KV_PRICES");
    assert_eq!(first(state!("gone-10s"), None, "m3"), "the bus did not give the list of its streams");
    assert_eq!(first(&without(state!("catch-a"), "m2"), Some(FOUR), "m2"), "m3 still takes what the others have");
    // one that is up has not said what it keeps
    let mut mute: Value = serde_json::from_str(state!("gone-10s")).unwrap();
    mute["kept"].as_array_mut().unwrap().retain(|kept| kept["server"]["name"] != "m1");
    assert_eq!(first(&mute.to_string(), Some(FOUR), "m3"), "a machine has not said what it keeps");
}

/// A machine that was replaced and is started again is let in by the others,
/// and answers under the name that its successor has.
#[test]
fn a_machine_that_was_replaced_and_is_back_is_said_first() {
    let mut both: Value = serde_json::from_str(state!("three")).unwrap();
    let servers = both["servers"].as_array_mut().unwrap();
    let mut former = servers.iter().find(|server| server["data"]["server_name"] == "m2").unwrap().clone();
    former["data"]["host"] = "10.0.0.9".into();
    servers.push(former);
    let mut seen = seen(&both.to_string(), Some(FOUR));
    for machine in &mut seen.machines {
        machine.runtime = Runtime::Ready;
    }
    let at = seen.machines[1].address.unwrap();
    let sentence = format!(
        "2 machines are named m2, {at} and 10.0.0.9, and the bus counts them as one. \
         On the one that was replaced, or is not needed: `docker compose down`."
    );
    let said = seen.said();
    assert_eq!(said.lines().next(), Some(sentence.as_str()));
    assert!(!said.contains("up -d") && !said.contains("all up"), "nothing is to be started before: {said}");
    assert!(!seen.well());
    // neither a machine more nor a successor comes before it is settled
    assert_eq!(seen.place(None, false).unwrap_err(), sentence);
    assert_eq!(seen.place(Some("m2"), false).unwrap_err(), sentence);
    assert_eq!(seen.place(Some("m2"), true).unwrap_err(), sentence);
    seen.machines.last_mut().unwrap().server = Server::Gone(None);
    assert_eq!(seen.leaving("m3", None, &|_| true), Leaving::Not(sentence));
    // of the two, this machine is the one at the address of its folder
    seen.here = Machine { name: "m2".into(), address: "10.0.0.9".parse().unwrap() };
    let here: Vec<String> = seen.said().lines().filter(|line| line.contains("(this machine)")).map(String::from).collect();
    assert!(here.len() == 1 && here[0].contains("10.0.0.9"), "{here:?}");
}

/// A server that has just started, and finds no other, says that it leads all
/// that it keeps.
#[test]
fn a_server_that_names_no_other_leads_nothing() {
    let mut all: Value = serde_json::from_str(state!("three")).unwrap();
    change(&mut all, |teller, stream, group| {
        if teller == "m3" && stream.is_some() {
            with_consumers(group, |kept| kept["cluster"] = serde_json::json!({"leader": "m3"}));
        }
    });
    // what it did lead has no leader, and the rest the one that it had
    let without_a_leader = seen(&all.to_string(), Some(FOUR));
    let names: Vec<String> = without_a_leader.electing().into_iter().map(Kept::name).collect();
    assert_eq!(names, ["KV_STOCK", "the consumer flow_ship of ORDERS"]);
}

#[test]
fn a_server_that_keeps_no_streams_is_said() {
    let mut all: Value = serde_json::from_str(state!("three")).unwrap();
    for kept in all["kept"].as_array_mut().unwrap().iter_mut().filter(|kept| kept["server"]["name"] == "m3") {
        kept["data"] = serde_json::json!({"disabled": true});
    }
    let seen = seen(&all.to_string(), Some(FOUR));
    assert!(seen.said().contains("\n  m3  10.0.0.4  up, keeps no streams") && !seen.well(), "{}", seen.said());
    // its streams begin with its server, which runs
    assert!(seen.said().contains("\nOn m3: `docker compose restart nats`, then `docker compose logs nats`.\n"), "{}", seen.said());
    assert_eq!(seen.leaving("m3", None, &|_| true), Leaving::Up);
    assert_eq!(
        seen.place(None, false).unwrap_err(),
        "m3 is up and keeps no streams, and a new machine needs every other. There: `docker compose logs nats`"
    );
}

/// A cluster of five in the state of `answers`, with the streams that it gave.
fn five(answers: &str) -> Seen {
    let all: Value = serde_json::from_str(answers).unwrap();
    let streams: Vec<&str> = all["streams"].as_array().unwrap().iter().map(|name| name.as_str().unwrap()).collect();
    seen(answers, Some(&streams))
}

/// The refusal to forget `name`, of which nothing is accepted.
fn refusal(seen: &Seen, name: &str) -> String {
    match seen.leaving(name, None, &|_| false) {
        Leaving::Not(why) => why,
        other => panic!("{other:?}"),
    }
}

const FOUR_OF_FIVE: &str = "KV_VEJAS_PROPOSALS, KV_VEJAS_VERSIONS, VEJAS and VEJAS_TRACES";

#[test]
fn what_another_loss_costs_is_said_while_a_machine_is_gone() {
    assert_eq!(sentence(&five(state!("five"))), "5 machines, all up. 4 streams with three copies, all current.");
    let seen = five(state!("five-one-gone"));
    assert_eq!(sentence(&seen), "4 machines of 5 are up. Until m2 is back or forgotten, some streams wait if another one stops.");
    assert!(seen.said().contains("\nForget m2, if it is lost: `vejas-runtime cluster forget m2`.\n"), "{}", seen.said());
    // every group keeps its majority whichever machine stops
    let mut all: Value = serde_json::from_str(state!("five-one-gone")).unwrap();
    change(&mut all, |_, stream, group| {
        if stream.is_some() {
            with_consumers(group, |kept| {
                for peer in kept["cluster"]["replicas"].as_array_mut().unwrap().iter_mut().filter(|peer| peer["name"] == "m2") {
                    peer["name"] = "m4".into();
                }
            });
        }
    });
    let mut seen = five(&all.to_string());
    assert_eq!(sentence(&seen), "4 machines of 5 are up. Another one can stop.");
    // a stream of one copy has a line of its own
    (seen.kept[0].copies, seen.kept[0].have) = (1, BTreeSet::from(["m1".to_string()]));
    assert_eq!(sentence(&seen), "4 machines of 5 are up. Another one can stop.");
    // the third copy is on a machine that is no longer counted: m2 has nothing of it
    let mut seen = five(state!("five-one-gone"));
    for kept in seen.kept.iter_mut().filter(|kept| kept.have.contains("m2")) {
        kept.have.remove("m2");
        kept.have.insert("m9".into());
    }
    assert_eq!(sentence(&seen), "4 machines of 5 are up. Some streams wait if another one stops.");
}

#[test]
fn what_waits_for_two_machines_that_are_gone_is_told_apart_from_an_election() {
    let mut seen = five(state!("five-two-gone"));
    let said = seen.said();
    let waits = format!("3 machines of 5 are up. {FOUR_OF_FIVE} wait for one that is not. If another one stops, everything waits.");
    assert_eq!(sentence(&seen), waits);
    assert!(said.contains(&format!("\n{FOUR_OF_FIVE}: two of their three copies are on m2 and m3, which are gone.\n")), "{said}");
    assert!(!said.contains("No copy leads") && !said.contains("current"), "{said}");
    for name in ["m2", "m3"] {
        assert!(said.contains(&format!("\nForget {name}, if it is lost: `vejas-runtime cluster forget {name}`.\n")), "{said}");
        let why = format!(
            "{FOUR_OF_FIVE} wait for m2 or m3, which have two of their three copies: start one of them again. \
             If both are lost, they go on from the copies that are left, and what those lack is lost: \
             `vejas-runtime cluster forget {name} --with-its-only-copies`"
        );
        assert_eq!(refusal(&seen, name), why);
    }
    // the consumer goes with its stream, which is not named twice
    let none = seen.hidden.replace(vec![consumer_named("one5", "VEJAS")]);
    assert_eq!(sentence(&seen), waits);
    seen.hidden = none;
    let told = seen.waits_for("m2");
    assert_eq!(told, ["KV_VEJAS_PROPOSALS", "KV_VEJAS_VERSIONS", "VEJAS", "VEJAS_TRACES"]);
    let accepted = |kept: &str| told.iter().any(|said| said == kept);
    assert_eq!(seen.leaving("m2", None, &accepted), Leaving::Can("f7sDjKXP".into()));
    assert!(refusal(&seen, "m2").starts_with(FOUR_OF_FIVE));
    assert!(matches!(seen.leaving("m2", None, &|kept| kept != "VEJAS"), Leaving::Not(why) if why.starts_with("VEJAS waits for m2 or m3, which have two of its three copies: ")));
    // it does not keep a machine that it does not name from being forgotten
    let mut all: Value = serde_json::from_str(state!("five-two-gone")).unwrap();
    all["kept"][0]["data"]["meta_cluster"]["replicas"].as_array_mut().unwrap().push(serde_json::json!(
        {"name": "m6", "current": false, "active": 9_000_000_000u64, "peer": peer_id("m6")}
    ));
    // four of seven are up, a majority
    all["servers"].as_array_mut().unwrap().push(serde_json::json!({"data": {"server_name": "m7", "host": "10.0.0.8"}}));
    all["kept"].as_array_mut().unwrap().push(serde_json::json!({"server": {"name": "m7"}, "data": {"meta_cluster": {"cluster_size": 7}}}));
    assert_eq!(five(&all.to_string()).leaving("m6", None, &|_| false), Leaving::Can(peer_id("m6")));
    // a new machine cannot come while another is gone
    let streams = Some(&["KV_VEJAS_PROPOSALS", "KV_VEJAS_VERSIONS", "VEJAS", "VEJAS_TRACES"][..]);
    assert_eq!(
        place(state!("five-two-gone"), streams, Some("m2")).unwrap_err(),
        "m3 is gone too, and a new machine needs every other. There first: `docker compose up -d`. \
         If it is lost: `vejas-runtime cluster forget m3`"
    );
}

/// A majority of the copies is up: a leader comes by itself.
#[test]
fn a_group_that_is_choosing_its_leader_is_waited_for() {
    let mut all: Value = serde_json::from_str(state!("five-one-gone")).unwrap();
    change(&mut all, |_, stream, group| {
        if stream == Some("VEJAS") {
            group["cluster"]["leader"] = Value::Null;
        }
    });
    let seen = five(&all.to_string());
    assert_eq!(refusal(&seen, "m2"), "no copy leads VEJAS, and m2 may have it: ask again in a few seconds");
    assert!(seen.said().contains("\nNo copy leads VEJAS: ask again in a few seconds.\n"), "{}", seen.said());
    assert!(!seen.said().contains("copies are on"), "{}", seen.said());
    assert!(seen.waits_for("m2").is_empty());
    // what a copy leads waits for nobody, however few of them are known to be there
    let mut led = five(state!("five-one-gone"));
    for kept in &mut led.kept {
        (kept.copies, kept.have) = (5, BTreeSet::from(["m1".to_string(), "m2".to_string()]));
    }
    assert!(led.waiting().is_empty());
}

/// Five copies of each stream on five machines: with two gone the streams are
/// led, and no new machine can come before one of the two is forgotten.
#[test]
fn fewer_machines_than_copies_forget_one_of_two_that_are_gone() {
    let five_copies = |answers: &str| {
        let mut all: Value = serde_json::from_str(answers).unwrap();
        change(&mut all, |_, stream, group| {
            if stream.is_some() {
                group["config"]["num_replicas"] = 5.into();
            }
        });
        five(&all.to_string())
    };
    // three copies of five are a majority, once they have chosen a leader
    let mut led: Value = serde_json::from_str(state!("five-two-gone")).unwrap();
    change(&mut led, |teller, stream, group| {
        if teller == "m1" && stream.is_some() {
            with_consumers(group, |kept| {
                kept["cluster"] = serde_json::json!({"leader": "m1", "replicas": [
                    {"name": "m2", "current": false, "peer": peer_id("m2")},
                    {"name": "m3", "current": false, "peer": peer_id("m3")},
                    {"name": "m4", "current": true, "peer": peer_id("m4")},
                    {"name": "m5", "current": true, "peer": peer_id("m5")},
                ]});
            });
        }
    });
    let seen = five_copies(&led.to_string());
    assert_eq!(seen.leaving("m2", None, &|_| false), Leaving::Can("f7sDjKXP".into()));
    assert!(seen.said().contains("cluster forget m2`") && seen.said().contains("cluster forget m3`"), "{}", seen.said());
    // one that is alone to be gone gets a successor first
    let five_first = "five are to be up without m2, one for each copy of a stream, and 4 are: a new machine first";
    let seen = five_copies(state!("five-one-gone"));
    assert!(refusal(&seen, "m2").starts_with(five_first));
    assert!(seen.said().contains("--in-place-of m2") && !seen.said().contains("cluster forget"), "{}", seen.said());
    // one is enough here, and two are to come where a second one was lost
    assert_eq!(seen.short_of("m2", "m6"), None);
    let mut two = five_copies(state!("five-one-forgotten"));
    assert_eq!(
        two.short_of("m3", "m6").unwrap(),
        "m3 is forgotten once five machines are up, one for each copy of a stream, and with m6 there are four: invite the next one in the same way."
    );
    two.kept.iter_mut().for_each(|kept| kept.copies = 3);
    assert_eq!(two.short_of("m3", "m6"), None);
    // so does one of a cluster that is to make five copies of what comes next
    let mut seen = five(state!("five-one-gone"));
    seen.asked = 5;
    assert!(refusal(&seen, "m2").starts_with(five_first));
}

/// A machine that has no copy is named by its server's leader alone.
#[test]
fn a_machine_is_not_called_unknown_without_a_leader_and_a_word_of_every_machine() {
    let seen = five(state!("five-both-forgotten"));
    assert_eq!(seen.leaving("m2", None, &|_| false), Leaving::Unknown);
    assert_eq!(five(state!("five-one-forgotten")).leaving("m2", None, &|_| false), Leaving::Unknown);
    let mut unled: Value = serde_json::from_str(state!("five-both-forgotten")).unwrap();
    change(&mut unled, |_, stream, group| {
        if stream.is_none() {
            group["leader"] = Value::Null;
        }
    });
    let unled = five(&unled.to_string());
    let choosing = "They are choosing a leader: ask again in a few seconds.";
    assert_eq!(unled.leaving("m2", None, &|_| false), Leaving::Not(choosing.into()));
    assert_eq!(unled.place(Some("m2"), false).unwrap_err(), choosing);
    let mut mute: Value = serde_json::from_str(state!("five-both-forgotten")).unwrap();
    mute["kept"].as_array_mut().unwrap().retain(|kept| kept["server"]["name"] != "m4");
    let mute = five(&mute.to_string());
    let waits = "a machine has not said what it keeps: ask again in a few seconds";
    assert_eq!(mute.leaving("m2", None, &|_| false), Leaving::Not(waits.into()));
    assert_eq!(mute.place(Some("m2"), false).unwrap_err(), waits);
}

/// A stream that still names a machine that the servers count no more, and
/// waits for it, is asked once that is accepted.
#[test]
fn a_stream_that_waits_for_a_machine_no_longer_counted_is_asked_once_accepted() {
    let mut all: Value = serde_json::from_str(state!("five-two-gone")).unwrap();
    change(&mut all, |_, stream, group| {
        if stream.is_none() {
            if let Some(others) = group["replicas"].as_array_mut() {
                others.retain(|peer| peer["name"] != "m2");
            }
        }
    });
    let seen = five(&all.to_string());
    assert!(refusal(&seen, "m2").contains(" wait for m2 or m3, "));
    let names = ["KV_VEJAS_PROPOSALS", "KV_VEJAS_VERSIONS", "VEJAS", "VEJAS_TRACES"].map(String::from).to_vec();
    assert_eq!(seen.leaving("m2", None, &|_| true), Leaving::Named(names));
}

/// A cluster whose m2 and m3 are lost, in the state of `answers`.
fn lost(answers: &str) -> Seen {
    let all: Value = serde_json::from_str(answers).unwrap();
    let streams: Option<Vec<&str>> = all["streams"].as_array().map(|names| names.iter().map(|name| name.as_str().unwrap()).collect());
    seen(answers, streams.as_deref())
}

const BOTH: &str = "If m2 and m3 are lost for good: `vejas-runtime cluster invite --in-place-of m2 --with-its-name`, then the same for m3.";
const THIRD: &str = "If m3 is lost for good: `vejas-runtime cluster invite --in-place-of m3 --with-its-name`.";

/// The last machine says for some seconds that it still leads, and once it is
/// started again it has the others on its disk alone. They come again with their
/// names, and nobody is forgotten.
#[test]
fn a_machine_that_is_left_alone_says_how_the_others_come_again() {
    let states = [state!("lost-two-leads"), state!("lost-two-alone"), state!("lost-two-restarted")];
    for (answers, led) in states.into_iter().zip([true, false, false]) {
        let seen = lost(answers);
        let said = seen.said();
        assert_eq!((seen.led, seen.awaited()), (led, vec!["m2".to_string(), "m3".into()]), "{said}");
        assert_eq!(sentence(&seen), "1 machine of 3 is up. Everything waits until two are.");
        assert!(said.ends_with(&format!("\nOn m3: `docker compose up -d`, then `docker compose logs nats`.\n{BOTH}\n")), "{said}");
        assert!(!said.contains("cluster forget") && !said.contains("Replace"), "{said}");
        // whatever a person accepts to lose
        let stuck = format!("1 machine of 3 is up. Everything waits until two are. {BOTH}");
        for name in ["m2", "m3"] {
            assert_eq!(seen.leaving(name, None, &|_| true), Leaving::Not(stuck.clone()));
        }
        // a new name cannot be counted
        let gone = |who: &str| format!("{who}, and a new machine needs every other. There first: `docker compose up -d`. {BOTH}");
        assert_eq!(seen.place(None, false).unwrap_err(), gone("m2 is gone"));
        assert_eq!(seen.place(Some("m2"), false).unwrap_err(), gone("m3 is gone too"));
        let place = seen.place(Some("m2"), true).unwrap();
        assert_eq!((place.name.as_str(), place.servers), ("m2", 3));
        assert_eq!(place.others, [Machine { name: "m1".into(), address: "10.0.0.2".parse().unwrap() }]);
        assert_eq!(seen.place(Some("m3"), true).unwrap().name, "m3");
        assert_eq!(seen.place(Some("m1"), true).unwrap_err(), "m1 is up. If it is to be replaced, there first: `docker compose down`");
        assert_eq!(seen.holders(), ["m1"]);
    }
    // a name that they do not count is given to nobody
    assert_eq!(lost(state!("lost-two-restarted")).place(Some("m4"), true).unwrap_err(), format!("1 machine of 3 is up. Everything waits until two are. {BOTH}"));
}

/// One of the two is there again, empty: two machines of three are up and
/// neither can lead, whether the servers have a leader or not.
#[test]
fn the_second_machine_that_comes_again_waits_for_the_third() {
    let states = [state!("lost-two-one-came"), state!("lost-two-one-came-early"), state!("lost-two-one-came-at-once")];
    for (answers, led) in states.into_iter().zip([false, true, true]) {
        let seen = lost(answers);
        let said = seen.said();
        assert_eq!((seen.led, seen.awaited(), seen.holders()), (led, vec!["m3".to_string()], vec!["m1".to_string()]), "{said}");
        let waits = "2 machines of 3 are up, but m2 began empty: what has no leader waits for m3.";
        assert_eq!(sentence(&seen), waits);
        assert!(said.ends_with(&format!("\nOn m3: `docker compose up -d`, then `docker compose logs nats`.\n{THIRD}\n")), "{said}");
        assert!(!said.contains("cluster forget") && !said.contains("Replace") && !said.contains("No copy leads"), "{said}");
        assert_eq!(seen.leaving("m3", None, &|_| true), Leaving::Not(format!("{waits} {THIRD}")));
        assert_eq!(seen.place(Some("m3"), false).unwrap_err(), format!("{waits} {THIRD}"));
        let place = seen.place(Some("m3"), true).unwrap();
        let others: Vec<&str> = place.others.iter().map(|other| other.name.as_str()).collect();
        assert_eq!((place.name.as_str(), &others[..], place.servers), ("m3", &["m1", "m2"][..], 3));
    }
    let at_once = lost(state!("lost-two-one-came-at-once")).said();
    assert!(at_once.contains("\nKV_VEJAS_PROPOSALS and VEJAS_TRACES wait for m3: no copy leads them.\n"), "{at_once}");
    let early = lost(state!("lost-two-one-came-early")).said();
    assert!(early.contains("\nKV_VEJAS_PROPOSALS, VEJAS and VEJAS_TRACES wait for m3: no copy leads them.\n"), "{early}");
    // a consumer whose stream is led waits by itself
    let mut all: Value = serde_json::from_str(state!("lost-two-one-came-early")).unwrap();
    all["kept"][0]["data"]["account_details"][0]["stream_detail"][2]["cluster"]["leader"] = "m1".into();
    let alone = lost(&all.to_string()).said();
    let waiting = "\nKV_VEJAS_PROPOSALS, the consumer flow_copy of VEJAS and VEJAS_TRACES wait for m3: no copy leads them.\n";
    assert!(alone.contains(waiting), "{alone}");
}

/// A machine that did not answer may have what the others lack, and two that
/// have something choose a leader by themselves.
#[test]
fn only_a_machine_that_is_known_to_be_empty_makes_the_others_wait() {
    let empty = |alter: &dyn Fn(&mut Vec<Value>)| {
        let mut all: Value = serde_json::from_str(state!("lost-two-one-came")).unwrap();
        alter(all["groups"].as_array_mut().unwrap());
        let seen = lost(&all.to_string());
        (seen.empty.clone(), seen.place(Some("m3"), true).map(|place| place.name))
    };
    let (m2, choosing) = (BTreeSet::from(["m2".to_string()]), "2 machines of 3 are up. They are choosing a leader: ask again in a few seconds.");
    assert_eq!(empty(&|_| {}), (m2.clone(), Ok("m3".into())));
    // it knows no stream: what it says of theirs is not needed
    assert_eq!(empty(&|groups| drop(groups.pop())), (m2, Ok("m3".into())));
    // it did not say what it has of the servers' own group
    let own = |one: &Value| one["server"]["name"] == "m2" && one["data"]["SYS"].is_object();
    assert_eq!(empty(&|groups| groups.retain(|one| !own(one))), (BTreeSet::new(), Err(choosing.into())));
    // it has something of each group that m1 has
    let has_all = |groups: &mut Vec<Value>| {
        for account in ["SYS", "VEJAS"] {
            let of = |server: &str| groups.iter().position(|one| one["server"]["name"] == server && (account == "SYS") == (one["data"]["SYS"].is_object())).unwrap();
            let data = groups[of("m1")]["data"].clone();
            let m2 = of("m2");
            groups[m2]["data"] = data;
        }
    };
    assert_eq!(empty(&has_all), (BTreeSet::new(), Err(choosing.into())));
}

/// m1 had everything, and stopped after m2 and m3 came again: what they know of
/// its streams, or that they know of none, is not what it has. Its name is not
/// given again before a person accepts that it is lost.
#[test]
fn a_machine_that_has_the_only_copies_is_not_replaced_without_a_word() {
    let (up, alone) = ([state!("only-copies-gone"), state!("only-copies-gone-early")], [state!("left-with-nothing"), state!("left-with-nothing-early")]);
    let way = "`vejas-runtime cluster invite --in-place-of m1 --with-its-name --with-its-only-copies`";
    for answers in up {
        let seen = seen_from("m2", answers, None);
        let said = seen.said();
        assert_eq!(sentence(&seen), "2 machines of 3 are up, but m2 and m3 began empty: what has no leader waits for m1.");
        assert!(said.ends_with(&format!("\nIf m1 is lost for good, so is what the cluster held: {way}.\n")), "{said}");
        assert!(said.contains("\n  m1            gone\n") && !said.contains("choosing"), "{said}");
        assert_eq!((seen.awaited(), seen.holders()), (vec!["m1".to_string()], Vec::<String>::new()));
        let why = seen.only_there("m1").unwrap();
        assert!(why.contains("If its disk can be read, start m1 again: everything goes on.") && why.ends_with(way), "{why}");
        let place = seen.place(Some("m1"), true).unwrap();
        let others: Vec<&str> = place.others.iter().map(|other| other.name.as_str()).collect();
        assert_eq!((place.name.as_str(), &others[..], place.servers), ("m1", &["m2", "m3"][..], 3));
        // it has a name to give again, and no new one
        assert!(seen.place(None, false).unwrap_err().starts_with("m1 is gone, and a new machine needs every other."));
        assert!(matches!(seen.leaving("m1", None, &|_| true), Leaving::Not(_)));
    }
    for (answers, lost) in alone.into_iter().zip(["m1 and m3", "m1"]) {
        let seen = seen_from("m2", answers, None);
        let said = seen.said();
        assert_eq!(sentence(&seen), format!("1 machine of 3 is up, but m2 began empty: what has no leader waits for {lost}."));
        assert!(said.contains(" lost for good, so is what the cluster held: ") && said.contains(way), "{said}");
        assert!(seen.only_there("m1").is_some() && seen.place(Some("m1"), true).is_ok());
    }
    // m1 is there: what it has is what is left
    for answers in [state!("lost-two-one-came"), state!("lost-two-one-came-early"), state!("lost-two-alone")] {
        assert_eq!(lost(answers).only_there("m3"), None);
    }
}

/// Of one stream alone, the machines that are up have nothing: it is named.
#[test]
fn what_only_a_lost_machine_has_is_named() {
    let mut all: Value = serde_json::from_str(state!("only-copies-gone")).unwrap();
    let proposals = all["kept"][0]["data"]["account_details"][0]["stream_detail"][0]["cluster"]["raft_group"].as_str().unwrap().to_string();
    for one in all["groups"].as_array_mut().unwrap() {
        let of = one["data"].get_mut("VEJAS").and_then(Value::as_object_mut);
        of.into_iter().flatten().filter(|(name, _)| **name != proposals).for_each(|(_, group)| group["pindex"] = 7.into());
    }
    let seen = seen_from("m2", &all.to_string(), None);
    let said = seen.said();
    assert_eq!(seen.holders(), ["m2"], "{said}");
    let way = "`vejas-runtime cluster invite --in-place-of m1 --with-its-name --with-its-only-copies`";
    assert!(said.ends_with(&format!("\nIf m1 is lost for good, so is what KV_VEJAS_PROPOSALS held: {way}.\n")), "{said}");
    assert!(seen.only_there("m1").unwrap().starts_with("no machine that is up has what KV_VEJAS_PROPOSALS held, and m1 may have the only copy."));
}

/// A server that starts says its groups one after the other: what it has not
/// said yet is not empty.
#[test]
fn a_machine_that_starts_with_its_copies_did_not_begin_empty() {
    let mut all: Value = serde_json::from_str(state!("lost-two-one-came-early")).unwrap();
    let m2 = |one: &&mut Value| one["server"]["name"] == "m2" && one["data"].get("VEJAS").is_some();
    all["groups"].as_array_mut().unwrap().iter_mut().find(m2).unwrap()["data"]["VEJAS"] = serde_json::json!({});
    let seen = lost(&all.to_string());
    assert_eq!((seen.empty.clone(), seen.only_there("m3")), (BTreeSet::new(), None), "{}", seen.said());
}

/// The name is given again only while the servers cannot forget the one that had
/// it.
#[test]
fn a_name_is_not_given_again_while_its_machine_can_be_forgotten() {
    let again = |answers: &str, streams: Option<&[&str]>, name: &str| seen(answers, streams).place(Some(name), true).unwrap_err();
    let can = |name: &str| format!("{name} can be forgotten, and the new machine gets a name of its own: leave --with-its-name out");
    assert_eq!(again(state!("gone-10s"), Some(FOUR), "m3"), can("m3"));
    assert_eq!(again(state!("gone-1s"), Some(FOUR), "m3"), can("m3"));
    assert_eq!(five(state!("five-two-gone")).place(Some("m2"), true).unwrap_err(), can("m2"));
    assert_eq!(again(state!("three"), Some(FOUR), "m2"), "m2 is up. If it is to be replaced, there first: `docker compose down`");
    assert!(again(state!("three"), Some(FOUR), "m7").starts_with("the bus knows no machine m7, only m1, m2 and m3."));
}

/// Three machines of five are lost: each comes again, and its server counts
/// the five.
#[test]
fn three_lost_machines_of_five_come_again_one_after_the_other() {
    let all = without(&without(state!("five-two-gone"), "m4"), "m9");
    let seen = five(&all);
    let way = "If m2, m3 and m4 are lost for good: `vejas-runtime cluster invite --in-place-of m2 --with-its-name`, then the same for m3 and m4.";
    assert_eq!(sentence(&seen), "2 machines of 5 are up. Everything waits until three are.");
    assert!(seen.said().ends_with(&format!("\n{way}\n")), "{}", seen.said());
    let place = seen.place(Some("m3"), true).unwrap();
    let others: Vec<&str> = place.others.iter().map(|other| other.name.as_str()).collect();
    assert_eq!((place.name.as_str(), &others[..], place.servers), ("m3", &["m1", "m5"][..], 5));
    assert_eq!(seen.holders(), ["m1", "m5"]);
}

/// Two machines of five are up, too few for the servers, and a stream that has
/// two of its three copies there goes on all the same.
#[test]
fn a_stream_that_has_enough_of_its_copies_goes_on_below_the_majority() {
    let mut all: Value = serde_json::from_str(&without(&without(state!("five-two-gone"), "m4"), "m9")).unwrap();
    let led = serde_json::json!({"leader": "m1", "replicas": [{"name": "m5", "current": true, "active": 100}, {"name": "m2", "current": false, "active": 39612242023u64}]});
    let mut lead = |at: usize| {
        let m1 = all["kept"].as_array_mut().unwrap().iter_mut().find(|one| one["server"]["name"] == "m1").unwrap();
        m1["data"]["account_details"][0]["stream_detail"][at]["cluster"] = led.clone();
        five(&all.to_string())
    };
    let one = lead(0);
    assert_eq!(sentence(&one), "2 machines of 5 are up. Some streams go on, and nothing starts or changes until three are.");
    let waiting = "\nKV_VEJAS_VERSIONS, VEJAS and VEJAS_TRACES: two of their three copies are on m2 and m3, which are gone.\n";
    assert!(one.said().contains(waiting) && !one.said().contains("none takes a message"), "{}", one.said());
    let every = (1..4).map(&mut lead).last().unwrap();
    assert_eq!(sentence(&every), "2 machines of 5 are up. What runs goes on, and nothing starts or changes until three are.");
    assert!(every.said().contains("lost for good: `vejas-runtime cluster invite --in-place-of m2 --with-its-name`"), "{}", every.said());
}

/// A machine that is there is started first: with it, nobody may have to come
/// again.
#[test]
fn a_machine_that_is_there_is_started_before_another_comes_again() {
    // this machine's own server is down, and only m2 answers
    let mut here = lost(state!("lost-two-alone"));
    here.here = Machine { name: "m3".into(), address: "10.0.0.4".parse().unwrap() };
    assert!(here.said().ends_with("\nHere: `docker compose up -d`, then `docker compose logs nats`.\n"), "{}", here.said());
    assert_eq!(here.place(Some("m2"), true).unwrap_err(), "the server of this machine does not answer. Here: `docker compose up -d`, then invite");
    // one of the two runs without its streams
    let mut without = lost(state!("lost-two-alone"));
    without.machines[2].server = Server::WithoutStreams;
    let said = without.said();
    assert!(said.ends_with("\nOn m3: `docker compose restart nats`, then `docker compose logs nats`.\n"), "{said}");
    assert!(without.place(Some("m2"), true).unwrap_err().starts_with("m3 is up and keeps no streams, and a new machine needs every other."));
}

/// A group that waits names the machine it waits for, whichever one that is.
/// Once every machine is up it waits for nobody, and chooses a leader.
#[test]
fn what_waits_names_the_machine_that_is_not_up() {
    let waits = "\nKV_VEJAS_PROPOSALS, VEJAS and VEJAS_TRACES wait for m3: no copy leads them.\n";
    // its server runs without its streams
    let mut without = lost(state!("lost-two-one-came-early"));
    without.machines[2].server = Server::WithoutStreams;
    assert!(without.said().contains(waits), "{}", without.said());
    // it is this machine
    let mut here = lost(state!("lost-two-one-came-early"));
    here.here = Machine { name: "m3".into(), address: "10.0.0.4".parse().unwrap() };
    assert!(here.said().contains(waits), "{}", here.said());
    // it has come, empty too
    let mut all: Value = serde_json::from_str(state!("lost-two-one-came-early")).unwrap();
    all["servers"].as_array_mut().unwrap().push(serde_json::json!({"data": {"server_name": "m3", "host": "10.0.0.4"}}));
    for of in ["kept", "groups"] {
        let m2: Vec<Value> = all[of].as_array().unwrap().iter().filter(|one| one["server"]["name"] == "m2").cloned().collect();
        let m3 = m2.into_iter().map(|mut one| {
            one["server"]["name"] = "m3".into();
            one
        });
        all[of].as_array_mut().unwrap().extend(m3);
    }
    let came = lost(&all.to_string());
    let said = came.said();
    assert_eq!((came.up().len(), came.awaited()), (3, Vec::new()), "{said}");
    assert!(said.contains("\nNo copy leads VEJAS: ask again in a few seconds.\n") && !said.contains(" for : "), "{said}");
    assert!(!said.contains("--in-place-of") && !said.contains("without a leader"), "{said}");
}

/// For some seconds the last machine names leaders that are gone, or that came
/// again empty: a group is led by the one that says so itself.
#[test]
fn a_leader_that_only_the_others_name_leads_nothing() {
    let all: Value = serde_json::from_str(state!("lost-two-one-came-at-once")).unwrap();
    let streams = &all["kept"][0]["data"]["account_details"][0]["stream_detail"];
    assert_eq!((&streams[0]["cluster"]["leader"], &streams[3]["cluster"]["leader"]), (&"m2".into(), &"m3".into()));
    let seen = lost(&all.to_string());
    let unled: Vec<String> = seen.streams().filter(|kept| kept.on.is_empty()).map(Kept::name).collect();
    assert!([0, 3].iter().all(|at| unled.iter().any(|name| streams[*at]["name"] == name.as_str())), "{unled:?}");
    assert!(lost(state!("gone-10s")).streams().all(|kept| !kept.on.is_empty()));
}

/// m2 was replaced by m4 and forgotten, and started again with what it had: the
/// servers before 2.15 count it again for what it kept. Two of three machines
/// are then not half of what is counted.
#[test]
fn a_machine_counted_without_a_copy_is_said() {
    let seen = lost(state!("replaced-forgotten"));
    assert_eq!(
        seen.said(),
        "3 machines are up, but some streams wait if one stops.\n  \
         m1  10.0.0.2  up      ready   (this machine)\n  \
         m3  10.0.0.4  up      ready\n  \
         m4  10.0.0.5  up      ready\n\
         4 streams with three copies, all current.\n\
         KV_VEJAS_PROPOSALS, KV_VEJAS_VERSIONS, VEJAS and VEJAS_TRACES count m2 too, which has no copy of them.\n\
         Forget m2: `vejas-runtime cluster forget m2`.\n"
    );
    assert!(!seen.well());
    // each is asked to count its copies and no other: a stream by the
    // configuration that it has, a consumer without a word of its own
    let Leaving::Counted(asked) = seen.leaving("m2", None, &|_| false) else { panic!("{:?}", seen.leaving("m2", None, &|_| false)) };
    let subjects: Vec<&str> = asked.iter().map(|(subject, _)| subject.as_str()).collect();
    assert_eq!(
        subjects,
        [
            "$JS.API.STREAM.CREATE.KV_VEJAS_PROPOSALS",
            "$JS.API.STREAM.CREATE.KV_VEJAS_VERSIONS",
            "$JS.API.STREAM.CREATE.VEJAS",
            "$JS.API.CONSUMER.PAUSE.VEJAS.flow_copy",
            "$JS.API.STREAM.CREATE.VEJAS_TRACES",
        ]
    );
    assert_eq!(asked[2].1, r#"{"name":"VEJAS","num_replicas":3,"subjects":["vx.>"]}"#);
    assert_eq!(asked[3].1, "{}");
    // one that nothing counts is unknown, as before
    assert_eq!(seen.leaving("m9", None, &|_| false), Leaving::Unknown);
}

/// The same once m3 is gone: two of what is counted as four are up, and nothing
/// that counts four goes on.
#[test]
fn what_counts_a_machine_too_many_stands_still() {
    let seen = lost(state!("replaced-one-gone"));
    assert_eq!(
        seen.said(),
        "2 machines of 3 are up. KV_VEJAS_PROPOSALS, VEJAS and VEJAS_TRACES stand still. If another one stops, everything waits.\n  \
         m1  10.0.0.2  up      ready   (this machine)\n  \
         m3            gone    last heard 52 s ago\n  \
         m4  10.0.0.5  up      ready\n\
         KV_VEJAS_PROPOSALS, VEJAS and VEJAS_TRACES count m2 too, which has no copy of them.\n\
         On m3: `docker compose up -d`, then `docker compose logs nats`.\n\
         Forget m2: `vejas-runtime cluster forget m2`.\n\
         Replace m3, if it is lost: `vejas-runtime cluster invite --in-place-of m3`.\n"
    );
    assert!(matches!(seen.leaving("m2", None, &|_| false), Leaving::Counted(asked) if asked.len() == 4));
    // it does not choose a leader by itself
    assert!(seen.electing().is_empty() && !seen.settles());
}

/// m2 is up, without a copy of anything: it stays counted as long as it runs.
#[test]
fn a_former_machine_that_is_up_is_to_be_stopped_first() {
    let seen = lost(state!("replaced-back"));
    assert_eq!(
        seen.said(),
        "4 machines are up, but some streams wait if one stops.\n  \
         m1  10.0.0.2  up      ready   (this machine)\n  \
         m2  10.0.0.3  up      ready\n  \
         m3  10.0.0.4  up      ready\n  \
         m4  10.0.0.5  up      ready\n\
         4 streams with three copies, all current.\n\
         KV_VEJAS_PROPOSALS, KV_VEJAS_VERSIONS, VEJAS and VEJAS_TRACES count m2 too, which has no copy of them.\n\
         On m2: `docker compose down`, then `vejas-runtime cluster forget m2` here.\n"
    );
    assert_eq!(seen.leaving("m2", None, &|_| false), Leaving::Up);
    // one line says what to do there, whatever its runtime does
    let mut silent = lost(state!("replaced-back"));
    silent.machines.iter_mut().find(|machine| machine.name == "m2").unwrap().runtime = Runtime::Silent;
    assert_eq!(silent.to_do(), ["On m2: `docker compose down`, then `vejas-runtime cluster forget m2` here."]);
    // what is to be done by a person is not waited for
    assert!(!seen.well() && !seen.settles());
    // as it is said on m2 itself
    let mut there = lost(state!("replaced-back"));
    there.here = Machine { name: "m2".into(), address: "10.0.0.3".parse().unwrap() };
    assert!(there.said().contains("\nHere: `docker compose down`, then `vejas-runtime cluster forget m2` on another one.\n"), "{}", there.said());
}

/// A machine is lost while a former one, m2, runs and is counted: m2 makes up
/// the number, and is not to be stopped now.
#[test]
fn a_former_machine_stays_while_another_one_is_gone() {
    let mut all: Value = serde_json::from_str(&without(state!("replaced-back"), "m3")).unwrap();
    let groups = all["groups"].as_array_mut().unwrap();
    groups.retain(|one| one["server"]["name"] != "m3");
    // m1 leads each of them
    for one in groups {
        let state = if one["server"]["name"] == "m1" { "LEADER" } else { "FOLLOWER" };
        let of = one["data"].as_object_mut().unwrap().values_mut().flat_map(|groups| groups.as_object_mut().unwrap().values_mut());
        of.for_each(|group| group["state"] = state.into());
    }
    let replicas = json!([{"name": "m3", "current": false, "active": 20_000_000_000u64}, {"name": "m4", "current": true, "active": 1}]);
    change(&mut all, |teller, _, group| {
        let led = |of: &mut Value| {
            of["leader"] = "m1".into();
            of["replicas"] = if teller == "m1" { replicas.clone() } else { json!([]) };
        };
        match group.get("cluster").is_some() {
            true => with_consumers(group, |of| led(&mut of["cluster"])),
            false => led(group),
        }
    });
    let seen = lost(&all.to_string());
    let said = seen.said();
    assert!(said.contains("\n4 streams with three copies: those on m1 and m4 are current.\n"), "{said}");
    assert!(said.contains(" count m2 too, which has no copy of them.\nOn m3: `docker compose up -d`, then"), "{said}");
    assert!(said.ends_with("\nForget m3, if it is lost: `vejas-runtime cluster forget m3`.\n") && !said.contains("compose down"), "{said}");
    assert_eq!(seen.leaving("m2", None, &|_| false), Leaving::Up);
}

/// m3, a former machine, was stopped once m4 was gone: it is forgotten first, and
/// what counted it goes on.
#[test]
fn a_former_machine_that_is_stopped_is_forgotten_first() {
    let seen = lost(state!("counted-stopped"));
    assert_eq!(
        seen.said(),
        "2 machines of 3 are up. VEJAS stands still. If another one stops, everything waits.\n  \
         m1  10.0.0.2  up      ready   (this machine)\n  \
         m4            gone    last heard 2 min ago\n  \
         m5  10.0.0.6  up      ready\n\
         VEJAS counts m3 too, which has no copy of it.\n\
         On m4: `docker compose up -d`, then `docker compose logs nats`.\n\
         Forget m3: `vejas-runtime cluster forget m3`.\n\
         Replace m4, if it is lost: `vejas-runtime cluster invite --in-place-of m4`.\n"
    );
    assert!(matches!(seen.leaving("m3", None, &|_| false), Leaving::Counted(_)));
}

/// A group that counts as many machines as it has copies is being moved: the
/// one that it still counts makes none wait.
#[test]
fn a_copy_that_moves_is_not_one_too_many() {
    let mut all: Value = serde_json::from_str(state!("replaced-forgotten")).unwrap();
    for one in all["groups"].as_array_mut().unwrap() {
        for groups in one["data"].as_object_mut().unwrap().values_mut() {
            for group in groups.as_object_mut().unwrap().values_mut() {
                group["peers"].as_object_mut().unwrap().retain(|_, peer| peer["name"] != "m4");
            }
        }
    }
    let seen = lost(&all.to_string());
    assert!(seen.also().is_empty(), "{}", seen.said());
}

/// What a consumer is asked when somebody paused it: to stay so.
#[test]
fn a_consumer_that_is_paused_stays_so() {
    let paused = json!({"durable_name": "flow_copy", "pause_until": "2027-01-01T06:40:36Z"});
    let subject = "$JS.API.CONSUMER.PAUSE.VEJAS.flow_copy".to_string();
    assert_eq!(recount("VEJAS", Some("flow_copy"), &paused), (subject, r#"{"pause_until":"2027-01-01T06:40:36Z"}"#.into()));
    // a stream that is sealed cannot be asked for, nor changed
    let sealed = json!({"name": "OLD", "sealed": true});
    assert_eq!(recount("OLD", None, &sealed), ("$JS.API.STREAM.UPDATE.OLD".into(), sealed.to_string()));
}

/// A server that has just started, and finds no other, names no other copy than
/// its own: what its groups count is no proof that one has none.
#[test]
fn a_server_that_finds_no_other_does_not_say_who_has_no_copy() {
    let mut all: Value = serde_json::from_str(state!("replaced-forgotten")).unwrap();
    for of in ["servers", "kept", "groups"] {
        let m1 = |one: &Value| one["server"]["name"] == "m1" || one["data"]["server_name"] == "m1";
        all[of].as_array_mut().unwrap().retain(m1);
    }
    change(&mut all, |_, stream, group| {
        if stream.is_some() {
            group["cluster"]["replicas"] = json!([]);
            for consumer in group["consumer_detail"].as_array_mut().into_iter().flatten() {
                consumer["cluster"]["replicas"] = json!([]);
            }
        }
    });
    let seen = lost(&all.to_string());
    assert_eq!(seen.kept.iter().map(|kept| kept.have.len()).collect::<BTreeSet<_>>(), BTreeSet::from([1]));
    assert!(seen.also().is_empty() && !seen.said().contains("too, which"), "{}", seen.said());
}

/// For some seconds after a loss, what counts a machine too many still has its
/// leader: another one that stops makes it wait all the same.
#[test]
fn what_counts_a_machine_too_many_spares_none() {
    let mut all: Value = serde_json::from_str(state!("replaced-forgotten")).unwrap();
    for of in ["servers", "kept", "groups"] {
        all[of].as_array_mut().unwrap().retain(|one| one["server"]["name"] != "m3" && one["data"]["server_name"] != "m3");
    }
    // the streams still have their leader, on m1
    let seen = lost(&all.to_string());
    assert!(seen.kept.iter().all(|kept| !kept.also.is_empty()));
    assert_eq!(seen.spare(), "Until m3 is back or forgotten, some streams wait if another one stops.");
}

/// A machine whose server has just started has not said what it keeps: whether
/// the lost one can be forgotten is not known yet.
#[test]
fn a_name_is_not_refused_before_every_machine_has_said_what_it_keeps() {
    let mut all: Value = serde_json::from_str(state!("lost-two-one-came-at-once")).unwrap();
    for of in ["kept", "groups"] {
        all[of].as_array_mut().unwrap().retain(|one| one["server"]["name"] == "m1");
    }
    let wait = "a machine has not said what it keeps: ask again in a few seconds";
    assert_eq!(lost(&all.to_string()).place(Some("m3"), true).unwrap_err(), wait);
}

/// The cluster of three with, on each server, what it holds of the 2 GB that it
/// may: the figures and the fields of a real `JSZ`.
fn holding(held: [u64; 3]) -> Seen {
    let mut all: Value = serde_json::from_str(state!("three")).unwrap();
    for kept in all["kept"].as_array_mut().unwrap() {
        let machine = ["m1", "m2", "m3"].iter().position(|name| kept["server"]["name"] == *name).unwrap();
        kept["data"]["storage"] = json!(held[machine]);
        kept["data"]["config"] = json!({"max_storage": 2_000_000_000_u64});
    }
    seen(&all.to_string(), Some(FOUR))
}

const LOW: u64 = 999_992_831;
const PAST: u64 = 2_100_219_178;

fn remedy(on: &str, held: u64) -> String {
    format!("\n{on}: raise `max_file_store` in machine/nats.conf above {held}, then `docker compose kill -s HUP nats`.\n")
}

#[test]
fn a_server_that_is_past_what_it_may_keep_counts_as_a_lost_machine() {
    let one = holding([LOW, PAST, LOW]);
    let said = one.said();
    assert_eq!(
        sentence(&one),
        "m2 has no room left: its bus holds 2.1 GB of the 2 GB that it may. It takes nothing more: none of the others may stop."
    );
    assert!(said.ends_with(&remedy("On m2", PAST)), "{said}");
    assert!(!said.contains("Wait before"), "{said}");
    assert!(!one.well() && !one.settles(), "there is nothing to wait for");

    let two = holding([PAST, PAST, LOW]);
    let said = two.said();
    assert_eq!(
        sentence(&two),
        "m1 and m2 have no room left: that of m1 holds 2.1 GB of the 2 GB that it may and that of m2 holds 2.1 GB of the \
         2 GB that it may. Nothing is taken and nothing goes out, and a purge is refused."
    );
    assert!(said.contains(&remedy("Here", PAST)) && said.contains(&remedy("On m2", PAST)), "{said}");
    assert!(!said.contains("streams with") && !two.well(), "{said}");

    let three = holding([PAST, PAST, PAST]);
    let said = three.said();
    assert!(sentence(&three).starts_with("m1, m2 and m3 have no room left: "), "{said}");
    assert!(sentence(&three).ends_with("Nothing is taken and nothing goes out, and a purge is refused."), "{said}");
    assert_eq!(said.matches("docker compose kill -s HUP nats").count(), 3, "{said}");
    assert!(!three.well());
}

#[test]
fn a_server_near_what_it_may_keep_is_said_and_all_is_well() {
    let near = holding([LOW, 1_700_000_000, LOW]);
    let said = near.said();
    assert_eq!(sentence(&near), "3 machines, all up. 4 streams with three copies, all current.");
    assert!(said.ends_with("\nThe bus of m2 holds 1.7 GB of the 2 GB that it may: past that it takes nothing more.\n"), "{said}");
    assert!(near.well(), "{said}");
    // under 80 %, and without the figures, nothing is said of it
    for seen in [holding([1_599_999_999, LOW, LOW]), seen(state!("three"), Some(FOUR))] {
        assert!(!seen.said().contains("holds") && seen.well(), "{}", seen.said());
    }
}
