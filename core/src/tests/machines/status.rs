//! The answers in `answers/` are those of real servers (2.14.11), cut to what
//! is read, one file for each state of a cluster.

use super::*;

const FOUR: &[&str] = &["INVOICES", "KV_PRICES", "KV_STOCK", "ORDERS"];

/// The cluster in the state of `answers`, seen from m1, its runtimes ready.
fn seen(answers: &str, streams: Option<&[&str]>) -> Seen {
    let all: Value = serde_json::from_str(answers).unwrap();
    let answers = Answers {
        servers: all["servers"].as_array().unwrap().clone(),
        kept: all["kept"].as_array().unwrap().clone(),
        streams: streams.map(|names| names.iter().map(|name| name.to_string()).collect()),
    };
    let me = Machine { name: "m1".into(), address: "10.0.0.2".parse().unwrap() };
    let mut seen = Seen::of(&answers, &me, 3);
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
        assert!(said.ends_with("On m3: `docker compose up -d`, then `docker compose logs nats`.\n"), "{said}");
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
