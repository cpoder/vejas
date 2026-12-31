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
        assert!(!said.contains("--in-place-of"), "a new machine needs every other: {said}");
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

/// `answers` without what the machine `name` said, as when it is gone.
fn without(answers: &str, name: &str) -> String {
    let mut all: Value = serde_json::from_str(answers).unwrap();
    all["servers"].as_array_mut().unwrap().retain(|server| server["data"]["server_name"] != name);
    all["kept"].as_array_mut().unwrap().retain(|kept| kept["server"]["name"] != name);
    all.to_string()
}

/// The place that a new machine gets, as "m3 beside m1 m2".
fn place(answers: &str, streams: Option<&[&str]>, instead: Option<&str>) -> Result<String, String> {
    let place = seen(answers, streams).place(instead)?;
    assert!(place.others.iter().all(|other| other.address.is_ipv4()));
    let others: Vec<String> = place.others.into_iter().map(|other| other.name).collect();
    Ok(format!("{} beside {}", place.name, others.join(" ")))
}

#[test]
fn a_new_machine_has_the_first_name_that_none_has() {
    // while the cluster is built the bus has no leader, or keeps nothing
    assert_eq!(place(state!("one"), None, None), Ok("m2 beside m1".into()));
    assert_eq!(place(state!("two-two-runtimes"), None, None), Ok("m3 beside m1 m2".into()));
    assert_eq!(place(state!("three"), Some(FOUR), None), Ok("m4 beside m1 m2 m3".into()));
    // a copy that is late stops none that comes besides
    assert_eq!(place(state!("catch-a"), Some(FOUR), None), Ok("m4 beside m1 m2 m3".into()));
}

#[test]
fn a_new_machine_takes_the_place_of_one_that_is_lost() {
    assert_eq!(place(state!("gone-10s"), Some(FOUR), Some("m3")), Ok("m3 beside m1 m2".into()));
    // the stream whose only copy it had is said, and does not stop it
    let names = ["INVOICES", "KV_PRICES", "KV_STOCK", "LABELS", "ORDERS"];
    assert_eq!(place(state!("hidden"), Some(&names), Some("m3")), Ok("m3 beside m1 m2".into()));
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
        "m2 is up, so its place is taken. If it is to be replaced, there first: `docker compose down`"
    );
    assert_eq!(
        place(state!("three"), Some(FOUR), Some("m7")).unwrap_err(),
        "the bus knows no machine m7, only m1, m2 and m3. A new machine that replaces none is invited without --in-place-of"
    );
    // two are gone, whether the bus names them or not
    for (answers, instead) in [(state!("alone-15s"), None), (state!("alone-restarted"), None), (state!("alone-15s"), Some("m2"))] {
        let why = place(answers, None, instead).unwrap_err();
        assert!(["m2 is gone", "m3 is gone too", "the bus knows no machine m2", "1 machine of 3 is up."].iter().any(|line| why.starts_with(line)), "{why}");
    }
    // this machine's own server, from another's answers
    let here = place(&without(state!("three"), "m1"), Some(FOUR), None).unwrap_err();
    assert_eq!(here, "the server of this machine does not answer. Here: `docker compose up -d`, then invite");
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
    assert_eq!(seen.place(None).unwrap_err(), sentence);
    assert_eq!(seen.place(Some("m2")).unwrap_err(), sentence);
    // of the two, this machine is the one at the address of its folder
    seen.here = Machine { name: "m2".into(), address: "10.0.0.9".parse().unwrap() };
    let here: Vec<String> = seen.said().lines().filter(|line| line.contains("(this machine)")).map(String::from).collect();
    assert!(here.len() == 1 && here[0].contains("10.0.0.9"), "{here:?}");
}
