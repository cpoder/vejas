//! `received()` at each door that runs a flow (ADR-0053, point 4): what it is
//! given there, and what it answers with.

use super::*;

/// 2027-01-01T00:39:12.123Z.
const CAME: i64 = 1_798_763_952_123;
const AT: &str = "2027-01-01T00:39:12.123Z";
const FLOW: &str = "source \"vx.rcv\"\nemit \"vx.o\", {at: received()}\n";

/// A project of its own with `src` as `flows/<name>.vjs`.
fn project(name: &str, src: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-received-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(root.join("flows").join(format!("{name}.vjs")), src).unwrap();
    root
}

#[test]
fn an_api_flow_gets_when_its_request_came() {
    let root = project("rcv_api", "api \"POST /rcv\"\nrespond 200, {at: received()}\n");
    let file = root.join("flows/rcv_api.vjs").display().to_string();
    let call = ApiCall { body: b"{}".to_vec(), params: serde_json::Map::new(), headers: Vec::new(), request: json!({}), recorded_path: "/".into(), received: CAME };
    let flow = versions::running(&root, std::path::Path::new(&file)).unwrap();
    let (code, out, _) = run_api_flow(&root, &file, &flow, call, "POST", None);
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!((code, out), (200, format!("{{\"at\":\"{AT}\"}}")));
}

#[test]
fn a_shown_run_gets_the_instant_it_is_given_and_says_it() {
    let root = project("rcv_shown", FLOW);
    let Shown { emits, received: read, .. } = run_flow_on_input(&root, "flows/rcv_shown.vjs", &json!({}), None, CAME).unwrap();
    assert_eq!((&emits[0]["payload"]["at"], read), (&json!(AT), Some(CAME)));
    // `vejas_run_flow` takes it as an argument, else the moment
    let registry: Registry = Default::default();
    let call = |args: Value| {
        let answer = mcp_call(&root, &registry, "vejas_run_flow", &args, None, None)?;
        Ok::<Value, String>(serde_json::from_str(answer["content"][0]["text"].as_str().unwrap()).unwrap())
    };
    let given = call(json!({"file": "flows/rcv_shown.vjs", "input": {}, "received": "2027-01-01T01:39:12.123+01:00"})).unwrap();
    assert_eq!((&given["received"], &given["emits"][0]["payload"]["at"]), (&json!(AT), &json!(AT)));
    let moment = call(json!({"file": "flows/rcv_shown.vjs", "input": {}})).unwrap();
    assert_eq!(moment["received"], moment["emits"][0]["payload"]["at"]);
    assert!(moment["received"].as_str().unwrap() > "2026", "{moment}");
    let refused = call(json!({"file": "flows/rcv_shown.vjs", "input": {}, "received": "noon"})).unwrap_err();
    let _ = std::fs::remove_dir_all(&root);
    assert!(refused.starts_with("received: "), "{refused}");
}

#[test]
fn the_preview_of_a_fixture_says_the_moment_it_took() {
    let root = project("rcv_preview", FLOW);
    let fixture = fixture_path_for(&root.join("flows/rcv_preview.vjs"));
    std::fs::create_dir_all(fixture.parent().unwrap()).unwrap();
    std::fs::write(&fixture, "{}").unwrap();
    let out: Value = serde_json::from_str(&preview_json(&root, "flows/rcv_preview.vjs").unwrap()).unwrap();
    assert_eq!(out["received"], out["emits"][0]["payload"]["at"], "{out}");
    assert!(out["received"].is_string(), "{out}");
    std::fs::write(root.join("flows/rcv_preview.vjs"), "source \"vx.rcv\"\nemit \"vx.o\", {}\n").unwrap();
    let out: Value = serde_json::from_str(&preview_json(&root, "flows/rcv_preview.vjs").unwrap()).unwrap();
    let _ = std::fs::remove_dir_all(&root);
    assert!(out.get("received").is_none(), "{out}");
}

/// Both versions of a canary run the message with its own instant: a flow that
/// emits it is no change.
#[test]
fn each_version_that_runs_a_message_gets_the_same_instant() {
    let prog = vjs::parse(FLOW).unwrap();
    let root = std::env::temp_dir();
    let run = || shadow_emits(&prog, &json!({}), &root, "default", None, Some(CAME), &mut budget::Call::default());
    assert_eq!(run()["emits"][0]["payload"]["at"], AT);
    assert_eq!(run(), run());
}

#[test]
fn a_golden_case_says_when_its_message_arrived() {
    let root = project("rcv_case", FLOW);
    let flow = root.join("flows/rcv_case.vjs").display().to_string();
    let case = |more: Value| {
        let mut case = json!({"flow": flow, "input": {}, "expect_emits": [{"subject": "vx.o", "payload": {"at": AT}}]});
        case.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let path = root.join("case.json");
        std::fs::write(&path, case.to_string()).unwrap();
        crate::command_line::run_case(&path)
    };
    assert_eq!(case(json!({"received": AT})), Ok(()));
    let unsaid = "the flow reads `received()`: say when its message arrived, \"received\": \"2027-01-01T00:39:12.123Z\"";
    assert_eq!(case(json!({})), Err(unsaid.to_string()));
    assert_eq!(case(json!({"expect_error": "no message"})), Err(unsaid.to_string()));
    let refused = case(json!({"received": "noon"})).unwrap_err();
    let _ = std::fs::remove_dir_all(&root);
    assert!(refused.starts_with("its \"received\": "), "{refused}");
}

/// The case captured from an event says when that event arrived, as its
/// delivery says it: a replay's is the first message's.
#[test]
fn a_captured_case_keeps_when_its_event_arrived() {
    let root = project("rcv_capture", FLOW);
    let event = json!({"id": 1});
    let bytes = serde_json::to_vec(&event).unwrap();
    let delivery = vejas_connector::bus::Delivery {
        delivered: 1,
        number: 1,
        stream_seq: 9,
        replay_of: Some(3),
        stored: Some(1_900_000_000_000_000_000),
        replay_stored: Some(CAME),
        more: 0,
    };
    record_trace("flow:rcv_capture", "vx.rcv", true, None, vec![], "{}".into(), Some((&bytes, &event)), None, Some(delivery));
    let events: Value = serde_json::from_str(&events_json(Some("flow:rcv_capture"))).unwrap();
    let seq = events["events"][0]["seq"].as_u64().unwrap();
    let out = golden_from_event(&root, "flow:rcv_capture", seq, None).map_err(|refused| refused.1).unwrap();
    let case = std::fs::read_to_string(root.join("tests/vjs").join(out["case"].as_str().unwrap())).unwrap();
    let _ = std::fs::remove_dir_all(&root);
    let case: Value = serde_json::from_str(&case).unwrap();
    assert_eq!((&case["received"], &case["expect_emits"][0]["payload"]["at"]), (&json!(AT), &json!(AT)), "{case}");
}
