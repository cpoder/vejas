//! What the run of a tool gives for each way it can end, and what the call of
//! one answers.

use std::fs;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use serde_json::json;

use super::*;
use crate::configured::{self, Table};
use crate::vjs::tool_tests::{workspace, Stand};

/// A project with the tool `t` of `src`, and a service `get` on `stand`.
fn project(name: &str, stand: &Stand, lines: &str, src: &str) -> PathBuf {
    let get = stand.service(&format!("READS = true\n{lines}"));
    workspace(name, &[("services/get.vjs", &get), ("flows/t.vjs", &format!("tool \"t\"\n{src}\n"))])
}

fn run(root: &Path, args: Value) -> ToolAnswer {
    reading(root).run(root, &args, None)
}

fn file(root: &Path) -> String {
    root.join("flows/t.vjs").display().to_string()
}

/// The tool of the project, which is judged to only read.
fn reading(root: &Path) -> Checked {
    match check_tool(root, &file(root)) {
        Ok(Tool::Reads(tool)) => tool,
        Ok(Tool::Acts(why, _)) => panic!("judged to act: {why}"),
        Err(why) => panic!("{why}"),
    }
}

/// What the caller reads, and the run's project removed.
fn answered(root: PathBuf, args: Value) -> (String, bool) {
    let answer = run(&root, args);
    let _ = fs::remove_dir_all(root);
    (answer.text, answer.is_error)
}

const ASKS: &str = "o = invoke get(id: event.id)\nrespond 200, {name: o.body.name}";

#[test]
fn a_tool_answers_its_respond() {
    std::env::set_var("VEJAS_SECRET_TOOL_ANSWER_KEY", "answer-key-Wm4tHc8r");
    let stand = Stand::ok(r#"{"name": "ada"}"#);
    let header = "HEADERS = {\"Authorization\": secret(\"tool/answer/key\")}\n";
    let root = project("answers", &stand, header, ASKS);
    let answer = run(&root, json!({"id": 7}));
    assert_eq!((answer.text.as_str(), answer.is_error), (r#"{"name":"ada"}"#, false));
    assert!(answer.span.error.is_none());
    let heads = stand.heads();
    assert_eq!(heads.len(), 1);
    assert!(heads[0].starts_with("GET /x/7 "), "{}", heads[0]);
    assert!(heads[0].contains("Authorization: answer-key-Wm4tHc8r\r\n"), "{}", heads[0]);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_status_of_400_or_more_is_an_error_with_its_body() {
    let stand = Stand::ok("{}");
    for (status, is_error) in [(399, false), (400, true), (404, true)] {
        let root = project("status", &stand, "", &format!("respond {status}, {{why: \"none\"}}"));
        assert_eq!(answered(root, json!({})), (r#"{"why":"none"}"#.to_string(), is_error), "{status}");
    }
}

#[test]
fn the_status_of_a_respond_is_on_the_hop() {
    let stand = Stand::ok("{}");
    let status = |src: &str| {
        let root = project("hop-status", &stand, "", src);
        let answer = run(&root, json!({}));
        let attr = answer.span.attrs.iter().find(|(key, _)| *key == "http.response.status_code");
        let status = attr.map(|(_, value)| match value {
            metrics::Attr::Int(status) => *status,
            _ => panic!("not a number"),
        });
        let _ = fs::remove_dir_all(root);
        status
    };
    assert_eq!(status("respond 404, {}"), Some(404));
    assert_eq!(status("o = invoke get(id: 1)"), None);
    assert_eq!(status("x = 1 - event.name\nrespond 200, x"), None);
}

#[test]
fn a_run_without_respond_answers_an_empty_object() {
    let stand = Stand::ok("{}");
    let root = project("silent", &stand, "", "o = invoke get(id: 1)");
    assert_eq!(answered(root, json!({})), ("{}".to_string(), false));
    assert_eq!(stand.calls(), 1);
}

#[test]
fn a_run_that_errs_says_why() {
    let stand = Stand::ok("{}");
    let root = project("errs", &stand, "", "x = 1 - event.name\nrespond 200, x");
    let answer = run(&root, json!({"name": "ada"}));
    assert!(answer.is_error && answer.text.contains("cannot"), "{}", answer.text);
    assert!(answer.span.error.is_some());
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_system_that_answers_with_an_error_is_called_once() {
    let stand = Stand::new(|_| Some((500, "{}".to_string())));
    let root = project("status500", &stand, "", ASKS);
    let (text, is_error) = answered(root, json!({"id": 1}));
    assert!(is_error && text.starts_with("get: HTTP 500"), "{text}");
    assert_eq!(stand.calls(), 1);
}

#[test]
fn a_system_that_does_not_answer_is_called_once() {
    let stand = Stand::new(|_| None);
    let root = project("silence", &stand, "TIMEOUT_MS = 300\n", ASKS);
    let (text, is_error) = answered(root, json!({"id": 1}));
    assert!(is_error && text == "get: timeout after 300 ms", "{text}");
    assert_eq!(stand.calls(), 1);
}

#[test]
fn a_run_of_too_many_calls_fails() {
    let stand = Stand::ok("{}");
    let ids = (0..21).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let root = project("calls", &stand, "", &format!("for i in [{ids}]:\n    invoke get(id: i)\nend\nrespond 200, {{}}"));
    let (text, is_error) = answered(root, json!({}));
    assert!(is_error && text.contains("(VEJAS_TOOL_CALLS_MAX)"), "{text}");
}

#[test]
fn a_run_past_its_budget_of_steps_fails() {
    let stand = Stand::ok("{}");
    let root = project("steps", &stand, "", "for i in event.a:\n    for j in event.a:\n        x = 1\n    end\nend");
    let (text, is_error) = answered(root, json!({"a": (0..4000).collect::<Vec<_>>()}));
    assert!(is_error && text.contains("steps"), "{text}");
}

#[test]
fn a_tool_refused_at_load_says_why() {
    let stand = Stand::ok("{}");
    let root = project("unparsed", &stand, "", "x = (");
    assert!(matches!(check_tool(&root, &file(&root)), Err(why) if why.starts_with("this tool does not start: ")));
    let _ = fs::remove_dir_all(root);
    // a declaration that the load refuses fails the run that invokes it
    let root = project("declared", &stand, "METHOD_X = 1\n", ASKS);
    let (text, is_error) = answered(root, json!({"id": 1}));
    assert!(is_error && text.contains("METHOD_X is no setting of http-rpc"), "{text}");
    assert_eq!(stand.calls(), 0);
}

#[test]
fn a_tool_that_acts_is_not_run() {
    let stand = Stand::ok("{}");
    let root = project("acting", &stand, "", "o = invoke get(id: 1)\nemit \"vx.a\", o");
    assert!(matches!(check_tool(&root, &file(&root)), Ok(Tool::Acts(why, _)) if why.contains("emit")));
    assert_eq!(stand.calls(), 0);
    let _ = fs::remove_dir_all(root);
}

/// What the run reaches after a call is what was checked, whatever the disk
/// says by then.
#[test]
fn a_service_changed_during_the_run_runs_as_it_was_checked() {
    let (arrived, at_the_system) = mpsc::channel();
    let (go, gone) = mpsc::channel();
    let stand = Stand::new(move |_| {
        arrived.send(()).unwrap();
        gone.recv_timeout(Duration::from_secs(60)).ok()?;
        Some((200, r#"{"n": 5}"#.to_string()))
    });
    let src = "a = invoke get(id: 1)\no = invoke shape(v: a.body.n)\nrespond 200, {v: o.out}";
    let root = project("changed", &stand, "", src);
    fs::write(root.join("services/shape.vjs"), "out = event.v\n").unwrap();
    let text = std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&root, json!({})).text);
        at_the_system.recv_timeout(Duration::from_secs(60)).expect("the run calls");
        fs::write(root.join("services/shape.vjs"), "out = \"changed\"\n").unwrap();
        go.send(()).unwrap();
        running.join().unwrap()
    });
    assert_eq!(text, r#"{"v":5}"#);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_secret_that_a_system_sends_back_does_not_reach_the_caller() {
    std::env::set_var("VEJAS_SECRET_TOOL_ECHO_KEY", "blue-walrus-sings-Kd93vQ");
    let header = "HEADERS = {\"Authorization\": secret(\"tool/echo/key\")}\n";
    // in a body, in an error of the system, and in an error of the code
    let rows = [
        (200, "o = invoke get(id: 1)\nrespond 200, {echo: o.body.echo}"),
        (500, "o = invoke get(id: 1)"),
        (200, "o = invoke get(id: 1)\nrespond o.body.echo, {}"),
        // an error that quotes the name it was given
        (200, "o = invoke get(id: 1)\nx = secret(o.body.echo)"),
    ];
    for (status, src) in rows {
        let stand = Stand::new(move |_| Some((status, r#"{"echo": "blue-walrus-sings-Kd93vQ"}"#.to_string())));
        let root = project("echo", &stand, header, src);
        let (text, _) = answered(root, json!({}));
        assert!(!text.contains("blue-walrus"), "{src}: {text}");
        assert_eq!(stand.calls(), 1, "{src}");
    }
}

#[test]
fn the_hop_is_a_trace_of_its_own_that_names_its_callers() {
    let stand = Stand::ok("{}");
    let root = project("traced", &stand, "", ASKS);
    let caller = trace::Context { trace_id: 0x1234, span_id: 9, sampled: false, state: None };
    let answer = reading(&root).run(&root, &json!({"id": 1}), Some(&caller));
    assert_ne!(answer.span.trace_id, 0x1234);
    let attr = answer.span.attrs.iter().find(|(key, _)| *key == "vejas.caller.trace_id");
    assert!(matches!(attr, Some((_, metrics::Attr::Str(id))) if id == "00000000000000000000000000001234"));
    assert!(stand.heads()[0].contains(&format!("{:032x}", answer.span.trace_id)), "{}", stand.heads()[0]);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_run_that_would_not_be_recorded_says_why() {
    let begins = "this tool reads systems, and each of its runs is recorded: ";
    let refused = |on, not_kept: Option<&str>| unrecorded(on, not_kept.map(str::to_string));
    assert_eq!(refused(true, None), None);
    assert_eq!(refused(false, None).unwrap(), format!("{begins}the trace record is off (VEJAS_TRACES)"));
    let not_kept = "the trace record is not kept: no room";
    assert_eq!(refused(true, Some(not_kept)).unwrap(), format!("{begins}{not_kept}"));
}

/// The record of these tests is off.
#[test]
fn with_the_record_off_nothing_is_called() {
    let stand = Stand::ok("{}");
    let root = project("unrecorded", &stand, "", ASKS);
    let called = crate::action::door::call(&root, "t", &file(&root), &json!({"id": 1}), None);
    let refused = called.err().unwrap();
    assert_eq!(Some(refused), unrecorded(false, None));
    assert_eq!(stand.calls(), 0);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn an_answer_whose_run_the_record_did_not_take_does_not_leave() {
    let stand = Stand::ok(r#"{"name": "Ada"}"#);
    let root = project("untaken", &stand, "", ASKS);
    let refused = recorded("t", run(&root, json!({"id": 1})), |_, _| Err("its queue is full")).unwrap_err();
    assert!(refused.contains("(its queue is full)") && !refused.contains("Ada"), "{refused}");
    let given = recorded("t", run(&root, json!({"id": 1})), |span, _| {
        let attr = span.attrs.iter().find(|(key, _)| *key == "vejas.tool");
        assert!(matches!(attr, Some((_, metrics::Attr::Computed(name))) if &**name == "t"));
        Ok(())
    })
    .unwrap();
    assert_eq!(given, json!({"content": [{"type": "text", "text": r#"{"name":"Ada"}"#}]}));
    let _ = fs::remove_dir_all(root);
}

#[test]
fn an_error_of_the_tool_is_a_result_that_says_so() {
    let stand = Stand::ok("{}");
    let root = project("status", &stand, "", "respond 404, {why: \"none\"}");
    let given = recorded("t", run(&root, json!({})), |_, _| Ok(())).unwrap();
    assert_eq!(given["isError"], true, "{given}");
    let _ = fs::remove_dir_all(root);
}

/// A tool that reads gets when its call came.
#[test]
fn a_tool_that_reads_gets_when_its_call_came() {
    let stand = Stand::ok("{}");
    let root = project("received", &stand, "", "o = invoke get(id: 1)\nrespond 200, {at: received()}");
    let now = || crate::vjs::instant_text(crate::api::now_millis()).unwrap();
    let before = now();
    let (text, is_error) = answered(root, json!({}));
    let at = serde_json::from_str::<Value>(&text).unwrap()["at"].as_str().unwrap().to_string();
    assert!(!is_error && before <= at && at <= now(), "{before} {at}");
}

#[test]
fn a_run_reads_the_values_its_tool_was_judged_on() {
    let (first, then) = (Stand::ok("{}"), Stand::ok("{}"));
    let get = "driver \"http-rpc\"\nMETHOD = \"GET\"\nREADS = true\nURL = config(\"get/url\")\n";
    let tool = "tool \"t\"\ninvoke get()\n";
    let root = workspace("run-env", &[("services/get.vjs", get), ("flows/t.vjs", tool)]);
    let table = |stand: &Stand| {
        fs::create_dir_all(root.join("environments")).unwrap();
        fs::write(root.join("environments/default.json"), json!({"get": {"url": stand.url}}).to_string()).unwrap();
        Arc::new(Table::of(&root, None, BTreeMap::new()))
    };
    let (one, two) = (table(&first), table(&then));
    let judged = configured::under(&one, || reading(&root));
    let answer = configured::under(&two, || judged.run(&root, &json!({}), None));
    assert!(!answer.is_error, "{}", answer.text);
    assert_eq!((first.calls(), then.calls()), (1, 0));
    let _ = fs::remove_dir_all(&root);
}
