use std::cell::{Cell, RefCell};
use std::fs;

use super::super::action_tests::{Fake, System, CLOSE};
use super::*;

const READS: &str = "o = invoke get(id: event.id)\nrespond 200, {n: o.body.n}";

/// A door with a queue in memory: what it was asked, in order.
struct Desk<'a> {
    world: &'a Fake,
    asked: RefCell<Vec<&'static str>>,
    /// What each step answers.
    run: Cell<bool>,
    pending: RefCell<Option<Value>>,
    takes: Cell<bool>,
    kept: Cell<bool>,
    queued: RefCell<Vec<Value>>,
}

impl<'a> Desk<'a> {
    fn new(world: &'a Fake) -> Desk<'a> {
        Desk {
            world,
            asked: RefCell::default(),
            run: Cell::new(true),
            pending: RefCell::default(),
            takes: Cell::new(true),
            kept: Cell::new(true),
            queued: RefCell::default(),
        }
    }

    fn took(&self) -> Vec<&'static str> {
        self.asked.take()
    }
}

impl Door for Desk<'_> {
    type World = Fake;
    fn world(&self) -> &Fake {
        self.world
    }
    fn may_run(&self) -> Result<(), String> {
        self.asked.borrow_mut().push("may_run");
        self.run.get().then_some(()).ok_or_else(|| "not now".to_string())
    }
    fn waiting(&self, _: &Path, _: &str, _: &Value) -> Result<Option<Value>, String> {
        self.asked.borrow_mut().push("waiting");
        Ok(self.pending.borrow().clone())
    }
    fn submit(&self, asked: &Asked) -> Result<Value, String> {
        self.asked.borrow_mut().push("submit");
        if !self.takes.get() {
            return Err("the queue is full".to_string());
        }
        let mut record = asked.json();
        record["kind"] = json!("action");
        record["status"] = json!("pending");
        record["created_at"] = json!(1000);
        self.queued.borrow_mut().push(record.clone());
        Ok(record)
    }
    fn keep(&self, _: metrics::Span, _: record::Extras) -> Result<(), &'static str> {
        self.asked.borrow_mut().push("keep");
        self.kept.get().then_some(()).ok_or("the bus is away")
    }
}

fn file(system: &System) -> String {
    system.root.join("flows/action_t.vjs").display().to_string()
}

fn ask(desk: &Desk, system: &System, public: bool, approvable: bool, args: Value) -> Result<Called, String> {
    call_in(desk, public, approvable, &system.root, "t", &file(system), &args, None)
}

fn answered(called: Result<Called, String>) -> (String, bool) {
    match called {
        Ok(Called::Answered(result)) => {
            (result["content"][0]["text"].as_str().unwrap().to_string(), result["isError"] == true)
        }
        Ok(Called::Shown(note)) => panic!("shown: {note:?}"),
        Err(why) => panic!("{why}"),
    }
}

fn shown(called: Result<Called, String>) -> Option<&'static str> {
    match called {
        Ok(Called::Shown(note)) => note,
        Ok(Called::Answered(result)) => panic!("answered: {result}"),
        Err(why) => panic!("{why}"),
    }
}

fn why(called: Result<Called, String>) -> String {
    match called {
        Err(why) => why,
        Ok(_) => panic!("not refused"),
    }
}

/// How many requests reached the system.
fn reached(system: &System) -> usize {
    system.asked("GET") + system.asked("POST")
}

#[test]
fn a_call_that_acts_waits_and_nothing_is_made() {
    let system = System::new("door-waits", CLOSE);
    let desk = Desk::new(&system.world);
    let (text, is_error) = answered(ask(&desk, &system, false, true, json!({"ticket": "T1"})));
    assert!(!is_error, "{text}");
    assert_eq!(desk.took(), ["may_run", "waiting", "submit", "keep"]);
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    assert!(system.world.published.lock().unwrap().is_empty());
    let answer: Value = serde_json::from_str(&text).unwrap();
    let record = desk.queued.borrow()[0].clone();
    let expires = 1000 + proposals::bounds().wait_of("action");
    assert_eq!(
        answer,
        json!({
            "action": record["id"], "status": "pending", "expires_at": expires,
            "preview": card(&record["shown"]).text("action", "t"), "read_it_with": "vejas_proposals",
        })
    );
    assert!(answer["preview"].as_str().unwrap().contains("vx.closed"), "{text}");
    assert_eq!(record["about"], "t");
}

#[test]
fn the_same_call_while_one_waits_is_that_one() {
    let system = System::new("door-same", CLOSE);
    let desk = Desk::new(&system.world);
    answered(ask(&desk, &system, false, true, json!({"ticket": "T1"})));
    let first = desk.queued.borrow()[0].clone();
    *desk.pending.borrow_mut() = Some(first.clone());
    let before = reached(&system);
    desk.took();
    let (text, _) = answered(ask(&desk, &system, false, true, json!({"ticket": "T1"})));
    assert_eq!(serde_json::from_str::<Value>(&text).unwrap()["action"], first["id"]);
    assert_eq!(desk.took(), ["may_run", "waiting"]);
    assert_eq!(reached(&system), before);
}

#[test]
fn a_call_that_cannot_be_recorded_is_not_previewed() {
    let system = System::new("door-unrecorded", CLOSE);
    let desk = Desk::new(&system.world);
    desk.run.set(false);
    *desk.pending.borrow_mut() = Some(json!({"id": "p-1", "status": "pending"}));
    assert_eq!(why(ask(&desk, &system, false, true, json!({"ticket": "T1"}))), "not now");
    assert_eq!(desk.took(), ["may_run"]);
    let reading = System::new("door-unrecorded-read", READS);
    let desk = Desk::new(&reading.world);
    desk.run.set(false);
    assert_eq!(why(ask(&desk, &reading, false, true, json!({"id": 1}))), "not now");
    assert_eq!(reached(&system) + reached(&reading), 0);
}

#[test]
fn a_queue_that_refuses_fails_the_call_and_nothing_is_kept() {
    let system = System::new("door-full", CLOSE);
    let desk = Desk::new(&system.world);
    desk.takes.set(false);
    assert_eq!(why(ask(&desk, &system, false, true, json!({"ticket": "T1"}))), "the queue is full");
    assert_eq!(desk.took(), ["may_run", "waiting", "submit"]);
}

#[test]
fn a_queued_action_is_answered_when_the_record_did_not_take_its_preview() {
    let system = System::new("door-unkept", CLOSE);
    let desk = Desk::new(&system.world);
    desk.kept.set(false);
    let (text, _) = answered(ask(&desk, &system, false, true, json!({"ticket": "T1"})));
    assert!(text.contains(r#""status":"pending""#), "{text}");
}

#[test]
fn a_call_with_nothing_to_approve_answers_as_a_read() {
    let system = System::new("door-nothing", "if event.ticket:\n    invoke close(id: 1)\nend\nrespond 200, {done: true}");
    let desk = Desk::new(&system.world);
    let (text, is_error) = answered(ask(&desk, &system, false, true, json!({"ticket": false})));
    assert_eq!((text.as_str(), is_error), (r#"{"done":true}"#, false));
    assert_eq!(desk.took(), ["may_run", "waiting", "keep"]);
    desk.kept.set(false);
    let refused = why(ask(&desk, &system, false, true, json!({"ticket": false})));
    assert!(refused.contains("its answer is not given"), "{refused}");
}

#[test]
fn a_tool_that_reads_runs_whoever_could_approve() {
    let system = System::new("door-reads", READS);
    let desk = Desk::new(&system.world);
    for approvable in [false, true] {
        let (text, is_error) = answered(ask(&desk, &system, false, approvable, json!({"id": 1})));
        assert!(!is_error && text.starts_with(r#"{"n":"#), "{text}");
        assert_eq!(desk.took(), ["may_run", "keep"]);
    }
    desk.kept.set(false);
    let refused = why(ask(&desk, &system, false, true, json!({"id": 1})));
    assert!(refused.contains("its answer is not given"), "{refused}");
}

#[test]
fn a_tool_that_acts_is_shown_where_no_one_can_approve_it() {
    let system = System::new("door-no-one", CLOSE);
    let desk = Desk::new(&system.world);
    assert_eq!(shown(ask(&desk, &system, false, false, json!({"ticket": "T1"}))), Some(NO_ONE));
    assert!(desk.took().is_empty());
    assert_eq!(reached(&system), 0);
}

/// A public runtime shows every tool, and says why of one that acts.
#[test]
fn a_public_runtime_runs_no_tool() {
    let acting = System::new("door-public", CLOSE);
    let desk = Desk::new(&acting.world);
    assert_eq!(shown(ask(&desk, &acting, true, true, json!({"ticket": "T1"}))), Some(PUBLIC));
    let reading = System::new("door-public-read", READS);
    assert_eq!(shown(ask(&desk, &reading, true, true, json!({"id": 1}))), None);
    fs::write(reading.root.join("flows/action_t.vjs"), "tool \"t\"\n(\n").unwrap();
    assert_eq!(shown(ask(&desk, &reading, true, true, json!({"id": 1}))), None);
    let refused = why(ask(&desk, &reading, false, true, json!({"id": 1})));
    assert!(refused.starts_with("this tool does not start: "), "{refused}");
    assert!(desk.took().is_empty());
    assert_eq!(reached(&acting) + reached(&reading), 0);
}

#[test]
fn a_tool_that_waits_says_so_in_the_list() {
    let acting = System::new("door-listed", CLOSE);
    let reading = System::new("door-listed-read", READS);
    let said = |system: &System, desc: &str, public, approvable| {
        described_as(&system.root, &file(system), desc, public, approvable)
    };
    assert_eq!(said(&acting, "Close a ticket", false, true), format!("Close a ticket. {WAITS}"));
    assert_eq!(said(&acting, "Close it? ", false, true), format!("Close it? {WAITS}"));
    assert_eq!(said(&acting, "", false, true), WAITS);
    for (system, public, approvable) in [(&acting, true, true), (&acting, false, false), (&reading, false, true)] {
        assert_eq!(said(system, "Close a ticket", public, approvable), "Close a ticket");
    }
}

fn stored(id: &str, kind: &str, status: &str, tool: &str, input: Value) -> Stored {
    let record = json!({"id": id, "kind": kind, "status": status, "tool": tool, "raw": {"input": input}});
    Stored { record, revision: 1, stamped: 0 }
}

#[test]
fn only_a_pending_or_running_action_of_the_same_tool_on_the_same_arguments_is_that_call() {
    let args = json!({"a": 1, "b": [2]});
    let listed = vec![
        stored("kind", "version", "pending", "t", args.clone()),
        stored("done", "action", "done", "t", args.clone()),
        stored("unknown", "action", "unknown", "t", args.clone()),
        stored("tool", "action", "pending", "u", args.clone()),
        stored("args", "action", "pending", "t", json!({"a": 1, "b": [3]})),
        stored("expired", "action", "pending", "t", args.clone()),
        stored("elsewhere", "action", "pending", "t", args.clone()),
        stored("this", "action", "pending", "t", serde_json::from_str(r#"{"b":[2],"a":1}"#).unwrap()),
    ];
    let mut looked = Vec::new();
    let found = waiting_among(listed, "t", &args, |stored| {
        let mut record = stored.record;
        looked.push(record["id"].as_str().unwrap().to_string());
        match record["id"].as_str() {
            Some("expired") => record["status"] = json!("expired"),
            Some("elsewhere") => record["reason"] = json!("only an approval decides"),
            _ => {}
        }
        record
    });
    assert_eq!(found.unwrap()["id"], "this");
    assert_eq!(looked, ["expired", "elsewhere", "this"]);
}

#[test]
fn a_call_made_while_its_action_runs_answers_that_action() {
    let args = json!({"a": 1});
    let found = |status| waiting_among(vec![stored("this", "action", status, "t", args.clone())], "t", &args, |s| s.record);
    for status in ["pending", "running"] {
        assert_eq!(found(status).unwrap()["status"], status);
    }
    for status in ["done", "failed", "rejected", "expired", "unknown"] {
        assert_eq!(found(status), None, "{status}");
    }
}
