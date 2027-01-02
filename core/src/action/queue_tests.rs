use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use super::super::action_tests::{Fake, System, CLOSE};
use super::*;
use crate::configured::{self, Table};
use crate::flows::hold::tests::Server;
use crate::proposals::Entry;
use crate::vjs::tool_tests::Stand;

/// What a write of the status it is set for does.
#[derive(Clone, Copy)]
enum Fault {
    /// Nothing lands, and no answer comes.
    Unanswered,
    /// It lands, and its answer is lost.
    Lost,
    /// The bus answers that it does not take it.
    Refused,
    /// Another decision moved the record first.
    Beaten,
    /// The instance dies before it, or once it landed.
    DiesBefore,
    DiesAfter,
}

struct Records {
    kv: bus::Kv,
    faults: RefCell<Vec<(&'static str, Fault)>>,
}

impl Records {
    fn write(
        &self,
        value: &[u8],
        write: impl Fn(&[u8]) -> Result<u64, bus::KvUnwritten>,
    ) -> Result<u64, bus::KvUnwritten> {
        let to = serde_json::from_slice::<Value>(value).unwrap()["status"].as_str().unwrap().to_string();
        let found = self.faults.borrow().iter().position(|(status, _)| *status == to);
        let fault = found.map(|at| self.faults.borrow_mut().remove(at).1);
        let unanswered = || bus::KvUnwritten { error: "no answer".into(), answered: false };
        match fault {
            None => write(value),
            Some(Fault::Unanswered) => Err(unanswered()),
            Some(Fault::Lost) => {
                write(value)?;
                Err(unanswered())
            }
            Some(Fault::Refused) => Err(bus::KvUnwritten { error: "no space left".into(), answered: true }),
            Some(Fault::Beaten) => {
                let mut other: Value = serde_json::from_slice(value).unwrap();
                other["status"] = json!("rejected");
                other["write_id"] = json!("other");
                write(&serde_json::to_vec(&other).unwrap())?;
                write(value)
            }
            Some(Fault::DiesBefore) => panic!("the instance dies"),
            Some(Fault::DiesAfter) => {
                write(value)?;
                panic!("the instance dies")
            }
        }
    }
}

impl Queue for Records {
    fn entry(&self, id: &str) -> Result<Option<Entry>, String> {
        Queue::entry(&self.kv, id)
    }
    fn create(&self, id: &str, value: &[u8]) -> Result<u64, String> {
        Queue::create(&self.kv, id, value)
    }
    fn update(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        // the write after another moved the record is refused by the bus
        self.write(value, |value| Queue::update(&self.kv, id, value, revision))
    }
    fn only(&self, id: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        self.write(value, |value| Queue::only(&self.kv, id, value, revision))
    }
    fn keys(&self) -> Result<Vec<String>, String> {
        Queue::keys(&self.kv)
    }
    fn size(&self) -> Result<bus::KvSize, String> {
        Queue::size(&self.kv)
    }
}

/// A queue on a bus of its own, and a project with a tool that acts.
struct Bench {
    server: Server,
    records: Records,
    system: System,
    bounds: Bounds,
    /// The kind of audit record that is refused, and that at which the
    /// instance dies, once written.
    refuses: Cell<&'static str>,
    dies_at: Cell<&'static str>,
    /// The kind whose record is stored this many times before an answer comes.
    unheard: Cell<(&'static str, u32)>,
    /// The kind before whose record another instance sweeps, once, the claim
    /// being past its life.
    swept_before: Cell<&'static str>,
    /// The kind after whose record another instance sweeps, once, the claim
    /// being past its life.
    swept_after: Cell<&'static str>,
    /// The run of this claim records its outcome while the audit takes the
    /// sweep's `proposal-unknown`.
    ends_during: RefCell<Option<(Stored, Outcome)>>,
    secret_unread: Cell<bool>,
}

impl Desk for Bench {
    type Records = Records;
    type World = Fake;
    fn bucket(&self) -> &bus::Kv {
        &self.records.kv
    }
    fn records(&self) -> &Records {
        &self.records
    }
    fn js(&self) -> &bus::JetStream {
        &self.server.js
    }
    fn world(&self) -> &Fake {
        &self.system.world
    }
    fn audit(&self, record: &Value) -> Result<(), String> {
        if record["kind"] == self.refuses.get() {
            return Err("the audit is full".into());
        }
        if record["kind"] == self.swept_before.get() {
            self.swept_before.set("");
            self.sweep_after_the_claim(record["proposal"].as_str().unwrap());
        }
        if record["kind"] == "proposal-unknown" {
            let ends = self.ends_during.borrow_mut().take();
            if let Some((claimed, outcome)) = ends {
                recorded(self, &claimed, "ana", &outcome);
            }
        }
        to_audit(&self.server.js, record)?;
        if record["kind"] == self.swept_after.get() {
            self.swept_after.set("");
            self.sweep_after_the_claim(record["proposal"].as_str().unwrap());
        }
        if record["kind"] == self.dies_at.get() {
            panic!("the instance dies");
        }
        match self.unheard.get() {
            (kind, more @ 1..) if record["kind"] == kind => {
                self.unheard.set((kind, more - 1));
                Err("no answer".into())
            }
            _ => Ok(()),
        }
    }
    fn announce(&self, transition: &str, record: &Value) {
        crate::announce_on(&self.server.nc, transition, record)
    }
    fn may_run(&self) -> Result<(), String> {
        match self.secret_unread.get() {
            true => Err("a secret is unread".into()),
            false => Ok(()),
        }
    }
}

impl Bench {
    fn new(name: &str) -> Bench {
        let server = Server::start();
        let kv = proposals::open_store(&server.js).unwrap();
        Bench {
            server,
            records: Records { kv, faults: Default::default() },
            system: System::new(name, CLOSE),
            bounds: Bounds::default(),
            refuses: Cell::new(""),
            dies_at: Cell::new(""),
            unheard: Cell::new(("", 0)),
            swept_before: Cell::new(""),
            swept_after: Cell::new(""),
            ends_during: RefCell::new(None),
            secret_unread: Cell::new(false),
        }
    }

    fn asked(&self) -> String {
        self.asked_for("T1")
    }

    fn asked_for(&self, ticket: &str) -> String {
        // the marks of the run before are forgotten: each call asks anew
        self.system.world.keys.0.lock().unwrap().clear();
        let asked = self.system.waits(json!({"ticket": ticket}));
        submit_at(self, &self.bounds, &asked, "mcp").unwrap();
        asked.id.clone()
    }

    fn stored(&self, id: &str) -> Stored {
        proposals::read(&self.records.kv, id).unwrap().unwrap()
    }

    fn record(&self, id: &str) -> Value {
        self.stored(id).record
    }

    fn status(&self, id: &str) -> String {
        self.stored(id).status().to_string()
    }

    /// The digest of the action's card, as a page is shown it.
    fn sha(&self, id: &str) -> String {
        shown(self.record(id), &self.bounds)["change"]["sha256"].as_str().unwrap().to_string()
    }

    fn approve(&self, id: &str) -> Result<Value, (u16, String)> {
        let sha = self.sha(id);
        self.decide(&self.bounds, id, true, Some(&sha))
    }

    fn decide(&self, bounds: &Bounds, id: &str, approve: bool, shown: Option<&str>) -> Result<Value, (u16, String)> {
        decide_at(self, &self.system.root, bounds, id, approve, "ana", shown).map_err(|Refused(code, why)| (code, why))
    }

    /// How many times the act was made.
    fn made(&self) -> usize {
        self.system.asked("POST")
    }

    fn audit_records(&self) -> Vec<Value> {
        connectors::audit_recent(&self.server.js, "proposals", 50).unwrap_or_default()
    }

    fn audit_kinds(&self) -> Vec<String> {
        self.audit_records().iter().map(|r| r["kind"].as_str().unwrap().to_string()).collect()
    }

    fn audited(&self, kind: &str) -> Value {
        let found = self.audit_records().into_iter().find(|r| r["kind"] == kind);
        found.unwrap_or_else(|| panic!("no {kind}"))
    }

    fn waited(&self) -> Vec<u64> {
        std::mem::take(&mut self.system.world.waited.lock().unwrap())
    }

    /// The record is the only revision its key holds, with its card, and
    /// nothing that the preview read.
    fn ended(&self, id: &str, status: &str) {
        let stored = self.stored(id);
        assert_eq!(stored.status(), status, "{}", stored.record);
        for part in ["raw", "shown"] {
            assert!(stored.record.get(part).is_none(), "{part}: {}", stored.record);
        }
        assert!(stored.record["card"]["lines"].is_array(), "{}", stored.record);
        let first = self.records.kv.header_after(id, 0, "None").unwrap().unwrap().0;
        assert_eq!(first, stored.revision, "{}", stored.record);
    }

    /// The sweep, once the claim is past its life of one second.
    fn sweep_after_the_claim(&self, id: &str) {
        pass();
        swept_at(self, &short_claim(), &self.stored(id));
    }
}

/// Long enough for an age of whole seconds to be past one.
fn pass() {
    std::thread::sleep(Duration::from_millis(2100));
}

fn short_claim() -> Bounds {
    Bounds { max_age_secs: 2, ..Bounds::default() }
}

/// An action is past its time at once.
fn no_wait() -> Bounds {
    Bounds { action_ttl_secs: 0, ..Bounds::default() }
}

fn said(events: &mut bus::Subscription) -> Vec<String> {
    std::iter::from_fn(|| events.next_timeout(Duration::from_millis(200)).ok())
        .map(|m| serde_json::from_slice::<Value>(&m.data).unwrap()["transition"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn an_action_is_shown_from_nothing() {
    let parts = json!({"calls": {"service": "close", "args": {}}, "sends": [], "remembers": [],
        "input": {}, "took": [], "files": []});
    let record = json!({"id": "p-1-a", "kind": "action", "status": "pending", "author": "mcp", "created_at": 100,
        "tool": "t", "about": "closes", "version": "v", "trace_id": "0a", "baseline": "b",
        "payload": {"file": "flows/t.vjs", "other": "Wk3marker"}, "shown": parts,
        "raw": {"input": "Wk3marker"}, "to_come": "Wk3marker"});
    let view = shown(record.clone(), &Bounds::default());
    assert!(!view.to_string().contains("Wk3marker"), "{view}");
    assert_eq!((&view["tool"], &view["payload"]), (&json!("t"), &json!({"file": "flows/t.vjs"})));
    assert_eq!((&view["about"], &view["version"], &view["trace_id"]), (&json!("closes"), &json!("v"), &json!("0a")));
    assert_eq!(view["expires_at"], 1000);
    assert_eq!(view["change"]["sha256"], card(&record["shown"]).sha256("action", "t").as_str());
    assert!(view.get("shown").is_none() && view.get("baseline").is_none() && view.get("outcome").is_none());
    // the same through the one place that shows a proposal, and to a release
    // that does not know the kind
    let scrubbed = crate::proposal_shown(record.clone(), &crate::record::shown());
    assert_eq!(scrubbed["change"], view["change"]);
    assert!(!scrubbed.to_string().contains("Wk3marker"), "{scrubbed}");
    let older = proposals::common(record.clone());
    assert!(!older.to_string().contains("Wk3marker") && older.get("tool").is_none(), "{older}");
    let mut ended = record;
    ended["status"] = json!("done");
    ended["outcome"] = json!({"status": "done"});
    ended["card"] = ended.as_object_mut().unwrap().remove("shown").map(|shown| card(&shown).json("action", "t")).unwrap();
    let after = shown(ended, &Bounds::default());
    assert!(after.get("expires_at").is_none() && after["outcome"]["status"] == "done", "{after}");
    assert!(after["change"] == view["change"] && after.get("card").is_none(), "{after}");
}

#[test]
fn what_an_action_went_by_is_given_whole_while_it_waits_or_runs() {
    let rows: Vec<String> = (0..500).map(|n| format!("row {n}")).collect();
    let took = json!([
        {"service": "get", "args": {"id": 7}, "at": 100, "answer": {"status": 200, "body": rows}, "to_come": "Wk3marker"},
        {"service": "get", "args": {"id": 8}, "at": 101, "failed": "no answer"},
        {"seen": "k", "held": true},
    ]);
    let files: Vec<Value> = (0..60).map(|n| json!({"path": format!("services/{n}.vjs"), "sha256": "0".repeat(64)})).collect();
    let mut record = json!({"id": "p-1-a", "kind": "action", "status": "pending", "tool": "t",
        "shown": {"calls": null, "sends": [], "remembers": [], "input": {"ids": rows}, "took": took, "files": files},
        "raw": {"input": "Wk3marker"}});
    // the card cuts each of them
    let card = card(&record["shown"]).text("action", "t");
    assert!(!card.contains("row 499") && !card.contains("services/59.vjs"), "{card}");
    for status in ["pending", "running"] {
        record["status"] = json!(status);
        let whole = went_by(&record).unwrap();
        assert_eq!((&whole["input"], &whole["files"]), (&json!({"ids": rows}), &json!(files)));
        assert_eq!(whole["reads"][0], json!({"service": "get", "args": {"id": 7}, "at": 100, "answer": {"status": 200, "body": rows}}));
        assert_eq!((&whole["reads"][1], &whole["reads"][2]), (&took[1], &took[2]));
        assert_eq!((whole["reads"].as_array().unwrap().len(), whole.len()), (3, 3));
    }
    for status in ["done", "failed", "rejected", "expired", "unknown", "of-a-later-release"] {
        record["status"] = json!(status);
        assert_eq!(went_by(&record), None, "{status}");
    }
    // the list, and so the agent's tool, gives none of it
    record["status"] = json!("pending");
    let listed = shown(record, &Bounds::default());
    assert!(["input", "reads", "files"].iter().all(|part| listed.get(part).is_none()), "{listed}");
}

#[test]
fn a_record_is_audited_under_the_id_of_what_it_says() {
    let of = |kind: &str, write: Value| audited_as(&json!({"kind": kind, "proposal": "p-1-a", "write": write}));
    for kind in ["proposal-running", "proposal-not-run", "proposal-done", "proposal-failed", "proposal-rejecting"] {
        assert_eq!(of(kind, json!("w1")), format!("w1:{kind}"));
    }
    for kind in ["proposal-expiring", "proposal-expired"] {
        assert_eq!((of(kind, json!("w1")), of(kind, json!("w2"))), (format!("p-1-a:{kind}"), format!("p-1-a:{kind}")));
    }
    // what a sweep says of an action, and what its run says after it
    assert_eq!(of("proposal-unknown", Value::Null), "p-1-a:proposal-unknown");
    assert_eq!(of("proposal-unknown", json!("w1")), "w1:proposal-unknown");
}

#[test]
fn an_action_is_looked_at_when_its_time_has_come() {
    due().push(("p-due-past".into(), 1));
    due().push(("p-due-later".into(), u64::MAX));
    let late = come(100);
    assert!(late.contains(&"p-due-past".to_string()) && !late.contains(&"p-due-later".to_string()));
    assert!(!come(100).contains(&"p-due-past".to_string()));
    due().retain(|(id, _)| id != "p-due-later");
}

#[test]
#[ignore = "starts a nats-server"]
fn an_approved_action_is_made_once_and_the_queue_and_the_audit_say_so() {
    let bench = Bench::new("queue-once");
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    let id = bench.asked();
    let record = bench.record(&id);
    assert_eq!((&record["status"], &record["author"], &record["tool"]), (&json!("pending"), &json!("mcp"), &json!("t")));
    assert_eq!(record["payload"]["file"], "flows/action_t.vjs");
    assert_eq!(record["raw"]["input"]["ticket"], "T1");
    // the instance that stored it keeps its time
    let kept = due().iter().find(|(held, _)| *held == id).map(|(_, until)| *until);
    assert_eq!(kept, Some(record["created_at"].as_u64().unwrap() + 900));

    let answer = bench.approve(&id).unwrap();
    assert_eq!((&answer["ok"], &answer["proposal"]["status"]), (&json!(true), &json!("done")), "{answer}");
    assert!(answer.get("recorded").is_none(), "{answer}");
    assert_eq!(answer["proposal"]["outcome"]["call"]["went"], "accepted");
    assert_eq!(answer["proposal"]["outcome"]["sent"], json!(["vx.closed"]));
    assert_eq!(answer["proposal"]["decided_by"], "ana");
    assert_eq!(bench.made(), 1);
    bench.ended(&id, "done");

    let running = bench.audited("proposal-running");
    assert_eq!((&running["actor"], &running["proposal"], &running["tool"]), (&json!("ana"), &json!(id), &json!("t")));
    assert_eq!(running["diff_sha256"], bench.sha(&id).as_str());
    assert_eq!(running["calls"]["service"], "default:close");
    assert_eq!(running["sends"][0]["subject"], "vx.closed");
    assert_eq!(running["file"], "flows/action_t.vjs");
    for part in ["write", "version", "baseline", "remembers", "trace_id", "claimed_on"] {
        assert!(!running[part].is_null(), "{part}: {running}");
    }
    let done = bench.audited("proposal-done");
    assert_eq!(done["outcome"]["status"], "done");
    assert_eq!(done["write"], bench.record(&id)["write_id"]);
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-done"]);
    assert_eq!(said(&mut events), ["submitted", "done"]);

    let (_, why) = bench.approve(&id).unwrap_err();
    assert_eq!((why.as_str(), bench.made()), ("proposal already \"done\"", 1));
}

#[test]
#[ignore = "starts a nats-server"]
fn each_step_of_an_approval_can_refuse_and_then_nothing_is_made() {
    let bench = Bench::new("queue-steps");
    let id = bench.asked();
    let pending = |why: &str| assert_eq!((bench.status(&id).as_str(), bench.made()), ("pending", 0), "{why}");

    // the card read
    for read in [None, Some("z".repeat(64)), Some("0".repeat(63))] {
        let (_, why) = bench.decide(&bench.bounds, &id, true, read.as_deref()).unwrap_err();
        assert!(why.contains("diff_sha256"), "{why}");
        pending(&why);
    }
    // a run of the tool
    bench.secret_unread.set(true);
    let (code, why) = bench.approve(&id).unwrap_err();
    assert!(code == 503 && why.starts_with("a secret is unread"), "{code} {why}");
    pending(&why);
    bench.secret_unread.set(false);
    // the audit
    bench.refuses.set("proposal-running");
    let (code, why) = bench.approve(&id).unwrap_err();
    assert!(code == 503 && why.contains("the audit is full"), "{code} {why}");
    pending(&why);
    bench.refuses.set("");
    bench.unheard.set(("proposal-running", 1));
    let (code, why) = bench.approve(&id).unwrap_err();
    assert!(code == 503 && why.contains("no answer"), "{code} {why}");
    pending(&why);
    // the claim
    bench.records.faults.borrow_mut().push(("running", Fault::Unanswered));
    let (code, why) = bench.approve(&id).unwrap_err();
    assert!(code == 503 && why.contains("Nothing was made"), "{code} {why}");
    pending(&why);
    bench.records.faults.borrow_mut().push(("running", Fault::Beaten));
    let (_, why) = bench.approve(&id).unwrap_err();
    assert!(why.contains("decided elsewhere"), "{why}");
    assert_eq!((bench.status(&id).as_str(), bench.made()), ("rejected", 0));
    // each approval that claimed nothing is audited as such, the one whose
    // own record was refused too
    let two = ["proposal-running", "proposal-not-run"];
    assert_eq!(bench.audit_kinds(), [&two[1..], &two, &two, &two].concat());
    let records = bench.audit_records();
    for (pair, why) in records[1..].chunks(2).zip(["no answer", "no answer", "decided elsewhere"]) {
        assert!(pair[0]["write"] == pair[1]["write"] && pair[1]["error"].as_str().unwrap().contains(why), "{pair:?}");
    }
    // the status
    let (_, why) = bench.approve(&id).unwrap_err();
    assert_eq!((why.as_str(), bench.made()), ("proposal already \"rejected\"", 0));
}

#[test]
#[ignore = "starts a nats-server"]
fn an_action_answered_by_a_gateway_ends_as_unknown() {
    let bench = Bench::new("queue-gateway");
    let id = bench.asked_for("gate");
    let answer = bench.approve(&id).unwrap();
    assert_eq!((&answer["ok"], &answer["proposal"]["status"], bench.made()), (&json!(false), &json!("unknown"), 1), "{answer}");
    let call = &answer["proposal"]["outcome"]["call"];
    assert_eq!((&call["went"], &call["status"]), (&json!("unclear"), &json!(504)), "{answer}");
    bench.ended(&id, "unknown");
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-unknown"]);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_claim_that_took_half_its_life_runs_nothing() {
    let mut bench = Bench::new("queue-slow");
    let id = bench.asked();
    bench.bounds.max_age_secs = 0;
    let answer = bench.approve(&id).unwrap();
    assert_eq!((&answer["ok"], bench.made()), (&json!(false), 0), "{answer}");
    assert!(answer["proposal"]["outcome"]["error"].as_str().unwrap().starts_with("not run"), "{answer}");
    assert_eq!(answer["proposal"]["outcome"]["not_sent"], json!(["vx.closed"]));
    bench.ended(&id, "failed");
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-failed"]);
}

#[test]
#[ignore = "starts a nats-server"]
fn an_action_that_cannot_be_approved_expires_and_nothing_is_made() {
    let bench = Bench::new("queue-expired");
    // another card
    let id = bench.asked();
    let other = "0".repeat(64);
    let (_, why) = bench.decide(&bench.bounds, &id, true, Some(&other)).unwrap_err();
    assert!(why.contains("asked again"), "{why}");
    bench.ended(&id, "expired");
    let audit = bench.audited("proposal-expired");
    assert_eq!(audit["diff_sha256_approved"], other.as_str());
    assert_eq!(audit["diff_sha256_now"], bench.sha(&id).as_str());

    // a record the run cannot take
    let id = bench.asked();
    let stored = bench.stored(&id);
    let mut record = stored.record.clone();
    record.as_object_mut().unwrap().remove("about");
    bench.records.kv.update_answered(&id, &serde_json::to_vec(&record).unwrap(), stored.revision).unwrap();
    let (_, why) = bench.approve(&id).unwrap_err();
    assert_eq!(why, "the record of this action lacks about");
    bench.ended(&id, "expired");

    // past its time, asked to approve or to reject
    for approve in [true, false] {
        let id = bench.asked();
        pass();
        let sha = bench.sha(&id);
        let (_, why) = bench.decide(&no_wait(), &id, approve, Some(&sha)).unwrap_err();
        assert!(why.contains("VEJAS_ACTION_TTL_SECS"), "{why}");
        bench.ended(&id, "expired");
    }

    // the tool changed
    let id = bench.asked();
    let file = bench.system.root.join("flows/action_t.vjs");
    let source = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, format!("{source}# changed\n")).unwrap();
    let (_, why) = bench.approve(&id).unwrap_err();
    assert_eq!(why, CHANGED);
    bench.ended(&id, "expired");
    assert_eq!(bench.made(), 0);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_rejected_action_makes_nothing_and_keeps_nothing_raw() {
    let bench = Bench::new("queue-rejected");
    let id = bench.asked();
    assert_eq!(bench.decide(&bench.bounds, &id, false, None).unwrap()["status"], "rejected");
    bench.ended(&id, "rejected");
    assert_eq!(bench.made(), 0);
}

#[test]
#[ignore = "starts a nats-server"]
fn an_action_that_ends_keeps_the_card_that_was_read_and_not_what_was_read() {
    let bench = Bench::new("queue-card");
    let view = |id: &str| shown(bench.record(id), &bench.bounds);
    let ends: [(&str, &dyn Fn(&str)); 4] = [
        ("done", &|id| drop(bench.approve(id).unwrap())),
        ("rejected", &|id| drop(bench.decide(&bench.bounds, id, false, None).unwrap())),
        ("expired", &|id| drop(bench.decide(&bench.bounds, id, true, Some(&"0".repeat(64))).unwrap_err())),
        ("unknown", &|id| {
            bench.records.faults.borrow_mut().push(("running", Fault::DiesAfter));
            assert!(catch_unwind(AssertUnwindSafe(|| bench.approve(id))).is_err());
            bench.sweep_after_the_claim(id);
        }),
    ];
    for (end, make) in ends {
        bench.system.world.keys.0.lock().unwrap().clear();
        let mut asked = bench.system.waits(json!({"ticket": "T1"}));
        asked.shown["took"][0]["answer"]["body"] = json!({"rows": vec!["what the tool read"; 10 * 1024]});
        submit_at(&bench, &bench.bounds, &asked, "mcp").unwrap();
        let waiting = view(&asked.id);
        let lines = waiting["change"]["lines"].as_array().unwrap().len();
        assert!(bench.record(&asked.id).to_string().len() > 200 * 1024 && lines > 50, "{lines}");
        make(&asked.id);
        bench.ended(&asked.id, end);
        // the same lines, and the same digest
        assert_eq!(view(&asked.id)["change"], waiting["change"], "{end}");
        let kept = bench.record(&asked.id).to_string().len();
        assert!(kept < 70 * 1024, "{end}: {kept} bytes");
        if end == "done" {
            assert_eq!(bench.audited("proposal-running")["diff_sha256"], waiting["change"]["sha256"]);
        }
    }
}

#[test]
#[ignore = "starts a nats-server"]
fn an_outcome_the_audit_or_the_bus_did_not_take_is_still_said() {
    let bench = Bench::new("queue-outcome");
    // the audit is not a gate
    let id = bench.asked();
    bench.refuses.set("proposal-done");
    let shown = |record: Value| crate::proposal_shown(record, &crate::record::shown());
    let answer = shown(bench.approve(&id).unwrap());
    assert_eq!((&answer["ok"], &answer["proposal"]["audit"]), (&json!(true), &json!("refused: the audit is full")));
    assert_eq!(shown(bench.record(&id))["audit"], "refused: the audit is full");
    assert_eq!(bench.waited(), [1, 2, 4, 8, 15]);
    bench.ended(&id, "done");
    bench.refuses.set("");

    let run = |faults: &[Fault]| {
        let id = bench.asked();
        bench.records.faults.borrow_mut().extend(faults.iter().map(|&fault| ("done", fault)));
        (bench.approve(&id).unwrap(), id)
    };
    let (answer, id) = run(&[Fault::Unanswered, Fault::Unanswered]);
    assert!(answer.get("recorded").is_none(), "{answer}");
    assert_eq!(bench.waited(), [1, 2]);
    bench.ended(&id, "done");
    // not taken, and taken later
    let (answer, id) = run(&[Fault::Refused, Fault::Unanswered, Fault::Refused]);
    assert!(answer.get("recorded").is_none(), "{answer}");
    assert_eq!(bench.waited(), [1, 2, 4]);
    bench.ended(&id, "done");
    // its own write, known
    let (answer, id) = run(&[Fault::Lost]);
    assert!(answer.get("recorded").is_none() && bench.waited().is_empty(), "{answer}");
    bench.ended(&id, "done");
    // no answer at all
    let (answer, id) = run(&[Fault::Unanswered; 6]);
    assert!(answer["recorded"].as_str().unwrap().contains("did not answer"), "{answer}");
    assert_eq!((&answer["ok"], &answer["proposal"]["outcome"]["status"]), (&json!(true), &json!("done")));
    assert_eq!(bench.status(&id), "running");
    assert_eq!(bench.waited(), [1, 2, 4, 8, 15]);
    // never taken
    let (answer, id) = run(&[Fault::Refused; 6]);
    assert!(answer["recorded"].as_str().unwrap().contains("did not take the write (no space left)"), "{answer}");
    assert_eq!((&answer["ok"], &answer["proposal"]["outcome"]["status"]), (&json!(true), &json!("done")));
    assert_eq!(bench.status(&id), "running");
    assert_eq!(bench.waited(), [1, 2, 4, 8, 15]);
    // another moved it first: the outcome is not tried again
    let (answer, id) = run(&[Fault::Beaten]);
    assert!(answer["recorded"].as_str().unwrap().contains("decided elsewhere"), "{answer}");
    assert_eq!(answer["proposal"]["outcome"]["call"]["went"], "accepted");
    assert_eq!(bench.status(&id), "rejected");
    assert!(bench.waited().is_empty(), "{answer}");
    assert_eq!(bench.made(), 7);
}

#[test]
#[ignore = "starts a nats-server"]
fn an_instance_that_dies_between_two_steps_makes_nothing_twice() {
    let bench = Bench::new("queue-dies");
    let dies = |id: &str| assert!(catch_unwind(AssertUnwindSafe(|| bench.approve(id))).is_err());
    let at = |id: &str| (bench.status(id), bench.made());
    let given_up = |id: &str, made: usize| {
        assert_eq!(at(id), ("running".to_string(), made));
        assert_eq!(bench.approve(id).unwrap_err().1, "proposal already \"running\"");
        bench.sweep_after_the_claim(id);
        bench.ended(id, "unknown");
        let reason = bench.record(id)["reason"].as_str().unwrap().to_string();
        assert!(reason.contains("nothing runs it again. A run that lasts still writes its outcome over this."), "{reason}");
        assert_eq!(bench.approve(id).unwrap_err().1, "proposal already \"unknown\"");
        assert_eq!(bench.made(), made);
    };
    // audited, and the claim not made: it waits still
    let id = bench.asked();
    bench.dies_at.set("proposal-running");
    dies(&id);
    bench.dies_at.set("");
    assert_eq!(at(&id), ("pending".to_string(), 0));
    bench.records.faults.borrow_mut().push(("running", Fault::DiesBefore));
    dies(&id);
    assert_eq!(at(&id), ("pending".to_string(), 0));
    // claimed, not run
    bench.records.faults.borrow_mut().push(("running", Fault::DiesAfter));
    dies(&id);
    given_up(&id, 0);
    let unknown = bench.audited("proposal-unknown");
    assert_eq!((&unknown["actor"], &unknown["claim"]), (&json!("sweep"), &bench.record(&id)["claim"]));
    let approval = |r: &Value| r["kind"] == "proposal-running" && r["write"] == unknown["claim"];
    assert!(bench.audit_records().iter().any(approval), "{unknown}");
    // run, its outcome audited and the instance gone
    let id = bench.asked();
    bench.dies_at.set("proposal-done");
    dies(&id);
    bench.dies_at.set("");
    given_up(&id, 1);
    let id = bench.asked();
    bench.records.faults.borrow_mut().push(("done", Fault::DiesBefore));
    dies(&id);
    given_up(&id, 2);
}

#[test]
#[ignore = "starts a nats-server"]
fn the_outcome_of_a_run_that_outlives_its_claim_replaces_what_the_sweep_said() {
    let bench = Bench::new("queue-outlives");
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    let id = bench.asked();
    bench.swept_before.set("proposal-done");
    let answer = bench.approve(&id).unwrap();
    assert!(answer["ok"] == true && answer.get("recorded").is_none(), "{answer}");
    assert_eq!(answer["proposal"]["outcome"]["sent"], json!(["vx.closed"]));
    bench.ended(&id, "done");
    let record = bench.record(&id);
    assert_eq!(record["claim"], bench.audited("proposal-running")["write"]);
    // what the sweep said is no longer so
    assert!(record["reason"].is_null() && record["write_id"] == bench.audited("proposal-done")["write"], "{record}");
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-unknown", "proposal-done", "proposal-done"]);
    assert_eq!(said(&mut events), ["submitted", "unknown", "done"]);
    assert_eq!(bench.made(), 1);
    // `unknown` over another claim is not this run's to replace
    let id = bench.asked();
    let claimed = bench.stored(&id);
    let mut other = claimed.record.clone();
    (other["status"], other["claim"]) = (json!("unknown"), json!("other"));
    bench.records.kv.update_answered(&id, &serde_json::to_vec(&other).unwrap(), claimed.revision).unwrap();
    let mut mine = claimed;
    mine.record["claim"] = json!("mine");
    let answer = recorded(&bench, &mine, "ana", &Outcome::unrun(&mine.record["shown"], "not run"));
    assert!(answer["recorded"].as_str().unwrap().contains("is unknown already"), "{answer}");
    assert_eq!(bench.record(&id), other);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_sweep_between_the_audit_of_an_end_and_its_record_leaves_the_end_last_in_the_audit() {
    let bench = Bench::new("queue-swept-after");
    let id = bench.asked();
    bench.swept_after.set("proposal-done");
    let answer = bench.approve(&id).unwrap();
    assert!(answer["ok"] == true && answer.get("recorded").is_none(), "{answer}");
    bench.ended(&id, "done");
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-done", "proposal-unknown", "proposal-done"]);
    let last = bench.audit_records().pop().unwrap();
    assert!(last["again"] == true && last["write"] == bench.record(&id)["write_id"], "{last}");
    assert_eq!(bench.made(), 1);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_run_whose_call_gets_no_answer_ends_as_unknown_with_its_outcome() {
    let bench = Bench::new("queue-no-answer");
    // a system that takes the call and answers nothing
    let mute = Stand::new(|_| None);
    let close = mute.service("TIMEOUT_MS = 300\n").replace("\"GET\"", "\"POST\"");
    std::fs::write(bench.system.root.join("services/close.vjs"), close).unwrap();
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    let id = bench.asked();
    let answer = bench.approve(&id).unwrap();
    assert!(answer["ok"] == false && answer.get("recorded").is_none(), "{answer}");
    assert_eq!(mute.calls(), 1);
    bench.ended(&id, "unknown");
    let record = bench.record(&id);
    let outcome = &record["outcome"];
    assert_eq!((&outcome["status"], &outcome["call"]["went"]), (&json!("unknown"), &json!("no answer")), "{record}");
    assert_eq!(outcome["not_sent"], json!(["vx.closed"]));
    let audited = bench.audited("proposal-unknown");
    assert_eq!((&audited["actor"], &audited["write"], &audited["outcome"]), (&json!("ana"), &record["write_id"], outcome));
    assert_eq!(bench.audit_kinds(), ["proposal-running", "proposal-unknown"]);
    assert_eq!(said(&mut events), ["submitted", "unknown"]);
}

#[test]
#[ignore = "starts a nats-server"]
fn the_audit_holds_a_record_once_however_often_it_is_sent() {
    let bench = Bench::new("queue-audit-once");
    let count = |kind: &str| bench.audit_kinds().iter().filter(|held| *held == kind).count();
    // an answer that does not come
    let id = bench.asked();
    bench.unheard.set(("proposal-done", 3));
    let answer = bench.approve(&id).unwrap();
    assert!(answer["proposal"].get("audit").is_none() && bench.waited() == [1, 2, 4], "{answer}");
    assert_eq!(count("proposal-done"), 1);
    // two instances that give it up at once
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    let id = bench.asked();
    bench.records.faults.borrow_mut().push(("running", Fault::DiesAfter));
    assert!(catch_unwind(AssertUnwindSafe(|| bench.approve(&id))).is_err());
    bench.swept_before.set("proposal-unknown");
    bench.sweep_after_the_claim(&id);
    bench.ended(&id, "unknown");
    assert_eq!(count("proposal-unknown"), 1);
    // and that expire it at once
    let id = bench.asked();
    let read = bench.stored(&id);
    let expire = || expire_with(&bench.records.kv, &bench.server.js, &read, "late", json!({}));
    assert!(expire().is_ok() && matches!(expire(), Err(Unmoved::Moved(..))));
    assert_eq!((count("proposal-expiring"), count("proposal-expired")), (1, 1));
    assert_eq!(said(&mut events), ["submitted", "unknown", "submitted"]);
    // the stream knows a record for longer than the tries last, each of which
    // waits for two answers
    let stream = vejas_connector::names::stream_of(&bench.server.js, vejas_connector::names::Record::Audit).unwrap();
    let info = bench.server.nc.request(&format!("$JS.API.STREAM.INFO.{stream}"), "", Duration::from_secs(5)).unwrap();
    let info: Value = serde_json::from_slice(&info.data).unwrap();
    let window = Duration::from_nanos(info["config"]["duplicate_window"].as_u64().unwrap());
    assert!(window > SEND_FOR + 6 * 2 * Duration::from_secs(5), "{window:?}");
}

#[test]
#[ignore = "starts a nats-server"]
fn a_record_sent_under_an_id_goes_through_the_masks() {
    let bench = Bench::new("queue-audit-masked");
    let record = json!({"ts": 1, "kind": "proposal-failed", "error": "password=Rk83hush"});
    connectors::to_audit_as(&bench.server.js, "proposals", &record, "w:proposal-failed").unwrap();
    let kept = bench.audited("proposal-failed").to_string();
    assert!(kept.contains("password=") && !kept.contains("Rk83hush"), "{kept}");
}

#[test]
#[ignore = "starts a nats-server"]
fn an_action_that_ends_while_the_sweep_audits_it_keeps_the_last_word() {
    let bench = Bench::new("queue-ends-during");
    let id = bench.asked();
    bench.records.faults.borrow_mut().push(("running", Fault::DiesAfter));
    assert!(catch_unwind(AssertUnwindSafe(|| bench.approve(&id))).is_err());
    let claimed = bench.stored(&id);
    let outcome = Outcome::unrun(&claimed.record["shown"], "not run");
    let status = outcome.status();
    bench.ends_during.replace(Some((claimed, outcome)));
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    bench.sweep_after_the_claim(&id);
    bench.ended(&id, status);
    assert_eq!(said(&mut events), [status]);
    let end = format!("proposal-{status}");
    assert_eq!(bench.audit_kinds(), ["proposal-running", end.as_str(), "proposal-unknown", end.as_str()]);
    let (record, audit) = (bench.record(&id), bench.audit_records());
    for field in ["actor", "proposal", "write", "tool", "outcome"] {
        assert_eq!(audit[3][field], audit[1][field], "{field}");
    }
    assert_eq!((&audit[3]["write"], &audit[3]["outcome"]), (&record["write_id"], &record["outcome"]));
    // another instance that saw the same says it once
    to_audit(&bench.server.js, &audit[3]).unwrap();
    assert_eq!(bench.audit_records().len(), 4);
}

#[test]
#[ignore = "starts a nats-server"]
fn the_sweep_moves_an_action_once_and_audits_it_first() {
    let bench = Bench::new("queue-sweep");
    let id = bench.asked();
    bench.records.faults.borrow_mut().push(("running", Fault::DiesAfter));
    assert!(catch_unwind(AssertUnwindSafe(|| bench.approve(&id))).is_err());
    // within the claim's life it runs on
    swept_at(&bench, &bench.bounds, &bench.stored(&id));
    assert_eq!(bench.status(&id), "running");
    bench.refuses.set("proposal-unknown");
    bench.sweep_after_the_claim(&id);
    assert_eq!(bench.status(&id), "running");
    bench.refuses.set("");
    // two instances read it, one moves it
    let mut events = bench.server.nc.subscribe("vx.proposals.events").unwrap();
    let stale = bench.stored(&id);
    swept_at(&bench, &short_claim(), &stale);
    swept_at(&bench, &short_claim(), &stale);
    bench.ended(&id, "unknown");
    assert_eq!(said(&mut events), ["unknown"]);
    // one that ended since the sweep listed it is not said to be given up
    let id = bench.asked();
    bench.approve(&id).unwrap();
    let mut listed = bench.stored(&id);
    (listed.record["status"], listed.stamped) = (json!("running"), 0);
    let before = bench.audit_kinds();
    swept_at(&bench, &bench.bounds, &listed);
    bench.ended(&id, "done");
    assert_eq!(bench.audit_kinds(), before);
}

#[test]
#[ignore = "starts a nats-server"]
fn an_announcement_waits_for_nothing_and_a_stream_that_takes_it_stores_it() {
    let server = Server::start();
    let mut events = server.nc.subscribe("vx.proposals.events").unwrap();
    let record = json!({"id": "p-1-a", "kind": "action", "status": "done"});
    let held = || server.js.stream_state("T").unwrap().messages;
    let before = held();
    crate::announce_on(&server.nc, "done", &record);
    let asked = Instant::now();
    while held() == before && asked.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(held(), before + 1);
    // no stream takes it, and someone hears it: no answer comes
    server.nc.request("$JS.API.STREAM.DELETE.T", "", Duration::from_secs(5)).unwrap();
    let asked = Instant::now();
    crate::announce_on(&server.nc, "failed", &record);
    assert!(asked.elapsed() < Duration::from_secs(3), "{:?}", asked.elapsed());
    assert_eq!(said(&mut events), ["done", "failed"]);
}

#[test]
#[ignore = "starts a nats-server"]
fn a_pending_action_expires_when_it_is_listed_or_swept() {
    let bench = Bench::new("queue-listed");
    let (store, js, root) = (&bench.records.kv, &bench.server.js, &bench.system.root);
    let listed = |bounds: &Bounds, id: &str| crate::reconcile(store, js, root, bounds, bench.stored(id));

    let id = bench.asked();
    pass();
    assert_eq!(listed(&bench.bounds, &id)["status"], "pending");
    crate::sweep_queue(store, js, root, &bench.bounds);
    assert_eq!(bench.status(&id), "pending");
    assert_eq!(listed(&no_wait(), &id)["status"], "expired");
    bench.ended(&id, "expired");

    let id = bench.asked();
    pass();
    crate::sweep_queue(store, js, root, &no_wait());
    bench.ended(&id, "expired");
    // as an action, not as a change past its wait
    assert!(bench.record(&id)["reason"].as_str().unwrap().contains("VEJAS_ACTION_TTL_SECS"));

    let id = bench.asked();
    std::fs::write(root.join("flows/action_t.vjs"), "tool \"t\"\nrespond 200 {}\n").unwrap();
    assert_eq!(listed(&bench.bounds, &id)["status"], "expired");
    bench.ended(&id, "expired");
    assert_eq!(bench.record(&id)["reason"], CHANGED);
}

#[test]
#[ignore = "starts a nats-server"]
fn an_action_approved_under_other_values_expires_and_its_service_is_not_called() {
    let bench = Bench::new("queue-env");
    let root = &bench.system.root;
    let service = "driver \"http-rpc\"\nMETHOD = \"POST\"\nURL = config(\"close/url\")\n";
    std::fs::write(root.join("services/close.vjs"), service).unwrap();
    let table = |path: &str| {
        std::fs::create_dir_all(root.join("environments")).unwrap();
        let values = json!({"close": {"url": format!("{}/{path}/{{id}}", bench.system.stand.url)}});
        std::fs::write(root.join("environments/default.json"), values.to_string()).unwrap();
        Arc::new(Table::of(root, None, BTreeMap::new()))
    };
    let (one, two) = (table("one"), table("two"));
    let id = configured::under(&one, || bench.asked());
    let (code, why) = configured::under(&two, || bench.approve(&id)).unwrap_err();
    assert_eq!((code, why.as_str()), (422, CHANGED));
    assert!(why.contains("value of its environment"), "{why}");
    bench.ended(&id, "expired");
    assert_eq!(bench.made(), 0);
}
