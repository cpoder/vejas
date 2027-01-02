use std::collections::{HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::tool_run::{check_tool, Tool};
use crate::vjs::tool_tests::{workspace, Stand};

/// The memory of a flow, held here: the keys that are marked, how many of the
/// next writes it refuses, and whether it does not answer.
#[derive(Default)]
pub(super) struct Keys(pub(super) Mutex<HashSet<String>>, AtomicUsize, AtomicBool);

impl vjs::Memory for Keys {
    fn seen(&self, key: &str) -> Result<bool, String> {
        if self.2.load(Ordering::SeqCst) {
            return Err("the bucket is away".into());
        }
        Ok(self.0.lock().unwrap().contains(key))
    }
}

impl Marks for Keys {
    fn hold(&self, _: &[(String, Duration)]) {}
    fn write(&self, marks: &[(String, Duration)]) -> Result<(), String> {
        let refuses = self.1.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
        if refuses || marks.iter().any(|(key, _)| key == "unwritable") {
            return Err("the bucket is away".into());
        }
        self.0.lock().unwrap().extend(marks.iter().map(|(key, _)| key.clone()));
        Ok(())
    }
    fn release(&self, _: &[(String, Duration)]) {}
}

/// The bus and the flow's memory. The first `refusing` publications are not
/// confirmed; then each takes the next of `refused`, the subjects it refuses
/// and whether for good. Each is kept with its id.
#[derive(Default)]
pub(super) struct Fake {
    pub(super) keys: Arc<Keys>,
    refusing: AtomicUsize,
    refused: Mutex<VecDeque<Vec<(&'static str, bool)>>>,
    pub(super) published: Mutex<Vec<(String, Vec<String>)>>,
    pub(super) waited: Mutex<Vec<u64>>,
    /// The record of each action's run, as it would be written.
    kept: Mutex<Vec<Value>>,
}

impl World for Fake {
    type Marks = Keys;
    fn memory(&self, _: &str) -> Arc<dyn vjs::Memory> {
        self.keys.clone()
    }
    fn marks(&self, _: &str) -> Result<Arc<Keys>, String> {
        Ok(self.keys.clone())
    }
    fn publish(&self, ctx: &vjs::Ctx, _: &trace::Context, id: &str, places: &[usize]) -> Result<Vec<Refused>, Unsent> {
        let subjects = places.iter().map(|&n| ctx.emits[n].0.clone()).collect();
        self.published.lock().unwrap().push((id.to_string(), subjects));
        let refuse = self.refusing.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if refuse.is_ok() {
            return Err(Unsent::Unconfirmed("NATS unreachable".into()));
        }
        let next = self.refused.lock().unwrap().pop_front().unwrap_or_default();
        let refused = places.iter().filter_map(|&n| {
            let (subject, lasting) = next.iter().find(|(subject, _)| ctx.emits[n].0 == *subject)?;
            let (subject, error) = (subject.to_string(), "refused".to_string());
            Some(Refused { index: n, subject, error, lasting: *lasting, of_the_bus: false, payload: Default::default() })
        });
        Ok(refused.collect())
    }
    fn wait(&self, time: Duration) {
        self.waited.lock().unwrap().push(time.as_secs());
    }
    fn keep(&self, _: &str, span: metrics::Span, extras: record::Extras) {
        let line = record::rendered_line(&span, &extras);
        self.kept.lock().unwrap().push(serde_json::from_str(&line).unwrap());
    }
}

/// A system, and a project with a tool `t` on it: `get` reads, `close` acts.
/// A path with `fail` is refused, one with `long` answers 2,000 lines, one
/// with `wide` a text of 600 KiB, one with `deep` 100 lists one in the other
/// and with `deeper` 125; any other says which request it is.
pub(super) struct System {
    pub(super) stand: Stand,
    pub(super) root: PathBuf,
    pub(super) world: Fake,
}

impl System {
    pub(super) fn new(name: &str, src: &str) -> System {
        let asked = AtomicUsize::new(0);
        let stand = Stand::new(move |head| {
            let n = asked.fetch_add(1, Ordering::SeqCst);
            let body = match () {
                _ if head.contains("fail") => return Some((500, "{}".into())),
                _ if head.starts_with("POST") && head.contains("gate") => return Some((504, "{}".into())),
                _ if head.contains("deny") => return Some((500, "password=Rk83hush".into())),
                _ if head.contains("cred") => json!({"password": "Tn19hush"}),
                _ if head.contains("long") => json!({"list": vec![0; 2000]}),
                _ if head.contains("wide") => json!({"text": "x".repeat(600 * 1024)}),
                _ if head.contains("deeper") => return Some((200, nested(125))),
                _ if head.contains("deep") => return Some((200, nested(100))),
                _ => json!({ "n": n }),
            };
            Some((200, body.to_string()))
        });
        let reads = stand.service("READS = true\n");
        let acts = stand.service("").replace("\"GET\"", "\"POST\"");
        let flow = format!("tool \"t\"\n{src}\n");
        let root = workspace(name, &[("services/get.vjs", &reads), ("services/close.vjs", &acts), ("flows/action_t.vjs", &flow)]);
        System { stand, root, world: Fake::default() }
    }

    fn tool(&self) -> Checked {
        match check_tool(&self.root, &self.root.join("flows/action_t.vjs").display().to_string()) {
            Ok(Tool::Acts(_, tool)) => tool,
            Ok(Tool::Reads(tool)) => tool,
            Err(why) => panic!("{why}"),
        }
    }

    fn preview(&self, args: Value) -> Previewed {
        preview_in(&self.world, &self.root, "t", "about", self.tool(), &args, None)
    }

    pub(super) fn waits(&self, args: Value) -> Box<Asked> {
        match self.preview(args) {
            Previewed::Waits(asked, span, _) => {
                assert_eq!(span.error, None);
                asked
            }
            Previewed::Answered(answer) => panic!("answered: {}", answer.text),
        }
    }

    fn answered(&self, args: Value) -> (String, bool) {
        match self.preview(args) {
            Previewed::Answered(answer) => (answer.text, answer.is_error),
            Previewed::Waits(asked, ..) => panic!("waits: {}", asked.shown),
        }
    }

    /// `asked` through its text and back, then performed.
    fn perform(&self, asked: &Asked) -> Outcome {
        let kept = asked.json().to_string();
        let back = Asked::read(&serde_json::from_str(&kept).unwrap()).unwrap();
        perform_in(&self.world, &self.root, self.tool(), &back)
    }

    fn card(&self, asked: &Asked) -> String {
        card(&asked.shown).text("action", "t")
    }

    /// The requests whose head starts with `method`.
    pub(super) fn asked(&self, method: &str) -> usize {
        self.stand.heads().iter().filter(|head| head.starts_with(method)).count()
    }
}

impl Drop for System {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// `n` lists, one in the other, as JSON.
fn nested(n: usize) -> String {
    format!("{}{}", "[".repeat(n), "]".repeat(n))
}

/// The status of an outcome, what its call came to, and the status that the
/// system answered.
fn came(outcome: &Outcome) -> (&'static str, Option<(Went, Option<u16>)>) {
    (outcome.status(), outcome.call.as_ref().map(|call| (call.went, call.status)))
}

pub(super) const CLOSE: &str = "o = invoke get(id: event.ticket)\nemit \"vx.closed\", {ticket: event.ticket, was: o.body.n}, {key: \"7\"}\n\
                     remember \"close\" for \"7d\"\ninvoke close(id: event.ticket)";

#[test]
fn a_preview_asks_each_read_once_and_the_act_never() {
    let system = System::new("action-preview", CLOSE);
    let asked = system.waits(json!({"ticket": 7}));
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    assert_eq!(asked.shown["calls"], json!({"service": "default:close", "args": {"id": 7}}));
    assert_eq!(asked.shown["sends"], json!([{"subject": "vx.closed", "payload": {"ticket": 7, "was": 0}, "key": "7"}]));
    assert_eq!(asked.shown["remembers"], json!([{"key": "close", "for": "7d"}]));
    assert_eq!((&asked.shown["took"][0]["service"], &asked.shown["took"][0]["answer"]["body"]), (&json!("default:get"), &json!({"n": 0})));
    assert_eq!(asked.shown["files"].as_array().unwrap().len(), 3, "{}", asked.shown);
    assert_eq!((asked.tool.as_str(), asked.file.as_str(), asked.about.as_str()), ("t", "flows/action_t.vjs", "about"));
    assert!(asked.id.starts_with("p-") && asked.trace_id.len() == 32, "{} {}", asked.id, asked.trace_id);
    let text = asked.json().to_string();
    let back = Asked::read(&serde_json::from_str(&text).unwrap()).unwrap();
    assert_eq!(back.json().to_string(), text);
    let mut lacking = asked.json();
    lacking["raw"].as_object_mut().unwrap().remove("went");
    assert_eq!(Asked::read(&lacking).err().unwrap(), "the record of this action lacks went");
}

#[test]
fn a_run_that_holds_nothing_answers_and_one_that_failed_says_why() {
    let system = System::new("action-nothing", "if event.ticket:\n    invoke close(id: 1)\nend\nrespond 200, {done: true}");
    assert_eq!(system.answered(json!({"ticket": false})), (r#"{"done":true}"#.to_string(), false));
    let failing = System::new("action-failing", "emit \"vx.a\", {a: 1}\no = invoke get(id: \"fail\")\ninvoke close(id: 1)");
    let (why, is_error) = failing.answered(json!({}));
    assert!(is_error && why.contains("500"), "{why}");
    assert_eq!(system.asked("POST") + failing.asked("POST"), 0);
}

#[test]
fn messages_alone_wait_for_a_person() {
    let system = System::new("action-messages", "emit \"vx.a\", {a: event.a}");
    let asked = system.waits(json!({"a": 1}));
    assert_eq!(asked.shown["calls"], Value::Null);
    assert!(system.card(&asked).starts_with("action t\n@ sends vx.a\n+{\n"));
}

#[test]
fn an_effect_that_the_card_would_hide_is_not_asked_and_its_value_is_not_said() {
    std::env::set_var("VEJAS_SECRET_ACTION_HIDDEN_KEY", "hidden-value-Qz7pLm2x");
    let secret = json!({"v": "hidden-value-Qz7pLm2x"});
    let rows = [
        ("invoke close(id: 1, body: {password: event.v})", "t: close", "args.body.password"),
        ("emit \"vx.a\", {a: [{password: event.v}]}", "t", "sends[0].payload.a[0].password"),
        ("emit \"vx.a\", {a: 1}, {headers: {authorization: event.v}}", "t", "sends[0].headers.authorization"),
        ("remember event.v for \"1d\"", "t", "remembers[0].key"),
        ("emit \"vx.\" + event.v, {a: 1}", "t", "sends[0].subject"),
    ];
    // handed out, as a call of a service that holds it would
    crate::secrets::default_store().get("action/hidden/key").unwrap();
    for (n, (src, what, path)) in rows.into_iter().enumerate() {
        let system = System::new(&format!("action-hidden-{n}"), src);
        let (why, is_error) = system.answered(secret.clone());
        let expected = format!(
            "{what} cannot be asked: {path} is not shown as it is, being masked or nested too deep, and a person cannot \
             approve what they cannot read. A secret goes in the settings of the service"
        );
        assert_eq!((why.as_str(), is_error), (expected.as_str(), true), "{src}");
        assert_eq!(system.asked("POST"), 0);
    }
}

/// The effects are whole or the call is not asked; the facts give way.
#[test]
fn effects_of_499_lines_are_asked_and_of_500_are_not() {
    let system = System::new("action-lines", "emit \"vx.a\", event.list\ninvoke close(id: 1)");
    let list = |n: usize| json!({"list": vec![0; n]});
    let effects = |asked: &Asked| system.card(asked).lines().skip(1).take_while(|line| *line != "@ files").count();
    let around = effects(&system.waits(list(100))) - 100;
    let asked = system.waits(list(499 - around));
    let card = system.card(&asked);
    assert_eq!(card.lines().count(), 501, "{card}");
    assert!(card.ends_with("\n@ and 2 more parts of what it read: read the proposal by its id (GET /proposals/{id})"), "{card}");
    let (why, is_error) = system.answered(list(500 - around));
    assert_eq!((why.as_str(), is_error), ("t is too big to read before approving it (501 lines): 500 lines and 64 KiB at most", true));
    let (why, _) = system.answered(json!({"list": ["x".repeat(MAX_BYTES)]}));
    assert!(why.starts_with("t is too big to read before approving it ("), "{why}");
}

/// A card of `effect` bytes sent, after the reads `took`.
fn card_of(effect: usize, took: Vec<Value>) -> String {
    let shown = json!({
        "calls": null, "sends": [{"subject": "vx.a", "payload": "x".repeat(effect)}], "remembers": [],
        "input": {}, "took": took, "files": [],
    });
    card(&shown).text("action", &"t".repeat(64))
}

#[test]
fn facts_are_put_in_order_while_the_card_has_room() {
    let read = |n: usize| json!({"service": "get", "args": {}, "at": 0, "answer": {"list": vec![0; n]}});
    // each read cut at 40 lines takes 44: eleven fit, with the last line
    let card = card_of(1, vec![read(100); 30]);
    assert_eq!(card.matches("@ it read get").count(), 11, "{card}");
    assert!(card.ends_with("\n@ and 19 more parts of what it read: read the proposal by its id (GET /proposals/{id})"), "{card}");
    assert!(card.lines().count() <= MAX_LINES + 1);
    // one that does not fit ends the facts, also before one that would
    let card = card_of(1, [vec![read(100); 11], vec![json!({"seen": "k", "held": true})]].concat());
    assert!(card.ends_with("\n@ it asked seen \"k\": yes"), "{card}");
    let card = card_of(1, [vec![read(100); 12], vec![json!({"seen": "k", "held": true})]].concat());
    assert!(card.ends_with("\n@ and 2 more parts of what it read: read the proposal by its id (GET /proposals/{id})"), "{card}");
}

/// Whatever the effects take, the facts and their last line fit, also when the
/// last fact would fill the card by itself.
#[test]
fn the_facts_stay_within_the_lines() {
    let took = |lines: usize| json!({"service": "get", "args": {}, "at": 0, "answer": vec![0; lines]});
    for n in 440..=496 {
        let shown = json!({
            "calls": null, "sends": [{"subject": "vx.a", "payload": vec![0; n]}], "remembers": [],
            "input": {}, "took": [took(1), took(1)], "files": [],
        });
        let lines = card(&shown).lines.len();
        assert!(lines <= MAX_LINES, "{n}: {lines}");
    }
    let files: Vec<Value> = (0..FACT_LINES + 1).map(|n| json!({"path": format!("f{n}"), "sha256": "a"})).collect();
    let shown = json!({"calls": null, "sends": [], "remembers": [], "input": {}, "took": [], "files": files});
    let card = card(&shown).text("action", "t");
    assert!(card.contains(" f39 a\n … 1 more line: read the proposal by its id (GET /proposals/{id})\n@ the agent gave"), "{card}");
}

#[test]
fn what_the_masks_change_is_hidden_in_the_facts() {
    let src = "try:\n    o = invoke get(id: \"deny\")\ncatch e:\n    x = e\nend\no = invoke get(id: \"cred\")\ninvoke close(id: 1)";
    let system = System::new("action-masked", src);
    let asked = system.waits(json!({"password": "Gv52hush"}));
    let card = system.card(&asked);
    assert!(card.contains("@ it failed") && card.contains("@ it was answered"), "{card}");
    for hidden in ["Gv52hush", "Rk83hush", "Tn19hush"] {
        assert!(!card.contains(hidden), "{hidden}: {card}");
    }
}

#[test]
fn a_line_of_a_fact_is_cut_and_the_facts_stay_within_the_bytes() {
    let read = |n: usize| json!({"service": "get", "args": {}, "at": 0, "answer": "é".repeat(n)});
    let card = card_of(1, vec![read(1012)]);
    let line = card.lines().find(|line| line.starts_with(" \"é")).unwrap();
    assert_eq!(line, format!(" \"{} … 814 more characters", "é".repeat(199)));
    // whole up to the last byte that leaves room for the first line
    for effect in 60_000..60_600 {
        let card = card_of(effect, vec![read(1000); 20]);
        assert!(card.len() <= MAX_BYTES, "{effect}: {}", card.len());
    }
    let (card, facts) = (card_of(MAX_BYTES - 120, vec![]), "@ files");
    assert!(!card.contains(facts) && card.ends_with("@ and 2 more parts of what it read: read the proposal by its id (GET /proposals/{id})"), "{card}");
}

#[test]
fn a_long_read_is_cut_on_the_card_which_says_so() {
    let system = System::new("action-long", "o = invoke get(id: \"long\")\ninvoke close(id: 1)");
    let card = system.card(&*system.waits(json!({})));
    // 2,000 items, and the lines around them
    assert!(card.ends_with("more lines: read the proposal by its id (GET /proposals/{id})"), "{card}");
    assert!(card.lines().count() < 100, "{card}");
    assert!(card.contains("@ calls default:close, with\n+{\n+  \"id\": 1\n+}"), "{card}");
}

#[test]
fn a_run_that_read_too_much_is_not_kept() {
    let system = System::new("action-wide", "o = invoke get(id: \"wide\")\ninvoke close(id: 1)");
    let (why, is_error) = system.answered(json!({}));
    let ends = " KiB to keep until a person decides, 512 KiB at most: what it read is kept twice, as it came and masked, so it may read some 250 KiB";
    assert!(is_error && why.starts_with("t takes ") && why.ends_with(ends), "{why}");
}

/// The whole text of a card, which an approval names by its hash.
#[test]
fn a_card_reads_so() {
    let answer: Vec<u32> = (0..50).collect();
    let shown = json!({
        "calls": {"service": "crm:close", "args": {"ticket": 7}},
        "sends": [
            {"subject": "vx.tickets.closed", "payload": {"ticket": 7, "note": "a\nb"}, "key": "7",
             "headers": {"x-by": "agent"}, "time": 1000},
            {"subject": "vx.a b", "payload": null},
        ],
        "remembers": [{"key": "close:7", "for": "7d"}],
        "input": {"ticket": 7},
        "took": [
            {"service": "crm:get", "args": {"id": 7}, "at": 1_800_000_000u64 / 86_400 * 86_400 + 37_862, "answer": answer},
            {"service": "crm:list", "args": {}, "at": 0, "failed": "crm:list: HTTP 503"},
            {"seen": "close:7", "held": false},
        ],
        "files": [{"path": "packs/crm/flows/close.vjs", "sha256": "3f2a"}],
    });
    let mut facts = String::from("\n [");
    for n in 0..39 {
        facts += &format!("\n   {n},");
    }
    let expected = format!(
        r##"action close
@ calls crm:close, with
+{{
+  "ticket": 7
+}}
@ then sends vx.tickets.closed, with key "7", with headers {{"x-by":"agent"}}, with time 1000
+{{
+  "note": "a\nb",
+  "ticket": 7
+}}
@ then sends "vx.a b"
+null
@ then remembers "close:7" for 7d
@ after crm:close it reads and answers: it sends and remembers nothing more
@ files
 packs/crm/flows/close.vjs 3f2a
@ the agent gave
 {{
   "ticket": 7
 }}
@ it read crm:get, at 2027-01-15 10:31:02 UTC, with
 {{
   "id": 7
 }}
@ it was answered{facts}
 … 12 more lines: read the proposal by its id (GET /proposals/{{id}})
@ it read crm:list, at 1970-01-01 00:00:00 UTC, with
 {{}}
@ it failed
 "crm:list: HTTP 503"
@ it asked seen "close:7": no"##
    );
    assert_eq!(card(&shown).text("action", "close"), expected);
}

#[test]
fn a_card_with_no_call_says_what_is_sent_and_nothing_of_after() {
    let shown = json!({"calls": null, "sends": [{"subject": "vx.a", "payload": 1}], "remembers": [], "input": {}, "took": [], "files": []});
    assert_eq!(card(&shown).text("action", "t"), "action t\n@ sends vx.a\n+1\n@ files\n@ the agent gave\n {}");
}

#[test]
fn an_action_asks_the_act_once_and_no_read_then_sends_and_remembers() {
    let system = System::new("action-perform", CLOSE);
    let asked = system.waits(json!({"ticket": 7}));
    let outcome = system.perform(&asked);
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 1));
    let trace_id = outcome.trace_id.clone().unwrap();
    assert!(trace_id.len() == 32 && trace_id != asked.trace_id, "{trace_id}");
    assert_eq!(
        outcome.json(),
        json!({"status": "done", "call": {"service": "default:close", "went": "accepted", "status": 200, "error": null},
               "answered": {"status": 200, "body": "{}"}, "error": null, "sent": ["vx.closed"], "not_sent": [], "unconfirmed": [],
               "remembered": ["close"], "not_remembered": [], "trace_id": trace_id})
    );
    assert_eq!(*system.world.published.lock().unwrap(), vec![(asked.id.clone(), vec!["vx.closed".to_string()])]);
    assert!(system.world.keys.0.lock().unwrap().contains("close"));
    let kept = system.world.kept.lock().unwrap();
    let attributes = &kept[0]["attributes"];
    assert_eq!(
        (&attributes["vejas.tool"], &attributes["vejas.action"], &attributes["vejas.caller.trace_id"]),
        (&json!("t"), &json!(asked.id), &json!(asked.trace_id)),
        "{}",
        kept[0]
    );
    assert_eq!((kept.len(), &kept[0]["trace_id"], &kept[0]["error"]), (1, &json!(trace_id), &Value::Null));
}

/// The act is refused, a `catch` takes it: the messages of its `try`, those
/// written before the act too, do not leave.
#[test]
fn a_call_that_failed_in_a_try_is_made_and_the_messages_of_the_try_do_not_leave() {
    let src = "emit \"vx.before\", {a: 1}\ntry:\n    emit \"vx.closed\", {a: 2}\n    remember \"k\" for \"1d\"\n    \
               o = invoke close(id: \"fail\")\ncatch e:\n    respond 502, {why: \"refused\"}\nend";
    let system = System::new("action-caught", src);
    let asked = system.waits(json!({}));
    let outcome = system.perform(&asked);
    assert_eq!(came(&outcome), ("unknown", Some((Went::Unclear, Some(500)))));
    assert_eq!(outcome.answered, Some((502, r#"{"why":"refused"}"#.to_string())));
    assert_eq!((outcome.sent, outcome.not_sent), (vec!["vx.before".to_string()], vec!["vx.closed".to_string()]));
    assert!(outcome.remembered.is_empty() && system.world.keys.0.lock().unwrap().is_empty());
    assert_eq!(system.asked("POST"), 1);
}

#[test]
fn a_call_that_fails_is_not_tried_again_and_nothing_leaves() {
    let system = System::new("action-fails", "emit \"vx.a\", {a: 1}\nremember \"k\" for \"1d\"\ninvoke close(id: \"fail\")");
    let asked = system.waits(json!({}));
    let outcome = system.perform(&asked);
    assert_eq!(came(&outcome), ("unknown", Some((Went::Unclear, Some(500)))));
    assert!(outcome.answered.is_none() && outcome.not_remembered == ["k"]);
    assert!(outcome.error.as_deref().is_some_and(|e| e.contains("500") && !e.contains("nothing was made")), "{:?}", outcome.error);
    assert_eq!((outcome.sent.len(), outcome.not_sent), (0, vec!["vx.a".to_string()]));
    assert!(outcome.remembered.is_empty() && system.world.published.lock().unwrap().is_empty());
    assert_eq!(system.asked("POST"), 1);
}

#[test]
fn an_answer_of_409_is_a_failed_action_that_was_made() {
    let system = System::new("action-409", "emit \"vx.a\", {a: 1}\ninvoke close(id: 1)\nrespond 409, {text: \"taken\"}");
    let outcome = system.perform(&*system.waits(json!({})));
    assert_eq!((came(&outcome), outcome.error.as_deref()), (("failed", Some((Went::Accepted, Some(200)))), None));
    assert_eq!(outcome.answered, Some((409, r#"{"text":"taken"}"#.to_string())));
    // the run ended: its message leaves, as an api flow's does
    assert_eq!(outcome.sent, vec!["vx.a".to_string()]);
}

#[test]
fn a_long_answer_is_cut() {
    let system = System::new("action-answer", "invoke close(id: 1)\nrespond 200, {text: event.text}");
    let asked = system.waits(json!({"text": "é".repeat(12_000)}));
    let (_, body) = system.perform(&asked).answered.unwrap();
    assert!(body.len() <= ANSWER_KEPT + '…'.len_utf8() && body.ends_with('…'), "{}", body.len());
}

#[test]
fn messages_that_the_bus_does_not_confirm_are_published_again_with_the_same_ids() {
    let system = System::new("action-again", "emit \"vx.a\", {a: 1}\nremember \"k\" for \"1d\"");
    let asked = system.waits(json!({}));
    system.world.refusing.store(2, Ordering::SeqCst);
    let outcome = system.perform(&asked);
    assert_eq!((came(&outcome), outcome.error), (("done", None), None));
    assert_eq!(outcome.sent, vec!["vx.a".to_string()]);
    let once = (asked.id.clone(), vec!["vx.a".to_string()]);
    assert_eq!(*system.world.published.lock().unwrap(), vec![once; 3]);
    assert_eq!(*system.world.waited.lock().unwrap(), vec![1, 2]);
}

#[test]
fn with_the_bus_away_the_act_is_made_and_the_outcome_says_what_did_not_leave() {
    let system = System::new("action-away", "emit \"vx.a\", {a: 1}\nremember \"k\" for \"1d\"\ninvoke close(id: 1)");
    let asked = system.waits(json!({}));
    system.world.refusing.store(usize::MAX, Ordering::SeqCst);
    let outcome = system.perform(&asked);
    assert_eq!(came(&outcome), ("failed", Some((Went::Accepted, Some(200)))));
    assert_eq!(outcome.error.as_deref(), Some("NATS unreachable"));
    assert_eq!((outcome.sent.len(), outcome.not_sent.len(), outcome.unconfirmed), (0, 0, vec!["vx.a".to_string()]));
    assert!(outcome.remembered.is_empty() && system.world.keys.0.lock().unwrap().is_empty());
    // 30 s of waits in all, and the act once
    assert_eq!(*system.world.waited.lock().unwrap(), vec![1, 2, 4, 8, 15]);
    assert_eq!(system.asked("POST"), 1);
}

#[test]
fn files_changed_since_the_preview_run_nothing() {
    let system = System::new("action-changed", CLOSE);
    let asked = system.waits(json!({"ticket": 7}));
    fs::write(system.root.join("services/close.vjs"), "emit \"vx.other\", {a: 1}\n").unwrap();
    let outcome = system.perform(&asked);
    assert_eq!((came(&outcome), &outcome.trace_id), (("failed", Some((Went::NotSent, None))), &None));
    assert_eq!(outcome.not_remembered, vec!["close".to_string()]);
    assert_eq!(outcome.error.as_deref(), Some("the files of the tool, or a value of its environment, changed since this was asked: nothing was made"));
    assert_eq!(outcome.not_sent, vec!["vx.closed".to_string()]);
    assert_eq!((system.asked("POST"), system.world.published.lock().unwrap().len()), (0, 0));
}

/// What `run_acting` refuses, an outcome says.
#[test]
fn a_run_that_does_not_go_as_its_preview_makes_nothing() {
    let system = System::new("action-differs", CLOSE);
    let mut asked = system.waits(json!({"ticket": 7}));
    asked.input = json!({"ticket": 8});
    let outcome = system.perform(&asked);
    assert_eq!(came(&outcome), ("failed", Some((Went::NotSent, None))));
    assert_eq!(outcome.error.as_deref(), Some("the run does not go as its preview went: nothing was made"));
    assert_eq!((system.asked("POST"), system.world.published.lock().unwrap().len()), (0, 0));
}

/// Before anything leaves, the run is held against its card: what the card does
/// not list is not made, and nothing else is then.
#[test]
fn a_run_that_holds_what_its_card_does_not_list_sends_nothing() {
    let src = "emit \"vx.a\", {a: 1}, {key: \"k\", headers: {h: \"1\"}, time: 5}\nemit \"vx.b\", {a: 2}\n\
               remember \"one\" for \"1d\"\nremember \"two\" for \"2d\"\ninvoke close(id: 1)";
    let system = System::new("action-card", src);
    type Edit = fn(&mut Value);
    let rows: [(&str, Edit); 12] = [
        ("message", |shown| shown["sends"][0]["subject"] = "vx.c".into()),
        ("message", |shown| shown["sends"][0]["payload"] = json!({"a": 9})),
        ("message", |shown| shown["sends"][0]["key"] = "z".into()),
        ("message", |shown| shown["sends"][0]["headers"] = json!({"h": "2"})),
        ("message", |shown| shown["sends"][0]["time"] = 6.into()),
        ("message", |shown| drop(shown["sends"][0].as_object_mut().unwrap().remove("time"))),
        ("message", |shown| shown["sends"][1]["key"] = "z".into()),
        ("message", |shown| drop(shown["sends"].as_array_mut().unwrap().remove(1))),
        ("message", |shown| shown["sends"].as_array_mut().unwrap().reverse()),
        ("key to remember", |shown| shown["remembers"][1]["key"] = "three".into()),
        ("key to remember", |shown| shown["remembers"][1]["for"] = "3d".into()),
        ("key to remember", |shown| shown["remembers"].as_array_mut().unwrap().reverse()),
    ];
    for (n, (what, edit)) in rows.into_iter().enumerate() {
        let mut asked = system.waits(json!({}));
        edit(&mut asked.shown);
        let outcome = system.perform(&asked).json();
        let why = format!("the run held a {what} that its card does not list: nothing was sent");
        assert_eq!((&outcome["status"], &outcome["error"]), (&json!("failed"), &json!(why)), "{n}: {outcome}");
        assert_eq!((&outcome["sent"], &outcome["remembered"]), (&json!([]), &json!([])), "{n}: {outcome}");
        // the act was asked before
        assert_eq!(system.asked("POST"), n + 1);
        assert!(record(&system).contains(&why), "{}", record(&system));
    }
    assert!(system.world.published.lock().unwrap().is_empty() && system.world.keys.0.lock().unwrap().is_empty());
    let asked = system.waits(json!({}));
    assert_eq!(system.perform(&asked).json()["status"], "done");
}

/// What a system that keeps its connections open was asked, and which of them
/// its client closed.
#[derive(Default)]
struct Open {
    heads: Mutex<Vec<String>>,
    closed: Mutex<Vec<String>>,
}

impl Open {
    /// The requests of one connection: a path under `/drop/` is taken, and the
    /// connection closed without an answer; under `/half/`, with half of one;
    /// under `/none/` and `/many/`, with what is none. Any other is answered.
    fn serve(&self, stream: &mut (impl std::io::Read + std::io::Write)) {
        let mut last = String::new();
        loop {
            let (mut head, mut byte) = (Vec::new(), [0]);
            while !head.ends_with(b"\r\n\r\n") {
                match stream.read(&mut byte) {
                    Ok(1) => head.push(byte[0]),
                    // still open after 5 s
                    Err(e) if e.kind() != std::io::ErrorKind::UnexpectedEof => return,
                    _ => return self.closed.lock().unwrap().push(last),
                }
            }
            last = String::from_utf8_lossy(&head).lines().next().unwrap_or_default().to_string();
            self.heads.lock().unwrap().push(last.clone());
            match () {
                _ if last.contains("/drop/") => return,
                _ if last.contains("/half/") => return stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{}").unwrap(),
                _ if last.contains("/none/") => return stream.write_all(b"220 ready\r\n\r\n").unwrap(),
                // more headers than an answer may have
                _ if last.contains("/many/") => {
                    let head = format!("HTTP/1.1 200 OK\r\n{}\r\n", "X-A: 1\r\n".repeat(200));
                    return stream.write_all(head.as_bytes()).unwrap();
                }
                _ => {}
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}").unwrap();
            stream.flush().unwrap();
        }
    }

    /// The first line of each request whose path is under `path`.
    fn asked(&self, path: &str) -> Vec<String> {
        self.heads.lock().unwrap().iter().filter(|head| head.contains(path)).cloned().collect()
    }

    /// Whether its client closes the connection of a request to `path`.
    fn closes(&self, path: &str) -> bool {
        (0..500).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            self.closed.lock().unwrap().iter().any(|last| last.contains(path))
        })
    }
}

/// The systems of the tests that follow, each with the lines that a service on
/// it has, its URL first: over HTTP, over TLS with an authority of its own, and
/// over TLS with a client's certificate as well.
fn open_systems() -> Vec<(Arc<Open>, String)> {
    use crate::connectors::trust::testing::{file, serve_each, CLIENT, CLIENT_CA, SERVER};
    let plain = Arc::new(Open::default());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let serves = plain.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let serves = serves.clone();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            std::thread::spawn(move || serves.serve(&mut stream));
        }
    });
    let mut systems = vec![(plain, format!("URL = \"{url}/PATH/{{id}}\"\n"))];
    std::env::set_var("VEJAS_SECRET_ACTION_OPEN_KEY", CLIENT.1);
    let pair = format!("CLIENT_CERT = \"{}\"\nCLIENT_KEY = secret(\"action/open/key\")\n", file("client.pem"));
    for (clients, more) in [(None, ""), (Some(CLIENT_CA), pair.as_str())] {
        let system = Arc::new(Open::default());
        let serves = system.clone();
        let port = serve_each("127.0.0.1", SERVER, clients, move |stream| serves.serve(stream));
        let url = format!("URL = \"https://localhost:{port}/PATH/{{id}}\"\nCA = \"{}\"\n{more}", file("ca.pem"));
        systems.push((system, url));
    }
    systems
}

/// A tool that reads a system and acts on it with `method` at `path`.
fn open_tool(name: &str, lines: &str, method: &str, path: &str) -> System {
    let service = |method: &str, path: &str, more: &str| {
        format!("driver \"http-rpc\"\nMETHOD = \"{method}\"\n{}{more}", lines.replace("PATH", path))
    };
    let root = workspace(
        name,
        &[
            ("services/get.vjs", &service("GET", "read", "READS = true\n")),
            ("services/close.vjs", &service(method, path, "")),
            ("flows/action_t.vjs", "tool \"t\"\no = invoke get(id: 1)\ninvoke close(id: 7)\n"),
        ],
    );
    System { stand: Stand::ok("{}"), root, world: Fake::default() }
}

/// A connection that a system keeps open serves reads alone: a request sent on
/// one that ends without an answer could be sent again on a new one.
#[test]
fn a_system_that_takes_the_act_and_closes_is_asked_once() {
    let mut again = Vec::new();
    for (n, (open, lines)) in open_systems().into_iter().enumerate() {
        for method in ["DELETE", "PUT", "GET", "OPTIONS"] {
            let system = open_tool(&format!("action-drop-{n}-{method}"), &lines, method, "drop");
            let asked = system.waits(json!({}));
            open.heads.lock().unwrap().clear();
            system.perform(&asked);
            if open.asked("/") != [format!("{method} /drop/7 HTTP/1.1")] {
                again.push(format!("{n} {:?}", open.asked("/")));
            }
        }
    }
    assert!(again.is_empty(), "{again:#?}");
}

#[test]
fn the_act_leaves_no_connection_open() {
    for (n, (open, lines)) in open_systems().into_iter().enumerate() {
        let system = open_tool(&format!("action-open-{n}"), &lines, "DELETE", "act");
        let outcome = system.perform(&*system.waits(json!({}))).json();
        assert_eq!((&outcome["status"], open.asked("/act/").len()), (&json!("done"), 1), "{n}: {outcome}");
        assert!(open.closes("/act/"), "{n}");
        assert!(!open.closed.lock().unwrap().iter().any(|last| last.contains("/read/")), "{n}");
    }
}

/// A tool whose act, a service that holds `declaration`, is caught or not.
fn act_of(name: &str, declaration: &str, caught: bool) -> System {
    let act = match caught {
        true => "try:\n    invoke close(id: 7)\ncatch e:\n    x = e\nend\nrespond 200, {fine: true}\n",
        false => "invoke close(id: 7)\n",
    };
    let close = format!("driver \"http-rpc\"\nMETHOD = \"POST\"\n{declaration}\n");
    let root = workspace(name, &[("services/close.vjs", &close), ("flows/action_t.vjs", &format!("tool \"t\"\n{act}"))]);
    System { stand: Stand::ok("{}"), root, world: Fake::default() }
}

/// What the call came to is noted where it is made: a tool that catches its
/// failure and answers 200 hides none of it.
#[test]
fn what_the_call_came_to_is_in_the_outcome_caught_or_not() {
    use crate::connectors::trust::testing::{file, serve_each, SERVER};
    let status = |status: u16| Stand::new(move |_| Some((status, "{}".into())));
    let (fails, lacks, mute) = (status(500), status(404), Stand::new(|_| None));
    let open = open_systems().remove(0).1;
    let tls = serve_each("127.0.0.1", SERVER, None, |_| {});
    // Nobody listens on port 1. One that is free now may be another test's a moment later.
    let gone = 1;
    let at = |url: &str| format!("URL = \"{url}/x/{{id}}\"\n");
    let on = |path: &str| open.replace("PATH", path);
    let rows = [
        (on("act"), "done", "accepted", json!(200), ""),
        (at(&lacks.url) + "ANSWERS = [200, 404]", "done", "accepted", json!(404), ""),
        (at(&lacks.url), "failed", "refused", json!(404), "close: HTTP 404"),
        (at(&status(400).url), "failed", "refused", json!(400), "close: HTTP 400"),
        (at(&status(499).url), "failed", "refused", json!(499), "close: HTTP 499"),
        // whether the call was made, none of these says
        (at(&fails.url), "unknown", "unclear", json!(500), "close: HTTP 500"),
        (at(&status(502).url), "unknown", "unclear", json!(502), "close: HTTP 502"),
        (at(&status(504).url), "unknown", "unclear", json!(504), "close: HTTP 504"),
        (at(&status(302).url), "unknown", "unclear", json!(302), "close: HTTP 302"),
        (at(&status(202).url) + "ANSWERS = [200]", "unknown", "unclear", json!(202), "close: HTTP 202"),
        (at(&mute.url) + "TIMEOUT_MS = 300", "unknown", "no answer", Value::Null, "close: timeout after 300 ms"),
        (on("drop"), "unknown", "no answer", Value::Null, "close: network: "),
        (on("half"), "unknown", "no answer", Value::Null, "close: network: "),
        (on("none"), "unknown", "no answer", Value::Null, "close: network: "),
        (on("many"), "unknown", "no answer", Value::Null, "close: "),
        (at(&format!("http://127.0.0.1:{gone}")), "failed", "not sent", Value::Null, "close: network: "),
        // the handshake fails: on a system that speaks no TLS, and on one of an unknown authority
        (at(&fails.url.replace("http:", "https:")) + "TIMEOUT_MS = 300", "failed", "not sent", Value::Null, "close: network: "),
        (at(&format!("https://localhost:{tls}")), "failed", "not sent", Value::Null, "close: network: "),
        (at(&format!("https://localhost:{tls}")) + &format!("CA = \"{}\"", file("none.pem")), "failed", "not sent", Value::Null, "close: CA "),
        (at("smtp://localhost"), "failed", "not sent", Value::Null, "close: "),
        (at(&fails.url) + "HEADERS = {x: \"a\\nb\"}", "failed", "not sent", Value::Null, "close: "),
    ];
    let mut wrong = Vec::new();
    for (n, (declaration, status, went, answered, why)) in rows.into_iter().enumerate() {
        for caught in [false, true] {
            let system = act_of(&format!("action-went-{n}-{caught}"), &declaration, caught);
            let outcome = system.perform(&*system.waits(json!({}))).json();
            let call = &outcome["call"];
            let ran_well = caught || why.is_empty();
            let holds = [
                outcome["status"] == status,
                call["service"] == "default:close" && call["went"] == went && call["status"] == answered,
                call["error"].as_str().map(|e| e.starts_with(why)) == (!why.is_empty()).then_some(true),
                // the tool's own answer, and its own error, are as they were
                outcome["answered"]["status"] == if ran_well { json!(200) } else { Value::Null },
                outcome["error"].is_null() == ran_well,
                outcome["error"].as_str().is_some_and(|e| e.ends_with(": nothing was made")) == (!caught && went == "not sent"),
            ];
            if holds != [true; 6] {
                wrong.push(format!("{n} {caught} {went}: {holds:?} {outcome}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The run ended well, the call was refused and a `catch` took it: what the
/// card listed in that `try` did not leave, and the outcome is no `done`.
#[test]
fn an_outcome_is_done_when_all_that_the_card_lists_is() {
    let src = "emit \"vx.before\", {a: 1}\nremember \"before\" for \"1d\"\ntry:\n    emit \"vx.closed\", {a: 2}\n    \
               remember \"closed\" for \"1d\"\n    invoke close(id: event.id)\n    x = 1 / event.zero\ncatch e:\n    x = e\nend\n\
               respond 200, {fine: true}";
    let system = System::new("action-all", src);
    // not taken; and accepted, the run failing after it in the same `try`
    for (args, status, went) in [(json!({"id": "fail", "zero": 1}), "unknown", "unclear"), (json!({"id": 1, "zero": 0}), "failed", "accepted")] {
        let outcome = system.perform(&*system.waits(args)).json();
        assert_eq!((&outcome["status"], &outcome["call"]["went"]), (&json!(status), &json!(went)), "{outcome}");
        assert_eq!((&outcome["sent"], &outcome["not_sent"]), (&json!(["vx.before"]), &json!(["vx.closed"])), "{outcome}");
        assert_eq!((&outcome["remembered"], &outcome["not_remembered"]), (&json!(["before"]), &json!(["closed"])), "{outcome}");
        assert_eq!(outcome["error"], "a catch of the run dropped what its try sent and remembered", "{outcome}");
        assert_eq!(outcome["answered"], json!({"status": 200, "body": "{\"fine\":true}"}));
    }
    let outcome = system.perform(&*system.waits(json!({"id": 1, "zero": 1}))).json();
    assert_eq!((&outcome["status"], &outcome["error"]), (&json!("done"), &Value::Null), "{outcome}");
    assert_eq!((&outcome["not_sent"], &outcome["not_remembered"]), (&json!([]), &json!([])), "{outcome}");
}

#[test]
fn a_run_that_fails_after_its_call_says_that_it_was_made() {
    let system = System::new("action-late", "emit \"vx.a\", {a: 1}\nremember \"k\" for \"1d\"\ninvoke close(id: 1)\nx = 1 / 0");
    let outcome = system.perform(&*system.waits(json!({}))).json();
    assert_eq!(outcome["status"], "failed", "{outcome}");
    assert_eq!(outcome["call"], json!({"service": "default:close", "went": "accepted", "status": 200, "error": null}));
    assert_eq!((&outcome["not_sent"], &outcome["not_remembered"]), (&json!(["vx.a"]), &json!(["k"])));
    assert!(outcome["error"].as_str().is_some_and(|e| !e.contains("nothing was made")), "{outcome}");
}

/// A mark that the bucket does not take is tried again while the messages would
/// be: written later it is there, and else the outcome names its key.
#[test]
fn a_mark_that_is_not_written_is_tried_again_for_30_seconds_in_all() {
    let src = "emit \"vx.a\", {a: 1}\nremember \"one\" for \"1d\"\nremember event.key for \"1d\"\nremember \"three\" for \"1d\"\ninvoke close(id: 1)";
    let system = System::new("action-marks", src);
    let asked = system.waits(json!({"key": "two"}));
    system.world.keys.1.store(2, Ordering::SeqCst);
    let outcome = system.perform(&asked).json();
    assert_eq!((&outcome["status"], &outcome["error"]), (&json!("done"), &Value::Null), "{outcome}");
    assert_eq!((&outcome["remembered"], &outcome["not_remembered"]), (&json!(["one", "two", "three"]), &json!([])));
    assert_eq!(*system.world.waited.lock().unwrap(), [1, 2]);

    let asked = system.waits(json!({"key": "unwritable"}));
    system.world.waited.lock().unwrap().clear();
    // the messages take 3 s of the 30
    system.world.refusing.store(2, Ordering::SeqCst);
    let outcome = system.perform(&asked).json();
    assert_eq!((&outcome["status"], &outcome["call"]["went"]), (&json!("failed"), &json!("accepted")), "{outcome}");
    assert_eq!((&outcome["sent"], &outcome["error"]), (&json!(["vx.a"]), &json!("remember: the bucket is away")));
    assert_eq!((&outcome["remembered"], &outcome["not_remembered"]), (&json!(["one"]), &json!(["unwritable", "three"])));
    assert_eq!(*system.world.waited.lock().unwrap(), [1, 2, 1, 2, 4, 8, 12]);
    assert_eq!(system.asked("POST"), 2);
}

/// What the URL of the service says of the arguments is known before it is
/// called: a person is asked for no call that cannot be made.
#[test]
fn a_call_that_cannot_be_made_is_not_asked_for() {
    let rows = [
        ("id: 1, key: 2", "close: the argument key appears nowhere in its URL"),
        ("key: 2, id: 1, URL: 3", "close: the argument URL has the name of a setting of the service"),
        ("body: {a: 1}", "close: its URL names {id}, which is no argument and no setting of the service"),
        ("id: null", "close: the argument id is null"),
        ("id: \"..\"", "close: the argument id makes the path segment \"..\", which would move the call to another path"),
    ];
    for (n, (args, why)) in rows.into_iter().enumerate() {
        let system = System::new(&format!("action-unfit-{n}"), &format!("emit \"vx.a\", {{a: 1}}\ninvoke close({args})"));
        assert_eq!(system.answered(json!({})), (why.to_string(), true), "{args}");
        assert_eq!(system.asked("POST"), 0);
        // caught, it is one failure like another: the run goes on, and so does its action
        let src = format!("try:\n    invoke close({args})\ncatch e:\n    emit \"vx.a\", {{service: e.service, why: e.error}}\nend\ninvoke close(id: 1)");
        let system = System::new(&format!("action-unfit-caught-{n}"), &src);
        let asked = system.waits(json!({}));
        assert_eq!(asked.shown["sends"][0]["payload"], json!({"service": "close", "why": why}));
        let outcome = system.perform(&asked).json();
        assert_eq!((&outcome["status"], system.asked("POST")), (&json!("done"), 1), "{outcome}");
    }
}

/// Two packages have a service of the same name: the card, the outcome and the
/// record say which one acts, and which one was read.
#[test]
fn a_service_is_named_with_its_package() {
    let system = System::new("action-packages", "invoke bank:wrap(id: 1)");
    let read = fs::read_to_string(system.root.join("services/get.vjs")).unwrap();
    let act = fs::read_to_string(system.root.join("services/close.vjs")).unwrap();
    for package in ["bank", "crm"] {
        let services = system.root.join(format!("packages/{package}/services"));
        fs::create_dir_all(&services).unwrap();
        fs::write(system.root.join(format!("packages/{package}/package.vjs")), "EXPORTS = [\"wrap\"]\n").unwrap();
        fs::write(services.join("look.vjs"), &read).unwrap();
        fs::write(services.join("send.vjs"), &act).unwrap();
        fs::write(services.join("wrap.vjs"), "o = invoke look(id: event.id)\ninvoke send(id: event.id)\n").unwrap();
    }
    let asked = system.waits(json!({}));
    assert_eq!((&asked.shown["calls"]["service"], &asked.shown["took"][0]["service"]), (&json!("bank:send"), &json!("bank:look")));
    let card = system.card(&asked);
    assert!(card.contains("@ calls bank:send, with\n") && card.contains("@ after bank:send it reads and answers"), "{card}");
    assert!(card.contains("@ it read bank:look, at "), "{card}");
    let outcome = system.perform(&asked).json();
    assert_eq!((&outcome["call"]["service"], &outcome["status"]), (&json!("bank:send"), &json!("done")), "{outcome}");
}

/// The action has its id and its time before its preview: both runs are given
/// them, and a service can send the id for a system to know a call by.
#[test]
fn an_action_is_given_its_id_and_its_time() {
    let system = System::new("action-envelope", "invoke close(id: envelope.id, body: {at: envelope.time})\nrespond 200, {id: envelope.id, at: envelope.time}");
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let before = now();
    let asked = system.waits(json!({}));
    let args = &asked.shown["calls"]["args"];
    assert_eq!(args["id"], json!(asked.id));
    let at = args["body"]["at"].as_u64().unwrap();
    assert!((before..=now()).contains(&at), "{before} {at}");
    let outcome = system.perform(&asked);
    assert_eq!(came(&outcome).0, "done", "{:?}", outcome.error);
    assert_eq!(outcome.answered, Some((200, json!({"at": at, "id": asked.id}).to_string())));
    assert!(system.stand.heads()[0].starts_with(&format!("POST /x/{} ", asked.id)), "{:?}", system.stand.heads());
    let other = system.waits(json!({}));
    assert_ne!(other.shown["calls"]["args"]["id"], json!(asked.id));
}

/// What is kept of a preview is read again when a person decides: one that
/// could not be is not asked.
#[test]
fn an_answer_nested_too_deep_to_be_kept_is_not_asked() {
    let of = |id: &str| System::new(&format!("action-{id}"), &format!("o = invoke get(id: \"{id}\")\ninvoke close(id: 1)"));
    let system = of("deeper");
    let why = "t read an answer nested too deep to keep until a person decides";
    assert_eq!(system.answered(json!({})), (why.to_string(), true));
    let system = of("deep");
    assert_eq!(system.perform(&*system.waits(json!({}))).status(), "done");
}

/// The masks write a text that is JSON anew: the same document hides nothing,
/// and the card lists the text as it is sent.
#[test]
fn a_json_text_in_an_effect_is_asked_as_it_is_sent() {
    let system = System::new("action-json-text", "emit \"vx.a\", {text: event.text}\ninvoke close(id: 1, body: {text: event.text})");
    for text in ["{\"a\": 1}", "[1, 2]", "{\"b\": 1, \"a\" : [ 1 ]}", "{\"a\": 1", "[1, "] {
        let asked = system.waits(json!({"text": text}));
        assert_eq!(asked.shown["sends"][0]["payload"], json!({"text": text}));
        assert_eq!(asked.shown["calls"]["args"]["body"], json!({"text": text}));
        assert!(system.card(&asked).contains(&format!("+  \"text\": {}\n", json!(text))), "{}", system.card(&asked));
        assert_eq!(system.perform(&asked).status(), "done", "{text}");
    }
    for text in ["{\"password\": \"Wq71hush\"}", "{\"a\": 1, \"password\": \"Wq71hush\""] {
        let (why, is_error) = system.answered(json!({"text": text}));
        assert!(is_error && why.starts_with("t: close cannot be asked: args.body.text is not shown as it is, "), "{why}");
        assert!(!why.contains("Wq71hush"), "{why}");
    }
}

/// An effect that the masks cut for its depth is refused in the same words.
#[test]
fn an_effect_nested_too_deep_to_be_shown_is_not_asked() {
    let system = System::new("action-deep-effect", "emit \"vx.a\", event.list");
    let list: Value = serde_json::from_str(&nested(110)).unwrap();
    let (why, is_error) = system.answered(json!({ "list": list }));
    let ends = " is not shown as it is, being masked or nested too deep, and a person cannot approve what they cannot read. \
                A secret goes in the settings of the service";
    assert!(is_error && why.starts_with("t cannot be asked: sends[0].payload") && why.ends_with(ends), "{why}");
}

/// The trace of the agent's calls says which of them a bound stopped: a
/// preview that stops at its call is none, nor is an action that differs.
#[test]
fn a_run_that_stops_at_its_call_is_past_no_budget() {
    let system = System::new("action-noted", &format!("{CLOSE}\nif event.again:\n    invoke close(id: 9)\nend"));
    crate::budget::noted();
    let asked = system.waits(json!({"ticket": 7, "again": true}));
    assert!(!crate::budget::noted(), "the stop at the call");
    let outcome = system.perform(&asked);
    assert_eq!(outcome.error.as_deref(), Some("a run acts once: close is not called"));
    assert!(!crate::budget::noted(), "the second call");
    let mut other = system.waits(json!({"ticket": 7}));
    other.input = json!({"ticket": 8});
    assert!(system.perform(&other).error.unwrap().starts_with("the run does not go as its preview went"));
    assert!(!crate::budget::noted(), "the other way");
    let ids = vec!["1"; 21].join(", ");
    let many = System::new("action-noted-many", &format!("for i in [{ids}]:\n    o = invoke get(id: i)\nend\ninvoke close(id: 1)"));
    assert!(many.answered(json!({})).0.contains("VEJAS_TOOL_CALLS_MAX") && crate::budget::noted());
}

const THREE: &str = "emit \"vx.a\", {a: 1}\nemit \"vx.b\", {a: 2}\nemit \"vx.c\", {a: 3}\nremember \"k\" for \"1d\"";

#[test]
fn a_message_refused_for_now_is_sent_again_alone_and_one_refused_for_good_is_not() {
    let system = System::new("action-refused", THREE);
    let asked = system.waits(json!({}));
    system.world.refused.lock().unwrap().extend([vec![("vx.b", false), ("vx.c", true)], vec![("vx.b", false)]]);
    let outcome = system.perform(&asked);
    assert_eq!(outcome.sent, ["vx.a", "vx.b"]);
    assert_eq!((&outcome.not_sent, outcome.unconfirmed.len()), (&vec!["vx.c".to_string()], 0));
    assert_eq!(outcome.error.as_deref(), Some("publish vx.c: refused, which no later try changes"));
    assert!(came(&outcome) == ("failed", None) && outcome.remembered.is_empty());
    let tried: Vec<Vec<String>> = system.world.published.lock().unwrap().iter().map(|(_, s)| s.clone()).collect();
    assert_eq!(tried, [vec!["vx.a", "vx.b", "vx.c"], vec!["vx.b"], vec!["vx.b"]]);
    assert_eq!(*system.world.waited.lock().unwrap(), [1, 2]);
}

#[test]
fn a_message_the_bus_did_not_speak_of_stays_unconfirmed_until_it_is_stored() {
    let system = System::new("action-unsaid", THREE);
    let asked = system.waits(json!({}));
    system.world.refusing.store(1, Ordering::SeqCst);
    system.world.refused.lock().unwrap().extend(vec![vec![("vx.b", false)]; 9]);
    let outcome = system.perform(&asked);
    assert_eq!(outcome.sent, ["vx.a", "vx.c"]);
    assert_eq!((outcome.not_sent.len(), outcome.unconfirmed), (0, vec!["vx.b".to_string()]));
    assert_eq!(outcome.error.as_deref(), Some("publish vx.b: refused"));
}

#[test]
fn a_message_refused_from_the_first_try_is_not_sent() {
    let system = System::new("action-never", THREE);
    let asked = system.waits(json!({}));
    system.world.refused.lock().unwrap().extend(vec![vec![("vx.a", false)]; 9]);
    let outcome = system.perform(&asked);
    assert_eq!((&outcome.sent, &outcome.not_sent), (&vec!["vx.b".to_string(), "vx.c".to_string()], &vec!["vx.a".to_string()]));
    assert!(outcome.unconfirmed.is_empty() && came(&outcome) == ("failed", None));
}

/// The record of the last action's run, as text.
fn record(system: &System) -> String {
    system.world.kept.lock().unwrap().last().unwrap().to_string()
}

#[test]
fn a_run_that_failed_marks_nothing() {
    let system = System::new("action-unmarked", "remember \"k\" for \"1d\"\ninvoke close(id: \"fail\")");
    let outcome = system.perform(&*system.waits(json!({})));
    assert!(outcome.status() == "unknown" && outcome.remembered.is_empty());
    assert!(system.world.keys.0.lock().unwrap().is_empty());
}

#[test]
fn a_mark_not_written_and_a_message_not_sent_are_on_the_record_of_the_run() {
    let system = System::new("action-mark-away", "remember \"unwritable\" for \"1d\"\ninvoke close(id: 1)");
    let outcome = system.perform(&*system.waits(json!({})));
    assert_eq!(outcome.error.as_deref(), Some("remember: the bucket is away"));
    assert!(outcome.status() == "failed" && outcome.remembered.is_empty());
    assert!(record(&system).contains("vejas.remember.error"), "{}", record(&system));
    let system = System::new("action-unsent", "emit \"vx.a\", {a: 1}");
    let asked = system.waits(json!({}));
    system.world.refused.lock().unwrap().push_back(vec![("vx.a", true)]);
    system.perform(&asked);
    assert!(record(&system).contains("which no later try changes"), "{}", record(&system));
}

/// A message that did not leave, or that the bus did not confirm, is enough: the
/// outcome is no `done`, though the tool answered and had nothing to remember.
/// "nothing was made" is said only when none of them left or may have.
#[test]
fn a_message_not_known_to_be_stored_is_no_done() {
    let two = "emit \"vx.a\", {a: 1}\nemit \"vx.b\", {a: 2}";
    let system = System::new("action-half-sent", two);
    let asked = system.waits(json!({}));
    system.world.refused.lock().unwrap().push_back(vec![("vx.b", true)]);
    let outcome = system.perform(&asked);
    assert_eq!((outcome.status(), outcome.sent.len(), outcome.not_sent.len()), ("failed", 1, 1));
    assert_eq!(outcome.error.as_deref(), Some("publish vx.b: refused, which no later try changes"));

    let system = System::new("action-none-sent", "emit \"vx.a\", {a: 1}");
    let asked = system.waits(json!({}));
    system.world.refused.lock().unwrap().push_back(vec![("vx.a", true)]);
    let outcome = system.perform(&asked);
    assert_eq!(outcome.error.as_deref(), Some("publish vx.a: refused, which no later try changes: nothing was made"));
    // not confirmed: it may be there
    system.world.refusing.store(99, Ordering::SeqCst);
    let outcome = system.perform(&asked);
    assert_eq!((outcome.status(), outcome.not_sent.len(), outcome.unconfirmed.len()), ("failed", 0, 1));
    assert_eq!(outcome.error.as_deref(), Some("NATS unreachable"));
}

/// A mark that was tried may be written: "nothing was made" is not said. And a
/// refusal that says by itself that nothing was sent says it once.
#[test]
fn nothing_was_made_is_said_when_it_is_known_and_once() {
    let system = System::new("action-mark-only", "remember \"unwritable\" for \"1d\"");
    let outcome = system.perform(&*system.waits(json!({})));
    assert_eq!(outcome.error.as_deref(), Some("remember: the bucket is away"));

    let system = System::new("action-unlisted-alone", "emit \"vx.a\", {a: 1}");
    let mut asked = system.waits(json!({}));
    asked.shown["sends"] = json!([]);
    let outcome = system.perform(&asked);
    assert_eq!(outcome.error.as_deref(), Some("the run held a message that its card does not list: nothing was sent"));
}

/// A `catch` that drops a message alone, or a key alone, is said.
#[test]
fn what_a_catch_dropped_is_said_for_a_message_and_for_a_key() {
    for (n, effect) in ["emit \"vx.a\", {a: 1}", "remember \"k\" for \"1d\""].into_iter().enumerate() {
        let src = format!("try:\n    {effect}\n    invoke close(id: \"fail\")\ncatch e:\n    x = e\nend");
        let system = System::new(&format!("action-dropped-{n}"), &src);
        let outcome = system.perform(&*system.waits(json!({})));
        assert_eq!(outcome.error.as_deref(), Some("a catch of the run dropped what its try sent and remembered"), "{src}");
    }
}

/// The 30 seconds are those that pass, a try that waits for the bus among them,
/// and not the pauses alone.
#[test]
fn the_time_that_a_try_takes_counts_in_the_30_seconds() {
    let world = Fake::default();
    let mut tries = Tries::begin();
    tries.started -= SEND_FOR;
    assert!(!tries.again(&world));
    assert!(world.waited.lock().unwrap().is_empty());
}

#[test]
fn the_hop_of_a_preview_names_its_action() {
    let system = System::new("action-hop", CLOSE);
    let Previewed::Waits(asked, span, extras) = system.preview(json!({"ticket": 7})) else { panic!("answered") };
    let line = record::rendered_line(&span, &extras);
    assert!(line.contains(&asked.id), "{line}");
}

/// The run that a person approves gives `received()` what the card was made
/// with, that of the call, however long after: the record keeps it.
#[test]
fn an_approved_action_has_when_its_call_came() {
    let system = System::new("action-received", "emit \"vx.out\", {at: received()}\no = invoke close(id: event.id)\nrespond 200, {}");
    let asked = system.waits(json!({"id": 1}));
    let came = asked.received.expect("the record keeps it");
    let at = crate::vjs::instant_text(came).unwrap();
    assert!(system.card(&asked).contains(&at), "{}", system.card(&asked));
    std::thread::sleep(Duration::from_millis(20));
    let outcome = system.perform(&asked);
    let published = system.world.published.lock().unwrap().len();
    // a run that gave another instant would hold what its card does not list,
    // and send nothing
    assert_eq!(published, 1, "{:?}", outcome.error);
    let _ = std::fs::remove_dir_all(&system.root);
}

/// A database answers no status: the code of its refusal says that it did
/// nothing, unless it is one that leaves the commit unknown.
#[test]
fn what_a_database_came_to_is_told_without_a_status() {
    let shown = json!({"calls": {"service": "default:orders"}});
    let went = |gave: Option<Result<Option<u16>, Failure>>| {
        let called = Called::of(&shown, gave.as_ref()).unwrap().json();
        (called["went"].clone(), called["status"].clone(), called["error"].clone())
    };
    let failed = |code: Option<&str>, left: bool| {
        let code = code.map(str::to_string);
        Some(Err(Failure { code, left, ..Failure::unanswered("orders: no".into()) }))
    };
    for (gave, want, error) in [
        (Some(Ok(None)), "accepted", Value::Null),
        (failed(Some("23505"), false), "refused", json!("orders: no")),
        (failed(Some("57P01"), true), "no answer", json!("orders: no")),
        (failed(None, true), "no answer", json!("orders: no")),
        (failed(None, false), "not sent", json!("orders: no")),
        (None, "not sent", Value::Null),
    ] {
        assert_eq!(went(gave), (json!(want), Value::Null, error), "{want}");
    }
}

#[test]
fn a_key_remembered_since_the_card_was_made_stops_the_action() {
    const ONCE: &str = "if seen(event.id):\n  respond 200, {already: true}\nelse:\n  remember event.id for \"7d\"\n\
                        emit \"vx.noted\", {note: event.note}\n  invoke close(id: event.id)\nend";
    let system = System::new("action-remembered", ONCE);
    let first = system.waits(json!({"id": "A-1", "note": "x"}));
    let second = system.waits(json!({"id": "A-1", "note": "y"}));
    assert_eq!(system.perform(&first).error, None);
    let outcome = system.perform(&second);
    let why = "\"A-1\" was remembered since the card was made: nothing was made";
    assert_eq!(outcome.error.as_deref(), Some(why));
    assert_eq!(system.asked("POST"), 1);

    // a memory that does not answer
    let third = system.waits(json!({"id": "B-1", "note": "x"}));
    system.world.keys.2.store(true, Ordering::SeqCst);
    let why = system.perform(&third).error.unwrap();
    assert!(why.starts_with("seen(): ") && why.ends_with(": nothing was made"), "{why}");
    assert_eq!(system.asked("POST"), 1);
}

#[test]
fn a_key_that_the_card_found_remembered_is_taken_as_it_was() {
    let system = System::new("action-found", "x = seen(event.id)\nemit \"vx.found\", {was: x}\ninvoke close(id: event.id)");
    system.world.keys.0.lock().unwrap().insert("A-1".into());
    let asked = system.waits(json!({"id": "A-1"}));
    system.world.keys.0.lock().unwrap().clear();
    assert_eq!(system.perform(&asked).error, None);
    assert_eq!(system.asked("POST"), 1);
}
