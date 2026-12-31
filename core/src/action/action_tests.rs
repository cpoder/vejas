use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::tool_run::{check_tool, Tool};
use crate::vjs::tool_tests::{workspace, Stand};

/// The memory of a flow, held here.
#[derive(Default)]
struct Keys(Mutex<HashSet<String>>);

impl vjs::Memory for Keys {
    fn seen(&self, key: &str) -> Result<bool, String> {
        Ok(self.0.lock().unwrap().contains(key))
    }
}

impl Marks for Keys {
    fn hold(&self, _: &[(String, Duration)]) {}
    fn write(&self, marks: &[(String, Duration)]) -> Result<(), String> {
        self.0.lock().unwrap().extend(marks.iter().map(|(key, _)| key.clone()));
        Ok(())
    }
    fn release(&self, _: &[(String, Duration)]) {}
}

/// The bus and the flow's memory. The first `refusing` publications are not
/// confirmed; each is kept with its id.
#[derive(Default)]
struct Fake {
    keys: Arc<Keys>,
    refusing: AtomicUsize,
    published: Mutex<Vec<(String, Vec<String>)>>,
    waited: Mutex<Vec<u64>>,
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
    fn publish(&self, ctx: &vjs::Ctx, _: &trace::Context, id: &str) -> Result<(), Unsent> {
        let subjects = ctx.emits.iter().map(|(subject, _)| subject.clone()).collect();
        self.published.lock().unwrap().push((id.to_string(), subjects));
        let refuse = self.refusing.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        match refuse {
            Ok(_) => Err(Unsent::Unconfirmed("NATS unreachable".into())),
            Err(_) => Ok(()),
        }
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
/// with `wide` a text of 600 KiB; any other says which request it is.
struct System {
    stand: Stand,
    root: PathBuf,
    world: Fake,
}

impl System {
    fn new(name: &str, src: &str) -> System {
        let asked = AtomicUsize::new(0);
        let stand = Stand::new(move |head| {
            let n = asked.fetch_add(1, Ordering::SeqCst);
            let body = match () {
                _ if head.contains("fail") => return Some((500, "{}".into())),
                _ if head.contains("long") => json!({"list": vec![0; 2000]}),
                _ if head.contains("wide") => json!({"text": "x".repeat(600 * 1024)}),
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

    fn waits(&self, args: Value) -> Box<Asked> {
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
    fn asked(&self, method: &str) -> usize {
        self.stand.heads().iter().filter(|head| head.starts_with(method)).count()
    }
}

impl Drop for System {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

const CLOSE: &str = "o = invoke get(id: event.ticket)\nemit \"vx.closed\", {ticket: event.ticket, was: o.body.n}, {key: \"7\"}\n\
                     remember \"close\" for \"7d\"\ninvoke close(id: event.ticket)";

#[test]
fn a_preview_asks_each_read_once_and_the_act_never() {
    let system = System::new("action-preview", CLOSE);
    let asked = system.waits(json!({"ticket": 7}));
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    assert_eq!(asked.shown["calls"], json!({"service": "close", "args": {"id": 7}}));
    assert_eq!(asked.shown["sends"], json!([{"subject": "vx.closed", "payload": {"ticket": 7, "was": 0}, "key": "7"}]));
    assert_eq!(asked.shown["remembers"], json!([{"key": "close", "for": "7d"}]));
    assert_eq!((&asked.shown["took"][0]["service"], &asked.shown["took"][0]["answer"]["body"]), (&json!("get"), &json!({"n": 0})));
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
        ("invoke close(id: 1, a: {password: event.v})", "t: close", "args.a.password"),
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
            "{what} cannot be asked: {path} is a value that the card hides, and a person cannot approve what they \
             cannot read. Put a secret in the settings of the service"
        );
        assert_eq!((why.as_str(), is_error), (expected.as_str(), true), "{src}");
        assert_eq!(system.asked("POST"), 0);
    }
}

#[test]
fn a_card_of_500_lines_is_asked_and_one_of_501_is_not() {
    let system = System::new("action-lines", "emit \"vx.a\", event.list\ninvoke close(id: 1)");
    let list = |n: usize| json!({"list": vec![0; n]});
    let lines = |asked: &Asked| card(&asked.shown).lines.len();
    // the list is on the card twice, sent whole and given cut at 40 lines
    let around = lines(&system.waits(list(100))) - 100;
    assert_eq!(lines(&system.waits(list(500 - around))), 500);
    let (why, is_error) = system.answered(list(501 - around));
    assert_eq!((why.as_str(), is_error), ("t is too big to read before approving it (501 lines): 500 lines and 64 KiB at most", true));
    let (why, _) = system.answered(json!({"list": ["x".repeat(MAX_BYTES)]}));
    assert!(why.starts_with("t is too big to read before approving it ("), "{why}");
}

#[test]
fn a_long_read_is_cut_on_the_card_which_says_so() {
    let system = System::new("action-long", "o = invoke get(id: \"long\")\ninvoke close(id: 1)");
    let card = system.card(&*system.waits(json!({})));
    // 2,000 items, and the lines around them
    assert!(card.contains("more lines, in the trace of this run\n@ files"), "{card}");
    assert!(card.lines().count() < 100, "{card}");
    assert!(card.contains("@ calls close, with\n+{\n+  \"id\": 1\n+}"), "{card}");
}

#[test]
fn a_run_that_read_too_much_is_not_kept() {
    let system = System::new("action-wide", "o = invoke get(id: \"wide\")\ninvoke close(id: 1)");
    let (why, is_error) = system.answered(json!({}));
    assert!(is_error && why.starts_with("t read ") && why.ends_with("KiB, too much to keep until a person decides (512 KiB at most)"), "{why}");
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
@ the agent gave
 {{
   "ticket": 7
 }}
@ it read crm:get, at 10:31:02 UTC, with
 {{
   "id": 7
 }}
@ it was answered{facts}
 … 12 more lines, in the trace of this run
@ it read crm:list, at 00:00:00 UTC, with
 {{}}
@ it failed
 "crm:list: HTTP 503"
@ it asked seen "close:7": no
@ files
 packs/crm/flows/close.vjs 3f2a"##
    );
    assert_eq!(card(&shown).text("action", "close"), expected);
}

#[test]
fn a_card_with_no_call_says_what_is_sent_and_nothing_of_after() {
    let shown = json!({"calls": null, "sends": [{"subject": "vx.a", "payload": 1}], "remembers": [], "input": {}, "took": [], "files": []});
    assert_eq!(card(&shown).text("action", "t"), "action t\n@ sends vx.a\n+1\n@ the agent gave\n {}\n@ files");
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
        json!({"status": "done", "made": "close", "answered": {"status": 200, "body": "{}"}, "error": null,
               "sent": ["vx.closed"], "not_sent": [], "remembered": ["close"], "trace_id": trace_id})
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
    assert_eq!((outcome.done, outcome.made.as_deref()), (false, Some("close")));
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
    assert_eq!((outcome.done, outcome.made.as_deref(), outcome.answered), (false, Some("close"), None));
    assert!(outcome.error.as_deref().is_some_and(|e| e.contains("500") && !e.contains("nothing was made")), "{:?}", outcome.error);
    assert_eq!((outcome.sent.len(), outcome.not_sent), (0, vec!["vx.a".to_string()]));
    assert!(outcome.remembered.is_empty() && system.world.published.lock().unwrap().is_empty());
    assert_eq!(system.asked("POST"), 1);
}

#[test]
fn an_answer_of_409_is_a_failed_action_that_was_made() {
    let system = System::new("action-409", "emit \"vx.a\", {a: 1}\ninvoke close(id: 1)\nrespond 409, {text: \"taken\"}");
    let outcome = system.perform(&*system.waits(json!({})));
    assert_eq!((outcome.done, outcome.made.as_deref(), outcome.error.as_deref()), (false, Some("close"), None));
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
    assert!(outcome.done, "{:?}", outcome.error);
    assert_eq!((outcome.made, outcome.sent), (None, vec!["vx.a".to_string()]));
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
    assert_eq!((outcome.done, outcome.made.as_deref()), (false, Some("close")));
    assert_eq!(outcome.error.as_deref(), Some("NATS unreachable"));
    assert_eq!((outcome.sent.len(), outcome.not_sent), (0, vec!["vx.a".to_string()]));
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
    assert_eq!((outcome.done, outcome.made, outcome.trace_id), (false, None, None));
    assert_eq!(outcome.error.as_deref(), Some("the files have changed since this was asked: nothing was made"));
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
    assert_eq!((outcome.done, outcome.made), (false, None));
    assert_eq!(outcome.error.as_deref(), Some("the run does not go as its preview went: nothing was made"));
    assert_eq!((system.asked("POST"), system.world.published.lock().unwrap().len()), (0, 0));
}
