use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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

#[derive(Default)]
struct Fake {
    keys: Arc<Keys>,
}

impl World for Fake {
    fn memory(&self, _: &str) -> Arc<dyn vjs::Memory> {
        self.keys.clone()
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
        let root = workspace(name, &[("services/get.vjs", &reads), ("services/close.vjs", &acts), ("flows/t.vjs", &flow)]);
        System { stand, root, world: Fake::default() }
    }

    fn tool(&self) -> Checked {
        match check_tool(&self.root, &self.root.join("flows/t.vjs").display().to_string()) {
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

    fn card(&self, asked: &Asked) -> String {
        card("t", &asked.shown).text("action", "t")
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
    assert_eq!((asked.tool.as_str(), asked.file.as_str(), asked.about.as_str()), ("t", "flows/t.vjs", "about"));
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
    assert!(system.card(&asked).starts_with("action t\n@sends vx.a\n+{\n"));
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
    let lines = |asked: &Asked| card("t", &asked.shown).lines.len();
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
    assert!(card.contains("more lines, in the trace of this run\n@files"), "{card}");
    assert!(card.lines().count() < 100, "{card}");
    assert!(card.contains("@calls close, with\n+{\n+  \"id\": 1\n+}"), "{card}");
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
@calls crm:close, with
+{{
+  "ticket": 7
+}}
@then sends vx.tickets.closed, with key "7", with headers {{"x-by":"agent"}}, with time 1000
+{{
+  "note": "a\nb",
+  "ticket": 7
+}}
@then sends "vx.a b"
+null
@then remembers "close:7" for 7d
@after crm:close it reads and answers: it sends and remembers nothing more
@the agent gave
 {{
   "ticket": 7
 }}
@it read crm:get, at 10:31:02 UTC, with
 {{
   "id": 7
 }}
@it was answered{facts}
 … 12 more lines, in the trace of this run
@it read crm:list, at 00:00:00 UTC, with
 {{}}
@it failed
 "crm:list: HTTP 503"
@it asked seen "close:7": no
@files
 packs/crm/flows/close.vjs 3f2a"##
    );
    assert_eq!(card("close", &shown).text("action", "close"), expected);
}

#[test]
fn a_card_with_no_call_says_what_is_sent_and_nothing_of_after() {
    let shown = json!({"calls": null, "sends": [{"subject": "vx.a", "payload": 1}], "remembers": [], "input": {}, "took": [], "files": []});
    assert_eq!(card("t", &shown).text("action", "t"), "action t\n@sends vx.a\n+1\n@the agent gave\n {}\n@files");
}
