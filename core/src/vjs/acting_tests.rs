//! The preview of a tool that acts and its action (`tape`), run directly on the
//! engine, against a system that counts what it is asked.

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use serde_json::json;

use super::tape::{from_json, run_acting, to_json, Acting, Taken};
use super::tool_tests::{workspace, Stand};
use super::*;

const DIFFERS: &str = "the run does not go as its preview went";

#[derive(Default)]
struct Keys(Mutex<HashSet<String>>);

impl Keys {
    fn add(&self, key: &str) {
        self.0.lock().unwrap().insert(key.to_string());
    }
}

impl Memory for Keys {
    fn seen(&self, key: &str) -> Result<bool, String> {
        match key {
            "down" => Err("the bucket did not answer".into()),
            _ => Ok(self.0.lock().unwrap().contains(key)),
        }
    }
}

/// A system, and the services of a tool on it: `get` and `list` read, `close` acts.
struct System {
    stand: Stand,
    root: PathBuf,
    keys: Arc<Keys>,
}

/// What a preview leaves: what the queue would keep.
#[derive(Debug)]
struct Card {
    tape: String,
    went: String,
    sent: Vec<(String, Value)>,
    remembered: Vec<String>,
    act: Option<String>,
    snapshot: Arc<Snapshot>,
}

struct Acted {
    ran: Result<(), String>,
    sent: Vec<(String, Value)>,
    remembered: Vec<String>,
    act: Option<String>,
}

/// Each answer says which it is; a path with `fail` is refused.
fn answers() -> impl FnMut(&str) -> Option<(u16, String)> + Send + 'static {
    let asked = AtomicUsize::new(0);
    move |head| {
        let n = asked.fetch_add(1, Ordering::SeqCst);
        match head.contains("fail") {
            true => Some((500, "{}".into())),
            false if head.contains("/big") => Some((200, json!({"n": n, "text": "x".repeat(1 << 20)}).to_string())),
            false => Some((200, json!({ "n": n }).to_string())),
        }
    }
}

fn system(name: &str) -> System {
    let stand = Stand::new(answers());
    let reads = stand.service("READS = true\n");
    let acts = stand.service("").replace("\"GET\"", "\"POST\"");
    let root = workspace(
        name,
        &[
            ("services/get.vjs", &reads),
            ("services/list.vjs", &reads),
            ("services/close.vjs", &acts),
            ("services/inner.vjs", "emit \"vx.inner\", {a: 1}\ninvoke close(id: 1)\n"),
            ("services/outer.vjs", "emit \"vx.outer\", {a: 1}\nremember \"outer\" for \"1d\"\ninvoke inner()\n"),
            ("services/late.vjs", "emit \"vx.late\", {a: 1}\n"),
            ("services/within.vjs", "emit \"vx.within\", {a: (invoke close(id: 1)).body.n}\n"),
        ],
    );
    System { stand, root, keys: Arc::default() }
}

fn show(act: Option<&tape::Call>) -> Option<String> {
    act.map(|call| format!("{} {}", call.service, Value::Object(call.args.clone())))
}

impl System {
    fn snapshot(&self, src: &str) -> Arc<Snapshot> {
        Arc::new(crate::tool_reach::reach(&self.root, &self.root.join("flows/t.vjs"), src).0)
    }

    fn run(&self, src: &str, snapshot: Arc<Snapshot>, acting: Acting) -> (Ctx, Result<(), String>, Engine) {
        let mut engine = Engine::of_action(self.root.clone(), "default".into(), snapshot, acting);
        engine.remember_in(Some(self.keys.clone()));
        let (ctx, ran) = run_acting(&parse(src).unwrap(), &json!({}), Map::new(), &mut engine);
        (ctx, ran, engine)
    }

    fn preview(&self, src: &str) -> Result<Card, String> {
        let snapshot = self.snapshot(src);
        let (ctx, ran, mut engine) = self.run(src, snapshot.clone(), Acting::preview());
        ran?;
        Ok(Card {
            tape: to_json(&engine.take_tape()).to_string(),
            went: engine.went().unwrap(),
            sent: ctx.emits,
            remembered: ctx.marks.into_iter().map(|(key, _)| key).collect(),
            act: show(engine.act()),
            snapshot,
        })
    }

    /// The action of `card`, running `src`.
    fn act_as(&self, card: &Card, src: &str, tape: Vec<Taken>) -> Acted {
        let acting = Acting::action(tape, card.went.clone());
        let (ctx, ran, engine) = self.run(src, self.snapshot(src), acting);
        let remembered = ctx.marks.into_iter().map(|(key, _)| key).collect();
        Acted { ran, sent: ctx.emits, remembered, act: show(engine.act()) }
    }

    fn act(&self, card: &Card, src: &str) -> Acted {
        self.act_as(card, src, card.taken())
    }

    /// The requests whose head starts with `method`.
    fn asked(&self, method: &str) -> usize {
        self.stand.heads().iter().filter(|head| head.starts_with(method)).count()
    }
}

impl Card {
    fn taken(&self) -> Vec<Taken> {
        from_json(&serde_json::from_str(&self.tape).unwrap()).unwrap()
    }
}

fn subjects(sent: &[(String, Value)]) -> Vec<&str> {
    sent.iter().map(|(subject, _)| subject.as_str()).collect()
}

#[test]
fn a_preview_reads_and_stops_and_its_action_acts_once_on_the_same_reads() {
    let system = system("acting-once");
    system.keys.add("k");
    let src = "a = invoke get(id: 1)\ns = seen(\"k\")\nemit \"vx.a\", {n: a.body.n, s: s}\nremember \"m\" for \"1d\"\n\
               o = invoke close(id: 2)\nb = invoke get(id: 3)\nt = seen(\"later\")\n";
    let card = system.preview(src).unwrap();
    assert_eq!(card.act.as_deref(), Some("default:close {\"id\":2}"));
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    assert_eq!((card.sent.clone(), card.remembered.clone()), (vec![("vx.a".into(), json!({"n": 0, "s": true}))], vec!["m".into()]));
    // the memory says otherwise now; the action takes what the preview took
    system.keys.0.lock().unwrap().clear();
    let acted = system.act(&card, src);
    assert_eq!(acted.ran, Ok(()));
    assert_eq!((acted.sent, acted.remembered, acted.act), (card.sent, card.remembered, card.act));
    // the read before the act was not asked again, the one after it was
    assert_eq!((system.asked("GET /x/1"), system.asked("GET /x/3"), system.asked("POST")), (1, 1, 1));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn after_the_act_the_memory_is_read_and_reads_are_counted() {
    let system = system("acting-after");
    let src = "invoke close(id: 1)\ns = seen(\"k\")\nrespond 200, {s: s}\n";
    let card = system.preview(src).unwrap();
    system.keys.add("k");
    let snapshot = card.snapshot.clone();
    let (ctx, ran, _) = system.run(src, snapshot, Acting::action(card.taken(), card.went.clone()));
    assert_eq!((ran, ctx.response.unwrap().1), (Ok(()), json!({"s": true})));
    let ids = (0..21).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let many = format!("invoke close(id: 1)\nfor i in [{ids}]:\n    invoke get(id: i)\nend\n");
    let card = system.preview(&many).unwrap();
    let why = system.act(&card, &many).ran.unwrap_err();
    assert!(why.starts_with("a tool's run makes 20 calls"), "{why}");
    assert_eq!(system.asked("GET"), 20);
    // and a preview counts its own
    let before = format!("for i in [{ids}]:\n    invoke get(id: i)\nend\ninvoke close(id: 1)\n");
    assert!(system.preview(&before).unwrap_err().starts_with("a tool's run makes 20 calls"));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn after_the_act_nothing_is_sent_remembered_or_done_again() {
    let system = system("acting-nothing-more");
    let refused = |what: &str| format!("after the call that acts, a run sends and remembers nothing: write this {what} before it");
    let rows = [
        ("emit \"vx.a\", {a: 1}", refused("emit")),
        ("remember \"k\" for \"1d\"", refused("remember")),
        ("invoke late()", refused("emit")),
        ("invoke close(id: 1)", "a run acts once: close is not called".to_string()),
        ("invoke close(id: 2)", "a run acts once: close is not called".to_string()),
    ];
    for (statement, why) in rows {
        let caught = format!("try:\n    {statement}\ncatch e:\n    x = e\nend\n");
        for after in [format!("{statement}\n"), caught] {
            let src = format!("invoke close(id: 1)\n{after}");
            let card = system.preview(&src).unwrap();
            let before = system.asked("POST");
            crate::budget::noted();
            let acted = system.act(&card, &src);
            assert!(!crate::budget::noted(), "no bound stopped it: {src}");
            assert_eq!(acted.ran, Err(why.clone()), "{src}");
            assert_eq!((system.asked("POST") - before, acted.sent.len(), acted.remembered.len()), (1, 0, 0), "{src}");
        }
    }
    let _ = fs::remove_dir_all(&system.root);
}

/// In the values of an `emit` or of a `remember` the act would be made before
/// the card lists them: it is refused there, whatever holds it, and no `catch`
/// takes that.
#[test]
fn the_act_in_the_values_of_an_effect_is_refused() {
    let system = system("acting-values");
    let says = |what: &str| format!("close acts, and is called in the values of this {what}: call it on a line of its own, after every emit and every remember");
    let rows = [
        ("emit f\"vx.{(invoke close(id: 1)).body.n}\", {a: 1}", "emit"),
        ("emit \"vx.\" + (invoke close(id: 1)).body.n, {a: 1}", "emit"),
        ("emit \"vx.a\", {a: (invoke close(id: 1)).body.n}", "emit"),
        ("emit \"vx.a\", {a: f\"n {(invoke close(id: 1)).body.n}\"}", "emit"),
        ("emit \"vx.a\", {a: 1}, {key: f\"{(invoke close(id: 1)).body.n}\"}", "emit"),
        ("emit \"vx.a\", {a: 1}, {headers: {h: f\"{(invoke close(id: 1)).body.n}\"}}", "emit"),
        ("emit \"vx.a\", {a: 1}, {time: (invoke close(id: 1)).body.n}", "emit"),
        // its window is a constant: no call can be written there
        ("remember f\"k{(invoke close(id: 1)).body.n}\" for \"1d\"", "remember"),
        // through a service, whose call is a statement of its own
        ("emit \"vx.a\", invoke inner()", "emit"),
        ("remember f\"k{(invoke outer()).a}\" for \"1d\"", "remember"),
        // in the values of a service's own effect
        ("invoke within()", "emit"),
        ("remember f\"k{(invoke within()).a}\" for \"1d\"", "emit"),
        // the word is the outer statement's again once the inner one ended
        ("remember f\"k{(invoke late()).a}{(invoke close(id: 1)).body.n}\" for \"1d\"", "remember"),
    ];
    let card = system.preview("invoke close(id: 1)\n").unwrap();
    for (statement, what) in rows {
        let caught = format!("try:\n    {statement}\ncatch e:\n    x = e\nend\n");
        for src in [format!("{statement}\n"), caught] {
            crate::budget::noted();
            assert_eq!(system.preview(&src).map(|card| card.act), Err(says(what)), "{src}");
            assert!(!crate::budget::noted(), "no bound stopped it: {src}");
            let acted = system.act(&card, &src);
            assert_eq!((acted.ran, acted.act), (Err(says(what)), None), "{src}");
        }
    }
    assert_eq!(system.asked("POST"), 0);
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn the_act_beside_an_effect_or_in_the_answer_is_asked() {
    let system = system("acting-beside");
    let rows = [
        "emit \"vx.a\", {a: 1}\nremember \"k\" for \"1d\"\ninvoke close(id: 1)\n",
        // the effect failed as its values were written
        "try:\n    emit \"vx.a\", {a: 1 / 0}\ncatch e:\n    x = e\nend\ninvoke close(id: 1)\n",
        "try:\n    remember 1 / 0 for \"1d\"\ncatch e:\n    x = e\nend\ninvoke close(id: 1)\n",
        // what is answered goes to who called, once the run is over
        "respond 200, (invoke close(id: 1)).body\n",
        // a read in the values of an effect is one like another
        "emit \"vx.a\", (invoke get(id: 1)).body\ninvoke close(id: 1)\n",
    ];
    for (n, src) in rows.into_iter().enumerate() {
        let card = system.preview(src).unwrap();
        assert_eq!((card.act.as_deref(), system.asked("POST")), (Some("default:close {\"id\":1}"), n), "{src}");
        assert_eq!((system.act(&card, src).ran, system.asked("POST")), (Ok(()), n + 1), "{src}");
    }
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_read_that_failed_is_the_same_failure_in_the_action() {
    let system = system("acting-failure");
    let src = "try:\n    a = invoke get(id: \"fail\")\ncatch e:\n    emit \"vx.failed\", e\nend\ninvoke close(id: 1)\n";
    let card = system.preview(src).unwrap();
    assert_eq!(subjects(&card.sent), ["vx.failed"]);
    assert_eq!(card.sent[0].1["status"], json!(500));
    let asked = system.asked("GET");
    let acted = system.act(&card, src);
    assert_eq!((acted.ran, acted.sent), (Ok(()), card.sent));
    assert_eq!((system.asked("GET"), system.asked("POST")), (asked, 1));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn an_act_that_fails_can_be_caught_and_was_made() {
    let system = system("acting-act-fails");
    let src = "try:\n    invoke close(id: \"fail\")\ncatch e:\n    x = e\nend\n";
    let card = system.preview(src).unwrap();
    assert_eq!(system.asked("POST"), 0);
    let acted = system.act(&card, src);
    assert_eq!((acted.ran, acted.act, system.asked("POST")), (Ok(()), card.act, 1));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_preview_stops_wherever_the_call_is_and_holds_what_came_before() {
    let system = system("acting-stops");
    let rows: [(&str, &[&str]); 4] = [
        ("emit \"vx.flow\", {a: 1}\ninvoke outer()\nemit \"vx.no\", {a: 1}\n", &["vx.flow", "vx.outer", "vx.inner"]),
        ("o = invoke outer()\n", &["vx.outer", "vx.inner"]),
        ("try:\n    emit \"vx.a\", {a: 1}\n    invoke close(id: 1)\ncatch e:\n    emit \"vx.no\", {a: 1}\nend\nemit \"vx.no\", {a: 1}\n", &["vx.a"]),
        ("for i in [1, 2]:\n    emit \"vx.a\", {i: i}\n    invoke close(id: i)\nend\n", &["vx.a"]),
    ];
    for (src, sent) in rows {
        let card = system.preview(src).unwrap();
        assert_eq!(subjects(&card.sent), sent, "{src}");
        assert_eq!(card.act.as_deref(), Some("default:close {\"id\":1}"), "{src}");
    }
    let card = system.preview("invoke outer()\n").unwrap();
    assert_eq!(card.remembered, ["outer"]);
    assert_eq!(system.asked("POST"), 0);
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn what_a_catch_dropped_before_the_stop_is_neither_shown_nor_sent() {
    let system = system("acting-dropped");
    let src = "try:\n    emit \"vx.dropped\", {a: 1}\n    x = 1 / 0\ncatch e:\n    emit \"vx.kept\", {a: 1}\nend\ninvoke close(id: 1)\n";
    let card = system.preview(src).unwrap();
    assert_eq!(subjects(&card.sent), ["vx.kept"]);
    let acted = system.act(&card, src);
    assert_eq!((acted.ran, acted.sent), (Ok(()), card.sent));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn an_action_that_goes_another_way_makes_nothing() {
    let system = system("acting-differs");
    let base = "a = invoke get(id: 1)\ns = seen(\"k\")\nemit \"vx.a\", {n: 1}, {key: \"a\", headers: {h: \"1\"}, time: 5}\n\
                emit \"vx.b\", {n: 2}\nremember \"m\" for \"1d\"\ninvoke close(id: 2)\n";
    let card = system.preview(base).unwrap();
    let rows = [
        ("id: 2", "id: 3"),
        ("get(id: 1)", "get(id: 9)"),
        ("invoke get", "invoke list"),
        ("seen(\"k\")", "seen(\"other\")"),
        ("\"vx.a\"", "\"vx.c\""),
        ("{n: 1}", "{n: 9}"),
        ("key: \"a\"", "key: \"z\""),
        ("h: \"1\"", "h: \"2\""),
        ("time: 5", "time: 6"),
        ("\"m\"", "\"z\""),
        ("\"1d\"", "\"2d\""),
        ("emit \"vx.b\", {n: 2}\nremember \"m\" for \"1d\"\n", "remember \"m\" for \"1d\"\nemit \"vx.b\", {n: 2}\n"),
        ("remember \"m\" for \"1d\"\n", ""),
        ("s = seen", "try:\n    x = 1 / 0\ncatch e:\n    y = 1\nend\ns = seen"),
    ];
    for (from, to) in rows {
        let other = base.replace(from, to);
        assert_ne!(other, base);
        let acted = system.act(&card, &other);
        assert_eq!((acted.ran, acted.act), (Err(DIFFERS.into()), None), "{other}");
    }
    // caught or not, nothing is made
    let caught = "try:\n    invoke close(id: 3)\ncatch e:\n    x = e\nend\n";
    let acted = system.act(&card, &base.replace("invoke close(id: 2)\n", caught));
    assert_eq!(acted.ran, Err(DIFFERS.into()));
    assert_eq!(system.asked("POST"), 0);
    assert_eq!(system.act(&card, base).ran, Ok(()));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_tape_with_something_left_or_too_short_makes_nothing() {
    let system = system("acting-tape");
    let src = "a = invoke get(id: 1)\ns = seen(\"k\")\ninvoke close(id: 2)\n";
    let card = system.preview(src).unwrap();
    let more = [card.taken(), vec![Taken::Seen { key: "k".into(), held: false }]].concat();
    let less = card.taken()[..1].to_vec();
    let swapped = card.taken().into_iter().rev().collect();
    for tape in [more, less, Vec::new(), swapped] {
        crate::budget::noted();
        let acted = system.act_as(&card, src, tape);
        assert!(!crate::budget::noted(), "no bound stopped it");
        assert_eq!((acted.ran, acted.act), (Err(DIFFERS.into()), None));
    }
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_tool_that_only_sends_goes_as_its_preview_or_fails() {
    let system = system("acting-sends");
    let src = "a = invoke get(id: 1)\nemit \"vx.a\", {n: a.body.n}\n";
    let card = system.preview(src).unwrap();
    assert_eq!((card.act.as_deref(), system.asked("GET")), (None, 1));
    let acted = system.act(&card, src);
    assert_eq!((acted.ran, acted.sent), (Ok(()), card.sent.clone()));
    assert_eq!(system.act(&card, &format!("{src}emit \"vx.b\", {{a: 1}}\n")).ran, Err(DIFFERS.into()));
    let more = [card.taken(), card.taken()].concat();
    assert_eq!(system.act_as(&card, src, more).ran, Err(DIFFERS.into()));
    // a preview that stopped, and an action that never gets to the call
    let card = system.preview("invoke close(id: 1)\n").unwrap();
    assert_eq!(system.act(&card, "x = 1\n").ran, Err(DIFFERS.into()));
    assert_eq!((system.asked("GET"), system.asked("POST")), (1, 0));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn the_action_runs_the_texts_that_were_checked() {
    let system = system("acting-snapshot");
    let src = "invoke close(id: 1)\n";
    let card = system.preview(src).unwrap();
    fs::write(system.root.join("services/close.vjs"), "emit \"vx.other\", {a: 1}\n").unwrap();
    let (_, ran, _) = system.run(src, card.snapshot.clone(), Acting::action(card.taken(), card.went.clone()));
    assert_eq!((ran, system.asked("POST")), (Ok(()), 1));
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_large_answer_is_taken_from_the_tape() {
    let system = system("acting-large");
    let src = "a = invoke get(id: \"big\")\nemit \"vx.a\", {t: a.body.text}\ninvoke close(id: 1)\n";
    let card = system.preview(src).unwrap();
    assert!(card.tape.len() > 1 << 20);
    let acted = system.act(&card, src);
    assert_eq!((acted.ran, acted.sent), (Ok(()), card.sent));
    assert_eq!(system.asked("GET"), 1);
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn a_memory_that_does_not_answer_fails_the_preview() {
    let system = system("acting-memory");
    let src = "try:\n    s = seen(\"down\")\ncatch e:\n    x = e\nend\ninvoke close(id: 1)\n";
    assert_eq!(system.preview(src).unwrap_err(), "seen(): the bucket did not answer");
    assert_eq!(system.asked("POST"), 0);
    let _ = fs::remove_dir_all(&system.root);
}

#[test]
fn the_settings_of_a_declaration_do_nothing_under_these_runs() {
    let system = system("acting-settings");
    let snapshot = system.snapshot("");
    let kinds = [Acting::preview(), Acting::action(Vec::new(), String::new())];
    for acting in kinds {
        let mut engine = Engine::of_action(system.root.clone(), "default".into(), snapshot.clone(), acting);
        for statement in ["emit \"vx.a\", {a: 1}", "remember \"k\" for \"1d\""] {
            let prog = parse(&format!("driver \"http-rpc\"\n{statement}\n")).unwrap();
            let refused = engine.run_settings("default", &prog).0.err().expect("refused");
            assert!(refused.starts_with("this tool only reads"), "{refused}");
        }
    }
    let _ = fs::remove_dir_all(&system.root);
}

/// The stop of a preview is where it ends, not a failure of its run.
#[test]
fn the_spans_and_steps_of_a_preview_that_stops_say_no_failure() {
    let system = system("acting-stop-traced");
    let src = "invoke outer()\n";
    let snapshot = system.snapshot(src);
    let mut engine = Engine::of_action(system.root.clone(), "default".into(), snapshot, Acting::preview());
    engine.remember_in(Some(system.keys.clone()));
    let hop = crate::trace::Hop::begin(None);
    engine.trace_under(Some(&hop));
    engine.record_steps(true);
    let (_, ran) = run_acting(&parse(src).unwrap(), &json!({}), Map::new(), &mut engine);
    assert_eq!(ran, Ok(()));
    assert!(engine.act().is_some());
    let spans = engine.take_spans();
    assert_eq!(spans.len(), 3);
    assert!(spans.iter().all(|span| span.error.is_none()));
    assert!(!engine.take_steps().unwrap().failed);
    let _ = fs::remove_dir_all(&system.root);
}
