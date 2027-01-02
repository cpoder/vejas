//! Which runs of the engine take what a declaration keeps (`CACHE_SECS`).

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::json;

use super::tape::{from_json, run_acting, to_json, Acting};
use super::tool_tests::{workspace, Stand};
use super::*;

const ASK: &str = "a = invoke get(id: 1)\nn = a.body.n\n";

/// A system whose answer says which call it was; a path with `fail` is refused.
fn stand() -> Stand {
    let asked = AtomicUsize::new(0);
    Stand::new(move |head| {
        let n = asked.fetch_add(1, Ordering::SeqCst) + 1;
        match head.contains("fail") {
            true => Some((503, "{}".into())),
            false => Some((200, json!({ "n": n }).to_string())),
        }
    })
}

fn project(name: &str, stand: &Stand) -> PathBuf {
    let kept = stand.service("READS = true\nCACHE_SECS = 600\n");
    let post = stand.service("READS = true\nCACHE_SECS = 600\n").replace("\"GET\"", "\"POST\"");
    let acts = stand.service("").replace("\"GET\"", "\"POST\"");
    workspace(
        name,
        &[
            ("services/get.vjs", &kept),
            ("services/twin.vjs", &kept),
            ("services/each.vjs", &stand.service("READS = true\n")),
            ("services/posts.vjs", &post),
            ("services/close.vjs", &acts),
        ],
    )
}

fn run_on_engine(engine: &mut Engine, src: &str) -> Result<Ctx, String> {
    run_with(&parse(src).unwrap(), &json!({}), Map::new(), engine)
}

/// The `n` of one run, made as a flow's.
fn made(root: &std::path::Path, src: &str) -> Value {
    let mut engine = Engine::live(root.to_path_buf(), "default".into());
    run_on_engine(&mut engine, src).unwrap().vars["n"].clone()
}

#[test]
fn a_run_that_is_made_takes_what_is_kept_and_says_so() {
    let stand = stand();
    let root = project("kept-made", &stand);
    let mut engine = Engine::live(root.clone(), "default".into());
    engine.trace_under(Some(&crate::trace::Hop::begin(None)));
    assert_eq!(run_on_engine(&mut engine, ASK).unwrap().vars["n"], json!(1));
    assert!(engine.made_a_call());
    assert_eq!(engine.take_spans()[0].kept_ms, None);
    let mut engine = Engine::live(root.clone(), "default".into());
    engine.trace_under(Some(&crate::trace::Hop::begin(None)));
    // what the flow passed comes back with a kept answer too
    let ctx = run_on_engine(&mut engine, "invoke get(id: 1)\nn = body.n\n").unwrap();
    assert_eq!((ctx.vars["n"].clone(), ctx.vars["id"].clone()), (json!(1), json!(1)));
    assert!(!engine.made_a_call());
    assert!(engine.take_spans()[0].kept_ms.is_some());
    // the steps of a run say which service answered from what it keeps
    let mut engine = Engine::live(root.clone(), "default".into());
    engine.record_steps(true);
    run_on_engine(&mut engine, ASK).unwrap();
    let steps = engine.take_steps().unwrap();
    assert!(steps.head().iter().any(|step| matches!(step.what, What::Kept(..))));
    assert!(!steps.head().iter().any(|step| matches!(step.what, What::Enter(_))));
    // a service that keeps nothing is called each time, and so is one whose
    // READS = true does not hold
    for name in ["each", "posts"] {
        let src = format!("a = invoke {name}(id: 1)\nn = a.body.n\n");
        assert_ne!(made(&root, &src), made(&root, &src), "{name}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_failure_is_named_as_each_flow_names_the_service_and_is_asked_again() {
    let stand = stand();
    let root = project("kept-failure", &stand);
    for calls in 1..3 {
        let mut engine = Engine::live(root.clone(), "default".into());
        let why = run_on_engine(&mut engine, "a = invoke default:get(id: \"fail\")\n").err().expect("refused");
        assert!(why.starts_with("default:get: HTTP 503"), "{why}");
        assert!(engine.made_a_call());
        assert_eq!(stand.calls(), calls);
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_tool_that_reads_takes_what_is_kept() {
    let stand = stand();
    let root = project("kept-tool", &stand);
    assert_eq!(made(&root, ASK), json!(1));
    let (snapshot, _) = crate::tool_reach::reach(&root, &root.join("flows/t.vjs"), ASK);
    let mut engine = Engine::of_tool(root.clone(), "default".into(), Arc::new(snapshot));
    assert_eq!(run_on_engine(&mut engine, ASK).unwrap().vars["n"], json!(1));
    assert_eq!(stand.calls(), 1);
    let _ = fs::remove_dir_all(&root);
}

#[derive(Default)]
struct Nothing(HashSet<String>);

impl Memory for Nothing {
    fn seen(&self, key: &str) -> Result<bool, String> {
        Ok(self.0.contains(key))
    }
}

/// The preview of a tool and the action a person approved ask the system:
/// what is approved rests on what the system says then.
#[test]
fn a_preview_and_an_approved_action_neither_read_nor_keep() {
    let stand = stand();
    let root = project("kept-acts", &stand);
    assert_eq!(made(&root, ASK), json!(1));
    // it reads before the act and after it
    let src = "a = invoke get(id: 1)\ninvoke close(id: a.body.n)\nb = invoke get(id: 1)\nm = b.body.n\n";
    let snapshot = Arc::new(crate::tool_reach::reach(&root, &root.join("flows/t.vjs"), src).0);
    let run = |acting: Acting| {
        let mut engine = Engine::of_action(root.clone(), "default".into(), snapshot.clone(), acting);
        engine.remember_in(Some(Arc::new(Nothing::default())));
        let (ctx, ran) = run_acting(&parse(src).unwrap(), &json!({}), Map::new(), &mut engine);
        ran.unwrap();
        (ctx, engine)
    };
    let (_, mut preview) = run(Acting::preview());
    assert_eq!(stand.calls(), 2);
    let act = preview.act().expect("it stops at the call that acts").args.clone();
    assert_eq!(act["id"], json!(2), "the preview read what was kept");
    assert_eq!(made(&root, ASK), json!(1), "the preview kept its answer");
    let tape = from_json(&to_json(&preview.take_tape())).unwrap();
    let (ctx, _) = run(Acting::action(tape, preview.went().unwrap()));
    // the act, then the read that follows it
    assert_eq!(stand.calls(), 4);
    assert_eq!(ctx.vars["m"], json!(4), "the action read what was kept");
    assert_eq!(made(&root, ASK), json!(1), "the action kept its answer");
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn the_topology_says_how_long_a_service_keeps_and_where_its_answers_came_from() {
    let stand = stand();
    // a name of its own: the counts are the process's, by the service's name
    let root = workspace(
        "kept-topology",
        &[
            ("services/topology_rate.vjs", &stand.service("READS = true\nCACHE_SECS = 600\n")),
            ("services/topology_plain.vjs", &stand.service("READS = true\n")),
        ],
    );
    let said = |file: &str| {
        let topology = crate::topology::topology_json(&Default::default(), &root);
        let services = topology["services"].as_array().unwrap();
        let file = root.join(file).display().to_string();
        let entry = services.iter().find(|entry| entry["file"] == *file).unwrap();
        ["keeps_secs", "from_system", "from_kept"].map(|key| entry.get(key).cloned())
    };
    let rate = "services/topology_rate.vjs";
    assert_eq!(said(rate), [Some(json!(600)), Some(json!(0)), Some(json!(0))]);
    for _ in 0..3 {
        made(&root, "a = invoke topology_rate(id: 1)\nn = a.body.n\n");
    }
    assert_eq!(said(rate), [Some(json!(600)), Some(json!(1)), Some(json!(2))]);
    assert_eq!(said("services/topology_plain.vjs"), [None, None, None]);
    let _ = fs::remove_dir_all(&root);
}
