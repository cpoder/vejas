//! `received()`: when the message, the request or the call arrived (ADR-0053,
//! point 4), as the language has it, and what every run of a flow is given.

use serde_json::json;

use super::*;

/// 2027-01-01T00:39:12.123Z.
const CAME: i64 = 1_798_763_952_123;

fn ran(src: &str, came: Option<i64>) -> (Result<Ctx, String>, Engine) {
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    engine.arrived(came);
    let prog = parse(src).unwrap();
    (run(&prog, &json!({"received": "a field"}), &mut engine), engine)
}

#[test]
fn it_is_the_instant_that_was_given_and_the_same_at_each_run() {
    let src = "emit \"vx.o\", {at: received(), due: later(received(), \"15 minutes\"), field: received}\n";
    let (first, engine) = ran(src, Some(CAME));
    let first = first.unwrap();
    assert_eq!(
        first.emits[0].1,
        json!({"at": "2027-01-01T00:39:12.123Z", "due": "2027-01-01T00:54:12.123Z", "field": "a field"})
    );
    assert_eq!(engine.received_read(), Some(CAME));
    assert_eq!(ran(src, Some(CAME)).0.unwrap().emits[0].1, first.emits[0].1);
}

#[test]
fn a_run_says_whether_it_asked() {
    let (_, quiet) = ran("x = received\n", Some(CAME));
    assert!(!quiet.asked_received() && quiet.received_read().is_none());
    // a run after one that asked says its own
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    engine.arrived(Some(CAME));
    let asks = parse("if event.ask:\n  x = received()\nend\n").unwrap();
    run(&asks, &json!({"ask": true}), &mut engine).unwrap();
    assert!(engine.asked_received());
    run(&asks, &json!({"ask": false}), &mut engine).unwrap();
    assert!(!engine.asked_received());
}

#[test]
fn where_nothing_arrived_it_fails_and_still_says_that_it_was_asked() {
    let (failed, engine) = ran("\nx = received()\n", None);
    assert_eq!(failed.err().unwrap(), "line 2: there is no message here, so `received()` has nothing to give");
    assert!(engine.asked_received() && engine.received_read().is_none());
}

#[test]
fn a_service_has_its_callers() {
    let root = std::env::temp_dir().join(format!("vejas-received-svc-{}", std::process::id()));
    std::fs::create_dir_all(root.join("services")).unwrap();
    std::fs::write(root.join("services/stamp.vjs"), "at = received()\n").unwrap();
    let mut engine = Engine::live(root.clone(), "default".into());
    engine.arrived(Some(CAME));
    let ctx = run(&parse("o = invoke stamp()\nemit \"vx.o\", {at: o.at}\n").unwrap(), &json!({}), &mut engine);
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(ctx.unwrap().emits[0].1["at"], "2027-01-01T00:39:12.123Z");
    assert_eq!(engine.received_read(), Some(CAME));
}

#[test]
fn it_takes_no_argument_and_the_clocks_of_others_are_named() {
    let refused = |src: &str| parse(src).err().unwrap();
    assert_eq!(refused("x = received(1)\n"), "line 1: `received` takes no argument, and has 1");
    for name in ["now", "today"] {
        assert_eq!(
            refused(&format!("x = {name}()\n")),
            format!("line 1: there is no function `{name}`: a flow has no clock: `received()` is when its message arrived")
        );
    }
}

#[test]
fn settings_and_constants_are_read_with_no_message() {
    for src in [
        "driver \"http-poll\"\nURL = \"http://a\"\nSUBJECT = received()\n",
        "driver \"http-rpc\"\nURL = \"http://a\"\nx = f\"{received()}\"\n",
    ] {
        let why = parse(src).err().expect(src);
        assert!(why.ends_with("there is no message when a connector's settings are read"), "{why}");
    }
    let why = parse("source \"vx.in\"\nAT = later(received(), \"1h\")\n").err().unwrap();
    assert!(why.starts_with("line 2: `AT` is a setting, read before there is a message"), "{why}");
    assert!(parse("source \"vx.in\"\nat = received()\n").is_ok());
}

/// Every place that makes an engine, outside the tests, and whether the runs
/// it makes are given when something arrived. One that runs a flow and gives
/// nothing would fail `received()` there and nowhere else, so a new one has to
/// be written here.
#[test]
fn every_place_that_runs_a_flow_says_when_what_it_runs_arrived() {
    // (file, function, whether it gives the time)
    const PLACES: [(&str, &str, bool); 20] = [
        ("action.rs", "perform_in", true),
        ("action.rs", "preview_in", true),
        ("api.rs", "run_api_flow", true),
        ("api.rs", "shown_emits", true),
        ("canary.rs", "shadow_emits", true),
        ("command_line.rs", "run_case", true),
        ("command_line.rs", "vjs_run", true),
        ("topology.rs", "preview_json", true),
        ("tool_run.rs", "run", true),
        ("flows.rs", "supervise_vjs", true),
        // no run of a flow: settings of a connector or a service, and what is
        // read of a file without running it, or with the model made of it
        ("files.rs", "checked_script", false),
        ("flows.rs", "refuse_what_no_sink_carries", false),
        ("mcp.rs", "warned", false),
        ("provision.rs", "probe_connector", false),
        ("tool_reach.rs", "reach", false),
        ("topology.rs", "shape_json", false),
        ("units.rs", "supervise_connector", false),
        ("workspace.rs", "read_under", false),
        ("vjs.rs", "run_settings", false),
        ("vjs/sample.rs", "read_with", false),
    ];
    let mut found = Vec::new();
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut folders = vec![src.clone()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(&src).unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if !name.ends_with("tests") {
                    folders.push(path);
                }
            } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
                found.extend(engines_of(&name, &std::fs::read_to_string(&path).unwrap()));
            }
        }
    }
    found.sort();
    let mut listed: Vec<_> = PLACES.iter().map(|(file, function, gives)| (file.to_string(), function.to_string(), *gives)).collect();
    listed.sort();
    assert_eq!(found, listed);
}

/// The functions of `text`, before its tests, that make an engine, and whether
/// each calls `arrived`.
fn engines_of(file: &str, text: &str) -> Vec<(String, String, bool)> {
    let made = ["Engine::live(", "Engine::shadow(", "Engine::of_tool(", "Engine::of_action(", "Engine::with_secrets("];
    let code = text.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
    // each function and what follows it up to the next one
    let mut functions: Vec<(String, String)> = Vec::new();
    for line in code.lines() {
        let words = line.trim_start();
        let words = words.strip_prefix("pub(crate) ").or_else(|| words.strip_prefix("pub(super) ")).unwrap_or(words);
        let words = words.strip_prefix("pub ").unwrap_or(words);
        if let Some(rest) = words.strip_prefix("fn ") {
            let name: String = rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
            functions.push((name, String::new()));
        }
        if let Some((_, body)) = functions.last_mut().filter(|_| !words.starts_with("//")) {
            body.push_str(line);
            body.push('\n');
        }
    }
    // the constructors themselves are no run
    let constructors = ["live", "shadow", "of_tool", "of_action", "checked", "with_secrets"];
    functions
        .into_iter()
        .filter(|(name, body)| !constructors.contains(&name.as_str()) && made.iter().any(|m| body.contains(m)))
        .map(|(name, body)| (file.to_string(), name, body.contains(".arrived(")))
        .collect()
}
