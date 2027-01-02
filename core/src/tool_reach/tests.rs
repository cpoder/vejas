use std::collections::BTreeMap;
use std::fs;

use serde_json::json;

use super::*;
use crate::configured::{self, Table};

const READS: &str = "driver \"http-rpc\"\nMETHOD = \"GET\"\nREADS = true\nURL = \"http://h/{id}\"\n";

fn workspace(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-reach-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    for (file, src) in files {
        write(&root, file, src);
    }
    root
}

fn write(root: &Path, file: &str, src: &str) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, src).unwrap();
}

fn reached(root: &Path, src: &str) -> (Snapshot, Reach) {
    let tool = format!("tool \"t\"\n{src}\n");
    reach(root, &root.join("flows/t.vjs"), &tool)
}

fn acts(why: &str) -> Reach {
    Reach::Acts(why.into())
}

/// One row for each variant of `Stmt` and of `Expr`: what stands alone reads,
/// and what holds a call that acts, in each of its places, acts.
#[test]
fn each_statement_and_expression_is_judged() {
    let root = workspace(
        "variants",
        &[
            ("services/get.vjs", READS),
            ("services/w.vjs", "emit \"vx.w\", {a: 1}\n"),
        ],
    );
    let reads = [
        "x = 1",
        "if event.a:\n  x = 1\nelse:\n  x = 2\nend",
        "for i in event.items:\n  x = i\nend",
        "respond 200, {a: event.a}",
        "try:\n  invoke get(id: 1)\ncatch e:\n  x = e\nend",
        "invoke get(id: 1)",
        "o = invoke get(id: 1)",
        "x = [1, f\"a {event.a}\", {d: event.a?.b}, event.a[0], event.a[].id, event.a[id == 1]]",
        "x = len(event.a) + -1\ny = not (seen(\"k\") and secret(\"a/b\") == \"\")",
    ];
    for src in reads {
        assert_eq!(reached(&root, src).1, Reach::Reads, "{src}");
    }
    let call = "invoke w()";
    let found = acts("services/w.vjs:1: emits");
    let calls = [
        "x = CALL",
        "if CALL:\n  x = 1\nend",
        "if event.a:\n  x = 1\nelif CALL:\n  x = 2\nend",
        "if event.a:\n  x = CALL\nend",
        "if event.a:\n  x = 1\nelse:\n  x = CALL\nend",
        "for i in CALL:\n  x = 1\nend",
        "for i in event.a:\n  x = CALL\nend",
        "respond CALL, 1",
        "respond 200, CALL",
        "try:\n  x = CALL\ncatch e:\n  x = 1\nend",
        "try:\n  x = 1\ncatch e:\n  x = CALL\nend",
        "invoke get(id: CALL)",
        "o = invoke get(id: CALL)",
        "x = f\"a {CALL}\"",
        "x = {d: CALL}",
        "x = [CALL]",
        "x = (CALL).a",
        "x = event.a[CALL]",
        "x = (CALL)[0]",
        "x = (CALL)[].id",
        "x = (CALL)[id == 1]",
        "x = event.a[id == CALL]",
        "x = len(CALL)",
        "x = not CALL",
        "x = -CALL",
        "x = 1 + CALL",
        "x = (CALL) + 1",
    ];
    for src in calls {
        let src = src.replace("CALL", call);
        assert_eq!(reached(&root, &src).1, found, "{src}");
    }
    let own = [
        ("emit \"vx.a\", {a: 1}", "flows/t.vjs:2: emits"),
        ("remember event.id for \"1d\"", "flows/t.vjs:2: remembers"),
        ("if event.a:\n  x = 1\n  emit \"vx.a\", x\nend", "flows/t.vjs:4: emits"),
        ("invoke w()", "services/w.vjs:1: emits"),
    ];
    for (src, why) in own {
        assert_eq!(reached(&root, src).1, acts(why), "{src}");
    }
    let Reach::Acts(why) = reached(&root, "if event.a:\n  x = 1\nelif invoke none():\n  x = 2\nend").1 else {
        panic!("a service that is not there");
    };
    assert!(why.starts_with("flows/t.vjs:4: calls none, "), "at the line of the elif: {why}");
}

#[test]
fn a_service_is_followed_to_the_files_it_is_in() {
    let root = workspace(
        "services",
        &[
            ("services/get.vjs", READS),
            ("services/a.vjs", "invoke get(id: 1)\n"),
            ("services/b.vjs", "invoke a()\ninvoke get(id: 2)\n"),
            ("services/me.vjs", "x = 1\ninvoke me()\n"),
            ("services/broken.vjs", "x = (\n"),
            ("services/post.vjs", "driver \"http-rpc\"\nMETHOD = \"POST\"\nURL = \"http://h/\"\n"),
            ("services/lies.vjs", "driver \"http-rpc\"\nMETHOD = \"POST\"\nREADS = true\nURL = \"http://h/\"\n"),
            ("services/calls.vjs", "driver \"http-rpc\"\nMETHOD = \"GET\"\nREADS = true\nURL = invoke a()\n"),
            ("packages/open/package.vjs", "EXPORTS = [\"s\"]\n"),
            ("packages/open/services/s.vjs", "invoke t()\n"),
            ("packages/open/services/t.vjs", "remember \"k\" for \"1d\"\n"),
            ("packages/bare/services/s.vjs", "x = 1\n"),
        ],
    );
    let why = |src: &str| match reached(&root, src).1 {
        Reach::Reads => String::new(),
        Reach::Acts(why) => why,
    };
    assert_eq!(why("invoke b()\ninvoke b()"), "");
    assert_eq!(why("invoke me()"), "services/me.vjs:2: calls itself again");
    assert_eq!(why("invoke open:s()"), "packages/open/services/t.vjs:1: remembers");
    assert_eq!(why("invoke post()"), "flows/t.vjs:2: calls post, which does not declare READS = true");
    assert_eq!(why("invoke lies()"), "flows/t.vjs:2: calls lies, whose READS = true does not hold: METHOD is POST");
    for (src, begins) in [
        ("invoke bare:s()", "flows/t.vjs:2: calls bare:s, which cannot be read: package \"bare\" has no package.vjs"),
        ("invoke gone()", "flows/t.vjs:2: calls gone, which cannot be read: unknown service"),
        ("invoke broken()", "flows/t.vjs:2: calls broken, which cannot be read: service default:broken:"),
        ("invoke calls()", "flows/t.vjs:2: calls calls, which cannot be read: service default:calls declares driver"),
        ("invoke open:t()", "flows/t.vjs:2: calls open:t, which cannot be read: service open:t is not exported"),
    ] {
        assert!(why(src).starts_with(begins), "{src}: {}", why(src));
    }
    // the first thing found is the reason, and what follows is still taken
    let (snapshot, reach) = reached(&root, "emit \"vx.a\", 1\ninvoke b()");
    assert_eq!(reach, acts("flows/t.vjs:2: emits"));
    let files: Vec<String> = snapshot.files.keys().map(|p| p.display().to_string()).collect();
    assert_eq!(files, ["flows/t.vjs", "services/a.vjs", "services/b.vjs", "services/get.vjs"]);
}

#[test]
fn a_chain_is_followed_as_deep_as_a_run_goes() {
    let root = workspace("deep", &[]);
    let chain = |length: usize| {
        for n in 1..length {
            write(&root, &format!("services/s{n}.vjs"), &format!("invoke s{}()\n", n + 1));
        }
        write(&root, &format!("services/s{length}.vjs"), "x = 1\n");
        reached(&root, "invoke s1()").1
    };
    assert_eq!(chain(vjs::INVOKE_DEPTH), Reach::Reads);
    assert_eq!(chain(vjs::INVOKE_DEPTH + 1), acts("services/s32.vjs:1: calls too deep"));
    // the end of the chain was walked before, from nearer
    assert_eq!(reached(&root, "invoke s20()\ninvoke s1()").1, acts("services/s32.vjs:1: calls too deep"));
    assert_eq!(reached(&root, "invoke s20()\ninvoke s3()").1, Reach::Reads);
}

#[test]
fn a_claim_to_read_holds_only_as_written() {
    let claim = |lines: &str| reads_claim(&vjs::parse(&format!("driver \"http-rpc\"\nURL = \"http://h/\"\n{lines}\n")).unwrap());
    for held in [
        "METHOD = \"GET\"\nREADS = true",
        "METHOD = \"HEAD\"\nREADS = true\nHEADERS = {\"Accept\": \"a\"}",
        "METHOD = \"GET\"\nREADS = true\nHEADERS = {Authorization: f\"Bearer {secret(\"a/b\")}\"}",
    ] {
        assert_eq!(claim(held), Some(Ok(())), "{held}");
    }
    for unclaimed in ["METHOD = \"POST\"", "METHOD = \"POST\"\nREADS = false"] {
        assert_eq!(claim(unclaimed), None, "{unclaimed}");
    }
    let not_true = "READS is not written once, at the top of the file, as true";
    let not_get = r#"METHOD is not written once, at the top of the file, as "GET" or "HEAD""#;
    let not_table = "HEADERS is not one table written with literal names";
    for (lines, why) in [
        ("METHOD = \"GET\"\nREADS = \"true\"", not_true),
        ("METHOD = \"GET\"\nyes = true\nREADS = yes", not_true),
        ("METHOD = \"GET\"\nif event.a:\n  READS = true\nend", not_true),
        ("METHOD = \"GET\"\nREADS = true\nif event.a:\n  READS = false\nend", not_true),
        ("READS = true", not_get),
        ("METHOD = \"POST\"\nREADS = true", "METHOD is POST"),
        ("METHOD = \"get\"\nREADS = true", "METHOD is get"),
        ("METHOD = lower(\"GET\")\nREADS = true", not_get),
        ("METHOD = f\"GET\"\nREADS = true", not_get),
        ("METHOD = \"GET\"\nREADS = true\nif event.a:\n  METHOD = \"POST\"\nend", not_get),
        ("METHOD = \"GET\"\nREADS = true\nfor METHOD in [\"POST\"]:\n  x = 1\nend", not_get),
        ("METHOD = \"GET\"\nREADS = true\ntry:\n  x = 1\ncatch METHOD:\n  x = 2\nend", not_get),
        ("METHOD = \"GET\"\nREADS = true\nh = {a: \"b\"}\nHEADERS = h", not_table),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS = {a: \"b\"}\nHEADERS.c = \"d\"", not_table),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS.c = \"d\"", not_table),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS = {\"X-HTTP-Method-Override\": \"PUT\"}", "HEADERS has X-HTTP-Method-Override"),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS = {\"x-http-method\": secret(\"a/b\")}", "HEADERS has x-http-method"),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS = {\"X-METHOD-OVERRIDE\": \"PUT\"}", "HEADERS has X-METHOD-OVERRIDE"),
        ("METHOD = \"GET\"\nREADS = true\nHEADERS = {\"X_Method_Override\": \"PUT\"}", "HEADERS has X_Method_Override"),
    ] {
        assert_eq!(claim(lines), Some(Err(format!("READS = true does not hold: {why}"))), "{lines}");
    }
    let parsed = vjs::parse("driver \"http-rpc\"\nMETHOD = \"POST\"\nREADS = true\nURL = \"http://h/\"\n").unwrap();
    assert_eq!(parsed.warnings, ["READS = true does not hold: METHOD is POST"]);
}

#[test]
fn a_run_on_the_snapshot_reads_no_file_of_the_disk() {
    let root = workspace(
        "snapshot",
        &[
            ("packages/p/package.vjs", "EXPORTS = [\"s\"]\n"),
            ("packages/p/services/s.vjs", "v = \"checked\"\n"),
            ("services/other.vjs", "v = 1\n"),
        ],
    );
    let src = "o = invoke p:s()\nrespond 200, o";
    let (snapshot, reach) = reached(&root, src);
    assert_eq!(reach, Reach::Reads);
    write(&root, "packages/p/package.vjs", "EXPORTS = []\n");
    write(&root, "packages/p/services/s.vjs", "v = \"changed\"\n");
    let mut engine = vjs::Engine::shadow(root.clone(), "default".into());
    engine.files = Files::Checked(Arc::new(snapshot));
    let run = |engine: &mut vjs::Engine, src: &str| vjs::run(&vjs::parse(src).unwrap(), &json!({}), engine).map(|c| c.vars);
    assert_eq!(run(&mut engine, "o = invoke p:s()").unwrap()["o"], json!({"v": "checked"}));
    let why = run(&mut engine, "o = invoke other()").unwrap_err();
    assert!(why.contains("not among the files checked"), "{why}");

    // each file is read once while it is checked
    let mut files = Files::Gathering(Snapshot::default());
    let path = root.join("services/other.vjs");
    let gone = root.join("package.vjs");
    assert_eq!(&*files.read(&root, &path).unwrap(), "v = 1\n");
    assert_eq!(files.read(&root, &gone).unwrap_err().kind(), ErrorKind::NotFound);
    write(&root, "services/other.vjs", "v = 2\n");
    write(&root, "package.vjs", "EXPORTS = []\n");
    assert_eq!(&*files.read(&root, &path).unwrap(), "v = 1\n");
    assert_eq!(files.read(&root, &gone).unwrap_err().kind(), ErrorKind::NotFound);
}

#[test]
fn the_hash_moves_with_each_file_that_was_read() {
    let files = [
        ("packages/p/package.vjs", "EXPORTS = [\"s\"]\n"),
        ("packages/p/services/s.vjs", "v = 1\n"),
    ];
    let root = workspace("sha", &files);
    let sha = || reached(&root, "invoke p:s()").0.sha();
    let before = sha();
    assert_eq!((before.len(), sha()), (64, before.clone()));
    for (file, src) in files {
        write(&root, file, &format!("{src}\n"));
        assert_ne!(sha(), before, "{file}");
        write(&root, file, src);
    }
}

#[test]
fn a_verdict_shows_in_check_in_the_list_of_tools_and_in_the_topology() {
    let refused = |line: &str| READS.replace("URL = \"http://h/{id}\"", line);
    let root = workspace(
        "shown",
        &[
            ("services/get.vjs", READS),
            // what the runtime refuses answers no call
            ("services/no_url.vjs", &refused("")),
            ("services/another_setting.vjs", &refused("URL = \"http://h/\"\nBODY = \"b\"")),
            ("services/emits.vjs", &refused("URL = \"http://h/\"\nemit \"vx.a\", 1")),
            ("services/a_sink.vjs", &refused("URL = \"http://h/\"").replace("http-rpc", "http-out")),
            ("services/post.vjs", "driver \"http-rpc\"\nMETHOD = \"POST\"\nURL = \"http://h/\"\n"),
            ("flows/look.vjs", "tool \"looks\"\no = invoke get(id: 1)\n"),
            ("flows/send.vjs", "tool \"sends\"\no = invoke post()\n"),
        ],
    );
    let listed = crate::mcp::mcp_tools(&root, false).unwrap();
    let hint = |name: &str| {
        let tool = listed.as_array().unwrap().iter().find(|t| t["name"] == name).unwrap();
        tool["annotations"]["readOnlyHint"].clone()
    };
    assert_eq!((hint("flow_look"), hint("flow_send")), (json!(true), json!(false)));

    let topology = crate::topology::topology_json(&Default::default(), &root);
    let services = topology["services"].as_array().unwrap();
    let reads: Vec<&str> = services.iter().filter(|s| s["reads"] == true).map(|s| s["file"].as_str().unwrap()).collect();
    assert_eq!((services.len(), reads), (6, vec![root.join("services/get.vjs").to_str().unwrap()]));

    assert_eq!(
        crate::workspace::tool_lines(&root),
        [
            "tool flow_look: reads",
            "tool flow_send: acts: flows/send.vjs:2: calls post, which does not declare READS = true",
        ]
    );
}

#[test]
fn the_hash_moves_with_a_value_of_the_environment_that_a_file_reads() {
    let s = "driver \"http-rpc\"\nURL = config(\"erp/url\")\n";
    let root = workspace("env", &[("services/s.vjs", s)]);
    let sha = |values: &str| {
        write(&root, "environments/default.json", values);
        let table = Arc::new(Table::of(&root, None, BTreeMap::new()));
        configured::under(&table, || reached(&root, "invoke s()").0.sha())
    };
    let before = sha(r#"{"erp": {"url": "http://a", "other": 1}}"#);
    assert_ne!(sha(r#"{"erp": {"url": "http://b", "other": 1}}"#), before, "another value");
    assert_ne!(sha(r#"{"erp": {"other": 1}}"#), before, "no value");
    assert_eq!(sha(r#"{"erp": {"url": "http://a", "other": 2}}"#), before, "a value that no file reads");
    // the keys of a value count in their order, whatever order the file has
    let of_both = sha(r#"{"erp": {"url": {"a": 1, "b": 2}}}"#);
    assert_eq!(sha(r#"{"erp": {"url": {"b": 2, "a": 1}}}"#), of_both);
    let _ = fs::remove_dir_all(&root);
}
