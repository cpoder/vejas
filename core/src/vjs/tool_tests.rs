//! The engine of a tool that only reads (`Engine::of_tool`), run directly, so
//! that it holds its promise whatever `tool_reach` says.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use serde_json::json;

use super::*;

/// A system on a port of its own: it keeps the head of each request, and
/// answers what `answer` gives for it; None never answers.
pub(crate) struct Stand {
    pub(crate) url: String,
    heads: Arc<Mutex<Vec<String>>>,
}

impl Stand {
    pub(crate) fn new(mut answer: impl FnMut(&str) -> Option<(u16, String)> + Send + 'static) -> Stand {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let heads = Arc::new(Mutex::new(Vec::new()));
        let kept = heads.clone();
        std::thread::spawn(move || {
            let mut unanswered = Vec::new();
            for mut stream in listener.incoming().flatten() {
                let mut head = Vec::new();
                let mut byte = [0];
                while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).is_ok_and(|n| n == 1) {
                    head.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                // a body left unread would reset the connection
                let length = head.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:")?.trim().parse().ok());
                let _ = std::io::copy(&mut (&mut stream).take(length.unwrap_or(0)), &mut std::io::sink());
                kept.lock().unwrap_or_else(PoisonError::into_inner).push(head.clone());
                match answer(&head) {
                    Some((status, body)) => {
                        let _ = write!(
                            stream,
                            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                    }
                    None => unanswered.push(stream),
                }
            }
        });
        Stand { url, heads }
    }

    pub(crate) fn ok(body: &str) -> Stand {
        let body = body.to_string();
        Stand::new(move |_| Some((200, body.clone())))
    }

    pub(crate) fn heads(&self) -> Vec<String> {
        self.heads.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn calls(&self) -> usize {
        self.heads().len()
    }

    /// A declaration of a service on this system, with `lines` added.
    pub(crate) fn service(&self, lines: &str) -> String {
        format!("driver \"http-rpc\"\nMETHOD = \"GET\"\nURL = \"{}/x/{{id}}\"\n{lines}", self.url)
    }
}

pub(crate) fn workspace(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-tool-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    for (file, src) in files {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, src).unwrap();
    }
    root
}

/// One run of `src` on an engine of a tool, over the files of `root`: what
/// `reach` gathered of them, whatever its verdict.
fn direct(root: &Path, src: &str) -> Result<Ctx, String> {
    let (snapshot, _) = crate::tool_reach::reach(root, &root.join("flows/t.vjs"), src);
    let mut engine = Engine::of_tool(root.to_path_buf(), "default".into(), Arc::new(snapshot));
    run_with(&parse(src).unwrap(), &json!({}), Map::new(), &mut engine)
}

#[test]
fn what_acts_is_refused_by_the_engine_and_nothing_leaves() {
    let stand = Stand::ok("{}");
    let root = workspace(
        "acts",
        &[
            ("services/writes.vjs", &stand.service("")),
            ("services/claims.vjs", &stand.service("READS = true\n").replace("\"GET\"", "\"POST\"")),
            ("services/sends.vjs", "emit \"vx.a\", {a: 1}\n"),
        ],
    );
    let not_reading = |name: &str| format!("the call of {name}, which does not hold READS = true,");
    let rows = [
        ("emit \"vx.a\", {a: 1}", "emit".to_string()),
        ("invoke sends()", "emit".to_string()),
        ("remember \"k\" for \"1d\"", "remember".to_string()),
        ("invoke writes(id: 1)", not_reading("writes")),
        ("o = invoke writes(id: 1)", not_reading("writes")),
        ("invoke claims(id: 1)", not_reading("claims")),
    ];
    for (statement, what) in rows {
        // as written, and in a `try`, whose `catch` takes no refusal
        let caught = format!("try:\n    {statement}\ncatch e:\n    x = e\nend\nrespond 200, {{}}\n");
        for src in [format!("{statement}\n"), caught] {
            let why = direct(&root, &src).err().unwrap_or_else(|| panic!("{src} ran"));
            assert_eq!(why, format!("this tool only reads: {what} is refused"), "{src}");
        }
    }
    assert_eq!(stand.calls(), 0);
    let _ = fs::remove_dir_all(&root);
}

/// A load refuses such a file before it reads its settings (`answers_calls`);
/// the run of its settings holds by itself.
#[test]
fn the_settings_of_a_declaration_do_nothing_either() {
    let stand = Stand::ok("{}");
    let root = workspace("settings", &[("services/asks.vjs", &stand.service("READS = true\n"))]);
    let (snapshot, _) = crate::tool_reach::reach(&root, &root.join("flows/t.vjs"), "");
    let snapshot = Arc::new(snapshot);
    let rows = [
        ("emit \"vx.a\", {a: 1}", "this tool only reads: emit is refused"),
        ("remember \"k\" for \"1d\"", "this tool only reads: remember is refused"),
        ("invoke asks(id: 1)", "a tool's run makes"),
    ];
    for (statement, why) in rows {
        let prog = parse(&format!("driver \"http-rpc\"\n{statement}\n")).unwrap();
        let mut engine = Engine::of_tool(root.clone(), "default".into(), snapshot.clone());
        let refused = engine.run_settings("default", &prog).0.err().unwrap_or_else(|| panic!("{statement} ran"));
        assert!(refused.starts_with(why), "{statement}: {refused}");
    }
    assert_eq!(stand.calls(), 0);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_tool_reads_no_memory() {
    let root = workspace("seen", &[]);
    let ctx = direct(&root, "x = seen(\"k\")\n").unwrap();
    assert_eq!(ctx.vars.get("x"), Some(&Value::Bool(false)));
}

#[test]
fn the_code_reads_placeholders_and_the_system_gets_the_secret() {
    std::env::set_var("VEJAS_SECRET_TOOL_ENGINE_KEY", "engine-key-Zq7pLm2x");
    let stand = Stand::ok("{}");
    let declared = stand.service("READS = true\nHEADERS = {\"Authorization\": secret(\"tool/engine/key\")}\n");
    let root = workspace(
        "secrets",
        &[
            ("services/get.vjs", &declared),
            ("services/between.vjs", "y = secret(\"tool/engine/key\")\ninvoke get(id: 1)\n"),
        ],
    );
    let src = "x = secret(\"tool/engine/key\")\no = invoke between()\ny = o.y\n";
    let ctx = direct(&root, src).unwrap();
    let placeholder = json!("<secret:tool/engine/key>");
    assert_eq!((ctx.vars.get("x"), ctx.vars.get("y")), (Some(&placeholder), Some(&placeholder)));
    let heads = stand.heads();
    assert_eq!(heads.len(), 1);
    assert!(heads[0].contains("Authorization: engine-key-Zq7pLm2x\r\n"), "{}", heads[0]);
    let _ = fs::remove_dir_all(&root);
}

/// The count of the calls of one run, by default and as the deployment sets
/// it. The other tests of a tool make two calls a run at most.
#[test]
fn the_call_past_the_most_is_not_made() {
    let stand = Stand::ok("{}");
    let root = workspace("count", &[("services/get.vjs", &stand.service("READS = true\n"))]);
    let ids = (0..21).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let each = format!("for i in [{ids}]:\n    invoke get(id: i)\nend\n");
    let caught = format!("try:\n{}catch e:\n    x = e\nend\n", each.lines().map(|l| format!("    {l}\n")).collect::<String>());
    for (set, max, src) in [(None, 20, &each), (None, 20, &caught), (Some("3"), 3, &each)] {
        if let Some(set) = set {
            std::env::set_var("VEJAS_TOOL_CALLS_MAX", set);
        }
        let before = stand.calls();
        let why = direct(&root, src).err().expect("the run fails");
        assert_eq!(
            why,
            format!("a tool's run makes {max} calls of a system at most (VEJAS_TOOL_CALLS_MAX): get is not called")
        );
        assert_eq!(stand.calls() - before, max);
    }
    std::env::remove_var("VEJAS_TOOL_CALLS_MAX");
    let _ = fs::remove_dir_all(&root);
}
