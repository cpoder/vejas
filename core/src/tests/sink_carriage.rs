use super::{refuse_what_no_sink_carries, run_api_flow, vjs, ApiCall};
use serde_json::json;

fn project(connectors: &[(&str, &str)]) -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("vejas-carriage-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("connectors")).unwrap();
    for (name, manifest) in connectors {
        std::fs::write(root.join("connectors").join(format!("{name}.vjs")), manifest).unwrap();
    }
    root
}

/// A shadow run reads the envelope its message came with, masked as its
/// event is (ADR-0042, point 5).
#[test]
fn a_shadow_run_reads_the_envelope_masked() {
    let mut hidden = Vec::new();
    let envelope = serde_json::json!({
        "subject": "vx.a", "key": "k-1", "time": 5, "id": null,
        "headers": {"Authorization": "Bearer s3cr3t", "x-correlation-id": "c-1"},
    });
    let read = super::shadow_envelope(&envelope, &super::record::shown(), &mut hidden);
    assert_ne!(read["headers"]["Authorization"], "Bearer s3cr3t", "{read}");
    assert_eq!(read["headers"]["x-correlation-id"], "c-1");
    assert_eq!(read["key"], "k-1");
    assert_eq!(hidden, vec!["envelope.headers.Authorization".to_string()]);
    let prog = vjs::parse("source \"vx.a\"\nemit \"vx.o\", {c: envelope.headers[\"x-correlation-id\"]}, {key: envelope.key}\n").unwrap();
    let shown = super::shadow_emits(
        &prog,
        &serde_json::json!({}),
        &std::env::temp_dir(),
        "default",
        Some(&read),
        None,
        &mut crate::budget::Call::default(),
    );
    assert_eq!(shown["emits"][0]["payload"], serde_json::json!({"c": "c-1"}), "{shown}");
    assert_eq!(shown["emits"][0]["options"], serde_json::json!({"key": "k-1"}), "{shown}");
}

/// A flow does not start when its emit sets what a sink of its project
/// has no place for (ADR-0043, point 3), unless the sink says it takes
/// the body alone.
#[test]
fn a_part_no_sink_carries_is_refused_at_load() {
    let root = project(&[
        ("to_broker", "driver \"mqtt-out\"\nSUBJECT = \"vx.iot.out\"\nBROKER = \"127.0.0.1:1883\"\n"),
        ("to_api", "driver \"http-out\"\nSUBJECT = \"api.out\"\nURL = \"http://127.0.0.1:1/\"\n"),
        ("to_chat", "driver \"slack-out\"\nSUBJECT = \"vx.chat\"\nOPTIONS = \"body\"\n"),
    ]);
    let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
    let e = refused("source \"vx.in\"\nemit \"vx.iot.out\", {}, {key: k}\n").unwrap_err();
    assert!(e.contains("line 2") && e.contains("the key of vx.iot.out") && e.contains("connector:to_broker (mqtt-out)"), "{e}");
    // http-out sends headers, and has no place for a key or a time
    assert!(refused("source \"vx.in\"\nemit \"vx.api.out\", {}, {headers: {h: 1}}\n").is_ok());
    let e = refused("source \"vx.in\"\nemit \"vx.api.out\", {}, {headers: {h: 1}, time: 5}\n").unwrap_err();
    assert!(e.contains("the time of vx.api.out"), "{e}");
    // computed options may set any part
    assert!(refused("source \"vx.in\"\nemit \"vx.api.out\", {}, meta\n").unwrap_err().contains("key and time"));
    // the body alone, knowingly
    assert!(refused("source \"vx.in\"\nemit \"vx.chat\", {}, {key: k}\n").is_ok());
    // no sink reads it, a subject computed at run time, no options
    assert!(refused("source \"vx.in\"\nemit \"vx.elsewhere\", {}, {key: k}\n").is_ok());
    assert!(refused("source \"vx.in\"\nemit f\"vx.iot.{x}\", {}, {key: k}\n").is_ok());
    assert!(refused("source \"vx.in\"\nemit \"vx.iot.out\", {}\n").is_ok());
    let _ = std::fs::remove_dir_all(&root);
}

/// A header an http-out sink would leave out, named in an emit's text,
/// refuses the flow with the reason (ADR-0043, point 3): a credential
/// the manifest does not forward, one the manifest sets, a framing one.
#[test]
fn a_header_http_out_leaves_out_is_refused_at_load() {
    let root = project(&[
        ("api", "driver \"http-out\"\nSUBJECT = \"vx.api\"\nURL = \"http://127.0.0.1:1/\"\nHEADERS = {\"X-Tenant\": secret(\"api/tenant\")}\n"),
        ("fwd", "driver \"http-out\"\nSUBJECT = \"vx.fwd\"\nURL = \"http://127.0.0.1:1/\"\nFORWARD_HEADERS = \"Authorization\"\n"),
    ]);
    let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
    let e = refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: {Authorization: f\"Bearer {t}\", eventType: \"e\"}}\n").unwrap_err();
    assert!(e.contains("line 2") && e.contains("the header Authorization of vx.api") && e.contains("FORWARD_HEADERS"), "{e}");
    assert!(!e.contains("eventType"), "{e}");
    let e = refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: {\"x-tenant\": \"t\", Host: \"h\"}}\n").unwrap_err();
    assert!(e.contains("the header x-tenant") && e.contains("its manifest") && e.contains("the header Host"), "{e}");
    // named in FORWARD_HEADERS, it goes; a computed headers doc is named on the hop
    assert!(refused("source \"vx.in\"\nemit \"vx.fwd\", {}, {headers: {Authorization: f\"Bearer {t}\"}}\n").is_ok());
    assert!(refused("source \"vx.in\"\nemit \"vx.api\", {}, {headers: envelope.headers}\n").is_ok());
    let _ = std::fs::remove_dir_all(&root);
}

/// The load check reads what a flow's services emit, a sink on its
/// driver's default subject, and an exec sink by what its manifest says
/// its command reads (ADR-0043, point 3).
#[test]
fn the_load_check_reads_services_default_subjects_and_exec_options() {
    let root = project(&[
        // no SUBJECT: it reads vx.slack.out
        ("chat", "driver \"slack-out\"\n"),
        ("kafka", "driver \"exec-sink\"\nSUBJECT = \"vx.kafka.out\"\nCMD = \"cat\"\nOPTIONS = \"key,headers\"\n"),
        ("plain", "driver \"exec-sink\"\nSUBJECT = \"vx.plain.out\"\nCMD = \"cat\"\n"),
    ]);
    std::fs::create_dir_all(root.join("services")).unwrap();
    std::fs::write(root.join("services").join("keyed.vjs"), "emit \"vx.plain.out\", {}, {key: \"k\"}\n").unwrap();
    std::fs::write(root.join("services").join("outer.vjs"), "invoke keyed(k: 1)\n").unwrap();
    let refused = |src: &str| refuse_what_no_sink_carries(&vjs::parse(src).unwrap(), &root, "default");
    let e = refused("source \"vx.in\"\nemit \"vx.slack.out\", {}, {key: k}\n").unwrap_err();
    assert!(e.contains("connector:chat (slack-out)") && e.contains("no place for"), "{e}");
    // exec: what OPTIONS names goes, the rest is refused, and the
    // refusal says how to declare it
    assert!(refused("source \"vx.in\"\nemit \"vx.kafka.out\", {}, {key: k, headers: {h: 1}}\n").is_ok());
    let e = refused("source \"vx.in\"\nemit \"vx.kafka.out\", {}, {time: 5}\n").unwrap_err();
    assert!(e.contains("the time of vx.kafka.out") && e.contains("name it in its OPTIONS"), "{e}");
    let e = refused("source \"vx.in\"\nemit \"vx.plain.out\", {}, {headers: {h: 1}}\n").unwrap_err();
    assert!(e.contains("connector:plain (exec-sink)") && e.contains("does not send"), "{e}");
    // a service's emit, two calls down
    let e = refused("source \"vx.in\"\ninvoke outer(k: 1)\n").unwrap_err();
    assert!(e.contains("service default:keyed, line 1") && e.contains("the key of vx.plain.out"), "{e}");
    let _ = std::fs::remove_dir_all(&root);
}

/// A sink that writes in a database sends the parts that its SQL names. One
/// whose SQL is not in its text refuses nothing: the hop says what it does not
/// send.
#[test]
fn the_load_check_reads_the_parts_that_a_statement_names() {
    let sink = |name: &str, more: &str| {
        let head = format!("driver \"sql-out\"\nSUBJECT = \"vx.{name}\"\nURL = \"postgres://db/shop\"\nUSERNAME = \"vejas\"\n");
        (name.to_string(), format!("{head}{more}\n"))
    };
    let sinks = [
        sink("keyed", "SQL = \"insert into t values ({id}, {@key})\""),
        sink("list", "SQL = [\"insert into t values ({id}, {@time})\", \"insert into u values ({@key?}, {@body})\"]"),
        sink("plain", "SQL = \"insert into t values ({id})\""),
        sink("knowing", "SQL = \"insert into t values ({id}, {@key})\"\nOPTIONS = \"body\""),
        sink("computed", "table = \"t\"\nSQL = \"insert into \" + table + \" values ({id})\""),
        sink("twice", "SQL = \"insert into t values ({id})\"\nif ENV == \"dev\" {\n  SQL = \"insert into t values ({id}, {@key})\"\n}"),
    ];
    let root = project(&sinks.iter().map(|(name, text)| (name.as_str(), text.as_str())).collect::<Vec<_>>());
    let refused = |subject: &str, options: &str| {
        let flow = format!("source \"vx.in\"\nemit \"vx.{subject}\", {{}}, {options}\n");
        refuse_what_no_sink_carries(&vjs::parse(&flow).unwrap(), &root, "default")
    };
    assert_eq!(
        refused("keyed", "{key: k, time: 5}").unwrap_err(),
        "line 2: this emit sets the time of vx.keyed, which connector:keyed (sql-out) reads and does not send as its manifest stands: \
         name it in its SQL, {@time}, set it only on a subject that carries it, or write OPTIONS = \"body\" in connector:keyed's manifest to leave it out"
    );
    let e = refused("plain", "{key: k, time: 5}").unwrap_err();
    assert!(e.contains("sets the key and time of vx.plain") && e.contains("name them in its SQL, {@key} and {@time}, set them only"), "{e}");
    assert_eq!(refused("keyed", "{key: k}"), Ok(()));
    assert_eq!(refused("list", "{key: k, time: 5}"), Ok(()));
    for subject in ["knowing", "computed", "twice"] {
        assert_eq!(refused(subject, "{key: k, time: 5, headers: {h: 1}}"), Ok(()), "{subject}");
    }
    let e = refused("list", "{headers: {h: 1}}").unwrap_err();
    assert!(e.contains("the headers of vx.list") && e.contains("has no place for"), "{e}");
    let _ = std::fs::remove_dir_all(&root);
}

/// An `api` flow refused at load does not run: its route answers 503 with
/// the reason (ADR-0043, point 3).
#[test]
fn an_api_flow_refused_at_load_answers_503() {
    let root = project(&[("to_broker", "driver \"mqtt-out\"\nSUBJECT = \"vx.iot.out\"\nBROKER = \"127.0.0.1:1883\"\n")]);
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(root.join("flows").join("keyed_api.vjs"), "api \"POST /keyed\"\nemit \"vx.iot.out\", {}, {key: \"k\"}\nrespond 200, {}\n").unwrap();
    let call = ApiCall { body: b"{}".to_vec(), params: serde_json::Map::new(), headers: Vec::new(), request: json!({}), recorded_path: "/".into(), received: 0 };
    let file = root.join("flows").join("keyed_api.vjs").display().to_string();
    let (code, out, _) = run_api_flow(&root, &file, &super::versions::running(&root, &root.join(&file)).unwrap(), call, "POST", None);
    assert_eq!(code, 503, "{out}");
    assert!(out.contains("does not start") && out.contains("the key of vx.iot.out"), "{out}");
    let _ = std::fs::remove_dir_all(&root);
}
