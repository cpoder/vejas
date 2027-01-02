//! What `hash`, `hmac` and `uuid` take and refuse, then drawn cases whose
//! answers come from another implementation (`digest_cases.jsonl`, by
//! Python's `hashlib`, `hmac` and `uuid`).

use super::*;
use serde_json::{json, Value};

/// What `expr` gives of the event.
fn of(expr: &str, event: Value) -> Result<Value, String> {
    let prog = parse(&format!("emit \"vx.o\", {{v: {expr}}}"))?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &event, &mut engine).map(|c| c.emits.last().map_or(Value::Null, |(_, v)| v["v"].clone()))
}

#[test]
fn the_digests_of_abc_are_those_the_standards_give() {
    for (algorithm, want) in [
        ("md5", "900150983cd24fb0d6963f7d28e17f72"),
        ("sha1", "a9993e364706816aba3e25717850c26c9cd0d89d"),
        ("sha256", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
    ] {
        assert_eq!(of(&format!("hash(\"abc\", \"{algorithm}\")"), json!({})), Ok(json!(want)));
    }
    assert_eq!(of("uuid(\"https://example.org/\")", json!({})).unwrap().as_str().map(str::len), Some(36));
}

#[test]
fn null_gives_null_and_null_elsewhere_fails() {
    for expr in ["hash(event.t, \"sha256\")", "hmac(event.t, event.k, \"sha256\")", "uuid(event.t)"] {
        assert_eq!(of(expr, json!({"t": null, "k": "k"})), Ok(Value::Null), "{expr}");
    }
    for (expr, why) in [
        ("hmac(\"a\", event.k, \"sha256\")", "line 1: hmac: the key is a text, and this one is null"),
        ("hmac(\"a\", \"k\", event.k)", "line 1: hmac: the algorithm is a text, and this one is null"),
        ("hash(\"a\", event.k)", "line 1: hash: the algorithm is a text, and this one is null"),
        ("hash(\"a\", \"sha256\", event.k)", "line 1: hash: the last argument is a document of options, as {to: \"base64\"}"),
    ] {
        assert_eq!(of(expr, json!({})).unwrap_err(), why, "{expr}");
    }
    for expr in ["hash(event.n, \"md5\")", "uuid(event.n)", "hmac(\"a\", event.n, \"sha1\")"] {
        let why = of(expr, json!({"n": 5})).unwrap_err();
        assert!(why.ends_with("is a number, not a text: str(…) makes one"), "{expr}: {why}");
    }
    assert!(of("hash(event.d, \"md5\")", json!({"d": {"a": 1}})).unwrap_err().ends_with("is not a text"));
}

#[test]
fn what_the_file_writes_wrong_does_not_load() {
    for (src, want) in [
        ("x = hash(event.t, \"sha224\")", "line 1: hash: the algorithm is \"sha256\", \"sha512\", \"sha1\" or \"md5\", which protects nothing, not `sha224`"),
        ("x = hash(event.t, \"SHA256\")", "line 1: hash: the algorithm is \"sha256\", \"sha512\", \"sha1\" or \"md5\", which protects nothing, not `SHA256`"),
        ("x = hmac(event.t, event.k, \"md5\")", "line 1: hmac: the algorithm is \"sha256\", \"sha512\", \"sha1\", not `md5`"),
        ("A = \"md4\"\nx = hash(event.t, A)", "line 2: hash: the algorithm is \"sha256\", \"sha512\", \"sha1\" or \"md5\", which protects nothing, not `md4`"),
        ("x = hash(event.t, 256)", "line 1: hash: the algorithm is a text"),
        ("x = hash(event.t, \"md5\", {key: \"base64\"})", "line 1: hash: the options are from and to, and `key` is none of them"),
        ("x = hash(event.t, \"md5\", {too: \"base64\"})", "line 1: hash: the options are from and to, and `too` is none of them"),
        ("x = hmac(event.t, event.k, \"sha1\", {to: \"hex\"})", "line 1: hmac: the option `to` is \"base64\""),
        ("x = hash(event.t, \"md5\", \"base64\")", "line 1: hash: the last argument is a document of options, as {to: \"base64\"}"),
        ("O = {enc: \"base64\"}\nx = hash(event.t, \"md5\", O)", "line 2: hash: the options are from and to, and `enc` is none of them"),
    ] {
        assert_eq!(parse(src).err().as_deref(), Some(want), "{src}");
    }
    let why = of("hash(\"a\", event.a)", json!({"a": "sha3"})).unwrap_err();
    assert!(why.ends_with("not `sha3`"), "{why}");
}

#[test]
fn a_text_that_is_no_base64_fails_and_is_not_quoted() {
    let why = of("hash(event.t, \"md5\", {from: \"base64\"})", json!({"t": "ab~="})).unwrap_err();
    assert_eq!(why, "line 1: hash: the value is not base64");
    let why = of("hmac(\"a\", event.k, \"sha256\", {key: \"base64\"})", json!({"k": "c2VjcmV0IQ"})).unwrap_err();
    assert_eq!(why, "line 1: hmac: the key is not base64");
    // nothing is taken off it
    assert!(of("hash(event.t, \"md5\", {from: \"base64\"})", json!({"t": "YWJj\n"})).is_err());
}

#[test]
fn the_digest_of_a_secret_is_masked_and_a_signature_is_not() {
    let secret = "digest-secret-Wq7#kP2m";
    // as a secret store hands it out
    crate::secrets::hand_out(secret);
    let prog = parse(
        "s = event.s\nemit \"vx.o\", {h: hash(s, \"sha256\"), b: hash(base64(s), \"md5\", {from: \"base64\"}), u: uuid(s), m: hmac(\"body\", s, \"sha256\")}",
    )
    .unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let emitted = run(&prog, &json!({ "s": secret }), &mut engine).unwrap().emits.remove(0).1;
    let shown = |key: &str| crate::record::shown().text(emitted[key].as_str().unwrap(), false).to_string();
    for key in ["h", "b", "u"] {
        assert!(!shown(key).contains(emitted[key].as_str().unwrap()), "{key} is shown");
    }
    assert_eq!(shown("m"), emitted["m"].as_str().unwrap());
}

#[test]
fn a_run_counts_what_it_digests() {
    let prog = parse("for x in event.list:\n  y = hash(event.t, \"sha256\")\nend").unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &json!({"list": [1, 2, 3, 4], "t": "a".repeat(1 << 20)}), &mut engine).unwrap();
    assert!(engine.spent() > 4 * 1024, "{}", engine.spent());
}

// ─────────────────────── cases from another implementation ───────────────────

#[test]
fn the_drawn_cases_give_their_answers() {
    let mut wrong = Vec::new();
    let mut count = std::collections::HashMap::new();
    for line in include_str!("digest_cases.jsonl").lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let name = case["fn"].as_str().unwrap();
        let mut written = vec!["event.t".to_string()];
        if name == "hmac" {
            written.push("event.k".to_string());
        }
        written.extend(case["rest"].as_array().unwrap().iter().map(Value::to_string));
        let got = of(&format!("{name}({})", written.join(", ")), json!({"t": case["t"], "k": case["k"]}))
            .unwrap_or_else(|why| json!(why));
        *count.entry(name.to_string()).or_insert(0) += 1;
        if got != case["want"] {
            wrong.push(format!("{line} gave {got}"));
        }
    }
    let first: Vec<&String> = wrong.iter().take(20).collect();
    assert!(wrong.is_empty(), "{} cases are wrong: {first:#?}", wrong.len());
    assert!(["hash", "hmac", "uuid"].iter().all(|name| count.get(*name) >= Some(&200)), "{count:?}");
}
