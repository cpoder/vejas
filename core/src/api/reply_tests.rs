//! `respond`'s third part: what an `api` flow sends under a type of its own, and
//! what the description of its route says (ADR-0054).

use super::*;

const FLOW: &str = "api \"POST /files\"\nCSV = \"text/csv\"\nif kind == \"csv\":\n  respond 200, \"a;é\\r\\n\", {type: CSV}\nelif kind == \"pdf\":\n  respond 200, b64, {type: \"application/pdf\", base64: true}\nelif kind == \"problem\":\n  respond 422, {title: \"no\"}, {type: \"application/problem+json\"}\nelif kind == \"computed\":\n  respond 201, \"x\", {type: kind}\nelse:\n  respond 200, {ok: true}\nend\n";

fn ran(kind: &str, b64: &str) -> Result<Option<(String, Option<Vec<u8>>)>, String> {
    let prog = vjs::parse(FLOW).unwrap();
    let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
    let ctx = vjs::run(&prog, &json!({"kind": kind, "b64": b64}), &mut engine)?;
    Ok(ctx.reply.map(|reply| (reply.content_type, reply.bytes)))
}

#[test]
fn a_respond_with_a_type_sends_its_text_or_its_bytes() {
    let csv = ("text/csv; charset=utf-8".to_string(), Some("a;é\r\n".as_bytes().to_vec()));
    assert_eq!(ran("csv", "").unwrap(), Some(csv));
    assert_eq!(ran("pdf", "AP/+").unwrap(), Some(("application/pdf".into(), Some(vec![0, 255, 254]))));
    assert_eq!(ran("problem", "").unwrap(), Some(("application/problem+json".into(), None)));
    assert_eq!(ran("other", "").unwrap(), None);
    assert!(ran("pdf", "é").unwrap_err().starts_with("line 6: respond: with base64: true the value is base64, and this is none"));
    assert_eq!(
        ran("computed", "").unwrap_err(),
        "line 10: respond: the type is a text that holds a /, such as \"text/csv\", and a text of 8 characters is none"
    );
}

#[test]
fn a_value_that_the_type_does_not_take_fails_the_run() {
    for (src, why) in [
        ("respond 200, {a: 1}, {type: \"text/csv\"}", "a text/csv answer is a text, and the value is "),
        ("respond 200, 12, {type: \"application/pdf\", base64: true}", "with base64: true the value is the base64 of the bytes, a text: 12 is none"),
        ("respond 200, \"a\", {type: \"text/csv\", base64: event.none}", "base64 is null: it is true or false"),
        ("respond 200, \"a\", {type: event.none}", "the type is a text that holds a /, such as \"text/csv\", and null is none"),
        ("respond 200, \"a\", {type: f\"a/{event.bad}\"}", "the type is a text that holds a /"),
    ] {
        let prog = vjs::parse(&format!("api \"GET /a\"\n{src}\n")).unwrap();
        let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
        let said = vjs::run(&prog, &json!({"bad": "b\r\nX: 1"}), &mut engine).err().unwrap_or_default();
        assert!(said.starts_with(&format!("line 2: respond: {why}")), "{src}: {said}");
    }
    // a text is not sent under the name of another encoding, its bytes are
    let prog = vjs::parse("api \"GET /a\"\nrespond 200, \"é\", {type: \"text/plain; charset=iso-8859-1\"}\n").unwrap();
    let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
    assert_eq!(
        vjs::run(&prog, &json!({}), &mut engine).err().unwrap_or_default(),
        "line 2: respond: a text is sent in UTF-8, and the type says charset=iso-8859-1: say utf-8, or send the bytes with base64: true"
    );
    // under a type that names its charset, none is added; another JSON type
    for (kind, sent) in [("text/plain; CHARSET=utf-8", "text/plain; CHARSET=utf-8"), ("TEXT/html", "TEXT/html; charset=utf-8")] {
        let prog = vjs::parse(&format!("api \"GET /a\"\nrespond 200, \"a\", {{type: \"{kind}\"}}\n")).unwrap();
        let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
        let ctx = vjs::run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.reply.unwrap().content_type, sent);
    }
}

#[test]
fn the_type_of_a_respond_goes_with_its_try() {
    let src = "api \"GET /a\"\ntry:\n  respond 200, \"a;b\", {type: \"text/csv\"}\n  x = decode(\"***\", \"utf-8\")\ncatch:\nend\n";
    let prog = vjs::parse(src).unwrap();
    let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
    let ctx = vjs::run(&prog, &json!({}), &mut engine).unwrap();
    assert!(ctx.response.is_none() && ctx.reply.is_none());
}

/// An answer is given once: what a `try` does after it changes nothing of it.
#[test]
fn an_answer_given_before_a_try_stays() {
    let src = "api \"GET /a\"\nrespond 200, \"a;b\", {type: \"text/csv\"}\ntry:\n  respond 500, {}\ncatch:\nend\n";
    let prog = vjs::parse(src).unwrap();
    let mut engine = vjs::Engine::live(std::env::temp_dir(), "default".into());
    let ctx = vjs::run(&prog, &json!({}), &mut engine).unwrap();
    assert_eq!(ctx.response.map(|(status, value, _)| (status, value)), Some((200, json!("a;b"))));
    assert_eq!(ctx.reply.map(|reply| reply.content_type).as_deref(), Some("text/csv; charset=utf-8"));
}

#[test]
fn a_browser_reads_an_answer_as_its_type_and_apart_from_the_runtime() {
    let of = |ctype| crate::http::headers_of(ctype).into_iter().collect::<std::collections::BTreeMap<_, _>>();
    for plain in ["text/csv; charset=utf-8", "application/pdf", "application/problem+json", "text/plain; a=html"] {
        assert_eq!(of(plain), [("Content-Type", plain), ("X-Content-Type-Options", "nosniff")].into(), "{plain}");
    }
    for page in ["text/html; charset=utf-8", "Application/XHTML+XML", "image/svg+xml", "text/xml", "application/xml ;v=1"] {
        let sent = of(page);
        assert_eq!((sent["Content-Type"], sent["X-Content-Type-Options"]), (page, "nosniff"));
        let apart = sent["Content-Security-Policy"];
        assert!(apart.starts_with("sandbox ") && apart.contains("allow-scripts") && !apart.contains("same-origin"), "{apart}");
    }
}

#[test]
fn a_third_part_that_is_none_does_not_load() {
    let api = |part: &str| vjs::parse(&format!("api \"GET /a\"\nrespond 200, \"a\", {part}\n")).err().unwrap_or_default();
    for (part, why) in [
        ("{type: \"csv\"}", "respond: the type is a text that holds a /, such as \"text/csv\", and \"csv\" is none"),
        ("{type: 1}", "respond: the type is a text that holds a /, such as \"text/csv\", and 1 is none"),
        ("{type: \"a/b\", base64: 1}", "respond: base64 is 1: it is true or false"),
        ("{type: \"a/b\", charset: \"x\"}", "respond's third part takes type and base64, not \"charset\""),
        ("{base64: true}", "the third part of respond is a document written in the call"),
        ("\"text/csv\"", "the third part of respond is a document written in the call"),
        ("options", "the third part of respond is a document written in the call"),
    ] {
        assert!(api(part).contains(why), "{part}: {}", api(part));
    }
    for other in ["tool \"t\"", "source \"vx.a\"", ""] {
        let src = format!("{other}\nif true:\n  respond 200, \"a\", {{type: \"text/csv\"}}\nend\n");
        let said = vjs::parse(&src).err().unwrap_or_default();
        assert!(said.contains("only an `api` flow answers a request"), "{other}: {said}");
        assert!(said.contains('3'), "the line: {said}");
    }
}

#[test]
fn the_description_of_a_route_gives_the_types_that_its_flow_writes() {
    let src = "api \"GET /f\"\nAPI_RESPONSE = {id: \"string\"}\nBIN = \"application/pdf\"\nif a:\n  respond 200, b, {type: BIN, base64: true}\nelif c:\n  respond 422, {t: 1}, {type: \"application/problem+json\"}\nelif d:\n  respond 203, \"x\", {type: d}\nend\nrespond 200, {id: \"1\"}\n";
    let root = std::env::temp_dir().join(format!("vejas-replies-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(root.join("flows/f.vjs"), src).unwrap();
    let doc = openapi_json(&root, None).unwrap();
    let all = &doc["paths"]["/f"]["get"]["responses"];
    assert_eq!(all["200"]["content"]["application/pdf"]["schema"], json!({"type": "string", "format": "binary"}), "{all}");
    assert_eq!(all["200"]["content"]["application/json"]["schema"]["properties"]["id"]["type"], "string", "{all}");
    assert_eq!(all["422"]["content"]["application/problem+json"]["schema"], json!({"type": "object"}), "{all}");
    assert!(all["203"].get("content").is_none(), "{all}");
    std::fs::write(root.join("flows/f.vjs"), "api \"GET /f\"\nrespond 200, \"a\", {type: \"text/csv\"}\n").unwrap();
    let doc = openapi_json(&root, None).unwrap();
    let content = &doc["paths"]["/f"]["get"]["responses"]["200"]["content"];
    assert_eq!(content, &json!({"text/csv": {"schema": {"type": "string"}}}));
    let _ = std::fs::remove_dir_all(&root);
}
