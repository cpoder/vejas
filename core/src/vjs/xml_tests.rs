//! `read_xml` and `write_xml`: the table of cases, the budget, and what a
//! `catch` takes.

use serde_json::{json, Value};

use super::super::{parse, run, Engine};

/// The values `x` that the flow `src` emits of `event`, or why it does not
/// load or its run fails.
fn x(src: &str, event: Value) -> Result<Value, String> {
    let prog = parse(&format!("{src}\nemit \"vx.t\", {{x: x}}\n"))?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &event, &mut engine).map(|ctx| ctx.emits[0].1["x"].clone())
}

#[test]
fn the_table_of_cases() {
    play(include_str!("xml_cases.jsonl"));
}

/// Documents and values drawn at random and kept: Python's `xml.etree` takes
/// and refuses the same, and gives the same of each by the model's rules, and
/// reads what is written back to the same value.
#[test]
fn the_drawn_cases() {
    play(include_str!("xml_drawn.jsonl"));
}

fn play(cases: &str) {
    let (mut wrong, mut played) = (Vec::new(), 0);
    for line in cases.lines() {
        let case: Value = serde_json::from_str(line).expect(line);
        played += 1;
        if let Some(src) = case["load"].as_str() {
            let why = case["error"].as_str().expect(line);
            let said = parse(src).err().unwrap_or_else(|| "it loads".into());
            if !said.contains(why) {
                wrong.push(format!("{line}\n  {said}"));
            }
            continue;
        }
        let model = case["model"].as_str().expect(line);
        // a case with `write` writes it into its text, one without reads it
        let writes = case.get("write").is_some();
        let (name, first, of) = match writes {
            true => ("write_xml", "event.write", "text"),
            false => ("read_xml", "event.text", "value"),
        };
        let event = json!({"text": case["text"], "write": case["write"]});
        let got = x(&format!("x = {name}({first}, {model})"), event);
        let right = match (&got, case["error"].as_str()) {
            (Ok(value), None) => *value == case[of],
            (Err(said), Some(why)) => *said == format!("line 1: {name}: {why}"),
            _ => false,
        };
        if !right {
            wrong.push(format!("{line}\n  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {played} cases:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn a_model_in_a_constant_keeps_the_order_it_is_written_in() {
    let src = "x = write_xml(event.v, ROW)\nROW = {r: {z: \"string\", a: \"number\"}}";
    let said = x(src, json!({"v": {"r": {"a": 1, "z": "k"}}})).unwrap();
    assert_eq!(said, "<?xml version=\"1.0\" encoding=\"UTF-8\"?><r><z>k</z><a>1</a></r>");
}

#[test]
fn null_is_no_document_and_what_is_no_text_is_refused() {
    assert_eq!(x("x = read_xml(event.none, {a: \"string\"})", json!({})).unwrap(), Value::Null);
    assert_eq!(
        x("x = read_xml(event.n, {a: \"string\"})", json!({"n": 12})).unwrap_err(),
        "line 1: read_xml: it takes a text, and this is 12"
    );
}

#[test]
fn a_catch_takes_what_a_text_holds_wrong() {
    let src = "try:\n  x = read_xml(event.text, {a: \"string\"})\ncatch e:\n  x = e.error\nend";
    let said = x(src, json!({"text": "<a>\n</b>"})).unwrap();
    assert_eq!(said, "line 2: read_xml: line 2: </`b`> closes `a`");
}

#[test]
fn a_secret_is_not_quoted() {
    let model = "{a: {b: \"number\"}}";
    for text in [
        "<hunter2/>",
        "<a><b>hunter2</b></a>",
        "<a><b>12345</b><b/></a></hunter2>",
        "<a>&hunter2;</a>",
        "<a></hunter2></a>",
        "<a><hunter2></a>",
        "<a hunter2='1' hunter2='2'/>",
        "<hunter2:a/>",
        "<a xmlns:p='u' xmlns:q='v' p:b='1' q:b='2'><hunter2></a>",
    ] {
        let said = x(&format!("x = read_xml(event.password, {model})"), json!({"password": text})).unwrap_err();
        assert!(!said.contains("hunter"), "{said}");
    }
    let said = x("x = read_xml(event.password, {a: {\"@i\": \"string\"}})", json!({"password": "<a xmlns:hunter='u' xmlns:q='v' hunter:i='1' q:i='2'/>"})).unwrap_err();
    assert!(!said.contains("hunter"), "{said}");
    for v in [json!({"hunter2": 1}), json!({"a": {"hunter2": 1}}), json!({"a": {"b": "hunter2"}}), json!("hunter2")] {
        let said = x(&format!("x = write_xml(event.password, {model})"), json!({"password": v})).unwrap_err();
        assert!(!said.contains("hunter"), "{said}");
    }
}

/// What a run of `src` on `event` gives, with the bytes it held at most.
fn held(src: &str, event: Value) -> (Result<(), String>, usize) {
    let prog = parse(src).unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let (ran, _, peak) = crate::budget::held_while(|| run(&prog, &event, &mut engine).map(drop));
    (ran, peak)
}

const HOSTILE: &str = "x = read_xml(event.text, {a: {\"@i\": \"string\", b: [{c: \"string\"}], d: \"string\"}})";

/// A document cut at each byte gives a value or an error.
#[test]
fn a_document_cut_anywhere_is_read_or_refused() {
    let text = "<?xml version=\"1.0\"?>\r\n<!-- é --><a i='&amp;&#x263a;' xmlns:p=\"u\">\r\n<b><c><![CDATA[x]]></c></b><?p ?><p:d>y</p:d></a >\r\n";
    let prog = parse(HOSTILE).unwrap();
    for cut in (0..text.len()).filter(|cut| text.is_char_boundary(*cut)) {
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let ran = run(&prog, &json!({"text": &text[..cut]}), &mut engine);
        let whole = text[..cut].trim_end().ends_with("</a >");
        assert_eq!(ran.is_ok(), whole, "cut at {cut}: {:?}", ran.err());
    }
}

/// Each hostile text gives a value or an error, and holds no more than a run
/// may.
#[test]
fn a_hostile_text_stays_within_the_budget_of_a_run() {
    let mib = 1 << 20;
    let long = "n".repeat(mib);
    let attributes: String = (0..100_000).map(|i| format!(" a{i}=''")).collect();
    let declarations: String = (0..100_000).map(|i| format!(" xmlns:p{i}='u{i}' p{i}:a=''")).collect();
    for (what, text) in [
        ("100,000 deep", format!("{}{}", "<a>".repeat(100_000), "</a>".repeat(100_000))),
        ("100,000 deep, not named", format!("<a>{}{}</a>", "<x>".repeat(100_000), "</x>".repeat(100_000))),
        ("100,000 deep, never closed", "<a><x>".repeat(100_000)),
        ("a million deep", "<x>".repeat(5 * mib)),
        ("100,000 attributes", format!("<a{attributes}/>")),
        ("100,000 declarations", format!("<a{declarations}/>")),
        ("a name of a megabyte", format!("<{long}/>")),
        ("a name of a megabyte under the root", format!("<a><{long}></a>")),
        ("a megabyte of ampersands", format!("<a><d>{}</d></a>", "&amp;".repeat(mib / 5))),
        ("a megabyte of ampersands in an attribute", format!("<a i='{}'/>", "&amp;".repeat(mib / 5))),
        ("a comment never closed", format!("<a><!--{}", "-x".repeat(mib))),
        ("an instruction never closed", format!("<a><?p {}", "?".repeat(mib))),
        ("a section never closed", format!("<a><![CDATA[{}", "]".repeat(mib))),
        ("a text never closed", format!("<a><d>{long}")),
        ("a megabyte of empty items", format!("<a>{}</a>", "<b/>".repeat(mib / 4))),
        ("16 MiB of empty items", format!("<a>{}</a>", "<b/>".repeat(4 * mib - 8))),
        ("a long address made anew, over 4,000 names", {
            let names: String = (0..4_000).map(|i| format!(" p:a{i}=''")).collect();
            format!("<a xmlns:p='&amp;{}'{names}/>", "u".repeat(mib / 4))
        }),
        ("16 MiB of line ends", format!("<a>{}</a>", "\r".repeat(16 * mib - 16))),
    ] {
        let (ran, peak) = held(HOSTILE, json!({"text": text}));
        assert!(peak < 40 * crate::budget::VALUE, "{what}: the run held {} MiB", peak >> 20);
        if let Err(why) = ran {
            assert!(why.len() < 2000, "{what}: an error of {} bytes", why.len());
        }
    }
    // a value of more than one may take is refused as it is built
    let said = x(HOSTILE, json!({"text": format!("<a>{}</a>", "<b/>".repeat(mib))})).unwrap_err();
    assert!(said.ends_with(&crate::budget::value_error()), "{said}");
}

#[test]
fn a_text_that_would_pass_a_value_is_not_written() {
    let src = "x = write_xml(event.v, {a: {\"@i\": \"string\", b: [\"string\"]}})";
    for (what, v) in [
        ("ampersands that grow", json!({"a": {"b": ["&".repeat(4 << 20)]}})),
        ("quotes that grow", json!({"a": {"@i": "\"".repeat(4 << 20)}})),
        ("many items", json!({"a": {"b": vec!["x".repeat(100); 200_000]}})),
    ] {
        let (ran, peak) = held(src, json!({ "v": v }));
        assert!(peak < 8 * crate::budget::VALUE, "{what}: the run held {} MiB", peak >> 20);
        let why = ran.unwrap_err();
        assert!(why.ends_with(&crate::budget::value_error()), "{what}: {why}");
    }
}

#[test]
fn each_element_takes_a_step() {
    use crate::budget::Meter;
    const ITEMS: usize = 10_000;
    let prog = parse("x = read_xml(event.t, {a: {b: [\"string\"]}})").unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &json!({"t": "<a/>"}), &mut engine).unwrap();
    let shape = {
        let mut found = None;
        super::super::walk(&prog.stmts, &mut |node| {
            if let super::super::Node::Expr(super::Expr::Shaped(shape, _)) = node {
                found = Some(shape.clone());
            }
        });
        found.unwrap()
    };
    let Some(super::Shaped::Xml(xml)) = shape.get() else { panic!("no model") };

    let mut meter = Meter::start(u64::MAX);
    let text = format!("<a>{}<x/></a>", "<b>1</b>".repeat(ITEMS));
    let value = super::read::read(&text, xml, None, &mut meter).unwrap();
    assert!(meter.spent() >= ITEMS as u64, "read: {} steps", meter.spent());

    let mut meter = Meter::start(u64::MAX);
    super::write::write(&value, xml, None, &mut meter).unwrap();
    assert!(meter.spent() >= ITEMS as u64, "written: {} steps", meter.spent());
}
