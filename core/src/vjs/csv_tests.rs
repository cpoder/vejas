//! `read_csv` and `write_csv`: the table of cases, the budget, and what a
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

/// The call of a case on `first`, with its model and options.
fn called(name: &str, first: &str, case: &Value) -> String {
    let mut args = vec![first.to_string()];
    for part in ["model", "options"] {
        if let Some(written) = case[part].as_str() {
            if part == "options" && args.len() == 1 {
                panic!("options without a model: {case}");
            }
            args.push(written.to_string());
        }
    }
    format!("x = {name}({})", args.join(", "))
}

#[test]
fn the_table_of_cases() {
    let (mut wrong, mut played) = (Vec::new(), 0);
    for line in include_str!("csv_cases.jsonl").lines() {
        let mut case: Value = serde_json::from_str(line).expect(line);
        played += 1;
        // options alone take a model of the columns that the value has
        if case.get("model").is_none() && case.get("options").is_some() {
            panic!("options without a model: {line}");
        }
        if let Some(src) = case["load"].as_str() {
            let why = case["error"].as_str().expect(line);
            let said = parse(src).err().unwrap_or_else(|| "it loads".into());
            if !said.contains(why) {
                wrong.push(format!("{line}\n  {said}"));
            }
            continue;
        }
        let got = x(&called("read_csv", "event.text", &case), json!({"text": case["text"].take()}));
        let right = match (&got, case["error"].as_str()) {
            (Ok(value), None) => *value == case["value"],
            (Err(said), Some(why)) => *said == format!("line 1: read_csv: {why}"),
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
    let src = "x = read_csv(event.text, ROW, SEMI)\nROW = {z: \"string\", a: \"number\"}\nSEMI = {separator: \";\", header: false}";
    assert_eq!(x(src, json!({"text": "k;1\n"})).unwrap(), json!([{"z": "k", "a": 1}]));
}

#[test]
fn null_is_no_row_and_what_is_no_text_is_refused() {
    assert_eq!(x("x = read_csv(event.none)", json!({})).unwrap(), json!([]));
    assert_eq!(
        x("x = read_csv(event.n)", json!({"n": 12})).unwrap_err(),
        "line 1: read_csv: it takes a text, and this is 12"
    );
}

#[test]
fn a_catch_takes_what_a_text_holds_wrong() {
    let src = "try:\n  x = read_csv(event.text)\ncatch e:\n  x = e.error\nend";
    let said = x(src, json!({"text": "a,b\n1\n"})).unwrap();
    assert_eq!(said, "line 2: read_csv: line 2 has 1 field, and line 1 has 2");
}

#[test]
fn a_secret_is_not_quoted() {
    let said = x("x = read_csv(event.password)", json!({"password": "hunter;2"})).unwrap_err();
    assert!(!said.contains("hunter"), "{said}");
    let said = x("x = read_csv(event.password, {a: \"number\"})", json!({"password": "a\nhunter2"})).unwrap_err();
    assert!(!said.contains("hunter"), "{said}");
}

/// Each hostile text gives rows or an error, and holds no more than a run may.
#[test]
fn a_hostile_text_stays_within_the_budget_of_a_run() {
    let mib = 1 << 20;
    let wide: Vec<String> = (0..5000).map(|i| format!("c{i}")).collect();
    let wide = wide.join(",");
    let commas = ",".repeat(4999);
    for (what, text) in [
        ("one field of a megabyte", format!("a\n{}\n", "x".repeat(mib))),
        ("a name of a megabyte", format!("{}\n1\n", "x".repeat(mib))),
        ("a quote left open", format!("a\n\"{}", "x".repeat(mib))),
        ("a quote of doubled quotes", format!("a\n\"{}", "\"\"".repeat(mib / 2))),
        ("100,000 empty lines", format!("a\n{}1\n", "\n".repeat(100_000))),
        ("100,000 empty CRLF lines", format!("a{}", "\r\n".repeat(100_000))),
        ("5,000 columns", format!("{wide}\n{}", format!("{commas}\n").repeat(3))),
        ("5,000 columns, many rows", format!("{wide}\n{}", format!("{commas}\n").repeat(400))),
        ("a megabyte of rows of one letter", format!("a\n{}", "1\n".repeat(mib / 2))),
        ("a megabyte of separators", format!("a\n{}", ",".repeat(mib))),
        ("5,000 names that are one", format!("{commas}\n")),
    ] {
        for src in ["x = read_csv(event.text)", "x = read_csv(event.text, {a: \"string\"})"] {
            let prog = parse(src).unwrap();
            let mut engine = Engine::live(std::env::temp_dir(), "default".into());
            let event = json!({"text": text});
            let (ran, _, peak) = crate::budget::held_while(|| run(&prog, &event, &mut engine).map(drop));
            assert!(peak < 8 * crate::budget::VALUE, "{what}: the run held {} MiB", peak >> 20);
            if let Err(why) = ran {
                assert!(why.len() < 2000, "{what}: an error of {} bytes", why.len());
            }
        }
    }
    let said = x("x = read_csv(event.text)", json!({"text": format!("a\n{}", "1\n".repeat(mib / 2))})).unwrap_err();
    assert!(said.ends_with(&crate::budget::value_error()), "{said}");
}
