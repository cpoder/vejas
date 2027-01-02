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
    play(include_str!("csv_cases.jsonl"));
}

/// Texts and tables drawn at random and kept: Python's `csv` reader, strict,
/// gives the same of each, with the rules it has not (an empty line, the width
/// of a line, a text after a closing quote, a CR alone) added to it.
#[test]
fn the_drawn_cases() {
    play(include_str!("csv_drawn.jsonl"));
}

fn play(cases: &str) {
    let (mut wrong, mut played) = (Vec::new(), 0);
    for line in cases.lines() {
        let case: Value = serde_json::from_str(line).expect(line);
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
        // a case with rows writes them into its text, one without reads it
        let writes = case.get("rows").is_some();
        let (name, first, of) = match writes {
            true => ("write_csv", "event.rows", "text"),
            false => ("read_csv", "event.text", "value"),
        };
        let event = json!({"text": case["text"], "rows": case["rows"]});
        let got = x(&called(name, first, &case), event);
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
fn a_name_is_quoted_as_it_is_and_what_cannot_be_seen_is_escaped() {
    let src = "x = read_csv(event.text, {\"Prix d'achat\": \"number\"})";
    let said = x(src, json!({"text": "a\n1\n"})).unwrap_err();
    assert!(said.contains("`Prix d'achat`"), "{said}");
    let quoted = super::super::texts::quoted;
    assert_eq!(quoted("l'\"a\\b\""), "`l'\"a\\b\"`");
    assert_eq!(quoted("\u{feff}a\tb\n\u{202e}\u{0}"), "`\\u{feff}a\\tb\\n\\u{202e}\\0`");
    // the characters of an escape that the name itself holds stay as they are
    assert_eq!(quoted("\\'\\n"), "`\\'\\n`");
}

#[test]
fn a_secret_is_not_quoted() {
    let said = x("x = read_csv(event.password)", json!({"password": "hunter;2"})).unwrap_err();
    assert!(!said.contains("hunter"), "{said}");
    let said = x("x = read_csv(event.password, {a: \"number\"})", json!({"password": "a\nhunter2"})).unwrap_err();
    assert!(!said.contains("hunter"), "{said}");
}

/// A text of `n` characters among those that a CSV treats apart.
fn drawn(seed: &mut u64, n: u64) -> String {
    const OF: [&str; 12] = ["a", "é", " ", ",", ";", "\"", "\r", "\n", "\t", "|", "\u{feff}", "1"];
    let mut next = || {
        *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *seed >> 33
    };
    (0..next() % n).map(|_| OF[(next() % OF.len() as u64) as usize]).collect()
}

#[test]
fn what_write_csv_gives_read_csv_gives_back() {
    let mut seed = 1;
    for (model, options) in [
        ("{a: \"string\"}", "{separator: \",\"}"),
        ("{a: \"string\"}", "{header: false}"),
        ("{c: \"string\", a: \"string\", b: \"string\"}", "{separator: \";\"}"),
        ("{c: \"string\", a: \"string\", b: \"string\"}", "{separator: \"\\t\", header: false}"),
    ] {
        let src = format!("x = read_csv(write_csv(event.rows, {model}, {options}), {model}, {options})");
        let names: &[&str] = if model.contains("c:") { &["a", "b", "c"] } else { &["a"] };
        for _ in 0..200 {
            let rows: Vec<Value> = (0..drawn(&mut seed, 5).chars().count())
                .map(|_| Value::Object(names.iter().map(|n| (n.to_string(), drawn(&mut seed, 6).into())).collect()))
                .collect();
            let rows = Value::Array(rows);
            assert_eq!(x(&src, json!({"rows": rows})).unwrap(), rows, "{src}");
        }
    }
}

#[test]
fn a_secret_of_a_row_is_not_quoted_as_it_is_written() {
    for rows in [json!([{"hunter2": 1}]), json!([{"a": "hunter2"}]), json!(["hunter2"])] {
        let said = x("x = write_csv(event.password, {a: \"number\"})", json!({"password": rows})).unwrap_err();
        assert!(!said.contains("hunter"), "{said}");
    }
}

#[test]
fn a_text_that_would_pass_a_value_is_not_written() {
    // 5,000 rows of nothing in 5,000 columns, and 9 MiB of quotes
    let columns: Vec<String> = (0..5000).map(|i| format!("c{i}: \"string\"")).collect();
    for (what, src, rows) in [
        ("5,000 columns", format!("x = write_csv(event.rows, {{{}}})", columns.join(", ")), Value::Array(vec![json!({}); 5000])),
        ("quotes that double", "x = write_csv(event.rows, {a: \"string\"})".to_string(), json!([{"a": "\"".repeat(9 << 20)}])),
    ] {
        let prog = parse(&src).unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let event = json!({"rows": rows});
        let (ran, _, peak) = crate::budget::held_while(|| run(&prog, &event, &mut engine).map(drop));
        assert!(peak < 4 * crate::budget::VALUE, "{what}: the run held {} MiB", peak >> 20);
        let why = ran.unwrap_err();
        assert!(why.ends_with(&crate::budget::value_error()), "{what}: {why}");
    }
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

#[test]
fn each_row_takes_a_step() {
    use crate::budget::Meter;
    const ROWS: usize = 10_000;
    let shape = super::Csv { columns: vec![("a".into(), super::Kind::Text)], separator: ',', said: false, header: true };

    let mut meter = Meter::start(u64::MAX);
    let read = super::read(&format!("a\n{}", "1\n".repeat(ROWS)), Some(&shape), None, &mut meter).unwrap();
    assert!(meter.spent() >= ROWS as u64, "read: {} steps", meter.spent());

    let mut meter = Meter::start(u64::MAX);
    super::write(&read, &shape, None, &mut meter).unwrap();
    assert!(meter.spent() >= ROWS as u64, "written: {} steps", meter.spent());
}
