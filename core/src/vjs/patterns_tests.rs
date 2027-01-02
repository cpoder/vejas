//! What `matches`, `capture` and `rewrite` refuse and bound, each case by
//! hand, then drawn cases whose answers come from another implementation
//! (`pattern_cases.jsonl`, by Python's `re`).

use super::patterns::COMPILED;
use super::*;
use serde_json::{json, Value};

/// What the flow `src` emits last for the event, or why it does not load or
/// run.
fn run_of(src: &str, event: Value) -> Result<Value, String> {
    let prog = parse(src)?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &event, &mut engine).map(|c| c.emits.last().map_or(Value::Null, |(_, v)| v.clone()))
}

/// What `expr` gives of `event.t`.
fn of(expr: &str, t: Value) -> Result<Value, String> {
    run_of(&format!("emit \"vx.o\", {{v: {expr}}}"), json!({ "t": t })).map(|v| v["v"].clone())
}

fn refused(src: &str) -> String {
    parse(src).err().unwrap_or_else(|| panic!("{src} loads"))
}

#[test]
fn a_pattern_is_found_anywhere_unless_it_says_where() {
    for (pattern, text, want) in [
        ("b+", "abbc", true),
        ("^b+", "abbc", false),
        ("^a", "abbc", true),
        ("c$", "abbc", true),
        ("b$", "abbc", false),
        ("^abbc$", "abbc", true),
        ("abbc$", "abbc\n", false),
        ("(?i)ABB", "abbc", true),
        ("", "", true),
    ] {
        assert_eq!(of(&format!("matches(event.t, {})", json!(pattern)), json!(text)), Ok(json!(want)), "{pattern} in {text:?}");
    }
}

#[test]
fn a_group_that_took_no_part_is_null_and_nothing_found_is_null() {
    let capture = |t: &str| of(r#"capture(event.t, "(?<a>x)?(?<b>y)(?<c>z*)")"#, json!(t)).unwrap();
    assert_eq!(capture("y"), json!({"a": null, "b": "y", "c": ""}));
    assert_eq!(capture("xyzz"), json!({"a": "x", "b": "y", "c": "zz"}));
    assert_eq!(capture("q"), Value::Null);
}

#[test]
fn a_replacement_names_groups_and_writes_a_dollar() {
    let rewrite = |t: &str, pattern: &str, with: &str| {
        of(&format!("rewrite(event.t, {}, {})", json!(pattern), json!(with)), json!(t)).unwrap()
    };
    assert_eq!(rewrite("a  b \t c", r"\\s+", " "), json!("a  b \t c"));
    assert_eq!(rewrite("a  b \t c", r"\s+", " "), json!("a b c"));
    assert_eq!(rewrite("12 7", "(?<n>[0-9]+)", "$$$n"), json!("$12 $7"));
    assert_eq!(rewrite("12", "(?<n>[0-9]+)", "${n}EUR$$"), json!("12EUR$"));
    assert_eq!(rewrite("12", "[0-9]+", "$$n"), json!("$n"));
    assert_eq!(rewrite("xy", "(?<a>q)?x", "[$a]"), json!("[]y"));
    assert_eq!(rewrite("abc", "x*", "-"), json!("-a-b-c-"));
    assert_eq!(rewrite("abc", "q", "-"), json!("abc"));
    assert_eq!(rewrite("abc", "(a|b)", ""), json!("c"));
}

#[test]
fn a_replacement_that_says_no_group_is_refused() {
    for with in ["$1", "$", "a$", "${n", "$ n", "${}", "${1}"] {
        let why = refused(&format!("x = rewrite(event.t, \"(?<n>a)\", {})", json!(with)));
        assert!(why.starts_with("line 1: rewrite: in the replacement, `$name`"), "{with}: {why}");
    }
    let why = refused("W = \"$m\"\nx = rewrite(event.t, \"(?<n>a)\", W)");
    assert_eq!(why, "line 2: rewrite: the replacement names `m`, which is no group of the pattern (in the replacement, `$name` or `${name}` is a named group and `$$` is a dollar)");
    // one that a run computes is read then
    let why = of(r#"rewrite("a", "(?<n>a)", event.t)"#, json!("$nx")).unwrap_err();
    assert!(why.starts_with("line 1: rewrite: the replacement names `nx`"), "{why}");
}

#[test]
fn a_pattern_is_written_in_the_file() {
    let written = "a pattern is written in the flow: a text in the call, or an UPPERCASE constant that holds one, set once";
    for src in [
        "x = matches(event.t, event.p)",
        "p = \"a\"\nx = matches(event.t, p)",
        "x = matches(event.t, f\"a{event.n}\")",
        "x = matches(event.t, \"a\" + \"b\")",
        "x = matches(event.t, 12)",
        "x = matches(event.t, null)",
        "P = 12\nx = matches(event.t, P)",
        "P = \"a\"\nif event.n:\n  P = \"b\"\nend\nx = matches(event.t, P)",
        "x = capture(event.t, event.p)",
        "x = rewrite(event.t, event.p, \"\")",
    ] {
        let why = refused(src);
        assert!(why.ends_with(written), "{src}: {why}");
    }
    assert_eq!(run_of("P = \"^a\"\nemit \"vx.o\", matches(\"ab\", P)", json!({})), Ok(json!(true)));
}

#[test]
fn a_wrong_pattern_does_not_load_and_says_where() {
    assert_eq!(
        refused("x = 1\ny = matches(event.t, \"ab(c\")"),
        "line 2: matches: the pattern `ab(c`: unclosed group, at character 3"
    );
    assert_eq!(
        refused("P = \"a{2,1}\"\ny = matches(event.t, P)"),
        "line 2: matches: P, the pattern `a{2,1}`: invalid repetition count range, the start must be <= the end, at character 2"
    );
    for pattern in [r"a(?=b)", r"(a)\\1", "*", "[z-a]"] {
        let why = refused(&format!("y = matches(event.t, \"{pattern}\")"));
        assert!(why.starts_with("line 1: matches: the pattern ") && why.contains(", at character "), "{why}");
        assert!(!why.contains('\n'), "{why}");
    }
    let why = refused("y = matches(event.t, \"\\s+\")");
    assert!(why.contains("\\s") && why.contains("\\\\"), "{why}");
    let why = refused("y = matches(event.t, \"\\\\w{1,100}\\\\w{100}\")");
    assert!(why.contains("too large once compiled (the bound is 1 MiB)"), "{why}");
}

#[test]
fn a_group_with_no_name_is_refused_by_capture_alone() {
    let why = refused("x = capture(event.t, \"(?<a>x)(y)\")");
    assert!(why.starts_with("line 1: capture: the pattern has a group with no name"), "{why}");
    assert_eq!(of("capture(event.t, \"(?<a>x)(?:y)\")", json!("xy")), Ok(json!({"a": "x"})));
    assert_eq!(of("matches(event.t, \"(x)(y)\")", json!("xy")), Ok(json!(true)));
}

#[test]
fn capture_refuses_a_pattern_that_names_no_group() {
    let why = "the pattern names no group, and capture gives the groups that it names: write (?<name>…) around what it takes, or ask matches whether it is there";
    assert_eq!(refused("x = capture(event.t, \"[0-9]+\")"), format!("line 1: capture: {why}"));
    assert_eq!(refused("P = \"(?:x)y\"\nd = capture(event.t, P)"), format!("line 2: capture: P, {why}"));
    assert_eq!(of("matches(event.t, \"[0-9]+\")", json!("1")), Ok(json!(true)));
    assert_eq!(of("rewrite(event.t, \"[0-9]+\", \"n\")", json!("1")), Ok(json!("n")));
}

#[test]
fn a_constant_of_a_pattern_is_edited_and_a_wrong_one_refused() {
    let src = "P = \"^a\"\nemit \"vx.o\", matches(event.t, P)\n";
    let edited = set_literal(src, "P", None, &json!("^b")).unwrap();
    assert!(edited.contains("P = \"^b\""), "{edited}");
    let why = set_literal(src, "P", None, &json!("(")).and_then(|edited| parse(&edited).map(drop)).unwrap_err();
    assert!(why.contains("the pattern `(`: unclosed group"), "{why}");
}

#[test]
fn null_gives_null_and_another_kind_fails() {
    for expr in ["matches(event.t, \"a\")", "capture(event.t, \"(?<a>x)\")", "rewrite(event.t, \"a\", \"b\")", "rewrite(event.t, \"a\", event.n)"] {
        assert_eq!(of(expr, Value::Null), Ok(Value::Null), "{expr}");
        let why = of(expr, json!(12)).unwrap_err();
        assert!(why.ends_with("is a number, not a text: str(…) makes one"), "{why}");
    }
    let why = of("rewrite(event.t, \"a\", event.n)", json!("a")).unwrap_err();
    assert_eq!(why, "line 1: rewrite: the replacement is a text, and this one is null");
}

#[test]
fn a_pattern_is_compiled_as_the_file_loads_and_not_as_it_runs() {
    let src = "P = \"a+\"\nn = 0\nfor x in event.list:\n  if matches(x, P):\n    n = n + len(rewrite(x, \"(?<a>a)\", \"$a\"))\n  end\n  y = capture(x, \"(?<a>a)\")\nend\nemit \"vx.o\", n";
    let before = COMPILED.get();
    let prog = parse(src).unwrap();
    assert_eq!(COMPILED.get() - before, 3);
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    for _ in 0..3 {
        run(&prog, &json!({"list": ["a", "aa", "b"]}), &mut engine).unwrap();
    }
    assert_eq!(COMPILED.get() - before, 3);
}

#[test]
fn an_invoked_service_has_its_own_pattern() {
    let dir = std::env::temp_dir().join(format!("vejas-patterns-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("services")).unwrap();
    std::fs::write(dir.join("services/check.vjs"), "P = \"^b\"\nfound = matches(t, P)\n").unwrap();
    let prog = parse("P = \"^a\"\nmine = matches(\"b\", P)\nr = invoke check(t: \"b\")\nemit \"vx.o\", [mine, r.found]").unwrap();
    let mut engine = Engine::live(dir.clone(), "default".into());
    let emits = run(&prog, &json!({}), &mut engine).unwrap().emits;
    assert_eq!(emits[0].1, json!([false, true]));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_search_that_could_take_more_than_a_second_is_not_made() {
    // 6 places with what each byte costs: the bound is at 2796202 bytes
    let spaces = |n: usize| of(r#"matches(event.t, "\\s+")"#, json!("a".repeat(n)));
    assert_eq!(spaces(2_796_202), Ok(json!(false)));
    let why = spaces(2_796_203).unwrap_err();
    assert_eq!(why, "line 1: matches: a search of 2796203 bytes of text with this pattern may take more than a second: search a shorter text, or repeat less in the pattern");
    // a long pattern has a shorter text, and no `catch` takes the refusal
    let src = "try:\n  x = matches(event.t, \"[ab]*a[ab]{400}c\")\ncatch e:\n  x = \"caught\"\nend\nemit \"vx.o\", x";
    assert_eq!(run_of(src, json!({"t": "ab".repeat(10_000)})), Ok(json!(false)));
    assert!(run_of(src, json!({"t": "ab".repeat(30_000)})).unwrap_err().contains("more than a second"));
    // capture and a rewrite that reads its groups carry where each one started
    let groups = format!("(?<a>a){}", (0..16).map(|i| format!("(?<g{i}>)")).collect::<String>());
    let text = json!("b".repeat(300_000));
    assert!(of(&format!("matches(event.t, \"{groups}\")"), text.clone()).is_ok());
    assert!(of(&format!("rewrite(event.t, \"{groups}\", \"x\")"), text.clone()).is_ok());
    assert!(of(&format!("rewrite(event.t, \"{groups}\", \"$a\")"), text.clone()).is_err());
    assert!(of(&format!("capture(event.t, \"{groups}\")"), text).is_err());
}

#[test]
fn the_budget_of_a_run_counts_its_searches() {
    let prog = parse("for x in event.list:\n  y = matches(event.t, \"\\\\s+\")\nend").unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &json!({"list": [1], "t": "a".repeat(100_000)}), &mut engine).unwrap();
    // 100000 bytes, 6 places, 48 bytes walked a unit
    assert!((28_000..29_500).contains(&engine.spent()), "{}", engine.spent());
    let list: Vec<u32> = (0..1000).collect();
    let why = run(&prog, &json!({"list": list, "t": "a".repeat(100_000)}), &mut engine).err().unwrap();
    assert!(why.contains("went past its budget"), "{why}");
}

#[test]
fn a_rewrite_whose_searches_add_up_past_a_second_ends_the_run() {
    // each search reads to the end of the text for the `b` of the first way,
    // and then takes the second
    let why = of(r#"rewrite(event.t, "[^b]*b|a", "c")"#, json!("a".repeat(200_000))).unwrap_err();
    assert_eq!(why, "line 1: rewrite: its searches have taken more than 1 s: a pattern that reads far past each match does that");
}

#[test]
fn what_a_rewrite_builds_has_the_bound_of_a_value() {
    let why = of(&format!("rewrite(event.t, \"a\", \"{}\")", "x".repeat(2000)), json!("a".repeat(10_000))).unwrap_err();
    assert!(why.contains("a value"), "{why}");
}

// ─────────────────────── cases from another implementation ───────────────────

#[test]
fn the_drawn_cases_give_their_answers() {
    let mut wrong = Vec::new();
    let mut count = std::collections::HashMap::new();
    for line in include_str!("pattern_cases.jsonl").lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let (name, args) = (case["fn"].as_str().unwrap(), case["args"].as_array().unwrap());
        // the pattern, and a replacement, are written in the flow
        let written: Vec<String> = args[1..].iter().map(Value::to_string).collect();
        let got = of(&format!("{name}(event.t, {})", written.join(", ")), args[0].clone()).unwrap_or_else(|why| json!(why));
        *count.entry(name.to_string()).or_insert(0) += 1;
        if got != case["want"] {
            wrong.push(format!("{line} gave {got}"));
        }
    }
    let first: Vec<&String> = wrong.iter().take(20).collect();
    assert!(wrong.is_empty(), "{} cases are wrong: {first:#?}", wrong.len());
    assert!(NAMES.iter().all(|name| count.get(*name) >= Some(&200)), "{count:?}");
}

const NAMES: [&str; 3] = ["matches", "capture", "rewrite"];
