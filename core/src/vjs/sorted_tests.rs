//! What `sort` takes and refuses, then drawn cases whose answers come from
//! another implementation (`sort_cases.jsonl`, by Python's `sorted`).

use super::*;
use serde_json::{json, Value};

/// What `expr` gives of `event.l`.
fn of(expr: &str, list: Value) -> Result<Value, String> {
    let prog = parse(&format!("emit \"vx.o\", {{v: {expr}}}"))?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &json!({ "l": list }), &mut engine).map(|c| c.emits.last().map_or(Value::Null, |(_, v)| v["v"].clone()))
}

#[test]
fn items_that_are_equal_keep_their_order_both_ways() {
    let list = json!([{"n": 2, "id": "a"}, {"n": 1, "id": "b"}, {"n": 2.0, "id": "c"}, {"n": 1, "id": "d"}]);
    let ids = |way: &str| of(&format!("sort(event.l, \"n\"{way}).id"), list.clone()).unwrap();
    assert_eq!(ids(""), json!(["b", "d", "a", "c"]));
    assert_eq!(ids(", \"down\""), json!(["a", "c", "b", "d"]));
}

#[test]
fn a_list_is_sorted_by_itself_and_stays_as_it_was() {
    assert_eq!(of("[sort(event.l), event.l]", json!([3, 1, 2])), Ok(json!([[1, 2, 3], [3, 1, 2]])));
    assert_eq!(of("sort(event.l)", json!(["10", "9", "a", "Z"])), Ok(json!(["10", "9", "Z", "a"])));
    assert_eq!(of("sort(event.l, \"\", \"down\")", json!([1, 3, 2])), Ok(json!([3, 2, 1])));
    assert_eq!(of("sort(event.l)", json!([])), Ok(json!([])));
    assert_eq!(of("sort(event.l, \"x\")", Value::Null), Ok(Value::Null));
}

#[test]
fn what_cannot_be_ordered_fails_and_names_the_item() {
    for (call, list, want) in [
        ("sort(event.l, \"total\")", json!([{"total": 1}, {"total": 2}, {}]), "item 3 has no total"),
        ("sort(event.l, \"total\")", json!([{"total": 1}, {"total": null}]), "item 2 has no total"),
        ("sort(event.l, \"a.b\")", json!([{"a": {}}]), "item 1 has no a.b"),
        ("sort(event.l, \"a.b\")", json!([{"a": 1}]), "item 1 is no document, and has no a.b"),
        ("sort(event.l, \"total\")", json!([{"total": 1}, {"total": 2}, {"total": "3"}]), "the total of item 3 is a text, and that of item 1 is a number"),
        ("sort(event.l)", json!(["a", 1]), "item 2 is a number, and item 1 is a text"),
        ("sort(event.l)", json!([1, null]), "item 2 is null"),
        ("sort(event.l)", json!([true]), "item 1 is no number and no text"),
        ("sort(event.l, \"a\")", json!([{"a": [1]}]), "the a of item 1 is no number and no text"),
    ] {
        assert_eq!(of(call, list).unwrap_err(), format!("line 1: {call}: {want}"), "{call}");
    }
}

#[test]
fn a_path_and_a_direction_are_read_as_they_are_written() {
    for (call, want) in [
        ("sort(event.l, event.x)", "sort: the path is a text, and this one is null"),
        ("sort(event.l, \"a\", event.x)", "sort: the direction is a text, and this one is null"),
        ("sort(event.l, \"a\", \"DOWN\")", "sort: the direction is \"up\" or \"down\", not `DOWN`"),
        ("sort(event.l, \"a..b\")", "sort: `a..b` is no path: names with a dot between them, as \"customer.name\""),
    ] {
        assert_eq!(of(call, json!([])).unwrap_err(), format!("line 1: {want}"), "{call}");
    }
    assert_eq!(of("sort(event.l)", json!("ba")).unwrap_err(), "line 1: sort: a text of 2 characters is not a list");
}

#[test]
fn a_run_counts_its_comparisons() {
    let prog = parse("x = sort(event.l)").unwrap();
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let list: Vec<u32> = (0..100_000).rev().collect();
    run(&prog, &json!({ "l": list }), &mut engine).unwrap();
    // 100000 items, 32 bytes, 17 halvings: more than 50000 KiB
    assert!(engine.spent() > 50_000, "{}", engine.spent());
}

// ─────────────────────── cases from another implementation ───────────────────

#[test]
fn the_drawn_cases_give_their_answers() {
    let mut wrong = Vec::new();
    let mut count = 0;
    for line in include_str!("sort_cases.jsonl").lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let written: String = case["args"].as_array().unwrap().iter().map(|a| format!(", {a}")).collect();
        let got = of(&format!("sort(event.l{written})"), case["items"].clone()).unwrap_or_else(|why| json!(why));
        count += 1;
        // 2 and 2.0 are equal and not the same: the text tells them apart
        if got.to_string() != case["want"].to_string() {
            wrong.push(format!("{line} gave {got}"));
        }
    }
    let first: Vec<&String> = wrong.iter().take(20).collect();
    assert!(count >= 200 && wrong.is_empty(), "{} of {count} cases are wrong: {first:#?}", wrong.len());
}
