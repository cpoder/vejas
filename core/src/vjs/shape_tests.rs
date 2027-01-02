//! The shape that a flow takes, and its reasons (ADR-0061).

use serde_json::{json, Value};

use super::{check, lines, schema, Dialect, Unfit};
use crate::vjs::model::{self, Of};
use crate::vjs::{self, Expr};

/// The model that a document of JSON writes, its names in the order of their
/// letters.
fn model_of(written: &Value) -> model::Model {
    fn expr(written: &Value) -> Expr {
        match written {
            Value::Object(doc) => Expr::Doc(doc.iter().map(|(k, v)| (k.clone(), expr(v))).collect()),
            Value::Array(items) => Expr::Array(items.iter().map(expr).collect()),
            other => Expr::Lit(other.clone()),
        }
    }
    model::read(&expr(written), Of::Shape).unwrap()
}

fn reasons(model: &Value, value: &Value) -> Vec<String> {
    let (unfit, _) = check(&model_of(model), value, None);
    unfit.map(|unfit| unfit.to_string().split("; ").map(str::to_string).collect()).unwrap_or_default()
}

#[test]
fn a_document_that_has_the_shape_gives_no_reason_and_may_hold_more() {
    let model = json!({
        "id": "string", "total": "number", "qty": "integer", "paid": "boolean",
        "at": "instant", "on": "day", "raw": "any", "note?": "string",
        "address?": {"street": "string"}, "lines": [{"sku": "string", "gift?": "boolean"}],
    });
    let value = json!({
        "id": "a", "total": 1, "qty": 1.0, "paid": false, "at": "2027-01-02T10:15:00+01:00",
        "on": "2027-01-02", "raw": [], "lines": [{"sku": "s"}, {"sku": "t", "gift": null, "more": 1}],
        "extra": {"kept": true},
    });
    assert_eq!(reasons(&model, &value), Vec::<String>::new());
    assert_eq!(reasons(&json!(["string"]), &json!([])), Vec::<String>::new());
}

#[test]
fn every_reason_is_said_at_once_with_its_place_and_no_value() {
    let model = json!({
        "a": "string", "b": "number", "c": "integer", "d": "boolean", "e": "instant", "f": "day",
        "g": "any", "h": {"i": "string"}, "j": ["integer"], "note?": "string",
    });
    let value = json!({
        "a": 7421, "b": "7422", "c": 1.5, "d": "true", "e": "2027-01-02T10:15:00", "f": "02/01/7423",
        "g": null, "h": "7424", "j": [1, "7425", null], "note": 7426,
    });
    assert_eq!(
        reasons(&model, &value),
        [
            "a: a number, and a text is expected",
            "b: a text, and a number is expected",
            "c: a number with a decimal part, and an integer is expected",
            "d: a text, and true or false is expected",
            "e: a text that is none, and an instant, as 2027-01-02T10:15:00Z, is expected",
            "f: a text that is none, and a day, as 2027-01-02, is expected",
            "g: null, and a value is expected",
            "h: a text, and a document is expected",
            "j[1]: a text, and an integer is expected",
            "j[2]: null, and an integer is expected",
            "note: a number, and a text is expected",
        ]
    );
    assert_eq!(reasons(&json!({"a": "string"}), &json!({"a": null})), ["a: null, and a text is expected"]);
    let whole = json!({"a": 5.0, "b": u64::MAX, "c": 1.2345678901234568e22});
    assert_eq!(
        reasons(&json!({"a": "integer", "b": "integer", "c": "integer"}), &whole),
        ["c: a number of more digits than are kept, and an integer is expected"]
    );
    assert_eq!(reasons(&json!({"a": "string"}), &json!({})), ["a: missing"]);
    assert_eq!(reasons(&json!({"a": "string"}), &Value::Null), ["null, and a document is expected"]);
    assert_eq!(reasons(&json!(["string"]), &json!({})), ["a document, and a list is expected"]);
}

#[test]
fn twenty_reasons_are_written_and_the_others_counted() {
    let (unfit, _) = check(&model_of(&json!(["string"])), &json!(vec![1; 23]), None);
    let unfit: Unfit = unfit.unwrap();
    assert_eq!((unfit.problems.len(), unfit.more), (20, 3));
    assert!(unfit.to_string().ends_with("[19]: a number, and a text is expected; and 3 more"), "{unfit}");
}

#[test]
fn a_name_near_a_missing_one_is_given_as_a_hint() {
    let model = json!({"customer": "string", "id": "string"});
    // one letter left out, two changed places, and one that the model has
    for near in ["custmer", "cutsomer", "Customer", "customer_"] {
        let value = json!({near: "x", "id": "1"});
        assert_eq!(reasons(&model, &value), [format!("customer: missing (the document has {near})")]);
    }
    assert_eq!(reasons(&model, &json!({"client": "x", "id": "1"})), ["customer: missing"]);
    // two letters of two are not near
    assert_eq!(reasons(&model, &json!({"customer": "x", "ab": "1"})), ["id: missing"]);
    // a name stays on one line, and is cut
    let long = format!("custo\nme{}", "r".repeat(200));
    let said = reasons(&model, &json!({long: "x", "id": "1"}));
    assert_eq!(said, ["customer: missing"]);
    let said = reasons(&json!({"a\nb": "string"}), &json!({"a\tb": 1}));
    assert_eq!(said, ["a\\nb: missing (the document has a\\tb)"]);
}

#[test]
fn a_masked_value_of_a_record_fits_whatever_is_asked() {
    let model = model_of(&json!({"token": "integer"}));
    let value = json!({"token": crate::record::MASKED});
    assert!(check(&model, &value, Some(crate::record::MASKED)).0.is_none());
    assert!(check(&model, &value, None).0.is_some());
}

/// The bytes walked grow with the document, for the budget of the run.
#[test]
fn a_walk_counts_what_it_looks_at() {
    let model = model_of(&json!(["instant"]));
    let walked = |n: usize| check(&model, &json!(vec!["2027-01-02T10:15:00Z"; n]), None).1;
    assert!(walked(1000) >= 1000 * 20 && walked(1000) > 10 * walked(10));
}

#[test]
fn the_schema_says_what_is_required_and_what_may_be_null() {
    let model = model_of(&json!({
        "id": "string", "at": "instant", "on?": "day", "n?": "integer", "x?": "any",
        "lines?": [{"q": "number", "r": "any"}],
    }));
    let any = json!({"type": ["string", "number", "boolean", "object", "array"]});
    let item = json!({"type": "object", "properties": {"q": {"type": "number"}, "r": any}, "required": ["q", "r"]});
    assert_eq!(
        schema(&model, Dialect::JsonSchema),
        json!({"type": "object", "required": ["at", "id"], "properties": {
            "id": {"type": "string"},
            "at": {"type": "string", "format": "date-time"},
            "on": {"type": ["string", "null"], "format": "date"},
            "n": {"type": ["integer", "null"]},
            "x": {},
            "lines": {"type": ["array", "null"], "items": item},
        }})
    );
    let open = schema(&model, Dialect::OpenApi);
    assert_eq!(open["properties"]["n"], json!({"type": "integer", "nullable": true}));
    assert_eq!(open["properties"]["x"], json!({}));
    assert_eq!(open["properties"]["lines"]["items"]["properties"]["r"], json!({}));
}

/// `EVENT` is read as the flow loads, and what is no model is refused there.
#[test]
fn a_shape_that_is_none_is_refused_at_load_with_its_place() {
    let refused = |src: &str| vjs::parse(src).err().unwrap_or_default();
    for (src, said) in [
        ("EVENT = {a: \"float\"}", "a: write the kind, `string`, `number`, `integer`, `boolean`, `instant`, `day` or `any`"),
        ("EVENT = {a?: \"string\", a: \"string\"}", "a: this name is written twice"),
        ("EVENT = {a: {}}", "a: an empty document names nothing"),
        ("EVENT = \"string\"", "the model of a document or of a list"),
        ("EVENT = 3", "the model of a document or of a list"),
        ("x = 1\nEVENT = {a: x}", "the shape of what the flow takes is a literal"),
        ("EVENT = {a: \"string\"}\nEVENT.b = 1", "written once"),
        ("tool \"t\"\nEVENT = [\"string\"]", "the arguments of a tool are a document"),
        ("api \"POST /a\"\nEVENT = {a: \"string\"}\nAPI_REQUEST = {a: \"string\"}", "API_REQUEST stands beside EVENT"),
        ("x = read_csv(\"\", {a?: \"string\"})", "`name?:` says that a name may be missing"),
        ("M = {a?: \"string\"}\nx = read_xml(\"\", M)", "`name?:` says that a name may be missing"),
        ("x = read_csv(\"\", {a: \"instant\"})", "`instant` is a kind of the shape that a flow takes"),
        ("x = read_csv(\"\", {a: \"float\"})", "write the kind, `string`, `number`, `integer` or `boolean`"),
        ("x = check(event, M)", "a model is written in the flow"),
        ("x = check(event, {a: 1})", "check: the model: a: write the kind"),
    ] {
        let why = refused(src);
        assert!(why.contains(said), "{src}: {why}");
    }
    // quoted, a `?` at the end of a column's name is a character of it, as it was
    assert_eq!(refused("x = read_csv(\"\", {\"done?\": \"boolean\"})"), "");
    // the same in quotes, and no shape for a connector's settings
    for src in ["EVENT = {\"a?\": \"string\"}", "driver \"http-in\"\nEVENT = \"order\""] {
        assert_eq!(refused(src), "", "{src}");
    }
}

fn run(src: &str, event: Value) -> (Result<vjs::Ctx, String>, vjs::Engine) {
    let mut engine = vjs::Engine::live(std::env::temp_dir(), String::new());
    let ran = vjs::run(&vjs::parse(src).unwrap(), &event, &mut engine);
    (ran, engine)
}

#[test]
fn a_run_is_refused_at_its_head_and_no_later_delivery_changes_it() {
    let src = "EVENT = {id: \"string\", qty: \"integer\"}\nemit \"vx.o\", {id: id}\n";
    let (ran, mut engine) = run(src, json!({"qty": "7421"}));
    let why = ran.err().unwrap();
    assert_eq!(why, "what came is not what this flow takes: id: missing; qty: a text, and an integer is expected");
    assert!(engine.take_failure().is_some_and(|f| !f.retry && !f.holds()));
    assert_eq!(engine.take_unfit().unwrap().problems.len(), 2);
    let (ran, mut engine) = run(src, json!({"id": "a", "qty": 2, "more": 1}));
    assert_eq!(ran.unwrap().emits.len(), 1);
    assert!(engine.take_unfit().is_none() && engine.take_failure().is_none());
}

#[test]
fn what_is_not_json_is_given_unchecked_to_a_flow_that_reads_it() {
    let src = "EVENT = {id: \"string\"}\nif unreadable:\n  emit \"vx.bad\", {why: unreadable.error}\nend\n";
    let unread = json!({"unreadable": {"error": "e", "text": "x", "base64": null}});
    assert_eq!(run(src, unread.clone()).0.unwrap().emits.len(), 1);
    // a flow that does not read `unreadable` is never given one
    assert!(run("EVENT = {id: \"string\"}", unread.clone()).0.is_err());
    // a message that is JSON and has that form is checked where that is known
    let mut engine = vjs::Engine::live(std::env::temp_dir(), String::new());
    engine.not_json(false);
    assert!(vjs::run(&vjs::parse(src).unwrap(), &unread, &mut engine).is_err());
    assert!(run(src, json!({"unreadable": {"error": "e"}})).0.is_err());
}

#[test]
fn check_gives_the_value_as_it_is_or_a_failure_that_a_catch_takes() {
    let src = "ORDER = {id: \"string\", lines: [{qty: \"integer\"}]}\n\
               o = check(event.order, ORDER)\n\
               emit \"vx.o\", o\n\
               try:\n  x = check(event.bad, [\"string\"])\ncatch e:\n  emit \"vx.e\", {why: e.error}\nend\n";
    let order = json!({"id": "a", "lines": [{"qty": 1}], "kept": true});
    let ctx = run(src, json!({"order": order, "bad": ["x", 7421]})).0.unwrap();
    assert_eq!(ctx.emits[0].1, order);
    let why = ctx.emits[1].1["why"].as_str().unwrap();
    assert_eq!(why, "line 5: check: [1]: a number, and a text is expected");
    // not caught, it is an error of the run as any other: delivered again
    let (ran, mut engine) = run(src, json!({"order": {}}));
    assert_eq!(ran.err().unwrap(), "line 2: check: id: missing; lines: missing");
    assert!(engine.take_failure().is_none() && engine.take_unfit().is_none());
}

/// What the panel shows of a shape.
#[test]
fn the_names_of_a_shape_are_a_line_each() {
    let model = model_of(&json!({"a?": {"b": "day"}, "l": [{"q?": "integer"}], "t": ["string"]}));
    let said: Vec<String> = lines(&model).iter().map(|l| format!("{} {} {}", l.name, l.kind, l.optional)).collect();
    assert_eq!(said, ["a document true", "a.b day false", "l list false", "l[].q integer true", "t list false", "t[] text false"]);
}

fn refused(src: &str) -> String {
    vjs::parse(src).err().unwrap_or_default()
}

/// `name?:` is read where a model is written, and nowhere else: a key sent
/// with its `?` is written in quotes.
#[test]
fn a_name_that_may_be_missing_is_written_in_a_model_alone() {
    const SAID: &str = "says that a name may be missing, which only a model says (EVENT, API_RESPONSE, check)";
    for (src, line) in [
        ("emit \"vx.o\", {note?: 1}", 1),
        ("x = 1\nd = {a: {note ?: x}}", 2),
        ("D = {note?: 1}\nemit \"vx.o\", D", 1),
        ("d = f\"{ {note?: 1} }\"", 1),
        ("API_REQUEST = {note?: \"string\"}", 1),
        ("driver \"http-in\"\nEVENT = {note?: \"string\"}", 2),
        ("x = check({note?: 1}, {note: \"integer\"})", 1),
        ("M = {note?: \"string\"}\nemit \"vx.o\", M", 1),
    ] {
        let why = refused(src);
        assert_eq!(why, format!("line {line}: `note?:` {SAID}"), "{src}");
    }
    for src in [
        "EVENT = {a?: \"string\", b: {c ?: \"any\"}}",
        "api \"POST /a\"\nAPI_RESPONSE = {at?: \"instant\"}\nrespond 200, {}",
        "x = check(event, {a?: \"string\"})",
        "x = f\"{check(event, {a?: \"string\"})}\"",
        "M = {a?: \"string\"}\nx = check(event, M)",
        "x = check(event, M)\nM = [{a?: \"string\"}]",
        "emit \"vx.o\", {\"note?\": 1}",
    ] {
        assert_eq!(refused(src), "", "{src}");
    }
}

/// A `?` that no `:` follows is a character the language does not have.
#[test]
fn any_other_question_mark_is_no_character_of_the_language() {
    for src in ["a ? b : c", "x = 1 ?", "x = d? .a"] {
        let why = refused(src);
        assert!(why.contains("unexpected character '?'"), "{src}: {why}");
    }
    assert_eq!(refused("d = {a: 1}\nx = d?.a ?? 2"), "");
}

#[test]
fn a_get_has_no_body_to_give_a_shape() {
    assert_eq!(refused("api \"GET /a\"\nEVENT = {a: \"string\"}"), "line 2: EVENT is the shape of a body, and a GET has none");
    assert_eq!(refused("api \"DELETE /a\"\nEVENT = {a: \"string\"}"), "");
}

#[test]
fn a_constant_event_of_another_use_is_told_to_take_another_name() {
    for src in [
        "EVENT = \"push\"",
        "EVENT = 3",
        "EVENT = {a: \"string\"}\nEVENT = {a: \"string\"}",
        "x = \"a\"\nEVENT = x",
        "EVENT = {a: \"string\"}\nEVENT.b = 1",
    ] {
        let why = refused(src);
        assert!(why.ends_with("; a constant of another use takes another name"), "{src}: {why}");
    }
}

/// A service of statements checks what it is passed before its first one.
#[test]
fn a_service_checks_its_arguments_and_the_failure_is_caught_as_any_other() {
    let root = std::env::temp_dir().join(format!("vejas-shape-service-{}", std::process::id()));
    std::fs::create_dir_all(root.join("services")).unwrap();
    std::fs::write(root.join("services/price.vjs"), "EVENT = {qty: \"integer\"}\ncost = qty * 2\n").unwrap();
    let src = "try:\n  invoke price(qty: event.qty)\ncatch e:\n  emit \"vx.e\", {why: e.error}\nend\n\
               invoke price(qty: event.then)\nemit \"vx.o\", {cost: cost}\n";
    let run = |event: Value| {
        let mut engine = vjs::Engine::live(root.clone(), "default".into());
        let ran = vjs::run(&vjs::parse(src).unwrap(), &event, &mut engine);
        (ran, engine)
    };
    let (ran, mut engine) = run(json!({"qty": "7421", "then": 4}));
    let ctx = ran.unwrap();
    assert_eq!(ctx.emits[0].1, json!({"why": "invoke price: qty: a text, and an integer is expected"}));
    assert_eq!(ctx.emits[1].1, json!({"cost": 8}));
    assert!(engine.take_unfit().is_none());
    // not caught, delivered again as any error of a run
    let (ran, mut engine) = run(json!({"qty": 1}));
    assert_eq!(ran.err().unwrap(), "invoke price: qty: null, and an integer is expected");
    assert!(engine.take_failure().is_none() && engine.take_unfit().is_none());
    std::fs::remove_dir_all(&root).unwrap();
}

/// A name that the masks know: no value is written. The letter and the log
/// hide what follows the name and its colon, as they do of any text; the
/// answer to a caller holds each reason apart, with its place.
#[test]
fn a_reason_about_a_name_that_the_masks_know_holds_no_value() {
    for (event, reason) in [
        (json!({}), "missing"),
        (json!({"password": 7421, "api_key": ["s3cr3t-7421"]}), "a number, and a text is expected"),
    ] {
        let (ran, mut engine) = run("EVENT = {password: \"string\", api_key: \"string\"}", event);
        let why = ran.err().unwrap();
        let letter = engine.take_failure().unwrap().error;
        let unfit = engine.take_unfit().unwrap();
        let log = crate::record::shown().error(&why);
        let answer = crate::api::not_taken(Some(&unfit));
        for said in [&why, &letter, &log] {
            // the mask stands for the rest of the line; how it is written is the
            // masks' affair, which other tests of this program add secrets to
            assert!(said.starts_with("what came is not what this flow takes: password: "), "{said}");
            assert!(!said.contains("expected") && !said.contains("api_key"), "{said}");
        }
        assert!(answer.contains(r#""at":"password""#) && answer.contains(reason), "{answer}");
        assert!(!format!("{why}{letter}{log}{answer}").contains("7421"));
    }
}

/// A run that is shown takes recorded messages, whose secrets are masked: the
/// mask fits there, and in a run that is made it is a text like another.
#[test]
fn a_run_that_is_shown_takes_what_a_record_masked() {
    let prog = vjs::parse("EVENT = {id: \"integer\", o: \"any\"}\nx = check(o, {n: \"integer\"})\n").unwrap();
    let event = json!({"id": crate::record::MASKED, "o": {"n": crate::record::MASKED}});
    let mut shown = vjs::Engine::shadow(std::env::temp_dir(), String::new());
    assert!(vjs::run(&prog, &event, &mut shown).is_ok());
    let mut live = vjs::Engine::live(std::env::temp_dir(), String::new());
    assert!(vjs::run(&prog, &event, &mut live).is_err());
}

/// Nothing of the flow runs on what has not its shape, in a run and in the
/// run of a tool that acts: the reasons are the shape's, not those of a
/// first statement that could not take the value.
#[test]
fn no_statement_runs_before_the_check() {
    let prog = vjs::parse("EVENT = {qty: \"integer\"}\nx = qty * 2\n").unwrap();
    let why = "what came is not what this flow takes: qty: a text, and an integer is expected";
    let event = json!({"qty": "a"});
    let mut engine = vjs::Engine::live(std::env::temp_dir(), String::new());
    assert_eq!(vjs::run(&prog, &event, &mut engine).err().unwrap(), why);
    let mut engine = vjs::Engine::live(std::env::temp_dir(), String::new());
    let (_, ran) = vjs::tape::run_acting(&prog, &event, Default::default(), &mut engine);
    assert_eq!(ran.err().unwrap(), why);
}
