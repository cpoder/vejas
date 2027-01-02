//! What the source reads of its manifest and of a row, without a database.

use serde_json::json;

use super::*;
use crate::connectors::Config;

fn config(given: Value) -> Result<Config, String> {
    let mut all = json!({
        "URL": "postgres://127.0.0.1:5432/shop", "USERNAME": "vejas", "TLS": false,
        "SQL": "delete from outbox returning id, kind, at", "SUBJECT": "orders",
    });
    all.as_object_mut().unwrap().extend(given.as_object().unwrap().clone());
    vejas_connector::settings::read("sql-poll", &SQL_POLL, all.as_object().unwrap().clone(), &Default::default())
}

fn ctx(given: Value) -> Ctx {
    Ctx {
        name: "connector:orders".into(),
        place: "connector:orders".into(),
        nats_url: String::new(),
        stream: String::new(),
        subj_root: "vx".into(),
        config: config(given).unwrap(),
        running: Default::default(),
        host: crate::connectors::host(),
        acts: Default::default(),
        health: None,
        durable_as: None,
        load: vejas_connector::durable::Load::now(),
    }
}

const INT8: u32 = 20;
const TEXT: u32 = 25;
const TIMESTAMPTZ: u32 = 1184;

fn columns() -> Vec<Column> {
    let named = |(name, oid): (&str, u32)| Column { name: name.into(), oid, of: (0, 0) };
    [("id", INT8), ("kind", TEXT), ("at", TIMESTAMPTZ)].map(named).into()
}

#[test]
fn a_manifest_that_is_refused_says_why() {
    for (given, why) in [
        (json!({"SQL": "delete from outbox where id = {id} returning id"}), "SQL names a value, {id}: a source is given none"),
        (json!({"SQL": "commit"}), "SQL: "),
        (json!({"URL": "mysql://db/shop"}), "URL "),
        (json!({"CA": "/etc/ca.pem"}), "CA "),
    ] {
        let why_not = Source::of(&ctx(given.clone())).err().unwrap();
        assert!(why_not.starts_with(why), "{given}: {why_not}");
    }
    for (given, why) in [
        (json!({"SQL": ["delete from outbox returning id"]}), "SQL is a text, not a list"),
        (json!({"ROWS_MAX": 10_001}), "ROWS_MAX is a whole number, 1 to 10000, not 10001"),
        (json!({"INTERVAL_SECS": 0}), "INTERVAL_SECS is a whole number, 1 to 31536000, not 0"),
        (json!({"SUBJECT": null}), "SUBJECT is needed: where each row is published"),
        (json!({"ONCE": "done"}), "ONCE is no setting of sql-poll"),
    ] {
        let why_not = config(given.clone()).err().unwrap();
        assert!(why_not.starts_with(why), "{given}: {why_not}");
    }
    // as a file is written
    assert!(written("SQL", &json!("delete from outbox where id = {id} returning id")).is_err());
    assert!(written("URL", &json!("http://db/shop")).is_err());
    assert_eq!(written("SQL", &json!("delete from outbox returning id, kind")), Ok(()));
}

#[test]
fn a_statement_gives_columns_and_those_that_the_manifest_names() {
    let fits = |given: Value, columns: &[Column]| Source::of(&ctx(given)).unwrap().fits(columns);
    assert_eq!(fits(json!({"KEY_FIELD": "kind", "TIME_FIELD": "at"}), &columns()), Ok(()));
    let none = fits(json!({}), &[]).unwrap_err();
    assert!(none.starts_with("SQL gives no column") && none.contains("`returning`"), "{none}");
    for setting in ["KEY_FIELD", "TIME_FIELD"] {
        let why = fits(json!({setting: "Kind"}), &columns()).unwrap_err();
        assert_eq!(why, format!("{setting}: SQL gives no column \"Kind\", it gives id, kind, at"));
    }
}

#[test]
fn a_row_is_a_message_with_its_key_and_its_time() {
    let message = |given: Value, row: [Option<&str>; 3]| {
        let ctx = ctx(given);
        Source::of(&ctx).unwrap().message(&columns(), row.map(|text| text.map(str::to_string)).into(), &[], &[])
    };
    let row = [Some("9007199254740993"), Some("new"), Some("2027-01-01 11:00:00.5+01")];
    let plain = message(json!({}), row);
    assert_eq!(plain.payload, r#"{"at":"2027-01-01T11:00:00.500+01:00","id":9007199254740993,"kind":"new"}"#);
    assert_eq!((plain.envelope, plain.said, plain.not_sent), (Envelope::default(), None, vec![]));

    let long = "x".repeat(MAX_BYTES + 1);
    for (field, kind, key, not_sent) in [
        ("kind", Some("new"), Some("new"), None),
        ("id", None, Some("9007199254740993"), None),
        ("kind", None, None, None),
        ("kind", Some("a\nb"), None, Some("key (a line break)")),
        ("kind", Some(&long[..]), None, Some("key (16385 bytes, past 16384)")),
    ] {
        let message = message(json!({"KEY_FIELD": field}), [row[0], kind, row[2]]);
        assert_eq!(message.envelope.key.as_deref(), key, "{field}");
        assert_eq!(message.not_sent, Vec::from_iter(not_sent.map(str::to_string)), "{field}");
    }
    let timed = message(json!({"TIME_FIELD": "at"}), row);
    assert_eq!((timed.envelope.time, timed.envelope.time_from_field, timed.said), (Some(1_798_797_600_500), true, None));
}

/// A mark that the take sets is in the message, and not in what its row is
/// known by. Another time is.
#[test]
fn a_row_is_known_without_the_time_of_its_take() {
    let ctx = ctx(json!({}));
    let source = Source::of(&ctx).unwrap();
    let message = |at: Option<&str>, times: [&str; 2]| {
        let row = [Some("1"), Some("new"), at].map(|text| text.map(str::to_string));
        source.message(&columns(), row.into(), &times.map(str::to_string), &[])
    };
    let (one, two) = ("2027-01-01 11:00:00.5+01", "2027-01-01 11:00:07+01");
    let (first, second) = (message(Some(one), [one, "x"]), message(Some(two), ["x", two]));
    assert!(first.payload != second.payload && first.known_by == second.known_by, "{:?}", first.known_by);
    let others = [message(Some(one), [two, two]), message(Some(two), [one, one]), message(None, [one, one])];
    for other in &others {
        assert!(other.known_by == other.payload && other.known_by != first.known_by, "{:?}", other.known_by);
    }
}

#[test]
fn what_a_column_gives_for_a_time() {
    for (value, time, said) in [
        (json!("2027-01-01T10:00:00Z"), Some(1_798_797_600_000), None),
        (json!(1_798_797_600_000_i64), Some(1_798_797_600_000), None),
        (json!(1_798_797_600), Some(1_798_797_600), Some("at 1798797600 read as milliseconds: 1970-01-21T19:39:57.600Z")),
        // without its offset, before 1970, and what is no time
        (json!("2027-01-01T10:00:00"), None, Some("at holds no time")),
        (json!("1969-12-31T23:59:59Z"), None, Some("at holds no time")),
        (json!(-1), None, Some("at holds no time")),
        (json!(1.5), None, Some("at holds no time")),
        (Value::Null, None, Some("at holds no time")),
        (json!({"at": 1}), None, Some("at holds no time")),
    ] {
        assert_eq!(time_of("at", &value), (time, said.map(str::to_string)), "{value}");
    }
}
