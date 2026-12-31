//! The promote audit trail (ADR-0018).

use serde_json::{json, Value};
use vejas_connector::dlq::dlq_unit_token;
use vejas_connector::envelope::Envelope;
use vejas_connector::names::{self, Record};
use vejas_connector::pull::hydrate_recent;

use crate::bus;
use crate::record::{self, MASKED};

// Generous: the audit trail must not evict on churn. The oldest-discard cap is a
// last-resort safety bound (a full audit stream is itself an operator signal),
// never a routine truncation — like the DLQ, on its own sibling root so no
// `max_age` on the hot stream can touch it.
pub const AUDIT_MAX_MSGS: i64 = 1_000_000;

pub fn ensure_audit_stream(js: &bus::JetStream) {
    let Ok(name) = names::stream_of(js, Record::Audit) else { return };
    let _ = js.add_stream(&bus::StreamConfig {
        name: name.to_string(),
        subjects: vec![format!("{}.>", names::here().audit_root)],
        max_msgs: AUDIT_MAX_MSGS,
        discard: bus::Discard::Old,
        ..Default::default()
    });
}

/// The fields of a proposal's record that are texts, or hold some.
const TEXTS: [&str; 6] = ["why", "refused", "reason", "applied", "error", "resolved"];

/// The record as the stream keeps it, through the masks: `before` and `after`,
/// by the name of the literal and of its entry, by a pair of its table that
/// names a credential (`pair`, which is not kept), by a table's own keys and by
/// the values the masks know, and the texts of a proposal. `masked` names
/// which of `before` and `after` are not kept as they were.
pub(crate) fn masked(record: &Value) -> Value {
    let mut kept = record.clone();
    let Some(fields) = kept.as_object_mut() else { return kept };
    let shown = record::shown();
    let named = fields.remove("pair") == Some(Value::Bool(true))
        || fields.get("name").and_then(Value::as_str).is_some_and(record::key_hides)
        || fields.get("key").and_then(Value::as_str).is_some_and(record::path_hides);
    let mut masked = Vec::new();
    for field in ["before", "after"] {
        let Some(value) = fields.get_mut(field) else { continue };
        let hidden = if named && !value.is_null() { json!(MASKED) } else { shown.json(value) };
        if !reads_the_same(value, &hidden) {
            *value = hidden;
            masked.push(field);
        }
    }
    if !masked.is_empty() {
        fields.insert("masked".into(), json!(masked));
    }
    for field in TEXTS {
        match fields.get_mut(field) {
            Some(Value::String(text)) => *text = shown.text(text, false),
            Some(value) => *value = shown.json(value),
            None => {}
        }
    }
    kept
}

/// Whether the masks left `value` as it was. They write a string that is a
/// JSON document anew, so two such strings are compared as documents, and by
/// the masks' marks, since a document keeps one of two entries of a key. One
/// that is JSON left open is written anew too: two texts that do not read
/// are compared without their white space.
pub(crate) fn reads_the_same(value: &Value, shown: &Value) -> bool {
    match (value, shown) {
        (Value::String(a), Value::String(b)) if a != b => {
            let marks = |s: &str| s.matches(MASKED).count() + s.matches("<secret>").count();
            let read = |s: &str| serde_json::from_str::<Value>(s).ok();
            let same = match (read(a), read(b)) {
                (Some(a), Some(b)) => a == b,
                (None, None) => a.split_whitespace().collect::<String>() == b.split_whitespace().collect::<String>(),
                _ => false,
            };
            marks(a) == marks(b) && same
        }
        (Value::Array(a), Value::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| reads_the_same(a, b)),
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, a)| b.get(k).is_some_and(|b| reads_the_same(a, b)))
        }
        _ => value == shown,
    }
}

/// Append one promote record to the audit stream, through the masks
/// (`masked`). `record` carries file, name,
/// key, before, after, actor, ts. Publish-confirmed (JetStream stores it) so the
/// caller can trust the trail; the live-promote path logs but does not fail the
/// promote if this errors (git remains the trail for committed changes).
pub fn to_audit(
    js: &bus::JetStream,
    unit: &str,
    record: &serde_json::Value,
) -> Result<(), String> {
    ensure_audit_stream(js);
    let body = serde_json::to_vec(&masked(record)).map_err(|e| e.to_string())?;
    let subject = format!("{}.{}", names::here().audit_root, dlq_unit_token(unit));
    js.publish(&subject, body).map(|_| ()).map_err(|e| e.to_string())
}

/// `to_audit`, the record known by `id`: sent again, by who had no answer or
/// by another instance, it is stored once. The stream knows an id for two
/// minutes, its server's own window.
pub fn to_audit_as(js: &bus::JetStream, unit: &str, record: &Value, id: &str) -> Result<(), String> {
    ensure_audit_stream(js);
    let body = serde_json::to_vec(&masked(record)).map_err(|e| e.to_string())?;
    let subject = format!("{}.{}", names::here().audit_root, dlq_unit_token(unit));
    let known = Envelope { id: Some(id.to_string()), ..Default::default() };
    js.publish_carrying(&subject, body, &known).map(|_| ()).map_err(|refused| refused.error)
}

/// Recent audit records for a unit, oldest last (read-only, ephemeral consumer).
pub fn audit_recent(
    js: &bus::JetStream,
    unit: &str,
    n: usize,
) -> Result<Vec<serde_json::Value>, String> {
    let stream = names::stream_of(js, Record::Audit)?;
    let mut records = Vec::new();
    for filter in names::here().filters(Record::Audit) {
        let subject = filter.replace('>', &dlq_unit_token(unit));
        records.extend(hydrate_recent(js, stream, &subject, n)?);
    }
    records.sort_by_key(|(seq, ..)| *seq);
    let older = records.len().saturating_sub(n);
    Ok(records.into_iter().skip(older).map(|(_, _, v)| v).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_that_reads_as_a_credential_is_not_kept() {
        for (name, key, value, kept) in [
            ("API_KEY", "-", json!("kv-1"), json!(MASKED)),
            ("AUTH", "apiKey", json!("kv-2"), json!(MASKED)),
            ("SINK", "auth.password", json!("kv-3"), json!(MASKED)),
            ("TOKEN", "-", json!(7), json!(MASKED)),
            ("SINK", "-", json!({"url": "http://h/", "password": "kv-4"}), json!({"url": "http://h/", "password": MASKED})),
            ("SINK", "url", json!("postgres://ann:kv-5@db/x"), json!(format!("postgres://ann:{MASKED}@db/x"))),
        ] {
            let record = json!({"name": name, "key": key, "before": value, "after": value});
            let shown = masked(&record);
            assert_eq!((&shown["before"], &shown["after"]), (&kept, &kept), "{name} {key}");
            assert_eq!(shown["masked"], json!(["before", "after"]), "{name} {key}");
        }
        // only what was masked is named
        // the value of a pair that names a credential, promoted alone
        let record = json!({"name": "ROW", "key": "value", "before": "kv-7", "after": "kv-8", "pair": true});
        let shown = masked(&record);
        assert_eq!((&shown["before"], &shown["after"], shown.get("pair")), (&json!(MASKED), &json!(MASKED), None));
        let record = json!({"name": "ROW", "key": "value", "before": "kv-7", "after": "kv-8", "pair": false});
        assert_eq!((&masked(&record)["before"], masked(&record).get("pair")), (&json!("kv-7"), None));
        let record = json!({"name": "LEVEL", "key": "-", "before": 7, "after": {"token": "kv-6"}});
        assert_eq!(masked(&record)["masked"], json!(["after"]));
    }

    #[test]
    fn any_other_record_is_kept_as_it_is() {
        for value in [
            Value::Null,
            json!(5432),
            json!(1.5),
            json!("P1"),
            json!(["P1", {"sku": "a", "max_tokens": 5}]),
            json!(r#"{ "level" : 1, "tags": [ "a" ] }"#),
            json!(r#"{ "rows": [ "#),
            json!("[ 1, 2, "),
        ] {
            let record = json!({"ts": 1, "actor": "panel", "name": "LEVEL", "key": "-", "before": value, "after": value});
            assert_eq!(masked(&record), record, "{value}");
        }
        // a name that reads as a credential's had no value before
        let record = json!({"name": "API_KEY", "key": "-", "before": null, "after": null});
        assert_eq!(masked(&record), record);
    }

    #[test]
    fn the_texts_of_a_proposal_go_through_the_masks() {
        let record = json!({
            "kind": "proposal-failed",
            "reason": "the key <secret> is refused: password=kv-7",
            "error": "401 for postgres://ann:kv-8@db/x",
            "applied": {"ok": true, "error": "token=kv-9"},
        });
        let kept = masked(&record).to_string();
        assert!(!kept.contains("kv-"), "{kept}");
        assert!(kept.contains("the key <secret> is refused: password=<masked>"), "{kept}");
        assert!(!kept.contains("\"masked\""), "{kept}");
    }
}
