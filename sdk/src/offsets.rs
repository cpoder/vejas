//! Offset resume for exec stream sources (ADR-0011/0021).

use crate::{bus, carry, names};

//
// A generic resumption seam for exec stream sources whose remote has an offset
// (Kafka via kcat, above all): the driver reads the last committed offset from a
// KV bucket at (re)start and hands it to the child as `$OFFSET`, and commits each
// record's offset AFTER publishing it to the bus (publish-before-commit, so a
// crash re-consumes from the last committed offset — at-least-once, our model,
// not the remote's opaque consumer-group rebalancing).

/// The offsets bucket, filled with what a release before kept
/// ([`carry`]): an error says why it is not open or not filled yet, and a
/// source starts from no offset then.
pub fn open_offset_store(js: &bus::JetStream) -> Result<bus::Kv, String> {
    let bucket = &names::here().offsets;
    let cannot = |why: String| format!("the offsets cannot be read from {bucket}: {why}");
    let store = js.try_key_value(&bus::KvConfig { bucket: bucket.clone(), history: 1, ..Default::default() }).map_err(cannot)?;
    carry::kv(js, &store, bucket).map_err(cannot)?;
    Ok(store)
}

pub fn offset_get(store: &bus::Kv, key: &str) -> Option<String> {
    store
        .get(key)
        .ok()
        .flatten()
        .map(|b| String::from_utf8_lossy(&b).trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn offset_put(store: &bus::Kv, key: &str, value: &str) {
    let _ = store.put(key, value.as_bytes());
}
