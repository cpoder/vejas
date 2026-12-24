//! Offset resume for exec stream sources (ADR-0011/0021).

use crate::{bus, carry, names};

//
// A generic resumption seam for exec stream sources whose remote has an offset
// (Kafka via kcat, above all): the driver reads the last committed offset from a
// KV bucket at (re)start and hands it to the child as `$OFFSET`, and commits each
// record's offset AFTER publishing it to the bus (publish-before-commit, so a
// crash re-consumes from the last committed offset — at-least-once, our model,
// not the remote's opaque consumer-group rebalancing).

pub fn open_offset_store(js: &bus::JetStream) -> Option<bus::Kv> {
    let bucket = &names::here().offsets;
    let store = js.key_value(&bus::KvConfig { bucket: bucket.clone(), history: 1, ..Default::default() })?;
    match carry::kv(js, &store, bucket) {
        Ok(()) => Some(store),
        Err(why) => {
            eprintln!("[vejas] {bucket} is not filled yet: {why}");
            None
        }
    }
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
