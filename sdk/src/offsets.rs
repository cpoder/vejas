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

/// The offset a key holds, None when it holds none. A read that fails is an
/// error: it says nothing of where to start.
pub fn offset_get(store: &bus::Kv, key: &str) -> Result<Option<String>, String> {
    let kept = store.get(key).map_err(|e| format!("the offset {key} cannot be read: {e}"))?;
    Ok(kept.and_then(|b| as_given(&String::from_utf8_lossy(&b))))
}

/// A stored offset as its source is given it: a text as it is, spaces and all;
/// a whole number without those around it; none when there is nothing but
/// spaces.
fn as_given(stored: &str) -> Option<String> {
    let bare = stored.trim();
    if bare.is_empty() {
        return None;
    }
    Some(if bare.parse::<i128>().is_ok() { bare } else { stored }.to_string())
}

/// Store an offset. An error means the bus may not hold it.
pub fn offset_put(store: &bus::Kv, key: &str, value: &str) -> Result<(), String> {
    store.put(key, value.as_bytes()).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::as_given;

    #[test]
    fn a_text_offset_keeps_its_spaces_and_a_number_loses_those_around_it() {
        let given = |stored| as_given(stored);
        assert_eq!(given("c1 "), Some("c1 ".into()));
        assert_eq!(given(" 2026-12-25 01:00 "), Some(" 2026-12-25 01:00 ".into()));
        assert_eq!(given("42\n"), Some("42".into()));
        assert_eq!(given(" \n"), None);
    }
}
