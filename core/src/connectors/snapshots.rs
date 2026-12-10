//! Detect snapshots: a detect unit's state, kept in an object store.

use serde_json::Value;

use crate::bus;

pub const DETECT_STATE_BUCKET: &str = "VEJAS_DETECT_STATE";

/// A detect unit's snapshot as stored: which program it belongs to (the hash
/// of its source), the stream sequence it stands for — everything up to it is
/// in the state, everything after it replays on restart — when it was taken,
/// and the engine's bytes.
pub struct Snapshot {
    pub version: String,
    pub seq: u64,
    pub taken_at: u64,
    /// The bus stream `seq` is a sequence of, as the server tells one stream
    /// from another of the same name: when it made it, in nanoseconds since
    /// 1970 (`bus::StreamState::created`). None in a snapshot taken before
    /// snapshots said it, and in one of a unit that reads no stream.
    pub stream_created: Option<i64>,
    pub state: Vec<u8>,
}

/// The object store the detect units keep their snapshots in: the latest of
/// each unit, under the object of the lease term that took it
/// ([`snapshot_object`]). Create-or-open, like every bucket in this repo.
pub fn open_state_store(js: &bus::JetStream) -> Option<bus::Objects> {
    js.object_store(DETECT_STATE_BUCKET)
}

/// The object a unit keeps its snapshots under while it holds the lease
/// `term`: its name, `/` and the term (`detect:seq/41`); its name alone when
/// it runs unleased, as every snapshot before leases was kept. A unit's name
/// is made of a package's directory and a file's stem, and holds no `/`.
///
/// A holder that stalled past its lease can still store a snapshot once it
/// wakes: under its own term's object, never under the next holder's. The
/// next start restores the snapshot of the highest term ([`snapshot_latest`]),
/// so such a late one is restored only when no later holder stored one yet.
/// It then stands for what that holder fed and acked, which is all in it,
/// and the start replays what came after: a late snapshot can make a start
/// replay what a later holder had already fed, never skip a message.
pub fn snapshot_object(unit: &str, term: Option<u64>) -> String {
    match term {
        Some(term) => format!("{unit}/{term}"),
        None => unit.to_string(),
    }
}

/// The term of `object` when it is one of `unit`'s snapshots: 0 for the
/// object of its name alone, kept unleased.
fn term_of(unit: &str, object: &str) -> Option<u64> {
    if object == unit {
        return Some(0);
    }
    let term = object.strip_prefix(unit)?.strip_prefix('/')?;
    if term.is_empty() || !term.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    term.parse().ok()
}

/// Store a snapshot under `object`: one JSON header line, then the engine's
/// bytes as they are.
pub fn snapshot_put(
    store: &bus::Objects,
    object: &str,
    snap: &Snapshot,
) -> Result<(), String> {
    store.put(object, &encode(snap)).map_err(|e| format!("snapshot put: {e}"))
}

/// The unit's snapshot to restore, if it has one: the one of the highest
/// term.
pub fn snapshot_latest(store: &bus::Objects, unit: &str) -> Result<Option<Snapshot>, String> {
    let names = store.names().map_err(|e| format!("snapshot list: {e}"))?;
    let Some(object) = latest(unit, &names) else {
        return Ok(None);
    };
    let Some(bytes) = store.get(&object).map_err(|e| format!("snapshot get: {e}"))? else {
        return Ok(None);
    };
    decode(&bytes).map(Some)
}

/// Of the objects `names`, the unit's snapshot of the highest term.
fn latest(unit: &str, names: &[String]) -> Option<String> {
    names
        .iter()
        .filter_map(|name| term_of(unit, name).map(|term| (term, name)))
        .max_by_key(|(term, _)| *term)
        .map(|(_, name)| name.clone())
}

/// Delete the unit's snapshots that no start restores again once this
/// holder stored its own ([`prunable`]). Says how many it deleted.
pub fn snapshot_prune(store: &bus::Objects, unit: &str, term: Option<u64>) -> Result<usize, String> {
    let names = store.names().map_err(|e| format!("snapshot list: {e}"))?;
    let gone = prunable(unit, &names, term);
    for name in &gone {
        store.delete(name).map_err(|e| format!("snapshot delete {name}: {e}"))?;
    }
    Ok(gone.len())
}

/// Of the objects `names`, the unit's snapshots that a holder of the lease
/// `term` deletes once it stored its own: those of the terms before it, the
/// one of its name alone among them. Never one of a later term: a holder
/// that stalled past its lease, and stores its first snapshot as it wakes,
/// leaves the next holder's alone. Unleased, the unit runs alone, and
/// deletes those of every term, which only an earlier run under a lease left.
fn prunable(unit: &str, names: &[String], term: Option<u64>) -> Vec<String> {
    names
        .iter()
        .filter(|name| match (term_of(unit, name), term) {
            (Some(of), Some(own)) => of < own,
            (Some(of), None) => of > 0,
            (None, _) => false,
        })
        .cloned()
        .collect()
}

/// A snapshot as it is stored.
fn encode(snap: &Snapshot) -> Vec<u8> {
    let mut bytes = serde_json::json!({
        "version": snap.version,
        "seq": snap.seq,
        "taken_at": snap.taken_at,
        "stream_created": snap.stream_created,
        "bytes": snap.state.len(),
    })
    .to_string()
    .into_bytes();
    bytes.push(b'\n');
    bytes.extend_from_slice(&snap.state);
    bytes
}

/// A snapshot from what is stored. A header without `stream_created`, of a
/// snapshot taken before snapshots said it, reads as None.
fn decode(bytes: &[u8]) -> Result<Snapshot, String> {
    let nl = bytes
        .iter()
        .position(|b| *b == b'\n')
        .ok_or("snapshot without a header")?;
    let header: Value = serde_json::from_slice(&bytes[..nl])
        .map_err(|e| format!("snapshot header: {e}"))?;
    Ok(Snapshot {
        version: header["version"].as_str().unwrap_or("").to_string(),
        seq: header["seq"].as_u64().unwrap_or(0),
        taken_at: header["taken_at"].as_u64().unwrap_or(0),
        stream_created: header["stream_created"].as_i64(),
        state: bytes[nl + 1..].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_names_the_stream_its_sequence_is_of() {
        let snap = Snapshot {
            version: "v1".into(),
            seq: 31,
            taken_at: 1_796_871_108,
            stream_created: Some(1_796_871_108_037_928_507),
            state: b"{\"sase_states\":{}}\nwith a newline".to_vec(),
        };
        let back = decode(&encode(&snap)).unwrap();
        assert_eq!(
            (back.version.as_str(), back.seq, back.taken_at, back.stream_created, back.state.as_slice()),
            ("v1", 31, 1_796_871_108, Some(1_796_871_108_037_928_507), snap.state.as_slice())
        );
        let none = Snapshot { stream_created: None, ..snap };
        assert_eq!(decode(&encode(&none)).unwrap().stream_created, None);
    }

    #[test]
    fn a_units_snapshot_of_the_highest_term_is_the_one_restored() {
        assert_eq!(snapshot_object("detect:seq", None), "detect:seq");
        assert_eq!(snapshot_object("detect:seq", Some(41)), "detect:seq/41");
        let names: Vec<String> = ["detect:seq", "detect:seq/7", "detect:seq/41", "detect:seq/9", "detect:seq2/99", "detect:seq/x", "detect:seq/", "detect:pkg:seq/80"]
            .iter()
            .map(|n| n.to_string())
            .collect();
        assert_eq!(latest("detect:seq", &names).as_deref(), Some("detect:seq/41"));
        assert_eq!(latest("detect:seq", &names[..1]).as_deref(), Some("detect:seq"), "unleased, its name alone");
        assert_eq!(latest("detect:seq2", &names).as_deref(), Some("detect:seq2/99"));
        assert_eq!(latest("detect:pkg:seq", &names).as_deref(), Some("detect:pkg:seq/80"));
        assert_eq!(latest("detect:other", &names), None);
        for (object, term) in [("detect:seq", Some(0)), ("detect:seq/41", Some(41)), ("detect:seq2/99", None), ("detect:seq/x", None), ("detect:seq/", None), ("detect:seq/+4", None)] {
            assert_eq!(term_of("detect:seq", object), term, "{object}");
        }
    }

    #[test]
    fn a_holder_deletes_the_snapshots_of_the_terms_before_its_own_and_never_a_later_one() {
        let names: Vec<String> = ["detect:seq", "detect:seq/7", "detect:seq/41", "detect:seq/57", "detect:seq2/3", "detect:other"]
            .iter()
            .map(|n| n.to_string())
            .collect();
        assert_eq!(prunable("detect:seq", &names, Some(41)), ["detect:seq", "detect:seq/7"]);
        // a holder of term 41 that stalled, while term 57 holds: 57 stays
        assert!(!prunable("detect:seq", &names, Some(41)).contains(&"detect:seq/57".to_string()));
        assert_eq!(prunable("detect:seq", &names, Some(57)), ["detect:seq", "detect:seq/7", "detect:seq/41"]);
        assert_eq!(prunable("detect:seq", &names, None), ["detect:seq/7", "detect:seq/41", "detect:seq/57"], "unleased");
        // another unit's: its own alone, never `detect:seq2`'s
        assert_eq!(prunable("detect:other", &names, Some(1)), ["detect:other"]);
        assert!(prunable("detect:none", &names, Some(1)).is_empty());
    }

    #[test]
    fn a_snapshot_taken_before_snapshots_named_their_stream_names_none() {
        let old = b"{\"version\":\"v1\",\"seq\":31,\"taken_at\":1796871108,\"bytes\":2}\n{}";
        let snap = decode(old).unwrap();
        assert_eq!((snap.seq, snap.stream_created, snap.state.as_slice()), (31, None, b"{}".as_slice()));
        assert!(decode(b"no header").is_err());
    }
}
