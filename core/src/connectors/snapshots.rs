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

/// The object store the detect units keep their snapshots in: one object per
/// unit, the latest only. Create-or-open, like every bucket in this repo.
pub fn open_state_store(js: &bus::JetStream) -> Option<bus::Objects> {
    js.object_store(DETECT_STATE_BUCKET)
}

/// Store a snapshot: one JSON header line, then the engine's bytes as they are.
pub fn snapshot_put(
    store: &bus::Objects,
    unit: &str,
    snap: &Snapshot,
) -> Result<(), String> {
    store.put(unit, &encode(snap)).map_err(|e| format!("snapshot put: {e}"))
}

/// The unit's snapshot, if it has one.
pub fn snapshot_get(store: &bus::Objects, unit: &str) -> Result<Option<Snapshot>, String> {
    let Some(bytes) = store.get(unit).map_err(|e| format!("snapshot get: {e}"))? else {
        return Ok(None);
    };
    decode(&bytes).map(Some)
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
    fn a_snapshot_taken_before_snapshots_named_their_stream_names_none() {
        let old = b"{\"version\":\"v1\",\"seq\":31,\"taken_at\":1796871108,\"bytes\":2}\n{}";
        let snap = decode(old).unwrap();
        assert_eq!((snap.seq, snap.stream_created, snap.state.as_slice()), (31, None, b"{}".as_slice()));
        assert!(decode(b"no header").is_err());
    }
}
