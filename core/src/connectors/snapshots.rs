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

/// The object store the detect units keep their snapshots in: each unit's
/// under the object of the holding of its lease that took it
/// ([`snapshot_object`]). Create-or-open, like every bucket in this repo.
pub fn open_state_store(js: &bus::JetStream) -> Option<bus::Objects> {
    js.object_store(DETECT_STATE_BUCKET)
}

/// The object a unit keeps its snapshots under while it holds the lease
/// `holding` (`vejas_connector::lease::Lease::holding`): its name, `/` and
/// the holding (`detect:seq/41-9f3a2c1b0e7d6a54`); its name alone when it
/// runs unleased, as every snapshot before leases was kept. A unit's name is
/// made of a package's directory and a file's stem, and holds no `/`.
///
/// No two holdings share an object: a holder that stalled past its lease,
/// and stores a snapshot as it wakes, never overwrites another's. Which one
/// a start restores is said by where each stands ([`restore_choice`]), never
/// by its holding.
pub fn snapshot_object(unit: &str, holding: Option<&str>) -> String {
    match holding {
        Some(holding) => format!("{unit}/{holding}"),
        None => unit.to_string(),
    }
}

/// `object` is one of `unit`'s snapshots: its name alone, kept unleased, or
/// its name, `/` and a holding of its lease.
fn of_unit(unit: &str, object: &str) -> bool {
    object == unit
        || object
            .strip_prefix(unit)
            .and_then(|rest| rest.strip_prefix('/'))
            .is_some_and(|holding| !holding.is_empty() && !holding.contains('/'))
}

/// Where a snapshot stands: the bus stream it is of, which the server tells
/// from another of the same name by when it made it, and the sequence of
/// that stream it stands for. A stream made later stands past any sequence
/// of one made before, and a snapshot that does not name its stream, taken
/// before snapshots said it, stands before every one that does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub stream_created: Option<i64>,
    pub seq: u64,
}

/// One of a unit's snapshots as listed: its object and what its header says,
/// read off the object's metadata, or off its first line for one stored
/// before snapshots carried it there.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    pub object: String,
    pub version: String,
    pub at: Position,
    pub taken_at: u64,
}

impl Snapshot {
    /// Where it stands.
    pub fn at(&self) -> Position {
        Position { stream_created: self.stream_created, seq: self.seq }
    }
}

/// The metadata a snapshot is stored with: its header, which a listing of
/// the store reads without the bytes ([`snapshot_heads`]).
fn metadata_of(snap: &Snapshot) -> Vec<(&'static str, String)> {
    let mut metadata = vec![
        ("vejas_version", snap.version.clone()),
        ("vejas_seq", snap.seq.to_string()),
        ("vejas_taken_at", snap.taken_at.to_string()),
    ];
    if let Some(created) = snap.stream_created {
        metadata.push(("vejas_stream_created", created.to_string()));
    }
    metadata
}

/// The head an object's metadata says, if it says one.
fn head_in(object: &str, metadata: &std::collections::HashMap<String, String>) -> Option<Head> {
    Some(Head {
        object: object.to_string(),
        version: metadata.get("vejas_version")?.clone(),
        at: Position {
            stream_created: metadata.get("vejas_stream_created").and_then(|c| c.parse().ok()),
            seq: metadata.get("vejas_seq")?.parse().ok()?,
        },
        taken_at: metadata.get("vejas_taken_at").and_then(|t| t.parse().ok()).unwrap_or(0),
    })
}

/// Store a snapshot under `object`: one JSON header line, then the engine's
/// bytes as they are, and the header again as the object's metadata.
pub fn snapshot_put(
    store: &bus::Objects,
    object: &str,
    snap: &Snapshot,
) -> Result<(), String> {
    let metadata = metadata_of(snap);
    let metadata: Vec<(&str, &str)> = metadata.iter().map(|(k, v)| (*k, v.as_str())).collect();
    store.put_with(object, &encode(snap), &metadata).map_err(|e| format!("snapshot put: {e}"))
}

/// The snapshot stored under `object`, if there is one.
pub fn snapshot_get(store: &bus::Objects, object: &str) -> Result<Option<Snapshot>, String> {
    match store.get(object).map_err(|e| format!("snapshot get: {e}"))? {
        Some(bytes) => decode(&bytes).map(Some),
        None => Ok(None),
    }
}

/// Every snapshot of the unit's, each where it stands: one listing of the
/// store, and the bytes of none but those stored before snapshots carried
/// their header as metadata.
pub fn snapshot_heads(store: &bus::Objects, unit: &str) -> Result<Vec<Head>, String> {
    let listed = store.list().map_err(|e| format!("snapshot list: {e}"))?;
    let mut heads = Vec::new();
    for entry in listed.iter().filter(|entry| of_unit(unit, &entry.name)) {
        if let Some(head) = head_in(&entry.name, &entry.metadata) {
            heads.push(head);
            continue;
        }
        // deleted since it was listed: nothing to place
        let Some(snap) = snapshot_get(store, &entry.name)? else { continue };
        heads.push(Head { object: entry.name.clone(), at: snap.at(), version: snap.version, taken_at: snap.taken_at });
    }
    Ok(heads)
}

/// Of a unit's snapshots, the one a start of the program `version` restores:
/// the one of that version that stands furthest. Each is the whole state up
/// to where it stands, so the furthest is as good as any and replays the
/// least. Two that stand at the same place: the one whose object's name
/// comes last, so that every start picks the same.
pub fn restore_choice<'a>(heads: &'a [Head], version: &str) -> Option<&'a Head> {
    heads.iter().filter(|head| head.version == version).max_by(|a, b| (a.at, &a.object).cmp(&(b.at, &b.object)))
}

/// Of a unit's snapshots, the one of another version than `version` that
/// stands furthest: what a start that restores none says it drops.
pub fn furthest_other<'a>(heads: &'a [Head], version: &str) -> Option<&'a Head> {
    heads.iter().filter(|head| head.version != version).max_by(|a, b| (a.at, &a.object).cmp(&(b.at, &b.object)))
}

/// The furthest sequence of the stream `stream_created` names that one of
/// the unit's snapshots stands for, of any version. None when the stream
/// cannot be told.
pub fn furthest_seq(heads: &[Head], stream_created: Option<i64>) -> Option<u64> {
    let now = stream_created?;
    heads.iter().filter(|head| head.at.stream_created == Some(now)).map(|head| head.at.seq).max()
}

/// Delete the unit's snapshots that stand behind `written`, the one this
/// holder just stored under `object` ([`prunable`]), once `fence`, a renewal
/// of its lease, says it still holds it. What it deletes it listed before
/// that renewal, when no holding after its own had stored one: a holder
/// that stalls past its lease between the renewal and the deletes deletes
/// none of a later holder's, of any version. Says how many it deleted. An
/// unleased unit (`fence` none) deletes none: those of a holding may be a
/// holder's that runs now, beside it.
pub fn snapshot_prune(
    store: &bus::Objects,
    unit: &str,
    object: &str,
    written: Position,
    fence: Option<&dyn Fn() -> bool>,
) -> Result<usize, String> {
    let Some(fence) = fence else {
        return Ok(0);
    };
    let heads = snapshot_heads(store, unit)?;
    let gone = prunable(&heads, object, written, true);
    if gone.is_empty() || !fence() {
        return Ok(0);
    }
    for name in &gone {
        store.delete(name).map_err(|e| format!("snapshot delete {name}: {e}"))?;
    }
    Ok(gone.len())
}

/// Of a unit's snapshots, those a holder deletes once it stored its own
/// under `object`, standing at `written`: every one that stands behind it,
/// of any version and any holding, which no start restores again, as the
/// one written stands further. Never one at or past it: a holder that
/// stalled past its lease, and stores a snapshot as it wakes, leaves alone
/// those of a holder that read further. An unleased unit deletes none:
/// those of a holding may be a holder's that runs now, beside it.
fn prunable(heads: &[Head], object: &str, written: Position, leased: bool) -> Vec<String> {
    if !leased {
        return Vec::new();
    }
    heads
        .iter()
        .filter(|head| head.object != object && head.at < written)
        .map(|head| head.object.clone())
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

    fn head(object: &str, version: &str, stream_created: Option<i64>, seq: u64) -> Head {
        Head { object: object.into(), version: version.into(), at: Position { stream_created, seq }, taken_at: 0 }
    }

    #[test]
    fn a_units_snapshots_are_its_name_alone_and_its_holdings() {
        assert_eq!(snapshot_object("detect:seq", None), "detect:seq");
        assert_eq!(snapshot_object("detect:seq", Some("41-00ff")), "detect:seq/41-00ff");
        for (object, ours) in [
            ("detect:seq", true),
            ("detect:seq/41-00ff", true),
            ("detect:seq/41", true),
            ("detect:seq2/41-00ff", false),
            ("detect:seq/", false),
            ("detect:seq/a/b", false),
            ("detect:pkg:seq/80", false),
            ("detect:se", false),
        ] {
            assert_eq!(of_unit("detect:seq", object), ours, "{object}");
        }
    }

    #[test]
    fn a_snapshots_header_is_stored_as_its_metadata_too() {
        let snap = Snapshot { version: "v1".into(), seq: 31, taken_at: 1_796_871_108, stream_created: Some(7), state: b"{}".to_vec() };
        let metadata: std::collections::HashMap<String, String> =
            metadata_of(&snap).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(head_in("detect:seq/1-ab", &metadata), Some(Head { taken_at: 1_796_871_108, ..head("detect:seq/1-ab", "v1", Some(7), 31) }));
        let unnamed = Snapshot { stream_created: None, ..snap };
        let metadata: std::collections::HashMap<String, String> =
            metadata_of(&unnamed).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(head_in("o", &metadata).map(|h| h.at), Some(Position { stream_created: None, seq: 31 }));
        assert_eq!(head_in("o", &Default::default()), None, "stored before snapshots carried it: read off the bytes");
    }

    /// The furthest of the program's version is restored, whatever holding
    /// took it: a bucket of leases made again numbers its holdings from 1
    /// again, and a holding says nothing of where its snapshot stands.
    #[test]
    fn the_snapshot_restored_is_the_furthest_of_its_version() {
        let heads = [
            head("detect:seq/400-aa", "v1", Some(100), 282),
            head("detect:seq/1-bb", "v1", Some(100), 900),
            head("detect:seq/2-cc", "v2", Some(100), 950),
            head("detect:seq", "v1", None, 5000),
        ];
        assert_eq!(restore_choice(&heads, "v1").map(|h| h.object.as_str()), Some("detect:seq/1-bb"));
        assert_eq!(restore_choice(&heads, "v2").map(|h| h.object.as_str()), Some("detect:seq/2-cc"));
        assert_eq!(restore_choice(&heads, "v3"), None);
        assert_eq!(furthest_other(&heads, "v1").map(|h| h.object.as_str()), Some("detect:seq/2-cc"));
        // a stream made again stands past any sequence of the one before
        let remade = [head("detect:seq/9-aa", "v1", Some(100), 9000), head("detect:seq/1-bb", "v1", Some(200), 3)];
        assert_eq!(restore_choice(&remade, "v1").map(|h| h.object.as_str()), Some("detect:seq/1-bb"));
        // one that does not name its stream stands lowest
        let unnamed = [head("detect:seq", "v1", None, 9000), head("detect:seq/1-bb", "v1", Some(1), 1)];
        assert_eq!(restore_choice(&unnamed, "v1").map(|h| h.object.as_str()), Some("detect:seq/1-bb"));
        assert_eq!(restore_choice(&unnamed[..1], "v1").map(|h| h.object.as_str()), Some("detect:seq"));
        // the same place: the name that comes last, at every start
        let tied = [head("detect:seq/7-bb", "v1", Some(1), 40), head("detect:seq/7-aa", "v1", Some(1), 40)];
        assert_eq!(restore_choice(&tied, "v1").map(|h| h.object.as_str()), Some("detect:seq/7-bb"));
        let tied = [tied[1].clone(), tied[0].clone()];
        assert_eq!(restore_choice(&tied, "v1").map(|h| h.object.as_str()), Some("detect:seq/7-bb"));
    }

    #[test]
    fn the_furthest_sequence_is_of_the_stream_now_and_of_any_version() {
        let heads = [
            head("detect:seq/1-aa", "v1", Some(100), 282),
            head("detect:seq/2-bb", "v2", Some(100), 585),
            head("detect:seq/3-cc", "v1", Some(50), 9000),
            head("detect:seq", "v1", None, 7000),
        ];
        assert_eq!(furthest_seq(&heads, Some(100)), Some(585));
        assert_eq!(furthest_seq(&heads, Some(50)), Some(9000));
        assert_eq!(furthest_seq(&heads, Some(300)), None, "none of this stream");
        assert_eq!(furthest_seq(&heads, None), None, "a stream that cannot be told");
    }

    /// A holder deletes, once it stored its own, every snapshot behind it,
    /// of any version and holding, and none at or past it.
    #[test]
    fn a_holder_deletes_the_snapshots_behind_its_own_and_none_at_or_past_it() {
        let heads = [
            head("detect:seq/5-aa", "v1", Some(100), 600),
            head("detect:seq/400-bb", "v1", Some(100), 282),
            head("detect:seq/3-cc", "v2", Some(100), 100),
            head("detect:seq/6-dd", "v2", Some(100), 500),
            head("detect:seq/7-ee", "v1", Some(100), 500),
            head("detect:seq/8-ff", "v1", Some(50), 9000),
            head("detect:seq", "v1", None, 9000),
            head("detect:seq/9-gg", "v1", Some(200), 1),
        ];
        let written = Position { stream_created: Some(100), seq: 500 };
        let mut gone = prunable(&heads, "detect:seq/5-aa", written, true);
        gone.sort();
        assert_eq!(gone, ["detect:seq", "detect:seq/3-cc", "detect:seq/400-bb", "detect:seq/8-ff"]);
        // its own object, whatever it held before, is not deleted
        assert!(prunable(&heads, "detect:seq/400-bb", written, true).iter().all(|o| o != "detect:seq/400-bb"));
        // an unleased unit deletes none: they may be a holder's that runs now
        assert!(prunable(&heads, "detect:seq", written, false).is_empty());
    }

    #[test]
    fn a_snapshot_taken_before_snapshots_named_their_stream_names_none() {
        let old = b"{\"version\":\"v1\",\"seq\":31,\"taken_at\":1796871108,\"bytes\":2}\n{}";
        let snap = decode(old).unwrap();
        assert_eq!((snap.seq, snap.stream_created, snap.state.as_slice()), (31, None, b"{}".as_slice()));
        assert!(decode(b"no header").is_err());
    }
}
