//! Detect snapshots: a detect unit's state, kept in an object store.

use serde_json::Value;
use vejas_connector::pull::MessageMark;

use crate::bus;
use vejas_connector::{carry, names};

/// A detect unit's snapshot as stored: which program it belongs to (the hash
/// of its source), the stream sequence it stands for — everything up to it is
/// in the state, everything after it replays on restart — when it was taken,
/// and the engine's bytes.
pub struct Snapshot {
    pub version: String,
    /// The digest of the program's text without its comments and blank lines
    /// ([`vejas_connector::durable::Load::text`]). None in a snapshot taken
    /// before snapshots said it.
    pub text: Option<String>,
    pub seq: u64,
    pub taken_at: u64,
    /// The bus stream `seq` is a sequence of, as the server tells one stream
    /// from another of the same name: when it made it, in nanoseconds since
    /// 1970 (`bus::StreamState::created`). None in a snapshot taken before
    /// snapshots said it, and in one of a unit that reads no stream.
    pub stream_created: Option<i64>,
    /// When the stream stored the message at `seq` (`bus::Delivery::stored`):
    /// a start looks it up, and knows a stream that lost its last messages
    /// and gave their sequences to others. None in a snapshot taken before
    /// snapshots said it, and where nothing says it.
    pub stored: Option<i64>,
    /// How many times the unit found that (`detects::position`): a sequence
    /// is further than those of an earlier era.
    pub era: u64,
    /// How far on the stream the unit read all that was for it: past `seq`,
    /// what is there was others'. A start counts from here what the stream
    /// let go before the unit read it. 0 when it says no more than `seq`.
    pub looked: u64,
    /// The last message the engine was fed, when that is not the one at `seq`:
    /// what silence raises is named after it. A runtime of an earlier release
    /// leaves it aside.
    pub fed: Option<MessageMark>,
    /// The latest time its engine was told, in nanoseconds since 1970 on the
    /// bus's clock: that a message came, or that nothing had by then. 0 when
    /// it was told nothing, as where silence closes nothing; None only in a
    /// snapshot taken before snapshots said it.
    pub told: Option<i64>,
    pub state: Vec<u8>,
}

/// The object store the detect units keep their snapshots in: each unit's
/// under the object of the holding of its lease that took it
/// ([`snapshot_object`]). Create-or-open, like every bucket in this repo.
pub fn open_state_store(js: &bus::JetStream) -> Result<bus::Objects, String> {
    let here = names::here();
    let store = js.object_store(&here.detect_state)?;
    // of a store it shared, a deployment takes the snapshots of its own stream,
    // whose creation time is asked once: without it nothing is copied or marked
    let created = match carry::ran_before(js)? {
        true => js.stream_state(&here.stream)?.created,
        false => None,
    };
    let of_this_stream = |object: &bus::ObjectEntry, bytes: &[u8]| {
        let of = head_in(&object.name, &object.metadata).map(|head| head.at.stream_created);
        let of = of.or_else(|| decode(bytes).ok().map(|snap| snap.stream_created)).flatten();
        of.is_some() && of == created
    };
    carry::objects(js, &store, &here.detect_state, of_this_stream)?;
    Ok(store)
}

/// The object a unit keeps its snapshots under while it holds the lease
/// `holding` (`vejas_connector::lease::Lease::holding`): its name, `/` and
/// the holding (`detect:seq/41-9f3a2c1b0e7d6a54`); its name alone when it
/// runs unleased, as every snapshot before leases was kept. A unit's name is
/// made of a package's directory and a file's stem, and holds no `/`.
///
/// No two holdings share an object: a holder that stalled past its lease,
/// and stores a snapshot as it wakes, never overwrites another's. Which one
/// decides of a start is said by where each stands, never by its holding.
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
/// from another of the same name by when it made it, how many times that
/// stream was found to have lost its last messages ([`Snapshot::era`]), and
/// the sequence it stands for. A stream made later stands past any sequence
/// of one made before, a later era past any sequence of an earlier one, and
/// a snapshot that does not name its stream, taken before snapshots said
/// it, before every one that does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub stream_created: Option<i64>,
    pub era: u64,
    pub seq: u64,
}

/// One of a unit's snapshots as listed: its object and what its header says,
/// read off the object's metadata, or off its first line for one stored
/// before snapshots carried it there.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    pub object: String,
    pub version: String,
    /// As [`Snapshot::text`].
    pub text: Option<String>,
    pub at: Position,
    /// When the stream stored the message at its sequence, if it says.
    pub stored: Option<i64>,
    pub taken_at: u64,
    /// As [`Snapshot::told`].
    pub told: Option<i64>,
    /// A start found its bytes gone (`detects::start::restore`): a listing
    /// does not tell.
    pub gone: bool,
}

impl Snapshot {
    /// Where it stands.
    pub fn at(&self) -> Position {
        Position { stream_created: self.stream_created, era: self.era, seq: self.seq }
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
    if let Some(text) = &snap.text {
        metadata.push(("vejas_text", text.clone()));
    }
    if let Some(created) = snap.stream_created {
        metadata.push(("vejas_stream_created", created.to_string()));
    }
    if let Some(stored) = snap.stored {
        metadata.push(("vejas_stored", stored.to_string()));
    }
    if snap.era > 0 {
        metadata.push(("vejas_era", snap.era.to_string()));
    }
    if let Some(told) = snap.told {
        metadata.push(("vejas_told", told.to_string()));
    }
    metadata
}

/// The head an object's metadata says, if it says one. A field that does
/// not read as what it holds counts as missing, and the header is then read
/// off the object's bytes: a stream it cannot read would stand before every
/// other one. `vejas_stream_created` may be missing, as it is for a snapshot
/// of no stream, and so may `vejas_stored`, `vejas_era` and `vejas_told`, as
/// they are for one taken before snapshots said them.
fn head_in(object: &str, metadata: &std::collections::HashMap<String, String>) -> Option<Head> {
    let stream_created = match metadata.get("vejas_stream_created") {
        Some(created) => Some(created.parse().ok()?),
        None => None,
    };
    let stored = match metadata.get("vejas_stored") {
        Some(stored) => Some(stored.parse().ok()?),
        None => None,
    };
    let era = metadata.get("vejas_era").map_or(Ok(0), |era| era.parse()).ok()?;
    let told = metadata.get("vejas_told").map(|told| told.parse()).transpose().ok()?;
    Some(Head {
        object: object.to_string(),
        version: metadata.get("vejas_version")?.clone(),
        text: metadata.get("vejas_text").cloned(),
        at: Position { stream_created, era, seq: metadata.get("vejas_seq")?.parse().ok()? },
        stored,
        taken_at: metadata.get("vejas_taken_at")?.parse().ok()?,
        told,
        gone: false,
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

/// The snapshot stored under `object`, if there is one. One whose bytes are
/// gone, or are no snapshot, is told from a store that does not answer
/// (`bus::Unread`).
pub fn snapshot_get(store: &bus::Objects, object: &str) -> Result<Option<Snapshot>, bus::Unread> {
    match store.get(object)? {
        Some(bytes) => decode(&bytes).map(Some).map_err(bus::Unread::Damaged),
        None => Ok(None),
    }
}

/// Every snapshot of the unit's, each where it stands: one listing of the
/// store, and the bytes of none but those whose metadata says no header.
/// An object of the unit's name that holds no snapshot, put there by other
/// means, is left aside and said: it stands nowhere, no start restores it,
/// and no holder deletes it.
pub fn snapshot_heads(store: &bus::Objects, unit: &str) -> Result<Vec<Head>, String> {
    let held = store.held(|name| of_unit(unit, name)).map_err(|e| format!("snapshot list: {e}"))?;
    let mut heads = Vec::new();
    for entry in &held {
        if let Some(head) = head_in(&entry.name, &entry.metadata) {
            heads.push(head);
            continue;
        }
        let read = match store.get(&entry.name) {
            Ok(Some(bytes)) => decode(&bytes),
            // deleted since it was listed: nothing to place
            Ok(None) => continue,
            Err(unread) if unread.for_good() => Err(unread.to_string()),
            Err(e) => return Err(format!("snapshot get: {e}")),
        };
        match read {
            Ok(snap) => heads.push(Head {
                object: entry.name.clone(),
                at: snap.at(),
                stored: snap.stored,
                version: snap.version,
                text: snap.text.clone(),
                taken_at: snap.taken_at,
                told: snap.told,
                gone: false,
            }),
            Err(why) => eprintln!(
                "[vejas] {unit}: the object {} of {} holds no snapshot ({why}): left aside",
                entry.name,
                names::here().detect_state
            ),
        }
    }
    Ok(heads)
}

/// When the last snapshot of a unit was stored that no read gives any more,
/// and whose metadata says no header, as those of v0.8.0: seconds since 1970.
/// Nothing else says of such a one when its unit still ran.
pub fn last_unread(store: &bus::Objects, unit: &str) -> Result<Option<u64>, String> {
    let mut last = None;
    for entry in store.held(|name| of_unit(unit, name)).map_err(|e| format!("snapshot list: {e}"))? {
        match store.get(&entry.name) {
            Err(unread) if unread.for_good() => last = last.max(entry.stored),
            Err(e) => return Err(format!("snapshot get: {e}")),
            Ok(_) => {}
        }
    }
    Ok(last.and_then(|nanos| u64::try_from(nanos / 1_000_000_000).ok()))
}

/// The furthest sequence of the stream `stream_created` names that one of
/// the unit's snapshots stands for, of any version. When none names it so,
/// those whose message was stored since then are of it: two servers of a
/// cluster can each give one stream a time of its own. None when the stream
/// cannot be told.
pub fn furthest_seq(heads: &[Head], stream_created: Option<i64>) -> Option<u64> {
    let now = stream_created?;
    let furthest = |of_now: fn(&Head, i64) -> bool| heads.iter().filter(|head| of_now(head, now)).map(|head| head.at).max();
    furthest(|head, now| head.at.stream_created == Some(now))
        .or_else(|| furthest(|head, now| head.stored.is_some_and(|stored| stored >= now)))
        .map(|at| at.seq)
}

/// Delete the unit's snapshots that come before `written`, the one this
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
    written: &Snapshot,
    fence: Option<&dyn Fn() -> bool>,
) -> Result<usize, String> {
    if fence.is_none() {
        return Ok(0);
    }
    let gone = prunable(&snapshot_heads(store, unit)?, unit, object, written.at(), fence);
    for name in &gone {
        store.delete(name).map_err(|e| format!("snapshot delete {name}: {e}"))?;
    }
    Ok(gone.len())
}

/// Of a unit's snapshots, those a holder deletes once it stored its own
/// under `object`, standing at `written`: every other one that stands no
/// further, of any version and any holding, whatever the clock of the
/// machine that took it says, and every one of another stream than the one
/// it reads, when `written` names it. No start restores those again, as the
/// one written stands further, or as far and later. A unit that stands
/// still, a timer's alone or one whose stream is quiet, keeps one snapshot,
/// not one for every start. Never one past it: a holder that stalled past
/// its lease, and stores a snapshot as it wakes, leaves alone those of a
/// holder that read further. Never the one under the unit's name alone that
/// names no stream: an earlier release, which takes no lease, stores it so,
/// and goes on from it when it is put back. None once `fence`, asked when there is one to
/// delete, says that another holds the key, and none for an unleased unit.
fn prunable(
    heads: &[Head],
    unit: &str,
    object: &str,
    written: Position,
    fence: Option<&dyn Fn() -> bool>,
) -> Vec<String> {
    let elsewhere = |at: &Position| written.stream_created.is_some() && at.stream_created != written.stream_created;
    let behind = |head: &&Head| head.object != object && (head.at <= written || elsewhere(&head.at));
    let earlier = |head: &Head| head.object == unit && head.at.stream_created.is_none();
    let gone: Vec<String> =
        heads.iter().filter(behind).filter(|head| !earlier(head)).map(|head| head.object.clone()).collect();
    let deletes = !gone.is_empty() && fence.is_some_and(|holds| holds());
    if deletes { gone } else { Vec::new() }
}

/// A snapshot as it is stored.
fn encode(snap: &Snapshot) -> Vec<u8> {
    let mut header = serde_json::json!({
        "version": snap.version,
        "seq": snap.seq,
        "stored": snap.stored,
        "taken_at": snap.taken_at,
        "stream_created": snap.stream_created,
        "bytes": snap.state.len(),
    });
    if let Some(text) = &snap.text {
        header["text"] = text.as_str().into();
    }
    if snap.era > 0 {
        header["era"] = snap.era.into();
    }
    if snap.looked > snap.seq {
        header["looked"] = snap.looked.into();
    }
    if let Some(fed) = snap.fed {
        header["fed"] = serde_json::json!({ "seq": fed.seq, "stored": fed.stored });
    }
    if let Some(told) = snap.told {
        header["told"] = told.into();
    }
    let mut bytes = header.to_string().into_bytes();
    bytes.push(b'\n');
    bytes.extend_from_slice(&snap.state);
    bytes
}

/// A snapshot from what is stored. A header without `stream_created`, or
/// without `stored`, of a snapshot taken before snapshots said it, reads as
/// None, and so does one without `told`, which every snapshot taken now says;
/// one without `era` reads as the first, one without `looked` as 0, and one
/// without `fed` as one whose engine was fed the message at `seq`.
fn decode(bytes: &[u8]) -> Result<Snapshot, String> {
    let nl = bytes
        .iter()
        .position(|b| *b == b'\n')
        .ok_or("snapshot without a header")?;
    let header: Value = serde_json::from_slice(&bytes[..nl])
        .map_err(|e| format!("snapshot header: {e}"))?;
    Ok(Snapshot {
        version: header["version"].as_str().unwrap_or("").to_string(),
        text: header["text"].as_str().map(String::from),
        seq: header["seq"].as_u64().unwrap_or(0),
        taken_at: header["taken_at"].as_u64().unwrap_or(0),
        stream_created: header["stream_created"].as_i64(),
        stored: header["stored"].as_i64(),
        era: header["era"].as_u64().unwrap_or(0),
        looked: header["looked"].as_u64().unwrap_or(0),
        fed: header["fed"]["seq"].as_u64().map(|seq| MessageMark { seq, stored: header["fed"]["stored"].as_i64() }),
        told: header["told"].as_i64(),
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
            text: None,
            seq: 31,
            taken_at: 1_796_871_108,
            stream_created: Some(1_796_871_108_037_928_507),
            stored: Some(1_796_871_200_000_000_001),
            era: 2,
            looked: 57,
            fed: None,
            told: Some(1_796_871_260_000_000_002),
            state: b"{\"sase_states\":{}}\nwith a newline".to_vec(),
        };
        let back = decode(&encode(&snap)).unwrap();
        assert_eq!(
            (back.version.as_str(), back.seq, back.taken_at, back.stream_created, back.state.as_slice()),
            ("v1", 31, 1_796_871_108, Some(1_796_871_108_037_928_507), snap.state.as_slice())
        );
        assert_eq!((back.stored, back.era, back.looked), (Some(1_796_871_200_000_000_001), 2, 57));
        assert_eq!(back.told, Some(1_796_871_260_000_000_002));
        let none = decode(&encode(&Snapshot { stream_created: None, told: None, ..snap })).unwrap();
        assert_eq!((none.stream_created, none.told), (None, None));
    }

    /// The header says the last message fed when the unit stands past it, and
    /// changes nothing else: a runtime that does not know the field reads the
    /// same place, off the header as off the metadata.
    #[test]
    fn a_snapshot_says_the_last_message_its_engine_was_fed_when_it_stands_past_it() {
        let snap = |fed: Option<MessageMark>| Snapshot {
            version: "v1".into(),
            text: None,
            seq: 31,
            taken_at: 1_796_871_108,
            stream_created: Some(1_796_871_108_037_928_507),
            stored: Some(1_796_871_200_000_000_001),
            era: 2,
            looked: 57,
            fed,
            told: None,
            state: b"{}".to_vec(),
        };
        let header = |snap: &Snapshot| -> serde_json::Map<String, Value> {
            let bytes = encode(snap);
            serde_json::from_slice(bytes.split(|b| *b == b'\n').next().unwrap()).unwrap()
        };
        let there = snap(None);
        assert!(!header(&there).contains_key("fed"));
        assert_eq!(decode(&encode(&there)).unwrap().fed, None, "written without the field: at its sequence");
        for stored in [Some(1_796_871_150_000_000_009), None] {
            let past = snap(Some(MessageMark { seq: 28, stored }));
            let back = decode(&encode(&past)).unwrap();
            assert_eq!((back.fed, back.at(), back.stored), (past.fed, there.at(), there.stored));
            let mut unknown = header(&past);
            unknown.remove("fed");
            assert_eq!(unknown, header(&there), "the field left aside");
            assert_eq!(metadata_of(&past), metadata_of(&there));
        }
    }

    fn head(object: &str, version: &str, stream_created: Option<i64>, seq: u64) -> Head {
        Head { object: object.into(), version: version.into(), text: None, at: Position { stream_created, era: 0, seq }, stored: None, taken_at: 0, told: None, gone: false }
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
        let snap = Snapshot {
            version: "v1".into(),
            text: None,
            seq: 31,
            taken_at: 1_796_871_108,
            stream_created: Some(7),
            stored: None,
            era: 0,
            looked: 0,
            fed: None,
            told: Some(1_796_871_260_000_000_002),
            state: b"{}".to_vec(),
        };
        let metadata: std::collections::HashMap<String, String> =
            metadata_of(&snap).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(head_in("detect:seq/1-ab", &metadata), Some(Head { taken_at: 1_796_871_108, told: snap.told, ..head("detect:seq/1-ab", "v1", Some(7), 31) }));
        let later = Snapshot { stored: Some(9), era: 3, state: b"{}".to_vec(), version: "v1".into(), text: None, ..snap };
        let metadata: std::collections::HashMap<String, String> =
            metadata_of(&later).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(
            head_in("o", &metadata).map(|h| (h.at, h.stored)),
            Some((Position { stream_created: Some(7), era: 3, seq: 31 }, Some(9)))
        );
        let unnamed = Snapshot { stream_created: None, ..snap };
        let metadata: std::collections::HashMap<String, String> =
            metadata_of(&unnamed).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(head_in("o", &metadata).map(|h| h.at), Some(Position { stream_created: None, era: 0, seq: 31 }));
        let said = Snapshot { text: Some("t1".into()), ..decode(&encode(&unnamed)).unwrap() };
        assert_eq!(decode(&encode(&said)).unwrap().text.as_deref(), Some("t1"));
        let metadata = metadata_of(&said).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(head_in("o", &metadata).and_then(|h| h.text).as_deref(), Some("t1"));
        assert_eq!(head_in("o", &Default::default()), None, "stored before snapshots carried it: read off the bytes");
    }

    /// A field of the metadata that does not read as what it holds counts as
    /// missing: the header is read off the bytes. A stream it cannot read
    /// would otherwise stand before every other one.
    #[test]
    fn a_metadata_field_that_does_not_read_is_read_off_the_bytes() {
        let good: std::collections::HashMap<String, String> = [
            ("vejas_version", "v1"),
            ("vejas_seq", "31"),
            ("vejas_taken_at", "1796871108"),
            ("vejas_stream_created", "7"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert!(head_in("o", &good).is_some());
        for (field, garbled) in [
            ("vejas_stream_created", "7x"),
            ("vejas_seq", "-1"),
            ("vejas_taken_at", "soon"),
            ("vejas_stored", "9x"),
            ("vejas_era", "-1"),
        ] {
            let mut metadata = good.clone();
            metadata.insert(field.into(), garbled.into());
            assert_eq!(head_in("o", &metadata), None, "{field} = {garbled}");
        }
        for field in ["vejas_version", "vejas_seq", "vejas_taken_at"] {
            let mut metadata = good.clone();
            metadata.remove(field);
            assert_eq!(head_in("o", &metadata), None, "without {field}");
        }
        // a snapshot of no stream says none
        let mut unnamed = good.clone();
        unnamed.remove("vejas_stream_created");
        assert_eq!(head_in("o", &unnamed).map(|h| h.at), Some(Position { stream_created: None, era: 0, seq: 31 }));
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
        let mut cut_back = head("detect:seq/4-dd", "v1", Some(100), 550);
        cut_back.at.era = 1;
        assert_eq!(furthest_seq(&[heads[1].clone(), cut_back], Some(100)), Some(550), "a later era is further");
        // another server names the stream: a message stored since it was made
        let stored = |head: &Head, at: i64| Head { stored: Some(at), ..head.clone() };
        let theirs = [stored(&heads[0], 400), stored(&heads[1], 700), stored(&heads[2], 90), heads[3].clone()];
        assert_eq!(furthest_seq(&theirs, Some(101)), Some(585));
        assert_eq!(furthest_seq(&theirs, Some(50)), Some(9000), "one that has the name comes first");
        assert_eq!(furthest_seq(&theirs, Some(701)), None, "made after all that they took");
    }

    /// A holder deletes, once it stored its own, every other snapshot that
    /// stands no further, of any version and holding, whenever it was taken,
    /// and none past it, nor the one an earlier release left.
    #[test]
    fn a_holder_deletes_the_snapshots_that_stand_no_further_than_its_own() {
        let taken = |head: Head, taken_at: u64| Head { taken_at, ..head };
        let mut cut_back = head("detect:seq/10-hh", "v1", Some(100), 3);
        cut_back.at.era = 1;
        let heads = [
            head("detect:seq/5-aa", "v1", Some(100), 600),
            head("detect:seq/400-bb", "v1", Some(100), 282),
            head("detect:seq/3-cc", "v2", Some(100), 100),
            taken(head("detect:seq/6-dd", "v2", Some(100), 500), 1_000),
            taken(head("detect:seq/7-ee", "v1", Some(100), 500), 1_040),
            head("detect:seq/8-ff", "v1", Some(50), 9000),
            head("detect:seq", "v1", None, 9000),
            head("detect:seq/9-gg", "v1", Some(200), 1),
            cut_back,
        ];
        let written = Position { stream_created: Some(100), era: 0, seq: 500 };
        let holds: Option<&dyn Fn() -> bool> = Some(&|| true);
        let pruned = |object: &str| {
            let mut gone = prunable(&heads, "detect:seq", object, written, holds);
            gone.sort();
            gone
        };
        assert_eq!(
            pruned("detect:seq/7-ee"),
            ["detect:seq/3-cc", "detect:seq/400-bb", "detect:seq/6-dd", "detect:seq/8-ff", "detect:seq/9-gg"],
            "8-ff and 9-gg are of streams made before and after the one it reads"
        );
        // its own object, whatever it held before, is not deleted
        assert!(pruned("detect:seq/400-bb").iter().all(|o| o != "detect:seq/400-bb"));
        // an unleased unit deletes none: they may be a holder's that runs
        // now. Nor does one that lost its key: they are the next holder's
        assert!(prunable(&heads, "detect:seq", "detect:seq", written, None).is_empty());
        assert!(prunable(&heads, "detect:seq", "detect:seq/7-ee", written, Some(&|| false)).is_empty());
    }

    /// What a release with no lease left, under the unit's name alone and
    /// naming no stream, stays, whatever its age and place.
    #[test]
    fn the_snapshot_an_earlier_release_left_stays() {
        let written = Position { stream_created: Some(100), era: 0, seq: 500 };
        let holds: Option<&dyn Fn() -> bool> = Some(&|| true);
        let goes = |head: Head| !prunable(&[head], "detect:seq", "detect:seq/1-aa", written, holds).is_empty();
        for (seq, taken_at) in [(90, 0), (500, u64::MAX), (0, 1_000)] {
            let theirs = Head { taken_at, ..head("detect:seq", "v1", None, seq) };
            assert!(!goes(theirs), "at seq {seq}, taken at {taken_at}");
        }
        // one of that name that names a stream is a runtime's that ran the
        // unit unleased, and one of a holding is no earlier release's
        assert!(goes(head("detect:seq", "v1", Some(100), 90)));
        assert!(goes(head("detect:seq", "v1", Some(50), 9000)));
        assert!(goes(head("detect:seq/0-zz", "v1", None, 90)));
        // of a unit of timers alone, whose snapshots all name no stream
        let written = Position { stream_created: None, era: 0, seq: 0 };
        let heads = [
            head("detect:beat", "v1", None, 0),
            head("detect:beat/1-aa", "v1", None, 0),
            head("detect:beat/5-bb", "v1", None, 0),
        ];
        assert_eq!(prunable(&heads, "detect:beat", "detect:beat/5-bb", written, holds), ["detect:beat/1-aa"]);
    }

    /// A unit that stands still keeps one snapshot, not one for every start.
    #[test]
    fn a_unit_that_stands_still_keeps_one_snapshot() {
        let at = |object: &str, version: &str, taken_at: u64| Head { taken_at, ..head(object, version, None, 0) };
        let heads = [at("detect:beat/1-aa", "v1", 1_000), at("detect:beat/5-bb", "v2", 1_040), at("detect:beat/50-dd", "v1", 1_031)];
        let written = Position { stream_created: None, era: 0, seq: 0 };
        let holds: Option<&dyn Fn() -> bool> = Some(&|| true);
        let pruned = |heads: &[Head]| prunable(heads, "detect:beat", "detect:beat/50-dd", written, holds);
        assert_eq!(pruned(&heads), ["detect:beat/1-aa", "detect:beat/5-bb"]);
        // a version that read a stream goes on from its own when it is put
        // back: a unit that reads none leaves it there
        let read = [head("detect:beat/2-cc", "v3", Some(100), 40), heads[0].clone()];
        assert_eq!(pruned(&read), ["detect:beat/1-aa"]);
    }

    #[test]
    fn a_snapshot_taken_before_snapshots_named_their_stream_names_none() {
        let old = b"{\"version\":\"v1\",\"seq\":31,\"taken_at\":1796871108,\"bytes\":2}\n{}";
        let snap = decode(old).unwrap();
        assert_eq!((snap.seq, snap.stream_created, snap.state.as_slice()), (31, None, b"{}".as_slice()));
        assert_eq!((snap.stored, snap.era), (None, 0), "nor when its message was stored");
        assert_eq!(snap.looked, 0, "nor how far its unit looked past it");
        assert!(decode(b"no header").is_err());
    }
}
