//! What a rollback puts back (ADR-0018), read from the audit's records and the
//! sources alone.

use std::path::Path;

use serde_json::{json, Value};

use crate::connectors::masked;
use crate::files::{paired, restorable, PROMOTE_INTENT, WHOLE_WRITES};
use crate::{versions, vjs};

/// The kind of the audit record a rollback writes.
pub(crate) const ROLLED_BACK: &str = "rolled-back";

/// The most records of a flow a rollback reads, the last ones.
pub(crate) const READ: usize = 500;

/// What a rollback of one literal does.
#[derive(Debug)]
pub(crate) struct Back {
    /// The flow's source once it is done.
    pub(crate) source: String,
    /// The value put back, None for a key taken out again.
    pub(crate) restored: Option<Value>,
    pub(crate) was: Option<Value>,
    /// The time of the promote it takes back.
    pub(crate) promote_ts: Value,
    /// The version would read as its file: it is evicted, not written again.
    pub(crate) gives_file: bool,
}

/// The literal a rollback is asked for, and what the flow runs.
pub(crate) struct Asked<'a> {
    pub(crate) name: &'a str,
    /// The edit's key, read as an edit reads it (`vjs::Part::of`).
    pub(crate) key: Option<&'a str>,
    /// Whether a record that names this file, or none, is of the flow asked.
    pub(crate) of_file: &'a dyn Fn(Option<&str>) -> bool,
    pub(crate) on_file: &'a str,
    /// The source that runs: the version's, or the file.
    pub(crate) runs: &'a str,
    pub(crate) versioned: bool,
}

/// The file of the workspace that a record names, as its path from the root.
/// A record may hold that, or a path through the root, this one or another
/// instance's: it is then of the file `here` whose path from the root ends it,
/// the longest if several.
pub(crate) fn named_file(named: &str, here: impl Fn(&str) -> bool) -> Option<String> {
    let named = named.trim_start_matches("./");
    let path = Path::new(named);
    let mut ends = path.components();
    let first = ends.clone().next().and_then(|first| first.as_os_str().to_str());
    if matches!(first, Some("flows" | "services" | "connectors" | "packages")) {
        return Some(named.to_string());
    }
    while ends.next().is_some() {
        if let Some(end) = ends.as_path().to_str().filter(|end| here(end)) {
            return Some(end.to_string());
        }
    }
    None
}

/// The promotes of the literal that still stand, oldest first. A rollback's
/// record takes back the promote it names (`rolled_back_promote_ts`) and each
/// one after it, or the newest. The eviction of the flow's version ends them
/// all, whatever its reason, and so does any change of the file's flow made as
/// a version of another file than this one (`parent`). So does a write of the
/// whole file (`WHOLE_WRITES`) that changed it, and the last one that ended a
/// promote of the literal is given with them.
fn standing<'a>(records: &'a [Value], asked: &Asked) -> (Vec<&'a Value>, Option<&'a Value>) {
    let mut standing: Vec<&Value> = Vec::new();
    let mut written = None;
    let now = versions::hash_content(asked.on_file);
    // a record's key and the one asked, both read against the constant as it is
    let table = vjs::get_literal(asked.runs, asked.name, None).unwrap_or(Value::Null);
    let part = vjs::Part::of(&table, asked.key);
    for record in records {
        // an intent says what a change meant to write, which may never land
        if record["kind"] == PROMOTE_INTENT {
            continue;
        }
        let file = record["file"].as_str();
        if record["kind"] == "overlay-evicted" {
            if (asked.of_file)(file) {
                standing.clear();
            }
            continue;
        }
        if record["kind"].as_str().is_some_and(|kind| WHOLE_WRITES.contains(&kind)) {
            if (asked.of_file)(file) && record["sha256_before"] != record["sha256_after"] && !standing.is_empty() {
                written = Some(record);
                standing.clear();
            }
            continue;
        }
        // of whatever literal: a version of another file, itself included
        if record["parent"].as_str().is_some_and(|parent| parent != now) && (asked.of_file)(file) {
            standing.clear();
            continue;
        }
        let ours = record["name"] == asked.name
            && vjs::Part::of(&table, record["key"].as_str()) == part
            && (asked.of_file)(file);
        if !ours {
            continue;
        }
        if record["kind"] == ROLLED_BACK {
            let ts = &record["rolled_back_promote_ts"];
            let dated = |promote: &&Value| !ts.is_null() && promote["ts"] == *ts;
            // of two promotes of one second, the one whose value it put back
            let named = standing.iter().rposition(|p| dated(p) && p["before"] == record["after"]);
            match named.or_else(|| standing.iter().rposition(dated)) {
                Some(at) => standing.truncate(at),
                None => drop(standing.pop()),
            }
        } else if record["actor"].as_str().is_some_and(|actor| actor.starts_with("rollback:"))
            // an earlier release's rollback has no kind, and could itself be
            // rolled back: it takes back the promote whose value it puts back
            && standing.last().is_some_and(|promote| promote["before"] == record["after"])
        {
            standing.pop();
        } else if record["before"] != record["after"] || record["absent"] == true || !record["masked"].is_null() {
            standing.push(record);
        }
    }
    (standing, written)
}

/// What a rollback of the literal puts back, or why it has nothing to do.
/// `records` are the flow's last ones: more than `READ` when it has more, and
/// those before the last `READ` are not looked at.
pub(crate) fn rolled_back(records: &[Value], asked: &Asked) -> Result<Back, String> {
    let Asked { name, key, on_file, runs, versioned, .. } = *asked;
    let audit = vjs::audit_key(runs, name, key);
    let row = audit.as_str();
    let what = row.map_or_else(|| name.to_string(), |row| format!("{name}[{row}]"));
    let older = records.len().saturating_sub(READ);
    let (mut standing, written) = standing(&records[older..], asked);
    let since = written.map(|write| {
        format!(
            "nothing to roll back: {} wrote the whole file since ({} at {}), and the value of {what} recorded \
             before that is not put back",
            write["actor"].as_str().unwrap_or("?"),
            write["kind"].as_str().unwrap_or("?"),
            write["ts"]
        )
    });
    if standing.is_empty() {
        if let Some(since) = since {
            return Err(since);
        }
        let among = if older > 0 { format!(", among the last {READ} records of this flow") } else { String::new() };
        return Err(format!("nothing to roll back: the audit holds no earlier promote of {what} that still stands{among}"));
    }
    let was = vjs::get_literal(runs, name, key);
    let pair = paired(runs, name, key) || paired(on_file, name, key);
    // what the audit would keep of a value, to compare it with what it kept
    let kept = |field: &str, value: &Value| masked(&json!({"name": name, "key": audit, field: value, "pair": pair}))[field].clone();
    // a promote whose value of before the flow holds is undone already: the
    // one before it is taken back. A value the audit did not keep is no guess.
    let (target, restored) = loop {
        let Some(target) = standing.pop() else {
            if let Some(since) = since {
                return Err(since);
            }
            return Err(format!("{what} already holds the value of before its last promote: nothing was written"));
        };
        let restored = if target["absent"] == true && row.is_some() {
            None
        } else {
            Some(restorable(target, name, row).or_else(|why| {
                // a value the audit did not keep is the file's where a version
                // has no older step and the file's reads the same to the audit
                let same = |value: &Value| kept("before", value) == target["before"];
                vjs::get_literal(on_file, name, key).filter(|value| versioned && standing.is_empty() && same(value)).ok_or(why)
            })?)
        };
        let undone = match (&was, &restored) {
            (Some(was), Some(restored)) => vjs::same(was, restored),
            (was, restored) => was.is_none() && restored.is_none(),
        };
        if undone {
            continue;
        }
        // only what this promote wrote is taken back
        if was.as_ref().is_some_and(|was| vjs::same(&kept("after", was), &target["after"])) {
            break (target, restored);
        }
        return Err(format!(
            "nothing to roll back: {what} holds a value that no promote of it wrote: the file changed since \
             (a deploy, an edit on the disk). Promote the value you want"
        ));
    };
    let mut source = match (&restored, key) {
        (Some(value), _) => vjs::set_literal(runs, name, key, value)?,
        (None, Some(key)) if row.is_some() => vjs::remove_key(runs, name, key)?,
        (None, _) => return Err(format!("{what} is not in the file any more: change the flow itself")),
    };
    // the version differs from its file by this literal alone
    let only_this = || match &was {
        Some(value) => vjs::set_literal(on_file, name, key, value).is_ok_and(|one| one == runs),
        None => false,
    };
    let gives_file = versioned && (source == on_file || (vjs::get_literal(on_file, name, key) == restored && only_this()));
    if gives_file {
        source = on_file.to_string();
    }
    Ok(Back { source, restored, was, promote_ts: target["ts"].clone(), gives_file })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::Promote;

    const FILE: &str = "flows/price.vjs";

    fn price(value: u32) -> String {
        format!("source \"vx.a\"\nPRICE = {value}\nemit \"vx.o\", {{p: PRICE}}\n")
    }

    fn promote(before: u32, after: u32) -> Value {
        json!({"ts": after, "actor": "panel", "file": FILE, "name": "PRICE", "key": "-", "before": before, "after": after})
    }

    fn rollback(before: u32, after: u32) -> Value {
        let mut record = promote(before, after);
        record["actor"] = json!("rollback:panel");
        record["kind"] = json!(ROLLED_BACK);
        record
    }

    /// A rollback of v0.8.0: it names its file, and its actor alone tells it
    /// from a promote.
    fn former_rollback(before: u32, after: u32) -> Value {
        json!({"actor": "rollback:mcp", "file": FILE, "name": "PRICE", "key": "-", "before": before, "after": after})
    }

    fn with(mut record: Value, field: &str, value: Value) -> Value {
        match value {
            Value::Null => drop(record.as_object_mut().unwrap().remove(field)),
            value => record[field] = value,
        }
        record
    }

    fn back(records: &[Value], on_file: &str, runs: &str, versioned: bool, alone: bool) -> Result<Back, String> {
        let of_file = move |file: Option<&str>| file.map_or(alone, |file| file == FILE);
        rolled_back(records, &Asked { name: "PRICE", key: None, of_file: &of_file, on_file, runs, versioned })
    }

    #[test]
    fn a_value_recorded_before_the_file_was_written_whole_is_not_put_back() {
        let write = |before: &str, after: &str| {
            json!({"ts": 7, "actor": "alice", "kind": "file-written", "file": FILE, "sha256_before": before, "sha256_after": after})
        };
        let why = back(&[promote(1, 2), write("a", "b")], &price(5), &price(5), false, true).unwrap_err();
        assert!(why.contains("alice wrote the whole file since (file-written at 7)"), "{why}");
        // a change made since the write is taken back, and no further
        let records = [promote(1, 2), write("a", "b"), promote(5, 6)];
        assert_eq!(back(&records, &price(6), &price(6), false, true).unwrap().restored, Some(json!(5)));
        let records = [promote(1, 2), write("a", "b"), promote(5, 6), rollback(6, 5)];
        assert!(back(&records, &price(5), &price(5), false, true).unwrap_err().contains("wrote the whole file since"));
        // a write that left the file as it was ends nothing
        assert_eq!(back(&[promote(1, 2), write("a", "a")], &price(2), &price(2), false, true).unwrap().restored, Some(json!(1)));
    }

    #[test]
    fn a_rollback_walks_back_one_promote_at_a_time() {
        let other_file = with(promote(100, 200), "file", json!("services/price.vjs"));
        let intent = with(promote(3, 4), "kind", json!(PROMOTE_INTENT));
        let superseded = json!({"kind": "overlay-evicted", "reason": "superseded", "file": FILE});
        // the whole constant as a record names it now; `-` is an earlier release's
        let null = |mut record: Value| {
            record["key"] = Value::Null;
            record
        };
        // records, what the flow holds, what comes back
        let rows: Vec<(Vec<Value>, u32, Option<u32>)> = vec![
            (vec![promote(1, 2), promote(2, 3)], 3, Some(2)),
            (vec![promote(1, 2), promote(2, 3), rollback(3, 2)], 2, Some(1)),
            (vec![promote(1, 2), promote(2, 3), rollback(3, 2), rollback(2, 1)], 1, None),
            (vec![promote(1, 2), rollback(2, 1), promote(1, 5)], 5, Some(1)),
            // another file's records, an intent, a promote that changed nothing
            (vec![promote(1, 2), other_file.clone()], 2, Some(1)),
            (vec![other_file], 2, None),
            (vec![promote(1, 3), intent], 3, Some(1)),
            (vec![promote(1, 2), promote(2, 2)], 2, Some(1)),
            // a record without a file, where one flow has the name
            (vec![with(promote(1, 2), "file", Value::Null)], 2, Some(1)),
            // v0.8.0, where a rollback of a rollback put the value again
            (vec![promote(1, 2), former_rollback(2, 1)], 1, None),
            (vec![promote(1, 2), former_rollback(2, 1), former_rollback(1, 2)], 2, Some(1)),
            // what a deploy superseded is not taken back
            (vec![promote(1, 2), superseded.clone()], 9, None),
            (vec![promote(1, 2), superseded, promote(9, 7)], 7, Some(9)),
            (vec![], 1, None),
            (vec![promote(1, 2), null(promote(2, 3))], 3, Some(2)),
            (vec![promote(1, 2), null(promote(2, 3)), null(rollback(3, 2))], 2, Some(1)),
        ];
        for (records, holds, gives) in rows {
            let got = back(&records, &price(holds), &price(holds), false, true);
            match gives {
                Some(value) => assert_eq!(got.unwrap().restored, Some(json!(value)), "{records:?}"),
                None => assert!(got.unwrap_err().starts_with("nothing to roll back"), "{records:?}"),
            }
        }
        // a record without a file, where another file has the flow's name
        let unnamed = [with(promote(1, 2), "file", Value::Null)];
        assert!(back(&unnamed, &price(2), &price(2), false, false).is_err());
    }

    #[test]
    fn a_record_s_key_is_read_as_an_edit_s_is() {
        let of_file = |_: Option<&str>| true;
        let rolled = |name, key, runs: &str, records: &[Value]| {
            let asked = Asked { name, key, of_file: &of_file, on_file: runs, runs, versioned: false };
            rolled_back(records, &asked).map(|back| back.source)
        };
        let record = |name: &str, key: Value, before: Value, after: Value| {
            json!({"name": name, "key": key, "before": before, "after": after})
        };
        // a table that has a row `-`: `-` is that row, and null the whole
        let runs = "T = {\"-\": 2}\n";
        let records = [
            record("T", json!("-"), json!(1), json!(2)),
            record("T", Value::Null, json!({"-": 9}), json!({"-": 2})),
        ];
        assert_eq!(rolled("T", Some("-"), runs, &records).unwrap(), "T = {\"-\": 1}\n");
        assert_eq!(rolled("T", None, runs, &records).unwrap(), "T = {\"-\":9}\n");
        // a rule of a mapping
        let runs = "M = {lines: {map: {sku: \"b\", qty: \"n\"}}} # map\n";
        let records = [record("M", json!("lines/map/sku"), json!("a"), json!("b"))];
        let gives = "M = {lines: {map: {sku: \"a\", qty: \"n\"}}} # map\n";
        assert_eq!(rolled("M", Some("lines/map/sku"), runs, &records).unwrap(), gives);
        assert!(rolled("M", Some("lines/map/qty"), runs, &records).is_err());
        assert!(rolled("M", None, runs, &records).is_err());
    }

    #[test]
    fn what_came_before_a_version_of_another_file_is_over() {
        let on = |record: Value, file: u32| with(record, "parent", json!(versions::hash_content(&price(file))));
        let evicted = json!({"kind": "overlay-evicted", "reason": "superseded", "file": FILE});
        // the file held 10, then a deploy brought 12 under a promoted 25
        let promotes = [on(promote(10, 25), 10), on(promote(12, 30), 12)];
        let after = [promotes[0].clone(), promotes[1].clone(), on(rollback(30, 12), 12)];
        for records in [after.to_vec(), vec![after[0].clone(), evicted, after[1].clone(), after[2].clone()]] {
            let why = back(&records, &price(12), &price(12), false, true).unwrap_err();
            assert!(why.starts_with("nothing to roll back"), "{why}");
        }
        assert_eq!(back(&promotes, &price(12), &price(30), true, true).unwrap().restored, Some(json!(12)));
        // a change of the file, then a version on it: both steps are taken back
        let both = [promote(1, 2), on(promote(2, 3), 2)];
        assert_eq!(back(&both, &price(2), &price(3), true, true).unwrap().restored, Some(json!(2)));
        let once = [both[0].clone(), both[1].clone(), on(rollback(3, 2), 2)];
        assert_eq!(back(&once, &price(2), &price(2), false, true).unwrap().restored, Some(json!(1)));
        // an intent ends nothing, whatever file it was made from
        let intent = on(with(promote(2, 99), "kind", json!(PROMOTE_INTENT)), 11);
        let refused = [promote(1, 2), intent];
        assert_eq!(back(&refused, &price(2), &price(2), false, true).unwrap().restored, Some(json!(1)));
        // a change of another literal, made from another file, ends it too
        let other = on(with(promote(5, 6), "name", json!("LIMIT")), 11);
        assert!(back(&[promote(1, 12), other], &price(12), &price(12), false, true).is_err());
    }

    #[test]
    fn an_eviction_of_the_version_ends_what_came_before_it() {
        let unnamed = |record: Value| with(record, "file", Value::Null);
        let promotes = [unnamed(promote(10, 25)), unnamed(promote(25, 30))];
        // as v0.8.0 writes one, and as the changeover does
        for eviction in [
            json!({"kind": "overlay-evicted", "unit": "flow:price", "parent": "p", "baseline": "b"}),
            json!({"kind": "overlay-evicted", "reason": "changeover", "key": "flow_price", "parent": "p"}),
        ] {
            let mut records = promotes.to_vec();
            records.push(eviction);
            let why = back(&records, &price(10), &price(10), false, true).unwrap_err();
            assert!(why.starts_with("nothing to roll back"), "{why}");
            records.push(promote(10, 40));
            assert_eq!(back(&records, &price(10), &price(40), true, true).unwrap().restored, Some(json!(10)));
            // without a file, where two files give the name: not known to be ours
            let named = [promote(10, 25), records[2].clone()];
            assert_eq!(back(&named, &price(10), &price(25), true, false).unwrap().restored, Some(json!(10)));
        }
    }

    #[test]
    fn a_record_is_of_the_file_whose_path_from_the_root_ends_it() {
        let here = |path: &str| matches!(path, "flows/price.vjs" | "packages/x/flows/price.vjs");
        for (named, file) in [
            ("flows/price.vjs", Some("flows/price.vjs")),
            ("./flows/price.vjs", Some("flows/price.vjs")),
            ("/srv/b/flows/price.vjs", Some("flows/price.vjs")),
            ("/srv/b/packages/x/flows/price.vjs", Some("packages/x/flows/price.vjs")),
            ("/srv/packages/y/flows/price.vjs", Some("flows/price.vjs")),
            ("/srv/b/flows/other.vjs", None),
            // through a root that is given as a relative path
            ("my-root/flows/price.vjs", Some("flows/price.vjs")),
            ("my-root/packages/x/flows/price.vjs", Some("packages/x/flows/price.vjs")),
            // from the root, of a package that is not here: not the root's flow
            ("packages/y/flows/price.vjs", Some("packages/y/flows/price.vjs")),
        ] {
            assert_eq!(named_file(named, here).as_deref(), file, "{named}");
        }
        // a promote, a rollback and an eviction recorded on another root
        let whole = |record: Value| with(record, "file", json!("/srv/b/flows/price.vjs"));
        let of_file = |named: Option<&str>| named.is_some_and(|named| named_file(named, here).as_deref() == Some(FILE));
        let asked = Asked { name: "PRICE", key: None, of_file: &of_file, on_file: &price(10), runs: &price(25), versioned: true };
        let mut records = vec![whole(promote(10, 25)), whole(promote(25, 30)), whole(rollback(30, 25))];
        assert_eq!(rolled_back(&records, &asked).unwrap().restored, Some(json!(10)));
        records.push(whole(json!({"kind": "overlay-evicted", "file": FILE})));
        assert!(rolled_back(&records, &asked).unwrap_err().starts_with("nothing to roll back"));
    }

    #[test]
    fn a_step_that_is_undone_already_is_passed_over() {
        // 1, 2, 3, then 2 put back by hand: 1, then nothing left
        let records = [promote(1, 2), promote(2, 3)];
        let got = back(&records, &price(2), &price(2), false, true).unwrap();
        assert_eq!((got.restored, got.promote_ts), (Some(json!(1)), json!(2)));
        let named = |before, after, ts: u32| with(rollback(before, after), "rolled_back_promote_ts", json!(ts));
        let after = [records[0].clone(), records[1].clone(), named(2, 1, 2)];
        let why = back(&after, &price(1), &price(1), false, true).unwrap_err();
        assert!(why.starts_with("nothing to roll back"), "{why}");
        // a rollback to 25 landed and its last record is missing
        assert_eq!(back(&[promote(10, 25), promote(25, 30)], &price(10), &price(25), true, true).unwrap().restored, Some(json!(10)));
        // 10 to 25, 25 to 10, 10 to 25: three rollbacks
        let mut records = vec![promote(10, 25), promote(25, 10), with(promote(10, 25), "ts", json!(26))];
        let mut holds = 25;
        for gives in [10, 25, 10] {
            let got = back(&records, &price(holds), &price(holds), false, true).unwrap();
            assert_eq!(got.restored, Some(json!(gives)));
            records.push(with(rollback(holds, gives), "rolled_back_promote_ts", got.promote_ts));
            holds = gives;
        }
        assert!(back(&records, &price(10), &price(10), false, true).is_err());
        // two promotes of one second: the one taken back is the one passed
        let second = |record: Value| with(record, "ts", json!(7));
        let records = [second(promote(1, 2)), second(promote(2, 3)), named(2, 1, 7)];
        assert!(back(&records, &price(1), &price(1), false, true).unwrap_err().starts_with("nothing to roll back"));
        // every step is undone
        let why = back(&[promote(1, 2)], &price(1), &price(1), false, true).unwrap_err();
        assert!(why.contains("already holds"), "{why}");
    }

    #[test]
    fn a_flow_with_more_records_than_are_read_says_so() {
        let mut records = vec![promote(1, 2)];
        records.resize(READ, with(promote(5, 6), "name", json!("LIMIT")));
        assert!(back(&records, &price(2), &price(2), false, true).is_ok());
        records.push(records[1].clone());
        let why = back(&records, &price(2), &price(2), false, true).unwrap_err();
        assert!(why.ends_with("among the last 500 records of this flow"), "{why}");
    }

    #[test]
    fn the_value_of_a_pair_that_names_a_credential_comes_back_from_the_file() {
        let row = |value: &str| format!("ROW = {{\"name\": \"password\", \"value\": \"{value}\"}}\n");
        let (on_file, runs) = (row("kv-file"), row("kv-new"));
        let (before, after) = (json!("kv-file"), json!("kv-new"));
        let promote = Promote {
            file: FILE, name: "ROW", key: &json!("value"), before: Some(&before), after: &after, actor: "panel",
            parent: None, takes_back: None, pair: paired(&runs, "ROW", Some("value")),
        };
        let record = masked(&promote.record("flow:price"));
        assert!(!record.to_string().contains("kv-"), "{record}");
        let of_file = |_: Option<&str>| true;
        let asked = Asked { name: "ROW", key: Some("value"), of_file: &of_file, on_file: &on_file, runs: &runs, versioned: true };
        let got = rolled_back(&[record], &asked).unwrap();
        assert_eq!((got.restored, got.source, got.gives_file), (Some(before), on_file.clone(), true));
    }

    #[test]
    fn a_value_that_no_promote_wrote_is_left() {
        let refused = "nothing to roll back: PRICE holds a value that no promote of it wrote";
        for versioned in [false, true] {
            let why = back(&[promote(1, 2)], &price(40), &price(40), versioned, true).unwrap_err();
            assert!(why.starts_with(refused), "{why}");
        }
        // a deploy's value between two promotes: the newer is taken back, and
        // the older one's value was never put in place of the deploy's
        let records = [promote(1, 2), promote(7, 8), rollback(8, 7)];
        let why = back(&records, &price(7), &price(7), false, true).unwrap_err();
        assert!(why.starts_with(refused), "{why}");
    }

    #[test]
    fn a_deploy_that_keeps_the_promoted_value_is_taken_back() {
        let deployed = format!("{}# deployed\n", price(2));
        let got = back(&[promote(1, 2)], &deployed, &deployed, false, true).unwrap();
        assert_eq!((got.restored, got.was), (Some(json!(1)), Some(json!(2))));
        // two numbers are one by their value
        let got = back(&[promote(1, 2)], "PRICE = 2.0\n", "PRICE = 2.0\n", false, true).unwrap();
        assert_eq!(got.restored, Some(json!(1)));
    }

    #[test]
    fn a_masked_value_is_compared_as_the_audit_keeps_it() {
        let url = |user: &str| format!("PRICE = \"postgres://{user}:pw@db/x\"\n");
        let record = json!({"file": FILE, "name": "PRICE", "key": "-", "before": 1,
            "after": "postgres://ann:<masked>@db/x", "masked": ["after"]});
        assert_eq!(back(&[record.clone()], &url("ann"), &url("ann"), false, true).unwrap().restored, Some(json!(1)));
        assert!(back(&[record], &url("bob"), &url("bob"), false, true).is_err());
    }

    #[test]
    fn a_row_whose_whole_table_was_promoted_since_is_left() {
        let runs = "T = {\"a\": 3}\n";
        let records = [
            json!({"name": "T", "key": "a", "before": 1, "after": 2}),
            json!({"name": "T", "key": null, "before": {"a": 2}, "after": {"a": 3}}),
        ];
        let of_file = |_: Option<&str>| true;
        let asked = Asked { name: "T", key: Some("a"), of_file: &of_file, on_file: runs, runs, versioned: false };
        assert!(rolled_back(&records, &asked).unwrap_err().contains("no promote of it wrote"));
    }

    #[test]
    fn a_version_goes_back_to_its_file() {
        // two promotes over the file's 10, then two rollbacks
        let two = [promote(10, 25), promote(25, 30)];
        let first = back(&two, &price(10), &price(30), true, true).unwrap();
        assert_eq!((first.restored, first.source, first.gives_file), (Some(json!(25)), price(25), false));
        let one = [promote(10, 25), promote(25, 30), rollback(30, 25)];
        let second = back(&one, &price(10), &price(25), true, true).unwrap();
        assert_eq!((second.restored, second.source, second.gives_file), (Some(json!(10)), price(10), true));
        // the value of before, whatever the file holds
        let last = back(&[promote(3, 25)], &price(10), &price(25), true, true).unwrap();
        assert_eq!((last.restored, last.source, last.gives_file), (Some(json!(3)), price(3), false));
        // a whole version approved with PRICE 40 and LIMIT 7, then PRICE 45
        let approved = |price: u32| format!("PRICE = {price}\nLIMIT = 7\n");
        let got = back(&[promote(40, 45)], "PRICE = 10\nLIMIT = 1\n", &approved(45), true, true).unwrap();
        assert_eq!((got.source, got.gives_file), (approved(40), false));
        // a version that differs by something else stays a version
        let longer = |value| format!("{}# tuned\n", price(value));
        let got = back(&[promote(10, 25)], &price(10), &longer(25), true, true).unwrap();
        assert_eq!((got.source, got.gives_file), (longer(10), false));
    }

    #[test]
    fn a_key_a_promote_added_is_taken_out() {
        for (before, after) in [
            ("C = {\"high\": \"P1\"}\n", "C = {\"high\": \"P1\", \"low\": \"P2\"}\n"),
            ("C = {}\n", "C = {\"low\": \"P2\"}\n"),
            ("C = {\n  \"high\": \"P1\" # first\n}\n", "C = {\n  \"high\": \"P1\", # first\n  \"low\": \"P2\"\n}\n"),
            // rows that end with a comma, and lines that end with CRLF
            ("C = {\n  \"high\": \"P1\",\n}\n", "C = {\n  \"high\": \"P1\",\n  \"low\": \"P2\",\n}\n"),
            ("C = {\r\n  \"high\": \"P1\"\r\n}\r\n", "C = {\r\n  \"high\": \"P1\",\r\n  \"low\": \"P2\"\r\n}\r\n"),
        ] {
            assert_eq!(vjs::set_literal(before, "C", Some("low"), &json!("P2")).unwrap(), after);
            let records = [json!({"name": "C", "key": "low", "file": FILE, "before": null, "absent": true, "after": "P2"})];
            let of_file = |_: Option<&str>| true;
            let asked = Asked { name: "C", key: Some("low"), of_file: &of_file, on_file: after, runs: after, versioned: false };
            let got = rolled_back(&records, &asked).unwrap();
            assert_eq!((got.source.as_str(), got.restored), (before, None));
        }
        // a record that does not say the key was absent holds its null
        let held = "C = {\"low\": \"P2\"}\n";
        let records = [json!({"name": "C", "key": "low", "file": FILE, "before": null, "after": "P2"})];
        let of_file = |_: Option<&str>| true;
        let asked = Asked { name: "C", key: Some("low"), of_file: &of_file, on_file: held, runs: held, versioned: false };
        assert_eq!(rolled_back(&records, &asked).unwrap().source, "C = {\"low\": null}\n");
        // an entry taken out of the middle of a table leaves the others
        let table = "C = {\n  \"a\": 1,\n  \"b\": 2,\n  \"c\": 3\n}\n";
        assert_eq!(vjs::remove_key(table, "C", "b").unwrap(), "C = {\n  \"a\": 1,\n  \"c\": 3\n}\n");
        assert_eq!(vjs::remove_key(table, "C", "a").unwrap(), "C = {\n  \"b\": 2,\n  \"c\": 3\n}\n");
        assert_eq!(vjs::remove_key("C = {\"a\": {\"x\": 1}, \"b\": 2}\n", "C", "a").unwrap(), "C = {\"b\": 2}\n");
        assert_eq!(vjs::remove_key(table, "C", "z").unwrap(), table);
        // `-` is a row when the table has one
        assert_eq!(vjs::remove_key("C = {\"-\": 1, \"b\": 2}\n", "C", "-").unwrap(), "C = {\"b\": 2}\n");
        assert_eq!(vjs::remove_key(table, "C", "-").unwrap(), table);
        // a promote adds no rule of a mapping: none is taken out
        let mapping = "M = {lines: {map: {sku: \"a\"}}}\n";
        assert_eq!(vjs::remove_key(mapping, "M", "lines/map/sku").unwrap(), mapping);
    }

    #[test]
    fn a_value_the_audit_did_not_keep_is_not_put_back() {
        let masked = json!({"file": FILE, "name": "PRICE", "key": "-", "before": "<masked>", "after": "<masked>", "masked": ["before", "after"]});
        let why = back(&[masked.clone()], &price(2), &price(2), false, true).unwrap_err();
        assert!(why.contains("the former value of PRICE was not kept"), "{why}");
        // the newest that stands, once the one after it was taken back
        let after = [masked.clone(), promote(5, 2), rollback(2, 5)];
        let why = back(&after, &price(2), &price(2), false, true).unwrap_err();
        assert!(why.contains("the former value of PRICE was not kept"), "{why}");
        // a version's last step takes the file's value, when it reads the same
        let runs = "PRICE = 2\n";
        let at = |user: &str| format!("PRICE = \"postgres://{user}:pw@db/x\"\n");
        let kept = json!({"file": FILE, "name": "PRICE", "key": "-", "before": "postgres://ann:<masked>@db/x", "after": 2, "masked": ["before"]});
        assert!(back(&[kept.clone()], &at("ann"), runs, true, true).unwrap().gives_file);
        for (file, versioned) in [(at("bob"), true), (at("ann"), false), ("PRICE = 1\n".to_string(), true)] {
            let why = back(&[kept.clone()], &file, runs, versioned, true).unwrap_err();
            assert!(why.contains("the former value of PRICE was not kept"), "{why}");
        }
        // and not when an older step stands
        assert!(back(&[promote(1, 2), kept], &at("ann"), runs, true, true).is_err());
    }
}
