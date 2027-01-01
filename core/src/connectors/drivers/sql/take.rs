//! What `sql-poll` keeps on the bus of the rows that it takes.
//!
//! A take is one transaction: its rows are published, and then it is
//! committed. Undone, its rows are still in the table and come again, with
//! others perhaps, and each is to have the id that it was published under. So
//! the ids are written on the bus before anything is published under them. The
//! number of the transaction is written with them: whoever goes on, after a
//! stop too, asks the server how that transaction ended.
//!
//! Nothing here asks the database.

use std::collections::{HashMap, VecDeque};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use ring::digest::{digest, Context, SHA256};
use serde_json::{json, Value};
use vejas_connector::offsets::open_offset_store;

use crate::bus;
use crate::connectors::drivers::key_token;

/// The most rows that are kept of takes that were undone. With as many of the
/// take itself, the record is under a message of the bus (1 MiB).
pub(super) const OWED_MAX: usize = 10_000;
/// How long rows are owed once takes go through again, in microseconds. One
/// that has not come by then has changed, or has gone. The day its text comes
/// back it is another message, which its former id would have taken for a copy.
const OWED_FOR: u64 = 120_000_000;

/// The bytes of a row in the record: its digest, then its id.
const ROW: usize = 32;
/// More than what the record writes beside its rows.
const REST: usize = 128;
/// No clock gives a later time.
const LAST_MARK: u64 = i64::MAX as u64;

/// A row: what tells its text from another one, and the id of its message.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Row {
    digest: [u8; 16],
    id: [u8; 16],
}

impl Row {
    /// The id of its message, of the unit whose place is `place`.
    pub(super) fn id(&self, place: &str) -> String {
        let hex: String = self.id.iter().map(|byte| format!("{byte:02x}")).collect();
        format!("sql:{place}:{hex}")
    }
}

/// A take, as it is written before any of its rows is published.
#[derive(Clone, PartialEq, Debug, Default)]
pub(super) struct Record {
    /// What no other take of the unit has: when it was, in microseconds since
    /// 1970, and more than that of the take before.
    mark: u64,
    /// The number of its transaction.
    pub(super) number: Option<u64>,
    /// Its rows, in the order that the statement gave.
    pub(super) rows: Vec<Row>,
    /// Those of takes before it that were undone, and that came again neither
    /// in a take that was committed nor in this one. The oldest come first.
    owed: Vec<Row>,
    /// The mark of the first take after the last one that was undone. 0: none
    /// was made yet.
    since: u64,
}

/// The first 16 bytes of a digest.
fn half(whole: &[u8]) -> [u8; 16] {
    std::array::from_fn(|at| whole[at])
}

impl Record {
    /// The take after this one, whose end is known ([`Record::undone`] was
    /// called if it was undone): what the transaction `number` took at `now`,
    /// whose rows are known by these texts.
    ///
    /// A row that is owed has the id that it had. Any other one has the digest
    /// of the take's mark, its text, and how many equal rows that are not owed
    /// stand before it. So the same text, sent again on purpose, is another
    /// message. Those that are still owed after [`OWED_FOR`] are let go.
    pub(super) fn next<'a>(&self, now: u64, number: Option<u64>, texts: impl Iterator<Item = &'a [u8]>) -> Record {
        let mark = now.max(self.mark + 1);
        let mut owed: HashMap<[u8; 16], VecDeque<usize>> = HashMap::new();
        for (at, row) in self.owed.iter().enumerate() {
            owed.entry(row.digest).or_default().push_back(at);
        }
        let mut came = vec![false; self.owed.len()];
        let mut ranks: HashMap<[u8; 16], u64> = HashMap::new();
        let rows = texts.map(|text| {
            let whole = digest(&SHA256, text);
            let digest = half(whole.as_ref());
            if let Some(at) = owed.get_mut(&digest).and_then(VecDeque::pop_front) {
                came[at] = true;
                return self.owed[at];
            }
            let rank = ranks.entry(digest).or_default();
            let mut id = Context::new(&SHA256);
            id.update(&mark.to_be_bytes());
            id.update(whole.as_ref());
            id.update(&rank.to_be_bytes());
            *rank += 1;
            Row { digest, id: half(id.finish().as_ref()) }
        });
        let rows = rows.collect();
        let since = if self.since == 0 { mark } else { self.since };
        let stays = mark - since <= OWED_FOR;
        let owed = self.owed.iter().zip(came).filter(|(_, came)| stays && !came).map(|(row, _)| *row).collect();
        Record { mark, number, rows, owed, since }
    }

    /// It was undone: its rows are still in the table, and are owed. How many
    /// of the oldest are let go, for which there is no place.
    pub(super) fn undone(&mut self) -> usize {
        self.since = 0;
        self.owed.append(&mut self.rows);
        self.owes_at_most(OWED_MAX)
    }

    fn owes_at_most(&mut self, most: usize) -> usize {
        let gone = self.owed.len().saturating_sub(most);
        self.owed.drain(..gone);
        gone
    }

    /// Whether a row that comes again is known by the id that it had.
    pub(super) fn owes(&self) -> bool {
        !self.owed.is_empty()
    }

    /// What is written once a take has given no row: all that was in the table
    /// was seen, and nothing is owed.
    pub(super) fn settled(&self) -> Record {
        Record { mark: self.mark, ..Record::default() }
    }

    /// Whether `next` has the rows of this take, in any order.
    pub(super) fn same_rows(&self, next: &Record) -> bool {
        let sorted = |rows: &[Row]| {
            let mut digests: Vec<_> = rows.iter().map(|row| row.digest).collect();
            digests.sort_unstable();
            digests
        };
        self.rows.len() == next.rows.len() && sorted(&self.rows) == sorted(&next.rows)
    }

    /// As the bus keeps it, in `room` bytes, and how many of the oldest rows
    /// that are owed are let go for that. An error when its own rows are more
    /// than that.
    pub(super) fn written(&mut self, room: usize) -> Result<(String, usize), String> {
        let bytes = REST + in_base64(self.rows.len() * ROW);
        let Some(left) = room.checked_sub(bytes) else {
            return Err(format!("the record of a take of {} rows is {bytes} bytes, and the bus takes {room}: put a smaller limit", self.rows.len()));
        };
        let gone = self.owes_at_most(left / 4 * 3 / ROW);
        let packed = |rows: &[Row]| B64.encode(rows.iter().flat_map(|row| [row.digest, row.id]).flatten().collect::<Vec<u8>>());
        let record = json!({"mark": self.mark, "number": self.number, "since": self.since, "rows": packed(&self.rows), "owed": packed(&self.owed)});
        Ok((record.to_string(), gone))
    }

    /// What `bytes` hold of a take. An error says that they are damaged.
    fn read(bytes: &[u8]) -> Result<Record, String> {
        let record: Value = serde_json::from_slice(bytes).map_err(|_| "it is no JSON")?;
        let rows = |name: &str| {
            let packed = record[name].as_str().and_then(|text| B64.decode(text).ok()).filter(|bytes| bytes.len() % ROW == 0);
            let packed = packed.ok_or_else(|| format!("its {name} are not as they were written"))?;
            Ok::<_, String>(packed.chunks_exact(ROW).map(|row| Row { digest: half(row), id: half(&row[16..]) }).collect())
        };
        // far under what a number holds: each take has one that is more
        let time = |name: &str| record[name].as_u64().filter(|time| *time <= LAST_MARK).ok_or(format!("its {name} is no time"));
        let mark = time("mark")?;
        let number = match &record["number"] {
            Value::Null => None,
            number => Some(number.as_u64().ok_or("its number is none")?),
        };
        Ok(Record { mark, number, rows: rows("rows")?, owed: rows("owed")?, since: time("since")?.min(mark) })
    }
}

/// The length of `bytes` bytes in base64.
fn in_base64(bytes: usize) -> usize {
    bytes.div_ceil(3) * 4
}

/// The record of a unit on the bus, under a key of its own beside the schedules.
pub(super) struct Kept {
    js: bus::JetStream,
    bucket: Option<bus::Kv>,
    key: String,
    /// The last write of the key, as this instance read or made it. None when
    /// that is not known.
    revision: Option<u64>,
}

impl Kept {
    /// That of the unit whose place is `place`: a file that is renamed keeps
    /// it.
    pub(super) fn of(js: &bus::JetStream, place: &str) -> Kept {
        Kept { js: js.clone(), bucket: None, key: format!("sql.{}", key_token(place)), revision: None }
    }

    /// Whether the bus holds what was read or written last, as far as this
    /// instance knows.
    pub(super) fn is_known(&self) -> bool {
        self.revision.is_some()
    }

    fn bucket(&mut self) -> Result<&bus::Kv, String> {
        if self.bucket.is_none() {
            self.bucket = Some(open_offset_store(&self.js)?);
        }
        Ok(self.bucket.as_ref().expect("opened above"))
    }

    /// The record that the bus holds: none at the first take of a unit, which
    /// is an empty one. One that is damaged is empty too, and `say` is told of
    /// it.
    pub(super) fn read(&mut self, say: impl FnOnce(String)) -> Result<Record, String> {
        let key = self.key.clone();
        let last = self.bucket()?.last(&key)?;
        self.revision = Some(last.as_ref().map_or(0, |last| last.revision));
        let Some(bytes) = last.and_then(|last| last.value) else { return Ok(Record::default()) };
        Ok(Record::read(&bytes).unwrap_or_else(|why| {
            say(format!("the record of its last take, {key}, cannot be read: {why}. A row that was published and not taken out of its table comes again under another id"));
            Record::default()
        }))
    }

    /// Writes `record` over the one that was read or written last, and over no
    /// other: an instance that another one has replaced writes nothing. After
    /// an error nobody knows what the bus holds, which is read again.
    pub(super) fn write(&mut self, record: &str) -> Result<(), String> {
        let revision = self.revision.take().ok_or("which record the bus holds is not known")?;
        let key = self.key.clone();
        let written = self.bucket()?.update_answered(&key, record, revision);
        self.revision = Some(written.map_err(|unwritten| unwritten.error)?);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
