//! What `sql-poll` keeps on the bus of the rows that it takes.
//!
//! A take is one transaction: its rows are published, and then it is
//! committed. Undone, its rows are still in the table and come again, with
//! others perhaps, and each is to have the id that it was published under. So
//! the ids are written on the bus before anything is published under them. The
//! number of the transaction is written with them: whoever goes on, after a
//! stop too, asks the server how that transaction ended.
//!
//! An id is kept for a row that comes again as it was. One that has changed
//! since is published as it is now, and ends what was kept of it: when it
//! changes back, its message is no copy of the first one. What tells it from
//! the others is the key of its table, where the statement gives it.
//!
//! A message that was sent in a take that was undone may still be on its way.
//! So the id of a state that is over is kept as a former one of its row, under
//! which its next state is offered: the bus stores one message of an id. A row
//! that was published under a former id has not answered for its own one,
//! which is a former one once its take is committed.
//!
//! Nothing here asks the database.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use ring::digest::{digest, Context, SHA256};
use serde_json::{json, Value};
use vejas_connector::offsets::open_offset_store;

use crate::bus;
use crate::connectors::drivers::key_token;

/// The most rows that are kept of takes that were undone, and the most former
/// ids.
pub(super) const OWED_MAX: usize = 10_000;
/// How long rows are owed once takes go through again, in microseconds. One
/// that has not come by then has changed, or has gone. The day its text comes
/// back it is another message, which its former id would have taken for a copy.
const OWED_FOR: u64 = 120_000_000;

/// The bytes of a row in the record: its digest, its id, and what tells it
/// from the others.
const ROW: usize = 40;
/// The bytes of a former id: what tells its row, and the id.
const PAST: usize = 24;
/// More than what the record writes before its rows.
const REST: usize = 128;
/// No clock gives a later time.
const LAST_MARK: u64 = i64::MAX as u64;

/// What tells a row from the others of its table, whatever becomes of it: a
/// digest of its key. Zeros when nothing says it.
pub(super) type Which = [u8; 8];

/// [`Which`], by the values of a row's key.
pub(super) fn which<'a>(key: impl Iterator<Item = Option<&'a str>>) -> Which {
    let mut all = Context::new(&SHA256);
    for value in key {
        all.update(&value.map_or(u64::MAX, |value| value.len() as u64).to_be_bytes());
        all.update(value.unwrap_or_default().as_bytes());
    }
    let whole = all.finish();
    std::array::from_fn(|at| whole.as_ref()[at])
}

/// A row: what tells its text from another one, the id of its message, and
/// what tells it from the other rows.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Row {
    digest: [u8; 16],
    id: [u8; 16],
    which: Which,
}

impl Row {
    /// The id of its message, of the unit whose place is `place`.
    pub(super) fn id(&self, place: &str) -> String {
        named(place, &self.id)
    }
}

fn named(place: &str, id: &[u8; 16]) -> String {
    let hex: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("sql:{place}:{hex}")
}

/// What tells these rows from the others, for those where something does.
fn whose(rows: &[Row]) -> HashSet<Which> {
    rows.iter().map(|row| row.which).filter(|which| *which != Which::default()).collect()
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
    pub(super) owed: Vec<Row>,
    /// The former ids of rows, each with what tells its row from the others:
    /// those of states that are over, and once a take was committed, for a row
    /// that had some, the id that the take gave it alone. The oldest come
    /// first.
    past: Vec<(Which, [u8; 16])>,
    /// The mark of the first take after the last one that was undone. 0: none
    /// was made yet.
    since: u64,
}

/// What a turn has given, as far as it takes to see that its table begins
/// again: the texts of the rows of its first take, and those of a later one,
/// which is another one at the second take, at the fourth, at the eighth and so
/// on. Rows that come again for ever are met so, however many takes their round
/// has.
#[derive(Default)]
pub(super) struct Round {
    takes: u64,
    first: HashSet<[u8; 16]>,
    later: HashSet<[u8; 16]>,
}

impl Round {
    /// `take` was committed.
    pub(super) fn add(&mut self, take: &Record) {
        self.takes += 1;
        if self.takes.is_power_of_two() {
            let kept = if self.takes == 1 { &mut self.first } else { &mut self.later };
            *kept = take.rows.iter().map(|row| row.digest).collect();
        }
    }

    /// Whether `take` has a row that is equal to one of those kept.
    pub(super) fn has_one_of(&self, take: &Record) -> bool {
        take.rows.iter().any(|row| self.first.contains(&row.digest) || self.later.contains(&row.digest))
    }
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
    /// message.
    ///
    /// A row that comes with another text is owed no more as it was, whatever
    /// becomes of this take: a later state of it is published, and the id that
    /// it had is a former one. Several rows
    /// can have one key, as the lines of an order that a statement joins: what
    /// one of them still says is owed. Those that are still owed after
    /// [`OWED_FOR`] are let go, and the former ids with them.
    pub(super) fn next<'a>(&self, now: u64, number: Option<u64>, rows: impl Iterator<Item = (&'a [u8], Which)>) -> Record {
        let mark = now.max(self.mark + 1);
        let mut owed: HashMap<[u8; 16], VecDeque<usize>> = HashMap::new();
        for (at, row) in self.owed.iter().enumerate() {
            owed.entry(row.digest).or_default().push_back(at);
        }
        let mut came = vec![false; self.owed.len()];
        let mut ranks: HashMap<[u8; 16], u64> = HashMap::new();
        let rows = rows.map(|(text, which)| {
            let whole = digest(&SHA256, text);
            let digest = half(whole.as_ref());
            if let Some(at) = owed.get_mut(&digest).and_then(VecDeque::pop_front) {
                came[at] = true;
                return Row { which, ..self.owed[at] };
            }
            let rank = ranks.entry(digest).or_default();
            let mut id = Context::new(&SHA256);
            id.update(&mark.to_be_bytes());
            id.update(whole.as_ref());
            id.update(&rank.to_be_bytes());
            *rank += 1;
            Row { digest, id: half(id.finish().as_ref()), which }
        });
        let rows: Vec<Row> = rows.collect();
        let since = if self.since == 0 { mark } else { self.since };
        let texts: HashSet<[u8; 16]> = rows.iter().map(|row| row.digest).collect();
        let of_these = whose(&rows);
        let changed = |row: &Row| of_these.contains(&row.which) && !texts.contains(&row.digest);
        let (mut owed, mut past) = (Vec::new(), Vec::new());
        if mark - since <= OWED_FOR {
            past = self.past_left();
            for (row, _) in self.owed.iter().zip(came).filter(|(_, came)| !came) {
                match changed(row) {
                    true => past.push((row.which, row.id)),
                    false => owed.push(*row),
                }
            }
        }
        Record { mark, number, rows, owed, past, since }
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

    /// The former ids once its rows are committed: those of the rows that it
    /// does not have, and of each of its rows that had some, its own. A record
    /// whose take was undone has no rows, and keeps them all.
    fn past_left(&self) -> Vec<(Which, [u8; 16])> {
        if self.past.is_empty() {
            return Vec::new();
        }
        let committed = whose(&self.rows);
        let had: HashSet<Which> = self.past.iter().map(|(which, _)| *which).collect();
        let mut left: Vec<_> = self.past.iter().filter(|(which, _)| !committed.contains(which)).copied().collect();
        left.extend(self.rows.iter().filter(|row| had.contains(&row.which)).map(|row| (row.which, row.id)));
        left
    }

    /// The former ids of each row that has some, of the unit whose place is
    /// `place`: the oldest first.
    pub(super) fn former(&self, place: &str) -> HashMap<Which, Vec<String>> {
        let mut former: HashMap<Which, Vec<String>> = HashMap::new();
        for (which, id) in &self.past {
            former.entry(*which).or_default().push(named(place, id));
        }
        former
    }

    /// Whether a row that comes again is known by the id that it had.
    pub(super) fn owes(&self) -> bool {
        !self.owed.is_empty()
    }

    /// What is written once a take has given no row: all that was in the table
    /// was seen, and nothing is owed. What was owed may still be on its way,
    /// and ends when it would have.
    pub(super) fn settled(&self) -> Record {
        let mut past = self.past_left();
        past.extend(self.owed.iter().filter(|row| row.which != Which::default()).map(|row| (row.which, row.id)));
        Record { mark: self.mark, past, since: self.since, ..Record::default() }
    }

    /// Whether [`Record::settled`] ends something of it.
    pub(super) fn settles(&self, settled: &Record) -> bool {
        self.owes() || self.past != settled.past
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

    /// As the bus keeps it, in `room` bytes, and how many of the oldest ids are
    /// let go for that, former ones before those of rows that are owed. An
    /// error when its own rows are more than that.
    ///
    /// A line says what it is, and how many of each there are. Their bytes
    /// follow.
    pub(super) fn written(&mut self, room: usize) -> Result<(Vec<u8>, usize), String> {
        let bytes = REST + self.rows.len() * ROW;
        let Some(left) = room.checked_sub(bytes) else {
            return Err(format!("the record of a take of {} rows is {bytes} bytes, and the bus takes {room}: put a smaller limit", self.rows.len()));
        };
        let mut gone = self.owes_at_most(left / ROW);
        let most = ((left - self.owed.len() * ROW) / PAST).min(OWED_MAX);
        let over = self.past.len().saturating_sub(most);
        self.past.drain(..over);
        gone += over;
        let line = json!({"mark": self.mark, "number": self.number, "since": self.since, "rows": self.rows.len(), "owed": self.owed.len(), "past": self.past.len()});
        let mut written = format!("{line}\n").into_bytes();
        for row in self.rows.iter().chain(&self.owed) {
            written.extend([&row.digest[..], &row.id, &row.which].concat());
        }
        for (which, id) in &self.past {
            written.extend([&which[..], id].concat());
        }
        Ok((written, gone))
    }

    /// What `bytes` hold of a take. An error says that they are damaged.
    fn read(bytes: &[u8]) -> Result<Record, String> {
        let end = bytes.iter().position(|byte| *byte == b'\n').ok_or("it has no first line")?;
        let record: Value = serde_json::from_slice(&bytes[..end]).map_err(|_| "its first line is no JSON")?;
        let count = |name: &str| record[name].as_u64().filter(|count| *count <= OWED_MAX as u64).ok_or(format!("its {name} are not counted"));
        let (taken, owed, past) = (count("rows")? as usize, count("owed")? as usize, count("past")? as usize);
        let packed = &bytes[end + 1..];
        if packed.len() != (taken + owed) * ROW + past * PAST {
            return Err("its rows are not as many as it says".into());
        }
        let (packed, former) = packed.split_at((taken + owed) * ROW);
        let past = former.chunks_exact(PAST).map(|one| (std::array::from_fn(|at| one[at]), half(&one[8..]))).collect();
        let row = |row: &[u8]| Row { digest: half(row), id: half(&row[16..]), which: std::array::from_fn(|at| row[32 + at]) };
        let mut rows: Vec<Row> = packed.chunks_exact(ROW).map(row).collect();
        let owed = rows.split_off(taken);
        // far under what a number holds: each take has one that is more
        let time = |name: &str| record[name].as_u64().filter(|time| *time <= LAST_MARK).ok_or(format!("its {name} is no time"));
        let mark = time("mark")?;
        let number = match &record["number"] {
            Value::Null => None,
            number => Some(number.as_u64().ok_or("its number is none")?),
        };
        Ok(Record { mark, number, rows, owed, past, since: time("since")?.min(mark) })
    }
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
    /// an error nobody knows what the bus holds, which is read again. The bus
    /// is waited for `within` at most.
    pub(super) fn write(&mut self, record: &[u8], within: Duration) -> Result<(), String> {
        let revision = self.revision.take().ok_or("which record the bus holds is not known")?;
        let key = self.key.clone();
        let written = self.bucket()?.update_within(&key, record, revision, within);
        self.revision = Some(written.map_err(|unwritten| unwritten.error)?);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
