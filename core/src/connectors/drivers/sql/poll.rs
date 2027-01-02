//! The source that takes rows (Postgres). One statement takes them out of
//! their table and gives them, each one is published, and the transaction is
//! committed once the bus has every one: no row is taken without its message.
//! What fails on the way undoes the take, and its rows come again with a later
//! one, under the ids that they were published under ([`super::take`]). One that
//! has changed since is offered under its former ids first.
//!
//! The server has one take of a unit at a time ([`alone`]). When one begins,
//! the rows of any other are back in the table or gone from it, those of a
//! session that was lost too, and of an instance that was replaced.

use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ring::digest::{digest, SHA256};
use serde_json::Value;
use vejas_connector::envelope::{self, Envelope, MAX_BYTES};
use vejas_connector::settings::{joined, needed, text, whole, Setting, DAY_MS};
use vejas_connector::span::{now_nanos, Kind, Span};
use vejas_connector::{bus, trace, trace_preview, HopEvent};

use super::client::{self, Column, Ended, Opened, Place};
use super::pool::{self, Key, Session, Slot};
use super::statement::Statement;
use super::take::{which, Kept, Record, Round, Which, OWED_MAX};
use super::transaction::{self, Asked, Database, Given, Time, DATABASE, TIMEOUT_MS};
use crate::connectors::schedule::{self, First, Schedule};
use crate::connectors::{trust, Ctx, Driver};

/// `ROWS_MAX`, when a manifest has none.
const ROWS_MAX: u64 = 1_000;

static SQL_POLL: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("SQL", "the statement that takes rows and gives them: delete ... returning, or update ... returning of those that a mark says are to be sent"),
        needed("SUBJECT", "where each row is published"),
        schedule::interval("the seconds between two turns; a turn takes until nothing is left (60 when unset); not with CRON"),
        schedule::CRON,
        schedule::TIMEZONE,
        text("KEY_FIELD", "a column that gives the key of the messages"),
        text("TIME_FIELD", "a column that gives their time"),
        whole("ROWS_MAX", 1, OWED_MAX as u64, ROWS_MAX, "the most rows that one take may give"),
        whole("TIMEOUT_MS", 1, DAY_MS, TIMEOUT_MS, "how long a take lasts at most, with its publishing"),
    ];
    joined(&[DATABASE, &own, trust::SETTINGS])
});

/// How many rows leave before the bus has answered for them.
const AT_ONCE: usize = 1_000;
/// Until a take that has waited for another one in vain is tried again: a role
/// may give up a lock at once.
const LOOK: Duration = Duration::from_millis(500);
/// More than what the write of a key has beside its value.
const BESIDE: usize = 256;
/// Under this, a number of milliseconds is a day before March 1973, and more
/// likely a time in seconds.
const SECONDS_BELOW: i64 = 100_000_000_000;

/// What the transaction that is open has written, and how much of that it has
/// deleted, if the server counts it.
const WROTE: &str = "select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::text, coalesce(sum(n_tup_del), 0)::text, current_setting('track_counts') from pg_stat_xact_all_tables";

/// What is said while [`alone`] waits.
const HELD: &str = "another take of this unit has not ended on the database's server, and nothing is taken before it has";

/// What a statement has to do for its rows to be given once.
const FORMS: &str = "take them out with `delete from ... returning ...`, or mark them with `update ... set sent_at = now() where sent_at is null returning ...`";

pub(in crate::connectors) struct SqlPoll;

impl Driver for SqlPoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "Takes rows out of a table of a Postgres database with one statement, publishes each of them, and commits once the bus has them all: no row is taken without its message. It goes on until nothing is left, then waits for INTERVAL_SECS."
    }
    fn settings(&self) -> &'static [Setting] {
        &SQL_POLL
    }
    /// It connects and has the statement described. It does not run it, which
    /// would take the rows.
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let source = Source::of(ctx)?;
        let (_, reached, gives) = source.connect(source.time().end)?;
        Ok(format!("{reached}; gives {gives}; it was not run, as it takes the rows"))
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let mut poll = Poll::of(ctx)?;
        let beat = schedule::beat(ctx, 60, schedule::Missed::Once)?;
        // what is missing there is said at the start
        let reached = poll.start()?;
        let js = poll.js.clone();
        let words = beat.words();
        let mut schedule = Schedule::open(ctx, &js, beat, First::AtOnce);
        eprintln!("[{}] sql-poll {words}: {reached} -> {}{}", ctx.name, poll.subject, schedule.ahead());
        while let Some(due) = schedule.wait() {
            poll.turn();
            if ctx.alive() {
                schedule.polled(due, None);
            }
        }
        Ok(())
    }
}

/// The statement that `SQL` writes.
fn statement(sql: &str) -> Result<Statement, String> {
    let statement = Statement::read(sql, false).map_err(|why| format!("SQL: {why}"))?;
    let name = statement.names().next().map(|name| format!("SQL names a value, {{{name}}}: a source is given none"));
    name.map_or(Ok(statement), Err)
}

/// What is wrong with the literal that a file writes for `name`.
pub(crate) fn written(name: &str, value: &Value) -> Result<(), String> {
    match (name, value) {
        ("URL", Value::String(url)) => transaction::database(url).map(drop),
        ("SQL", Value::String(sql)) => statement(sql).map(drop),
        _ => Ok(()),
    }
}

/// What each take begins with: it waits until no other one of the unit is
/// alive on the server, whatever has become of whoever began it, and keeps any
/// other waiting until its own transaction has ended. It gives the transaction
/// no number. A unit is known by the root of its instance's subjects, as others
/// may use the database, and by its place there.
fn alone(root: &str, place: &str) -> Statement {
    let whole = digest(&SHA256, format!("sql-poll {root} {place}").as_bytes());
    let key = i64::from_be_bytes(std::array::from_fn(|at| whole.as_ref()[at]));
    Statement::read(&format!("select 1 from pg_advisory_xact_lock('{key}'::bigint)"), false).expect("one statement, without a value")
}

/// What a manifest asks for.
struct Source<'a> {
    ctx: &'a Ctx,
    database: Database,
    alone: Statement,
    statement: Statement,
    key_field: Option<String>,
    time_field: Option<String>,
    key: Key,
}

impl Source<'_> {
    fn of(ctx: &Ctx) -> Result<Source<'_>, String> {
        let config = &ctx.config;
        let database = transaction::database(&config.need("URL")?)?;
        let statement = statement(&config.need("SQL")?)?;
        super::tls_refused(config)?;
        let (key_field, time_field) = (config.str("KEY_FIELD"), config.str("TIME_FIELD"));
        Ok(Source { ctx, database, alone: alone(&ctx.subj_root, &ctx.place), statement, key_field, time_field, key: transaction::key(config, &ctx.name) })
    }

    fn time(&self) -> Time {
        Time::of(&self.ctx.config)
    }

    /// The place of its connection, which waits for a former run to give it
    /// back, and the one that is idle.
    fn slot(&self, fresh: bool, until: Instant) -> Result<(Slot, Option<Session>), String> {
        pool::take(&self.key, 1, fresh, until).ok_or_else(|| "its former run has not given back its connection".into())
    }

    fn place(&self) -> Result<Place, String> {
        transaction::place(&self.ctx.config, &self.database, self.ctx.service())
    }

    fn session(&self, until: Instant) -> Result<Session, String> {
        transaction::session(&self.place()?, &self.key, until).map_err(|error| error.why)
    }

    /// A new session, on which the statement was described: what it reached,
    /// and the columns that the statement gives.
    fn connect(&self, until: Instant) -> Result<(Session, String, String), String> {
        let place = self.place()?;
        let mut session = transaction::session(&place, &self.key, until).map_err(|error| error.why)?;
        let numbered = session.connection.describe(client::NUMBER, until);
        numbered.map_err(|error| match error.code.as_deref() {
            Some("42883") => "the server does not say the number of a transaction: PostgreSQL 13 or later is needed".into(),
            _ => error.why,
        })?;
        let described = transaction::describe(&mut session, &self.statement, true, until).map_err(|error| error.why)?;
        self.fits(&described.columns)?;
        let gives: Vec<String> = described.columns.iter().map(|one| transaction::typed(&session, &one.name, one.oid)).collect();
        session.described.insert(self.statement.text.clone(), described);
        let reached = transaction::reached(&session, &place);
        Ok((session, reached, gives.join(", ")))
    }

    /// Whether a statement that gives these columns is one of this source.
    fn fits(&self, columns: &[Column]) -> Result<(), String> {
        if columns.is_empty() {
            return Err("SQL gives no column, and there is nothing to publish: end it with `returning` and the columns of the message".into());
        }
        for (setting, field) in [("KEY_FIELD", &self.key_field), ("TIME_FIELD", &self.time_field)] {
            if let Some(field) = field.as_ref().filter(|field| columns.iter().all(|one| one.name != **field)) {
                let gives: Vec<&str> = columns.iter().map(|one| one.name.as_str()).collect();
                return Err(format!("{setting}: SQL gives no column {field:?}, it gives {}", gives.join(", ")));
            }
        }
        Ok(())
    }

    /// The message of a row that a transaction of this time took
    /// ([`Opened::times`]), whose key are the values `key` of it. Its id is not
    /// known yet.
    fn message(&self, columns: &[Column], row: Vec<Option<String>>, times: &[String], key: &[usize]) -> Message {
        let known_by = known_by(columns, &row, times);
        let which = if key.is_empty() { Which::default() } else { which(key.iter().map(|&at| row[at].as_deref())) };
        let row = transaction::document(columns, row);
        let mut envelope = Envelope::default();
        let (mut said, mut not_sent) = (None, Vec::new());
        let key = self.key_field.as_ref().and_then(|field| match &row[field] {
            Value::Null => None,
            Value::String(key) => Some(key.clone()),
            other => Some(other.to_string()),
        });
        if let Some(key) = key {
            match envelope::uncarried(&key) {
                Some(why) => not_sent.push(format!("key ({why})")),
                None if key.len() > MAX_BYTES => not_sent.push(format!("key ({} bytes, past {MAX_BYTES})", key.len())),
                None => envelope.key = Some(key),
            }
        }
        if let Some(field) = &self.time_field {
            (envelope.time, said) = time_of(field, &row[field]);
            envelope.time_from_field = envelope.time.is_some();
        }
        let payload = Bytes::from(row.to_string());
        let known_by = known_by.unwrap_or_else(|| payload.clone());
        Message { payload, known_by, which, envelope, said, not_sent }
    }
}

/// What a row is known by when it comes again, if that is not the whole row:
/// the time of its take, which the next one does not give, is left out. So a
/// row that is returned with the mark that it was just given (`sent_at =
/// now()`) is the one that was undone, or that stays where it is.
fn known_by(columns: &[Column], row: &[Option<String>], times: &[String]) -> Option<Bytes> {
    let stays = |value: &Option<String>| value.as_ref().is_none_or(|value| !times.contains(value));
    (!row.iter().all(stays)).then(|| {
        let stay = columns.iter().zip(row).filter(|(_, value)| stays(value));
        let (columns, row): (Vec<Column>, Vec<Option<String>>) = stay.map(|(column, value)| (column.clone(), value.clone())).unzip();
        transaction::document(&columns, row).to_string().into()
    })
}

/// The time that the value of the column `field` gives, in milliseconds, as
/// the other sources read theirs, and what is to be said of it.
fn time_of(field: &str, value: &Value) -> (Option<i64>, Option<String>) {
    let time = match value {
        Value::String(text) => envelope::rfc3339_millis(text),
        number => number.as_i64(),
    };
    let time = time.filter(|ms| *ms >= 0);
    let said = match time {
        None => Some(format!("{field} holds no time")),
        Some(ms) if value.is_number() && ms < SECONDS_BELOW => {
            Some(format!("{field} {ms} read as milliseconds: {}", envelope::rfc3339_of_millis(ms)))
        }
        Some(_) => None,
    };
    (time, said)
}

/// A row, as it is published.
struct Message {
    payload: Bytes,
    known_by: Bytes,
    which: Which,
    envelope: Envelope,
    /// What its hop says beside it.
    said: Option<String>,
    not_sent: Vec<String>,
}

/// Why a take gives nothing.
enum Missed {
    /// Another take of the unit goes on, and was waited for in vain.
    Held,
    Failed(String),
}

impl From<String> for Missed {
    fn from(why: String) -> Missed {
        Missed::Failed(why)
    }
}

/// The unit at work.
struct Poll<'a> {
    source: Source<'a>,
    bus: bus::Bus,
    js: bus::JetStream,
    subject: String,
    rows_max: u32,
    kept: Kept,
    /// The last take that the bus keeps, and what is owed.
    record: Record,
    /// The commit of that take left, and nobody has heard how it ended.
    unsure: bool,
    /// The primary keys of the tables that the statement gives columns of, as
    /// this turn has asked for them.
    keys: HashMap<u32, Vec<u16>>,
    /// What this turn has published and committed.
    given: Round,
    /// That a take gives rows again was said.
    again: bool,
    /// Why the last turn failed, which is said once.
    why: Option<String>,
}

impl<'a> Poll<'a> {
    fn of(ctx: &'a Ctx) -> Result<Poll<'a>, String> {
        let source = Source::of(ctx)?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let js = ctx.jetstream()?;
        Ok(Poll {
            bus: bus::connect(&ctx.nats_url)?,
            subject,
            rows_max: ctx.config.whole("ROWS_MAX")? as u32,
            kept: Kept::of(&js, &ctx.place),
            js,
            record: Record::default(),
            unsure: false,
            keys: HashMap::new(),
            given: Round::default(),
            again: false,
            why: None,
            source,
        })
    }

    /// Connects, and keeps the connection for the first take: what it reached.
    fn start(&self) -> Result<String, String> {
        let until = self.source.time().end;
        let (slot, _) = self.source.slot(true, until)?;
        let (session, reached, _) = self.source.connect(until)?;
        pool::give(slot, session);
        Ok(reached)
    }

    fn say(&self, why: &str) {
        eprintln!("[{}] {why}", self.source.ctx.name);
    }

    /// Why nothing is taken, until something is: a line when it is not what
    /// was said last.
    fn waits(&mut self, why: &str) {
        if self.why.as_deref() != Some(why) {
            self.say(why);
            self.source.ctx.host.trouble(&self.source.ctx.name, "take", Some(why));
            self.why = Some(why.into());
        }
    }

    /// One take after the other, until one gives no row, gives rows again or
    /// fails.
    fn turn(&mut self) {
        let ctx = self.source.ctx;
        self.keys.clear();
        self.given = Round::default();
        while ctx.alive() {
            match self.take() {
                Ok(more) => {
                    if self.why.take().is_some() {
                        ctx.host.trouble(&ctx.name, "take", None);
                        self.say("rows are taken again");
                    }
                    if !more {
                        return;
                    }
                }
                // what the unit's stop cuts is undone, and is no failure
                Err(_) if !ctx.alive() => return,
                // not put off by an interval: it ends within seconds
                Err(Missed::Held) => {
                    self.waits(HELD);
                    ctx.pause(LOOK);
                }
                Err(Missed::Failed(why)) => {
                    self.waits(&why);
                    ctx.failed(&self.subject, why);
                    return;
                }
            }
        }
    }

    /// One take. True when another one may find more.
    fn take(&mut self) -> Result<bool, Missed> {
        let time = self.source.time();
        let (slot, kept) = self.source.slot(false, time.end)?;
        let (mut session, opened) = {
            let given = |statement| Given { statement, values: &[], body: &[], least: 0 };
            let work = vec![given(&self.source.alone), given(&self.source.statement)];
            let asked = Asked { work, reads: false, rows_max: Some(self.rows_max) };
            transaction::opened(kept, || self.source.session(time.end), &asked, time)?
        };
        let (took, down) = match opened {
            Ok(opened) => (self.publish(&mut session, opened, time), false),
            // by the time of the take, or by one that the role has
            Err(error) if error.at == Some(0) && matches!(error.code.as_deref(), Some("57014" | "55P03")) => (Err(Missed::Held), false),
            Err(error) => (Err(Missed::Failed(error.why)), error.kind == client::Kind::Down),
        };
        // whatever failed, nothing is taken
        if took.is_err() {
            session.connection.undo(time.end);
        }
        if session.connection.at_rest() && !down {
            pool::give(slot, session);
        }
        took
    }

    /// Learns how the last take ended, where nobody has heard it. It has, since
    /// the one that is open began: see [`alone`].
    fn learn(&mut self, session: &mut Session, time: Time) -> Result<(), String> {
        if !self.kept.is_known() {
            let name = &self.source.ctx.name;
            let record = self.kept.read(|why| eprintln!("[{name}] {why}"));
            self.record = record.map_err(|why| format!("what the bus keeps of the last take cannot be read: {why}"))?;
            self.unsure = true;
        }
        if let Some(number) = self.record.number.filter(|_| self.unsure) {
            let ended = session.connection.how_ended(number, time.end);
            match ended.map_err(|error| format!("how the last take ended cannot be asked: {}", error.why))? {
                Ended::Done => {}
                Ended::Undone => self.undone(),
                Ended::Unknown => self.say(&format!(
                    "the last take, transaction {number}, is too old for the server to say how it ended, and is taken for done: if it was not, its rows come again under other ids"
                )),
            }
        }
        self.unsure = false;
        Ok(())
    }

    /// The last take was undone.
    fn undone(&mut self) {
        let gone = self.record.undone();
        self.let_go(gone);
    }

    /// The bytes that a record may take on the bus.
    fn room(&self) -> usize {
        self.js.max_payload().saturating_sub(BESIDE)
    }

    fn let_go(&self, gone: usize) {
        if gone > 0 {
            self.say(&format!("{gone} ids of rows of takes that were undone are past those that are kept: such a row may come twice under two ids, and a former state of it may come after its last one"));
        }
    }

    /// Publishes what the open transaction took, and commits it. After an
    /// error its caller undoes it, if it is still open.
    fn publish(&mut self, session: &mut Session, opened: Opened, time: Time) -> Result<bool, Missed> {
        let Opened { mut done, number, times } = opened;
        let done = done.pop().ok_or_else(|| "the server has not said what SQL did".to_string())?;
        if done.more {
            return Err(format!("SQL gives more than {} rows: put a `limit` in it, or raise ROWS_MAX", self.rows_max).into());
        }
        self.learn(session, time)?;
        if done.rows.is_empty() {
            self.nothing(time)?;
            session.connection.commit(time.end).map_err(|error| error.why)?;
            return Ok(false);
        }
        if number.is_none() {
            return Err(format!("SQL gives rows and writes nothing, and they would be published at each take: {FORMS}").into());
        }
        self.source.fits(&done.columns)?;
        let key = self.key(session, &done.columns, time)?;
        let mut messages: Vec<Message> = done.rows.into_iter().map(|row| self.source.message(&done.columns, row, &times, &key)).collect();
        let rows = messages.iter().map(|message| (&message.known_by[..], message.which));
        let mut next = self.record.next((now_nanos() / 1_000) as u64, number, rows);
        for (at, row) in next.rows.iter().enumerate() {
            let message = &mut messages[at];
            message.envelope.id = Some(row.id(&self.source.ctx.place));
            let (size, room) = (message.payload.len(), self.js.room(&message.envelope));
            if size > room {
                let which = self.which(at, message);
                return Err(format!("{which} is {size} bytes, and a message of the bus takes {room}: nothing is taken before it is shorter, or out of the table").into());
            }
        }
        // those of the take before, or some that this turn has given
        let back = self.record.same_rows(&next) || self.given.has_one_of(&next);
        let again = back && self.comes_again(session, messages.len(), time)?;
        // on the bus before any row of it is
        let (record, gone) = next.written(self.room())?;
        self.kept.write(&record, time.rest()).map_err(|why| format!("the bus does not keep what the take is: {why}"))?;
        self.let_go(gone);
        self.record = next;
        // its commit has not left: it is undone, whoever hears of it
        if let Err(why) = self.publish_rows(&mut messages, time) {
            self.undone();
            return Err(why.into());
        }
        if let Err(error) = session.connection.commit(time.end) {
            match error.left {
                true => self.unsure = true,
                false => self.undone(),
            }
            return Err(format!("its rows are published, and not committed: {}", error.why).into());
        }
        self.given.add(&self.record);
        Ok(!again)
    }

    /// Which of these columns tell a row from the others of its table: those
    /// of the primary key of each table that has one here. None when one of
    /// them is missing: two rows could then be taken for one.
    fn key(&mut self, session: &mut Session, columns: &[Column], time: Time) -> Result<Vec<usize>, String> {
        let mut all = Vec::new();
        for (at, column) in columns.iter().enumerate().filter(|(_, column)| column.of.0 != 0) {
            let (table, number) = column.of;
            if !self.keys.contains_key(&table) {
                let key = session.connection.key_of(table, time.end);
                self.keys.insert(table, key.map_err(|error| format!("the key of its table cannot be asked: {}", error.why))?);
            }
            let key = &self.keys[&table];
            let given = |number: &u16| columns.iter().any(|one| one.of == (table, *number));
            if key.is_empty() || !key.iter().all(given) {
                return Ok(Vec::new());
            }
            all.extend(key.contains(&number).then_some(at));
        }
        Ok(all)
    }

    /// A take gave no row. All that was in the table was seen, and nothing is
    /// owed any more.
    fn nothing(&mut self, time: Time) -> Result<(), String> {
        let mut settled = self.record.settled();
        if self.record.settles(&settled) {
            let (record, gone) = settled.written(self.room())?;
            self.kept.write(&record, time.rest()).map_err(|why| format!("the bus does not keep that nothing is left: {why}"))?;
            self.let_go(gone);
            self.record = settled;
        }
        // an equal row that comes later is another one
        self.record.rows.clear();
        Ok(())
    }

    /// A take gives `rows` rows, some or all of which are equal to rows of a
    /// take that was committed: whether these are the same ones, which stay
    /// where they are. An error when its statement only reads them, or locks
    /// them.
    fn comes_again(&mut self, session: &mut Session, rows: usize, time: Time) -> Result<bool, String> {
        let wrote = session.connection.ask(WROTE, time.end).map_err(|error| error.why)?;
        if let [Some(wrote), Some(deleted), Some(counts)] = &wrote[..] {
            if wrote == "0" && counts == "on" {
                return Err(format!("SQL gives rows of this turn again, and writes nothing: {FORMS}"));
            }
            // equal ones, each of which is taken once
            if deleted.parse().is_ok_and(|deleted: usize| deleted >= rows) {
                return Ok(false);
            }
        }
        if !std::mem::replace(&mut self.again, true) {
            self.say("SQL gives rows of this turn again: the turn ends here. An `update` leaves out what it has marked by its `where`, and gives a column that tells its rows apart, as their key");
        }
        Ok(true)
    }

    /// Which row of its take a message is, for somebody who looks for it.
    fn which(&self, at: usize, message: &Message) -> String {
        let key = self.source.key_field.as_ref().zip(message.envelope.key.as_ref());
        let key = key.map(|(field, key)| format!(" ({field} {})", envelope::quoted(key, 200)));
        format!("row {} of the take{}", at + 1, key.unwrap_or_default())
    }

    /// Publishes the rows of the take, which the record has. One whose key has
    /// former ids is offered under them first, the oldest first, until the bus
    /// stores it: a message that was sent under that id, and comes later, is
    /// then dropped. The others leave in their order, under their own ids.
    fn publish_rows(&self, messages: &mut [Message], time: Time) -> Result<(), String> {
        let place = &self.source.ctx.place;
        let former = self.record.former(place);
        if former.is_empty() {
            return self.publish_each(messages, 0..messages.len(), false, false, time).map(drop);
        }
        let mut stored = vec![false; messages.len()];
        let mut offered: Vec<usize> = (0..messages.len()).filter(|&at| former.contains_key(&messages[at].which)).collect();
        let mut round = 0;
        while !offered.is_empty() {
            for &at in &offered {
                messages[at].envelope.id = Some(former[&messages[at].which][round].clone());
            }
            let dropped = self.publish_each(messages, offered.iter().copied(), true, round > 0, time)?;
            offered.iter().for_each(|&at| stored[at] = true);
            dropped.iter().for_each(|&at| stored[at] = false);
            round += 1;
            offered = dropped;
            offered.retain(|&at| round < former[&messages[at].which].len());
        }
        for (message, row) in messages.iter_mut().zip(&self.record.rows).filter(|(message, _)| former.contains_key(&message.which)) {
            message.envelope.id = Some(row.id(place));
        }
        let left = (0..messages.len()).filter(|&at| !stored[at]);
        self.publish_each(messages, left, false, round > 0, time).map(drop)
    }

    /// Publishes these rows of the take, in this order, and returns those that
    /// the bus has dropped for duplicates. `under_former` says that their ids
    /// are former ones, and `begun` that rows of the take have left before. An
    /// error when the bus has not said, in the time of the take, that it has
    /// every one of them.
    fn publish_each(&self, messages: &[Message], rows: impl Iterator<Item = usize>, under_former: bool, begun: bool, time: Time) -> Result<Vec<usize>, String> {
        let mut rows = rows.peekable();
        let (mut duplicates, mut begun) = (Vec::new(), begun);
        while rows.peek().is_some() {
            if !self.source.ctx.alive() {
                return Err("the unit is to stop".into());
            }
            let left = time.left().ok_or(match begun {
                false => "TIMEOUT_MS has passed before the first of its rows could be published",
                true => "the bus does not take its rows within TIMEOUT_MS",
            })?;
            begun = true;
            let which = |at: usize| self.which(at, &messages[at]);
            let mut batch = self.bus.batch_of_a_source();
            batch.wait_at_most(Duration::from_millis(left));
            let (start, mut sent) = (now_nanos(), Vec::new());
            for at in rows.by_ref().take(AT_ONCE) {
                let (message, hop) = (&messages[at], trace::Hop::begin(None));
                let held = batch.publish_with(&self.subject, message.payload.clone(), &hop.context(), &message.envelope);
                held.map_err(|why| format!("{} cannot be published: {why}", which(at)))?;
                sent.push((at, hop));
            }
            let answered = batch.confirm_answered().map_err(|why| format!("the bus has not confirmed its rows: {why}"))?;
            let mut refused = answered.refused.into_iter().map(|refused| (refused.index, refused.error)).collect::<Vec<_>>();
            refused.sort_unstable();
            let mut dropped = answered.duplicates;
            dropped.sort_unstable();
            for (turn, (at, hop)) in sent.iter().enumerate() {
                let taken = refused.iter().all(|(refused, _)| *refused != turn);
                // under a former id, a duplicate is another state of the row
                if taken && !(under_former && dropped.binary_search(&turn).is_ok()) {
                    self.hop(&messages[*at], hop, start);
                }
            }
            if let Some((turn, why)) = refused.first() {
                return Err(format!("{} is refused by the bus, and the take is undone: {why}", which(sent[*turn].0)));
            }
            duplicates.extend(dropped.into_iter().map(|turn| sent[turn].0));
        }
        Ok(duplicates)
    }

    /// The hop of a row that the bus has, whatever becomes of its take.
    fn hop(&self, message: &Message, hop: &trace::Hop, start: u128) {
        let (ctx, id) = (self.source.ctx, message.envelope.id.as_deref().unwrap_or_default());
        let span = ctx.host.wants(hop.sampled, false).then(|| {
            Span::hop(hop, Kind::Producer, &ctx.name, start).messaging("send", &self.subject).attr("messaging.message.id", id)
        });
        ctx.host.hop(HopEvent {
            unit: &ctx.name,
            subject: &self.subject,
            trace: Some(hop),
            emits: vec![self.subject.clone()],
            preview: trace_preview(&message.payload),
            summary: message.said.clone(),
            span,
            input: Some(&message.payload),
            envelope: Some(&message.envelope),
            not_sent: message.not_sent.clone(),
            ..HopEvent::default()
        });
    }
}

#[cfg(test)]
mod live;
#[cfg(test)]
mod tests;
