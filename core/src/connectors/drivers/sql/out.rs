//! `driver "sql-out"`: a sink that writes each message of a subject in a
//! Postgres database, by one statement or several, all of them or none.
//!
//! The messages in hand are written together, in the order of the stream and
//! in one transaction, and they are acked once it is committed. One that fails
//! is undone whole. What is before the message that the server refused is then
//! written without it; when nobody knows which one it was, the first is
//! written alone. So each failure that the sink tells is the one of its
//! message, and no message pays for another. A list with a statement that may
//! leave something for the rest of its transaction, as a call may, has one
//! message in each.
//!
//! With `ONCE`, the name of each message goes in a table of the same
//! transaction. One whose name is there is written already, by a transaction
//! whose messages came again because nobody heard that it was committed.

use std::cell::Cell;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind, Setting, DAY_MS};
use vejas_connector::{Carries, Envelope, Failed, Passed, Sends};

use super::client::{self, Done, Place};
use super::pool::{self, Key, Session};
use super::statement::{name, Enveloped, Statement};
use super::transaction::{self, describe_each, own, Asked, Database, Given, Time, DATABASE, TIMEOUT_MS};
use crate::connectors::{trust, Ctx, Driver};

/// The most messages of one transaction, and the most bytes of their payloads.
const MOST: usize = 64;
const MOST_BYTES: usize = 1 << 20;

static SQL_OUT: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let subject = [needed("SUBJECT", "what it consumes")];
    let own = [
        Setting {
            name: "SQL",
            kind: Kind::Any,
            needed: true,
            about: "a statement, or a list of statements that are all done or none; {name} is a value of the message, and {@body} the message itself",
        },
        text("ONCE", "a table that keeps the name of each message that is written, in the same transaction: one that comes again is not written again"),
        setting(
            "OPTIONS",
            Kind::OneOf { among: &["body"], default: None },
            "body: what a flow sets on a message and the SQL does not name is left out, knowingly",
        ),
        whole("TIMEOUT_MS", 1, DAY_MS, TIMEOUT_MS, "how long a transaction takes at most"),
    ];
    // a database has no URL that says whether it is up
    let hold: Vec<Setting> = HOLD.iter().filter(|one| one.name != "HEALTH_URL").copied().collect();
    joined(&[&subject, DATABASE, &own, trust::SETTINGS, &hold])
});

pub(in crate::connectors) struct SqlOut;

impl Driver for SqlOut {
    fn kind(&self) -> &'static str {
        "sink"
    }
    fn about(&self) -> &'static str {
        "Writes each message of a subject in a Postgres database: one statement or several, all of them done or none. The messages that wait are written together, in their order. While the database is down the sink holds."
    }
    fn settings(&self) -> &'static [Setting] {
        &SQL_OUT
    }
    /// It connects, has each statement described and runs none. The table of
    /// `ONCE` is tried, and nothing of it is kept.
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let sink = Sink::of(ctx)?;
        let (_, reached, takes) = sink.connect(sink.time())?;
        let once = sink.once.as_ref().map(|once| format!("; writes each message once, by {}", once.table));
        Ok(format!("{reached}; takes {takes}{}", once.unwrap_or_default()))
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let sink = Sink::of(ctx)?;
        // what is missing there is found before a message is taken
        let reached = sink.start()?;
        eprintln!("[{}] sql-out {subject} -> {reached}", ctx.name);
        ctx.consume_several(&subject, sink.sends, (sink.most(), MOST_BYTES), |each| {
            sink.write(each.iter().map(|one| sink.read(one.data, one.envelope, one.subject, || one.name())))
        })
    }
    /// What its SQL may name of a message beside the body. It has no place for
    /// the headers.
    fn carries(&self) -> Carries {
        Carries { headers: false, ..Carries::ALL }
    }
}

/// The statements that `SQL` writes, and whether it is a list of them.
fn statements(sql: &Value) -> Result<(Vec<Statement>, bool), String> {
    let (statements, list) = transaction::statements(sql, true)?;
    let first = statements.iter().take_while(|one| one.isolates()).count();
    match statements.iter().skip(first).position(Statement::isolates) {
        // the server would refuse it with each message
        Some(at) => Err(format!("SQL, statement {}: what sets the transaction comes before the other statements", first + at + 1)),
        None => Ok((statements, list)),
    }
}

/// What is wrong with the literal that a file writes for `name`.
pub(crate) fn written(name: &str, value: &Value) -> Result<(), String> {
    match (name, value) {
        ("URL", Value::String(url)) => transaction::database(url).map(drop),
        ("SQL", sql) if !sql.is_null() => statements(sql).map(drop),
        ("ONCE", Value::String(table)) => Once::of(table).map(drop),
        _ => Ok(()),
    }
}

/// What a message came with that the statements name: what the sink sends of it
/// beside its body.
fn parts(statements: &[Statement]) -> Carries {
    let names = |name: &str| statements.iter().any(|one| one.takes(name));
    Carries { key: names("@key"), headers: false, time: names("@time"), id: names("@id") }
}

/// The same for the `SQL` that a manifest writes. None when it cannot be read:
/// its sink does not start.
pub(crate) fn parts_of(sql: &Value) -> Option<Carries> {
    statements(sql).ok().map(|(statements, _)| parts(&statements))
}

/// What the table of `ONCE` does, where the insert of a name that it has not
/// writes no row.
const KEPT_OUT: &str = "a rule or a trigger keeps a name out of it, and each message would be taken for one that is written";

/// The table of `ONCE`.
struct Once {
    table: String,
    /// It writes a row for a name that the table does not have, and none for
    /// one that it has. It names the key, so that a row that another key
    /// refuses is an error.
    insert: Statement,
    /// Of these names, those that the table has: an insert that writes no row
    /// says so of a name that is there, and of one that is kept out.
    held: Statement,
}

impl Once {
    fn of(table: &str) -> Result<Once, String> {
        let parts: Vec<&str> = table.split('.').collect();
        if parts.len() > 2 || !parts.iter().all(|part| matches!(name(part), Some((_, "")))) {
            return Err("ONCE is the name of a table, vejas_done or schema.vejas_done, of letters, digits and _".into());
        }
        let insert = "(unit, message) values ({unit}, {message}) on conflict (unit, message) do nothing";
        let held = "where unit = {unit} and message = any({messages}::text[])";
        Ok(Once {
            table: table.into(),
            insert: Statement::read(&format!("insert into {table} {insert}"), false)?,
            held: Statement::read(&format!("select message from {table} {held}"), false)?,
        })
    }

    /// The values of its insert, for the message `message` of `unit`.
    fn values(unit: &str, message: &str) -> Vec<Value> {
        vec![json!(unit), json!(message)]
    }

    /// Why the server refuses its insert, and what it wants.
    fn why(&self, error: &client::Error) -> String {
        let table = &self.table;
        let wants = match error.code.as_deref() {
            // the server said nothing of it
            None => return error.why.clone(),
            // the table, a column of it, or its key
            Some("42P01" | "42703" | "42P10") => format!(
                ": create table {table} (unit text, message text, at timestamptz not null default now(), primary key (unit, message))"
            ),
            Some("42501") => format!(": the role needs select and insert on {table}"),
            _ => String::new(),
        };
        format!("ONCE: {}{wants}", error.why)
    }
}

/// The longest name of a message that the table of `ONCE` is given: a key that
/// is too long for its index would be refused each time.
const NAME_BYTES: usize = 500;

/// A message's name as the table of `ONCE` keeps it: itself, or its digest
/// when it is long or holds more than the characters of ASCII that can be
/// seen, for which a database may have no place. Whoever publishes a message
/// may choose its id, and none may stop the sink.
fn kept(name: String) -> String {
    match name.len() <= NAME_BYTES && name.bytes().all(|c| (b' '..=b'~').contains(&c)) {
        true => name,
        false => format!("sha256:{}", crate::review::sha256_hex(&name)),
    }
}

/// A message, as the statements take it.
struct Read<'a> {
    /// The value of each parameter of each statement.
    values: Vec<Vec<Value>>,
    /// Those of the insert of `ONCE`.
    once: Vec<Value>,
    body: &'a [u8],
}

/// What a statement of a transaction is for its message.
#[derive(Clone, Copy)]
enum Part {
    /// The insert of `ONCE`.
    Once,
    /// This one of the manifest's statements.
    Statement(usize),
}

struct Sink<'a> {
    ctx: &'a Ctx,
    database: Database,
    statements: Vec<Statement>,
    list: bool,
    /// How many of them, from the first, say how the transaction reads.
    isolating: usize,
    /// Each message has a transaction of its own.
    alone: bool,
    once: Option<Once>,
    /// The first field of a message that they name.
    field: Option<String>,
    sends: Sends,
    key: Key,
    /// The most messages of the next transaction: fewer after one that its
    /// time ended.
    width: Cell<usize>,
}

impl Sink<'_> {
    fn of(ctx: &Ctx) -> Result<Sink<'_>, String> {
        let config = &ctx.config;
        let database = transaction::database(&config.need("URL")?)?;
        let (statements, list) = statements(&config.value("SQL").ok_or("SQL is needed")?)?;
        super::tls_refused(config)?;
        let field = statements.iter().flat_map(Statement::arguments).next().map(|(name, _)| name.to_string());
        let parts = parts(&statements);
        let sends = if ctx.body_alone() { Sends::Only(parts) } else { Sends::Parts(parts) };
        let key = transaction::key(config, &ctx.name);
        let once = config.str("ONCE").as_deref().map(Once::of).transpose()?;
        let isolating = statements.iter().take_while(|one| one.isolates()).count();
        // What a statement sets or makes lasts to the end of its transaction,
        // and no message is to see what another one left. The constants that
        // each message sets first are set again before its other statements.
        let set_first = statements.iter().take_while(|one| one.sets()).count();
        let alone = isolating > 0 || statements.iter().skip(set_first).any(Statement::sets) || statements.iter().any(Statement::leaves);
        let sink = Sink { ctx, database, statements, list, isolating, alone, once, field, sends, key, width: Cell::new(0) };
        sink.width.set(sink.most());
        Ok(sink)
    }

    fn time(&self) -> Time {
        Time::of(&self.ctx.config)
    }

    fn place(&self) -> Result<Place, String> {
        transaction::place(&self.ctx.config, &self.database, self.ctx.service())
    }

    /// A new session, on which each statement was described and the table of
    /// `ONCE` tried; what it reached; and what the statements take.
    fn connect(&self, time: Time) -> Result<(Session, String, String), String> {
        let place = self.place()?;
        let mut session = transaction::session(&place, &self.key, time.end).map_err(|error| error.why)?;
        let described = describe_each(&mut session, (&self.statements, self.list), false, time.end)?;
        let takes = transaction::takes(&session, &self.statements, &described);
        let texts = self.statements.iter().map(|one| one.text.clone());
        session.described = texts.zip(described).collect();
        if let Some(once) = &self.once {
            self.tried(once, &mut session, time)?;
        }
        let reached = transaction::reached(&session, &place);
        Ok((session, reached, takes))
    }

    /// Whether the table of `ONCE` takes a name once: a first insert of one
    /// that no message has writes its row, which is read, and a second one
    /// finds it.
    fn tried(&self, once: &Once, session: &mut Session, time: Time) -> Result<(), String> {
        let (values, names) = (Once::values(self.ctx.service(), ""), [json!(self.ctx.service()), json!([""])]);
        let insert = |least| Given { statement: &once.insert, values: &values, body: &[], least };
        let held = Given { statement: &once.held, values: &names, body: &[], least: 0 };
        // an insert of one row never writes two: the transaction is undone
        let asked = Asked { work: vec![insert(1), held, insert(2)], reads: false, rows_max: None };
        let done = transaction::run(session, &asked, time).map_err(|error| once.why(&error))?;
        let why = match done.iter().map(|done| done.count).collect::<Vec<_>>()[..] {
            [Some(1), Some(1), Some(0)] => return Ok(()),
            [Some(0), ..] => KEPT_OUT,
            [_, Some(0), _] => "the name that was written there is not found in it, and a message that is written would hold the sink",
            _ => "it takes one name twice, and a message that comes again would be written again",
        };
        Err(format!("ONCE: {}: {why}", once.table))
    }

    /// Connects, and keeps the connection for the first message: what it
    /// reached.
    fn start(&self) -> Result<String, String> {
        let time = self.time();
        let (slot, _) = pool::take(&self.key, 1, true, time.end).ok_or("its former run has not given back its connection")?;
        let (session, reached, _) = self.connect(time)?;
        pool::give(slot, session);
        Ok(reached)
    }

    /// The most messages that one transaction may hold.
    fn most(&self) -> usize {
        // what sets the isolation of a transaction comes first in it
        if self.alone { 1 } else { MOST }
    }

    /// What the statements take of a message, or why it can never be written.
    /// `name` is what tells it from every other, None while that is not known.
    fn read<'m>(&self, body: &'m [u8], envelope: &Envelope, subject: &str, name: impl FnOnce() -> Option<String>) -> Result<Read<'m>, Failed> {
        let document = match &self.field {
            Some(field) => serde_json::from_slice::<Map<String, Value>>(body)
                .map_err(|_| Failed::Lasting(format!("the message is no JSON document, and the SQL names {{{field}}}")))?,
            None => Map::new(),
        };
        let envelope = Enveloped { envelope, subject };
        let values = self.statements.iter().map(|statement| statement.values(&document, Some(envelope)));
        let values = values.collect::<Result<_, _>>().map_err(Failed::Lasting)?;
        let once = match &self.once {
            Some(_) => {
                let name = name().ok_or_else(|| Failed::down("the bus does not say when it made the message's stream, which ONCE writes with its id"))?;
                Once::values(self.ctx.service(), &kept(name))
            }
            None => Vec::new(),
        };
        Ok(Read { values, once, body })
    }

    /// Writes the first message of `each` and as many of those behind it as
    /// pass with it, or says why the first one does not.
    fn write<'m>(&self, each: impl Iterator<Item = Result<Read<'m>, Failed>>) -> Result<Passed, Failed> {
        let mut messages = Vec::new();
        for message in each.take(self.width.get()) {
            match message {
                Ok(message) => messages.push(message),
                Err(failed) if messages.is_empty() => return Err(failed),
                // it has its turn once those before it are written
                Err(_) => break,
            }
        }
        loop {
            let (time, all, began) = (self.time(), messages.len(), Instant::now());
            let error = match self.transaction(&messages, time)? {
                Ok(done) => {
                    if all == self.width.get() && began.elapsed() < time.whole / 4 {
                        self.width.set(self.most().min(all * 2));
                    }
                    let known = self.known(&done, all);
                    match (known.iter().position(|known| *known), &self.once) {
                        // all those that are written already are settled at once
                        (Some(0), Some(once)) => {
                            let count = known.iter().take_while(|known| **known).count();
                            let gone = || format!("ONCE: {}: the name of the message was there a moment ago, and is not any more", once.table);
                            return self.already(once, &messages[..count])?.ok_or_else(|| Failed::down(gone()));
                        }
                        // the transaction was undone: those before are new
                        (Some(new @ 1..), _) => messages.truncate(new),
                        _ => return Ok(self.passed(&done, all)),
                    }
                    continue;
                }
                Err(error) => error,
            };
            let late = error.kind != client::Kind::Fixed && Instant::now() >= time.stop;
            let unclear = error.unclear || error.left;
            // Too many for the time that they have, or one of them, and nothing
            // says which, makes them all fail: with fewer at once it is soon
            // alone, and the others are written.
            if late || error.at.is_none() {
                self.width.set((all / 2).max(1));
            }
            // The server did not say whether the commit was done, or of a
            // message alone it said nothing at all, which may have been written
            // before: the table of `ONCE` is asked first. What a statement is
            // refused for needs no asking, since its name was new a moment ago.
            let unsaid = error.left || (all == 1 && unclear && error.at.is_none());
            if let (true, Some(once)) = (unsaid, &self.once) {
                match self.already(once, &messages) {
                    Ok(None) => {}
                    // after its commit, the server took it now
                    Ok(Some(passed)) => return Ok(Passed { already: !error.left, ..passed }),
                    Err(asked) => {
                        let failed = self.failed(error, None, late.then_some(time.whole));
                        return Err(Failed::down(format!("{}; whether the message is written is not known: {}", failed.why(), asked.why())));
                    }
                }
            }
            let (message, part) = error.at.map(|at| self.part(at, all)).unzip();
            let first = match message {
                // those before the one that failed are written without it
                Some(at @ 1..) => at,
                // Alone, the first one says whose fault it is. Where the server
                // is gone it finds no login, which is the fault of none.
                None if all > 1 && (late || unclear || error.kind != client::Kind::Down) => 1,
                _ => return Err(self.failed(error, part, late.then_some(time.whole))),
            };
            messages.truncate(first);
        }
    }

    /// The transaction `asked`, on the connection that is kept or on a new one:
    /// what its statements did, or why nothing is written. The outer error is
    /// that of a connection that could not be made.
    fn made(&self, asked: &Asked, time: Time) -> Result<Result<Vec<Done>, client::Error>, Failed> {
        let (slot, kept) = pool::take(&self.key, 1, false, time.end).ok_or_else(|| Failed::down("its connection was not given back in time"))?;
        let fresh = || {
            let place = self.place().map_err(|why| own(client::Kind::Down, why));
            place.and_then(|place| transaction::session(&place, &self.key, time.end)).map_err(|error| Failed::down(error.why))
        };
        let (session, done) = transaction::made(kept, fresh, asked, time)?;
        transaction::put_back(slot, session, &self.key, &done, true);
        Ok(done)
    }

    /// One transaction that writes `messages` ([`Sink::made`]).
    fn transaction(&self, messages: &[Read], time: Time) -> Result<Result<Vec<Done>, client::Error>, Failed> {
        let part = |part: Range<usize>| {
            messages.iter().flat_map(move |message| {
                let each = self.statements[part.clone()].iter().zip(&message.values[part.clone()]);
                each.map(|(statement, values)| Given { statement, values, body: message.body, least: 0 })
            })
        };
        // The names come first, all of them: what is written already is then
        // known whatever its statements do a second time, and two instances
        // that hold the same messages wait for one another before they have
        // written anything.
        let names = self.once.iter().flat_map(|once| {
            messages.iter().map(|message| Given { statement: &once.insert, values: &message.once, body: &[], least: 1 })
        });
        let work = part(0..self.isolating).chain(names).chain(part(self.isolating..self.statements.len()));
        self.made(&Asked { work: work.collect(), reads: false, rows_max: None }, time)
    }

    /// The inserts of `ONCE` in a transaction of `all` messages.
    fn names(&self, all: usize) -> usize {
        if self.once.is_some() { all } else { 0 }
    }

    /// The message, and the part of it, that is the statement `at` of a
    /// transaction of `all` messages.
    fn part(&self, at: usize, all: usize) -> (usize, Part) {
        let (first, names) = (self.isolating * all, self.names(all));
        let rest = self.statements.len() - self.isolating;
        match at.checked_sub(first) {
            None => (at / self.isolating, Part::Statement(at % self.isolating)),
            Some(at) if at < names => (at, Part::Once),
            Some(at) => ((at - names) / rest, Part::Statement(self.isolating + (at - names) % rest)),
        }
    }

    /// Whether each of the `all` messages of a transaction was written by
    /// another one before, as far as its statements went. None is, without
    /// `ONCE`.
    fn known(&self, done: &[Done], all: usize) -> Vec<bool> {
        let names = done.iter().skip(self.isolating * all).take(self.names(all));
        names.map(|name| name.count == Some(0)).collect()
    }

    /// What is told of `messages` that the table of `ONCE` has, from the first
    /// one up to one that it has not. None: the first one is not written.
    ///
    /// An insert of their names waits for the end of a transaction that wrote
    /// them: the server may go on to commit what its client has left. One that
    /// writes no row is of a name that is there, or that is kept out, and the
    /// rows say which. This is one transaction, of which nothing stays. It has
    /// a time of its own: a commit may have taken all of the other.
    fn already(&self, once: &Once, messages: &[Read]) -> Result<Option<Passed>, Failed> {
        let names: Vec<&Value> = messages.iter().map(|message| &message.once[1]).collect();
        let values = [json!(self.ctx.service()), json!(names)];
        let inserts = messages.iter().map(|message| Given { statement: &once.insert, values: &message.once, body: &[], least: 0 });
        // it never gives more rows than names: the transaction is undone
        let held = Given { statement: &once.held, values: &values, body: &[], least: names.len() as u64 + 1 };
        let asked = Asked { work: inserts.chain([held]).collect(), reads: false, rows_max: Some(names.len() as u32) };
        let done = self.made(&asked, self.time())?.map_err(|error| Failed::down(once.why(&error)))?;
        if done[0].count != Some(0) {
            return Ok(None);
        }
        let held: HashSet<&str> = done.iter().flat_map(|done| &done.rows).flatten().filter_map(Option::as_deref).collect();
        let has = |(name, insert): &(&&Value, &Done)| insert.count == Some(0) && name.as_str().is_some_and(|name| held.contains(name));
        match names.iter().zip(&done).take_while(has).count() {
            0 => Err(Failed::down(format!("ONCE: {}: {KEPT_OUT}", once.table))),
            count => {
                let said = Some(format!("already written ({})", once.table));
                Ok(Some(Passed { first: said.clone(), behind: vec![said; count - 1], already: true }))
            }
        }
    }

    /// What is told of the `all` messages that were written: the rows that each
    /// of their statements wrote.
    fn passed(&self, done: &[Done], all: usize) -> Passed {
        let rest = self.statements.len() - self.isolating;
        let own = &done[done.len() - rest * all..];
        let mut each = (0..all).map(|message| {
            let rows: Vec<String> = own[rest * message..rest * (message + 1)]
                .iter()
                .map(|done| match done.count {
                    Some(1) => "1 row".into(),
                    Some(count) => format!("{count} rows"),
                    None => "done".into(),
                })
                .collect();
            Some(rows.join(", "))
        });
        Passed { first: each.next().flatten(), behind: each.collect(), already: false }
    }

    /// What an error says of the message that it is about, at this part of it.
    /// `timeout`: its time had ended.
    fn failed(&self, error: client::Error, part: Option<Part>, timeout: Option<Duration>) -> Failed {
        let late = timeout.map(|whole| format!("timeout after {} ms: ", whole.as_millis())).unwrap_or_default();
        let why = match (part, &self.once) {
            (Some(Part::Once), Some(once)) => once.why(&error),
            (Some(Part::Statement(at)), _) if self.list => format!("{}{}", transaction::of_list(Some(at)), error.why),
            _ => error.why,
        };
        let why = format!("{late}{why}");
        match error.kind {
            // no message has a name that the table of `ONCE` can refuse
            _ if matches!(part, Some(Part::Once)) => Failed::down(why),
            // It may be what the server falls on each time, or the only row
            // without a partition: the one behind it says. Nor does anybody
            // know whether a commit without an answer was done.
            _ if error.unclear || error.left => Failed::answered(why),
            client::Kind::Fixed => Failed::Lasting(why),
            // the server's word on what it was given, and not this side's, for
            // which no time was left or the tables change
            client::Kind::Again if error.code.is_some() => Failed::answered(why),
            client::Kind::Again | client::Kind::Down => Failed::down(why),
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod live_tests;
