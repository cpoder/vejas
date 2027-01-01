//! `driver "sql-out"`: a sink that writes each message of a subject in a
//! Postgres database, by one statement or several, all of them or none.
//!
//! The messages in hand are written together, in the order of the stream and
//! in one transaction, and they are acked once it is committed. One that fails
//! is undone whole. What is before the message that the server refused is then
//! written without it; when nobody knows which one it was, the first is
//! written alone. So each failure that the sink tells is the one of its
//! message, and no message pays for another.

use std::cell::Cell;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, whole, Kind, Setting, DAY_MS};
use vejas_connector::{Carries, Envelope, Failed, Passed, Sends};

use super::client::{self, Done, Place};
use super::pool::{self, Key, Session};
use super::statement::{Enveloped, Statement};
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
    /// It connects and has each statement described, and runs none.
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let sink = Sink::of(ctx)?;
        let (_, reached, takes) = sink.connect(sink.time().end)?;
        Ok(format!("{reached}; takes {takes}"))
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let sink = Sink::of(ctx)?;
        // what is missing there is found before a message is taken
        let reached = sink.start()?;
        eprintln!("[{}] sql-out {subject} -> {reached}", ctx.name);
        ctx.consume_several(&subject, Sends::Parts(sink.sends), (sink.most(), MOST_BYTES), |each| {
            sink.write(each.iter().map(|one| sink.read(one.data, one.envelope, one.subject)))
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
        _ => Ok(()),
    }
}

/// A message, as the statements take it.
struct Read<'a> {
    /// The value of each parameter of each statement.
    values: Vec<Vec<Value>>,
    body: &'a [u8],
}

struct Sink<'a> {
    ctx: &'a Ctx,
    database: Database,
    statements: Vec<Statement>,
    list: bool,
    /// The first field of a message that they name.
    field: Option<String>,
    sends: Carries,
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
        trust::refused(config, config.switch("TLS"), "TLS: with TLS = false")?;
        let field = statements.iter().flat_map(Statement::arguments).next().map(|(name, _)| name.to_string());
        let names = |name: &str| statements.iter().any(|one| one.takes(name));
        let sends = Carries { key: names("@key"), headers: false, time: names("@time"), id: names("@id") };
        let key = transaction::key(config, &ctx.name);
        Ok(Sink { ctx, database, statements, list, field, sends, key, width: Cell::new(MOST) })
    }

    fn time(&self) -> Time {
        Time::of(&self.ctx.config)
    }

    fn place(&self) -> Result<Place, String> {
        transaction::place(&self.ctx.config, &self.database, self.ctx.service())
    }

    /// A new session, on which each statement was described; what it reached;
    /// and what the statements take.
    fn connect(&self, until: Instant) -> Result<(Session, String, String), String> {
        let place = self.place()?;
        let mut session = transaction::session(&place, &self.key, until).map_err(|error| error.why)?;
        let described = describe_each(&mut session, (&self.statements, self.list), false, until)?;
        let takes = transaction::takes(&session, &self.statements, &described);
        let texts = self.statements.iter().map(|one| one.text.clone());
        session.described = texts.zip(described).collect();
        let reached = transaction::reached(&session, &place);
        Ok((session, reached, takes))
    }

    /// Connects, and keeps the connection for the first message: what it
    /// reached.
    fn start(&self) -> Result<String, String> {
        let until = self.time().end;
        let (slot, _) = pool::take(&self.key, 1, true, until).ok_or("its former run has not given back its connection")?;
        let (session, reached, _) = self.connect(until)?;
        pool::give(slot, session);
        Ok(reached)
    }

    /// The most messages that one transaction may hold.
    fn most(&self) -> usize {
        // what sets the isolation of a transaction comes first in it
        if self.statements.iter().any(Statement::isolates) { 1 } else { MOST }
    }

    /// What the statements take of a message, or why it can never be written.
    fn read<'m>(&self, body: &'m [u8], envelope: &Envelope, subject: &str) -> Result<Read<'m>, Failed> {
        let document = match &self.field {
            Some(field) => serde_json::from_slice::<Map<String, Value>>(body)
                .map_err(|_| Failed::Lasting(format!("the message is no JSON document, and the SQL names {{{field}}}")))?,
            None => Map::new(),
        };
        let envelope = Enveloped { envelope, subject };
        let values = self.statements.iter().map(|statement| statement.values(&document, Some(envelope)));
        Ok(Read { values: values.collect::<Result<_, _>>().map_err(Failed::Lasting)?, body })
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
                        self.width.set(MOST.min(all * 2));
                    }
                    return Ok(self.passed(&done));
                }
                Err(error) => error,
            };
            let late = error.kind != client::Kind::Fixed && Instant::now() >= time.stop;
            if late {
                self.width.set((all / 2).max(1));
            }
            let first = match error.at.map(|at| at / self.statements.len()) {
                // those before the one that failed are written without it
                Some(at @ 1..) => at,
                // Alone, the first one says whose fault it is. Nobody is asked
                // once the system is gone, nor while what was written is not
                // known.
                None if all > 1 && !error.left && (late || error.kind != client::Kind::Down) => 1,
                _ => return Err(self.failed(error, late.then_some(time.whole))),
            };
            messages.truncate(first);
        }
    }

    /// One transaction that writes `messages`: what its statements did, or why
    /// nothing is written. The outer error is that of a connection that could
    /// not be made.
    fn transaction(&self, messages: &[Read], time: Time) -> Result<Result<Vec<Done>, client::Error>, Failed> {
        let (slot, kept) = pool::take(&self.key, 1, false, time.end).ok_or_else(|| Failed::down("its connection was not given back in time"))?;
        let fresh = || {
            let place = self.place().map_err(|why| own(client::Kind::Down, why));
            place.and_then(|place| transaction::session(&place, &self.key, time.end)).map_err(|error| self.failed(error, None))
        };
        let work = messages.iter().flat_map(|message| {
            let each = self.statements.iter().zip(&message.values);
            each.map(|(statement, values)| Given { statement, values, body: message.body })
        });
        let asked = Asked { work: work.collect(), reads: false, rows_max: None };
        let (session, done) = transaction::made(kept, fresh, &asked, time)?;
        transaction::put_back(slot, session, &self.key, &done, true);
        Ok(done)
    }

    /// What is told of the messages that were written: the rows that each of
    /// their statements wrote.
    fn passed(&self, done: &[Done]) -> Passed {
        let mut each = done.chunks(self.statements.len()).map(|done| {
            let rows = done.iter().zip(&self.statements).filter(|(_, statement)| !statement.isolates());
            let rows: Vec<String> = rows
                .map(|(done, _)| match done.count {
                    Some(1) => "1 row".into(),
                    Some(count) => format!("{count} rows"),
                    None => "done".into(),
                })
                .collect();
            Some(rows.join(", "))
        });
        Passed { first: each.next().flatten(), behind: each.collect() }
    }

    /// What an error says of the message that it is about. `timeout`: its time
    /// had ended.
    fn failed(&self, error: client::Error, timeout: Option<Duration>) -> Failed {
        let of = transaction::of_list(error.at.filter(|_| self.list).map(|at| at % self.statements.len()));
        let late = timeout.map(|whole| format!("timeout after {} ms: ", whole.as_millis())).unwrap_or_default();
        let why = format!("{late}{of}{}", error.why);
        match error.kind {
            // the commit may have been done: nobody knows
            _ if error.left => Failed::answered(why),
            client::Kind::Fixed => Failed::Lasting(why),
            client::Kind::Again => Failed::answered(why),
            client::Kind::Down => Failed::down(why),
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod live_tests;
