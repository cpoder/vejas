//! One transaction on the database that a manifest names, as the service and
//! the sink both make it: where the database is and who asks, the session
//! with it, the statements as the server describes them, and the transaction,
//! made once more where that description is out of date.

use std::time::{Duration, Instant};

use serde_json::Value;

use super::client::{self, Connection, Done, Place, Work};
use super::pool::{self, Key, Session};
use super::statement::Statement;
use super::{types, values};
use crate::connectors::{trust, Config};

/// `TIMEOUT_MS`, when a manifest has none.
pub(super) const TIMEOUT_MS: u64 = 10_000;

/// How long before the end of a transaction's time its server stops a statement
/// by itself, at most: what its word takes to come back in time.
const GRACE: Duration = Duration::from_secs(1);

/// The time of one transaction, with what it waits for before it begins.
#[derive(Clone, Copy)]
pub(super) struct Time {
    /// `TIMEOUT_MS`.
    pub(super) whole: Duration,
    /// When the server stops a statement by itself: a fifth of the whole
    /// before the end, and [`GRACE`] at most.
    pub(super) stop: Instant,
    /// When it ends, whatever the server does.
    pub(super) end: Instant,
}

impl Time {
    pub(super) fn of(config: &Config) -> Time {
        let whole = Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS));
        let end = Instant::now() + whole;
        Time { whole, stop: end - GRACE.min(whole / 5), end }
    }

    /// What the server is given, in milliseconds rounded up: what it stops by
    /// itself ends at `stop` at the earliest, which tells it from a statement
    /// that somebody cancels. None when none is left.
    pub(super) fn left(&self) -> Option<u64> {
        let left = self.stop.saturating_duration_since(Instant::now());
        (!left.is_zero()).then(|| left.as_nanos().div_ceil(1_000_000) as u64)
    }
}

/// A database, as a URL says it.
#[derive(Debug, PartialEq)]
pub(super) struct Database {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) name: String,
}

const URL_FORM: &str = "URL is postgres://host:port/database";

/// What `url` says. No refusal quotes it: it may come from `secret()`.
pub(super) fn database(url: &str) -> Result<Database, String> {
    let (scheme, rest) = url.split_once("://").ok_or(URL_FORM)?;
    if !["postgres", "postgresql"].iter().any(|one| scheme.eq_ignore_ascii_case(one)) {
        return Err(format!("{URL_FORM}, or postgresql://: no other scheme"));
    }
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    if authority.contains('@') {
        return Err("URL holds a user or a password: write them as USERNAME and PASSWORD = secret(\"…\")".into());
    }
    if authority.contains(',') {
        return Err("URL names several hosts: one host is taken".into());
    }
    if rest.contains(['?', '#']) {
        return Err("URL takes no ? or #: what sslmode and the others say is a setting (TLS, CA, TIMEOUT_MS)".into());
    }
    let parsed = url::Url::parse(url).map_err(|_| format!("{URL_FORM}: this one does not parse"))?;
    let host = parsed.host_str().filter(|host| !host.is_empty()).ok_or_else(|| format!("{URL_FORM}: this one names no host"))?;
    if host.contains('%') {
        return Err("URL's host is not a name or an address".into());
    }
    let path = parsed.path().strip_prefix('/').unwrap_or_default();
    let name = (!path.contains('/')).then(|| decoded(path)).flatten().filter(|name| !name.is_empty() && !name.contains('\0'));
    let name = name.ok_or_else(|| format!("{URL_FORM}: this one names no database, or more than one"))?;
    Ok(Database { host: host.to_string(), port: parsed.port().unwrap_or(5432), name })
}

/// `text` with each `%XY` as its byte. None when that is not UTF-8.
fn decoded(text: &str) -> Option<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        let hex = |at: usize| after.get(at).and_then(|&c| char::from(c).to_digit(16));
        match (byte, hex(0), hex(1)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                rest = &after[2..];
            }
            _ => {
                out.push(byte);
                rest = after;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// The statements of `SQL`, and whether it is a list of them.
pub(super) fn statements(sql: &Value) -> Result<(Vec<Statement>, bool), String> {
    let shape = "SQL is a text, or a list of texts";
    match sql {
        Value::String(one) => {
            let one = Statement::read(one, false).map_err(|why| format!("SQL: {why}"))?;
            Ok((vec![one], false))
        }
        Value::Array(list) if !list.is_empty() => {
            let each = list.iter().enumerate().map(|(at, one)| {
                let one = one.as_str().ok_or(shape)?;
                Statement::read(one, false).map_err(|why| format!("SQL, statement {}: {why}", at + 1))
            });
            Ok((each.collect::<Result<_, String>>()?, true))
        }
        _ => Err(shape.into()),
    }
}

/// Where `database` is for the unit `unit`, and who asks. An error when a file
/// of its TLS cannot be read.
pub(super) fn place(config: &Config, database: &Database, unit: &str) -> Result<Place, String> {
    let tls = match config.switch("TLS") {
        true => Some(trust::tls(config)?),
        false => None,
    };
    Ok(Place {
        host: database.host.clone(),
        port: database.port,
        database: database.name.clone(),
        user: config.str("USERNAME").unwrap_or_default(),
        password: config.str("PASSWORD").unwrap_or_default(),
        tls,
        name: format!("vejas:{unit}"),
    })
}

/// What tells the connections of `service` from others.
pub(super) fn key(config: &Config, service: &str) -> Key {
    let text = |name: &str| config.str(name);
    Key {
        service: service.to_string(),
        url: text("URL").unwrap_or_default(),
        user: text("USERNAME").unwrap_or_default(),
        password: text("PASSWORD").unwrap_or_default(),
        tls: (config.switch("TLS"), text("CA"), text("CLIENT_CERT"), text("CLIENT_KEY")),
    }
}

fn of_the_statement(why: String) -> client::Error {
    client::Error { kind: client::Kind::Fixed, code: None, why, left: false }
}

fn for_later(why: &str) -> client::Error {
    client::Error { kind: client::Kind::Again, code: None, why: why.into(), left: false }
}

/// Describes a statement, refuses what no document can hold, and learns the
/// types that it names.
pub(super) fn describe(session: &mut Session, text: &str, until: Instant) -> Result<client::Described, client::Error> {
    let described = session.connection.describe(text, until)?;
    let names: Vec<&str> = described.columns.iter().map(|column| column.name.as_str()).collect();
    values::columns(&names).map_err(of_the_statement)?;
    let columns = described.columns.iter().map(|column| column.oid);
    let named = described.parameters.iter().copied().chain(columns);
    types::learn(&mut session.connection, &mut session.types, named, until)?;
    Ok(described)
}

/// A transaction, as the one who makes it asks for it.
pub(super) struct Asked<'a> {
    /// Each statement, with the value of each of its parameters.
    pub(super) work: Vec<(&'a Statement, &'a [Value])>,
    /// It is read only.
    pub(super) reads: bool,
    /// The most rows that a statement may give.
    pub(super) rows_max: u32,
}

/// What came of a transaction that met no error.
enum Tried {
    Done(Vec<Done>),
    /// A statement takes or gives something else than what was described.
    /// Nothing is written.
    Changed,
    /// A value cannot be written as the type that was described. Nothing was
    /// sent.
    Unwritten(String),
}

/// The transaction, once, with each statement described on this connection.
fn attempt(session: &mut Session, asked: &Asked, time: Time) -> Result<Tried, client::Error> {
    let mut work = Vec::new();
    for &(statement, values) in &asked.work {
        let described = match session.described.get(&statement.text) {
            Some(described) => described.clone(),
            None => {
                let described = describe(session, &statement.text, time.end)?;
                session.described.insert(statement.text.clone(), described.clone());
                described
            }
        };
        let types: Vec<u32> = described.parameters.iter().map(|&oid| types::base(&session.types, oid)).collect();
        let values = match statement.bind(&types, values) {
            Ok(values) => values,
            Err(why) => return Ok(Tried::Unwritten(why)),
        };
        work.push(Work { text: statement.text.clone(), isolates: statement.isolates(), described, values, rows_max: asked.rows_max });
    }
    let Some(left) = time.left() else {
        return Err(for_later("no time left: nothing was run"));
    };
    let Some(mut done) = session.connection.transaction(asked.reads, left, &work, time.end)? else {
        return Ok(Tried::Changed);
    };
    for column in done.iter_mut().flat_map(|done| &mut done.columns) {
        column.oid = types::base(&session.types, column.oid);
    }
    Ok(Tried::Done(done))
}

/// The transaction, made once more where what was described is out of date: a
/// table was changed since.
fn run(session: &mut Session, asked: &Asked, time: Time) -> Result<Vec<Done>, client::Error> {
    let before = asked.work.iter().any(|(one, _)| session.described.contains_key(&one.text));
    match attempt(session, asked, time)? {
        Tried::Done(done) => return Ok(done),
        Tried::Unwritten(why) if !before => return Err(of_the_statement(why)),
        Tried::Unwritten(_) | Tried::Changed => {}
    }
    for (one, _) in &asked.work {
        session.described.remove(&one.text);
    }
    match attempt(session, asked, time)? {
        Tried::Done(done) => Ok(done),
        Tried::Unwritten(why) => Err(of_the_statement(why)),
        Tried::Changed => Err(for_later("its tables change while it is called: nothing is written")),
    }
}

/// Whether a code says that the database refused who logs in. A pooler such as
/// PgBouncer says so with 08P01.
pub(crate) fn refuses_the_login(code: &str) -> bool {
    code.starts_with("28") || code == "08P01"
}

/// How long a server takes at most to have the room of a session that it was
/// told to end: the pauses double up to this one.
const ENDS: Duration = Duration::from_millis(320);

/// Opens a connection. A server that has no room for one is given back those
/// that this instance keeps idle there, for any service, and asked again.
pub(super) fn open(place: &Place, until: Instant) -> Result<Connection, client::Error> {
    let mut wait = Duration::from_millis(10);
    let mut gave = false;
    loop {
        let full = match Connection::open(place, until) {
            Err(error) if error.code.as_deref() == Some("53300") => error,
            opened => return opened,
        };
        gave |= pool::make_room(&place.at());
        if !gave || wait > ENDS || Instant::now() + wait >= until {
            return Err(full);
        }
        std::thread::sleep(wait);
        wait *= 2;
    }
}

/// A new session at `place`, for the connections of `key`. A login that is
/// refused asks for the secrets again, and a system that is down closes what
/// is kept of it.
pub(super) fn session(place: &Place, key: &Key, until: Instant) -> Result<Session, client::Error> {
    open(place, until).map(Session::new).inspect_err(|error| {
        if error.code.as_deref().is_some_and(refuses_the_login) {
            // the password may have been changed where it is kept
            crate::secrets::soon();
        }
        if error.kind == client::Kind::Down {
            pool::drain(key);
        }
    })
}

/// The transaction on the session `kept`, or on one that `fresh` opens: the
/// session, and what came of it.
#[allow(clippy::type_complexity)]
pub(super) fn made<E>(
    kept: Option<Session>,
    fresh: impl Fn() -> Result<Session, E>,
    asked: &Asked,
    time: Time,
) -> Result<(Session, Result<Vec<Done>, client::Error>), E> {
    let stayed = kept.is_some();
    let mut session = kept.map_or_else(&fresh, Ok)?;
    let mut done = run(&mut session, asked, time);
    // The server's own error can come from what a session that stayed open
    // remembers, as the types that its functions met before they were made
    // again: nothing is written, and a new session says whether it does.
    let internal =
        |error: &client::Error| !error.left && error.code.as_deref().is_some_and(|code| code.starts_with("XX"));
    if stayed && done.as_ref().is_err_and(internal) {
        drop(session);
        session = fresh()?;
        done = run(&mut session, asked, time);
    }
    Ok((session, done))
}
