//! One transaction on the database that a manifest names, as the service and
//! the sink both make it: where the database is and who asks, the session
//! with it, the statements as the server describes them, and the transaction,
//! made once more where that description is out of date.

use std::time::{Duration, Instant};

use serde_json::Value;
use vejas_connector::settings::{needed, setting, text, Setting};

use super::client::{self, Column, Connection, Done, Opened, Place, Work};
use super::pool::{self, Key, Session, Slot};
use super::statement::Statement;
use super::{types, values};
use crate::connectors::{trust, Config};

/// Where the database is, and who asks.
pub(super) const DATABASE: &[Setting] = &[
    needed("URL", "the database: postgres://host:port/database"),
    needed("USERNAME", "the role that logs in"),
    text("PASSWORD", "its password, given with secret()"),
    setting(
        "TLS",
        vejas_connector::settings::Kind::Switch { default: true },
        "false: everything goes in clear, for a server on this machine or a private network",
    ),
];

/// `TIMEOUT_MS`, when a manifest has none.
pub(super) const TIMEOUT_MS: u64 = 10_000;

/// How long before the end of a transaction's time its server stops a statement
/// by itself, at most: what its word takes to come back in time.
pub(super) const GRACE: Duration = Duration::from_secs(1);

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

    /// What is left of it for what is not the server's.
    pub(super) fn rest(&self) -> Duration {
        self.end.saturating_duration_since(Instant::now())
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

/// The statements of `SQL`, and whether it is a list of them. With `sink`, they
/// name a message's own values too ([`Statement::read`]).
pub(super) fn statements(sql: &Value, sink: bool) -> Result<(Vec<Statement>, bool), String> {
    let shape = "SQL is a text, or a list of texts";
    match sql {
        Value::String(one) => {
            let one = Statement::read(one, sink).map_err(|why| format!("SQL: {why}"))?;
            Ok((vec![one], false))
        }
        Value::Array(list) if !list.is_empty() => {
            let each = list.iter().enumerate().map(|(at, one)| {
                let one = one.as_str().ok_or(shape)?;
                Statement::read(one, sink).map_err(|why| format!("SQL, statement {}: {why}", at + 1))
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

/// An error of this side, and not of the server.
pub(super) fn own(kind: client::Kind, why: impl Into<String>) -> client::Error {
    client::Error { kind, code: None, why: why.into(), left: false, unclear: false, at: None }
}

/// Describes a statement and learns the types that it names. With `rows`, what
/// it gives is read, and two columns that no document can hold are refused.
pub(super) fn describe(
    session: &mut Session,
    statement: &Statement,
    rows: bool,
    until: Instant,
) -> Result<client::Described, client::Error> {
    let described = session.connection.describe(&statement.text, until)?;
    let mut named = described.parameters.clone();
    if rows {
        let names: Vec<&str> = described.columns.iter().map(|column| column.name.as_str()).collect();
        values::columns(&names).map_err(|why| own(client::Kind::Fixed, why))?;
        named.extend(described.columns.iter().map(|column| column.oid));
    }
    types::learn(&mut session.connection, &mut session.types, named.into_iter(), until)?;
    // the fault of the statement and its table, and of no message
    statement.refuses_the_body(&read_as(session, &described)).map_err(|why| own(client::Kind::Down, why))?;
    Ok(described)
}

/// Describes each of a manifest's statements, or says which one cannot be run
/// and why.
pub(super) fn describe_each(
    session: &mut Session,
    (statements, list): (&[Statement], bool),
    rows: bool,
    until: Instant,
) -> Result<Vec<client::Described>, String> {
    let each = statements.iter().enumerate().map(|(at, one)| {
        let of = of_list(list.then_some(at));
        describe(session, one, rows, until).map_err(|e| format!("{of}{}", e.why))
    });
    each.collect()
}

/// Which statement of a list is spoken of: `statement 2: `.
pub(super) fn of_list(at: Option<usize>) -> String {
    at.map(|at| format!("statement {}: ", at + 1)).unwrap_or_default()
}

/// What the test of a manifest says that it reached.
pub(super) fn reached(session: &Session, place: &Place) -> String {
    let server = session.connection.server().split(' ').next().unwrap_or_default();
    let tls = if place.tls.is_some() { "with TLS" } else { "without TLS" };
    format!("PostgreSQL {server}, as {} on {}, {tls}", place.user, place.database)
}

/// A value or a column, with its type: `id (int4)`.
pub(super) fn typed(session: &Session, name: &str, oid: u32) -> String {
    format!("{name} ({})", types::said(&session.types, oid))
}

/// Every value that the statements take, once, with its type.
pub(super) fn takes(session: &Session, statements: &[Statement], described: &[client::Described]) -> String {
    let mut takes: Vec<String> = Vec::new();
    for (statement, described) in statements.iter().zip(described) {
        for (name, &oid) in statement.names().zip(&described.parameters) {
            let one = typed(session, name, oid);
            if !takes.contains(&one) {
                takes.push(one);
            }
        }
    }
    if takes.is_empty() { "nothing".into() } else { takes.join(", ") }
}

/// The document of a row, each value as its column's type says.
pub(super) fn document(columns: &[Column], row: Vec<Option<String>>) -> Value {
    let fields = columns.iter().zip(row);
    Value::Object(fields.map(|(column, value)| (column.name.clone(), values::read(column.oid, value.as_deref()))).collect())
}

/// What the parameters of a statement are written as.
fn read_as(session: &Session, described: &client::Described) -> Vec<u32> {
    described.parameters.iter().map(|&oid| types::base(&session.types, oid)).collect()
}

/// One statement of a transaction, and what it is given.
pub(super) struct Given<'a> {
    pub(super) statement: &'a Statement,
    /// The value of each of its parameters.
    pub(super) values: &'a [Value],
    /// The message as it came, for a sink.
    pub(super) body: &'a [u8],
    /// The rows that it has to write, or else nothing is written.
    pub(super) least: u64,
}

/// A transaction, as the one who makes it asks for it.
pub(super) struct Asked<'a> {
    pub(super) work: Vec<Given<'a>>,
    /// It is read only.
    pub(super) reads: bool,
    /// The most rows that a statement may give. None: nobody reads its rows.
    pub(super) rows_max: Option<u32>,
}

/// What came of a transaction that met no error.
enum Tried {
    Done(Opened),
    /// A statement takes or gives something else than what was described.
    /// Nothing is written.
    Changed,
    /// A value cannot be written as the type that was described: the error of
    /// its statement. Nothing was sent.
    Unwritten(client::Error),
}

/// The transaction, once, with each statement described on this connection.
/// With `stays` it is left open ([`Connection::begin`]).
fn attempt(session: &mut Session, asked: &Asked, time: Time, stays: bool) -> Result<Tried, client::Error> {
    let mut work = Vec::new();
    for (at, &Given { statement, values, body, least }) in asked.work.iter().enumerate() {
        let described = match session.described.get(&statement.text) {
            Some(described) => described.clone(),
            None => {
                let described = describe(session, statement, asked.rows_max.is_some(), time.end)?;
                session.described.insert(statement.text.clone(), described.clone());
                described
            }
        };
        let values = match statement.bind(&read_as(session, &described), values, body) {
            Ok(values) => values,
            Err(why) => return Ok(Tried::Unwritten(client::Error { at: Some(at), ..own(client::Kind::Fixed, why) })),
        };
        let isolates = statement.isolates();
        work.push(Work { text: statement.text.clone(), isolates, described, values, rows_max: asked.rows_max, least });
    }
    let Some(left) = time.left() else {
        return Err(own(client::Kind::Again, "no time left: nothing was run"));
    };
    let opened = match stays {
        true => session.connection.begin(left, &work, time.end)?,
        false => session.connection.transaction(asked.reads, left, &work, time.end)?.map(|done| Opened { done, ..Opened::default() }),
    };
    let Some(mut opened) = opened else {
        return Ok(Tried::Changed);
    };
    for column in opened.done.iter_mut().flat_map(|done| &mut done.columns) {
        column.oid = types::base(&session.types, column.oid);
    }
    Ok(Tried::Done(opened))
}

/// The transaction, made once more where what was described is out of date: a
/// table was changed since.
pub(super) fn run(session: &mut Session, asked: &Asked, time: Time) -> Result<Vec<Done>, client::Error> {
    tried(session, asked, time, false).map(|opened| opened.done)
}

fn tried(session: &mut Session, asked: &Asked, time: Time, stays: bool) -> Result<Opened, client::Error> {
    let before = asked.work.iter().any(|one| session.described.contains_key(&one.statement.text));
    match attempt(session, asked, time, stays)? {
        Tried::Done(opened) => return Ok(opened),
        Tried::Unwritten(error) if !before => return Err(error),
        Tried::Unwritten(_) | Tried::Changed => {}
    }
    for one in &asked.work {
        session.described.remove(&one.statement.text);
    }
    match attempt(session, asked, time, stays)? {
        Tried::Done(opened) => Ok(opened),
        Tried::Unwritten(error) => Err(error),
        Tried::Changed => Err(own(client::Kind::Again, "its tables change while it is called: nothing is written")),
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
    let (session, opened) = ran(kept, fresh, asked, time, false)?;
    Ok((session, opened.map(|opened| opened.done)))
}

/// [`made`], up to its commit: the transaction is left open on the session,
/// for its caller to end.
#[allow(clippy::type_complexity)]
pub(super) fn opened<E>(
    kept: Option<Session>,
    fresh: impl Fn() -> Result<Session, E>,
    asked: &Asked,
    time: Time,
) -> Result<(Session, Result<Opened, client::Error>), E> {
    ran(kept, fresh, asked, time, true)
}

#[allow(clippy::type_complexity)]
fn ran<E>(
    kept: Option<Session>,
    fresh: impl Fn() -> Result<Session, E>,
    asked: &Asked,
    time: Time,
    stays: bool,
) -> Result<(Session, Result<Opened, client::Error>), E> {
    let stayed = kept.is_some();
    let mut session = kept.map_or_else(&fresh, Ok)?;
    let mut opened = tried(&mut session, asked, time, stays);
    // The server's own error can come from what a session that stayed open
    // remembers, as the types that its functions met before they were made
    // again: nothing is written, and a new session says whether it does.
    let internal =
        |error: &client::Error| !error.left && error.code.as_deref().is_some_and(|code| code.starts_with("XX"));
    if stayed && opened.as_ref().is_err_and(internal) {
        drop(session);
        session = fresh()?;
        opened = tried(&mut session, asked, time, stays);
    }
    Ok((session, opened))
}

/// What becomes of a session that made a transaction: it is kept for the next
/// one, if `again` says so. After a failure of the system it is closed, with
/// the idle ones: after a failover they lead to the former server.
pub(super) fn put_back(slot: Slot, mut session: Session, key: &Key, done: &Result<Vec<Done>, client::Error>, again: bool) {
    if matches!(done, Err(error) if error.kind == client::Kind::Down) {
        drop(session);
        pool::drain(key);
    } else if again && session.connection.at_rest() {
        pool::give(slot, session);
    }
}
