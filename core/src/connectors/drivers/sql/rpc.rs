//! `driver "sql-rpc"`: a service that answers a flow's invoke with one
//! transaction on a Postgres database, `{rows, count}`, or with a list of
//! statements `{results: [{rows, count}, …]}`.

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind, Setting, DAY_MS};

use super::client::{self, Connection, Done, Place, Work};
use super::pool::{self, Key, Session};
use super::statement::Statement;
use super::{types, values};
use crate::connectors::{trust, Config};

const TIMEOUT_MS: u64 = 10_000;
const ROWS_MAX: u64 = 1_000;
const CONNECTIONS_MAX: u64 = 4;

/// How long before a call's end its server stops a statement by itself, at
/// most: what its word takes to come back in time.
const GRACE: Duration = Duration::from_secs(1);

/// The time of one call.
#[derive(Clone, Copy)]
struct Time {
    /// `TIMEOUT_MS`.
    whole: Duration,
    /// When the server stops a statement by itself: a fifth of the whole
    /// before the end, and [`GRACE`] at most.
    stop: Instant,
    /// When the call ends, whatever the server does.
    end: Instant,
}

impl Time {
    fn of(config: &Config) -> Time {
        let whole = Duration::from_millis(config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS));
        let end = Instant::now() + whole;
        Time { whole, stop: end - GRACE.min(whole / 5), end }
    }

    /// What the server is given, in milliseconds rounded up: what it stops by
    /// itself ends at `stop` at the earliest, which tells it from a statement
    /// that somebody cancels. None when none is left.
    fn left(&self) -> Option<u64> {
        let left = self.stop.saturating_duration_since(Instant::now());
        (!left.is_zero()).then(|| left.as_nanos().div_ceil(1_000_000) as u64)
    }
}

/// What a service of `sql-rpc` declares.
pub(crate) static SQL_RPC: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("URL", "the database: postgres://host:port/database"),
        needed("USERNAME", "the role that logs in"),
        text("PASSWORD", "its password, given with secret()"),
        setting("TLS", Kind::Switch { default: true }, "false: everything goes in clear, for a server on this machine or a private network"),
        Setting { name: "SQL", kind: Kind::Any, needed: true, about: "a statement, or a list of statements run in one transaction; {name} is a value of the call" },
        setting("READS", Kind::Switch { default: false }, "true: the transaction is read only, and a tool that only reads may call the service"),
        whole("ROWS_MAX", 1, 100_000, ROWS_MAX, "the most rows that a statement may give"),
        whole("TIMEOUT_MS", 1, DAY_MS, TIMEOUT_MS, "how long a call takes at most"),
        whole("CONNECTIONS_MAX", 1, 100, CONNECTIONS_MAX, "the most connections open at once on an instance"),
    ];
    joined(&[&own, trust::SETTINGS, HOLD])
});

/// Why a call gave its run no answer.
#[derive(Debug)]
pub(crate) struct Unmade {
    pub(crate) error: String,
    /// A later delivery may get an answer.
    pub(crate) retry: bool,
    pub(crate) timed_out: bool,
    /// What would commit had left: nobody knows whether it was done.
    pub(crate) left: bool,
    /// The server's code.
    pub(crate) code: Option<String>,
}

impl Unmade {
    fn fixed(error: String) -> Self {
        Unmade { error, retry: false, timed_out: false, left: false, code: None }
    }
}

/// A database, as a URL says it.
#[derive(Debug, PartialEq)]
struct Database {
    host: String,
    port: u16,
    name: String,
}

const URL_FORM: &str = "URL is postgres://host:port/database";

/// What `url` says. No refusal quotes it: it may come from `secret()`.
fn database(url: &str) -> Result<Database, String> {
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
fn statements(sql: &Value) -> Result<(Vec<Statement>, bool), String> {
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

/// What is wrong with the literal that a file writes for `name`.
pub(crate) fn written(name: &str, value: &Value) -> Result<(), String> {
    match (name, value) {
        ("URL", Value::String(url)) => database(url).map(drop),
        ("SQL", sql) if !sql.is_null() => statements(sql).map(drop),
        _ => Ok(()),
    }
}

/// Whether arguments named `args` fit a service whose `SQL` is `sql` and whose
/// declaration names `settings`: each is a value of a statement, and each
/// value that a statement needs is among them. No setting fills a name.
pub(crate) fn fits(sql: &Value, args: &[&str], settings: &[&str]) -> Result<(), String> {
    fits_read(&statements(sql)?.0, args, settings)
}

fn fits_read(statements: &[Statement], args: &[&str], settings: &[&str]) -> Result<(), String> {
    let named: Vec<(&str, bool)> = statements.iter().flat_map(Statement::arguments).collect();
    if let Some(arg) = args.iter().find(|arg| settings.contains(arg)) {
        return Err(format!("the argument {arg} has the name of a setting of the service"));
    }
    if let Some(arg) = args.iter().find(|arg| !named.iter().any(|(name, _)| name == *arg)) {
        return Err(format!("the argument {arg} appears nowhere in its SQL"));
    }
    match named.iter().find(|(name, optional)| !optional && !args.contains(name)) {
        Some((name, _)) => Err(format!("its SQL names {{{name}}}, which is no argument of the call")),
        None => Ok(()),
    }
}

/// A call as it can be made, before anything is reached.
struct Planned {
    database: Database,
    statements: Vec<Statement>,
    list: bool,
    /// The value of each parameter of each statement.
    values: Vec<Vec<Value>>,
}

fn declared(config: &Config) -> Result<(Database, Vec<Statement>, bool), String> {
    let url = config.str("URL").ok_or("its declaration has no URL")?;
    let database = database(&url)?;
    let (statements, list) = statements(&config.value("SQL").ok_or("its declaration has no SQL")?)?;
    trust::refused(config, config.switch("TLS"), "TLS: with TLS = false")?;
    Ok((database, statements, list))
}

fn planned(config: &Config, args: &Map<String, Value>) -> Result<Planned, String> {
    let (database, statements, list) = declared(config)?;
    let given: Vec<&str> = args.keys().map(String::as_str).collect();
    let settings: Vec<&str> = config.0.keys().map(String::as_str).collect();
    fits_read(&statements, &given, &settings)?;
    let values = statements.iter().map(|one| one.values(args, None)).collect::<Result<_, _>>()?;
    Ok(Planned { database, statements, list, values })
}

/// Why a call with `args` cannot be made, if it cannot.
pub(crate) fn callable(config: &Config, args: &Map<String, Value>) -> Result<(), String> {
    planned(config, args).map(drop)
}

fn place(config: &Config, database: &Database, service: &str) -> Result<Place, String> {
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
        name: format!("vejas:{service}"),
    })
}

fn key(config: &Config, service: &str) -> Key {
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
fn describe(session: &mut Session, text: &str, until: Instant) -> Result<client::Described, client::Error> {
    let described = session.connection.describe(text, until)?;
    let names: Vec<&str> = described.columns.iter().map(|column| column.name.as_str()).collect();
    values::columns(&names).map_err(of_the_statement)?;
    let columns = described.columns.iter().map(|column| column.oid);
    let named = described.parameters.iter().copied().chain(columns);
    types::learn(&mut session.connection, &mut session.types, named, until)?;
    Ok(described)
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
fn attempt(session: &mut Session, planned: &Planned, config: &Config, time: Time) -> Result<Tried, client::Error> {
    let reads = config.switch("READS");
    let rows_max = config.whole("ROWS_MAX").unwrap_or(ROWS_MAX) as u32;
    let mut work = Vec::new();
    for (statement, values) in planned.statements.iter().zip(&planned.values) {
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
        work.push(Work { text: statement.text.clone(), isolates: statement.isolates(), described, values, rows_max });
    }
    let Some(left) = time.left() else {
        return Err(for_later("no time left: nothing was run"));
    };
    let Some(mut done) = session.connection.transaction(reads, left, &work, time.end)? else {
        return Ok(Tried::Changed);
    };
    for column in done.iter_mut().flat_map(|done| &mut done.columns) {
        column.oid = types::base(&session.types, column.oid);
    }
    Ok(Tried::Done(done))
}

/// The transaction, made once more where what was described is out of date: a
/// table was changed since.
fn run(session: &mut Session, planned: &Planned, config: &Config, time: Time) -> Result<Vec<Done>, client::Error> {
    let before = planned.statements.iter().any(|one| session.described.contains_key(&one.text));
    match attempt(session, planned, config, time)? {
        Tried::Done(done) => return Ok(done),
        Tried::Unwritten(why) if !before => return Err(of_the_statement(why)),
        Tried::Unwritten(_) | Tried::Changed => {}
    }
    for one in &planned.statements {
        session.described.remove(&one.text);
    }
    match attempt(session, planned, config, time)? {
        Tried::Done(done) => Ok(done),
        Tried::Unwritten(why) => Err(of_the_statement(why)),
        Tried::Changed => Err(for_later("its tables change while it is called: nothing is written")),
    }
}

fn documents(done: Done) -> Value {
    let Done { columns, rows, count, .. } = done;
    let rows: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            let fields = columns.iter().zip(row);
            Value::Object(fields.map(|(column, value)| (column.name.clone(), values::read(column.oid, value.as_deref()))).collect())
        })
        .collect();
    json!({"rows": rows, "count": count})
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
fn open(place: &Place, until: Instant) -> Result<Connection, client::Error> {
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

/// Makes the call of the service the flow names `service`. With `acts`, the
/// call of an approved action: on a connection of its own, described there
/// and sent once.
pub(crate) fn call(service: &str, config: &Config, args: &Map<String, Value>, acts: bool) -> Result<Map<String, Value>, Unmade> {
    let time = Time::of(config);
    let timeout = time.whole.as_millis();
    let planned = planned(config, args).map_err(Unmade::fixed)?;
    let key = key(config, service);
    let max = config.whole("CONNECTIONS_MAX").unwrap_or(CONNECTIONS_MAX) as usize;
    let unmade = |error: client::Error| {
        let timed_out = error.kind != client::Kind::Fixed && Instant::now() >= time.stop;
        let why = match timed_out {
            true => format!("timeout after {timeout} ms: {}", error.why),
            false => error.why,
        };
        Unmade { error: why, retry: error.kind != client::Kind::Fixed, timed_out, left: error.left, code: error.code }
    };
    let Some((slot, idle)) = pool::take(&key, max, acts, time.end) else {
        let why = format!("timeout after {timeout} ms: its {max} connections were taken (CONNECTIONS_MAX)");
        return Err(Unmade { retry: true, timed_out: true, ..Unmade::fixed(why) });
    };
    let fresh = || {
        // files that cannot be read: a later delivery may find them written
        let place = place(config, &planned.database, service).map_err(|why| Unmade { retry: true, ..Unmade::fixed(why) })?;
        open(&place, time.end).map(Session::new).map_err(|error| {
            if error.code.as_deref().is_some_and(refuses_the_login) {
                // the password may have been changed where it is kept
                crate::secrets::soon();
            }
            if error.kind == client::Kind::Down {
                pool::drain(&key);
            }
            unmade(error)
        })
    };
    let kept = idle.is_some();
    let mut session = idle.map_or_else(fresh, Ok)?;
    let mut done = run(&mut session, &planned, config, time);
    // The server's own error can come from what a session that stayed open
    // remembers, as the types that its functions met before they were made
    // again: nothing is written, and a new session says whether it does.
    let internal =
        |error: &client::Error| !error.left && error.code.as_deref().is_some_and(|code| code.starts_with("XX"));
    if kept && done.as_ref().is_err_and(internal) {
        drop(session);
        session = fresh()?;
        done = run(&mut session, &planned, config, time);
    }
    // after a failover the idle ones lead to the former server
    let down = matches!(&done, Err(error) if error.kind == client::Kind::Down);
    if down {
        drop(session);
        pool::drain(&key);
    } else if !acts && session.connection.at_rest() {
        pool::give(slot, session);
    }
    let done = done.map_err(unmade)?;
    if done.iter().any(|done| done.more) {
        let rows_max = config.whole("ROWS_MAX").unwrap_or(ROWS_MAX);
        return Err(Unmade::fixed(format!("more than {rows_max} rows: add a limit to the statement, or raise ROWS_MAX")));
    }
    let mut answers: Vec<Value> = done.into_iter().map(documents).collect();
    let answer = match planned.list {
        true => json!({"results": answers}),
        false => answers.pop().unwrap_or_default(),
    };
    Ok(match answer {
        Value::Object(answer) => answer,
        _ => Map::new(),
    })
}

/// The test of a declaration: it connects and describes, and runs nothing.
pub(crate) fn probe(service: &str, config: &Config) -> Result<String, String> {
    let until = Time::of(config).end;
    let (database, statements, list) = declared(config)?;
    let place = place(config, &database, service)?;
    let mut session = Session::new(open(&place, until).map_err(|e| e.why)?);
    let (mut takes, mut gives): (Vec<String>, Vec<String>) = (Vec::new(), Vec::new());
    for (at, statement) in statements.iter().enumerate() {
        let of = if list { format!("statement {} ", at + 1) } else { String::new() };
        let described = describe(&mut session, &statement.text, until).map_err(|e| format!("{of}{}", e.why))?;
        let typed = |name: &str, oid: u32| format!("{name} ({})", types::said(&session.types, oid));
        for (name, &oid) in statement.names().zip(&described.parameters) {
            let one = typed(name, oid);
            if !takes.contains(&one) {
                takes.push(one);
            }
        }
        let columns: Vec<String> = described.columns.iter().map(|c| typed(&c.name, c.oid)).collect();
        let columns = if columns.is_empty() { "no rows".into() } else { columns.join(", ") };
        gives.push(format!("{of}gives {columns}"));
    }
    let server = session.connection.server().split(' ').next().unwrap_or_default();
    let takes = if takes.is_empty() { "nothing".into() } else { takes.join(", ") };
    let tls = if place.tls.is_some() { "with TLS" } else { "without TLS" };
    Ok(format!(
        "PostgreSQL {server}, as {} on {}, {tls}; takes {takes}; {}",
        place.user,
        place.database,
        gives.join("; ")
    ))
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod live_tests;
