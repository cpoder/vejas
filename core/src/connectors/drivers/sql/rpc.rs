//! `driver "sql-rpc"`: a service that answers a flow's invoke with one
//! transaction on a Postgres database, `{rows, count}`, or with a list of
//! statements `{results: [{rows, count}, …]}`.

use std::sync::LazyLock;
use std::time::Instant;

use serde_json::{json, Map, Value};
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind, Setting, DAY_MS};

use super::client::{self, Done};
use super::pool::{self, Session};
use super::statement::Statement;
use super::transaction::{self, database, describe, key, open, place, statements, Asked, Database, Time, TIMEOUT_MS};
use super::{types, values};
pub(crate) use super::transaction::refuses_the_login;
use crate::connectors::{trust, Config};

const ROWS_MAX: u64 = 1_000;
const CONNECTIONS_MAX: u64 = 4;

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
        transaction::session(&place, &key, time.end).map_err(unmade)
    };
    let asked = Asked {
        work: planned.statements.iter().zip(planned.values.iter().map(Vec::as_slice)).collect(),
        reads: config.switch("READS"),
        rows_max: config.whole("ROWS_MAX").unwrap_or(ROWS_MAX) as u32,
    };
    let (mut session, done) = transaction::made(idle, fresh, &asked, time)?;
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
