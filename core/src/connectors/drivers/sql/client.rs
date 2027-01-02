//! A client of Postgres's protocol, version 3: one blocking connection, the
//! extended form of a statement, and values as their text. No wait goes past
//! the instant that its caller gives.

mod scram;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod live;
mod wire;

use std::io;
use std::sync::Arc;
use std::time::Instant;

use super::transaction::GRACE;

use crate::connectors::http_client::ANSWER_MAX;
use crate::connectors::trust;
use scram::Scram;
use wire::Wire;

/// Where a database is, and who asks.
pub(crate) struct Place {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) password: String,
    /// `None`: everything goes in clear.
    pub(crate) tls: Option<Arc<rustls::ClientConfig>>,
    /// The `application_name` of the session.
    pub(crate) name: String,
}

impl Place {
    /// `host:port`, as an error says it.
    pub(crate) fn at(&self) -> String {
        match self.host.contains(':') {
            true => format!("[{}]:{}", self.host, self.port),
            false => format!("{}:{}", self.host, self.port),
        }
    }
}

pub(crate) struct Connection {
    wire: Wire,
    /// `host:port`, as an error says it.
    at: String,
    server: String,
    /// It does not answer as it should: it is not used again.
    broken: bool,
    /// A transaction waits for its commit ([`Connection::begin`]).
    open: bool,
    /// The most bytes of rows that a transaction may be answered with.
    pub(crate) bytes_max: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) oid: u32,
    /// The table that it is a column of, and its number there, as the server
    /// gives them through a `returning` and a `with` too. 0 of what a
    /// statement computes.
    pub(crate) of: (u32, u16),
}

/// What a statement takes and gives, as the server describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Described {
    pub(crate) parameters: Vec<u32>,
    pub(crate) columns: Vec<Column>,
}

impl Described {
    /// Whether the values are written and the rows are read as for `other`.
    /// The tables may be others, made again under the names of the former ones.
    fn is_as(&self, other: &Described) -> bool {
        fn read(described: &Described) -> impl Iterator<Item = (&str, u32)> {
            described.columns.iter().map(|one| (one.name.as_str(), one.oid))
        }
        self.parameters == other.parameters && read(self).eq(read(other))
    }
}

/// One statement of a transaction.
pub(crate) struct Work {
    pub(crate) text: String,
    /// It says the transaction's isolation, and comes before any query.
    pub(crate) isolates: bool,
    /// What [`Connection::describe`] gave, for which `values` are written.
    pub(crate) described: Described,
    pub(crate) values: Vec<Option<String>>,
    /// The most rows that it may give. None: all that it gives are asked for,
    /// and none is kept.
    pub(crate) rows_max: Option<u32>,
    /// The rows that it has to write. When it writes fewer, the transaction is
    /// undone, and what its statements did is the answer all the same, up to
    /// one that is refused.
    pub(crate) least: u64,
}

/// What a statement did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Done {
    pub(crate) columns: Vec<Column>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
    /// The rows that the server says were given or written. None of a command
    /// of which it says no number, as `call`.
    pub(crate) count: Option<u64>,
    /// It had more rows than `rows_max`.
    pub(crate) more: bool,
}

/// A transaction whose statements are done, and that its caller ends.
#[derive(Debug, Default)]
pub(crate) struct Opened {
    /// Nothing is open any more when one of them had more rows than it may
    /// give.
    pub(crate) done: Vec<Done>,
    /// Its number, by which its server says later how it ended. None: it has
    /// written nothing, and locked no row.
    pub(crate) number: Option<u64>,
    /// Its time, `now()`, as the values that hold it are given: with the
    /// session's zone, and without.
    pub(crate) times: Vec<String>,
}

/// How a transaction that goes on no more ended, as its server says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Done,
    Undone,
    /// It is too old for the server to say.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The system is down or not as the statement wants it: hold.
    Down,
    /// Try again.
    Again,
    /// This statement with these values will not go through.
    Fixed,
}

#[derive(Debug)]
pub(crate) struct Error {
    pub(crate) kind: Kind,
    /// The server's code, when the server gave the error.
    pub(crate) code: Option<String>,
    pub(crate) why: String,
    /// What would commit had left when it failed: nobody knows whether it was
    /// done.
    pub(crate) left: bool,
    /// Nothing says whether what was asked is its cause: the session ended or
    /// nothing came in time, once the values had begun to leave, or a partition
    /// is missing for a row.
    pub(crate) unclear: bool,
    /// The statement of the transaction that failed, counted from 0, when that
    /// is known.
    pub(crate) at: Option<usize>,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

impl std::error::Error for Error {}

/// What an error of the server means for the one who asked. `read` says that
/// the server had read the statement as it is written and had its values: the
/// error is then of a value, or of what the statement does, and its code says
/// which. Without that it is of no value, whatever its code: of the server, of
/// who asks, or of the statement.
pub(crate) fn kind_of(code: &str, read: bool) -> Kind {
    match code {
        _ if !read => Kind::Down,
        // a conflict with another transaction, a time limit of the server
        "40001" | "40P01" | "55P03" | "57014" | "57P05" | "25P03" | "25P04" => Kind::Again,
        // a value that is a small language of its own: a text search, a path
        // in a document
        "42601" => Kind::Fixed,
        // what it holds is damaged
        "XX001" | "XX002" => Kind::Down,
        // the session or the server ends, a database or a schema is not there,
        // a server behind this one cannot be reached, a sequence is at its end,
        // a table is not ready, or the statement is none that this transaction
        // may run
        "57P01" | "57P02" | "57P03" | "57P04" | "3D000" | "3F000" | "HV00N" | "2200H" | "55000" | "25001" | "25006" | "2D000" => Kind::Down,
        // the connection, the server's resources and its disks, who asks, what
        // is not supported, and what the statement names or may not touch
        _ if ["08", "53", "58", "28", "42", "0A"].iter().any(|class| code.starts_with(class)) => Kind::Down,
        // 22, 23, P0 and every other
        _ => Kind::Fixed,
    }
}

/// A text for a log line: no control character, 300 characters at most.
fn clean(text: &str) -> String {
    text.chars().map(|c| if c.is_control() { ' ' } else { c }).take(300).collect()
}

fn local(kind: Kind, why: &str) -> Error {
    Error { kind, code: None, why: clean(why), left: false, unclear: false, at: None }
}

/// An error that the server gave: its code and its message, never the detail,
/// which holds values.
struct Said {
    code: String,
    message: String,
    /// The function of the server that raised it.
    raised_by: String,
    /// The session ends with it.
    fatal: bool,
    /// What [`kind_of`] calls so.
    read: bool,
}

impl Said {
    fn of(body: &[u8]) -> Said {
        let (mut code, mut message, mut raised_by) = (String::new(), String::new(), String::new());
        let (mut severity, mut plain) = (String::new(), String::new());
        for field in body.split(|&b| b == 0) {
            let Some((&name, value)) = field.split_first() else { break };
            let value = String::from_utf8_lossy(value).into_owned();
            match name {
                b'C' => code = value.chars().filter(char::is_ascii_alphanumeric).take(5).collect(),
                b'M' => message = value,
                b'S' => severity = value,
                // not translated, where `S` may be
                b'V' => plain = value,
                b'R' => raised_by = value,
                _ => {}
            }
        }
        let severity = if plain.is_empty() { severity } else { plain };
        Said { code, message, raised_by, fatal: severity == "FATAL" || severity == "PANIC", read: false }
    }

    fn error(&self, left: bool) -> Error {
        // three codes say two things each, and who raised them tells which
        let raised = (self.code.as_str(), self.raised_by.as_str());
        let kind = match raised {
            // A value is too long for an index. Or else no number is left for a
            // transaction that writes, until the tables are vacuumed.
            ("54000", "GetNewTransactionId" | "GetNewMultiXactId") => Kind::Down,
            // A table is not ready. Or else a function of this database says
            // so of a row.
            ("55000", "exec_stmt_raise") if self.read => Kind::Fixed,
            (code, _) => kind_of(code, self.read),
        };
        Error {
            kind: if self.fatal && kind == Kind::Fixed { Kind::Down } else { kind },
            code: Some(self.code.clone()),
            why: clean(&format!("Postgres {}: {}", self.code, self.message)),
            left,
            // A row breaks a rule of its table. Or else it has no partition,
            // as on the first day of a month that nobody made one for.
            unclear: raised == ("23514", "ExecFindPartition"),
            at: None,
        }
    }
}

/// An error of the connection itself, said with where it goes.
fn lost(at: &str, error: &io::Error, left: bool) -> Error {
    let why = match (trust::said(error), error.kind()) {
        (Some(do_this), _) => do_this.to_string(),
        (None, io::ErrorKind::TimedOut) => "no answer in time".to_string(),
        (None, io::ErrorKind::UnexpectedEof) => "the server closed the connection".to_string(),
        (None, _) => error.to_string(),
    };
    Error { kind: Kind::Down, code: None, why: clean(&format!("Postgres at {at}: {why}")), left, unclear: false, at: None }
}

fn unexpected(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

fn wrong_kind(kind: u8) -> io::Error {
    unexpected(&format!("a message {:?} where the protocol allows none", kind as char))
}

/// The messages that a server may send at any time: a notice, a setting that
/// changed, a notification.
fn at_any_time(kind: u8) -> bool {
    matches!(kind, b'N' | b'S' | b'A')
}

/// The body of a message, read from its start; a read past its end is an error.
struct Body<'a>(&'a [u8]);

impl<'a> Body<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if n > self.0.len() {
            return Err(unexpected("a message shorter than what it holds"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn u16(&mut self) -> io::Result<u16> {
        self.take(2).map(|b| u16::from_be_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> io::Result<u32> {
        self.take(4).map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    /// Up to the next zero byte, which is passed.
    fn name(&mut self) -> io::Result<&'a [u8]> {
        let end = self.0.iter().position(|&b| b == 0).ok_or_else(|| unexpected("a text without its end"))?;
        let name = self.take(end)?;
        self.take(1)?;
        Ok(name)
    }

    fn end(self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(unexpected("a message longer than what it holds"))
        }
    }
}

/// The types of a statement's parameters.
fn parameters_of(body: &[u8]) -> io::Result<Vec<u32>> {
    let mut body = Body(body);
    let types = (0..body.u16()?).map(|_| body.u32()).collect::<io::Result<_>>()?;
    body.end()?;
    Ok(types)
}

/// A column's name and type, and whether the name is UTF-8.
fn columns_of(body: &[u8]) -> io::Result<(Vec<Column>, bool)> {
    let mut body = Body(body);
    let (mut columns, mut text) = (Vec::new(), true);
    for _ in 0..body.u16()? {
        let name = body.name()?;
        text &= std::str::from_utf8(name).is_ok();
        let name = String::from_utf8_lossy(name).into_owned();
        let of = (body.u32()?, body.u16()?);
        let oid = body.u32()?;
        // the size, the modifier and the format
        body.take(8)?;
        columns.push(Column { name, oid, of });
    }
    body.end()?;
    Ok((columns, text))
}

/// A row's values, and whether they are all UTF-8.
fn row_of(body: &[u8]) -> io::Result<(Vec<Option<String>>, bool)> {
    let mut body = Body(body);
    let (mut row, mut text) = (Vec::new(), true);
    for _ in 0..body.u16()? {
        let length = body.u32()?;
        row.push(match length {
            u32::MAX => None,
            n => {
                let value = body.take(n as usize)?;
                Some(String::from_utf8(value.to_vec()).unwrap_or_else(|e| {
                    text = false;
                    String::from_utf8_lossy(e.as_bytes()).into_owned()
                }))
            }
        });
    }
    body.end()?;
    Ok((row, text))
}

/// Appends a message: its type, its length, its body.
fn put(out: &mut Vec<u8>, kind: u8, body: impl FnOnce(&mut Vec<u8>)) {
    out.push(kind);
    let from = out.len();
    out.extend_from_slice(&[0; 4]);
    body(out);
    // a body of 4 GiB cannot be: the server would refuse the length
    let length = u32::try_from(out.len() - from).unwrap_or(0);
    out[from..from + 4].copy_from_slice(&length.to_be_bytes());
}

fn text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

/// The types of the parameters are left to the server, at each call: one that
/// it is given would still stand after the column's type has changed, and the
/// value would go through the former type without a word.
fn parse(out: &mut Vec<u8>, statement: &str) {
    put(out, b'P', |out| {
        text(out, "");
        text(out, statement);
        out.extend_from_slice(&[0, 0]);
    });
}

/// Asks what the unnamed statement takes and gives.
fn describe(out: &mut Vec<u8>) {
    put(out, b'D', |out| out.extend_from_slice(b"S\0"));
}

/// The values, and the results, in their text form.
fn bind(out: &mut Vec<u8>, values: &[Option<&str>]) {
    put(out, b'B', |out| {
        // the unnamed portal, the unnamed statement, no format codes: text
        out.extend_from_slice(&[0, 0, 0, 0]);
        out.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for value in values {
            match value {
                None => out.extend_from_slice(&u32::MAX.to_be_bytes()),
                Some(value) => {
                    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
                    out.extend_from_slice(value.as_bytes());
                }
            }
        }
        out.extend_from_slice(&[0, 0]);
    });
}

/// What one statement of a pipeline is answered with.
#[derive(Clone, Copy)]
struct Step {
    /// It is described: what it takes and gives.
    described: bool,
    /// The most rows that it was asked for. 0: all of them, and none is kept.
    most: u32,
}

/// Appends one statement: Parse, Describe when `step` says so, Bind, Execute.
fn statement(out: &mut Vec<u8>, sql: &str, values: &[Option<&str>], step: Step) {
    parse(out, sql);
    if step.described {
        describe(out);
    }
    bind(out, values);
    put(out, b'E', |out| {
        text(out, "");
        out.extend_from_slice(&step.most.to_be_bytes());
    });
}

fn sync(out: &mut Vec<u8>) {
    put(out, b'S', |_| {});
}

/// A statement that the runtime sends of its own: begin, commit, rollback, the
/// transaction's settings. None gives a row.
const OWN: Step = Step { described: false, most: 0 };

/// A question of the runtime's own, whose first row is its answer.
const ASKED: Step = Step { described: false, most: 1 };

/// The number of a transaction, and its time. One that has written nothing
/// has no number.
pub(crate) const NUMBER: &str = "select pg_current_xact_id_if_assigned()::text, now()::text, localtimestamp::text";

/// Who ends a transaction.
#[derive(Clone, Copy, PartialEq)]
enum Ends {
    /// It reads, and its commit goes with its statements.
    AtOnce,
    /// Its commit goes once their answers were judged.
    Judged,
    /// Its caller.
    ByItsCaller,
}

/// What came for a statement.
#[derive(Default)]
struct Got {
    /// None for one of the runtime's own, and for one that the server refused
    /// before it described it.
    described: Option<Described>,
    rows: Vec<Vec<Option<String>>>,
    /// The command's tag; none when the rows asked for were all given before
    /// the statement's end.
    tag: Option<String>,
    /// A value or a name is not UTF-8.
    garbled: bool,
}

impl Got {
    /// The rows that the server counts: its tag ends with their number, but
    /// for `call`, `show`, `explain`.
    fn count(&self) -> Option<u64> {
        self.tag.as_deref()?.rsplit(' ').next()?.parse().ok()
    }
}

/// How the answers to a pipeline ended.
enum End {
    /// ReadyForQuery, with the state of the transaction.
    Ready(u8),
    /// The server's error, and the state when it still answers.
    Refused(Said, Option<u8>),
    /// The rows are more bytes than an answer may hold. What comes after is
    /// not read: the connection ends there.
    Large,
    /// The connection failed.
    Lost(io::Error),
}

impl Connection {
    /// Connects, over TLS when `place` has it, and logs in.
    pub(crate) fn open(place: &Place, until: Instant) -> Result<Connection, Error> {
        let at = place.at();
        for (what, given) in [("user", &place.user), ("database", &place.database), ("password", &place.password), ("name", &place.name)] {
            if given.contains('\0') {
                return Err(local(Kind::Down, &format!("Postgres at {at}: the {what} holds a zero byte")));
            }
        }
        let host = place.host.trim_start_matches('[').trim_end_matches(']');
        let failed = |e: io::Error| lost(&at, &e, false);
        let mut wire = Wire::connect(host, place.port, until).map_err(failed)?;
        if let Some(config) = &place.tls {
            // SSLRequest: a length and the number that stands for it
            wire.send(&[0, 0, 0, 8, 4, 210, 22, 47]).map_err(failed)?;
            match wire.byte().map_err(failed)? {
                b'S' => wire.secure(config.clone(), host).map_err(failed)?,
                b'N' => {
                    let why = "the server speaks no TLS: give it a certificate, or write TLS = false, and everything goes in clear";
                    return Err(local(Kind::Down, &format!("Postgres at {at}: {why}")));
                }
                other => return Err(failed(wrong_kind(other))),
            }
        }
        let mut connection = Connection { wire, at: at.clone(), server: String::new(), broken: true, open: false, bytes_max: ANSWER_MAX };
        connection.log_in(place)?;
        connection.broken = false;
        Ok(connection)
    }

    /// `host:port`.
    pub(crate) fn at(&self) -> &str {
        &self.at
    }

    /// The version that the server says.
    pub(crate) fn server(&self) -> &str {
        &self.server
    }

    fn log_in(&mut self, place: &Place) -> Result<(), Error> {
        let mut out = vec![0; 4];
        out.extend_from_slice(&196_608u32.to_be_bytes());
        let settings = [
            ("user", place.user.as_str()),
            ("database", place.database.as_str()),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO"),
            ("TimeZone", "UTC"),
            // how a quoted text of a statement is read. A pooler such as
            // PgBouncer keeps track of it
            ("standard_conforming_strings", "on"),
            ("application_name", place.name.as_str()),
        ];
        for (name, value) in settings {
            text(&mut out, name);
            text(&mut out, value);
        }
        out.push(0);
        let length = (out.len() as u32).to_be_bytes();
        out[..4].copy_from_slice(&length);

        let at = self.at.clone();
        let failed = |e: io::Error| lost(&at, &e, false);
        let refused = |why: &str| local(Kind::Down, &format!("Postgres at {at}: {why}"));
        self.wire.send(&out).map_err(failed)?;
        let mut scram: Option<Scram> = None;
        // the server has proved that it knows the password, or none is asked
        let mut proved = true;
        let mut logged_in = false;
        loop {
            let (kind, body) = self.wire.message().map_err(failed)?;
            match kind {
                b'E' => {
                    let mut said = Said::of(&body);
                    // a server is not to say back what it was given
                    if place.password.len() >= 4 {
                        said.message = said.message.replace(&place.password, "***");
                    }
                    return Err(said.error(false));
                }
                b'R' if !logged_in => {
                    let mut body = Body(&body);
                    let asked = body.u32().map_err(failed)?;
                    let mut answer = Vec::new();
                    match asked {
                        0 if proved => logged_in = true,
                        0 => return Err(refused("the server lets in before it has proved that it knows the password")),
                        3 if scram.is_none() => {
                            if !self.wire.secured() {
                                return Err(refused("the server asks for the password in clear, which goes over TLS only: take TLS = false out, or give its pg_hba.conf line scram-sha-256"));
                            }
                            put(&mut answer, b'p', |out| text(out, &place.password));
                        }
                        5 => return Err(refused("the server asks for md5, which is not spoken: set password_encryption = 'scram-sha-256' and give the role its password again")),
                        7..=9 => return Err(refused("the server asks for GSSAPI or SSPI, which are not spoken: give the role a line in pg_hba.conf with scram-sha-256")),
                        10 if scram.is_none() => {
                            if !body.0.split(|&b| b == 0).any(|m| m == b"SCRAM-SHA-256") {
                                return Err(refused("the server offers no SCRAM-SHA-256"));
                            }
                            let exchange = Scram::new(&place.password).map_err(|why| refused(&why))?;
                            let first = exchange.client_first();
                            put(&mut answer, b'p', |out| {
                                text(out, "SCRAM-SHA-256");
                                out.extend_from_slice(&(first.len() as u32).to_be_bytes());
                                out.extend_from_slice(&first);
                            });
                            (scram, proved) = (Some(exchange), false);
                        }
                        11 => {
                            let exchange = scram.as_mut().ok_or_else(|| failed(unexpected("SCRAM goes on before it has begun")))?;
                            let proof = exchange.client_final(body.0).map_err(|why| refused(&why))?;
                            put(&mut answer, b'p', |out| out.extend_from_slice(&proof));
                        }
                        12 => {
                            let exchange = scram.as_ref().ok_or_else(|| failed(unexpected("SCRAM ends before it has begun")))?;
                            exchange.check_server_final(body.0).map_err(|why| refused(&why))?;
                            proved = true;
                        }
                        other => return Err(refused(&format!("the server asks for a way to log in (number {other}) that is not spoken"))),
                    }
                    if !answer.is_empty() {
                        self.wire.send(&answer).map_err(failed)?;
                    }
                }
                b'S' => {
                    let mut body = Body(&body);
                    let name = body.name().map_err(failed)?;
                    if name == b"server_version" {
                        self.server = clean(&String::from_utf8_lossy(body.name().map_err(failed)?));
                    }
                }
                // the key that would cancel a statement
                b'K' if logged_in => {}
                b'Z' if logged_in => return Ok(()),
                b'N' => {}
                other => return Err(failed(wrong_kind(other))),
            }
        }
    }

    /// Whether the connection can take another request, before it is sent.
    fn ready(&mut self, until: Instant) -> Result<(), Error> {
        self.wire.until = until;
        if self.broken {
            return Err(local(Kind::Down, &format!("Postgres at {}: the connection is not used again", self.at)));
        }
        if self.open {
            return Err(local(Kind::Down, &format!("Postgres at {}: a transaction is open on this connection", self.at)));
        }
        if Instant::now() >= until {
            return Err(local(Kind::Down, &format!("Postgres at {}: no time left", self.at)));
        }
        Ok(())
    }

    /// Open, and nothing to read: it can be used again.
    pub(crate) fn at_rest(&mut self) -> bool {
        !self.broken && !self.open && self.wire.quiet()
    }

    /// The types of a statement's parameters and its columns. Nothing is run.
    ///
    /// To read a statement that writes, the server waits for the lock of its
    /// table: it is asked in a transaction that is then undone, with a limit
    /// under which the server ends that wait by itself.
    pub(crate) fn describe(&mut self, statement: &str, until: Instant) -> Result<Described, Error> {
        self.ready(until)?;
        // what is left less the server's word, as for a statement that is run,
        // and never 0, which is no limit
        let left = until.saturating_duration_since(Instant::now());
        let stop = (left - GRACE.min(left / 5)).as_nanos().div_ceil(1_000_000).max(1);
        let described = self.ask_description(statement, stop as u64);
        self.close_if_broken();
        described
    }

    fn ask_description(&mut self, statement: &str, stop_ms: u64) -> Result<Described, Error> {
        if statement.contains('\0') {
            return Err(local(Kind::Fixed, "a statement holds a zero byte"));
        }
        let mut out = Vec::new();
        self::statement(&mut out, "begin read only", &[], OWN);
        self::statement(&mut out, &format!("set local statement_timeout = {stop_ms}"), &[], OWN);
        parse(&mut out, statement);
        describe(&mut out);
        sync(&mut out);
        self.broken = true;
        let answer = self.wire.send(&out).and_then(|()| self.description());
        // whatever came, from a server that still answers
        if matches!(answer, Ok((_, None | Some((_, Some(_)))))) {
            self.rollback();
        }
        match answer {
            Ok((described, refused)) => match (described, refused) {
                (_, Some((said, _))) => {
                    self.broken |= said.fatal;
                    Err(said.error(false))
                }
                (Some((described, garbled)), None) => {
                    if garbled {
                        return Err(local(Kind::Down, "a column's name is not UTF-8"));
                    }
                    Ok(described)
                }
                (None, None) => Err(lost(&self.at, &unexpected("no description of the statement"), false)),
            },
            Err(e) => Err(lost(&self.at, &e, false)),
        }
    }

    /// The answers to the two statements that open the transaction, to Parse,
    /// Describe of the statement and Sync.
    #[allow(clippy::type_complexity)]
    fn description(&mut self) -> io::Result<(Option<(Described, bool)>, Option<(Said, Option<u8>)>)> {
        let (mut parsed, mut parameters, mut described) = (false, None, None);
        // of the two statements before: how many are done
        let mut own = 0;
        loop {
            let (kind, body) = self.wire.message()?;
            match kind {
                b'1' | b'2' if own < 2 => {}
                b'C' if own < 2 => own += 1,
                b'1' if !parsed => parsed = true,
                b't' if parsed && parameters.is_none() => parameters = Some(parameters_of(&body)?),
                b'T' | b'n' if parameters.is_some() && described.is_none() => {
                    let (columns, text) = if kind == b'T' { columns_of(&body)? } else { (Vec::new(), true) };
                    described = Some((columns, !text));
                }
                b'E' => {
                    let said = Said::of(&body);
                    let state = if said.fatal { None } else { self.state().ok() };
                    return Ok((None, Some((said, state))));
                }
                b'Z' if described.is_some() && body == b"T" => {
                    let described = parameters.zip(described).map(|(parameters, (columns, garbled))| {
                        (Described { parameters, columns }, garbled)
                    });
                    return Ok((described, None));
                }
                kind if at_any_time(kind) => {}
                other => return Err(wrong_kind(other)),
            }
        }
    }

    /// The state that ReadyForQuery says, after an error.
    fn state(&mut self) -> io::Result<u8> {
        loop {
            match self.wire.message()? {
                (b'Z', body) if body.len() == 1 => return Ok(body[0]),
                (kind, _) if at_any_time(kind) => {}
                (kind, _) => return Err(wrong_kind(kind)),
            }
        }
    }

    /// Sends a pipeline and reads the answers: what each statement gave, and
    /// how it ended. The connection stays out of use until the caller has seen
    /// that it is as it should be.
    fn pipeline(&mut self, out: &[u8], steps: &[Step]) -> (Vec<Got>, End) {
        self.broken = true;
        let mut all = Vec::new();
        let end = match self.wire.send(out) {
            Ok(()) => self.answers(steps, &mut all).unwrap_or_else(End::Lost),
            Err(e) => End::Lost(e),
        };
        (all, end)
    }

    /// Reads what each statement is answered with. The one that the server
    /// refuses is among them too, as far as it went.
    fn answers(&mut self, steps: &[Step], all: &mut Vec<Got>) -> io::Result<End> {
        // the bytes of the rows read
        let mut bytes = 0u64;
        for &step in steps {
            let mut got = Got::default();
            let (mut parsed, mut parameters, mut bound) = (false, None, false);
            loop {
                let (kind, length) = self.wire.head()?;
                if kind == b'D' && bound && step.described && step.most == 0 {
                    self.wire.skip()?;
                    continue;
                }
                // a row past the bound is not waited for
                if kind == b'D' && step.described {
                    bytes = bytes.saturating_add(length.saturating_sub(4) as u64);
                    if bytes > self.bytes_max {
                        return Ok(End::Large);
                    }
                }
                let (kind, body) = self.wire.message()?;
                let described = got.described.is_some() || !step.described;
                match kind {
                    b'1' if !parsed => parsed = true,
                    b't' if parsed && !described && parameters.is_none() => parameters = Some(parameters_of(&body)?),
                    b'T' | b'n' if !described && parameters.is_some() => {
                        let (columns, text) = if kind == b'T' { columns_of(&body)? } else { (Vec::new(), true) };
                        got.garbled = !text;
                        got.described = parameters.take().map(|parameters| Described { parameters, columns });
                    }
                    b'2' if parsed && described && !bound => bound = true,
                    b'D' if bound && got.rows.len() < step.most as usize => {
                        let (row, text) = row_of(&body)?;
                        if got.described.as_ref().is_some_and(|described| described.columns.len() != row.len()) {
                            return Err(unexpected("a row that does not have the described columns"));
                        }
                        got.garbled |= !text;
                        got.rows.push(row);
                    }
                    b'C' if bound => {
                        got.tag = Some(String::from_utf8_lossy(Body(&body).name()?).into_owned());
                        break;
                    }
                    // the most rows asked for, or an empty statement
                    b's' | b'I' if bound => break,
                    b'E' => {
                        let said = Said::of(&body);
                        let state = if said.fatal { None } else { self.state().ok() };
                        // no value is given before the description, and none
                        // to a statement of the runtime's own
                        let read = got.described.is_some();
                        all.push(got);
                        return Ok(End::Refused(Said { read, fatal: state.is_none(), ..said }, state));
                    }
                    // a COPY is answered with messages of its own
                    b'G' | b'H' | b'W' => return Err(io::Error::new(io::ErrorKind::Unsupported, "a statement cannot COPY")),
                    kind if at_any_time(kind) => {}
                    other => return Err(wrong_kind(other)),
                }
            }
            all.push(got);
        }
        self.state().map(End::Ready)
    }

    /// Ends a transaction that is to write nothing. The connection serves
    /// again when the server answers as it should.
    fn rollback(&mut self) {
        let mut out = Vec::new();
        statement(&mut out, "rollback", &[], OWN);
        sync(&mut out);
        let (_, end) = self.pipeline(&out, &[OWN]);
        self.broken = !matches!(end, End::Ready(b'I'));
    }

    /// Runs the statements in one transaction. The commit of one that writes
    /// goes by itself, once the answers have been read and can be given: until
    /// then nothing is written, whatever happens. None when a statement is no
    /// more what its description says, which is that of a table before a
    /// change: nothing is written.
    ///
    /// `stop_ms` is the server's `statement_timeout`, which does not time the
    /// commit itself: what a deferred constraint does there, `until` alone
    /// bounds. It is also how long the server waits for the commit.
    pub(crate) fn transaction(&mut self, reads: bool, stop_ms: u64, work: &[Work], until: Instant) -> Result<Option<Vec<Done>>, Error> {
        self.ready(until)?;
        let opened = self.run(if reads { Ends::AtOnce } else { Ends::Judged }, stop_ms, work);
        self.close_if_broken();
        Ok(opened?.map(|opened| opened.done))
    }

    /// [`Connection::transaction`], of one that writes, up to its commit: what
    /// its statements did, with its number. It stays open until
    /// [`Connection::commit`] or [`Connection::undo`], and this connection
    /// serves for nothing else meanwhile. Dropped with it, it is undone. The
    /// server undoes it too once it hears nothing for `stop_ms`.
    ///
    /// Each statement sees what was committed before it began, whatever the
    /// role would have: after one that waited, the next one sees what it waited
    /// for.
    pub(crate) fn begin(&mut self, stop_ms: u64, work: &[Work], until: Instant) -> Result<Option<Opened>, Error> {
        self.ready(until)?;
        let opened = self.run(Ends::ByItsCaller, stop_ms, work);
        self.close_if_broken();
        opened
    }

    /// Commits the transaction that is open. Once the commit has left, an
    /// error says whether the server had undone it.
    pub(crate) fn commit(&mut self, until: Instant) -> Result<(), Error> {
        self.ends(until)?;
        let done = self.send_commit();
        self.close_if_broken();
        done
    }

    /// Undoes the transaction that is open: whether the server said that it
    /// did. If not, the connection is closed, and the server undoes it once it
    /// sees that.
    pub(crate) fn undo(&mut self, until: Instant) -> bool {
        let open = self.ends(until).is_ok();
        if open {
            self.rollback();
            self.close_if_broken();
        }
        open && !self.broken
    }

    /// The transaction that is open is none any more after what comes now.
    fn ends(&mut self, until: Instant) -> Result<(), Error> {
        self.wire.until = until;
        match std::mem::take(&mut self.open) {
            true => Ok(()),
            false => Err(local(Kind::Down, &format!("Postgres at {}: no transaction is open on this connection", self.at))),
        }
    }

    /// The first row of what `sql`, a question of the runtime's own, gives: in
    /// the transaction that is open, or by itself.
    pub(crate) fn ask(&mut self, sql: &str, until: Instant) -> Result<Vec<Option<String>>, Error> {
        let open = std::mem::take(&mut self.open);
        let asked = self.ready(until).and_then(|()| self.question(sql, open));
        self.open = open;
        self.close_if_broken();
        asked
    }

    fn question(&mut self, sql: &str, open: bool) -> Result<Vec<Option<String>>, Error> {
        let mut out = Vec::new();
        statement(&mut out, sql, &[], ASKED);
        sync(&mut out);
        let (mut got, end) = self.pipeline(&out, &[ASKED]);
        let (well, failed) = if open { (b'T', b'E') } else { (b'I', b'I') };
        match end {
            End::Ready(state) if state == well => self.broken = false,
            End::Refused(said, state) => {
                // what was open takes nothing more but its end
                self.broken = said.fatal || state != Some(failed);
                return Err(said.error(false));
            }
            End::Lost(e) => return Err(lost(&self.at, &e, false)),
            End::Ready(_) | End::Large => return Err(lost(&self.at, &unexpected("the question is not answered as it should be"), false)),
        }
        let row = got.pop().and_then(|mut got| got.rows.pop());
        row.ok_or_else(|| lost(&self.at, &unexpected("no answer to the question"), false))
    }

    /// How the transaction `number` ended, which goes on no more.
    ///
    /// One that the server never had, or that it lost in a crash before anything
    /// of it was on its disk, did nothing. Its number is one that the server has
    /// not reached: `pg_xact_status` is then an error, which would end the
    /// transaction that asks. Or another transaction has been given it: one
    /// that goes on is seen to be another, one that is committed is not.
    pub(crate) fn how_ended(&mut self, number: u64, until: Instant) -> Result<Ended, Error> {
        let ask = format!(
            "select case when '{number}'::xid8 < pg_snapshot_xmax(pg_current_snapshot()) then pg_xact_status('{number}'::xid8) else 'aborted' end"
        );
        Ok(match self.ask(&ask, until)?.first().and_then(Option::as_deref) {
            Some("committed") => Ended::Done,
            Some("aborted" | "in progress") => Ended::Undone,
            _ => Ended::Unknown,
        })
    }

    /// The numbers of the columns that are the primary key of a table. None:
    /// it has no such key.
    pub(crate) fn key_of(&mut self, table: u32, until: Instant) -> Result<Vec<u16>, Error> {
        let key = "pg_catalog.array_to_string(conkey, ' ') from pg_catalog.pg_constraint";
        let said = self.ask(&format!("select (select {key} where conrelid = {table} and contype = 'p')"), until)?;
        let numbers = said.first().and_then(Option::as_deref).unwrap_or_default().split(' ');
        Ok(numbers.filter_map(|number| number.parse().ok()).collect())
    }

    /// A connection that is not used again is closed at once: a session that
    /// stayed would keep an open transaction and its locks.
    fn close_if_broken(&mut self) {
        if self.broken {
            self.open = false;
            self.wire.close();
        }
    }

    fn run(&mut self, ends: Ends, stop_ms: u64, work: &[Work]) -> Result<Option<Opened>, Error> {
        let reads = ends == Ends::AtOnce;
        for work in work {
            if work.text.contains('\0') {
                return Err(local(Kind::Fixed, "a statement holds a zero byte"));
            }
            if work.values.len() != work.described.parameters.len() || work.values.len() > u16::MAX as usize {
                return Err(local(Kind::Fixed, "a statement's values are not as many as its parameters"));
            }
        }

        let (mut out, mut steps) = (Vec::new(), Vec::new());
        let limit = format!("set local statement_timeout = {stop_ms}");
        let silence = format!("set local idle_in_transaction_session_timeout = {stop_ms}");
        let settings = [
            match ends {
                Ends::AtOnce => "begin read only",
                Ends::Judged => "begin",
                Ends::ByItsCaller => "begin isolation level read committed",
            },
            // no select: a statement may begin with `set transaction
            // isolation level`, which no query may come before
            limit.as_str(),
            // a runtime that is gone before its commit keeps no lock longer
            // than its call
            silence.as_str(),
            // floats with all their digits, whatever the role says
            "set local extra_float_digits = 1",
        ];
        for own in settings {
            statement(&mut out, own, &[], OWN);
            steps.push(OWN);
        }
        let mut open = reads;
        for work in work {
            // Once a query has run, the server lets nothing make a transaction
            // that reads write.
            if open && !work.isolates {
                open = false;
                statement(&mut out, "select where false", &[], OWN);
                steps.push(OWN);
            }
            // one more than allowed, which says that there are more
            let most = work.rows_max.map_or(0, |most| most.min(i32::MAX as u32 - 1) + 1);
            let step = Step { described: true, most };
            let values: Vec<Option<&str>> = work.values.iter().map(Option::as_deref).collect();
            statement(&mut out, &work.text, &values, step);
            steps.push(step);
        }
        if reads {
            statement(&mut out, "commit", &[], OWN);
            steps.push(OWN);
        }
        if ends == Ends::ByItsCaller {
            statement(&mut out, NUMBER, &[], ASKED);
            steps.push(ASKED);
        }
        sync(&mut out);

        let (mut got, end) = self.pipeline(&out, &steps);
        let of_it = match ends {
            Ends::ByItsCaller if got.len() == steps.len() => got.last_mut().and_then(|got| got.rows.pop()),
            _ => None,
        };
        let mut of_it = of_it.unwrap_or_default().into_iter();
        let number = of_it.next().flatten().and_then(|number| number.parse().ok());
        // one that is refused is the last that is read
        let last = got.len().checked_sub(1).filter(|&last| steps[last].described);
        let works: Vec<Got> = got.into_iter().zip(&steps).filter(|(_, step)| step.described).map(|(got, _)| got).collect();
        let stands = |(got, work): (&Got, &Work)| got.described.as_ref().is_none_or(|now| now.is_as(&work.described));
        let stands = works.iter().zip(work).all(stands);
        let short = works.iter().zip(work).any(|(got, work)| got.count().is_some_and(|rows| rows < work.least));
        let told = |works: Vec<Got>| -> Vec<Done> { works.into_iter().zip(work).map(|(got, work)| done(got, work.rows_max)).collect() };
        match end {
            End::Ready(b'I') if reads => self.broken = false,
            End::Ready(b'T') if !reads => self.broken = false,
            End::Ready(b'I') => {
                let mut error = local(Kind::Fixed, "a statement ended the transaction: what came before it may be written");
                error.left = true;
                return Err(error);
            }
            End::Ready(_) => {
                let error = lost(&self.at, &unexpected("the transaction is not where it should be"), false);
                return Err(Error { unclear: true, ..error });
            }
            End::Refused(said, state) => {
                match state {
                    Some(b'E') => self.rollback(),
                    Some(b'I') => self.broken = false,
                    _ => {}
                }
                // what a value was written for may be why it is refused
                if !stands && !said.fatal {
                    return Ok(None);
                }
                if short {
                    return Ok(Some(Opened { done: told(works), ..Opened::default() }));
                }
                // the end of the session is no statement's
                let at = last.filter(|_| !said.fatal).map(|_| works.len() - 1);
                let error = said.error(false);
                return Err(Error { at, unclear: error.unclear || said.fatal, ..error });
            }
            End::Large => {
                let why = format!("the answer is more than {} bytes: select fewer rows or columns; nothing is written", self.bytes_max);
                return Err(local(Kind::Fixed, &why));
            }
            End::Lost(e) => {
                let error = lost(&self.at, &e, false);
                return Err(match e.kind() {
                    io::ErrorKind::Unsupported => Error { kind: Kind::Fixed, ..error },
                    _ => Error { unclear: true, ..error },
                });
            }
        }

        let garbled = works.iter().any(|got| got.garbled);
        let done = told(works);
        if !reads {
            if !stands || garbled || short || done.iter().any(|done| done.more) {
                self.rollback();
            } else if ends == Ends::ByItsCaller {
                self.open = true;
            } else {
                self.send_commit()?;
            }
        }
        if !stands {
            return Ok(None);
        }
        if garbled {
            return Err(local(Kind::Fixed, "a value is not UTF-8: the database's encoding does not hold it as a text"));
        }
        Ok(Some(Opened { done, number, times: of_it.flatten().collect() }))
    }

    /// Whether the session goes on, by what the server has said of itself since
    /// its last answer.
    fn goes_on(&mut self) -> Result<(), Error> {
        loop {
            match self.wire.heard() {
                Ok(None) => return Ok(()),
                Ok(Some((kind, _))) if at_any_time(kind) => {}
                Ok(Some((b'E', body))) => return Err(Said::of(&body).error(false)),
                Ok(Some((kind, _))) => return Err(lost(&self.at, &wrong_kind(kind), false)),
                Err(e) => return Err(lost(&self.at, &e, false)),
            }
        }
    }

    /// Commits what was run. Once the commit has left, an error says whether
    /// the server had undone it.
    fn send_commit(&mut self) -> Result<(), Error> {
        if Instant::now() >= self.wire.until {
            self.rollback();
            let error = local(Kind::Down, &format!("Postgres at {}: no time left to commit: nothing is written", self.at));
            return Err(Error { unclear: true, ..error });
        }
        // An end that came before is not taken for an answer to the commit:
        // nobody would know then whether it was done.
        if let Err(error) = self.goes_on() {
            self.broken = true;
            return Err(Error { unclear: true, ..error });
        }
        let mut out = Vec::new();
        statement(&mut out, "commit", &[], OWN);
        sync(&mut out);
        let (got, end) = self.pipeline(&out, &[OWN]);
        match got.first().and_then(|got| got.tag.as_deref()) {
            // once it is answered it is done, whatever comes next
            Some("COMMIT") => {
                self.broken = !matches!(end, End::Ready(b'I'));
                return Ok(());
            }
            Some("ROLLBACK") => return Err(local(Kind::Fixed, "Postgres rolled the transaction back at its commit")),
            _ => {}
        }
        let goes_on = matches!(end, End::Refused(_, Some(_)));
        let error = match end {
            End::Lost(e) => lost(&self.at, &e, true),
            End::Refused(said, state) => {
                // An error that the server gave says that nothing was done,
                // but for two: the connection's own (a pooler that lost its
                // server), and the end of the session.
                let unsure = said.fatal || said.code.starts_with("08") || said.code.starts_with("57P");
                self.broken = state != Some(b'I');
                // what was left to the commit is of the statements
                Said { read: true, fatal: state.is_none(), ..said }.error(unsure)
            }
            End::Ready(_) | End::Large => lost(&self.at, &unexpected("the commit is not answered as it should be"), true),
        };
        Err(Error { unclear: !goes_on, ..error })
    }
}

fn done(mut got: Got, rows_max: Option<u32>) -> Done {
    let more = rows_max.is_some_and(|most| got.rows.len() > most as usize);
    got.rows.truncate(rows_max.unwrap_or(0) as usize);
    let count = got.count();
    let columns = got.described.map(|described| described.columns).unwrap_or_default();
    Done { columns, rows: got.rows, count, more }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.broken {
            // Terminate
            self.wire.part(&[b'X', 0, 0, 0, 4]);
        }
    }
}
