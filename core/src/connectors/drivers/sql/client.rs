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

use crate::connectors::http_client::ANSWER_MAX;
use crate::connectors::trust;
use super::values;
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

pub(crate) struct Connection {
    wire: Wire,
    /// `host:port`, as an error says it.
    at: String,
    server: String,
    /// It does not answer as it should: it is not used again.
    broken: bool,
    /// The most bytes of rows that a transaction may be answered with.
    pub(crate) bytes_max: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) oid: u32,
}

/// What a statement takes and gives, as the server describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Described {
    pub(crate) parameters: Vec<u32>,
    pub(crate) columns: Vec<Column>,
}

/// One statement of a transaction.
pub(crate) struct Work {
    pub(crate) text: String,
    /// The types of `$1`, `$2`…, as [`Connection::describe`] gave them.
    pub(crate) parameters: Vec<u32>,
    pub(crate) values: Vec<Option<String>>,
    /// Its description has columns.
    pub(crate) gives_rows: bool,
    pub(crate) rows_max: u32,
}

/// What a statement did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Done {
    pub(crate) columns: Vec<Column>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
    /// The rows that the server says were given or written.
    pub(crate) count: u64,
    /// It had more rows than `rows_max`.
    pub(crate) more: bool,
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
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

impl std::error::Error for Error {}

/// What an error of the server means for the one who asked, by its code.
pub(crate) fn kind_of(code: &str) -> Kind {
    match code {
        // a conflict with another transaction, a time limit of the server
        "40001" | "40P01" | "55P03" | "57014" | "57P05" | "25P03" | "25P04" => Kind::Again,
        // the session or the server ends, or the database is not there, or
        // the transaction may not write
        "57P01" | "57P02" | "57P03" | "57P04" | "3D000" | "25006" => Kind::Down,
        // the connection, the server's resources, who asks, what is not
        // supported, and what the statement names or may not touch
        _ if ["08", "53", "28", "42", "0A"].iter().any(|class| code.starts_with(class)) => Kind::Down,
        // 22, 23, P0 and every other
        _ => Kind::Fixed,
    }
}

/// A text for a log line: no control character, 300 characters at most.
fn clean(text: &str) -> String {
    text.chars().map(|c| if c.is_control() { ' ' } else { c }).take(300).collect()
}

fn local(kind: Kind, why: &str) -> Error {
    Error { kind, code: None, why: clean(why), left: false }
}

/// An error that the server gave: its code and its message, never the detail,
/// which holds values.
struct Said {
    code: String,
    message: String,
    /// The session ends with it.
    fatal: bool,
}

impl Said {
    fn of(body: &[u8]) -> Said {
        let (mut code, mut message, mut severity, mut plain) = (String::new(), String::new(), String::new(), String::new());
        for field in body.split(|&b| b == 0) {
            let Some((&name, value)) = field.split_first() else { break };
            let value = String::from_utf8_lossy(value).into_owned();
            match name {
                b'C' => code = value.chars().filter(char::is_ascii_alphanumeric).take(5).collect(),
                b'M' => message = value,
                b'S' => severity = value,
                // not translated, where `S` may be
                b'V' => plain = value,
                _ => {}
            }
        }
        let severity = if plain.is_empty() { severity } else { plain };
        Said { code, message, fatal: severity == "FATAL" || severity == "PANIC" }
    }

    fn error(&self, left: bool) -> Error {
        Error {
            kind: kind_of(&self.code),
            code: Some(self.code.clone()),
            why: clean(&format!("Postgres {}: {}", self.code, self.message)),
            left,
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
    Error { kind: Kind::Down, code: None, why: clean(&format!("Postgres at {at}: {why}")), left }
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

/// A column's name and type, and whether the name is UTF-8.
fn columns_of(body: &[u8]) -> io::Result<(Vec<Column>, bool)> {
    let mut body = Body(body);
    let (mut columns, mut text) = (Vec::new(), true);
    for _ in 0..body.u16()? {
        let name = body.name()?;
        text &= std::str::from_utf8(name).is_ok();
        let name = String::from_utf8_lossy(name).into_owned();
        // the table and its column come before the type; the size, the
        // modifier and the format after it
        body.take(6)?;
        let oid = body.u32()?;
        body.take(8)?;
        columns.push(Column { name, oid });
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

fn parse(out: &mut Vec<u8>, statement: &str, types: &[u32]) {
    put(out, b'P', |out| {
        text(out, "");
        text(out, statement);
        out.extend_from_slice(&(types.len() as u16).to_be_bytes());
        types.iter().for_each(|oid| out.extend_from_slice(&oid.to_be_bytes()));
    });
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
    /// Its portal is described: its columns, or that it has none.
    described: bool,
    /// The most rows that it was asked for.
    most: u32,
}

/// Appends one statement: Parse, Bind, Describe of the portal when `step` says
/// so, Execute.
fn statement(out: &mut Vec<u8>, sql: &str, types: &[u32], values: &[Option<&str>], step: Step) {
    parse(out, sql, types);
    bind(out, values);
    if step.described {
        put(out, b'D', |out| out.extend_from_slice(b"P\0"));
    }
    put(out, b'E', |out| {
        text(out, "");
        out.extend_from_slice(&step.most.to_be_bytes());
    });
}

fn sync(out: &mut Vec<u8>) {
    put(out, b'S', |_| {});
}

/// A statement that the runtime sends of its own: begin, commit, rollback.
/// None gives more than one row, and each is asked for two: an Execute that
/// stops at its count leaves the statement's timer running, and the next
/// statement would run under the session's `statement_timeout`.
const OWN: Step = Step { described: false, most: 2 };

/// What came for a statement that ran to its end.
#[derive(Default)]
struct Got {
    columns: Vec<Column>,
    rows: Vec<Vec<Option<String>>>,
    /// The command's tag; none when the rows asked for were all given before
    /// the statement's end.
    tag: Option<String>,
    /// A value or a name is not UTF-8.
    garbled: bool,
    /// Why its columns make no document: two have one name.
    twice: Option<String>,
    /// Its rows are more bytes than an answer may hold.
    large: bool,
}

/// How the answers to a pipeline ended.
enum End {
    /// ReadyForQuery, with the state of the transaction.
    Ready(u8),
    /// The server's error, and the state when it still answers.
    Refused(Said, Option<u8>),
    /// The connection failed.
    Lost(io::Error),
}

impl Connection {
    /// Connects, over TLS when `place` has it, and logs in.
    pub(crate) fn open(place: &Place, until: Instant) -> Result<Connection, Error> {
        let at = match place.host.contains(':') {
            true => format!("[{}]:{}", place.host, place.port),
            false => format!("{}:{}", place.host, place.port),
        };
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
        let mut connection = Connection { wire, at: at.clone(), server: String::new(), broken: true, bytes_max: ANSWER_MAX };
        connection.log_in(place)?;
        connection.broken = false;
        Ok(connection)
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
        if Instant::now() >= until {
            return Err(local(Kind::Down, &format!("Postgres at {}: no time left", self.at)));
        }
        Ok(())
    }

    /// Open, and nothing to read: it can be used again.
    pub(crate) fn at_rest(&mut self) -> bool {
        !self.broken && self.wire.quiet()
    }

    /// The types of a statement's parameters and its columns. Nothing is run.
    pub(crate) fn describe(&mut self, statement: &str, until: Instant) -> Result<Described, Error> {
        self.ready(until)?;
        let described = self.ask_description(statement);
        self.close_if_broken();
        described
    }

    fn ask_description(&mut self, statement: &str) -> Result<Described, Error> {
        if statement.contains('\0') {
            return Err(local(Kind::Fixed, "a statement holds a zero byte"));
        }
        let mut out = Vec::new();
        parse(&mut out, statement, &[]);
        put(&mut out, b'D', |out| out.extend_from_slice(b"S\0"));
        sync(&mut out);
        self.broken = true;
        let answer = self.wire.send(&out).and_then(|()| self.description());
        match answer {
            Ok((described, refused)) => match (described, refused) {
                (_, Some((said, state))) => {
                    self.broken = state != Some(b'I') || said.fatal;
                    Err(said.error(false))
                }
                (Some((described, garbled)), None) => {
                    self.broken = false;
                    if garbled {
                        return Err(local(Kind::Fixed, "a column's name is not UTF-8"));
                    }
                    Ok(described)
                }
                (None, None) => Err(lost(&self.at, &unexpected("no description of the statement"), false)),
            },
            Err(e) => Err(lost(&self.at, &e, false)),
        }
    }

    /// The answers to Parse, Describe of the statement and Sync.
    #[allow(clippy::type_complexity)]
    fn description(&mut self) -> io::Result<(Option<(Described, bool)>, Option<(Said, Option<u8>)>)> {
        let (mut parsed, mut parameters, mut described) = (false, None, None);
        loop {
            let (kind, body) = self.wire.message()?;
            match kind {
                b'1' if !parsed => parsed = true,
                b't' if parsed && parameters.is_none() => {
                    let mut body = Body(&body);
                    let mut types = Vec::new();
                    for _ in 0..body.u16()? {
                        types.push(body.u32()?);
                    }
                    body.end()?;
                    parameters = Some(types);
                }
                b'T' | b'n' if parameters.is_some() && described.is_none() => {
                    let (columns, text) = if kind == b'T' { columns_of(&body)? } else { (Vec::new(), true) };
                    described = Some((columns, !text));
                }
                b'E' => {
                    let said = Said::of(&body);
                    let state = if said.fatal { None } else { self.state().ok() };
                    return Ok((None, Some((said, state))));
                }
                b'Z' if described.is_some() && body == b"I" => {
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

    /// Sends a pipeline and reads the answers: what each statement that ran to
    /// its end gave, and how it ended. The connection stays out of use until
    /// the caller has seen that it is as it should be.
    fn pipeline(&mut self, out: &[u8], steps: &[Step]) -> (Vec<Got>, End) {
        self.broken = true;
        let mut done = Vec::new();
        let end = match self.wire.send(out) {
            Ok(()) => self.answers(steps, &mut done).unwrap_or_else(End::Lost),
            Err(e) => End::Lost(e),
        };
        (done, end)
    }

    fn answers(&mut self, steps: &[Step], done: &mut Vec<Got>) -> io::Result<End> {
        // the bytes of the rows read, and the rows past what is kept of them
        let mut bytes = 0u64;
        for &step in steps {
            let mut got = Got::default();
            let (mut parsed, mut bound, mut described) = (false, false, !step.described);
            let mut rows = 0;
            loop {
                let (kind, body) = self.wire.message()?;
                match kind {
                    b'1' if !parsed => parsed = true,
                    b'2' if parsed && !bound => bound = true,
                    b'T' if bound && !described => {
                        let (columns, text) = columns_of(&body)?;
                        let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
                        got.twice = values::columns(&names).err();
                        (got.columns, got.garbled, described) = (columns, !text, true);
                    }
                    b'n' if bound && !described => described = true,
                    b'D' if bound && described && rows < step.most => {
                        rows += 1;
                        // not the row that the time limit is set by
                        if step.described {
                            bytes = bytes.saturating_add(body.len() as u64);
                        }
                        // past the bound, what comes is read and dropped
                        if bytes > self.bytes_max {
                            got.large = true;
                            got.rows = Vec::new();
                            continue;
                        }
                        let (row, text) = row_of(&body)?;
                        if step.described && row.len() != got.columns.len() {
                            return Err(unexpected("a row that does not have the described columns"));
                        }
                        got.garbled |= !text;
                        got.rows.push(row);
                    }
                    b'C' if bound && described => {
                        got.tag = Some(String::from_utf8_lossy(Body(&body).name()?).into_owned());
                        break;
                    }
                    // the most rows asked for, or an empty statement
                    b's' | b'I' if bound && described => break,
                    b'E' => {
                        let said = Said::of(&body);
                        let state = if said.fatal { None } else { self.state().ok() };
                        return Ok(End::Refused(said, state));
                    }
                    // a COPY is answered with messages of its own
                    b'G' | b'H' | b'W' => return Err(io::Error::new(io::ErrorKind::Unsupported, "a statement cannot COPY")),
                    kind if at_any_time(kind) => {}
                    other => return Err(wrong_kind(other)),
                }
            }
            done.push(got);
        }
        match self.state() {
            Ok(state) => Ok(End::Ready(state)),
            Err(e) => Err(e),
        }
    }

    /// Ends a transaction that is to write nothing. The connection serves
    /// again when the server answers as it should.
    fn rollback(&mut self) {
        let mut out = Vec::new();
        statement(&mut out, "rollback", &[], &[], OWN);
        sync(&mut out);
        let (_, end) = self.pipeline(&out, &[OWN]);
        self.broken = !matches!(end, End::Ready(b'I'));
    }

    /// The error of a pipeline that did not end well. `leaves`: it held the
    /// commit of a transaction that writes; `at_commit`: only the commit's
    /// answer was still to come.
    fn failed(&mut self, end: End, leaves: bool, at_commit: bool) -> Error {
        match end {
            End::Lost(e) => {
                let mut error = lost(&self.at, &e, leaves);
                if e.kind() == io::ErrorKind::Unsupported {
                    error.kind = Kind::Fixed;
                }
                error
            }
            End::Refused(said, state) => {
                // An error that the server gave says that nothing was done,
                // but for two: the connection's own (a pooler that lost its
                // server), and a session's end while the commit was awaited.
                let unsure = said.code.starts_with("08") || (at_commit && (said.fatal || said.code.starts_with("57P")));
                match state {
                    Some(b'E') => self.rollback(),
                    Some(b'I') => self.broken = false,
                    _ => {}
                }
                said.error(leaves && unsure)
            }
            End::Ready(_) => {
                let mut error = lost(&self.at, &unexpected("the transaction is not where it should be"), leaves);
                error.left = leaves;
                error
            }
        }
    }

    /// Runs the statements in one transaction, and commits it: one round trip.
    /// A transaction that writes and gives rows takes two, as the commit waits
    /// until the rows are known to be within `rows_max`; past it, nothing is
    /// written and `more` is said. `stop_ms` is the server's `statement_timeout`,
    /// which does not time the commit itself: what a deferred constraint does
    /// there, `until` alone bounds.
    pub(crate) fn transaction(&mut self, reads: bool, stop_ms: u64, work: &[Work], until: Instant) -> Result<Vec<Done>, Error> {
        self.ready(until)?;
        let done = self.run(reads, stop_ms, work);
        self.close_if_broken();
        done
    }

    /// A connection that is not used again is closed at once: a session that
    /// stayed would keep an open transaction and its locks.
    fn close_if_broken(&mut self) {
        if self.broken {
            self.wire.close();
        }
    }

    fn run(&mut self, reads: bool, stop_ms: u64, work: &[Work]) -> Result<Vec<Done>, Error> {
        for work in work {
            if work.text.contains('\0') {
                return Err(local(Kind::Fixed, "a statement holds a zero byte"));
            }
            if work.values.len() != work.parameters.len() || work.values.len() > u16::MAX as usize {
                return Err(local(Kind::Fixed, "a statement's values are not as many as its parameters"));
            }
        }
        let held = !reads && work.iter().any(|work| work.gives_rows);

        let (mut out, mut steps) = (Vec::new(), Vec::new());
        statement(&mut out, if reads { "begin read only" } else { "begin" }, &[], &[], OWN);
        let stop = stop_ms.to_string();
        // the time limit, and floats written with all their digits whatever
        // the role says
        let limits = "select set_config('statement_timeout', $1, true), set_config('extra_float_digits', '1', true)";
        statement(&mut out, limits, &[25], &[Some(stop.as_str())], OWN);
        steps.extend([OWN, OWN]);
        for work in work {
            // one more than allowed, which says that there are more
            let step = Step { described: true, most: work.rows_max.min(i32::MAX as u32 - 1) + 1 };
            let values: Vec<Option<&str>> = work.values.iter().map(Option::as_deref).collect();
            statement(&mut out, &work.text, &work.parameters, &values, step);
            steps.push(step);
        }
        if !held {
            statement(&mut out, "commit", &[], &[], OWN);
            steps.push(OWN);
        }
        sync(&mut out);

        let leaves = !reads && !held;
        let (mut got, end) = self.pipeline(&out, &steps);
        // once the commit is answered, it is done, whatever comes next
        let committed = !held && got.len() == steps.len() && got.last().is_some_and(|c| c.tag.as_deref() == Some("COMMIT"));
        match end {
            End::Ready(b'I') if committed => self.broken = false,
            End::Ready(b'T') if held => self.broken = false,
            _ if committed => {}
            End::Ready(_) if !held && got.last().is_some_and(|c| c.tag.as_deref() == Some("ROLLBACK")) => {
                return Err(local(Kind::Fixed, "Postgres rolled the transaction back at its commit"));
            }
            // a statement of the list ended the transaction itself
            End::Ready(_) if held => {
                let mut error = local(Kind::Fixed, "a statement ended the transaction: what came before it may be written");
                error.left = true;
                return Err(error);
            }
            end => {
                let at_commit = !held && got.len() + 1 == steps.len();
                return Err(self.failed(end, leaves, at_commit));
            }
        }

        let works: Vec<Got> = got.drain(..).skip(2).take(work.len()).collect();
        let garbled = works.iter().any(|got| got.garbled);
        let large = works.iter().any(|got| got.large);
        // what the table was changed to give since the statement was described
        let twice = works.iter().find_map(|got| got.twice.clone());
        let done: Vec<Done> = works.into_iter().zip(work).map(|(got, work)| done(got, work.rows_max)).collect();
        let more = done.iter().any(|done| done.more);
        if held {
            if garbled || more || large || twice.is_some() {
                self.rollback();
            } else {
                self.commit()?;
            }
        }
        // the commit went with statements that were said to give no rows
        if leaves && (more || garbled || large || twice.is_some()) {
            let mut error = local(Kind::Fixed, "a statement gave rows that its description did not have: it is committed, and its answer cannot be given");
            error.left = true;
            return Err(error);
        }
        if let Some(why) = twice {
            return Err(local(Kind::Fixed, &why));
        }
        if large {
            let why = format!("the answer is more than {} bytes: select fewer rows or columns; nothing is written", self.bytes_max);
            return Err(local(Kind::Fixed, &why));
        }
        if garbled {
            return Err(local(Kind::Fixed, "a value is not UTF-8: the database's encoding does not hold it as a text"));
        }
        Ok(done)
    }

    /// The second round trip of a transaction that writes and gives rows.
    fn commit(&mut self) -> Result<(), Error> {
        if Instant::now() >= self.wire.until {
            self.rollback();
            return Err(local(Kind::Down, &format!("Postgres at {}: no time left to commit: nothing is written", self.at)));
        }
        let mut out = Vec::new();
        statement(&mut out, "commit", &[], &[], OWN);
        sync(&mut out);
        let (got, end) = self.pipeline(&out, &[OWN]);
        match got.first().and_then(|c| c.tag.as_deref()) {
            Some("COMMIT") => {
                self.broken = !matches!(end, End::Ready(b'I'));
                Ok(())
            }
            Some("ROLLBACK") => Err(local(Kind::Fixed, "Postgres rolled the transaction back at its commit")),
            _ => Err(self.failed(end, true, true)),
        }
    }
}

fn done(mut got: Got, rows_max: u32) -> Done {
    let more = got.rows.len() > rows_max as usize;
    got.rows.truncate(rows_max as usize);
    // the tag ends with the number of rows, when the command has one
    let count = match &got.tag {
        Some(tag) => tag.rsplit(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0),
        None => got.rows.len() as u64,
    };
    Done { columns: got.columns, rows: got.rows, count, more }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.broken {
            // Terminate
            self.wire.part(&[b'X', 0, 0, 0, 4]);
        }
    }
}
