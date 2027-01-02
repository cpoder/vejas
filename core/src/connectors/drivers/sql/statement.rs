//! A statement as a manifest writes it: SQL, where `{name}` is a value and
//! never text. Each becomes a parameter, `$1`, `$2`…, and the values go to the
//! server beside the statement.
//!
//! The scanner knows what Postgres reads as quoted or as a comment, where a
//! brace is only a brace.

use std::collections::HashMap;

use serde_json::value::RawValue;
use serde_json::{Map, Value};
use vejas_connector::envelope::{rfc3339_of_millis, Envelope};

use super::values::{bound_body, bound_of};

/// The message as it came, for a sink.
const BODY: &str = "@body";
/// The names that a sink's statement takes of a message beside its fields.
const ENVELOPE: [&str; 5] = [BODY, "@id", "@key", "@time", "@subject"];

/// One step of a path into a document: `.sku`, `[0]`.
#[derive(Clone, Debug, PartialEq)]
enum Step {
    Field(String),
    Index(usize),
}

#[derive(Debug)]
struct Parameter {
    /// The path as the statement first writes it, without its `?`.
    written: String,
    /// The first step is a `Field`: the argument's name, or an envelope's.
    path: Vec<Step>,
    /// Every use of it says `?`: NULL when it is not there.
    optional: bool,
}

#[derive(Debug)]
pub struct Statement {
    /// The statement the server is given.
    pub text: String,
    /// In the order of `$1`, `$2`…
    parameters: Vec<Parameter>,
}

/// The envelope of the message a sink writes, and its subject.
#[derive(Clone, Copy)]
pub struct Enveloped<'a> {
    pub envelope: &'a Envelope,
    pub subject: &'a str,
}

/// A byte that an unquoted identifier of Postgres may start with: a letter,
/// `_`, or any byte of a character past ASCII.
fn starts_word(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c >= 0x80
}

/// A byte that goes on an identifier. `a$1` is one identifier.
fn in_word(c: u8) -> bool {
    starts_word(c) || c.is_ascii_digit() || c == b'$'
}

fn blank(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// Where the run of bytes that `more` accepts ends, from `i`.
fn run(b: &[u8], mut i: usize, more: impl Fn(u8) -> bool) -> usize {
    while b.get(i).is_some_and(|&c| more(c)) {
        i += 1;
    }
    i
}

/// Where a quoted text ends, after its closing quote. Its opening quote is at
/// `i`. A quote written twice is one of the text. With `backslash`, as in
/// `E'…'`, a backslash takes the byte after it. None if it is not closed: it
/// goes on to the end of the statement, and the server says so.
fn closed(b: &[u8], i: usize, backslash: bool) -> Option<usize> {
    let quote = b[i];
    let mut j = i + 1;
    while j < b.len() {
        if backslash && b[j] == b'\\' {
            j += 2;
        } else if b[j] != quote {
            j += 1;
        } else if b.get(j + 1) == Some(&quote) {
            j += 2;
        } else {
            return Some(j + 1);
        }
    }
    None
}

/// Where the `--` comment at `i` ends: before the end of its line.
fn line_end(b: &[u8], i: usize) -> usize {
    run(b, i, |c| c != b'\n' && c != b'\r')
}

/// Where the `/* */` comment at `i` ends. Such comments nest.
fn comment_end(b: &[u8], i: usize) -> usize {
    let (mut depth, mut j) = (1, i + 2);
    while j < b.len() {
        match (b[j], b.get(j + 1)) {
            (b'/', Some(b'*')) => (depth, j) = (depth + 1, j + 2),
            (b'*', Some(b'/')) => {
                (depth, j) = (depth - 1, j + 2);
                if depth == 0 {
                    return j;
                }
            }
            _ => j += 1,
        }
    }
    b.len()
}

/// The quote that goes on a text closed just before `i`: Postgres joins two
/// quoted texts that only blanks and `--` comments separate, with a new line
/// among them. What follows `E'…'` still reads backslashes.
fn goes_on(b: &[u8], mut i: usize) -> Option<usize> {
    let mut new_line = false;
    loop {
        match b.get(i) {
            Some(&c) if blank(c) => {
                new_line |= c == b'\n' || c == b'\r';
                i += 1;
            }
            Some(b'-') if b.get(i + 1) == Some(&b'-') => i = line_end(b, i),
            Some(b'\'') if new_line => return Some(i),
            _ => return None,
        }
    }
}

/// The length of the delimiter of a dollar-quoted text at `i`, `$$` or
/// `$tag$`.
fn dollar(b: &[u8], i: usize) -> Option<usize> {
    let mut j = i + 1;
    if b.get(j).is_some_and(|&c| starts_word(c)) {
        j = run(b, j, |c| in_word(c) && c != b'$');
    }
    (b.get(j) == Some(&b'$')).then_some(j + 1 - i)
}

/// A name of ASCII letters, digits and `_` that starts with no digit, at the
/// start of `text`: the name and what follows it.
pub(super) fn name(text: &str) -> Option<(&str, &str)> {
    let b = text.as_bytes();
    if !b.first().is_some_and(|&c| c.is_ascii_alphabetic() || c == b'_') {
        return None;
    }
    Some(text.split_at(run(b, 1, |c| c.is_ascii_alphanumeric() || c == b'_')))
}

/// `order.id`, `lines[0].sku`, and with `envelope` the envelope's names.
fn path(text: &str, envelope: bool) -> Option<Vec<Step>> {
    if text.starts_with('@') {
        return (envelope && ENVELOPE.contains(&text)).then(|| vec![Step::Field(text.into())]);
    }
    let (first, mut rest) = name(text)?;
    let mut steps = vec![Step::Field(first.into())];
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('.') {
            let (field, after) = name(after)?;
            steps.push(Step::Field(field.into()));
            rest = after;
        } else {
            let (digits, after) = rest.strip_prefix('[')?.split_once(']')?;
            // `parse` alone would take `+1`
            if !digits.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            steps.push(Step::Index(digits.parse().ok()?));
            rest = after;
        }
    }
    Some(steps)
}

/// Whether `text` is `{name}` or `{name?}` and nothing else: its path.
fn placeholder(text: &str, envelope: bool) -> Option<&str> {
    let inner = text.strip_prefix('{')?.strip_suffix('}')?;
    let inner = inner.strip_suffix('?').unwrap_or(inner);
    path(inner, envelope).map(|_| inner)
}

/// Where each `{name}` well written stands in the text between two quotes.
fn braced(inside: &str, envelope: bool) -> Vec<(usize, usize)> {
    let mut found: Vec<(usize, usize)> = Vec::new();
    for (from, _) in inside.match_indices('{') {
        let Some(to) = inside[from..].find('}').map(|at| from + at + 1) else { break };
        if placeholder(&inside[from..to], envelope).is_some() {
            found.push((from, to));
        }
    }
    found
}

/// The quoted text `inside`, written with its values outside the quotes:
/// `'%' || {q} || '%'`.
fn concatenated(inside: &str, values: &[(usize, usize)], prefix: &str) -> String {
    let (mut parts, mut at) = (Vec::new(), 0);
    for &(from, to) in values {
        if from > at {
            parts.push(format!("{prefix}'{}'", &inside[at..from]));
        }
        parts.push(inside[from..to].to_string());
        at = to;
    }
    if at < inside.len() {
        parts.push(format!("{prefix}'{}'", &inside[at..]));
    }
    parts.join(" || ")
}

/// The words of a statement from its start, in lower case: blanks and comments
/// are passed over, and what is no word ends them.
fn words(sql: &str) -> impl Iterator<Item = String> + '_ {
    let b = sql.as_bytes();
    let mut i = 0;
    std::iter::from_fn(move || {
        loop {
            match b.get(i) {
                Some(&c) if blank(c) => i += 1,
                Some(b'-') if b.get(i + 1) == Some(&b'-') => i = line_end(b, i),
                Some(b'/') if b.get(i + 1) == Some(&b'*') => i = comment_end(b, i),
                Some(&c) if starts_word(c) => break,
                _ => return None,
            }
        }
        let from = i;
        i = run(b, i, in_word);
        Some(sql[from..i].to_ascii_lowercase())
    })
}

/// Refused by its first word: what would end or begin the transaction that a
/// call is, or a sink's message, what the client does not carry, and what
/// would last on the connection after it.
fn refused_command(sql: &str, sink: bool) -> Result<(), String> {
    let mut words = words(sql);
    let Some(first) = words.next() else { return Ok(()) };
    let (one, those) = match sink {
        true => ("the sink opens the transaction of its messages, and ends it", "messages"),
        false => ("one call is one transaction, which the service opens and ends", "calls"),
    };
    let lasts = |what: &str, write: &str| Err(format!("{what}: it would last for the {those} that come after on the same connection: {write}"));
    match first.as_str() {
        "begin" | "start" | "commit" | "end" | "rollback" | "abort" | "savepoint" | "release" | "prepare" | "execute"
        | "deallocate" | "declare" | "fetch" | "move" | "close" => Err(format!("{first}: {one}")),
        "copy" => Err("copy is not carried: use insert … select from jsonb_to_recordset({lines}::jsonb)".into()),
        "listen" | "unlisten" | "discard" | "reset" => lasts(&first, "write set local"),
        "set" if !matches!(words.next().as_deref(), Some("local" | "transaction" | "constraints")) => lasts("set", "write set local"),
        "create" if words.take(2).any(|word| word == "temp" || word == "temporary") => {
            let text = sql.to_ascii_lowercase().split_whitespace().collect::<Vec<_>>().join(" ");
            if text.contains("on commit drop") { Ok(()) } else { lasts("a temporary table", "end it with on commit drop") }
        }
        _ => Ok(()),
    }
}

/// What `set transaction` may say of a transaction that reads and stays so.
const MODES: [&[&str]; 7] = [
    &["isolation", "level", "serializable"],
    &["isolation", "level", "repeatable", "read"],
    &["isolation", "level", "read", "committed"],
    &["isolation", "level", "read", "uncommitted"],
    &["read", "only"],
    &["deferrable"],
    &["not", "deferrable"],
];

impl Statement {
    /// Whether it says how the transaction reads, by the modes of [`MODES`]
    /// and nothing else: the server takes it before any query only.
    pub fn isolates(&self) -> bool {
        // the commas between the modes may be left out
        let text = self.text.replace(',', " ");
        let words: Vec<String> = words(&text).collect();
        let Some(mut modes) = words.strip_prefix(&["set".to_string(), "transaction".to_string()][..]) else { return false };
        while let Some(mode) = MODES.iter().find(|mode| modes.len() >= mode.len() && mode.iter().zip(modes).all(|(a, b)| a == b)) {
            modes = &modes[mode.len()..];
        }
        modes.is_empty()
    }

    /// Whether it sets a constant for its transaction: `set local …`.
    pub fn sets(&self) -> bool {
        words(&self.text).next().is_some_and(|first| first == "set")
    }

    /// Whether it may leave something of its own for the rest of its
    /// transaction: a table that it makes, or a value that it sets by the
    /// function that does. A statement that calls may too, since its work is
    /// in a function, which cannot be seen here. One that writes is taken to
    /// leave nothing by the functions that it calls.
    pub fn leaves(&self) -> bool {
        let may = match words(&self.text).next().as_deref() {
            Some("create" | "select" | "call" | "do" | "values" | "table") => true,
            Some("with") => !self.writes(),
            _ => false,
        };
        may || self.text.to_ascii_lowercase().contains("set_config")
    }

    /// Whether `insert`, `update`, `delete` or `merge` stands in it as a word
    /// of its own.
    fn writes(&self) -> bool {
        let mut words = self.text.as_bytes().split(|&c| !in_word(c));
        words.any(|word| ["insert", "update", "delete", "merge"].iter().any(|write| word.eq_ignore_ascii_case(write.as_bytes())))
    }

    /// Read the SQL of a manifest. With `envelope`, a sink's, `{@body}`,
    /// `{@id}`, `{@key}`, `{@time}` and `{@subject}` are names.
    pub fn read(sql: &str, envelope: bool) -> Result<Statement, String> {
        let b = sql.as_bytes();
        let mut out = Statement { text: String::with_capacity(sql.len()), parameters: Vec::new() };
        // something of a statement was seen, and then its `;`
        let (mut said, mut ended) = (false, false);
        let mut i = 0;
        while i < b.len() {
            let c = b[i];
            let next = b.get(i + 1).copied();
            // blanks and comments are no part of what is said
            let skipped = if blank(c) {
                Some(i + 1)
            } else if c == b'-' && next == Some(b'-') {
                Some(line_end(b, i))
            } else if c == b'/' && next == Some(b'*') {
                Some(comment_end(b, i))
            } else {
                None
            };
            if let Some(end) = skipped {
                out.text.push_str(&sql[i..end]);
                i = end;
                continue;
            }
            if ended {
                return Err("these are two statements: give a list of statements, one in each".into());
            }
            if c == b';' {
                ended = true;
                out.text.push(';');
                i += 1;
                continue;
            }
            said = true;
            let end = match c {
                b'{' => {
                    i = out.placeholder(sql, i, envelope)?;
                    continue;
                }
                b'\'' => out.quoted(sql, i, false, envelope)?,
                b'"' => {
                    // not closed: the server says so
                    let end = closed(b, i, false);
                    let inside = end.map_or("", |end| &sql[i + 1..end - 1]);
                    if let Some(&(from, to)) = braced(inside, envelope).first() {
                        let value = &inside[from..to];
                        return Err(format!("{value} is a value, and no name of a table or a column"));
                    }
                    end.unwrap_or(b.len())
                }
                b'$' if next.is_some_and(|c| c.is_ascii_digit()) => {
                    let end = run(b, i + 1, |c| c.is_ascii_digit());
                    let written = &sql[i..end];
                    return Err(format!(
                        "{written} is written by hand: write the value as {{name}}, and the parameters are numbered for you"
                    ));
                }
                b'$' => match dollar(b, i) {
                    Some(length) => {
                        let delimiter = &sql[i..i + length];
                        sql[i + length..].find(delimiter).map_or(b.len(), |at| i + 2 * length + at)
                    }
                    None => i + 1,
                },
                c if starts_word(c) => {
                    let end = run(b, i, in_word);
                    if matches!(&sql[i..end], "e" | "E") && b.get(end) == Some(&b'\'') {
                        out.text.push_str(&sql[i..end]);
                        i = end;
                        out.quoted(sql, i, true, envelope)?
                    } else {
                        end
                    }
                }
                c if c.is_ascii_digit() => run(b, i, |c| c.is_ascii_digit()),
                _ => i + 1,
            };
            out.text.push_str(&sql[i..end]);
            i = end;
        }
        if !said {
            return Err("the statement is empty".into());
        }
        refused_command(sql, envelope)?;
        Ok(out)
    }

    /// Where the quoted text that starts at `i` ends, with what goes on it.
    /// One that holds a `{name}` is refused: the server would take it for the
    /// text, and the value would not be read.
    fn quoted(&self, sql: &str, mut i: usize, backslash: bool, envelope: bool) -> Result<usize, String> {
        let b = sql.as_bytes();
        loop {
            let Some(end) = closed(b, i, backslash) else { return Ok(b.len()) };
            let inside = &sql[i + 1..end - 1];
            if let Some(name) = placeholder(inside, envelope) {
                return Err(format!(
                    "between quotes this is a text, and not the value of {name}: write {inside} without the quotes"
                ));
            }
            let within = braced(inside, envelope);
            if let Some((from, to)) = within.first() {
                let value = &inside[*from..*to];
                let prefix = if backslash { "E" } else { "" };
                return Err(format!(
                    "between quotes {value} is a text, and not the value of {}: write {}",
                    value[1..value.len() - 1].trim_end_matches('?'),
                    concatenated(inside, &within, prefix)
                ));
            }
            match goes_on(b, end) {
                Some(quote) if backslash => i = quote,
                _ => return Ok(end),
            }
        }
    }

    /// The `{name}` at `i` of `sql`, written as its parameter: where it ends.
    fn placeholder(&mut self, sql: &str, i: usize, envelope: bool) -> Result<usize, String> {
        let close = sql[i..].find('}').map(|at| i + at).ok_or("a { is not closed")?;
        let whole = &sql[i..=close];
        let inner = &sql[i + 1..close];
        let (written, optional) = inner.strip_suffix('?').map_or((inner, false), |inner| (inner, true));
        let path = path(written, envelope).ok_or_else(|| {
            if envelope && written.starts_with('@') {
                let names = ENVELOPE.map(|name| format!("{{{name}}}")).join(", ");
                return format!("{whole} names no value: beside its fields, a message has {names}");
            }
            format!(
                "{whole} names no value: a name is letters, digits and `_`, then `.field` or `[0]` to go into a document"
            )
        })?;
        // `total{n}` would be the identifier `total$1`, and `{n}0` the tenth
        // parameter
        let b = sql.as_bytes();
        let before = self.text.as_bytes().last().is_some_and(|&c| in_word(c));
        let after = b.get(close + 1).is_some_and(|&c| in_word(c) || c == b'{');
        if before || after {
            return Err(format!("{whole} touches what is written beside it: put a space there"));
        }
        let number = match self.parameters.iter().position(|p| p.path == path) {
            Some(at) => {
                self.parameters[at].optional &= optional;
                at + 1
            }
            None => {
                self.parameters.push(Parameter { written: written.into(), path, optional });
                self.parameters.len()
            }
        };
        self.text.push('$');
        self.text.push_str(&number.to_string());
        Ok(close + 1)
    }

    /// The path of each parameter, as the statement first writes it, in the
    /// order of `$1`, `$2`…
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.parameters.iter().map(|parameter| parameter.written.as_str())
    }

    /// The arguments the caller gives: the first name of each path, once, and
    /// whether every use of it says `?`. An envelope's names are none.
    pub fn arguments(&self) -> Vec<(&str, bool)> {
        let mut arguments: Vec<(&str, bool)> = Vec::new();
        for parameter in &self.parameters {
            let Some(Step::Field(first)) = parameter.path.first() else { continue };
            if first.starts_with('@') {
                continue;
            }
            match arguments.iter_mut().find(|(name, _)| name == first) {
                Some((_, optional)) => *optional &= parameter.optional,
                None => arguments.push((first, parameter.optional)),
            }
        }
        arguments
    }

    /// The value of each parameter, in their order. Null where one that says
    /// `?` is not there.
    pub fn values(&self, given: &Map<String, Value>, envelope: Option<Enveloped>) -> Result<Vec<Value>, String> {
        self.parameters.iter().map(|parameter| parameter.value(given, envelope)).collect()
    }

    /// Whether it names `name`.
    pub fn takes(&self, name: &str) -> bool {
        self.names().any(|one| one == name)
    }

    /// Why a parameter of these types cannot be the message as it came, when
    /// the statement writes `{@body}` there.
    pub fn refuses_the_body(&self, types: &[u32]) -> Result<(), String> {
        let bodies = self.names().zip(types).filter(|(name, _)| *name == BODY);
        bodies.map(|(_, &oid)| bound_body(oid, &[]).map(drop)).collect()
    }

    /// `values` in the text form of the types the server gives the parameters,
    /// None for NULL. `body` is the message that they come from, which goes
    /// where the statement writes `{@body}`; a service has none. A refusal
    /// names the value's path, never the value.
    pub fn bind(&self, types: &[u32], values: &[Value], body: &[u8]) -> Result<Vec<Option<String>>, String> {
        if types.len() != self.parameters.len() || values.len() != self.parameters.len() {
            return Err(format!(
                "the server reads {} parameters in the statement, and {} are written",
                types.len(),
                self.parameters.len()
            ));
        }
        let each = self.parameters.iter().zip(types).zip(values);
        each.map(|((parameter, &oid), value)| match parameter.written.as_str() {
            BODY => bound_body(oid, body).map(Some),
            written => bound_of(oid, value, written, || parameter.text_in(body)),
        })
        .collect()
    }
}

impl Parameter {
    /// The text of its value in the message `body`, as the message writes it.
    /// None for what came beside the message, and where there is no message.
    fn text_in(&self, body: &[u8]) -> Option<String> {
        if self.written.starts_with('@') {
            return None;
        }
        let mut at: &RawValue = serde_json::from_slice(body).ok()?;
        for step in &self.path {
            at = match step {
                Step::Field(name) => serde_json::from_str::<HashMap<String, &RawValue>>(at.get()).ok()?.remove(name)?,
                Step::Index(item) => serde_json::from_str::<Vec<&RawValue>>(at.get()).ok()?.get(*item)?,
            };
        }
        Some(at.get().to_string())
    }

    fn value(&self, given: &Map<String, Value>, envelope: Option<Enveloped>) -> Result<Value, String> {
        let written = &self.written;
        let absent = || {
            if self.optional {
                Ok(Value::Null)
            } else {
                Err(format!("{{{written}}} is not there: give it, or write {{{written}?}} for NULL"))
            }
        };
        let Some((Step::Field(first), rest)) = self.path.split_first() else { return absent() };
        if first.starts_with('@') {
            let found = envelope.and_then(|Enveloped { envelope, subject }| match first.as_str() {
                "@id" => envelope.id.clone(),
                "@key" => envelope.key.clone(),
                "@time" => envelope.time.map(rfc3339_of_millis),
                // given beside the values, as its bytes
                BODY => Some(String::new()),
                _ => Some(subject.to_string()),
            });
            return found.map_or_else(absent, |text| Ok(Value::String(text)));
        }
        let Some(mut value) = given.get(first) else { return absent() };
        // the part of the path already walked, for the refusals
        let mut walked = first.clone();
        for step in rest {
            let next = match (step, value) {
                (_, Value::Null) => None,
                (Step::Field(field), Value::Object(fields)) => fields.get(field),
                (Step::Index(at), Value::Array(items)) => items.get(*at),
                // not a value that is absent: one of another shape
                (Step::Field(_), _) => return Err(format!("{{{written}}}: {walked} is not a document")),
                (Step::Index(_), _) => return Err(format!("{{{written}}}: {walked} is not a list")),
            };
            let Some(next) = next else { return absent() };
            value = next;
            match step {
                Step::Field(field) => walked = format!("{walked}.{field}"),
                Step::Index(at) => walked = format!("{walked}[{at}]"),
            }
        }
        Ok(value.clone())
    }
}
