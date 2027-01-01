//! `read_csv` (ADR-0054): RFC 4180 with what files hold beside
//! it, read strictly. A text between the two is never guessed nor repaired:
//! what does not hold fails, and says on which line of the text.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use serde_json::{Map, Value};

use super::model::{self, Kind, Model};
use super::{hides, told, walk, At, Expr, Node, Stmt};
use crate::budget::Meter;

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 1] = ["read_csv"];

/// What a call's model and options say, read once as the flow loads. The
/// parser makes the place, `check` fills it.
pub(crate) type Shape = Arc<OnceLock<Csv>>;

#[derive(Debug)]
pub struct Csv {
    /// The columns of the model, in its order.
    columns: Vec<(String, Kind)>,
    separator: char,
    /// The options name the separator.
    said: bool,
    /// The first line names the columns.
    header: bool,
}

/// The characters of a name that an error quotes, and the names it lists.
const NAME_QUOTED: usize = 60;
const NAMES_LISTED: usize = 20;
/// A file that begins with it holds the same without it.
const MARK: char = '\u{feff}';

const WRITTEN: &str = "a model is written in the flow: a document in the call, or an UPPERCASE constant that is one, set once";

/// Reads the model and the options of each call, from the literal in the call
/// or from the one its constant was written with (`written`, None for a name
/// that is no constant set once), and refuses what is wrong in them.
pub(super) fn check(stmts: &[Stmt], written: &mut dyn FnMut(&str) -> Option<Expr>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_some() || !NAMES.contains(&name.as_str()) {
            return;
        }
        let Some(Expr::Shaped(shape, model)) = args.get(1) else { return };
        match look(model, args.get(2), written) {
            Ok(read) => {
                let _ = shape.set(read);
            }
            Err(why) => refused = Some(at.say(format!("{name}: {why}"))),
        }
    });
    refused.map_or(Ok(()), Err)
}

fn look(model: &Expr, options: Option<&Expr>, written: &mut dyn FnMut(&str) -> Option<Expr>) -> Result<Csv, String> {
    // what the flow's text says the argument is
    let mut literal = |expr: &Expr, what: &str| match expr {
        Expr::Doc(_) => Ok(expr.clone()),
        Expr::Var(constant) => written(constant).ok_or_else(|| what.to_string()),
        _ => Err(what.to_string()),
    };
    let model = literal(model, WRITTEN)?;
    let Model::Doc(parts) = model::read(&model).map_err(|why| format!("the model: {why}"))? else {
        return Err("a model of a CSV is a document: the names of its columns, each with its kind".into());
    };
    let mut columns = Vec::with_capacity(parts.len());
    for (name, part) in parts {
        match part {
            Model::Kind(kind) => columns.push((name, kind)),
            _ => {
                return Err(format!(
                    "a model of a CSV holds no document nor list, and {} is one: a column holds one value",
                    quoted(&name)
                ))
            }
        }
    }
    let mut csv = Csv { columns, separator: ',', said: false, header: true };
    let Some(options) = options else { return Ok(csv) };
    const OPTIONS: &str = "the options are written in the flow: {separator: \";\", header: false}, \
                           or an UPPERCASE constant that is such a document";
    let Expr::Doc(fields) = literal(options, OPTIONS)? else { return Err(OPTIONS.into()) };
    for (name, value) in &fields {
        match (name.as_str(), value) {
            ("separator", value) => {
                let one = match value {
                    Expr::Lit(Value::String(text)) => {
                        let mut chars = text.chars();
                        chars.next().filter(|c| chars.next().is_none() && !matches!(*c, '"' | '\r' | '\n' | MARK))
                    }
                    _ => None,
                };
                csv.separator = one.ok_or("the separator is one character, no quote and no line break: \";\" or \"\\t\"")?;
                csv.said = true;
            }
            ("header", Expr::Lit(Value::Bool(header))) => csv.header = *header,
            ("header", _) => return Err("header is true or false".into()),
            _ => return Err(format!("the options take separator and header, not {}", quoted(name))),
        }
    }
    Ok(csv)
}

/// A name as an error quotes it: its first characters.
fn quoted(name: &str) -> String {
    let mut head: String = name.chars().take(NAME_QUOTED).collect();
    if head.len() < name.len() {
        head.push('…');
    }
    format!("`{}`", head.escape_debug())
}

fn counted(n: usize) -> String {
    format!("{n} field{}", if n == 1 { "" } else { "s" })
}

// ──────────────────────────────── reading ───────────────────────────────

/// A field where it stands in the text.
#[derive(Clone, Copy)]
struct Field<'t> {
    /// What is between its quotes, when it has them.
    raw: &'t str,
    /// Its quotes are doubled in `raw`.
    doubled: bool,
}

impl<'t> Field<'t> {
    fn text(self) -> Cow<'t, str> {
        match self.doubled {
            true => Cow::Owned(self.raw.replace("\"\"", "\"")),
            false => Cow::Borrowed(self.raw),
        }
    }

    fn len(self) -> usize {
        match self.doubled {
            true => self.raw.len() - self.raw.matches("\"\"").count(),
            false => self.raw.len(),
        }
    }
}

struct Records<'t> {
    rest: &'t str,
    separator: char,
    /// The line of the text that `rest` begins on, from 1.
    line: usize,
}

impl<'t> Records<'t> {
    fn new(text: &'t str, separator: char) -> Self {
        Records { rest: text.strip_prefix(MARK).unwrap_or(text), separator, line: 1 }
    }

    /// The fields of the next line that is not empty, put in `fields`, and the
    /// line of the text where it begins. None at the end of the text.
    fn next(&mut self, fields: &mut Vec<Field<'t>>) -> Result<Option<usize>, String> {
        fields.clear();
        loop {
            let empty = self.rest.strip_prefix('\n').or_else(|| self.rest.strip_prefix("\r\n"));
            let Some(rest) = empty else { break };
            self.rest = rest;
            self.line += 1;
        }
        if self.rest.is_empty() {
            return Ok(None);
        }
        let begins = self.line;
        loop {
            let (field, after) = match self.rest.strip_prefix('"') {
                Some(inside) => self.between_quotes(inside, begins)?,
                None => {
                    let separator = self.separator;
                    let end = self.rest.find(|c| c == separator || c == '\n').unwrap_or(self.rest.len());
                    let (mut raw, after) = self.rest.split_at(end);
                    if after.starts_with('\n') {
                        raw = raw.strip_suffix('\r').unwrap_or(raw);
                    }
                    (Field { raw, doubled: false }, after)
                }
            };
            fields.push(field);
            if let Some(rest) = after.strip_prefix(self.separator) {
                self.rest = rest;
                // a separator at the very end: an empty field follows it
                if rest.is_empty() {
                    fields.push(Field { raw: "", doubled: false });
                    return Ok(Some(begins));
                }
                continue;
            }
            let next = after.strip_prefix('\n').or_else(|| after.strip_prefix("\r\n"));
            if let Some(rest) = next {
                self.rest = rest;
                self.line += 1;
            } else if after.is_empty() {
                self.rest = after;
            } else {
                return Err(format!("line {begins}: a text follows a closing quote (a quote in a field is written twice)"));
            }
            return Ok(Some(begins));
        }
    }

    /// The field whose opening quote is before `inside`, and what follows its
    /// closing one.
    fn between_quotes(&mut self, inside: &'t str, begins: usize) -> Result<(Field<'t>, &'t str), String> {
        let mut doubled = false;
        let mut from = 0;
        let end = loop {
            let Some(at) = inside[from..].find('"') else {
                // `line` is still that of the opening quote
                let line = self.line.max(begins);
                return Err(format!("line {line}: a quote is opened and never closed"));
            };
            let at = from + at;
            if !inside[at + 1..].starts_with('"') {
                break at;
            }
            doubled = true;
            from = at + 2;
        };
        let raw = &inside[..end];
        self.line += raw.bytes().filter(|b| *b == b'\n').count();
        Ok((Field { raw, doubled }, &inside[end + 1..]))
    }
}

/// The value of a field of that kind.
fn of_field(field: Field, kind: Kind) -> Option<Value> {
    let text = field.text();
    if kind == Kind::Text {
        return Some(Value::String(text.into_owned()));
    }
    if text.is_empty() {
        return Some(Value::Null);
    }
    of_kind(&text, kind)
}

/// What a text that is not empty is as a number, a whole one or a boolean.
fn of_kind(text: &str, kind: Kind) -> Option<Value> {
    match kind {
        Kind::Text => Some(Value::String(text.to_string())),
        Kind::Boolean => {
            let is = |word: &str| text.eq_ignore_ascii_case(word);
            (is("true") || is("false")).then(|| Value::Bool(is("true")))
        }
        Kind::Number | Kind::Integer => {
            // what `num()` reads of a text
            let number = super::numbers::of_text(text.trim());
            let fits = match kind {
                Kind::Integer => number.is_i64() || number.is_u64(),
                _ => number.is_number(),
            };
            fits.then_some(number)
        }
    }
}

fn kind_named(kind: Kind) -> &'static str {
    match kind {
        Kind::Text => "a text",
        Kind::Number => "a number",
        Kind::Integer => "a whole number",
        Kind::Boolean => "true or false",
    }
}

/// The rows of `text`: with a model its columns and their kinds, without one
/// those of the first line, each a text.
fn read(text: &str, shape: Option<&Csv>, from: Option<&Expr>, meter: &mut Meter) -> Result<Value, String> {
    // the text is walked once to count its rows, and once to make them
    meter.walk(text.len().saturating_mul(2))?;
    let (separator, said, header) = shape.map_or((',', false, true), |s| (s.separator, s.said, s.header));
    let hidden = from.is_some_and(hides);
    let mut records = Records::new(text, separator);
    let mut fields = Vec::new();

    let mut names: Vec<Cow<str>> = Vec::new();
    let mut width = shape.map_or(0, |s| s.columns.len());
    if header {
        if records.next(&mut fields)?.is_none() {
            return Ok(Value::Array(Vec::new()));
        }
        width = fields.len();
        if let [only] = fields.as_slice() {
            let only = only.text();
            if let Some(other) = [';', '\t', '|'].into_iter().find(|c| !said && only.contains(*c)) {
                let line = match hidden {
                    true => String::new(),
                    false => format!(", {}", quoted(&only)),
                };
                let model = if shape.is_some() { "MODEL" } else { "{…}" };
                let other = other.escape_default();
                return Err(format!(
                    "the first line is one column{line}: read_csv(text, {model}, {{separator: \"{other}\"}})"
                ));
            }
        }
        meter.room(fields.len().saturating_mul(2 * super::SLOT).saturating_add(text.len()))?;
        names = fields.iter().map(|f| f.text()).collect();
    }

    // the columns read: the name, the kind and the place in a line
    let columns: Vec<(&str, Kind, usize)> = match shape {
        Some(shape) if header => {
            let mut places: HashMap<&str, (usize, bool)> = HashMap::with_capacity(names.len());
            for (at, name) in names.iter().enumerate() {
                places.entry(name.as_ref()).and_modify(|place| place.1 = true).or_insert((at, false));
            }
            let mut columns = Vec::with_capacity(shape.columns.len());
            for (name, kind) in &shape.columns {
                match places.get(name.as_str()) {
                    Some((_, true)) => return Err(twice(name, hidden)),
                    Some((at, false)) => columns.push((name.as_str(), *kind, *at)),
                    None => {
                        let mut has: Vec<String> = match hidden {
                            true => Vec::new(),
                            false => names.iter().take(NAMES_LISTED).map(|n| quoted(n)).collect(),
                        };
                        if hidden {
                            has.push(format!("{} columns, whose names are not told", names.len()));
                        } else if names.len() > NAMES_LISTED {
                            has.push(format!("and {} more", names.len() - NAMES_LISTED));
                        }
                        return Err(format!(
                            "line 1: there is no column {}: the first line has {}",
                            quoted(name),
                            has.join(", ")
                        ));
                    }
                }
            }
            columns
        }
        Some(shape) => shape.columns.iter().enumerate().map(|(at, (name, kind))| (name.as_str(), *kind, at)).collect(),
        None => {
            let mut seen = HashSet::with_capacity(names.len());
            if let Some(name) = names.iter().find(|name| !seen.insert((*name).as_ref())) {
                return Err(twice(name, hidden));
            }
            names.iter().enumerate().map(|(at, name)| (name.as_ref(), Kind::Text, at)).collect()
        }
    };

    // every line is as wide as the first, and the rows are counted before one
    // is made
    let start = (records.rest, records.line);
    let (mut rows, mut held) = (0usize, 0usize);
    while let Some(line) = records.next(&mut fields)? {
        if fields.len() != width {
            let than = match header {
                true => format!("line 1 has {width}"),
                false => format!("the model has {width} column{}", if width == 1 { "" } else { "s" }),
            };
            return Err(format!("line {line} has {}, and {than}", counted(fields.len())));
        }
        rows += 1;
        held = columns.iter().fold(held, |held, (_, _, at)| held.saturating_add(fields[*at].len()));
    }
    // what each row takes beside its fields: its place, and a place and a name
    // for each column
    let frame = columns.iter().fold(super::SLOT, |sum, (name, ..)| sum.saturating_add(super::SLOT + name.len()));
    meter.room(rows.saturating_mul(frame).saturating_add(held))?;

    (records.rest, records.line) = start;
    let mut out = Vec::with_capacity(rows);
    while let Some(line) = records.next(&mut fields)? {
        let mut row = Map::new();
        for (name, kind, at) in &columns {
            let value = of_field(fields[*at], *kind).ok_or_else(|| {
                let field = Value::String(fields[*at].text().into_owned());
                format!("line {line}, column {}: {} is not {}", quoted(name), told(from, &field), kind_named(*kind))
            })?;
            row.insert((*name).to_string(), value);
        }
        out.push(Value::Object(row));
        // a step a row, so that a long text is stopped where the budget ends
        meter.tick()?;
    }
    Ok(Value::Array(out))
}

fn twice(name: &str, hidden: bool) -> String {
    match hidden {
        true => "line 1: a column's name comes twice".into(),
        false => format!("line 1: the column {} comes twice", quoted(name)),
    }
}

// ──────────────────────────────── in a run ──────────────────────────────

/// `read_csv(text[, model[, options]])`, on its values.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    let value = values.first().copied().unwrap_or(&super::NULL);
    let says = |why: String| at.say(format!("{name}: {why}"));
    let shape = match args.get(1) {
        Some(Expr::Shaped(shape, _)) => Some(shape.get().ok_or_else(|| says(WRITTEN.into()))?),
        _ => None,
    };
    let text = match value {
        Value::Null => return Ok(Value::Array(Vec::new())),
        Value::String(text) => text,
        other => return Err(says(format!("it takes a text, and this is {}", told(args.first(), other)))),
    };
    let rows = read(text, shape, args.first(), meter).map_err(says)?;
    Ok(rows)
}

#[cfg(test)]
#[path = "csv_tests.rs"]
mod tests;
