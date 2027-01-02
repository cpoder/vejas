//! Whether a document has the shape that a model says, and every reason when it
//! has not (ADR-0061). A reason says where, what kind of value is there and
//! what is expected, and never the value itself: it goes to a dead letter, to
//! the log and to a caller. Nothing here is of the runtime: a model and a
//! document come in, the reasons go out.

use std::fmt::Write as _;

use serde_json::{json, Map, Value};

use super::model::{Kind, Model};
use super::{numbers, times};

/// The reasons that are written; past them, they are counted.
const REASONS: usize = 20;
/// The characters of a name that a reason quotes.
const NAME_QUOTED: usize = 60;
/// How many letters apart a name that the model lacks is taken for one that
/// is missing.
const NEAR: usize = 2;
/// The names of a document among which the one that is missing is looked for.
const NAMES_COMPARED: usize = 1_000;
/// What one value looked at counts for, in the bytes of a walk.
const LOOKED: usize = 8;

/// One reason: where, and why.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Problem {
    /// `lines[3].qty`; empty for the document itself.
    pub(crate) at: String,
    pub(crate) why: String,
}

/// Why a document has not the shape: the first reasons, and how many more.
#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct Unfit {
    pub(crate) problems: Vec<Problem>,
    pub(crate) more: usize,
}

impl std::fmt::Display for Unfit {
    /// All of it on one line.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (n, problem) in self.problems.iter().enumerate() {
            let between = if n == 0 { "" } else { "; " };
            match problem.at.as_str() {
                "" => write!(f, "{between}{}", problem.why)?,
                at => write!(f, "{between}{at}: {}", problem.why)?,
            }
        }
        match self.more {
            0 => Ok(()),
            more => write!(f, "; and {more} more"),
        }
    }
}

/// A step of the way to a value.
enum Step<'a> {
    Name(&'a str),
    Item(usize),
}

struct Looking<'a> {
    path: Vec<Step<'a>>,
    found: Unfit,
    /// The bytes that the walk went over, for the budget of the run.
    walked: usize,
    /// A value that the record masked fits whatever is asked: a run on a
    /// recorded message cannot see what was there.
    masked: Option<&'a str>,
}

/// The reasons `value` has not the shape of `model`, None when it has, and
/// the bytes looked at. A name that the model lacks passes. `masked` is what
/// stands for a value that was masked, where the values are a record's.
pub(crate) fn check(model: &Model, value: &Value, masked: Option<&str>) -> (Option<Unfit>, usize) {
    let mut looking = Looking { path: Vec::new(), found: Unfit::default(), walked: 0, masked };
    looking.look(model, Some(value));
    let unfit = (!looking.found.problems.is_empty()).then_some(looking.found);
    (unfit, looking.walked)
}

impl<'a> Looking<'a> {
    /// `value` is None where the document has no such name.
    fn look(&mut self, model: &'a Model, value: Option<&Value>) {
        self.walked = self.walked.saturating_add(LOOKED);
        let model = match (model, value) {
            (Model::Optional(_), None | Some(Value::Null)) => return,
            (Model::Optional(model), _) => model,
            (model, _) => model,
        };
        let Some(value) = value else { return self.refuse(|| "missing".into()) };
        if self.masked.is_some_and(|mask| value.as_str() == Some(mask)) {
            return;
        }
        match (model, value) {
            (Model::Doc(parts), Value::Object(doc)) => self.document(parts, doc),
            (Model::List(item), Value::Array(items)) => {
                for (place, value) in items.iter().enumerate() {
                    self.path.push(Step::Item(place));
                    self.look(item, Some(value));
                    self.path.pop();
                }
            }
            (Model::Kind(kind), value) => {
                if !self.fits(*kind, value) {
                    let kind = *kind;
                    self.refuse(|| wrong(value, expected(kind)));
                }
            }
            (Model::Doc(_), value) => self.refuse(|| wrong(value, "a document")),
            (Model::List(_), value) => self.refuse(|| wrong(value, "a list")),
            // no shape holds one: `Optional` is taken above, and `Held` is XML's
            (Model::Optional(_) | Model::Held(_), _) => {}
        }
    }

    fn fits(&mut self, kind: Kind, value: &Value) -> bool {
        if let Value::String(text) = value {
            if matches!(kind, Kind::Instant | Kind::Day) {
                self.walked = self.walked.saturating_add(text.len());
            }
        }
        match (kind, value) {
            (Kind::Any, value) => !value.is_null(),
            (Kind::Text, Value::String(_)) | (Kind::Number, Value::Number(_)) | (Kind::Boolean, Value::Bool(_)) => true,
            (Kind::Integer, Value::Number(n)) => numbers::is_integer(n),
            // what `time(x)` and `day(x)` take of a text
            (Kind::Instant, Value::String(text)) => times::instant(text).is_ok(),
            (Kind::Day, Value::String(text)) => times::day(text).is_ok(),
            _ => false,
        }
    }

    fn document(&mut self, parts: &'a [(String, Model)], doc: &Map<String, Value>) {
        for (name, part) in parts {
            self.walked = self.walked.saturating_add(name.len());
            let value = doc.get(name);
            self.path.push(Step::Name(name));
            if value.is_none() && !matches!(part, Model::Optional(_)) {
                let near = match self.found.problems.len() < REASONS {
                    true => self.near(name, parts, doc),
                    false => None,
                };
                self.refuse(|| match near {
                    Some(near) => format!("missing (the document has {})", written(near)),
                    None => "missing".into(),
                });
            } else {
                self.look(part, value);
            }
            self.path.pop();
        }
    }

    /// A name of the document that the model lacks, the nearest to `missing`.
    fn near<'d>(&mut self, missing: &str, parts: &[(String, Model)], doc: &'d Map<String, Value>) -> Option<&'d str> {
        let letters: Vec<char> = missing.chars().take(NAME_QUOTED + 1).collect();
        if letters.len() > NAME_QUOTED {
            return None;
        }
        let mut best: Option<(usize, &str)> = None;
        for name in doc.keys().take(NAMES_COMPARED) {
            self.walked = self.walked.saturating_add(LOOKED);
            // a letter takes four bytes at most
            if name.len() > (letters.len() + NEAR) * 4 || parts.iter().any(|(known, _)| known == name) {
                continue;
            }
            let apart = apart(&letters, name);
            // two letters of two would make any name near
            if apart <= NEAR && apart < letters.len() && best.is_none_or(|(least, _)| apart < least) {
                best = Some((apart, name));
            }
        }
        best.map(|(_, name)| name)
    }

    fn refuse(&mut self, why: impl FnOnce() -> String) {
        if self.found.problems.len() >= REASONS {
            self.found.more += 1;
            return;
        }
        let mut at = String::new();
        for step in &self.path {
            match step {
                Step::Name(name) => {
                    if !at.is_empty() {
                        at.push('.');
                    }
                    at.push_str(&written(name));
                }
                Step::Item(place) => {
                    let _ = write!(at, "[{place}]");
                }
            }
        }
        self.found.problems.push(Problem { at, why: why() });
    }
}

/// A name as a reason writes it: on one line, and cut when long.
fn written(name: &str) -> String {
    let mut head: String = name.chars().take(NAME_QUOTED).collect();
    if head.len() < name.len() {
        head.push('…');
    }
    head.chars().map(|c| if c.is_control() { c.escape_default().to_string() } else { c.to_string() }).collect()
}

/// The letters to add, drop or change to make `name` of `letters`, two letters
/// that changed places counted once.
fn apart(letters: &[char], name: &str) -> usize {
    let other: Vec<char> = name.chars().collect();
    if letters.len().abs_diff(other.len()) > NEAR {
        return NEAR + 1;
    }
    // three rows of the table: the one before the last, the last, the next
    let mut before = vec![0; other.len() + 1];
    let mut last: Vec<usize> = (0..=other.len()).collect();
    let mut next = vec![0; other.len() + 1];
    for (i, a) in letters.iter().enumerate() {
        next[0] = i + 1;
        for (j, b) in other.iter().enumerate() {
            let mut least = (last[j] + usize::from(a != b)).min(last[j + 1] + 1).min(next[j] + 1);
            if i > 0 && j > 0 && letters[i - 1] == *b && other[j - 1] == *a {
                least = least.min(before[j - 1] + 1);
            }
            next[j + 1] = least;
        }
        std::mem::swap(&mut before, &mut last);
        std::mem::swap(&mut last, &mut next);
    }
    last[other.len()]
}

fn expected(kind: Kind) -> &'static str {
    match kind {
        Kind::Text => "a text",
        Kind::Number => "a number",
        Kind::Integer => "an integer",
        Kind::Boolean => "true or false",
        Kind::Instant => "an instant, as 2027-01-02T10:15:00Z,",
        Kind::Day => "a day, as 2027-01-02,",
        Kind::Any => "a value",
    }
}

/// What is there, by its kind alone, and what is expected.
fn wrong(value: &Value, expected: &str) -> String {
    let there = match value {
        Value::Null => "null",
        Value::Bool(_) => "true or false",
        Value::Number(n) if expected == "an integer" => match numbers::whole(n) {
            Some(_) => "a number of more digits than are kept",
            None => "a number with a decimal part",
        },
        Value::Number(_) => "a number",
        Value::String(_) if expected.starts_with("an instant") || expected.starts_with("a day") => "a text that is none",
        Value::String(_) => "a text",
        Value::Array(_) => "a list",
        Value::Object(_) => "a document",
    };
    format!("{there}, and {expected} is expected")
}

/// How a schema says what may be null: JSON Schema, which the tools of MCP
/// take, or the dialect of OpenAPI 3.0.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Dialect {
    JsonSchema,
    OpenApi,
}

/// The JSON Schema of what has the shape of `model`.
pub(crate) fn schema(model: &Model, dialect: Dialect) -> Value {
    match model {
        Model::Kind(Kind::Text) => json!({"type": "string"}),
        Model::Kind(Kind::Number) => json!({"type": "number"}),
        Model::Kind(Kind::Integer) => json!({"type": "integer"}),
        Model::Kind(Kind::Boolean) => json!({"type": "boolean"}),
        Model::Kind(Kind::Instant) => json!({"type": "string", "format": "date-time"}),
        Model::Kind(Kind::Day) => json!({"type": "string", "format": "date"}),
        // whatever is there. The check still refuses a null, which the schema
        // of a tool says by its types, clients reading `not` badly, and that
        // of OpenAPI 3.0 leaves unsaid
        Model::Kind(Kind::Any) => match dialect {
            Dialect::JsonSchema => json!({"type": ["string", "number", "boolean", "object", "array"]}),
            Dialect::OpenApi => json!({}),
        },
        Model::List(item) => json!({"type": "array", "items": schema(item, dialect)}),
        Model::Doc(parts) => {
            let mut properties = Map::new();
            let mut required = Vec::new();
            for (name, part) in parts {
                if !matches!(part, Model::Optional(_)) {
                    required.push(Value::String(name.clone()));
                }
                properties.insert(name.clone(), schema(part, dialect));
            }
            let mut out = json!({"type": "object", "properties": properties});
            if !required.is_empty() {
                out["required"] = Value::Array(required);
            }
            out
        }
        Model::Optional(model) if matches!(**model, Model::Kind(Kind::Any)) => json!({}),
        Model::Optional(model) => {
            let mut out = schema(model, dialect);
            match (dialect, out.get("type").cloned()) {
                // whatever is there, null too
                (_, None) => json!({}),
                (Dialect::JsonSchema, Some(kind)) => {
                    out["type"] = json!([kind, "null"]);
                    out
                }
                (Dialect::OpenApi, Some(_)) => {
                    out["nullable"] = Value::Bool(true);
                    out
                }
            }
        }
        Model::Held(_) => json!({}),
    }
}

/// A name of a shape as a person reads it: its path, what is there, and
/// whether it may be missing.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Line {
    pub(crate) name: String,
    pub(crate) kind: &'static str,
    pub(crate) optional: bool,
}

/// The names of a shape, a line each, in the order the flow writes them; those
/// inside a document or a list after it (`lines[].sku`).
pub(crate) fn lines(model: &Model) -> Vec<Line> {
    fn under(model: &Model, path: &str, optional: bool, out: &mut Vec<Line>) {
        let kind = match model {
            Model::Optional(model) => return under(model, path, true, out),
            Model::Kind(Kind::Text) => "text",
            Model::Kind(Kind::Number) => "number",
            Model::Kind(Kind::Integer) => "integer",
            Model::Kind(Kind::Boolean) => "true or false",
            Model::Kind(Kind::Instant) => "instant",
            Model::Kind(Kind::Day) => "day",
            Model::Kind(Kind::Any) | Model::Held(_) => "any value",
            Model::Doc(_) => "document",
            Model::List(_) => "list",
        };
        if !path.is_empty() {
            out.push(Line { name: path.to_string(), kind, optional });
        }
        match model {
            Model::Doc(parts) => {
                for (name, part) in parts {
                    let dot = if path.is_empty() { "" } else { "." };
                    under(part, &format!("{path}{dot}{}", written(name)), false, out);
                }
            }
            // a list of values says the kind of its items on a line of its own
            Model::List(item) => {
                let inside = format!("{path}[]");
                match item.as_ref() {
                    Model::Doc(parts) => {
                        for (name, part) in parts {
                            under(part, &format!("{inside}.{}", written(name)), false, out);
                        }
                    }
                    item => under(item, &inside, false, out),
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    under(model, "", false, &mut out);
    out
}

#[cfg(test)]
#[path = "shape_tests.rs"]
mod shape_tests;
