//! The model of a sample (`vejas-runtime model`): what `read_xml` and
//! `read_csv` are given, written from a file that holds what they will read.

use std::collections::HashMap;

use serde_json::{json, Value};

use super::charsets::{decode, Charset, NotText};
use super::{csv, lex, parse, run, word_of, xml, Engine, Tok};

/// A text that begins with it holds the same without it.
const MARK: char = '\u{feff}';
const STRING: &str = "\"string\"";
const ONCE: &str =
    "Each of these came once under its element in all the sample: write [ … ] around what can come again.";
const TWO_NAMESPACES: &str = "one name stands for two namespaces: that model is written by hand";
const KINDS: &str =
    "Every kind is \"string\": change it to \"number\", \"integer\" or \"boolean\" where the value is one.";

/// What the command says of a sample.
#[derive(Debug)]
pub(crate) struct Drawn {
    /// `MODEL = …`, ready to paste.
    pub(crate) model: String,
    /// What the person has to look at.
    pub(crate) notes: String,
}

/// The model of the file whose bytes these are, in the encoding that is named
/// or else that the file says. It is given only once a flow has read the
/// sample with it.
pub(crate) fn model_of(bytes: &[u8], charset: Option<&str>) -> Result<Drawn, String> {
    let text = text_of(bytes, charset)?;
    let shown = text.trim_start_matches(MARK).trim_start();
    match shown.chars().next() {
        None => Err("the file is empty".into()),
        Some('<') => of_xml(&text),
        Some('{' | '[') => Err("this is JSON, which a flow reads as it is: it takes no model".into()),
        Some(_) => of_csv(&text),
    }
}

// ──────────────────────────────── the bytes ─────────────────────────────

fn text_of(bytes: &[u8], named: Option<&str>) -> Result<String, String> {
    let charset = match named {
        Some(name) => Charset::named(name).ok_or_else(|| format!("{name:?} is no encoding that it knows"))?,
        None => said_by(bytes)?,
    };
    let other = "say the encoding of the file with --charset <name>";
    decode(bytes, charset, &mut |_| Ok(()))?.map_err(|why| {
        let why = match why {
            NotText::Byte(byte, at) => format!("{} has no byte 0x{byte:02X}, here byte {at}", charset.name()),
            NotText::Other(why) => why,
        };
        format!("{why}: {other}")
    })
}

/// The encoding that the file says: an XML says it by its mark or in its
/// declaration. UTF-8 otherwise.
fn said_by(bytes: &[u8]) -> Result<Charset, String> {
    match bytes {
        [0xFF, 0xFE, b'<', 0, ..] | [0xFE, 0xFF, 0, b'<', ..] => return Ok(Charset::Utf16),
        [b'<', 0, ..] => return Ok(Charset::Utf16Le),
        [0, b'<', ..] => return Ok(Charset::Utf16Be),
        _ => {}
    }
    let Some(declaration) = bytes.strip_prefix(b"<?xml") else { return Ok(Charset::Utf8) };
    let end = declaration.windows(2).position(|two| two == b"?>").unwrap_or(0);
    let declaration = String::from_utf8_lossy(&declaration[..end]);
    let Some((_, after)) = declaration.split_once("encoding") else { return Ok(Charset::Utf8) };
    // the reader refuses a declaration that is not written as XML writes it
    let Some(name) = after.split(['"', '\'']).nth(1) else { return Ok(Charset::Utf8) };
    Charset::named(name).ok_or_else(|| {
        format!("its declaration says {name:?}, no encoding that it knows: say one with --charset <name>")
    })
}

// ──────────────────────────────── an XML ────────────────────────────────

/// What is learnt of an element: of one occurrence while it is read, then of
/// all those that are one part.
#[derive(Default)]
pub(super) struct Learnt {
    /// The namespace that its name is in, "" for none.
    address: String,
    declarations: Vec<Declaration>,
    /// Attributes, elements and `#text`, in the order each first appears.
    parts: Vec<Part>,
    ids: HashMap<Id, usize>,
    keys: HashMap<String, usize>,
}

pub(super) struct Declaration {
    /// "" for the default namespace.
    pub(super) prefix: String,
    pub(super) address: String,
    /// It says other than what is in force above it.
    pub(super) changes: bool,
}

/// What makes two parts one: a name with a prefix by its namespace and its
/// local name, a name without one by its local name.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Id {
    attribute: bool,
    address: Option<String>,
    local: String,
}

impl Id {
    pub(super) fn element(address: Option<&str>, local: &str) -> Id {
        Id { attribute: false, address: address.map(Into::into), local: local.into() }
    }

    pub(super) fn attribute(address: Option<&str>, local: &str) -> Id {
        Id { attribute: true, ..Id::element(address, local) }
    }
}

struct Part {
    key: String,
    id: Id,
    /// None for an attribute and for `#text`.
    element: Option<(Learnt, bool)>,
}

/// Why no model says what the sample holds.
pub(super) struct Clash {
    /// The keys down to the part, the last first.
    keys: Vec<String>,
    pub(super) why: String,
}

impl Clash {
    fn two_addresses(prefix: &str) -> Clash {
        let what = match prefix {
            "" => "the default namespace".to_string(),
            prefix => format!("the prefix `{prefix}`"),
        };
        let why = format!("{what} is declared with two addresses: that model is written by hand");
        Clash { keys: Vec::new(), why }
    }

    fn under(mut self, key: &str) -> Clash {
        self.keys.push(key.into());
        self
    }

    pub(super) fn path(&self) -> String {
        self.keys.iter().rev().map(String::as_str).collect::<Vec<_>>().join(".")
    }
}

impl Learnt {
    pub(super) fn named_in(address: &str, declarations: Vec<Declaration>) -> Learnt {
        Learnt { address: address.into(), declarations, ..Learnt::default() }
    }

    /// The element holds a text that is not white space.
    pub(super) fn text(&mut self) {
        // no name of XML is `#text`, so no other part has this key
        let _ = self.put(Id::element(None, "#text"), "#text", None, false);
    }

    pub(super) fn attribute(&mut self, id: Id, name: &str) -> Result<(), Clash> {
        self.put(id, &format!("@{name}"), None, false)
    }

    /// An element that stands in this one: a second one of its part makes the
    /// part a list.
    pub(super) fn child(&mut self, id: Id, name: &str, element: Learnt) -> Result<(), Clash> {
        self.put(id, name, Some((element, false)), true)
    }

    /// Ends one occurrence, named with `prefix`. With no attribute and no
    /// element in it, the one declaration that can matter is that of its name.
    pub(super) fn settle(&mut self, prefix: &str) {
        if !self.holds_parts() {
            self.declarations.retain(|d| d.changes && d.prefix == prefix);
        }
    }

    fn holds_parts(&self) -> bool {
        self.parts.iter().any(|part| part.key != "#text")
    }

    /// Whether the model says a document, and no kind.
    fn is_document(&self) -> bool {
        !self.declarations.is_empty() || self.holds_parts()
    }

    /// `beside`: the part comes under the same element as the one before it.
    fn put(&mut self, id: Id, key: &str, element: Option<(Learnt, bool)>, beside: bool) -> Result<(), Clash> {
        if let Some(&at) = self.ids.get(&id) {
            let part = &mut self.parts[at];
            let (Some((into, list)), Some((other, twice))) = (&mut part.element, element) else { return Ok(()) };
            *list |= twice || beside;
            return into.merge(other).map_err(|clash| clash.under(&part.key));
        }
        if self.keys.contains_key(key) {
            return Err(Clash { keys: vec![key.into()], why: TWO_NAMESPACES.into() });
        }
        self.ids.insert(id.clone(), self.parts.len());
        self.keys.insert(key.into(), self.parts.len());
        self.parts.push(Part { key: key.into(), id, element });
        Ok(())
    }

    /// Takes what another occurrence of the same part teaches.
    fn merge(&mut self, other: Learnt) -> Result<(), Clash> {
        for declaration in other.declarations {
            match self.declarations.iter().find(|mine| mine.prefix == declaration.prefix) {
                Some(mine) if mine.address == declaration.address => {}
                Some(_) => return Err(Clash::two_addresses(&declaration.prefix)),
                None => self.declarations.push(declaration),
            }
        }
        // the model reads a name without a prefix in any namespace, and writes
        // it in one
        if self.address != other.address {
            return Err(Clash { keys: Vec::new(), why: TWO_NAMESPACES.into() });
        }
        for part in other.parts {
            self.put(part.id, &part.key, part.element, false)?;
        }
        Ok(())
    }

    /// Whether the model says each name under it in the namespace that the
    /// sample has it in: what one occurrence of an element declares is in
    /// force, in the model, for all of them.
    fn agrees(&self, key: &str, above: &[(&str, &str)]) -> Result<(), Clash> {
        let here = self.declarations.iter().map(|d| (d.prefix.as_str(), d.address.as_str()));
        let scope: Vec<(&str, &str)> = above.iter().copied().chain(here).collect();
        let stands = |key: &str, address: &str| {
            let prefix = key.trim_start_matches('@').split_once(':').map_or("", |(prefix, _)| prefix);
            let said = scope.iter().rev().find(|(declared, _)| *declared == prefix).map_or("", |(_, said)| said);
            match prefix == "xml" || said == address {
                true => Ok(()),
                false => Err(Clash::two_addresses(prefix)),
            }
        };
        stands(key, &self.address)?;
        for part in &self.parts {
            let agrees = match (&part.element, &part.id.address) {
                (Some((element, _)), _) => element.agrees(&part.key, &scope),
                (None, Some(address)) => stands(&part.key, address),
                (None, None) => Ok(()),
            };
            agrees.map_err(|clash| clash.under(&part.key))?;
        }
        Ok(())
    }

    /// The model of it, its lines after the first `depth` levels in.
    fn written(&self, depth: usize) -> String {
        if !self.is_document() {
            return STRING.into();
        }
        // each part, and whether it is a kind
        let declarations = self.declarations.iter().map(|d| {
            let name = match d.prefix.as_str() {
                "" => "@xmlns".to_string(),
                prefix => format!("@xmlns:{prefix}"),
            };
            (format!("{}: {}", key(&name), quoted(&d.address)), true)
        });
        let parts = self.parts.iter().map(|part| {
            let (value, kind) = match &part.element {
                None => (STRING.to_string(), true),
                Some((element, true)) => (format!("[{}]", element.written(depth + 1)), false),
                Some((element, false)) => (element.written(depth + 1), !element.is_document()),
            };
            (format!("{}: {value}", key(&part.key)), kind)
        });
        let entries: Vec<(String, bool)> = declarations.chain(parts).collect();
        let short = entries.len() <= 2 && entries.iter().all(|(_, kind)| *kind);
        let entries: Vec<String> = entries.into_iter().map(|(entry, _)| entry).collect();
        match short {
            true => format!("{{{}}}", entries.join(", ")),
            false => lines(&entries, depth),
        }
    }

    /// The paths of the elements under it that never came twice under one.
    fn once(&self, path: &str, out: &mut Vec<String>) {
        for part in &self.parts {
            let Some((element, list)) = &part.element else { continue };
            let path = format!("{path}.{}", part.key);
            if !list {
                out.push(path.clone());
            }
            element.once(&path, out);
        }
    }
}

fn of_xml(text: &str) -> Result<Drawn, String> {
    let top = xml::learn(text)?;
    top.agrees("", &[]).map_err(|clash| format!("`{}`: {}", clash.path(), clash.why))?;
    let model = format!("MODEL = {}\n", top.written(0));
    prove(&model, "read_xml(event.text, MODEL)", text)?;
    let mut once = Vec::new();
    // a root comes once whatever it is: it is not listed
    for part in &top.parts {
        if let Some((root, _)) = &part.element {
            root.once(&part.key, &mut once);
        }
    }
    let mut notes = String::new();
    if !once.is_empty() {
        notes = format!("{ONCE}\n");
        once.iter().for_each(|path| notes += &format!("  {path}\n"));
    }
    notes += &format!("{KINDS}\n");
    Ok(Drawn { model, notes })
}

// ──────────────────────────────── a CSV ─────────────────────────────────

/// Those of `,` `;` tab `|` that come in the first line outside quotes, the
/// most frequent first; the comma when none comes.
fn separators_of(text: &str) -> Vec<char> {
    let mut counts = [(',', 0usize), (';', 0), ('\t', 0), ('|', 0)];
    let (mut quoted, mut starts) = (false, true);
    for c in text.trim_start_matches(MARK).trim_start_matches(['\r', '\n']).chars() {
        // a quote opens only where a field begins; a doubled one closes and
        // opens again
        if c == '"' && (quoted || starts) {
            quoted = !quoted;
            starts = !quoted;
            continue;
        }
        if !quoted && c == '\n' {
            break;
        }
        let found = counts.iter_mut().find(|(separator, _)| *separator == c && !quoted);
        starts = found.is_some();
        if let Some((_, count)) = found {
            *count += 1;
        }
    }
    counts.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    let found: Vec<char> = counts.iter().filter(|(_, count)| *count > 0).map(|(separator, _)| *separator).collect();
    match found.is_empty() {
        true => vec![','],
        false => found,
    }
}

/// The name of a column can hold one that is not the separator: it is the
/// first with which the sample is read.
fn of_csv(text: &str) -> Result<Drawn, String> {
    let mut refused = None;
    for separator in separators_of(text) {
        match of_csv_by(text, separator) {
            Ok(drawn) => return Ok(drawn),
            Err(why) => refused = refused.or(Some(why)),
        }
    }
    Err(refused.unwrap_or_default())
}

fn of_csv_by(text: &str, separator: char) -> Result<Drawn, String> {
    let Some(names) = csv::names(text, separator)? else { return Err("the file is empty".into()) };
    let columns: Vec<String> = names.iter().map(|name| format!("{}: {STRING}", key(name))).collect();
    let model = format!("MODEL = {}\n", lines(&columns, 0));
    // one column that holds another separator is read when the comma is said
    let said = separator != ',' || matches!(names.as_slice(), [only] if only.contains([';', '\t', '|']));
    let call = match said {
        true => format!("read_csv(text, MODEL, {{separator: {}}})", quoted(&separator.to_string())),
        false => "read_csv(text, MODEL)".to_string(),
    };
    prove(&model, &call.replacen("text", "event.text", 1), text)?;
    let mut notes = format!("{KINDS}\n");
    if said {
        notes += &format!("Read it with: {call}\n");
    }
    Ok(Drawn { model, notes })
}

// ──────────────────────────────── written ───────────────────────────────

/// A document, an entry a line.
fn lines(entries: &[String], depth: usize) -> String {
    let indent = "  ".repeat(depth + 1);
    let body = entries.join(&format!(",\n{indent}"));
    format!("{{\n{indent}{body}\n{}}}", "  ".repeat(depth))
}

/// A key as a flow writes it: bare when the language takes it so.
fn key(name: &str) -> String {
    let bare = lex(name).is_ok_and(|tokens| match tokens.as_slice() {
        [first, end] => {
            end.tok == Tok::Newline
                && first.end == name.len()
                && !matches!(first.tok, Tok::Str(_))
                && word_of(&first.tok).as_deref() == Some(name)
        }
        _ => false,
    });
    match bare {
        true => name.into(),
        false => quoted(name),
    }
}

/// A text between quotes, with the escapes that the language reads.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

// ──────────────────────────────── proved ────────────────────────────────

/// The flow that `model` and `call` make, and what it reads of `text`.
fn read_with(model: &str, call: &str, text: &str) -> Result<Value, String> {
    let flow = format!("{model}value = {call}\nemit \"vx.model\", {{value: value}}\n");
    // the error's first line is one of that flow, which the person has not
    let prog = parse(&flow).map_err(|why| {
        let after = why.split_once(": ").filter(|(line, _)| line.starts_with("line "));
        let why = after.map_or(why.as_str(), |(_, after)| after);
        format!("a flow cannot load the model of this sample: {why}")
    })?;
    // nothing of this run leaves the process
    let mut engine = Engine::shadow(".".into(), "default".into());
    let ran = run(&prog, &json!({"text": text}), &mut engine).map_err(|why| {
        let why = why.find("read_").map_or(why.as_str(), |at| &why[at..]);
        format!("a flow cannot read this sample with its model: {why}")
    })?;
    Ok(ran.emits.into_iter().next().map_or(Value::Null, |(_, mut said)| said["value"].take()))
}

fn prove(model: &str, call: &str, text: &str) -> Result<(), String> {
    read_with(model, call, text).map(drop)
}

#[cfg(test)]
#[path = "sample_tests.rs"]
mod tests;
