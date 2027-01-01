//! The writer: the elements of a value in the model's order, without a line
//! break between them. It goes down the model, which the flow's code bounds,
//! and no deeper into the value.

use std::borrow::Cow;

use serde_json::{Map, Value};

use super::super::model::Kind;
use super::super::texts::{field_of, kind_named, quoted};
use super::super::{hides, told, Expr, SLOT};
use super::{is_char, Content, Part, Parts, What, Xml};
use crate::budget::Meter;

const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";

struct Writer<'m, 'a> {
    out: String,
    /// The keys down to the part being written, each with the number of its
    /// item in a list.
    path: Vec<(&'m str, Option<usize>)>,
    from: Option<&'a Expr>,
    hidden: bool,
}

/// The document that the model makes of `value`.
pub(super) fn write(value: &Value, xml: &Xml, from: Option<&Expr>, meter: &mut Meter) -> Result<String, String> {
    let mut writer = Writer { out: DECLARATION.to_string(), path: Vec::new(), from, hidden: from.is_some_and(hides) };
    let roots = || {
        let keys: Vec<&str> = xml.top.items.iter().map(|part| part.key.as_str()).collect();
        format!("`{}`", keys.join("`, `"))
    };
    let document = match value {
        Value::Null => return Err(format!("there is no root to write: the model holds {}", roots())),
        Value::Object(document) => document,
        other => return Err(format!("it takes a document, and this is {}", told(from, other))),
    };
    writer.known(&xml.top, document, meter)?;
    let mut written: Option<&Part> = None;
    for part in &xml.top.items {
        let value = document.get(&part.key).unwrap_or(&super::super::NULL);
        if value.is_null() {
            continue;
        }
        if let Some(first) = written {
            return Err(format!("it has two roots, `{}` and `{}`: a document has one", first.key, part.key));
        }
        written = Some(part);
        writer.element(part, value, meter)?;
    }
    if written.is_none() {
        return Err(format!("there is no root to write: the model holds {}", roots()));
    }
    Ok(writer.out)
}

impl<'m> Writer<'m, '_> {
    /// The part that is being written, as an error names it: `a.b.c`, item 2.
    fn place(&self) -> String {
        let keys = |to: usize| self.path[..=to].iter().map(|(key, _)| *key).collect::<Vec<_>>().join(".");
        let mut items: Vec<(usize, usize)> =
            self.path.iter().enumerate().filter_map(|(at, (_, item))| item.map(|item| (at, item))).collect();
        let mut out = format!("`{}`", keys(self.path.len() - 1));
        if let Some((_, item)) = items.pop() {
            out.push_str(&format!(", item {item}"));
        }
        while let Some((at, item)) = items.pop() {
            out.push_str(&format!(" (in item {item} of `{}`)", keys(at)));
        }
        out
    }

    /// Refuses a key of `document` that the model does not have.
    fn known(&self, parts: &Parts, document: &Map<String, Value>, meter: &mut Meter) -> Result<(), String> {
        // its keys are looked up, and those of the model
        meter.walk(parts.items.len().saturating_add(document.len()).saturating_mul(SLOT))?;
        for (key, value) in document {
            if parts.keys.contains_key(key) {
                continue;
            }
            // a declaration that says what the model says changes nothing
            let declared = parts.xmlns.iter().find(|(name, _)| key.strip_prefix('@') == Some(name));
            if let Some((_, address)) = declared {
                if value.is_null() || value.as_str() == Some(address) {
                    continue;
                }
            }
            let key = match self.hidden {
                true => "a key".to_string(),
                false => quoted(key),
            };
            let why = match declared {
                Some(_) => format!("gives {key} another value than the model, which says what is written"),
                None => format!("has {key}, and the model does not"),
            };
            return Err(match self.path.is_empty() {
                true => format!("the value {why}"),
                // a comma closes the item's number
                false => {
                    let place = self.place();
                    let comma = if place.ends_with('`') { "" } else { "," };
                    format!("{place}{comma} {why}")
                }
            });
        }
        Ok(())
    }

    /// Puts `text` as it is: a name, or markup.
    fn put(&mut self, text: &str, meter: &mut Meter) -> Result<(), String> {
        meter.room(self.out.len().saturating_add(text.len()))?;
        self.out.push_str(text);
        Ok(())
    }

    /// Puts the characters of a value, escaped.
    fn escaped(&mut self, text: &str, attribute: bool, meter: &mut Meter) -> Result<(), String> {
        meter.walk(text.len())?;
        let reference = |c: char| match c {
            '&' => Some("&amp;"),
            '<' => Some("&lt;"),
            '>' => Some("&gt;"),
            '\r' => Some("&#13;"),
            '"' if attribute => Some("&quot;"),
            '\t' if attribute => Some("&#9;"),
            '\n' if attribute => Some("&#10;"),
            _ => None,
        };
        let mut takes = text.len();
        for c in text.chars() {
            if !is_char(c) {
                return Err(format!("{}: it holds the character U+{:04X}, which XML does not have", self.place(), c as u32));
            }
            if let Some(reference) = reference(c) {
                takes += reference.len() - 1;
            }
        }
        meter.room(self.out.len().saturating_add(takes))?;
        let mut from = 0;
        for (at, c) in text.char_indices() {
            if let Some(reference) = reference(c) {
                self.out.push_str(&text[from..at]);
                self.out.push_str(reference);
                from = at + 1;
            }
        }
        self.out.push_str(&text[from..]);
        Ok(())
    }

    /// The text of a value of that kind.
    fn text<'v>(&self, value: &'v Value, kind: Kind, meter: &mut Meter) -> Result<Cow<'v, str>, String> {
        // what is read as a boolean beside `true` and `false`
        if let (Kind::Boolean, Value::String(text)) = (kind, value) {
            meter.walk(text.len())?;
            if matches!(text.trim_matches([' ', '\t', '\r', '\n']), "1" | "0") {
                return Ok(Cow::Borrowed(text));
            }
        }
        match field_of(value, kind, meter)? {
            Some(text) => Ok(text),
            None => Err(format!("{}: {} is not {}", self.place(), told(self.from, value), kind_named(kind))),
        }
    }

    /// The elements that `value`, which is not null, makes of a part: one, or
    /// one for each item of a list.
    fn element(&mut self, part: &'m Part, value: &Value, meter: &mut Meter) -> Result<(), String> {
        let What::Element { name, content, list } = &part.what else { return Ok(()) };
        self.path.push((&part.key, None));
        match (list, value) {
            (true, Value::Array(items)) => {
                for (n, item) in items.iter().enumerate() {
                    meter.tick()?;
                    if item.is_null() {
                        continue;
                    }
                    if let Some(last) = self.path.last_mut() {
                        last.1 = Some(n + 1);
                    }
                    self.one(&name.qname, content, item, meter)?;
                }
            }
            (true, other) => {
                return Err(format!("{} is a list in the model, and this is {}", self.place(), told(self.from, other)))
            }
            (false, Value::Array(_)) => {
                let key = &part.key;
                return Err(format!(
                    "{} is no list in the model, and this is one: write {key}: [ … ]",
                    self.place()
                ));
            }
            (false, value) => self.one(&name.qname, content, value, meter)?,
        }
        self.path.pop();
        Ok(())
    }

    fn one(&mut self, name: &str, content: &'m Content, value: &Value, meter: &mut Meter) -> Result<(), String> {
        meter.tick()?;
        match content {
            Content::Kind(kind) => {
                let text = self.text(value, *kind, meter)?;
                self.put("<", meter)?;
                self.put(name, meter)?;
                if text.is_empty() {
                    return self.put("/>", meter);
                }
                self.put(">", meter)?;
                self.escaped(&text, false, meter)?;
                self.end(name, meter)
            }
            Content::Doc(parts) => {
                let Value::Object(document) = value else {
                    let told = told(self.from, value);
                    return Err(format!("{} is a document in the model, and this is {told}", self.place()));
                };
                self.known(parts, document, meter)?;
                self.put("<", meter)?;
                self.put(name, meter)?;
                for (attribute, address) in &parts.xmlns {
                    self.attribute(attribute, address, meter)?;
                }
                let given = |part: &Part| document.get(&part.key).filter(|value| !value.is_null());
                for part in &parts.items {
                    let What::Attribute(name, kind) = &part.what else { continue };
                    let Some(value) = given(part) else { continue };
                    self.path.push((&part.key, None));
                    let text = self.text(value, *kind, meter)?;
                    self.attribute(&name.qname, &text, meter)?;
                    self.path.pop();
                }
                self.put(">", meter)?;
                let opened = self.out.len();
                for part in &parts.items {
                    let Some(value) = given(part) else { continue };
                    match &part.what {
                        What::Attribute(..) => {}
                        What::Text(kind) => {
                            self.path.push((&part.key, None));
                            let text = self.text(value, *kind, meter)?;
                            self.escaped(&text, false, meter)?;
                            self.path.pop();
                        }
                        What::Element { .. } => self.element(part, value, meter)?,
                    }
                }
                if self.out.len() == opened {
                    self.out.pop();
                    return self.put("/>", meter);
                }
                self.end(name, meter)
            }
        }
    }

    fn attribute(&mut self, name: &str, value: &str, meter: &mut Meter) -> Result<(), String> {
        self.put(" ", meter)?;
        self.put(name, meter)?;
        self.put("=\"", meter)?;
        self.escaped(value, true, meter)?;
        self.put("\"", meter)
    }

    fn end(&mut self, name: &str, meter: &mut Meter) -> Result<(), String> {
        self.put("</", meter)?;
        self.put(name, meter)?;
        self.put(">", meter)
    }
}
