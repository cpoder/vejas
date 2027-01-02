//! `read_xml` and `write_xml` (ADR-0054): XML 1.0 with its namespaces and
//! without a document type, by a model. The reader is strict: a text that is
//! no XML is refused, never repaired.

use std::collections::HashMap;

use serde_json::Value;

use super::model::{self, Kind, Model, Of};
use super::texts::{quoted, Literal, Shaped, WRITTEN};
use super::{told, At, Expr, SLOT};
use crate::budget::Meter;

mod read;
mod write;

pub(super) use read::learn;

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 2] = ["read_xml", "write_xml"];

/// The namespace of `xml:`, which needs no declaration.
const XML_NS: &str = "http://www.w3.org/XML/1998/namespace";
/// The namespace of `xmlns` itself, which nothing declares.
const XMLNS_NS: &str = "http://www.w3.org/2000/xmlns/";
/// The namespace of `xsi:nil`.
const XSI_NS: &str = "http://www.w3.org/2001/XMLSchema-instance";

#[derive(Debug)]
pub struct Xml {
    /// What the document holds: its root, or one of several.
    top: Parts,
}

/// What an element that the model says a document holds.
#[derive(Debug, Default)]
struct Parts {
    /// The declarations that `write_xml` puts on the element: the name of the
    /// attribute and the address.
    xmlns: Vec<(String, String)>,
    /// The parts, in the model's order.
    items: Vec<Part>,
    /// The part of each key.
    keys: HashMap<String, usize>,
    /// The attributes, and the elements, that have a local name.
    attributes: HashMap<String, Vec<usize>>,
    elements: HashMap<String, Vec<usize>>,
    /// The part `#text`.
    text: Option<usize>,
    /// What a document of it takes with every part null or empty.
    frame: usize,
}

#[derive(Debug)]
struct Part {
    key: String,
    what: What,
}

#[derive(Debug)]
enum What {
    Attribute(Name, Kind),
    Text(Kind),
    Element { name: Name, content: Content, list: bool },
}

#[derive(Debug)]
enum Content {
    Kind(Kind),
    Doc(Box<Parts>),
}

/// A name of the model.
#[derive(Debug)]
struct Name {
    /// As the model writes it, without its `@`.
    qname: String,
    /// The address of its prefix, when it has one.
    uri: Option<String>,
}

impl Name {
    fn local(&self) -> &str {
        match self.qname.split_once(':') {
            Some((_, local)) => local,
            None => &self.qname,
        }
    }
}

impl Parts {
    /// The part that takes the name `local` of the namespace `uri`: the one
    /// that says this namespace by a prefix, else the one without a prefix.
    fn find(&self, index: &HashMap<String, Vec<usize>>, uri: &str, local: &str) -> Option<usize> {
        let mut plain = None;
        for &at in index.get(local)? {
            let (What::Element { name, .. } | What::Attribute(name, _)) = &self.items[at].what else { continue };
            match &name.uri {
                Some(said) if said == uri => return Some(at),
                Some(_) => {}
                None => plain = Some(at),
            }
        }
        plain
    }
}

/// A character that may begin a name, and one that may follow (XML 1.0, fifth
/// edition), the colon aside.
fn starts_name(c: char) -> bool {
    matches!(c,
        'A'..='Z' | '_' | 'a'..='z' | '\u{c0}'..='\u{d6}' | '\u{d8}'..='\u{f6}' | '\u{f8}'..='\u{2ff}'
        | '\u{370}'..='\u{37d}' | '\u{37f}'..='\u{1fff}' | '\u{200c}'..='\u{200d}' | '\u{2070}'..='\u{218f}'
        | '\u{2c00}'..='\u{2fef}' | '\u{3001}'..='\u{d7ff}' | '\u{f900}'..='\u{fdcf}' | '\u{fdf0}'..='\u{fffd}'
        | '\u{10000}'..='\u{effff}')
}

fn in_name(c: char) -> bool {
    starts_name(c) || matches!(c, '-' | '.' | '0'..='9' | '\u{b7}' | '\u{300}'..='\u{36f}' | '\u{203f}'..='\u{2040}')
}

/// A character that XML has.
fn is_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..)
}

/// A name without a colon.
fn is_local(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(starts_name) && chars.all(in_name)
}

/// The prefix of a name, "" without one, and its local part. None for what is
/// no name.
fn split(qname: &str) -> Option<(&str, &str)> {
    match qname.split_once(':') {
        Some((prefix, local)) => (is_local(prefix) && is_local(local)).then_some((prefix, local)),
        None => is_local(qname).then_some(("", qname)),
    }
}

// ──────────────────────────────── the model ─────────────────────────────

/// The prefixes that the model declares where a name stands: the prefix and
/// its address, the nearest last.
type Scope = Vec<(String, String)>;

pub(super) fn look(model: &Expr, literal: &mut Literal) -> Result<Xml, String> {
    let model = literal(model, WRITTEN)?;
    let Model::Doc(roots) = model::read(&model, Of::Xml).map_err(|why| format!("the model: {why}"))? else {
        return Err("a model of an XML is a document: the name of its root, with what it holds".into());
    };
    let top = parts(roots, &mut Vec::new(), &mut Vec::new(), "").map_err(|why| format!("the model: {why}"))?;
    Ok(Xml { top })
}

/// The parts of a document of the model; `path` is empty for the top, which
/// holds the roots. `default` is the address that the `@xmlns` above puts on a
/// name without a prefix, "" for none.
fn parts(written: Vec<(String, Model)>, path: &mut Vec<String>, scope: &mut Scope, default: &str) -> Result<Parts, String> {
    let top = path.is_empty();
    let mut parts = Parts { frame: SLOT, ..Parts::default() };
    let outer = scope.len();
    // the declarations of a document hold for all its names
    for (key, part) in &written {
        let Model::Held(address) = part else { continue };
        if top {
            return Err(at_top(key));
        }
        let at = |why: &str| format!("{}: {why}", place(path, key));
        let Some(address) = address else {
            return Err(at("it holds the address of a namespace, a text written here"));
        };
        if address == XML_NS || address == XMLNS_NS || !address.chars().all(is_char) {
            return Err(at("this address is none that a model may declare"));
        }
        let prefix = key.strip_prefix("@xmlns:");
        if let Some(prefix) = prefix {
            if prefix == "xml" || prefix == "xmlns" {
                return Err(at("`xml` and `xmlns` need no declaration"));
            }
            if !is_local(prefix) {
                return Err(at("this is no prefix that XML has"));
            }
            if address.is_empty() {
                return Err(at("a prefix stands for an address, and this one is empty"));
            }
            scope.push((prefix.to_string(), address.clone()));
        }
        parts.xmlns.push((key[1..].to_string(), address.clone()));
    }
    let default = own_default(&written).unwrap_or(default).to_string();
    // the address that each element without a prefix is written in
    let mut plain: Vec<(String, String)> = Vec::new();
    for (key, part) in written {
        if matches!(part, Model::Held(_)) {
            continue;
        }
        let at = place(path, &key);
        if top && (key.starts_with('@') || key == "#text") {
            return Err(at_top(&key));
        }
        let what = if key == "#text" {
            let Model::Kind(kind) = part else {
                return Err(format!("{at}: `#text` is the element's own text, and its model is a kind"));
            };
            parts.text = Some(parts.items.len());
            What::Text(kind)
        } else if let Some(qname) = key.strip_prefix('@') {
            let name = name(qname, scope, &at)?;
            let Model::Kind(kind) = part else {
                return Err(format!("{at}: an attribute holds one value, and its model is a kind"));
            };
            if name.uri.as_deref() == Some(XSI_NS) && name.local() == "nil" {
                return Err(format!("{at}: this is no part: an element that is nil is read as null"));
            }
            taken_once(&parts, &parts.attributes, &name, path, &key)?;
            parts.attributes.entry(name.local().to_string()).or_default().push(parts.items.len());
            What::Attribute(name, kind)
        } else {
            let (part, list) = match part {
                Model::List(_) if top => {
                    return Err(format!("{at}: the root of a document is a document or a kind, never a list"));
                }
                Model::List(item) => (*item, true),
                part => (part, false),
            };
            if !key.contains(':') {
                let own = match &part {
                    Model::Doc(written) => own_default(written),
                    _ => None,
                };
                plain.push((key.clone(), own.unwrap_or(&default).to_string()));
            }
            let (name, content) = match part {
                Model::Kind(kind) => (name(&key, scope, &at)?, Content::Kind(kind)),
                Model::Doc(written) => {
                    // its own declarations hold for its name too
                    let outer = scope.len();
                    for (own, part) in &written {
                        if let (Some(prefix), Model::Held(Some(address))) = (own.strip_prefix("@xmlns:"), part) {
                            scope.push((prefix.to_string(), address.clone()));
                        }
                    }
                    let name = name(&key, scope, &at);
                    scope.truncate(outer);
                    path.push(key.clone());
                    let held = self::parts(written, path, scope, &default)?;
                    path.pop();
                    (name?, Content::Doc(Box::new(held)))
                }
                Model::List(_) => {
                    return Err(format!("{at}: a list holds the model of an element, a document or a kind, never a list"))
                }
                Model::Held(_) | Model::Optional(_) => return Err(format!("{at}: a list holds the model of an element")),
            };
            taken_once(&parts, &parts.elements, &name, path, &key)?;
            parts.elements.entry(name.local().to_string()).or_default().push(parts.items.len());
            What::Element { name, content, list }
        };
        parts.frame = parts.frame.saturating_add(SLOT + key.len());
        parts.keys.insert(key.clone(), parts.items.len());
        parts.items.push(Part { key, what });
    }
    // an element without a prefix that is written in the namespace of a
    // prefix would be read back by the key that says the prefix
    for (key, address) in &plain {
        for &other in parts.elements.get(key.as_str()).into_iter().flatten() {
            let What::Element { name, .. } = &parts.items[other].what else { continue };
            if name.uri.as_ref() == Some(address) {
                return Err(format!(
                    "{}: {} is written in the namespace of `@xmlns`, which is that of {}: they are one name",
                    place(path, key),
                    quoted(key),
                    quoted(&parts.items[other].key)
                ));
            }
        }
    }
    scope.truncate(outer);
    Ok(parts)
}

/// The address of the `@xmlns` of a document of the model.
fn own_default(written: &[(String, Model)]) -> Option<&str> {
    written.iter().find_map(|(key, part)| match part {
        Model::Held(Some(address)) if key == "@xmlns" => Some(address.as_str()),
        _ => None,
    })
}

fn place(path: &[String], key: &str) -> String {
    let mut out = String::new();
    for part in path {
        out.push_str(part);
        out.push('.');
    }
    out.push_str(key);
    out
}

fn at_top(key: &str) -> String {
    format!("{key}: the top of the model holds the roots alone, each an element")
}

fn name(qname: &str, scope: &Scope, at: &str) -> Result<Name, String> {
    let Some((prefix, _)) = split(qname) else {
        return Err(format!("{at}: {} is no name that XML has", quoted(qname)));
    };
    let uri = match prefix {
        "" => None,
        "xml" => Some(XML_NS.to_string()),
        "xmlns" => return Err(format!("{at}: `xmlns` names the declarations, and no element nor attribute")),
        _ => match scope.iter().rev().find(|(declared, _)| declared == prefix) {
            Some((_, address)) => Some(address.clone()),
            None => return Err(format!("{at}: no key declares the prefix `{prefix}`: write \"@xmlns:{prefix}\": \"…\"")),
        },
    };
    if qname == "xmlns" {
        return Err(format!("{at}: `xmlns` names the declarations, and no element nor attribute"));
    }
    Ok(Name { qname: qname.to_string(), uri })
}

/// Refuses a second key of one address and one local name.
fn taken_once(
    parts: &Parts,
    index: &HashMap<String, Vec<usize>>,
    name: &Name,
    path: &[String],
    key: &str,
) -> Result<(), String> {
    if name.uri.is_none() {
        return Ok(());
    }
    for &other in index.get(name.local()).into_iter().flatten() {
        let other = &parts.items[other];
        let (What::Element { name: said, .. } | What::Attribute(said, _)) = &other.what else { continue };
        if said.uri == name.uri {
            return Err(format!(
                "{}: {} and {} are one name: their prefixes stand for one address",
                place(path, key),
                quoted(&other.key),
                quoted(key)
            ));
        }
    }
    Ok(())
}

// ──────────────────────────────── in a run ──────────────────────────────

/// `read_xml(text, model)` and `write_xml(value, model)`, on their values.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    let value = values.first().copied().unwrap_or(&super::NULL);
    let says = |why: String| at.say(format!("{name}: {why}"));
    let shape = match args.get(1) {
        Some(Expr::Shaped(shape, _)) => match shape.get() {
            Some(Shaped::Xml(xml)) => xml,
            _ => return Err(says(WRITTEN.into())),
        },
        _ => return Err(says(WRITTEN.into())),
    };
    if name == "write_xml" {
        return write::write(value, shape, args.first(), meter).map(Value::String).map_err(says);
    }
    match value {
        Value::Null => Ok(Value::Null),
        Value::String(text) => read::read(text, shape, args.first(), meter).map_err(says),
        other => Err(says(format!("it takes a text, and this is {}", told(args.first(), other)))),
    }
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
