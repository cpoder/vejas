//! The reader: one pass over the text, with a stack of its own for the open
//! elements. The value is built as the elements close; what the model does not
//! name is read as strictly and kept nowhere.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use serde_json::{Map, Value};

use super::super::model::Kind;
use super::super::sample::{Declaration, Id, Learnt};
use super::super::texts::{kind_named, of_kind, quoted};
use super::super::{hides, told, Expr, CODE_DEPTH, SLOT};
use super::{in_name, is_char, split, starts_name, Content, Parts, What, Xml, XMLNS_NS, XML_NS, XSI_NS};
use crate::budget::Meter;

/// A text that begins with it holds the same without it.
const MARK: char = '\u{feff}';
/// The attributes of one element that are compared one with another; past
/// that, they are looked up.
const COMPARED: usize = 8;

/// The white space of XML.
fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// An open element.
struct Open<'t, 'm> {
    /// Its name as the text has it, and where its tag begins.
    name: &'t str,
    at: usize,
    /// The declarations that stood before its own.
    declared: usize,
    holds: Holds<'m>,
}

/// What is kept of an open element.
enum Holds<'m> {
    /// The model does not name it.
    Nothing,
    /// The model says it a kind: its part in the one above, and its text.
    Kind { part: usize, kind: Kind, text: String, nil: bool },
    /// The model says it a document.
    Doc(Box<Doc<'m>>),
    /// There is no model: what the text teaches of it.
    Learnt(Box<Seen>),
}

/// An open element of a sample.
struct Seen {
    id: Id,
    element: Learnt,
    nil: bool,
}

struct Doc<'m> {
    /// Its part in the document above.
    part: usize,
    parts: &'m Parts,
    /// What is read of each part of the model.
    slots: Vec<Slot>,
    text: String,
    nil: bool,
}

enum Slot {
    Empty,
    One(Value),
    Many(Vec<Value>),
}

impl<'m> Doc<'m> {
    fn new(part: usize, parts: &'m Parts, nil: bool) -> Box<Self> {
        let slots = parts.items.iter().map(|_| Slot::Empty).collect();
        Box::new(Doc { part, parts, slots, text: String::new(), nil })
    }
}

/// An attribute of the tag being read.
struct Attribute<'t> {
    name: &'t str,
    value: Cow<'t, str>,
    at: usize,
}

struct Reader<'t, 'm, 'a> {
    text: &'t str,
    /// Where the reading stands.
    pos: usize,
    top: Box<Doc<'m>>,
    open: Vec<Open<'t, 'm>>,
    /// The addresses of each prefix, the nearest last; "" is the default.
    bound: HashMap<&'t str, Vec<Rc<str>>>,
    /// The addresses declared so far, each once: the names under one hold no
    /// copy of it, and two addresses are the same where they stand in one place.
    addresses: HashSet<Rc<str>>,
    /// The prefixes declared by the open elements, in order.
    declared: Vec<&'t str>,
    attributes: Vec<Attribute<'t>>,
    /// The bytes of the value built.
    made: usize,
    /// A sample is read for its model: the roots learnt.
    learnt: Option<Learnt>,
    from: Option<&'a Expr>,
    hidden: bool,
}

/// The text as it is read: without its mark, and with its lines ended by \n.
fn lines<'t>(text: &'t str, meter: &mut Meter) -> Result<Cow<'t, str>, String> {
    // the text is walked to look at its characters, and once to read it
    meter.walk(text.len().saturating_mul(2))?;
    let text = text.strip_prefix(MARK).unwrap_or(text);
    // as XML says, a line ends with \n, whatever the text ends it with
    Ok(match text.contains('\r') {
        true => {
            meter.room(text.len())?;
            let mut out = String::with_capacity(text.len());
            let mut parts = text.split('\r');
            out.push_str(parts.next().unwrap_or_default());
            for part in parts {
                if !part.starts_with('\n') {
                    out.push('\n');
                }
                out.push_str(part);
            }
            Cow::Owned(out)
        }
        false => Cow::Borrowed(text),
    })
}

/// The value that the model makes of `text`.
pub(super) fn read(text: &str, xml: &Xml, from: Option<&Expr>, meter: &mut Meter) -> Result<Value, String> {
    let text = lines(text, meter)?;
    let mut reader = Reader {
        text: &text,
        pos: 0,
        top: Doc::new(0, &xml.top, false),
        open: Vec::new(),
        bound: HashMap::new(),
        addresses: HashSet::new(),
        declared: Vec::new(),
        attributes: Vec::new(),
        made: xml.top.frame,
        learnt: None,
        from,
        hidden: from.is_some_and(hides),
    };
    meter.room(reader.made)?;
    reader.document(meter)?;
    let slots = std::mem::take(&mut reader.top.slots);
    Ok(reader.close_doc(reader.top.parts, slots))
}

/// What the sample `text` teaches of its model: it is read as strictly, and
/// no value is made of it.
pub(in crate::vjs) fn learn(text: &str) -> Result<Learnt, String> {
    // a file of the person's own machine, which no budget of a run bounds
    let mut meter = Meter::start(u64::MAX);
    let text = lines(text, &mut meter)?;
    let none = Parts::default();
    let mut reader = Reader {
        text: &text,
        pos: 0,
        top: Doc::new(0, &none, false),
        open: Vec::new(),
        bound: HashMap::new(),
        addresses: HashSet::new(),
        declared: Vec::new(),
        attributes: Vec::new(),
        made: 0,
        learnt: Some(Learnt::default()),
        from: None,
        hidden: false,
    };
    reader.document(&mut meter)?;
    Ok(reader.learnt.unwrap_or_default())
}

impl<'t, 'm> Reader<'t, 'm, '_> {
    fn rest(&self) -> &'t str {
        &self.text[self.pos..]
    }

    fn take(&mut self, word: &str) -> bool {
        let found = self.rest().starts_with(word);
        if found {
            self.pos += word.len();
        }
        found
    }

    /// Passes the white space, and says whether there was some.
    fn space(&mut self) -> bool {
        let rest = self.rest();
        let after = rest.trim_start_matches(is_space);
        self.pos += rest.len() - after.len();
        after.len() < rest.len()
    }

    fn line(&self, at: usize) -> usize {
        1 + self.text.as_bytes()[..at].iter().filter(|b| **b == b'\n').count()
    }

    /// A text that is no XML.
    fn bad(&self, at: usize, what: impl std::fmt::Display) -> String {
        format!("line {}: {what}", self.line(at))
    }

    /// A document that contradicts the model, at the part `key` of the element
    /// that is open.
    fn against(&self, at: usize, key: &str, what: impl std::fmt::Display) -> String {
        let mut path: Vec<&str> = Vec::new();
        let mut parts = self.top.parts;
        for open in &self.open {
            let part = match &open.holds {
                Holds::Nothing => break,
                Holds::Learnt(_) => {
                    path.push(open.name);
                    continue;
                }
                Holds::Kind { part, .. } => *part,
                Holds::Doc(doc) => doc.part,
            };
            let part = &parts.items[part];
            path.push(&part.key);
            if let What::Element { content: Content::Doc(held), .. } = &part.what {
                parts = held;
            }
        }
        if !key.is_empty() {
            path.push(key);
        }
        format!("line {}, `{}`: {what}", self.line(at), path.join("."))
    }

    /// A name of the document as an error quotes it.
    fn named(&self, name: &str) -> String {
        match self.hidden {
            true => "a name that is not told".to_string(),
            false => quoted(name),
        }
    }

    // ───────────────────────────── the text ─────────────────────────────

    fn document(&mut self, meter: &mut Meter) -> Result<(), String> {
        if let Some((at, c)) = self.text.char_indices().find(|(_, c)| !is_char(*c)) {
            return Err(self.bad(at, format_args!("XML has no character U+{:04X}", c as u32)));
        }
        if self.rest().strip_prefix("<?xml").is_some_and(|rest| rest.starts_with(is_space) || rest.starts_with('?')) {
            self.declaration()?;
        }
        self.beside_the_root()?;
        if self.rest().is_empty() {
            return Err(self.bad(self.pos, "there is no element"));
        }
        self.pos += 1;
        self.start_tag(meter)?;
        while !self.open.is_empty() {
            self.content(meter)?;
        }
        self.beside_the_root()?;
        if !self.rest().is_empty() {
            return Err(self.bad(self.pos, "an element follows the root: a document has one"));
        }
        Ok(())
    }

    /// `<?xml version="1.0" encoding="…" standalone="…"?>`, whose encoding is
    /// passed over: the text is characters already.
    fn declaration(&mut self) -> Result<(), String> {
        let at = self.pos;
        let wrong = "the declaration <?xml … ?> is not written as XML writes it";
        self.pos += "<?xml".len();
        let mut spaced = self.space();
        for (name, needed) in [("version", true), ("encoding", false), ("standalone", false)] {
            if !(spaced && self.take(name)) {
                if needed {
                    return Err(self.bad(at, wrong));
                }
                continue;
            }
            self.space();
            if !self.take("=") {
                return Err(self.bad(at, wrong));
            }
            self.space();
            let quote = if self.take("\"") { '"' } else { '\'' };
            if quote == '\'' && !self.take("'") {
                return Err(self.bad(at, wrong));
            }
            let Some(end) = self.rest().find(quote) else { return Err(self.bad(at, wrong)) };
            let value = &self.rest()[..end];
            let right = match name {
                "version" => value.strip_prefix("1.").is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())),
                "encoding" => {
                    value.starts_with(|c: char| c.is_ascii_alphabetic())
                        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                }
                _ => value == "yes" || value == "no",
            };
            if !right {
                return Err(self.bad(at, wrong));
            }
            self.pos += end + 1;
            spaced = self.space();
        }
        if !self.take("?>") {
            return Err(self.bad(at, wrong));
        }
        Ok(())
    }

    /// What may stand before and after the root: white space, comments and
    /// processing instructions. Ends at the `<` of an element, or at the end.
    fn beside_the_root(&mut self) -> Result<(), String> {
        loop {
            self.space();
            let rest = self.rest();
            if rest.starts_with("<!--") {
                self.comment()?;
            } else if rest.starts_with("<?") {
                self.instruction()?;
            } else if rest.starts_with("<!DOCTYPE") {
                return Err(self.bad(self.pos, "a document type is not read"));
            } else if rest.is_empty() || rest.strip_prefix('<').is_some_and(|r| r.starts_with(starts_name)) {
                return Ok(());
            } else {
                return Err(self.bad(self.pos, "a text, or what is no markup, stands outside the root"));
            }
        }
    }

    fn comment(&mut self) -> Result<(), String> {
        let at = self.pos;
        self.pos += "<!--".len();
        let Some(end) = self.rest().find("--") else { return Err(self.bad(at, "a comment is never closed")) };
        self.pos += end;
        if !self.take("-->") {
            return Err(self.bad(self.pos, "`--` stands in a comment"));
        }
        Ok(())
    }

    fn instruction(&mut self) -> Result<(), String> {
        let at = self.pos;
        self.pos += "<?".len();
        let target = self.name()?;
        if target.eq_ignore_ascii_case("xml") {
            return Err(self.bad(at, "<?xml … ?> stands at the start of the text, and nowhere else"));
        }
        if target.contains(':') {
            return Err(self.bad(at, "the name of a processing instruction holds no colon"));
        }
        if self.take("?>") {
            return Ok(());
        }
        if !self.space() {
            return Err(self.bad(self.pos, "a space or `?>` follows the name of a processing instruction"));
        }
        let Some(end) = self.rest().find("?>") else {
            return Err(self.bad(at, "a processing instruction is never closed"));
        };
        self.pos += end + "?>".len();
        Ok(())
    }

    /// A name, its colons included.
    fn name(&mut self) -> Result<&'t str, String> {
        let rest = self.rest();
        let end = rest.find(|c| !(in_name(c) || c == ':')).unwrap_or(rest.len());
        let name = &rest[..end];
        if !name.starts_with(|c| starts_name(c) || c == ':') {
            return Err(self.bad(self.pos, "a name is expected, and this is none"));
        }
        self.pos += end;
        Ok(name)
    }

    /// The character that a reference stands for; `pos` is after its `&`.
    fn reference(&mut self) -> Result<char, String> {
        let at = self.pos - 1;
        if self.take("#") {
            let radix = if self.take("x") { 16 } else { 10 };
            let rest = self.rest();
            let end = rest.find(|c: char| !c.is_digit(radix)).unwrap_or(rest.len());
            let number = u32::from_str_radix(&rest[..end], radix).ok();
            self.pos += end;
            if end == 0 || !self.take(";") {
                return Err(self.bad(at, "a character reference is written &#…; or &#x…;"));
            }
            return number
                .and_then(char::from_u32)
                .filter(|c| is_char(*c))
                .ok_or_else(|| self.bad(at, "a character reference names no character that XML has"));
        }
        let rest = self.rest();
        let end = rest.find(|c| !(in_name(c) || c == ':')).unwrap_or(rest.len());
        let name = &rest[..end];
        self.pos += end;
        if end == 0 || !self.take(";") {
            return Err(self.bad(at, "`&` alone: in a text it is written `&amp;`"));
        }
        match name {
            "amp" => Ok('&'),
            "lt" => Ok('<'),
            "gt" => Ok('>'),
            "quot" => Ok('"'),
            "apos" => Ok('\''),
            _ => {
                let entity = match self.hidden {
                    true => "an entity".to_string(),
                    false => quoted(&format!("&{name};")),
                };
                Err(self.bad(at, format_args!("{entity} is none of the five that XML has: &amp; &lt; &gt; &quot; &apos;")))
            }
        }
    }

    // ───────────────────────────── the elements ─────────────────────────

    /// The next thing inside the open element.
    fn content(&mut self, meter: &mut Meter) -> Result<(), String> {
        let rest = self.rest();
        let end = rest.find(['<', '&']).unwrap_or(rest.len());
        if end > 0 {
            let chunk = &rest[..end];
            if let Some(found) = chunk.find("]]>") {
                return Err(self.bad(self.pos + found, "`]]>` stands in a text: write `]]&gt;`"));
            }
            let at = self.pos;
            self.pos += end;
            return self.text(chunk, at, meter);
        }
        if rest.is_empty() {
            let open = self.open.last().expect("content is read inside an element");
            let name = self.named(open.name);
            return Err(self.bad(open.at, format_args!("the element {name} is never closed")));
        }
        if rest.starts_with('&') {
            let at = self.pos;
            self.pos += 1;
            let c = self.reference()?;
            return self.text(c.encode_utf8(&mut [0; 4]), at, meter);
        }
        if rest.starts_with("</") {
            self.pos += 2;
            return self.end_tag(meter);
        }
        if rest.starts_with("<!--") {
            return self.comment();
        }
        if rest.starts_with("<![CDATA[") {
            let at = self.pos;
            self.pos += "<![CDATA[".len();
            let rest = self.rest();
            let Some(end) = rest.find("]]>") else { return Err(self.bad(at, "a CDATA section is never closed")) };
            self.pos += end + "]]>".len();
            return self.text(&rest[..end], at, meter);
        }
        if rest.starts_with("<?") {
            return self.instruction();
        }
        if rest.starts_with("<!") {
            return Err(self.bad(self.pos, "`<!` begins a comment or a CDATA section, and this is neither"));
        }
        self.pos += 1;
        self.start_tag(meter)
    }

    /// Characters of the open element, which begin at `at`.
    fn text(&mut self, chunk: &str, at: usize, meter: &mut Meter) -> Result<(), String> {
        let open = self.open.last_mut().expect("a text is read inside an element");
        let kept = match &mut open.holds {
            Holds::Nothing => return Ok(()),
            Holds::Learnt(seen) => {
                if chunk.chars().all(is_space) {
                    return Ok(());
                }
                if seen.nil {
                    return Err(self.against(at, "", NIL_HOLDS));
                }
                seen.element.text();
                return Ok(());
            }
            Holds::Kind { text, .. } => text,
            Holds::Doc(doc) if doc.parts.text.is_some() => &mut doc.text,
            Holds::Doc(_) => {
                let blank = chunk.len() - chunk.trim_start_matches(is_space).len();
                if blank == chunk.len() {
                    return Ok(());
                }
                let what = "it holds a text, and the model says a document without \"#text\"";
                return Err(self.against(at + blank, "", what));
            }
        };
        self.made = self.made.saturating_add(chunk.len());
        meter.room(self.made)?;
        kept.push_str(chunk);
        Ok(())
    }

    /// The tag whose `<` is before `pos`.
    fn start_tag(&mut self, meter: &mut Meter) -> Result<(), String> {
        let at = self.pos - 1;
        meter.tick()?;
        let name = self.name()?;
        let empty = self.attributes(meter)?;
        let declared = self.declared.len();
        let nil = self.resolve(meter)?;
        let uri = self.element_name(name, at)?;
        let holds = match self.learnt {
            Some(_) => self.learns(name, uri, nil, declared, at)?,
            None => self.holds(name, uri, nil, at)?,
        };
        let open = Open { name, at, declared, holds };
        // what is not kept takes no room
        let takes = match &open.holds {
            Holds::Nothing | Holds::Learnt(_) => 0,
            Holds::Kind { .. } => SLOT,
            Holds::Doc(doc) => doc.parts.frame,
        };
        self.made = self.made.saturating_add(takes);
        meter.room(self.made)?;
        self.open.push(open);
        match self.learnt {
            Some(_) => self.learn_attributes()?,
            None => self.read_attributes(meter)?,
        }
        if empty {
            self.close(meter)?;
        }
        Ok(())
    }

    /// The attributes of a tag, put in `attributes`, and its end: true for an
    /// empty element.
    fn attributes(&mut self, meter: &mut Meter) -> Result<bool, String> {
        self.attributes.clear();
        loop {
            let spaced = self.space();
            if self.take("/>") {
                return Ok(true);
            }
            if self.take(">") {
                return Ok(false);
            }
            if self.rest().is_empty() {
                return Err(self.bad(self.pos, "a tag is never closed"));
            }
            if !spaced {
                return Err(self.bad(self.pos, "a space, `>` or `/>` is expected in a tag"));
            }
            let at = self.pos;
            let name = self.name()?;
            self.space();
            if !self.take("=") {
                return Err(self.bad(self.pos, "an attribute is written name=\"value\""));
            }
            self.space();
            let value = self.quoted_value()?;
            if self.attributes.len() == self.attributes.capacity() {
                meter.room(self.attributes.len().saturating_mul(2 * std::mem::size_of::<Attribute>()))?;
            }
            self.attributes.push(Attribute { name, value, at });
        }
    }

    /// A value between quotes, with its references read and its line breaks
    /// and tabs made spaces, as XML says.
    fn quoted_value(&mut self) -> Result<Cow<'t, str>, String> {
        let at = self.pos;
        let quote = match self.rest().chars().next() {
            Some(quote @ ('"' | '\'')) => quote,
            _ => return Err(self.bad(at, "the value of an attribute stands between quotes")),
        };
        self.pos += 1;
        let mut made = Cow::Borrowed("");
        loop {
            let rest = self.rest();
            let end = rest.find([quote, '&', '<', '\t', '\n']).unwrap_or(rest.len());
            let (plain, after) = rest.split_at(end);
            self.pos += end;
            match after.chars().next() {
                Some(c) if c == quote => {
                    self.pos += 1;
                    match made.is_empty() {
                        true => made = Cow::Borrowed(plain),
                        false => made.to_mut().push_str(plain),
                    }
                    return Ok(made);
                }
                Some('&') => {
                    self.pos += 1;
                    let c = self.reference()?;
                    let made = made.to_mut();
                    made.push_str(plain);
                    made.push(c);
                }
                Some('<') => return Err(self.bad(self.pos, "`<` stands in the value of an attribute: write `&lt;`")),
                Some(_) => {
                    self.pos += 1;
                    let made = made.to_mut();
                    made.push_str(plain);
                    made.push(' ');
                }
                None => return Err(self.bad(at, "the value of an attribute is never closed")),
            }
        }
    }

    /// The address that a prefix stands for where the reading is; "" for a
    /// name in no namespace.
    fn address(&self, prefix: &str, at: usize) -> Result<&str, String> {
        if prefix == "xml" {
            return Ok(XML_NS);
        }
        match self.bound.get(prefix).and_then(|stack| stack.last()) {
            Some(address) => Ok(address),
            None if prefix.is_empty() => Ok(""),
            None => Err(self.bad(at, format_args!("the prefix {} is declared nowhere", self.named(prefix)))),
        }
    }

    fn element_name(&self, name: &'t str, at: usize) -> Result<&str, String> {
        match split(name) {
            Some((prefix, _)) if prefix != "xmlns" => self.address(prefix, at),
            _ => Err(self.bad(at, format_args!("{} is no name that an element may have", self.named(name)))),
        }
    }

    /// Takes the declarations among the attributes, and says whether the
    /// element is `xsi:nil`. No two attributes have one name.
    fn resolve(&mut self, meter: &mut Meter) -> Result<bool, String> {
        let many = self.attributes.len() > COMPARED;
        let mut names = HashSet::new();
        for (n, attribute) in self.attributes.iter().enumerate() {
            let twice = match many {
                true => !names.insert(attribute.name),
                false => self.attributes[..n].iter().any(|other| other.name == attribute.name),
            };
            if twice {
                let why = format_args!("the attribute {} is written twice", self.named(attribute.name));
                return Err(self.bad(attribute.at, why));
            }
        }
        for n in 0..self.attributes.len() {
            let Attribute { name, ref value, at } = self.attributes[n];
            let prefix = match split(name) {
                Some(("", "xmlns")) => "",
                Some(("xmlns", prefix)) => prefix,
                Some(_) => continue,
                None => return Err(self.bad(at, format_args!("{} is no name that XML has", self.named(name)))),
            };
            let value: &str = value;
            let allowed = match prefix {
                "xml" => value == XML_NS,
                "xmlns" => false,
                _ => value != XML_NS && value != XMLNS_NS && (prefix.is_empty() || !value.is_empty()),
            };
            if !allowed {
                return Err(self.bad(at, "a namespace is declared as XML does not allow"));
            }
            let address = match self.addresses.get(value) {
                Some(address) => Rc::clone(address),
                None => {
                    let address: Rc<str> = value.into();
                    self.addresses.insert(Rc::clone(&address));
                    address
                }
            };
            self.bound.entry(prefix).or_default().push(address);
            self.declared.push(prefix);
        }
        meter.walk(self.declared.len().min(self.attributes.len()).saturating_mul(SLOT))?;
        let mut nil = false;
        // a name by the place of its address, which may be long and stand for many
        let mut expanded: HashSet<(*const u8, &str)> = HashSet::new();
        for attribute in &self.attributes {
            let Some((prefix, local)) = split(attribute.name) else { continue };
            if prefix.is_empty() || prefix == "xmlns" {
                continue;
            }
            let address = self.address(prefix, attribute.at)?;
            if address == XSI_NS && local == "nil" {
                nil = matches!(attribute.value.trim_matches(is_space), "true" | "1");
            }
            if !expanded.insert((address.as_ptr(), local)) {
                let why = format_args!("the attribute {} is written twice, under two prefixes of one address", self.named(local));
                return Err(self.bad(attribute.at, why));
            }
        }
        Ok(nil)
    }

    /// What is kept of the element `name` that begins under the open one.
    fn holds(&self, name: &str, uri: &str, nil: bool, at: usize) -> Result<Holds<'m>, String> {
        let parent: &Doc<'m> = match self.open.last().map(|open| &open.holds) {
            None => &self.top,
            Some(Holds::Nothing | Holds::Learnt(_)) => return Ok(Holds::Nothing),
            Some(Holds::Kind { nil: true, .. }) => return Err(self.against(at, "", NIL_HOLDS)),
            Some(Holds::Kind { kind, .. }) => {
                let what = format_args!(
                    "it holds an element, {}, and the model says {}",
                    self.named(name),
                    kind_named(*kind)
                );
                return Err(self.against(at, "", what));
            }
            Some(Holds::Doc(doc)) if doc.nil => return Err(self.against(at, "", NIL_HOLDS)),
            Some(Holds::Doc(doc)) => doc,
        };
        let local = name.split_once(':').map_or(name, |(_, local)| local);
        let Some(part) = parent.parts.find(&parent.parts.elements, uri, local) else {
            if self.open.is_empty() {
                let held: Vec<&str> = parent.parts.items.iter().map(|part| part.key.as_str()).collect();
                let root = self.named(name);
                let what = format!("the root is {root}, and the model holds `{}`", held.join("`, `"));
                return Err(self.bad(at, what));
            }
            return Ok(Holds::Nothing);
        };
        let item = &parent.parts.items[part];
        let What::Element { content, list, .. } = &item.what else { return Ok(Holds::Nothing) };
        if !list && !matches!(parent.slots[part], Slot::Empty) {
            let key = &item.key;
            let what = format_args!("it comes twice, and the model holds it once: write {key}: [ … ]");
            return Err(self.against(at, key, what));
        }
        Ok(match content {
            Content::Kind(kind) => Holds::Kind { part, kind: *kind, text: String::new(), nil },
            Content::Doc(parts) => Holds::Doc(Doc::new(part, parts, nil)),
        })
    }

    /// What is kept of the element `name` of a sample, whose declarations are
    /// those after the first `before`.
    fn learns(&self, name: &str, uri: &str, nil: bool, before: usize, at: usize) -> Result<Holds<'m>, String> {
        if matches!(self.open.last(), Some(Open { holds: Holds::Learnt(seen), .. }) if seen.nil) {
            return Err(self.against(at, "", NIL_HOLDS));
        }
        // no flow holds a deeper model, and what is learnt is walked by calls
        if self.open.len() >= CODE_DEPTH {
            let what = format_args!("the elements nest more than {CODE_DEPTH} deep, which the model of a flow cannot");
            return Err(self.bad(at, what));
        }
        let (prefix, local) = split(name).unwrap_or(("", name));
        let id = Id::element((!prefix.is_empty()).then_some(uri), local);
        let declarations = self.declared[before..]
            .iter()
            .filter(|prefix| **prefix != "xml")
            .map(|prefix| {
                let stack = &self.bound[prefix];
                let address = stack[stack.len() - 1].to_string();
                let above = stack.len().checked_sub(2).map(|at| stack[at].as_ref());
                // no default namespace is the empty one
                let changes = above.or(prefix.is_empty().then_some("")) != Some(address.as_str());
                Declaration { prefix: prefix.to_string(), address, changes }
            })
            .collect();
        Ok(Holds::Learnt(Box::new(Seen { id, element: Learnt::named_in(uri, declarations), nil })))
    }

    /// Notes the attributes of the open element of a sample.
    fn learn_attributes(&mut self) -> Result<(), String> {
        let Some(Open { holds: Holds::Learnt(seen), at, .. }) = self.open.last() else { return Ok(()) };
        // an element that is nil teaches its name alone
        if seen.nil {
            return Ok(());
        }
        let at = *at;
        let mut found = Vec::new();
        for attribute in &self.attributes {
            let Some((prefix, local)) = split(attribute.name) else { continue };
            if prefix == "xmlns" || attribute.name == "xmlns" {
                continue;
            }
            let address = match prefix {
                "" => None,
                prefix => Some(self.address(prefix, attribute.at)?),
            };
            if !(address == Some(XSI_NS) && local == "nil") {
                found.push((Id::attribute(address, local), attribute.name));
            }
        }
        let Some(Open { holds: Holds::Learnt(seen), .. }) = self.open.last_mut() else { return Ok(()) };
        for (id, name) in found {
            if let Err(clash) = seen.element.attribute(id, name) {
                return Err(self.against(at, &clash.path(), clash.why));
            }
        }
        Ok(())
    }

    /// Closes the open element of a sample, and merges it into the one above.
    fn close_learnt(&mut self) -> Result<(), String> {
        let Some(Open { name, at, declared, holds: Holds::Learnt(seen) }) = self.open.pop() else { return Ok(()) };
        self.forget(declared);
        let Seen { id, mut element, .. } = *seen;
        element.settle(split(name).map_or("", |(prefix, _)| prefix));
        let above = match self.open.last_mut() {
            Some(Open { holds: Holds::Learnt(seen), .. }) => &mut seen.element,
            _ => self.learnt.get_or_insert_with(Learnt::default),
        };
        above.child(id, name, element).map_err(|clash| self.against(at, &clash.path(), clash.why))
    }

    /// Puts in the open document what its attributes give.
    fn read_attributes(&mut self, meter: &mut Meter) -> Result<(), String> {
        let Some(Open { holds: Holds::Doc(doc), at, .. }) = self.open.last() else { return Ok(()) };
        let (parts, at, nil) = (doc.parts, *at, doc.nil);
        if parts.attributes.is_empty() || nil {
            return Ok(());
        }
        // the attribute that each part takes: the one without a prefix before
        // one under a prefix
        let mut taken: Vec<Option<(usize, bool, bool)>> = vec![None; parts.items.len()];
        for (n, attribute) in self.attributes.iter().enumerate() {
            let Some((prefix, local)) = split(attribute.name) else { continue };
            if prefix == "xmlns" || attribute.name == "xmlns" {
                continue;
            }
            let address = match prefix {
                "" => "",
                prefix => self.address(prefix, attribute.at)?,
            };
            // `xsi:nil` says that the element is null, and is no value of it
            if address == XSI_NS && local == "nil" {
                continue;
            }
            let Some(part) = parts.find(&parts.attributes, address, local) else { continue };
            let plain = prefix.is_empty();
            match &mut taken[part] {
                slot @ None => *slot = Some((n, plain, false)),
                // two under prefixes, which only a part without one can take
                Some((_, false, two)) if !plain => *two = true,
                Some(_) if !plain => {}
                slot => *slot = Some((n, true, false)),
            }
        }
        for (part, found) in taken.iter().enumerate() {
            let Some((n, _, two)) = *found else { continue };
            let item = &parts.items[part];
            let What::Attribute(name, kind) = &item.what else { continue };
            let attribute = &self.attributes[n];
            if two {
                let prefix = split(attribute.name).map_or("p", |(prefix, _)| prefix);
                let prefix = if self.hidden { "p" } else { prefix };
                let what = format_args!(
                    "it comes under two prefixes: say the prefix, \"@{prefix}:{}\", with its \"@xmlns:{prefix}\"",
                    name.qname
                );
                return Err(self.against(attribute.at, &item.key, what));
            }
            let Some(value) = of_value(&attribute.value, *kind) else {
                return Err(self.not_of(at, &item.key, &attribute.value, *kind));
            };
            self.made = self.made.saturating_add(attribute.value.len());
            meter.room(self.made)?;
            let Some(Open { holds: Holds::Doc(doc), .. }) = self.open.last_mut() else { break };
            doc.slots[part] = Slot::One(value);
        }
        Ok(())
    }

    fn not_of(&self, at: usize, key: &str, text: &str, kind: Kind) -> String {
        let value = Value::String(text.to_string());
        let what = format_args!("{} is not {}", told(self.from, &value), kind_named(kind));
        self.against(at, key, what)
    }

    /// The end tag whose `</` is before `pos`.
    fn end_tag(&mut self, meter: &mut Meter) -> Result<(), String> {
        let at = self.pos - 2;
        let name = self.name()?;
        let open = self.open.last().expect("an end tag is read inside an element");
        if name != open.name {
            let why = format_args!("</{}> closes {}", self.named(name), self.named(open.name));
            return Err(self.bad(at, why));
        }
        self.space();
        if !self.take(">") {
            return Err(self.bad(self.pos, "an end tag is written </name>"));
        }
        self.close(meter)
    }

    /// Closes the open element, and puts its value in the one above.
    fn close(&mut self, meter: &mut Meter) -> Result<(), String> {
        if self.learnt.is_some() {
            return self.close_learnt();
        }
        let open = self.open.last_mut().expect("an element is open");
        let (at, declared) = (open.at, open.declared);
        let (part, value) = match std::mem::replace(&mut open.holds, Holds::Nothing) {
            Holds::Nothing | Holds::Learnt(_) => (None, Value::Null),
            Holds::Kind { part, kind, text, nil } => {
                // the path of an error ends with this part
                open.holds = Holds::Kind { part, kind, text: String::new(), nil };
                meter.walk(text.len())?;
                let value = match nil {
                    true if text.trim_matches(is_space).is_empty() => Value::Null,
                    true => return Err(self.against(at, "", NIL_HOLDS)),
                    false if kind == Kind::Text => Value::String(text),
                    false => match of_value(&text, kind) {
                        Some(value) => value,
                        None => return Err(self.not_of(at, "", &text, kind)),
                    },
                };
                (Some(part), value)
            }
            Holds::Doc(doc) => {
                let Doc { part, parts, mut slots, text, nil } = *doc;
                if nil && !text.trim_matches(is_space).is_empty() {
                    open.holds = Holds::Kind { part, kind: Kind::Text, text: String::new(), nil };
                    return Err(self.against(at, "", NIL_HOLDS));
                }
                if let (false, Some(place)) = (nil, parts.text) {
                    let What::Text(kind) = parts.items[place].what else { unreachable!("the part of #text") };
                    meter.walk(text.len())?;
                    let value = match kind {
                        Kind::Text => Value::String(text),
                        kind => match of_value(&text, kind) {
                            Some(value) => value,
                            None => {
                                open.holds = Holds::Kind { part, kind, text: String::new(), nil };
                                return Err(self.not_of(at, "#text", &text, kind));
                            }
                        },
                    };
                    slots[place] = Slot::One(value);
                }
                let value = match nil {
                    true => Value::Null,
                    false => self.close_doc(parts, slots),
                };
                (Some(part), value)
            }
        };
        self.open.pop();
        self.forget(declared);
        let Some(part) = part else { return Ok(()) };
        let above = match self.open.last_mut() {
            None => &mut self.top,
            Some(Open { holds: Holds::Doc(doc), .. }) => doc,
            Some(_) => return Ok(()),
        };
        let list = matches!(above.parts.items[part].what, What::Element { list: true, .. });
        match (&mut above.slots[part], list) {
            (Slot::Many(items), _) => items.push(value),
            (slot, true) => *slot = Slot::Many(vec![value]),
            (slot, false) => *slot = Slot::One(value),
        }
        Ok(())
    }

    /// Forgets the declarations after the first `before`.
    fn forget(&mut self, before: usize) {
        while self.declared.len() > before {
            let prefix = self.declared.pop().unwrap_or_default();
            if let Some(stack) = self.bound.get_mut(prefix) {
                stack.pop();
            }
        }
    }

    /// The document of the model's keys: what no part was read for is null, or
    /// `[]` for a list.
    fn close_doc(&self, parts: &Parts, slots: Vec<Slot>) -> Value {
        let mut out = Map::new();
        for (part, slot) in parts.items.iter().zip(slots) {
            let value = match slot {
                Slot::One(value) => value,
                Slot::Many(items) => Value::Array(items),
                Slot::Empty => match part.what {
                    What::Element { list: true, .. } => Value::Array(Vec::new()),
                    _ => Value::Null,
                },
            };
            out.insert(part.key.clone(), value);
        }
        Value::Object(out)
    }
}

const NIL_HOLDS: &str = "`xsi:nil` is true, and the element holds something";

/// What the text of an element or of an attribute is in that kind: a text as
/// it is; else without the white space around, null when nothing is left, and
/// `1` and `0` booleans too.
fn of_value(text: &str, kind: Kind) -> Option<Value> {
    if kind == Kind::Text {
        return Some(Value::String(text.to_string()));
    }
    match (text.trim_matches(is_space), kind) {
        ("", _) => Some(Value::Null),
        ("1", Kind::Boolean) => Some(Value::Bool(true)),
        ("0", Kind::Boolean) => Some(Value::Bool(false)),
        (text, kind) => of_kind(text, kind),
    }
}
