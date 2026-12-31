//! A tool that acts (ADR-0045): its preview, what is kept of it until a person
//! decides, the card they read, and the run they approve. An approved action
//! does nothing that its card does not list, makes its call once, and its
//! outcome says what was done and what was not.

use serde_json::{json, Map, Value};

use crate::review::{Change, Line};
use crate::vjs::tape::{self, Taken};

/// The lines of one fact a card shows.
const FACT_LINES: usize = 40;

/// What is kept of a preview until a person decides.
pub(crate) struct Asked {
    pub(crate) id: String,
    pub(crate) tool: String,
    pub(crate) about: String,
    pub(crate) unit: String,
    /// The tool's file, from the project's root.
    pub(crate) file: String,
    pub(crate) version: String,
    /// `Snapshot::sha` of the files the preview ran: the action runs these.
    pub(crate) baseline: String,
    /// The preview's.
    pub(crate) trace_id: String,
    /// The card's parts, masked. What is an effect is here as it is: an
    /// effect that the masks would change is never asked.
    pub(crate) shown: Value,
    // What follows is as the run takes it, unmasked.
    pub(crate) input: Value,
    pub(crate) given: Map<String, Value>,
    pub(crate) took: Vec<Taken>,
    pub(crate) went: String,
}

impl Asked {
    pub(crate) fn json(&self) -> Value {
        json!({
            "id": self.id, "tool": self.tool, "about": self.about, "unit": self.unit, "file": self.file,
            "version": self.version, "baseline": self.baseline, "trace_id": self.trace_id, "shown": self.shown,
            "raw": {"input": self.input, "given": self.given, "took": tape::to_json(&self.took), "went": self.went},
        })
    }

    /// `json`, read back: a record that lacks a part is refused with its name.
    pub(crate) fn read(doc: &Value) -> Result<Asked, String> {
        fn part<'a>(doc: &'a Value, name: &str, fits: fn(&Value) -> bool) -> Result<&'a Value, String> {
            let found = doc.get(name).filter(|v| fits(v));
            found.ok_or_else(|| format!("the record of this action lacks {name}"))
        }
        let text = |doc: &Value, name: &str| Ok::<_, String>(part(doc, name, Value::is_string)?.as_str().unwrap_or_default().to_string());
        let shown = part(doc, "shown", Value::is_object)?;
        for name in ["sends", "remembers", "took", "files"] {
            part(shown, name, Value::is_array)?;
        }
        part(shown, "calls", |v| v.is_null() || v.is_object())?;
        part(shown, "input", |_| true)?;
        let raw = part(doc, "raw", Value::is_object)?;
        Ok(Asked {
            id: text(doc, "id")?,
            tool: text(doc, "tool")?,
            about: text(doc, "about")?,
            unit: text(doc, "unit")?,
            file: text(doc, "file")?,
            version: text(doc, "version")?,
            baseline: text(doc, "baseline")?,
            trace_id: text(doc, "trace_id")?,
            shown: shown.clone(),
            input: part(raw, "input", |_| true)?.clone(),
            given: part(raw, "given", Value::is_object)?.as_object().cloned().unwrap_or_default(),
            took: tape::from_json(part(raw, "took", Value::is_array)?)?,
            went: text(raw, "went")?,
        })
    }
}

/// A name in the head of a part of a card: as it is when it is plain, else as
/// JSON writes a text, so that it cannot pass for more than a name.
fn name(name: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_.:/#*>-".contains(c);
    match !name.is_empty() && name.chars().all(plain) {
        true => name.to_string(),
        false => quoted(name),
    }
}

fn quoted(text: &str) -> String {
    Value::from(text).to_string()
}

/// The lines of a card as they are put.
#[derive(Default)]
struct Card(Vec<Line>);

impl Card {
    fn line(&mut self, op: char, text: String) {
        self.0.push(Line { op, parts: vec![Some(text)] });
    }

    fn head(&mut self, text: String) {
        self.line('@', text);
    }

    /// A line of an effect for each line of `value`: all of them.
    fn effect(&mut self, value: &Value) {
        for line in format!("{value:#}").lines() {
            self.line('+', line.to_string());
        }
    }

    /// A line of a fact for each line of `value`, the first `FACT_LINES`.
    fn fact(&mut self, value: &Value) {
        let text = format!("{value:#}");
        let mut lines = text.lines();
        for line in lines.by_ref().take(FACT_LINES) {
            self.line(' ', line.to_string());
        }
        self.more(lines.count());
    }

    fn more(&mut self, lines: usize) {
        if lines > 0 {
            self.line(' ', format!("… {lines} more lines, in the trace of this run"));
        }
    }
}

/// The card of `tool`, from the parts kept of its preview: what approving
/// does, whole, then what the preview went by.
pub(crate) fn card(tool: &str, shown: &Value) -> Change {
    let mut card = Card::default();
    let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
    let list = |part: &str| shown[part].as_array().map(Vec::as_slice).unwrap_or_default();
    let call = shown["calls"]["service"].as_str();
    if let Some(service) = call {
        card.head(format!("calls {}, with", name(service)));
        card.effect(&shown["calls"]["args"]);
    }
    let then = if call.is_some() { "then " } else { "" };
    for send in list("sends") {
        let mut head = format!("{then}sends {}", name(&text(&send["subject"])));
        if let Some(key) = send["key"].as_str() {
            head += &format!(", with key {}", quoted(key));
        }
        if let Some(headers) = send.get("headers") {
            head += &format!(", with headers {headers}");
        }
        if let Some(time) = send.get("time") {
            head += &format!(", with time {time}");
        }
        card.head(head);
        card.effect(&send["payload"]);
    }
    for mark in list("remembers") {
        card.head(format!("{then}remembers {} for {}", quoted(&text(&mark["key"])), name(&text(&mark["for"]))));
    }
    if let Some(service) = call {
        card.head(format!("after {} it reads and answers: it sends and remembers nothing more", name(service)));
    }
    card.head("the agent gave".into());
    card.fact(&shown["input"]);
    for took in list("took") {
        if let Some(key) = took["seen"].as_str() {
            let held = if took["held"] == Value::Bool(true) { "yes" } else { "no" };
            card.head(format!("it asked seen {}: {held}", quoted(key)));
            continue;
        }
        let at = took["at"].as_u64().unwrap_or_default() % 86_400;
        let (service, h, m, s) = (name(&text(&took["service"])), at / 3600, at / 60 % 60, at % 60);
        card.head(format!("it read {service}, at {h:02}:{m:02}:{s:02} UTC, with"));
        card.fact(&took["args"]);
        match took.get("answer") {
            Some(answer) => {
                card.head("it was answered".into());
                card.fact(answer);
            }
            None => {
                card.head("it failed".into());
                card.fact(&took["failed"]);
            }
        }
    }
    card.head("files".into());
    let files = list("files");
    for file in files.iter().take(FACT_LINES) {
        card.line(' ', format!("{} {}", name(&text(&file["path"])), text(&file["sha256"])));
    }
    card.more(files.len().saturating_sub(FACT_LINES));
    Change { lines: card.0 }
}

#[cfg(test)]
mod tests;
