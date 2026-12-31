//! A tool that acts (ADR-0045): its preview, what is kept of it until a person
//! decides, the card they read, and the run they approve. An approved action
//! does nothing that its card does not list, makes its call once, and its
//! outcome says what was done and what was not.

use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Map, Value};
use vejas_connector::{trace, Envelope};

use crate::files::relative_to;
use crate::record::Shown;
use crate::review::{Change, Line, MAX_BYTES, MAX_LINES};
use crate::tool_run::{told, Checked, ToolAnswer, Told};
use crate::vjs::tape::{self, run_acting, Acting, Call, Taken};
use crate::{memory, metrics, proposals, record, vjs};

/// The lines of one fact a card shows.
const FACT_LINES: usize = 40;

/// What an action touches that is not a system of its tool: the memory of the
/// tool's flow.
pub(crate) trait World {
    fn memory(&self, unit: &str) -> Arc<dyn vjs::Memory>;
}

/// The bus this runtime is on.
struct Live;

impl World for Live {
    fn memory(&self, unit: &str) -> Arc<dyn vjs::Memory> {
        Arc::new(memory::OfApi(unit.to_string()))
    }
}

/// What the preview of a call gives.
pub(crate) enum Previewed {
    /// Nothing to send, to remember or to call: the run answers as that of a
    /// tool that reads. Also a run that failed, and one that cannot be asked.
    Answered(ToolAnswer),
    /// What a person has to approve, with the preview's hop for the record.
    Waits(Box<Asked>, metrics::Span, record::Extras),
}

/// Run the tool `name` on `args` up to the call that acts, and say what a
/// person would approve. Nothing is sent, remembered or acted. `tool_run::may_run`
/// is the caller's to ask.
pub(crate) fn preview(
    root: &Path,
    name: &str,
    about: &str,
    tool: Checked,
    args: &Value,
    incoming: Option<&trace::Context>,
) -> Previewed {
    preview_in(&Live, root, name, about, tool, args, incoming)
}

fn preview_in(
    world: &impl World,
    root: &Path,
    name: &str,
    about: &str,
    tool: Checked,
    args: &Value,
    incoming: Option<&trace::Context>,
) -> Previewed {
    let hop = trace::Hop::begin(None);
    let given = tool.given();
    let mut engine = vjs::Engine::of_action(root.to_path_buf(), tool.pkg(root), tool.snapshot.clone(), Acting::preview());
    engine.remember_in(Some(world.memory(&tool.unit)));
    let mut ran = tool.on(root, &hop, incoming, engine, |prog, engine| run_acting(prog, args, given.clone(), engine));
    let (ctx, result) = ran.out;
    let act = ran.engine.act();
    let holds = act.is_some() || !ctx.emits.is_empty() || !ctx.marks.is_empty();
    let asked = result.and_then(|()| {
        if !holds {
            return Ok(None);
        }
        let took = ran.engine.take_tape();
        let shown = shown_parts(&record::shown(), name, args, ran.engine.act(), &ctx, &took, &tool)?;
        let asked = Asked {
            id: proposals::new_id(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()),
            tool: name.to_string(),
            about: about.to_string(),
            unit: tool.unit.clone(),
            file: relative_to(root, &tool.path),
            version: tool.version.clone(),
            baseline: tool.snapshot.sha(),
            trace_id: format!("{:032x}", hop.context().trace_id),
            shown,
            input: args.clone(),
            given,
            took,
            went: ran.engine.went().unwrap_or_default(),
        };
        small_enough(&asked)?;
        Ok(Some(Box::new(asked)))
    });
    let extras = record::Extras::new().input_value(args);
    match asked {
        Ok(Some(asked)) => {
            let span = ran
                .span
                .attr("vejas.tool", metrics::Attr::Computed(name.into()))
                .attr("vejas.action", asked.id.clone());
            Previewed::Waits(asked, span, extras.steps(ran.steps))
        }
        // it answers as a tool that reads
        other => {
            let outcome = other.map(|_| ctx.response);
            let Told { text, is_error, answered, span } = told(&tool.unit, ran.span, outcome);
            let extras = extras.answer(Some(&answered)).steps(ran.steps);
            Previewed::Answered(ToolAnswer { text, is_error, span, extras })
        }
    }
}

/// Where what is shown of `value` differs from it, as a path under `at`. A
/// name the masks would change is not part of the path.
fn differs(value: &Value, shown: &Value, at: &str) -> Option<String> {
    if value == shown {
        return None;
    }
    let below = match (value, shown) {
        (Value::Object(value), Value::Object(shown)) if value.keys().eq(shown.keys()) => {
            value.iter().find_map(|(key, v)| differs(v, &shown[key], &format!("{at}.{}", name(key))))
        }
        (Value::Array(value), Value::Array(shown)) if value.len() == shown.len() => {
            value.iter().zip(shown).enumerate().find_map(|(i, (v, s))| differs(v, s, &format!("{at}[{i}]")))
        }
        _ => None,
    };
    Some(below.unwrap_or_else(|| at.to_string()))
}

/// The options of an emit as a card lists them.
fn options_shown(options: &Envelope, send: &mut Map<String, Value>) {
    if let Some(key) = &options.key {
        send.insert("key".into(), key.clone().into());
    }
    if !options.headers.is_empty() {
        let headers: Map<String, Value> = options.headers.iter().map(|(n, v)| (n.clone(), v.clone().into())).collect();
        send.insert("headers".into(), headers.into());
    }
    if let Some(time) = options.time {
        send.insert("time".into(), time.into());
    }
}

/// The window of a `remember`, as it is written.
fn window(window: std::time::Duration) -> String {
    let secs = window.as_secs();
    let (unit, each) = [("d", 86_400), ("h", 3600), ("m", 60)].into_iter().find(|(_, each)| secs % each == 0).unwrap_or(("s", 1));
    format!("{}{unit}", secs / each)
}

/// The parts of the card of a preview, masked. Refused when an effect holds
/// what the masks would change, or when the card is too big to read.
fn shown_parts(
    masks: &Shown,
    tool: &str,
    args: &Value,
    act: Option<&Call>,
    ctx: &vjs::Ctx,
    took: &[Taken],
    checked: &Checked,
) -> Result<Value, String> {
    let what = match act {
        Some(call) => format!("{tool}: {}", call.service),
        None => tool.to_string(),
    };
    let hidden = |path: String| {
        format!(
            "{what} cannot be asked: {path} is a value that the card hides, and a person cannot approve what \
             they cannot read. Put a secret in the settings of the service"
        )
    };
    let readable = |value: &Value, at: &str| match differs(value, &masks.json(value), at) {
        Some(path) => Err(hidden(path)),
        None => Ok(()),
    };
    let calls = match act {
        Some(call) => {
            let args = Value::Object(call.args.clone());
            readable(&args, "args")?;
            json!({"service": call.service, "args": args})
        }
        None => Value::Null,
    };
    let mut options = ctx.options.iter().peekable();
    let mut sends = Vec::new();
    for (n, (subject, payload)) in ctx.emits.iter().enumerate() {
        if masks.name(subject) != *subject {
            return Err(hidden(format!("sends[{n}].subject")));
        }
        readable(payload, &format!("sends[{n}].payload"))?;
        let mut send = Map::new();
        if let Some((_, own)) = options.next_if(|(i, _)| *i == n) {
            options_shown(own, &mut send);
        }
        readable(&Value::Object(send.clone()), &format!("sends[{n}]"))?;
        send.insert("subject".into(), subject.clone().into());
        send.insert("payload".into(), payload.clone());
        sends.push(Value::Object(send));
    }
    let mut remembers = Vec::new();
    for (n, (key, for_)) in ctx.marks.iter().enumerate() {
        if masks.text(key, false) != *key {
            return Err(hidden(format!("remembers[{n}].key")));
        }
        remembers.push(json!({"key": key, "for": window(*for_)}));
    }
    let mut taken = tape::to_json(took);
    for took in taken.as_array_mut().into_iter().flatten() {
        if let Some(entry) = took.as_object_mut() {
            if let Some(answer) = entry.remove("ok") {
                entry.insert("answer".into(), answer);
            }
            // the card says what failed, not how the run takes it
            if let Some(failure) = entry.get_mut("failed") {
                *failure = masks.error(failure["error"].as_str().unwrap_or_default()).into();
            }
            // each part by itself, so that one value taken out whole leaves
            // the others to read
            entry.values_mut().for_each(|part| *part = masks.json(part));
        }
    }
    let files = checked.snapshot.hashes();
    let files: Vec<Value> = files.into_iter().map(|(path, sha256)| json!({"path": path, "sha256": sha256})).collect();
    let shown = json!({
        "calls": calls, "sends": sends, "remembers": remembers,
        "input": masks.json(args), "took": taken, "files": files,
    });
    Ok(shown)
}

/// Whether `asked` can be kept, and its card read before it is approved.
fn small_enough(asked: &Asked) -> Result<(), String> {
    let kept = asked.json().to_string().len();
    let tool = &asked.tool;
    if kept > proposals::RECORD_MAX {
        return Err(format!(
            "{tool} read {} KiB, too much to keep until a person decides ({} KiB at most)",
            kept.div_ceil(1024),
            proposals::RECORD_MAX / 1024
        ));
    }
    let card = card(tool, &asked.shown);
    let lines = card.lines.len();
    if lines > MAX_LINES || card.text("action", tool).len() > MAX_BYTES {
        return Err(format!(
            "{tool} is too big to read before approving it ({lines} lines): {MAX_LINES} lines and {} KiB at most",
            MAX_BYTES / 1024
        ));
    }
    Ok(())
}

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
