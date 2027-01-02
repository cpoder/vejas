//! A tool that acts (ADR-0045): its preview, what is kept of it until a person
//! decides, the card they read, and the run they approve. An approved action
//! does nothing that its card does not list, makes its call once, and its
//! outcome says what was done and what was not.

use std::cell::{Cell, OnceCell, RefCell};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Map, Value};
use vejas_connector::{bus::Refused, trace, Envelope};

use crate::api::{publish_each, send_then_remember, Marks, Unsent};
use crate::connectors::answer::{reads_the_same, Failure};
use crate::events::record_trace;
use crate::files::relative_to;
use crate::record::Shown;
use crate::review::{Change, Line, MAX_BYTES, MAX_LINES};
use crate::tool_run::{told, Checked, ToolAnswer, Told};
use crate::vjs::tape::{self, run_acting, Acting, Call, Taken};
use crate::{memory, metrics, proposals, record, vjs};

pub(crate) mod door;
pub(crate) mod queue;

/// Where what a card cuts is read whole.
const WHOLE: &str = "read the proposal by its id (GET /proposals/{id})";
/// The lines of one fact a card shows, and the characters of one of them.
const FACT_LINES: usize = 40;
const LINE_KEPT: usize = 200;
/// The most bytes of the first line of the text an approval names, `action
/// <tool>`: a tool's name is 64 bytes at most.
const HEADER: usize = 72;
/// The most bytes of an answer an outcome keeps: the trace record has more.
const ANSWER_KEPT: usize = 16 * 1024;
/// How long the messages of an action are published again, and its marks
/// written again, when the bus does not confirm them.
const SEND_FOR: Duration = Duration::from_secs(30);

/// What an action touches that is not a system of its tool: the memory of the
/// tool's flow, and the bus its messages leave on.
pub(crate) trait World {
    type Marks: Marks;
    /// What a run reads `seen` from.
    fn memory(&self, unit: &str) -> Arc<dyn vjs::Memory>;
    /// Where the marks of a run are written.
    fn marks(&self, unit: &str) -> Result<Arc<Self::Marks>, String>;
    /// The messages of `ctx` at `places`, each with the id `<id>:<n>`: those
    /// refused, by their place.
    fn publish(&self, ctx: &vjs::Ctx, carried: &trace::Context, id: &str, places: &[usize]) -> Result<Vec<Refused>, Unsent>;
    fn wait(&self, time: Duration);
    /// The hop of an action's run, for the trace record.
    fn keep(&self, unit: &str, span: metrics::Span, extras: record::Extras) {
        if let Err(why) = record::keep(span, extras) {
            eprintln!("[vejas] {unit}: the trace record did not take the action's run ({why})");
        }
    }
}

/// The bus this runtime is on.
struct Live;

impl World for Live {
    type Marks = memory::Bucket;
    fn memory(&self, unit: &str) -> Arc<dyn vjs::Memory> {
        Arc::new(memory::OfApi(unit.to_string()))
    }
    fn marks(&self, unit: &str) -> Result<Arc<memory::Bucket>, String> {
        memory::of_api(unit)
    }
    fn publish(&self, ctx: &vjs::Ctx, carried: &trace::Context, id: &str, places: &[usize]) -> Result<Vec<Refused>, Unsent> {
        publish_each(ctx, carried, Some(id), places)
    }
    fn wait(&self, time: Duration) {
        std::thread::sleep(time)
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
    // before the run, which both the preview and the action are given: a
    // service can send the id for its system to know the call by
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let id = proposals::new_id(now.as_secs());
    let came = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
    let received = i64::try_from(came).ok();
    let given = tool.given(Some(&json!({"id": id, "time": came})));
    let mut engine = vjs::Engine::of_action(root.to_path_buf(), tool.pkg(root), tool.snapshot.clone(), Acting::preview());
    // the instant of `envelope.time`, which the record keeps for the run that
    // acts
    engine.arrived(received);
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
        let act = ran.engine.act().zip(ran.engine.act_written());
        let shown = shown_parts(&record::shown(), name, args, act, &ctx, &took, &tool)?;
        let asked = Asked {
            id: id.clone(),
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
            received,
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
/// name the masks would change is not part of the path. A text that is JSON
/// and that the masks wrote anew is the same.
fn differs(value: &Value, shown: &Value, at: &str) -> Option<String> {
    if reads_the_same(value, shown) {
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

/// The messages a run holds, each as a card lists it.
fn sends(ctx: &vjs::Ctx) -> Vec<Value> {
    let mut options = ctx.options.iter().peekable();
    let send = |(n, (subject, payload)): (usize, &(String, Value))| {
        let mut send = Map::new();
        if let Some((_, own)) = options.next_if(|(i, _)| *i == n) {
            options_shown(own, &mut send);
        }
        send.insert("subject".into(), subject.clone().into());
        send.insert("payload".into(), payload.clone());
        Value::Object(send)
    };
    ctx.emits.iter().enumerate().map(send).collect()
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

/// What a run remembers, each key as a card lists it.
fn remembers(marks: &[(String, Duration)]) -> Vec<Value> {
    marks.iter().map(|(key, for_)| json!({"key": key, "for": window(*for_)})).collect()
}

/// Where on the card each of `held` is: `listed` in its order, of which a
/// `catch` may have dropped some. None when one of them is not there.
fn places(held: &[Value], listed: &Value) -> Option<Vec<usize>> {
    let mut listed = listed.as_array()?.iter().enumerate();
    held.iter().map(|one| listed.find(|(_, on)| *on == one).map(|(n, _)| n)).collect()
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
    act: Option<(&Call, &str)>,
    ctx: &vjs::Ctx,
    took: &[Taken],
    checked: &Checked,
) -> Result<Value, String> {
    let what = match act {
        Some((_, written)) => format!("{tool}: {written}"),
        None => tool.to_string(),
    };
    let hidden = |path: String| {
        format!(
            "{what} cannot be asked: {path} is not shown as it is, being masked or nested too deep, and a person \
             cannot approve what they cannot read. A secret goes in the settings of the service"
        )
    };
    let readable = |value: &Value, at: &str| match differs(value, &masks.json(value), at) {
        Some(path) => Err(hidden(path)),
        None => Ok(()),
    };
    let calls = match act {
        Some((call, _)) => {
            let args = Value::Object(call.args.clone());
            readable(&args, "args")?;
            json!({"service": call.service, "args": args})
        }
        None => Value::Null,
    };
    for (n, (subject, payload)) in ctx.emits.iter().enumerate() {
        if masks.name(subject) != *subject {
            return Err(hidden(format!("sends[{n}].subject")));
        }
        readable(payload, &format!("sends[{n}].payload"))?;
    }
    for (n, own) in &ctx.options {
        let mut options = Map::new();
        options_shown(own, &mut options);
        readable(&Value::Object(options), &format!("sends[{n}]"))?;
    }
    for (n, (key, _)) in ctx.marks.iter().enumerate() {
        if masks.text(key, false) != *key {
            return Err(hidden(format!("remembers[{n}].key")));
        }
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
        "calls": calls, "sends": sends(ctx), "remembers": remembers(&ctx.marks),
        "input": masks.json(args), "took": taken, "files": files,
    });
    Ok(shown)
}

/// Whether `asked` can be kept, and its card read before it is approved.
fn small_enough(asked: &Asked) -> Result<(), String> {
    let text = asked.json().to_string();
    let (kept, most, tool) = (text.len().div_ceil(1024), proposals::RECORD_MAX / 1024, &asked.tool);
    if text.len() > proposals::RECORD_MAX {
        return Err(format!(
            "{tool} takes {kept} KiB to keep until a person decides, {most} KiB at most: what it read is kept twice, as it came and \
             masked, so it may read some {} KiB",
            most / 20 * 10
        ));
    }
    // JSON is read back to 128 levels, those of the record among them
    if serde_json::from_str(&text).ok().and_then(|doc| Asked::read(&doc).ok()).is_none() {
        return Err(format!("{tool} read an answer nested too deep to keep until a person decides"));
    }
    let card = card(&asked.shown);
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
    /// When the call came, in milliseconds since 1970.
    pub(crate) received: Option<i64>,
}

impl Asked {
    pub(crate) fn json(&self) -> Value {
        json!({
            "id": self.id, "tool": self.tool, "about": self.about, "unit": self.unit, "file": self.file,
            "version": self.version, "baseline": self.baseline, "trace_id": self.trace_id, "shown": self.shown,
            "raw": {"input": self.input, "given": self.given, "took": tape::to_json(&self.took), "went": self.went, "received": self.received},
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
            // a record that an older version wrote has none, and its tool
            // could not call `received()`
            received: raw["received"].as_i64(),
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
        // a space after the `@`, as in a change's
        self.line('@', format!(" {text}"));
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
            let s = if lines == 1 { "" } else { "s" };
            self.line(' ', format!("… {lines} more line{s}: {WHOLE}"));
        }
    }

    /// The bytes these lines add to the card's text.
    fn bytes(&self) -> usize {
        let text = |line: &Line| line.parts.iter().flatten().map(String::len).sum::<usize>();
        self.0.iter().map(|line| 2 + text(line)).sum()
    }

    /// The facts, in order, while the card stays inside its bounds with room
    /// for the line that says how many are left out.
    fn facts(&mut self, mut facts: Vec<Card>) {
        facts.iter_mut().flat_map(|fact| &mut fact.0).flat_map(|line| &mut line.parts).flatten().for_each(cut_line);
        let left_out = |parts: usize| {
            let mut last = Card::default();
            let s = if parts == 1 { "" } else { "s" };
            last.head(format!("and {parts} more part{s} of what it read: {WHOLE}"));
            last
        };
        let (mut bytes, total) = (self.bytes(), facts.len());
        for (n, fact) in facts.into_iter().enumerate() {
            let after = total - n - 1;
            let room = if after > 0 { left_out(after) } else { Card::default() };
            let too_long = self.0.len() + fact.0.len() + room.0.len() > MAX_LINES;
            if too_long || bytes + fact.bytes() + room.bytes() > MAX_BYTES - HEADER {
                self.0.extend(left_out(total - n).0);
                return;
            }
            bytes += fact.bytes();
            self.0.extend(fact.0);
        }
    }
}

/// A line of a fact up to `LINE_KEPT` characters, and how many more it had.
fn cut_line(text: &mut String) {
    if let Some((end, _)) = text.char_indices().nth(LINE_KEPT) {
        let more = text[end..].chars().count();
        text.truncate(end);
        *text += &format!(" … {more} more characters");
    }
}

/// What the preview went by, each part of it: its files, what the agent gave,
/// and each thing it took from outside.
fn facts(shown: &Value) -> Vec<Card> {
    let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
    let list = |part: &str| shown[part].as_array().map(Vec::as_slice).unwrap_or_default();
    let mut files = Card::default();
    files.head("files".into());
    for file in list("files").iter().take(FACT_LINES) {
        files.line(' ', format!("{} {}", name(&text(&file["path"])), text(&file["sha256"])));
    }
    files.more(list("files").len().saturating_sub(FACT_LINES));
    let mut input = Card::default();
    input.head("the agent gave".into());
    input.fact(&shown["input"]);
    let mut facts = vec![files, input];
    for took in list("took") {
        let mut card = Card::default();
        if let Some(key) = took["seen"].as_str() {
            let held = if took["held"] == Value::Bool(true) { "yes" } else { "no" };
            card.head(format!("it asked seen {}: {held}", quoted(key)));
        } else {
            let at = vejas_connector::clock::iso8601_utc(took["at"].as_u64().unwrap_or_default());
            let at = at.trim_end_matches('Z').replace('T', " ");
            card.head(format!("it read {}, at {at} UTC, with", name(&text(&took["service"]))));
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
        facts.push(card);
    }
    facts
}

/// The card of an action, from the parts kept of its preview: what approving
/// does, whole, then what the preview went by, as far as there is room.
pub(crate) fn card(shown: &Value) -> Change {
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
    card.facts(facts(shown));
    Change { lines: card.0 }
}

/// What became of the call that a card lists.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Went {
    /// The system answered, with a status that the service takes.
    Accepted,
    /// The system answered a 4xx that the service does not take, or a database
    /// refused: the call was not made.
    Refused,
    /// The system answered another status that the service does not take, which
    /// does not say whether the call was made.
    Unclear,
    /// The request left and no answer came: whether the call was made is not
    /// known.
    NoAnswer,
    /// No request left.
    NotSent,
}

pub(crate) struct Called {
    pub(crate) service: String,
    pub(crate) went: Went,
    /// The status that the system answered.
    pub(crate) status: Option<u16>,
    pub(crate) error: Option<String>,
}

impl Called {
    /// The call that the card `shown` lists, by what it `gave` the run that
    /// made it.
    fn of(shown: &Value, gave: Option<&Result<Option<u16>, Failure>>) -> Option<Called> {
        let service = shown["calls"]["service"].as_str()?.to_string();
        let (went, status, error) = match gave {
            None => (Went::NotSent, None, None),
            Some(Ok(status)) => (Went::Accepted, *status, None),
            Some(Err(failure)) => {
                let went = match failure.status {
                    // a 4xx alone says no: a gateway's 502 may follow a call
                    // that was made
                    Some(400..=499) => Went::Refused,
                    Some(_) => Went::Unclear,
                    // a database answers a refusal with its code
                    None if failure.code.is_some() && !failure.left => Went::Refused,
                    None if failure.left => Went::NoAnswer,
                    None => Went::NotSent,
                };
                (went, failure.status, Some(failure.error.clone()))
            }
        };
        Some(Called { service, went, status, error })
    }

    fn json(&self) -> Value {
        let went = match self.went {
            Went::Accepted => "accepted",
            Went::Refused => "refused",
            Went::Unclear => "unclear",
            Went::NoAnswer => "no answer",
            Went::NotSent => "not sent",
        };
        json!({"service": self.service, "went": went, "status": self.status, "error": self.error})
    }
}

/// What became of an approved action.
pub(crate) struct Outcome {
    /// None when the card lists no call.
    pub(crate) call: Option<Called>,
    /// The status and the body that the tool answered, masked and cut; None
    /// when its run failed.
    pub(crate) answered: Option<(u16, String)>,
    /// Why the run failed, or else why a message or a mark did not get there.
    pub(crate) error: Option<String>,
    /// The subjects of the card's messages: those the bus stored, those that
    /// did not leave, and those published that it did not confirm.
    pub(crate) sent: Vec<String>,
    pub(crate) not_sent: Vec<String>,
    pub(crate) unconfirmed: Vec<String>,
    /// The keys of the card: those that are marked, and those that are not
    /// known to be.
    pub(crate) remembered: Vec<String>,
    pub(crate) not_remembered: Vec<String>,
    /// The action's run; None when nothing ran.
    pub(crate) trace_id: Option<String>,
}

impl Outcome {
    /// Nothing ran, and `why`: what the card lists is not made.
    fn unrun(shown: &Value, why: &str) -> Outcome {
        let [sent, not_sent, unconfirmed] = sent_and_not(shown, &[], &[]);
        let [remembered, not_remembered] = marked_and_not(shown, &[]);
        let (call, answered, trace_id) = (Called::of(shown, None), None, None);
        let error = Some(why.to_string());
        Outcome { call, answered, error, sent, not_sent, unconfirmed, remembered, not_remembered, trace_id }
    }

    /// `done`: all that the card lists is made, and the tool answered under
    /// 400. `unknown`: whether its call was made is not known. `failed`: all
    /// else.
    pub(crate) fn status(&self) -> &'static str {
        let made = self.not_sent.is_empty() && self.unconfirmed.is_empty() && self.not_remembered.is_empty();
        let fine = self.answered.as_ref().is_some_and(|(status, _)| *status < 400);
        match self.call.as_ref().map(|call| call.went) {
            Some(Went::NoAnswer | Went::Unclear) => "unknown",
            None | Some(Went::Accepted) if made && fine => "done",
            _ => "failed",
        }
    }

    pub(crate) fn json(&self) -> Value {
        json!({
            "status": self.status(),
            "call": self.call.as_ref().map(Called::json),
            "answered": self.answered.as_ref().map(|(status, body)| json!({"status": status, "body": body})),
            "error": self.error,
            "sent": self.sent,
            "not_sent": self.not_sent,
            "unconfirmed": self.unconfirmed,
            "remembered": self.remembered,
            "not_remembered": self.not_remembered,
            "trace_id": self.trace_id,
        })
    }
}

/// The places on the card of the messages that a run holds, and those of its
/// keys to remember. When one of them is not there, what is wrong: the run then
/// sends and remembers nothing.
fn on_card(shown: &Value, ctx: &vjs::Ctx) -> Result<[Vec<usize>; 2], String> {
    let not_there = |what: &str| format!("the run held a {what} that its card does not list: nothing was sent");
    let messages = places(&sends(ctx), &shown["sends"]).ok_or_else(|| not_there("message"))?;
    let keys = places(&remembers(&ctx.marks), &shown["remembers"]).ok_or_else(|| not_there("key to remember"))?;
    Ok([messages, keys])
}

/// Where a message of an action's run got.
#[derive(Clone, Copy, PartialEq)]
enum Got {
    /// It was not published, or it was refused.
    Nowhere,
    /// Published, and the bus did not say: it may be there.
    Unsaid,
    Stored,
}

/// The subjects of the card's messages, by where they got: stored, nowhere,
/// unsaid. The run holds those at `held` (`on_card`), and `got` says where each
/// of them did.
fn sent_and_not(shown: &Value, held: &[usize], got: &[Got]) -> [Vec<String>; 3] {
    let mut held = held.iter().zip(got).peekable();
    let [mut sent, mut not_sent, mut unconfirmed] = <[Vec<String>; 3]>::default();
    for (n, send) in shown["sends"].as_array().into_iter().flatten().enumerate() {
        let list = match held.next_if(|(at, _)| **at == n) {
            Some((_, Got::Stored)) => &mut sent,
            Some((_, Got::Unsaid)) => &mut unconfirmed,
            _ => &mut not_sent,
        };
        list.push(send["subject"].as_str().unwrap_or_default().to_string());
    }
    [sent, not_sent, unconfirmed]
}

/// The keys that a card lists: those marked, at the places `marked`, and the
/// others. A `catch` drops those of its `try`, as it does messages.
fn marked_and_not(shown: &Value, marked: &[usize]) -> [Vec<String>; 2] {
    let [mut remembered, mut not_remembered] = <[Vec<String>; 2]>::default();
    for (n, mark) in shown["remembers"].as_array().into_iter().flatten().enumerate() {
        let list = if marked.contains(&n) { &mut remembered } else { &mut not_remembered };
        list.push(mark["key"].as_str().unwrap_or_default().to_string());
    }
    [remembered, not_remembered]
}

/// The tries of what an action sends and remembers: nobody makes an action
/// again, so what the bus does not confirm is tried again after 1, 2, 4… s,
/// for `SEND_FOR` in all.
struct Tries {
    started: Instant,
    waited: Duration,
    next: Duration,
}

impl Tries {
    const FIRST: Duration = Duration::from_secs(1);

    fn begin() -> Tries {
        Tries { started: Instant::now(), waited: Duration::ZERO, next: Tries::FIRST }
    }

    /// Wait for the next try. False when no time is left for one.
    fn again(&mut self, world: &impl World) -> bool {
        let left = SEND_FOR.saturating_sub(self.waited.max(self.started.elapsed()));
        if left.is_zero() {
            return false;
        }
        let pause = self.next.min(left);
        world.wait(pause);
        self.waited += pause;
        self.next *= 2;
        true
    }
}

/// The memory of an action's flow, as its run marks it: each key by itself, in
/// order, and again as long as `tries` has time. Written twice, a mark is the
/// same.
struct Memory<'a, W: World> {
    world: &'a W,
    unit: &'a str,
    tries: &'a RefCell<Tries>,
    /// Its bucket, once the bus gave it.
    bucket: OnceCell<Arc<W::Marks>>,
    /// How many of the marks are written: the first ones.
    written: Cell<usize>,
}

impl<W: World> Memory<'_, W> {
    fn bucket(&self) -> Result<&W::Marks, String> {
        if self.bucket.get().is_none() {
            let _ = self.bucket.set(self.world.marks(self.unit)?);
        }
        self.bucket.get().map(|bucket| &**bucket).ok_or_else(|| "no bucket".into())
    }
}

impl<W: World> Marks for Memory<'_, W> {
    fn hold(&self, marks: &[(String, Duration)]) {
        // one that does not open yet is opened as the marks are written
        if let Ok(bucket) = self.bucket() {
            bucket.hold(marks);
        }
    }
    fn write(&self, marks: &[(String, Duration)]) -> Result<(), String> {
        self.tries.borrow_mut().next = Tries::FIRST;
        while let Some(mark) = marks.get(self.written.get()) {
            match self.bucket().and_then(|bucket| bucket.write(std::slice::from_ref(mark))) {
                Ok(()) => self.written.set(self.written.get() + 1),
                Err(why) if !self.tries.borrow_mut().again(self.world) => return Err(why),
                Err(_) => {}
            }
        }
        Ok(())
    }
    fn release(&self, marks: &[(String, Duration)]) {
        if let Some(bucket) = self.bucket.get() {
            bucket.release(marks);
        }
    }
}

/// Publish the messages of an action, and say where each got and why they are
/// not all stored. Those not known to be stored are published again with the
/// same ids, which the stream keeps once, as long as `tries` has time; not one
/// that no later try can store.
fn publish(world: &impl World, ctx: &vjs::Ctx, carried: &trace::Context, id: &str, tries: &RefCell<Tries>) -> (Vec<Got>, Option<String>) {
    let mut got = vec![Got::Nowhere; ctx.emits.len()];
    let mut pending: Vec<usize> = (0..got.len()).collect();
    let (mut for_good, mut for_now) = (None, None);
    while !pending.is_empty() {
        match world.publish(ctx, carried, id, &pending) {
            Ok(refused) => {
                for &n in pending.iter().filter(|&&n| refused.iter().all(|r| r.index != n)) {
                    got[n] = Got::Stored;
                }
                pending.clear();
                for r in refused {
                    let said = format!("publish {}: {}", r.subject, r.error);
                    if r.lasting {
                        for_good.get_or_insert(format!("{said}, which no later try changes"));
                    } else {
                        pending.push(r.index);
                        for_now = Some(said);
                    }
                }
            }
            Err(unsent) => {
                pending.iter().for_each(|&n| got[n] = Got::Unsaid);
                for_now = Some(unsent.error().to_string());
            }
        }
        if pending.is_empty() || !tries.borrow_mut().again(world) {
            break;
        }
    }
    let all = got.iter().all(|got| *got == Got::Stored);
    (got, for_good.or(for_now).filter(|_| !all))
}

/// `text` up to `ANSWER_KEPT` bytes.
fn cut(mut text: String) -> String {
    if text.len() > ANSWER_KEPT {
        let end = (0..=ANSWER_KEPT).rev().find(|&i| text.is_char_boundary(i)).unwrap_or(0);
        text.truncate(end);
        text.push('…');
    }
    text
}

/// Run the action that was approved: the files of its preview, as its preview
/// went, the call that acts once, then its messages and its marks.
/// `tool_run::may_run` is the caller's to ask.
fn perform_in(world: &impl World, root: &Path, tool: Checked, asked: &Asked) -> Outcome {
    if tool.snapshot.sha() != asked.baseline {
        return Outcome::unrun(&asked.shown, "the files of the tool, or a value of its environment, changed since this was asked: nothing was made");
    }
    let started = Instant::now();
    let hop = trace::Hop::begin(None);
    let acting = Acting::action(asked.took.clone(), asked.went.clone());
    let mut engine = vjs::Engine::of_action(root.to_path_buf(), tool.pkg(root), tool.snapshot.clone(), acting);
    // when the call came, as its preview had it: never the moment of the
    // approval
    engine.arrived(asked.received);
    engine.remember_in(Some(world.memory(&tool.unit)));
    let ran = tool.on(root, &hop, None, engine, |prog, engine| run_acting(prog, &asked.input, asked.given.clone(), engine));
    let (ctx, result) = ran.out;
    let call = Called::of(&asked.shown, ran.engine.gave());

    // a run that failed sends and remembers nothing, nor one that holds what
    // its card does not list
    let result = result.and_then(|()| on_card(&asked.shown, &ctx));
    let marks: &[(String, Duration)] = if result.is_ok() { &ctx.marks } else { &[] };
    let mut got = Vec::new();
    let tries = RefCell::new(Tries::begin());
    let memory = Memory { world, unit: &tool.unit, tries: &tries, bucket: OnceCell::new(), written: Cell::new(0) };
    let (unsent, unmarked) = send_then_remember(marks, || Ok(&memory), &[], || {
        result.as_ref().ok()?;
        let (reached, why) = publish(world, &ctx, &hop.context(), &asked.id, &tries);
        got = reached;
        why.map(Unsent::Unconfirmed)
    });
    let ran_well = result.is_ok();
    let left = ran_well && unsent.is_none();
    let [messages, keys] = result.as_ref().ok().cloned().unwrap_or_default();
    let [sent, not_sent, unconfirmed] = sent_and_not(&asked.shown, &messages, &got);
    let written = memory.written.get();
    let [remembered, not_remembered] = marked_and_not(&asked.shown, &keys[..written]);

    let unit = &tool.unit;
    let subjects: Vec<String> = if ran_well { ctx.emits.iter().map(|(s, _)| s.clone()).collect() } else { Vec::new() };
    let status = ran_well.then(|| ctx.response.as_ref().map_or(200, |(status, ..)| *status));
    // what failed, said to who runs the flow
    let failure = result.as_ref().err().cloned().or_else(|| unsent.as_ref().map(|u| u.error().to_string()));
    metrics::observe(unit, left, if left { ctx.emits.len() as u64 } else { 0 }, started.elapsed().as_secs_f64());
    let subject = format!("action {}", asked.tool);
    record_trace(unit, &subject, left, failure.clone(), subjects.clone(), String::new(), None, Some(&hop), None);

    let span = ran
        .span
        .attr("vejas.tool", metrics::Attr::Computed(asked.tool.clone().into()))
        .attr("vejas.action", asked.id.clone())
        // the preview's, so that a search for it finds the action too
        .attr("vejas.caller.trace_id", asked.trace_id.clone());
    let Told { text, answered, mut span, .. } = told(unit, span, result.map(|_| ctx.response));
    if let Some(unsent) = &unsent {
        eprintln!("[vejas] {unit}: {}", unsent.error());
        span = span.failed(unsent.error().to_string());
    }
    if let Some(why) = &unmarked {
        eprintln!("[vejas] {unit}: remember: {why}");
        span = span.attr("vejas.remember.error", why.clone());
    }
    let options = (!ctx.options.is_empty()).then(|| record::EmitOptions {
        unit: None,
        ids: None,
        numbers: Vec::new(),
        hashes: Vec::new(),
        duplicates: Vec::new(),
        count: ctx.emits.len(),
        options: ctx.options,
    });
    let extras = record::Extras::new()
        .emits(subjects)
        .input_value(&asked.input)
        .answer(Some(&answered))
        .steps(ran.steps)
        .options(options);
    world.keep(unit, span, extras);

    let marks_tried = written > 0 || unmarked.is_some();
    let why = failure.or(unmarked.map(|why| format!("remember: {why}")));
    let mut error = why.map(|why| record::shown().error(&why));
    if error.is_none() && !(not_sent.is_empty() && not_remembered.is_empty()) {
        error = Some("a catch of the run dropped what its try sent and remembered".into());
    }
    if let Some(why) = &mut error {
        let request_left = call.as_ref().is_some_and(|call| call.went != Went::NotSent);
        let nothing = !request_left && !marks_tried && sent.is_empty() && unconfirmed.is_empty();
        // a refusal of the run may say it by itself
        if nothing && !["nothing was made", "nothing was sent"].iter().any(|end| why.ends_with(end)) {
            why.push_str(": nothing was made");
        }
    }
    Outcome {
        call,
        answered: status.map(|status| (status, cut(text))),
        error,
        sent,
        not_sent,
        unconfirmed,
        remembered,
        not_remembered,
        trace_id: Some(format!("{:032x}", hop.context().trace_id)),
    }
}

#[cfg(test)]
mod action_tests;
