//! The door of a flow's tool (ADR-0045): a call of a tool that only reads is
//! run, a call of one that acts waits for a person, and where no one can
//! approve it is shown.

use std::path::Path;

use serde_json::{json, Value};
use vejas_connector::trace;

use super::{card, preview_in, queue, Asked, Live as LiveWorld, Previewed, World};
use crate::proposals::{self, Stored};
use crate::tool_run::{self, check_tool, Tool};
use crate::{access, metrics, open_queue, public, reconcile, record};

/// What a tool that acts says of itself in the tools' list.
const WAITS: &str =
    "A call waits for a person's approval: its answer names an action, whose outcome vejas_proposals gives.";
const PUBLIC: &str = "nothing was sent: this runtime is public (VEJAS_PUBLIC), where a tool that acts is only shown";
const NO_ONE: &str = "nothing was sent: this tool acts, and no one can approve it here (VEJAS_APPROVAL_TOKEN is not set)";

/// What becomes of a call.
pub(crate) enum Called {
    /// The result of the tool.
    Answered(Value),
    /// The caller shows what the flow would emit, and says this beside it.
    Shown(Option<&'static str>),
}

/// What the door asks of the runtime.
trait Door {
    type World: World;
    fn world(&self) -> &Self::World;
    fn may_run(&self) -> Result<(), String>;
    /// The pending action of the tool `name` on `args` that is still good.
    fn waiting(&self, root: &Path, name: &str, args: &Value) -> Result<Option<Value>, String>;
    /// Queue `asked`: its record.
    fn submit(&self, asked: &Asked) -> Result<Value, String>;
    fn keep(&self, span: metrics::Span, extras: record::Extras) -> Result<(), &'static str>;
}

struct Live;

impl Door for Live {
    type World = LiveWorld;
    fn world(&self) -> &LiveWorld {
        &LiveWorld
    }
    fn may_run(&self) -> Result<(), String> {
        tool_run::may_run()
    }
    fn waiting(&self, root: &Path, name: &str, args: &Value) -> Result<Option<Value>, String> {
        let (store, js) = open_queue()?;
        let listed = proposals::list(&store).map_err(|e| format!("the proposal queue could not be listed: {e}"))?;
        let bounds = proposals::bounds();
        Ok(waiting_among(listed, name, args, |stored| reconcile(&store, &js, root, &bounds, stored)))
    }
    fn submit(&self, asked: &Asked) -> Result<Value, String> {
        queue::submit(asked, "mcp")
    }
    fn keep(&self, span: metrics::Span, extras: record::Extras) -> Result<(), &'static str> {
        record::keep(span, extras)
    }
}

/// The first of `listed` that is this call, still pending or running after
/// `look`: one asked on other files than those here is not.
fn waiting_among(listed: Vec<Stored>, name: &str, args: &Value, mut look: impl FnMut(Stored) -> Value) -> Option<Value> {
    listed
        .into_iter()
        .filter(|stored| stored.kind() == "action" && open(&stored.record))
        .filter(|stored| stored.record["tool"] == name && stored.record["raw"]["input"] == *args)
        .map(|stored| look(stored))
        // a listing gives a reason to the one it cannot judge here
        .find(|record| open(record) && record["reason"].is_null())
}

/// Whether an action is still to end: it waits, or it runs.
fn open(record: &Value) -> bool {
    matches!(record["status"].as_str(), Some("pending" | "running"))
}

/// The description of the tool of `file` as the tools' list gives it.
pub(crate) fn described(root: &Path, file: &str, desc: &str) -> String {
    described_as(root, file, desc, public::on(), access::approval_token().is_some())
}

fn described_as(root: &Path, file: &str, desc: &str, public: bool, approvable: bool) -> String {
    if public || !approvable || !matches!(check_tool(root, file), Ok(Tool::Acts(..))) {
        return desc.to_string();
    }
    let desc = desc.trim_end();
    let stop = if desc.is_empty() || desc.ends_with(['.', '!', '?']) { "" } else { "." };
    format!("{desc}{stop} {WAITS}").trim_start().to_string()
}

/// A call of the tool `name` of `file` on `args`. `incoming` is the caller's
/// trace.
pub(crate) fn call(
    root: &Path,
    name: &str,
    file: &str,
    args: &Value,
    incoming: Option<&trace::Context>,
) -> Result<Called, String> {
    let approvable = access::approval_token().is_some();
    call_in(&Live, public::on(), approvable, root, name, file, args, incoming)
}

#[allow(clippy::too_many_arguments)]
fn call_in(
    door: &impl Door,
    public: bool,
    approvable: bool,
    root: &Path,
    name: &str,
    file: &str,
    args: &Value,
    incoming: Option<&trace::Context>,
) -> Result<Called, String> {
    // every tool of a public runtime is shown, whatever its sources say
    if public {
        let acts = matches!(check_tool(root, file), Ok(Tool::Acts(..)));
        return Ok(Called::Shown(acts.then_some(PUBLIC)));
    }
    let tool = match check_tool(root, file)? {
        Tool::Reads(tool) => {
            door.may_run()?;
            let answer = tool.run(root, args, incoming);
            return tool_run::recorded(name, answer, |span, extras| door.keep(span, extras)).map(Called::Answered);
        }
        Tool::Acts(..) if !approvable => return Ok(Called::Shown(Some(NO_ONE))),
        Tool::Acts(_, tool) => tool,
    };
    door.may_run()?;
    // an agent that asks again gives a person one card, not two
    if let Some(record) = door.waiting(root, name, args)? {
        return Ok(Called::Answered(asked_answer(&record)));
    }
    let about = tool.about();
    match preview_in(door.world(), root, name, &about, tool, args, incoming) {
        Previewed::Answered(answer) => {
            tool_run::recorded(name, answer, |span, extras| door.keep(span, extras)).map(Called::Answered)
        }
        Previewed::Waits(asked, span, extras) => {
            let record = door.submit(&asked)?;
            // the action is queued: its caller is told of it either way
            if let Err(why) = door.keep(span, extras) {
                eprintln!("[vejas] {}: the trace record did not take the preview of {} ({why})", asked.unit, asked.id);
            }
            Ok(Called::Answered(asked_answer(&record)))
        }
    }
}

/// What a call that waits, or whose action runs, answers.
fn asked_answer(record: &Value) -> Value {
    let shown = queue::shown(record.clone(), &proposals::bounds());
    let tool = record["tool"].as_str().unwrap_or_default();
    let mut answer = json!({
        "action": shown["id"],
        "status": shown["status"],
        "expires_at": shown["expires_at"],
        "preview": card(&record["shown"]).text("action", tool),
        "read_it_with": "vejas_proposals",
    });
    // one that runs waits for nothing
    if let (None, Some(answer)) = (shown.get("expires_at"), answer.as_object_mut()) {
        answer.remove("expires_at");
    }
    json!({"content": [{"type": "text", "text": answer.to_string()}]})
}

#[cfg(test)]
#[path = "door_tests.rs"]
mod door_tests;
