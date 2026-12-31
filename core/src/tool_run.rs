//! The run of a flow's tool that only reads (ADR-0045): checked by
//! `tool_reach`, run on the files that were checked, and answered with its
//! `respond` once the trace record has taken the run.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{json, Value};

use crate::api::API_RUN_TIME;
use crate::canary::envelope_given;
use crate::files::{guard_path, relative_to};
use crate::flows::invoke_span;
use crate::tool_reach::{self, reach, Reach};
use crate::travel::flow_proc_name;
use crate::units::pkg_of_path;
use crate::{budget, metrics, public, record, secrets, versions, vjs};
use vejas_connector::trace;

/// What a run gives its caller, with its hop for the record.
pub(crate) struct ToolAnswer {
    /// The body of `respond`, `{}` without one, or why the run failed; both
    /// masked.
    pub(crate) text: String,
    pub(crate) is_error: bool,
    pub(crate) span: metrics::Span,
    pub(crate) extras: record::Extras,
}

/// The tool of a flow, as its sources read at the call.
pub(crate) enum Tool {
    Reads(Checked),
    /// Why it does more than read: it is shown, never run for real.
    Acts(#[cfg_attr(not(test), allow(dead_code))] String),
}

/// A tool judged to only read, with what its run takes: what runs is what was
/// judged.
pub(crate) struct Checked {
    unit: String,
    path: PathBuf,
    version: String,
    prog: Arc<vjs::Program>,
    snapshot: tool_reach::Snapshot,
}

/// Read the sources of the tool of `file` once, and judge them.
pub(crate) fn check_tool(root: &Path, file: &str) -> Result<Tool, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    let prog = flow.prog.clone().map_err(|e| format!("this tool does not start: {e}"))?;
    let (snapshot, verdict) = reach(root, &path, &flow.src);
    Ok(match verdict {
        Reach::Acts(why) => Tool::Acts(why),
        Reach::Reads => Tool::Reads(Checked {
            unit: flow_proc_name(root, &path),
            version: versions::hash_content(&flow.src),
            path,
            prog,
            snapshot,
        }),
    })
}

/// The tool of `file` when a call runs it for real; None when the call is
/// shown: a tool that acts, and every tool of a public runtime.
pub(crate) fn to_run(root: &Path, file: &str, public: bool) -> Result<Option<Checked>, String> {
    if public {
        return Ok(None);
    }
    Ok(match check_tool(root, file)? {
        Tool::Reads(tool) => Some(tool),
        Tool::Acts(_) => None,
    })
}

/// The result of a call of the tool `name`, which reads. Nothing is called
/// while a secret is unread or the runs are not recorded, and the answer
/// leaves once the record has taken the run.
pub(crate) fn call(
    root: &Path,
    name: &str,
    tool: Checked,
    args: &Value,
    incoming: Option<&trace::Context>,
) -> Result<Value, String> {
    if let Some(why) = secrets::withheld(public::on()) {
        return Err(why);
    }
    if let Some(why) = unrecorded(record::on(), record::not_kept()) {
        return Err(why);
    }
    recorded(name, tool.run(root, args, incoming), record::keep)
}

/// Why a run would not be in the record, if it would not: the record is off,
/// or the bus refuses its stream.
fn unrecorded(on: bool, not_kept: Option<String>) -> Option<String> {
    let why = if on { not_kept? } else { "the trace record is off (VEJAS_TRACES)".to_string() };
    Some(format!("this tool reads systems, and each of its runs is recorded: {why}"))
}

fn recorded(
    name: &str,
    mut answer: ToolAnswer,
    keep: impl FnOnce(metrics::Span, record::Extras) -> Result<(), &'static str>,
) -> Result<Value, String> {
    answer.span = answer.span.attr("vejas.tool", metrics::Attr::Computed(name.into()));
    keep(answer.span, answer.extras).map_err(|why| {
        format!("the systems were read, and the trace record did not take the run ({why}), so its answer is not given")
    })?;
    let mut result = json!({"content": [{"type": "text", "text": answer.text}]});
    if answer.is_error {
        result["isError"] = Value::Bool(true);
    }
    Ok(result)
}

impl Checked {
    /// Run the tool on `args`. `incoming` is the caller's trace: the run begins
    /// one of its own, which names it.
    pub(crate) fn run(self, root: &Path, args: &Value, incoming: Option<&trace::Context>) -> ToolAnswer {
        let Checked { unit, path, version, prog, snapshot } = self;
        let hop = trace::Hop::begin(None);
        let traced = metrics::tracing() && hop.sampled;
        let start_nanos = metrics::now_nanos();
        let mut engine = vjs::Engine::of_tool(root.to_path_buf(), pkg_of_path(root, &path), Arc::new(snapshot));
        engine.allow(budget::run_time().min(API_RUN_TIME));
        engine.trace_under(traced.then_some(&hop));
        engine.carry(Some(hop.context()));
        engine.record_steps(record::on());
        let run = vjs::run_with(&prog, args, envelope_given(&prog, None, true), &mut engine);
        for span in engine.take_spans() {
            metrics::span(invoke_span(&unit, span));
        }
        let steps = engine.take_steps();
        let mut span = metrics::Span::hop(&hop, metrics::Kind::Server, &unit, start_nanos)
            .attr("vejas.flow.version", metrics::Attr::Computed(version.into()))
            .attr("code.file.path", metrics::Attr::Computed(relative_to(root, &path).into()));
        if let Some(caller) = incoming {
            span = span.attr("vejas.caller.trace_id", format!("{:032x}", caller.trace_id));
        }
        // the record masks what it keeps by itself; the caller is given it masked
        let (text, is_error, answered) = match run {
            Ok(run) => {
                if let Some((status, ..)) = &run.response {
                    span = span.attr("http.response.status_code", i64::from(*status));
                }
                let (status, body) = run.response.map_or_else(|| (200, json!({})), |(status, body, _)| (status, body));
                let body = body.to_string();
                (record::shown().text(&body, false), status >= 400, body)
            }
            Err(e) => {
                eprintln!("[vejas] {unit}: {e}");
                let told = record::shown().error(&e);
                span = span.failed(e);
                (told.clone(), true, told)
            }
        };
        let extras = record::Extras::new().input_value(args).answer(Some(&answered)).steps(steps);
        ToolAnswer { text, is_error, span, extras }
    }
}

#[cfg(test)]
mod run_tests;
