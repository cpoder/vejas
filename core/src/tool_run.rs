//! The run of a flow's tool that only reads (ADR-0045): checked by
//! `tool_reach`, run on the files that were checked, and answered with its
//! `respond` once the trace record has taken the run.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{json, Map, Value};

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
    /// Why it does more than read: it is run for real only as an action that
    /// a person approved (`action`).
    Acts(#[cfg_attr(not(test), allow(dead_code))] String, #[cfg_attr(not(test), allow(dead_code))] Checked),
}

/// A tool as it was judged, with what its run takes: what runs is what was
/// judged.
pub(crate) struct Checked {
    pub(crate) unit: String,
    pub(crate) path: PathBuf,
    pub(crate) version: String,
    prog: Arc<vjs::Program>,
    pub(crate) snapshot: Arc<tool_reach::Snapshot>,
}

/// Read the sources of the tool of `file` once, and judge them.
pub(crate) fn check_tool(root: &Path, file: &str) -> Result<Tool, String> {
    let path = guard_path(root, file).ok_or("path not allowed")?;
    let flow = versions::running(root, &path)?;
    let prog = flow.prog.clone().map_err(|e| format!("this tool does not start: {e}"))?;
    let (snapshot, verdict) = reach(root, &path, &flow.src);
    let checked = Checked {
        unit: flow_proc_name(root, &path),
        version: versions::hash_content(&flow.src),
        path,
        prog,
        snapshot: Arc::new(snapshot),
    };
    Ok(match verdict {
        Reach::Acts(why) => Tool::Acts(why, checked),
        Reach::Reads => Tool::Reads(checked),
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
        Tool::Acts(..) => None,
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
    may_run()?;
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

/// Why a run that reads systems would not be made now, if it would not: a
/// secret is unread, or the run would not be recorded.
pub(crate) fn may_run() -> Result<(), String> {
    if let Some(why) = secrets::withheld(public::on()) {
        return Err(why);
    }
    match unrecorded(record::on(), record::not_kept()) {
        Some(why) => Err(why),
        None => Ok(()),
    }
}

/// What a run of a checked tool leaves, whatever ran on it.
pub(crate) struct Ran<T> {
    pub(crate) out: T,
    pub(crate) engine: vjs::Engine,
    /// The hop of the run, with the tool's file and version, and the
    /// caller's trace.
    pub(crate) span: metrics::Span,
    pub(crate) steps: Option<vjs::Steps>,
}

impl Checked {
    /// The variables a run of this tool is given beside its arguments.
    pub(crate) fn given(&self) -> Map<String, Value> {
        envelope_given(&self.prog, None, true)
    }

    /// The package the tool's own calls are read from.
    pub(crate) fn pkg(&self, root: &Path) -> String {
        pkg_of_path(root, &self.path)
    }

    /// `run` on `engine`, one built for this tool, as the hop `hop`: in the
    /// time a request has, traced, carrying the trace on, its steps kept.
    pub(crate) fn on<T>(
        &self,
        root: &Path,
        hop: &trace::Hop,
        incoming: Option<&trace::Context>,
        mut engine: vjs::Engine,
        run: impl FnOnce(&vjs::Program, &mut vjs::Engine) -> T,
    ) -> Ran<T> {
        let traced = metrics::tracing() && hop.sampled;
        let start_nanos = metrics::now_nanos();
        engine.allow(budget::run_time().min(API_RUN_TIME));
        engine.trace_under(traced.then_some(hop));
        engine.carry(Some(hop.context()));
        engine.record_steps(record::on());
        let out = run(&self.prog, &mut engine);
        for span in engine.take_spans() {
            metrics::span(invoke_span(&self.unit, span));
        }
        let steps = engine.take_steps();
        let mut span = metrics::Span::hop(hop, metrics::Kind::Server, &self.unit, start_nanos)
            .attr("vejas.flow.version", metrics::Attr::Computed(self.version.clone().into()))
            .attr("code.file.path", metrics::Attr::Computed(relative_to(root, &self.path).into()));
        if let Some(caller) = incoming {
            span = span.attr("vejas.caller.trace_id", format!("{:032x}", caller.trace_id));
        }
        Ran { out, engine, span, steps }
    }

    /// Run the tool on `args`. `incoming` is the caller's trace: the run begins
    /// one of its own, which names it.
    pub(crate) fn run(self, root: &Path, args: &Value, incoming: Option<&trace::Context>) -> ToolAnswer {
        let hop = trace::Hop::begin(None);
        let engine = vjs::Engine::of_tool(root.to_path_buf(), self.pkg(root), self.snapshot.clone());
        let given = self.given();
        let ran = self.on(root, &hop, incoming, engine, |prog, engine| vjs::run_with(prog, args, given, engine));
        let Told { text, is_error, answered, span } = told(&self.unit, ran.span, ran.out.map(|run| run.response));
        let extras = record::Extras::new().input_value(args).answer(Some(&answered)).steps(ran.steps);
        ToolAnswer { text, is_error, span, extras }
    }
}

/// What a run says of its `respond`, or of its error.
pub(crate) struct Told {
    /// The body or the error, masked: what the caller of the tool is given.
    pub(crate) text: String,
    pub(crate) is_error: bool,
    /// The same as the record takes it, which masks what it keeps by itself.
    pub(crate) answered: String,
    pub(crate) span: metrics::Span,
}

pub(crate) fn told(unit: &str, mut span: metrics::Span, run: Result<Option<Respond>, String>) -> Told {
    match run {
        Ok(response) => {
            if let Some((status, ..)) = &response {
                span = span.attr("http.response.status_code", i64::from(*status));
            }
            let (status, body) = response.map_or_else(|| (200, json!({})), |(status, body, _)| (status, body));
            let answered = body.to_string();
            Told { text: record::shown().text(&answered, false), is_error: status >= 400, answered, span }
        }
        Err(e) => {
            eprintln!("[vejas] {unit}: {e}");
            let told = record::shown().error(&e);
            Told { text: told.clone(), is_error: true, answered: told, span: span.failed(e) }
        }
    }
}

/// A run's `respond`: the status, the body and the line that gave it.
pub(crate) type Respond = (u16, Value, u32);

#[cfg(test)]
mod run_tests;
