//! The run of a flow's tool that only reads (ADR-0045): checked by
//! `tool_reach`, run on the files that were checked, and answered with its
//! `respond`.

use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::api::API_RUN_TIME;
use crate::canary::envelope_given;
use crate::files::{guard_path, relative_to};
use crate::flows::invoke_span;
use crate::tool_reach::{reach, Reach};
use crate::travel::flow_proc_name;
use crate::units::pkg_of_path;
use crate::{budget, metrics, record, versions, vjs};
use vejas_connector::trace;

/// What a call of a tool gives its caller, with its hop for the record.
#[allow(dead_code)] // the door of /mcp, which reads them, does not ask for a run yet
pub(crate) struct ToolAnswer {
    /// The body of `respond`, `{}` without one, or why the run failed; both
    /// masked.
    pub(crate) text: String,
    pub(crate) is_error: bool,
    pub(crate) span: metrics::Span,
    pub(crate) extras: record::Extras,
}

/// Run the tool of `file` on `args`, when it only reads: one that acts is not
/// run, and its caller was not to ask. `incoming` is the caller's trace: the
/// run begins one of its own, which names it.
#[cfg_attr(not(test), allow(dead_code))] // the door of /mcp does not ask for it yet
pub(crate) fn run_tool(root: &Path, file: &str, args: &Value, incoming: Option<trace::Context>) -> ToolAnswer {
    let hop = trace::Hop::begin(None);
    let traced = metrics::tracing() && hop.sampled;
    let start_nanos = metrics::now_nanos();
    let path = guard_path(root, file);
    let unit = path.as_deref().map(|path| flow_proc_name(root, path)).unwrap_or_else(|| file.to_string());
    let mut version = String::new();
    let mut invoked = Vec::new();
    let mut steps = None;
    let result = (|| -> Result<(u16, Value), String> {
        let path = path.as_deref().ok_or("path not allowed")?;
        let flow = versions::running(root, path)?;
        version = versions::hash_content(&flow.src);
        let prog = flow.prog.clone().map_err(|e| format!("this tool does not start: {e}"))?;
        let (snapshot, verdict) = reach(root, path, &flow.src);
        if let Reach::Acts(why) = verdict {
            return Err(format!("this tool does not only read, so it is not run: {why}"));
        }
        let mut engine = vjs::Engine::of_tool(root.to_path_buf(), pkg_of_path(root, path), Arc::new(snapshot));
        engine.allow(budget::run_time().min(API_RUN_TIME));
        engine.trace_under(traced.then_some(&hop));
        engine.carry(Some(hop.context()));
        engine.record_steps(record::on());
        let run = vjs::run_with(&prog, args, envelope_given(&prog, None, true), &mut engine);
        invoked = engine.take_spans();
        steps = engine.take_steps();
        Ok(run?.response.map_or_else(|| (200, json!({})), |(status, body, _)| (status, body)))
    })();
    for span in invoked {
        metrics::span(invoke_span(&unit, span));
    }
    let mut span = metrics::Span::hop(&hop, metrics::Kind::Server, &unit, start_nanos);
    if !version.is_empty() {
        span = span.attr("vejas.flow.version", metrics::Attr::Computed(version.into()));
    }
    if let Some(path) = &path {
        span = span.attr("code.file.path", metrics::Attr::Computed(relative_to(root, path).into()));
    }
    if let Some(caller) = incoming {
        span = span.attr("vejas.caller.trace_id", format!("{:032x}", caller.trace_id));
    }
    // the record masks what it keeps by itself; the caller is given it masked
    let (text, is_error, answered) = match result {
        Ok((status, body)) => {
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

#[cfg(test)]
mod run_tests;
