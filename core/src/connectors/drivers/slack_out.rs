//! slack-out: posts each message of vx.slack.out to a Slack webhook.

use serde_json::Value;
use vejas_connector::{answer_text, Failed};

use crate::connectors::http_client::Outlet;
use crate::connectors::{Ctx, Driver};

/// The subject it reads unless its manifest says another.
const SUBJECT: &str = "slack.out";

pub(super) struct SlackOut;
impl Driver for SlackOut {
    fn kind(&self) -> &'static str {
        "sink"
    }
    fn about(&self) -> &'static str {
        "Consumes vx.slack.out and posts {text} to a Slack webhook (DRY-RUN if unset). Config: SUBJECT, WEBHOOK_URL, TIMEOUT_MS (default 30000). While Slack is down, or asks for a pause, the sink holds (WHEN_DOWN, ATTEMPTS, DELAY_MS, PROBE_MAX_MS, RETRY_ON)."
    }
    /// The subject it reads when its manifest names none: a flow's emit on
    /// it is checked against what it sends (ADR-0043, point 3).
    fn default_subject(&self) -> Option<&'static str> {
        Some(SUBJECT)
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.str_or("SUBJECT", SUBJECT))?;
        let webhook = ctx
            .config
            .str("WEBHOOK_URL")
            .or_else(|| std::env::var("SLACK_WEBHOOK_URL").ok())
            .unwrap_or_default();
        let headers = [("Content-Type".to_string(), "application/json".to_string())];
        // no webhook: a dry run
        let slack = if webhook.is_empty() { None } else { Some(Outlet::of(&webhook, &headers, &ctx.config)?) };
        let name = ctx.name.clone();
        ctx.consume(&subject, move |data, trace| -> Result<Option<String>, Failed> {
            let text = serde_json::from_slice::<Value>(data)
                .ok()
                .and_then(|v| v["text"].as_str().map(|s| s.to_string()))
                .unwrap_or_else(|| String::from_utf8_lossy(data).into_owned());
            let Some(slack) = &slack else {
                let start = start_of(&text);
                eprintln!("[{name}] DRY-RUN would post: {start}");
                return Ok(Some(format!("DRY-RUN: {start}")));
            };
            let payload = serde_json::json!({ "text": text }).to_string();
            slack.post(&headers, payload.as_bytes(), trace).map(answer_text)
        })
    }
}

/// The start of the text a sink with no webhook would post, on the log and in
/// its answer. A text cut says so, for the masks that read it as whole to
/// find a value it stops in (record.rs, `CUT_MARK`).
fn start_of(text: &str) -> String {
    let shown: String = text.chars().take(160).collect();
    let mark = if shown.len() < text.len() { "…" } else { "" };
    format!("{shown}{mark}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dry_run_says_where_it_cut_the_text() {
        let value = "Kr41-late-dry-run-0041-abcdef";
        let answer = start_of(&format!("{}{value}", "a".repeat(150)));
        assert!(answer.ends_with("Kr41-late-…"), "{answer}");
        assert_eq!(start_of("short"), "short");
        // handed out once the answer was made, and read as a whole answer is
        crate::secrets::hand_out(value);
        for shown in [
            crate::record::shown().text(&format!("DRY-RUN: {answer}"), false),
            crate::record::shown().error(&format!("[connector:alerts] DRY-RUN would post: {answer}")),
        ] {
            assert!(!shown.contains("Kr41"), "{shown}");
        }
    }
}
