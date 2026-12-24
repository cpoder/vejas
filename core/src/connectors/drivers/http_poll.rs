//! http-poll: GETs a URL every INTERVAL_SECS and publishes the body.

use vejas_connector::clock::iso8601_utc;

use crate::connectors::http_client::{answered_json, host_of, http_get, url_shown, ANSWER_MAX};
use crate::connectors::schedule::{publish_page, First, Schedule};
use crate::connectors::{Ctx, Driver, humanize};

pub(super) struct HttpPoll;
impl Driver for HttpPoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "GETs a URL every INTERVAL_SECS and publishes the JSON body. Config: URL, SUBJECT, INTERVAL_SECS, HEADERS (optional doc, e.g. {\"Authorization\": …}), ENVELOPE (optional bool: when true, publish {endpoint, fetched_at, body} like oauth-poll so a stateless flow gets a collected_at — the language has no clock; endpoint is the URL without its user info and its query). The schedule is kept on the bus, so a poll that is restarted waits for its turn; one with a new or an edited manifest goes at once. A redirect is not followed. An answer that is not JSON, one over 8 MiB (or what the bus takes, if more) and a body the bus cannot take are failures of that turn."
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let url = ctx.config.str("URL").ok_or("URL required")?;
        match http_get(&url, &ctx.config.headers(), ANSWER_MAX) {
            Ok(body) => Ok(format!("GET OK ({} bytes)", body.len())),
            Err(e) => Err(humanize(&e)),
        }
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let url = ctx.config.str("URL").ok_or("URL required")?;
        let subject = ctx.subject(&ctx.config.str("SUBJECT").ok_or("SUBJECT required")?)?;
        let interval = ctx.config.u64_or("INTERVAL_SECS", 60).max(1);
        let headers = ctx.config.headers();
        let envelope = ctx.config.0.get("ENVELOPE").and_then(|v| v.as_bool()).unwrap_or(false);
        let js = ctx.jetstream()?;
        let bound = ANSWER_MAX.max(js.max_payload() as u64);
        // the host only: a credential may ride in the URL's query or path
        eprintln!("[{}] polling {} every {interval}s -> {subject}", ctx.name, host_of(&url));
        let endpoint = url_shown(&url);
        let mut schedule = Schedule::open(ctx, &js, interval, First::AtOnce);
        while let Some(due) = schedule.wait() {
            let answer = http_get(&url, &headers, bound);
            match answer.as_ref().map_err(String::clone).and_then(|raw| answered_json(&url, raw)) {
                Ok((raw, parsed)) => {
                    // ENVELOPE=true: {endpoint, fetched_at, body} (stateless
                    // flow gets collected_at); else the raw body (compat)
                    let enveloped;
                    let bytes = if envelope {
                        enveloped = serde_json::to_vec(&serde_json::json!({
                            "endpoint": endpoint,
                            "fetched_at": iso8601_utc(crate::now_secs()),
                            "body": parsed,
                        }))
                        .unwrap_or_default();
                        &enveloped[..]
                    } else {
                        raw
                    };
                    if !publish_page(ctx, &js, &subject, "poll", bytes) {
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("[{}] poll: {e}", ctx.name);
                    ctx.failed(&subject, e);
                }
            }
            schedule.done(due);
        }
        Ok(())
    }
}
