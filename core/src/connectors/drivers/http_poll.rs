//! http-poll: GETs a URL every INTERVAL_SECS and publishes the body.

use vejas_connector::clock::iso8601_utc;
use vejas_connector::settings::{needed, setting, whole, Kind, Setting, YEAR_SECS};

use crate::connectors::http_client::{answered_json, host_of, http_get, poll_agent, poll_starts, probe_agent, url_shown, ANSWER_MAX};
use crate::connectors::trust;
use crate::connectors::schedule::{publish_page, First, Schedule, Through};
use crate::connectors::{Ctx, Driver, humanize};

pub(super) struct HttpPoll;
static HTTP_POLL: &[Setting] = &[
    trust::CA,
    trust::CLIENT_CERT,
    trust::CLIENT_KEY,
    needed("URL", "what it GETs"),
    needed("SUBJECT", "where it publishes the body"),
    whole("INTERVAL_SECS", 1, YEAR_SECS, 60, "the seconds between two turns"),
    setting("HEADERS", Kind::Fields, "the headers of the request"),
    setting(
        "ENVELOPE",
        Kind::Switch { default: false },
        "publish {endpoint, fetched_at, body} and not the body alone: the language has no clock",
    ),
];

impl Driver for HttpPoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "GETs a URL every INTERVAL_SECS and publishes the JSON body. The schedule is kept on the bus; a redirect is not followed; an answer that is not JSON or is too large is a failure of that turn."
    }
    fn settings(&self) -> &'static [Setting] {
        HTTP_POLL
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let url = ctx.config.need("URL")?;
        trust::refused_of(&ctx.config, &[&url])?;
        let agent = probe_agent(&ctx.config)?;
        match http_get(&agent, &url, &ctx.config.fields("HEADERS"), ANSWER_MAX) {
            Ok(body) => Ok(format!("GET OK ({} bytes)", body.len())),
            Err(e) => Err(humanize(&e)),
        }
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let url = ctx.config.need("URL")?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let interval = ctx.config.whole("INTERVAL_SECS")?;
        let headers = ctx.config.fields("HEADERS");
        let envelope = ctx.config.switch("ENVELOPE");
        trust::refused_of(&ctx.config, &[&url])?;
        poll_starts(&ctx.config)?;
        let js = ctx.jetstream()?;
        let bound = ANSWER_MAX.max(js.max_payload() as u64);
        // the host only: a credential may ride in the URL's query or path
        eprintln!("[{}] polling {} every {interval}s -> {subject}", ctx.name, host_of(&url));
        let endpoint = url_shown(&url);
        let mut schedule = Schedule::open(ctx, &js, interval, First::AtOnce);
        while let Some(due) = schedule.wait() {
            let answer = poll_agent(&ctx.config).and_then(|agent| http_get(&agent, &url, &headers, bound));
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
                    if let Through::Stopped(_) = publish_page(ctx, &js, &subject, "poll", bytes) {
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
