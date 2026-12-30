//! timer: emits a payload on a subject every INTERVAL_SECS.

use serde_json::{Map, Value};
use vejas_connector::clock::iso8601_utc;
use vejas_connector::envelope::Envelope;
use vejas_connector::settings::{needed, setting, whole, Kind, Setting, YEAR_SECS};

use crate::connectors::schedule::{publish_through, First, Schedule, Through};
use crate::connectors::{Ctx, Driver};

/// A timer event carries its tick timestamp: an object payload without a `ts`
/// field gets one (ISO 8601 UTC). A dated event is what lets downstream flows
/// build idempotency keys — same reasoning as oauth-poll's `fetched_at` (the
/// language has no clock, on purpose).
fn stamp_ts(payload: &Value, secs: u64) -> Value {
    match payload {
        Value::Object(o) if !o.contains_key("ts") => {
            let mut o = o.clone();
            o.insert("ts".into(), Value::String(iso8601_utc(secs)));
            Value::Object(o)
        }
        other => other.clone(),
    }
}

pub(super) struct Timer;
static TIMER: &[Setting] = &[
    needed("SUBJECT", "where it emits"),
    whole("INTERVAL_SECS", 1, YEAR_SECS, 60, "the seconds between two ticks"),
    setting("PAYLOAD", Kind::Any, "what a tick carries; an object gains a ts field when it has none"),
];

impl Driver for Timer {
    fn kind(&self) -> &'static str {
        "source:interval"
    }
    fn about(&self) -> &'static str {
        "Emits PAYLOAD on SUBJECT every INTERVAL_SECS. The schedule is kept on the bus, so a restart goes on with the same beat: a tick that fell due meanwhile is sent at once, one however many were missed."
    }
    fn settings(&self) -> &'static [Setting] {
        TIMER
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let interval = ctx.config.whole("INTERVAL_SECS")?;
        let payload = ctx.config.value("PAYLOAD").unwrap_or(Value::Object(Map::new()));
        let js = ctx.jetstream()?;
        eprintln!("[{}] timer every {interval}s -> {subject}", ctx.name);
        let mut schedule = Schedule::open(ctx, &js, interval, First::AfterAnInterval);
        while let Some(due) = schedule.wait() {
            let bytes = serde_json::to_vec(&stamp_ts(&payload, due / 1000)).unwrap_or_default();
            // the same tick sent twice is one message of the stream
            let envelope = Envelope { id: Some(format!("timer:{}:{due}", ctx.place)), ..Envelope::default() };
            if !js.fits(bytes.len(), &envelope) {
                let why = format!("a tick of {} bytes, more than the bus takes: make PAYLOAD smaller", bytes.len());
                eprintln!("[{}] {why}", ctx.name);
                ctx.failed(&subject, why);
            } else if let Through::Stopped(_) = publish_through(ctx, &js, &subject, &bytes, &envelope) {
                break;
            }
            schedule.done(due);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn timer_payload_gains_ts_once() {
        let stamped = stamp_ts(&json!({"origin": "collector"}), 1_000_000_000);
        assert_eq!(stamped, json!({"origin": "collector", "ts": "2001-09-09T01:46:40Z"}));
        // an explicit ts is preserved, non-objects pass through untouched
        assert_eq!(stamp_ts(&json!({"ts": "x"}), 0), json!({"ts": "x"}));
        assert_eq!(stamp_ts(&json!("ping"), 0), json!("ping"));
    }
}
