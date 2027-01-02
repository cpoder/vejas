//! timer: emits a payload on a subject every INTERVAL_SECS, or at the times of CRON.

use serde_json::{Map, Value};
use vejas_connector::clock::iso8601_utc;
use vejas_connector::envelope::Envelope;
use vejas_connector::settings::{needed, setting, Kind, Setting};

use crate::connectors::schedule::{self, publish_through, Beat, First, Missed, Schedule, Through};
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
    schedule::interval("the seconds between two ticks (60 when unset); not with CRON"),
    schedule::CRON,
    schedule::TIMEZONE,
    schedule::MISSED,
    setting("PAYLOAD", Kind::Any, "what a tick carries; an object gains a ts field when it has none, and a date field with CRON"),
];

impl Driver for Timer {
    fn kind(&self) -> &'static str {
        "source:interval"
    }
    fn about(&self) -> &'static str {
        "Emits PAYLOAD on SUBJECT every INTERVAL_SECS, or at the times of CRON in TIMEZONE. The schedule is kept on the bus: a restart goes on with it, and a tick that fell due meanwhile is sent at once, one however many were missed (MISSED says otherwise for CRON)."
    }
    fn settings(&self) -> &'static [Setting] {
        TIMER
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let beat = schedule::beat(ctx, 60, Missed::Last)?;
        let payload = ctx.config.value("PAYLOAD").unwrap_or(Value::Object(Map::new()));
        let js = ctx.jetstream()?;
        let words = beat.words();
        let calendar = match &beat {
            Beat::At(calendar, _) => Some(calendar.clone()),
            Beat::Every(_) => None,
        };
        let mut schedule = Schedule::open(ctx, &js, beat, First::AfterAnInterval);
        eprintln!("[{}] timer {words} -> {subject}{}", ctx.name, schedule.ahead());
        while let Some(due) = schedule.wait() {
            let mut tick = stamp_ts(&payload, due / 1000);
            if let (Some(calendar), Value::Object(o)) = (&calendar, &mut tick) {
                o.entry("date").or_insert_with(|| calendar.date(due as i64).into());
            }
            let bytes = serde_json::to_vec(&tick).unwrap_or_default();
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
