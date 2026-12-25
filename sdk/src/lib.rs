//! The contract a Vejas connector is written against (ADR-0038).
//!
//! A driver implements [`Driver`]. It is handed a [`Ctx`]: its name, its
//! [`Config`], the bus it runs on, and the [`Host`] that records each hop it
//! makes. The same driver code is packaged two ways: compiled into the
//! runtime, whose host writes a hop to its events ring, its trace record and
//! its metrics; or as a standalone binary the runtime starts, whose host hands
//! each hop back to the runtime to be recorded the same way.
//!
//! What a driver does on the bus goes through the services here, so that
//! every connector behaves alike: [`Ctx::publish`] opens the trace of what a
//! source lets in, or continues the caller's; [`Ctx::consume`] is the sink
//! loop (ack, tries, the hold while a system is down, the dead-letter queue,
//! one hop per message); [`offsets`] keeps where a source stopped; [`dlq`]
//! parks what cannot be delivered; [`lease`] decides which instance runs a
//! unit, or which part of it.
//!
//! # What a sink says of a message
//!
//! A sink's handler does the side effect for one message, and returns `Ok`
//! or a [`Failed`], which says whose fault it is as far as the driver can
//! tell. The loop does the rest ([`Ctx::consume`]):
//!
//! - `Ok`: the system took the message, whatever could be read of its answer.
//! - [`Failed::Down`]: the system takes no message now: no connection, no
//!   answer in time, an answer that says so. The sink holds. An error given
//!   as a text is this one.
//! - [`Failed::Answered`]: the system answered an error that does not say
//!   whose fault it is. The message after it tells.
//! - [`Failed::Lasting`]: the message can never pass. It is a dead letter.
//!
//! A driver that cannot tell says `Down`: nothing is lost, and a person sees
//! the hold. One that says `Lasting` of a system's trouble sends good
//! messages to the dead-letter queue. A handler bounds every call it makes.

// A line of this crate's log goes through the masks of its process (`said`):
// this takes the place of the standard macro in every module below, which
// stays written as it is.
macro_rules! eprintln {
    ($($line:tt)*) => { $crate::said::line(format_args!($($line)*)) };
}

pub mod bus;
pub mod carry;
pub mod clock;
pub mod dlq;
pub mod durable;
pub mod envelope;
pub mod hold;
pub mod lease;
pub mod names;
pub mod offsets;
pub mod pull;
pub mod said;
pub mod span;
pub mod subject;
pub mod trace;

mod hop;
mod sink;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

pub use envelope::{Carries, Envelope, Sends};
pub use hop::{answer_text, publish, publish_answered, publish_with, summarize, trace_preview, HopEvent, Host};
pub use sink::{Failed, Settled, Taken, UntilTold};

/// Set while the process runs; cleared when it shuts down. The background
/// threads of this crate (the dead-letter announcer) stop on it.
pub static RUNNING: AtomicBool = AtomicBool::new(true);

/// After this many failed deliveries of the same message, a unit stops
/// retrying and parks it in the dead-letter queue (ADR-0015) — redelivery is
/// the retry mechanism, not an infinite loop for poison messages.
pub const MAX_DELIVERIES: i64 = 5;

/// The whole number a setting writes: a number, or a text of one, as
/// `secret()` and an f-string give it, with spaces around or not.
pub fn number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.trim().parse().ok())
}

/// A connector instance's config: the UPPERCASE literals of its manifest.
#[derive(Clone, Default)]
pub struct Config(pub Map<String, Value>);

impl Config {
    pub fn str(&self, key: &str) -> Option<String> {
        self.0.get(key).and_then(|v| v.as_str().map(|s| s.to_string()))
    }
    pub fn str_or(&self, key: &str, default: &str) -> String {
        self.str(key).unwrap_or_else(|| default.to_string())
    }
    pub fn u64_or(&self, key: &str, default: u64) -> u64 {
        self.0.get(key).and_then(number).unwrap_or(default)
    }
    /// A whole number, `least` or more: `default` when the setting is absent
    /// or null, an error for anything else.
    pub fn whole(&self, key: &str, default: u64, least: u64) -> Result<u64, String> {
        match self.0.get(key) {
            None | Some(Value::Null) => Ok(default),
            Some(value) => number(value)
                .filter(|n| *n >= least)
                .ok_or_else(|| format!("{key} is a whole number, {least} or more, not {value}")),
        }
    }
    pub fn value(&self, key: &str) -> Option<Value> {
        self.0.get(key).cloned()
    }
    /// Optional HEADERS doc: `HEADERS = {"Authorization": f"Bearer {secret("…")}"}`.
    /// Manifests are evaluated, so secret()/f-strings resolve before this runs —
    /// and an expression is not a literal, so it never enters the business surface.
    pub fn headers(&self) -> Vec<(String, String)> {
        self.0
            .get("HEADERS")
            .and_then(|v| v.as_object())
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default()
    }
    /// Optional ENV doc: `ENV = {"SAP_PASSWD": secret("…"), "SAP_USER": "DEV"}`.
    /// Evaluated at manifest time, so secret()/f-strings resolve here; passed to
    /// an exec child's environment — never argv (`/proc/<pid>/environ` is
    /// owner-only, `cmdline` is world-readable). Non-string values are stringified.
    pub fn env_vars(&self) -> Vec<(String, String)> {
        self.0
            .get("ENV")
            .and_then(|v| v.as_object())
            .map(|o| {
                o.iter()
                    .map(|(k, v)| match v {
                        Value::String(s) => (k.clone(), s.clone()),
                        other => (k.clone(), other.to_string()),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// What a running connector is handed: who it is, its config, the bus it runs
/// on, and the host that records its hops.
pub struct Ctx {
    pub name: String,
    pub nats_url: String,
    pub stream: String,
    pub subj_root: String,
    pub config: Config,
    pub running: Arc<AtomicBool>,
    pub host: Arc<dyn Host>,
    /// What a person asks of a sink that holds ([`hold::Acts`]).
    pub acts: Arc<hold::Acts>,
    /// What a sink that holds asks before it tries again (`HEALTH_URL`).
    pub health: Option<hold::Health>,
}

impl Ctx {
    /// Should the driver keep running? It returns once this is false: its
    /// unit is to stop, or the process, which its unit hears a moment later.
    pub fn alive(&self) -> bool {
        self.running.load(Ordering::SeqCst) && RUNNING.load(Ordering::SeqCst)
    }
    /// Wait `pause`: false when the driver is to stop meanwhile.
    pub fn pause(&self, pause: Duration) -> bool {
        let until = Instant::now() + pause;
        while self.alive() {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return true;
            }
            std::thread::sleep(left.min(Duration::from_millis(100)));
        }
        false
    }
    /// The bus, with the stream that holds this instance's subjects.
    pub fn jetstream(&self) -> Result<bus::JetStream, String> {
        let js = bus::connect(&self.nats_url)?.jetstream();
        let _ = js.add_stream(&bus::StreamConfig::bus(&self.stream, &self.subj_root));
        Ok(js)
    }
    /// The subject a source publishes on, from its `SUBJECT`: the root is put
    /// before a value that does not begin with it.
    pub fn subject(&self, raw: &str) -> Result<String, String> {
        self.rooted(raw, subject::own)
    }
    /// The same for the filter a sink reads, which may hold `*` and `>`.
    pub fn filter(&self, raw: &str) -> Result<String, String> {
        self.rooted(raw, subject::reads)
    }
    fn rooted(&self, raw: &str, check: fn(&str, &str) -> Result<(), String>) -> Result<String, String> {
        let full = if raw.starts_with(&format!("{}.", self.subj_root)) {
            raw.to_string()
        } else {
            format!("{}.{}", self.subj_root, raw)
        };
        check(&self.subj_root, &full).map_err(|e| format!("SUBJECT {e}"))?;
        Ok(full)
    }
}

pub trait Driver: Send + Sync {
    /// e.g. "source:webhook", "source:poll", "source:interval", "sink".
    fn kind(&self) -> &'static str;
    /// One-line description for the panel / MCP.
    fn about(&self) -> &'static str;
    /// Blocking; loops until `ctx.running` clears. Returning Err triggers a
    /// supervised restart.
    fn run(&self, ctx: &Ctx) -> Result<(), String>;
    /// One synchronous end-to-end check of THIS instance's config — reach the
    /// remote side with the real credentials, touch nothing (no publish, no
    /// data written). The admin's "does my secret and my network work?"
    /// button. Default: the driver has no probe.
    fn probe(&self, _ctx: &Ctx) -> Result<String, String> {
        Err("this driver has no test probe".into())
    }
    /// What a sink has a place for beside the body: a key, headers, a time,
    /// the emit's id (ADR-0043, point 3). Its manifest's `OPTIONS` may name
    /// those it sends among them, or say `"body"`. The runtime refuses to
    /// start a flow that sets a part on a subject a sink reads without
    /// sending it. Default: the body alone, as every source and most sinks.
    fn carries(&self) -> envelope::Carries {
        envelope::Carries::NOTHING
    }
    /// What a sink sends of it when its manifest's `OPTIONS` says nothing.
    /// Default: all it has a place for. A sink that hands the parts to a
    /// command of the operator's sends none unless the manifest says the
    /// command reads them (`exec-sink`).
    fn carries_by_default(&self) -> envelope::Carries {
        self.carries()
    }
    /// The subject a sink reads when its manifest names none, if it has one.
    fn default_subject(&self) -> Option<&'static str> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_headers_doc() {
        let mut m = Map::new();
        m.insert(
            "HEADERS".into(),
            json!({"Authorization": "Bearer x", "X-N": 42}),
        );
        let cfg = Config(m);
        // non-string values are ignored, string ones pass through
        assert_eq!(cfg.headers(), vec![("Authorization".to_string(), "Bearer x".to_string())]);
        assert!(Config::default().headers().is_empty());
    }

    #[test]
    fn a_number_may_be_written_as_a_text_and_nothing_else_is_one() {
        let cfg = |v: Value| Config(v.as_object().cloned().unwrap());
        let c = cfg(json!({"A": " 9 ", "B": "ten", "C": 0, "D": null, "E": -1, "F": 1.5, "G": 7}));
        assert_eq!(["A", "B", "G", "H"].map(|key| c.u64_or(key, 3)), [9, 3, 7, 3]);
        assert_eq!(["A", "C", "D", "H"].map(|key| c.whole(key, 3, 0)), [Ok(9), Ok(0), Ok(3), Ok(3)]);
        assert_eq!(c.whole("C", 3, 1), Err("C is a whole number, 1 or more, not 0".into()));
        assert_eq!(c.whole("B", 3, 0), Err("B is a whole number, 0 or more, not \"ten\"".into()));
        assert!(c.whole("E", 3, 0).is_err() && c.whole("F", 3, 0).is_err());
    }

    /// A number that was computed, an average for one, has up to 17 digits:
    /// what reads a payload and writes it again keeps each of them.
    #[test]
    fn a_number_is_written_as_it_was_read() {
        for number in ["61.236000000000004", "57.928000000000004", "0.30000000000000004", "1.7976931348623157e+308", "-2.5", "42"] {
            let read: Value = serde_json::from_str(&format!(r#"{{"v":{number}}}"#)).unwrap();
            assert_eq!(read.to_string(), format!(r#"{{"v":{number}}}"#));
        }
    }
}
