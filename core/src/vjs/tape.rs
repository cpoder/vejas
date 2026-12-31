//! What the two runs of a tool that acts share (ADR-0045): the preview, which
//! stops at the call that acts, and the action, which a person approved. The
//! action takes from the preview's tape what the preview took from outside, and
//! acts only if the digest of its way is the preview's.

use std::collections::VecDeque;
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Map, Value};
use vejas_connector::hold::Pace;

use crate::connectors::answer::Failure;

/// A call as the code wrote it.
#[derive(Clone, Debug)]
pub(crate) struct Call {
    pub service: String,
    pub args: Map<String, Value>,
}

/// What a run took from outside, in the order it took it.
#[derive(Clone, Debug)]
pub(crate) enum Taken {
    /// A read, asked `at` this second of 1970.
    Answer { call: Call, at: u64, answer: Result<Map<String, Value>, Failure> },
    /// What `seen` said of `key`.
    Seen { key: String, held: bool },
}

pub(crate) fn to_json(tape: &[Taken]) -> Value {
    let taken = |taken: &Taken| match taken {
        Taken::Seen { key, held } => json!({"seen": key, "held": held}),
        Taken::Answer { call, at, answer } => {
            let mut doc = json!({"service": call.service, "args": call.args, "at": at});
            match answer {
                Ok(answer) => doc["ok"] = json!(answer),
                Err(failure) => doc["failed"] = failure_json(failure),
            }
            doc
        }
    };
    Value::Array(tape.iter().map(taken).collect())
}

pub(crate) fn from_json(tape: &Value) -> Result<Vec<Taken>, String> {
    let taken = |doc: &Value| {
        if let Some(key) = doc.get("seen") {
            return Some(Taken::Seen { key: key.as_str()?.to_string(), held: doc["held"].as_bool()? });
        }
        let call = Call { service: doc["service"].as_str()?.to_string(), args: doc["args"].as_object()?.clone() };
        let answer = match doc.get("ok") {
            Some(answer) => Ok(answer.as_object()?.clone()),
            None => Err(failure_of(&doc["failed"])?),
        };
        Some(Taken::Answer { call, at: doc["at"].as_u64()?, answer })
    };
    let tape = tape.as_array().ok_or("a tape is a list")?;
    tape.iter().map(|doc| taken(doc).ok_or_else(|| "a tape holds an entry that cannot be read".to_string())).collect()
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// The check of a `HEALTH_URL` is not kept: only a flow on the bus, which holds
/// its message, asks it.
fn failure_json(f: &Failure) -> Value {
    let hold = f.hold.as_ref().map(|p| json!({"attempts": p.attempts, "delay_ms": millis(p.delay), "max_ms": millis(p.max)}));
    json!({
        "error": f.error, "service": f.service, "status": f.status, "retry": f.retry,
        "timed_out": f.timed_out, "attempts": f.attempts, "delay_ms": millis(f.delay), "hold": hold,
    })
}

fn failure_of(doc: &Value) -> Option<Failure> {
    let time = |doc: &Value, name: &str| doc[name].as_u64().map(Duration::from_millis);
    let hold = match &doc["hold"] {
        Value::Null => None,
        p => Some(Pace { attempts: p["attempts"].as_i64()?, delay: time(p, "delay_ms")?, max: time(p, "max_ms")?, health: None }),
    };
    Some(Failure {
        error: doc["error"].as_str()?.to_string(),
        service: doc["service"].as_str()?.to_string(),
        status: match &doc["status"] {
            Value::Null => None,
            status => Some(u16::try_from(status.as_u64()?).ok()?),
        },
        retry: doc["retry"].as_bool()?,
        timed_out: doc["timed_out"].as_bool()?,
        attempts: doc["attempts"].as_i64()?,
        delay: time(doc, "delay_ms")?,
        hold,
    })
}

/// A piece of a part of the digest, as JSON.
pub(super) fn piece<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

/// The running digest of a run's way.
#[derive(Clone)]
pub(super) struct Went(ring::digest::Context);

impl Went {
    fn new() -> Went {
        Went(ring::digest::Context::new(&ring::digest::SHA256))
    }

    /// The tag, then each piece, each with its length before it. A tag has
    /// always as many pieces.
    pub(super) fn part(&mut self, tag: &str, pieces: &[Vec<u8>]) {
        for bytes in std::iter::once(tag.as_bytes()).chain(pieces.iter().map(Vec::as_slice)) {
            self.0.update(&(bytes.len() as u64).to_be_bytes());
            self.0.update(bytes);
        }
    }

    pub(super) fn hex(&self) -> String {
        self.0.clone().finish().as_ref().iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// What an engine of these two kinds holds.
pub(crate) struct Acting {
    /// Written by a preview, taken from its front by an action.
    pub(super) tape: VecDeque<Taken>,
    pub(super) went: Went,
    /// The preview's digest: an action has one, a preview none.
    pub(super) expected: Option<String>,
    /// The call a preview stopped at, or the one an action made.
    pub(super) act: Option<Call>,
}

impl Acting {
    pub(crate) fn preview() -> Acting {
        Acting { tape: VecDeque::new(), went: Went::new(), expected: None, act: None }
    }

    pub(crate) fn action(tape: Vec<Taken>, went: String) -> Acting {
        Acting { tape: tape.into(), went: Went::new(), expected: Some(went), act: None }
    }

    /// Whether an action has taken its whole tape and gone as its preview.
    pub(super) fn as_previewed(&self) -> bool {
        self.tape.is_empty() && self.expected.as_deref() == Some(self.went.hex().as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tape_comes_back_from_its_json_as_it_was() {
        let mut numbers = vec![json!(1e23), json!(5e-324), json!(-0.0), json!(9_007_199_254_740_993u64), json!(1u64 << 63)];
        let mut bits = 0x9E37_79B9_7F4A_7C15u64;
        while numbers.len() < 1005 {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            let drawn = f64::from_bits(bits);
            if drawn.is_finite() {
                numbers.push(json!(drawn));
            }
        }
        let args = Map::from_iter([("n".to_string(), Value::Array(numbers))]);
        let call = Call { service: "crm:get".into(), args: args.clone() };
        let failure = Failure {
            error: "crm:get: HTTP 503".into(),
            service: "crm:get".into(),
            status: Some(503),
            retry: true,
            timed_out: true,
            attempts: 7,
            delay: Duration::from_millis(1500),
            hold: Some(Pace { attempts: 3, delay: Duration::from_millis(20), max: Duration::from_secs(60), health: None }),
        };
        let bare = Failure { status: None, hold: None, ..failure.clone() };
        let tape = vec![
            Taken::Answer { call: call.clone(), at: 1_800_000_000, answer: Ok(args) },
            Taken::Answer { call: call.clone(), at: 1, answer: Err(failure) },
            Taken::Answer { call, at: 2, answer: Err(bare) },
            Taken::Seen { key: "close:7".into(), held: true },
        ];
        let text = to_json(&tape).to_string();
        let back = from_json(&serde_json::from_str(&text).unwrap()).unwrap();
        assert_eq!(format!("{back:?}"), format!("{tape:?}"));
        assert_eq!(to_json(&back).to_string(), text);
        for broken in [json!({}), json!([{"seen": 1}]), json!([{"service": "a", "args": {}, "at": 1}])] {
            assert!(from_json(&broken).is_err(), "{broken}");
        }
    }
}
