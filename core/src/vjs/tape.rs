//! What the two runs of a tool that acts share (ADR-0045): the preview, which
//! stops at the call that acts, and the action, which a person approved. The
//! action takes from the preview's tape what the preview took from outside, and
//! acts only if the digest of its way is the preview's.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::{json, Map, Value};
use vejas_connector::hold::Pace;

use super::{ctx_of, exec_block, start, taken, tool_calls_max, Calls, Ctx, Declared, Engine, Program};
use crate::connectors::answer::{self, Failure};
use crate::tool_reach::Snapshot;

const DIFFERS: &str = "the run does not go as its preview went";

/// A call of a service, by its resolved name: `package:service`.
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
        "error": f.error, "service": f.service, "status": f.status, "code": f.code, "left": f.left, "retry": f.retry,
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
        code: match &doc["code"] {
            Value::Null => None,
            code => Some(code.as_str()?.to_string()),
        },
        left: doc["left"].as_bool()?,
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
    /// The name that the code calls it by.
    pub(super) written: String,
    /// What the call of an action gave: the status that its service took, if
    /// it answers with one, or its failure.
    pub(super) gave: Option<Result<Option<u16>, Failure>>,
}

impl Acting {
    pub(crate) fn preview() -> Acting {
        Acting { tape: VecDeque::new(), went: Went::new(), expected: None, act: None, written: String::new(), gave: None }
    }

    pub(crate) fn action(tape: Vec<Taken>, went: String) -> Acting {
        Acting { tape: tape.into(), went: Went::new(), expected: Some(went), act: None, written: String::new(), gave: None }
    }

    /// Whether an action has taken its whole tape and gone as its preview.
    pub(super) fn as_previewed(&self) -> bool {
        self.tape.is_empty() && self.expected.as_deref() == Some(self.went.hex().as_str())
    }
}

impl Engine {
    /// An engine for the preview of a tool that acts, or for its action, on
    /// the files checked, as `of_tool`. It makes one run (`run_acting`).
    pub(crate) fn of_action(project_root: PathBuf, caller_pkg: String, snapshot: Arc<Snapshot>, acting: Acting) -> Engine {
        let mut engine = Engine::checked(project_root, caller_pkg, snapshot);
        let left = tool_calls_max();
        engine.calls = match acting.expected {
            None => Calls::Previews { left },
            Some(_) => Calls::Acts { left, acted: false },
        };
        engine.acting = Some(Box::new(acting));
        engine
    }
    /// The digest of the way the run has gone so far.
    pub(crate) fn went(&self) -> Option<String> {
        self.acting.as_ref().map(|acting| acting.went.hex())
    }
    /// The call a preview stopped at, or the one an action made.
    pub(crate) fn act(&self) -> Option<&Call> {
        self.acting.as_ref().and_then(|acting| acting.act.as_ref())
    }
    /// The name that the code gives the call a preview stopped at: the word of
    /// its errors.
    pub(crate) fn act_written(&self) -> Option<&str> {
        self.acting.as_ref().filter(|acting| acting.act.is_some()).map(|acting| acting.written.as_str())
    }
    /// What the call of an action gave, whether a `catch` took it or not: the
    /// status that its service took, or its failure. None: it was not made.
    pub(crate) fn gave(&self) -> Option<&Result<Option<u16>, Failure>> {
        self.acting.as_ref().and_then(|acting| acting.gave.as_ref())
    }
    /// What the preview took from outside.
    pub(crate) fn take_tape(&mut self) -> Vec<Taken> {
        self.acting.as_mut().map(|acting| std::mem::take(&mut acting.tape).into()).unwrap_or_default()
    }
    /// Whether the run is a preview that stopped at its call that acts.
    pub(super) fn stopped(&self) -> bool {
        matches!(self.calls, Calls::Previews { .. }) && self.act().is_some()
    }
    fn holds(&mut self) -> &mut Acting {
        self.acting.as_mut().expect("asked by a preview or an action only")
    }
    /// `answer`, in a preview or an action.
    pub(super) fn acting_answer(
        &mut self,
        name: &str,
        resolved: &Arc<str>,
        declared: &Declared,
        args: &Map<String, Value>,
        hop: Option<&crate::trace::Hop>,
    ) -> Result<Map<String, Value>, String> {
        if !declared.reads {
            if let Some(what) = self.writing {
                return Err(self.meter.end(format!(
                    "{name} acts, and is called in the values of this {what}: call it on a line of its own, after every emit and every remember"
                )));
            }
            // a call that cannot be made is not the act: it fails in both runs
            if let Err(failure) = answer::callable(name, &declared.driver, &declared.config, args) {
                return self.taken(Err(failure));
            }
        }
        let kind = if declared.reads { "read" } else { "act" };
        self.holds().went.part(kind, &[piece(resolved), piece(args)]);
        let call = || Call { service: resolved.to_string(), args: args.clone() };
        match self.calls {
            Calls::Previews { .. } if !declared.reads => {
                self.holds().act = Some(call());
                self.holds().written = name.to_string();
                Err(self.meter.end(format!("{name} acts: the run stops before it")))
            }
            Calls::Previews { left } => {
                self.calls = Calls::Previews { left: self.one_call_less(left, name)? };
                let at = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
                let answer = self.reach(name, resolved, declared, args, hop, false);
                self.holds().tape.push_back(Taken::Answer { call: call(), at, answer: answer.clone() });
                self.taken(answer)
            }
            Calls::Acts { acted: false, .. } if declared.reads => match self.holds().tape.pop_front() {
                Some(Taken::Answer { answer, .. }) => self.taken(answer),
                _ => Err(self.meter.end(DIFFERS.to_string())),
            },
            Calls::Acts { left, acted: false } => {
                if !self.holds().as_previewed() {
                    return Err(self.meter.end(DIFFERS.to_string()));
                }
                // from here, whatever the call gives, the run has acted; what
                // it gives is noted here, where no `catch` hides it
                self.calls = Calls::Acts { left, acted: true };
                self.holds().act = Some(call());
                let answer = self.reach(name, resolved, declared, args, hop, true);
                // a database answers with no status
                let status = |answer: &Map<String, Value>| answer.get("status").and_then(Value::as_u64).and_then(|s| u16::try_from(s).ok());
                self.holds().gave = Some(answer.as_ref().map(status).map_err(Failure::clone));
                self.taken(answer)
            }
            Calls::Acts { left, acted: true } => {
                if !declared.reads {
                    return Err(self.meter.end(format!("a run acts once: {name} is not called")));
                }
                self.calls = Calls::Acts { left: self.one_call_less(left, name)?, acted: true };
                let answer = self.reach(name, resolved, declared, args, hop, false);
                self.taken(answer)
            }
            Calls::Made | Calls::Shown | Calls::Reads { .. } => unreachable!("no tape under these"),
        }
    }
    /// `seen`, in a preview or an action.
    pub(super) fn acting_seen(&mut self, key: &str) -> Result<bool, String> {
        self.holds().went.part("seen", &[piece(key)]);
        match self.calls {
            Calls::Acts { acted: false, .. } => match self.holds().tape.pop_front() {
                Some(Taken::Seen { held: true, .. }) => Ok(true),
                // a no is asked again: a run may have remembered the key since
                Some(Taken::Seen { held: false, .. }) => match self.remembered(key) {
                    Ok(false) => Ok(false),
                    Ok(true) => Err(self.meter.end(format!("\"{key}\" was remembered since the card was made: nothing was made"))),
                    Err(why) => Err(self.meter.end(why)),
                },
                _ => Err(self.meter.end(DIFFERS.to_string())),
            },
            Calls::Previews { .. } => {
                // a memory that did not answer is nothing a card can show
                let held = self.remembered(key).map_err(|why| self.meter.end(why))?;
                self.holds().tape.push_back(Taken::Seen { key: key.to_string(), held });
                Ok(held)
            }
            _ => self.remembered(key),
        }
    }
}

/// `run_with` for a preview or an action: what the run holds comes back also
/// when it stopped or failed. A preview that stopped at its call that acts has
/// not failed (`Engine::act`). An action that ends without acting has to have
/// gone as its preview, before anything it holds is sent.
pub(crate) fn run_acting(prog: &Program, event: &Value, given: Map<String, Value>, engine: &mut Engine) -> (Ctx, Result<(), String>) {
    start(engine);
    let mut ctx = ctx_of(prog, event, given);
    let mut ran = match &prog.event {
        Some(model) => taken(prog, model, event, engine),
        None => Ok(()),
    }
    .and_then(|()| exec_block(&prog.stmts, &mut ctx, engine));
    engine.meter.release();
    if engine.stopped() {
        ran = Ok(());
    } else if ran.is_ok() && matches!(engine.calls, Calls::Acts { acted: false, .. }) && !engine.holds().as_previewed() {
        ran = Err(DIFFERS.to_string());
    }
    (ctx, ran)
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
            code: Some("40001".into()),
            left: true,
            retry: true,
            timed_out: true,
            attempts: 7,
            delay: Duration::from_millis(1500),
            hold: Some(Pace { attempts: 3, delay: Duration::from_millis(20), max: Duration::from_secs(60), health: None }),
        };
        let bare = Failure { status: None, left: false, hold: None, ..failure.clone() };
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
