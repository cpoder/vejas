//! `exec-rpc`: a program kept running, one request on a line of its standard
//! input, one answer on a line of its standard output, served over NATS
//! request/reply (ADR-0011, ADR-0014). The program takes one request at a
//! time, and an answer goes to the caller of that request or to nobody: a
//! program that is late, or ends, is stopped and started again before it is
//! given another.

use std::io::Write;
use std::process::Stdio;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use serde::de::IgnoredAny;
use serde_json::{json, Value};

use crate::bus;
use crate::connectors::drivers::exec::excerpt;
use crate::connectors::drivers::lines::{self, Line};
use crate::connectors::process::{shell, Group};
use crate::connectors::{Ctx, Driver};

/// `TIMEOUT_MS` and `READY_MS`, when the manifest has none.
const TIMEOUT_MS: u64 = 30_000;
const READY_MS: u64 = 5_000;

/// How long a wait goes without a look at the stop flag and at the program.
const LOOK: Duration = Duration::from_millis(250);

/// The bound on a line when the bus does not say what it takes: `probe` alone.
const PROBE_LINE: usize = 8 << 20;

/// What a manifest says of its program.
struct Settings {
    cmd: String,
    env: Vec<(String, String)>,
    within: Duration,
    ready: Duration,
}

impl Settings {
    fn of(ctx: &Ctx) -> Result<Settings, String> {
        // a year at most: an instant further on may not exist
        let millis = |key, default, least| {
            ctx.config.whole(key, default, least).map(|ms| Duration::from_millis(ms.min(31_536_000_000)))
        };
        Ok(Settings {
            cmd: ctx.config.str("CMD").ok_or("CMD required")?,
            env: ctx.config.env_vars(),
            within: millis("TIMEOUT_MS", TIMEOUT_MS, 1)?,
            ready: millis("READY_MS", READY_MS, 0)?,
        })
    }
}

/// Why the program gave no line.
#[derive(Debug)]
enum Silent {
    /// None within the time.
    Late,
    /// It ended, or closed its output.
    Ended,
    /// The unit is to stop.
    Stopped,
}

/// One run of the program. What it was asked and what it says are its own: a
/// run that is stopped feeds no other.
struct Program {
    group: Group,
    /// To the thread that writes on its standard input, so that a program that
    /// does not read holds nobody.
    requests: Sender<Vec<u8>>,
    lines: Receiver<Line>,
    /// Whether its ready line may still come: its first line, when that is no
    /// JSON or has `ready` true.
    first: bool,
    /// The lines that answered no request: the first one is named on the log,
    /// the others are counted until the program is let go.
    unasked: u64,
    /// The last of them, masked.
    said: String,
    name: String,
}

impl Drop for Program {
    fn drop(&mut self) {
        if self.unasked > 1 {
            eprintln!("[{}] {} lines that answered no request were dropped", self.name, self.unasked);
        }
    }
}

impl Program {
    fn start(name: &str, settings: &Settings, most: usize) -> Result<Program, String> {
        // a drop, an error's among them, kills the group
        let mut group = Group::spawn(
            shell(&settings.cmd)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .envs(settings.env.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
        )
        .map_err(|e| e.to_string())?;
        let mut stdin = group.child().stdin.take().ok_or("no child stdin")?;
        let stdout = group.child().stdout.take().ok_or("no child stdout")?;
        let (requests, asked) = channel::<Vec<u8>>();
        thread::spawn(move || {
            for request in asked {
                if stdin.write_all(&request).and_then(|()| stdin.flush()).is_err() {
                    break;
                }
            }
        });
        let lines = lines::read_ahead(stdout, name.to_string(), most);
        let (unasked, said, name) = (0, String::new(), name.to_string());
        Ok(Program { group, requests, lines, first: true, unasked, said, name })
    }

    /// The next line that is not blank.
    fn line(&mut self, ctx: &Ctx, until: Instant) -> Result<Line, Silent> {
        let mut ended = false;
        loop {
            if !ctx.alive() {
                return Err(Silent::Stopped);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Silent::Late);
            }
            match self.lines.recv_timeout(left.min(LOOK)) {
                Ok(Line::Whole(line)) if line.trim_ascii().is_empty() => {}
                Ok(line) => return Ok(line),
                // one more look for what it wrote before it ended: a process it
                // left behind may hold its output open
                Err(RecvTimeoutError::Timeout) if self.group.ended().is_some() => {
                    if std::mem::replace(&mut ended, true) {
                        return Err(Silent::Ended);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Err(Silent::Ended),
            }
        }
    }

    /// Whether `line` is the ready line.
    fn is_ready(&mut self, line: &Line) -> bool {
        let Line::Whole(line) = line else { return false };
        let ready = self.first
            && serde_json::from_slice::<Value>(line).map_or(true, |line| line.get("ready") == Some(&Value::Bool(true)));
        if ready {
            self.first = false;
        }
        ready
    }

    /// A line that no request is waiting for is dropped.
    fn unasked(&mut self, line: Line) {
        if self.is_ready(&line) {
            return;
        }
        let (start, cut) = match &line {
            Line::Whole(line) => (line.as_slice(), false),
            Line::Long { start, .. } => (start.as_slice(), true),
        };
        self.unasked += 1;
        self.said = excerpt(start, cut);
        if self.unasked == 1 {
            eprintln!("[{}] a line that answers no request is dropped: {}", self.name, self.said);
        }
    }

    /// Take what the program said on its own, a few lines at a time so that
    /// one that never stops talking holds nobody.
    fn drain(&mut self) {
        for _ in 0..64 {
            let Ok(line) = self.lines.try_recv() else { break };
            if !matches!(&line, Line::Whole(line) if line.trim_ascii().is_empty()) {
                self.unasked(line);
            }
        }
    }

    /// Wait for the ready line. A program that says none is served all the
    /// same once `within` has passed.
    fn ready(&mut self, ctx: &Ctx, within: Duration) -> Result<(), Silent> {
        let until = Instant::now() + within;
        while self.first {
            match self.line(ctx, until) {
                Ok(line) => self.unasked(line),
                Err(Silent::Late) => break,
                Err(silent) => return Err(silent),
            }
        }
        Ok(())
    }

    /// Give the program one request, and wait `within` at most for its answer.
    fn ask(&mut self, ctx: &Ctx, request: Vec<u8>, within: Duration) -> Result<Line, Silent> {
        self.drain();
        // a program that no longer reads is found by the wait
        let _ = self.requests.send(request);
        let until = Instant::now() + within;
        loop {
            let line = self.line(ctx, until)?;
            if !self.is_ready(&line) {
                self.first = false;
                return Ok(line);
            }
        }
    }

    /// Why a program gave no answer, as its caller is told.
    fn why(&mut self, silent: &Silent, within: Duration) -> String {
        match silent {
            Silent::Late => format!("no answer within {} s", within.as_secs_f64()),
            Silent::Ended => {
                // a moment for the status of one that closed its output first
                let until = Instant::now() + LOOK;
                while self.group.ended().is_none() && Instant::now() < until {
                    thread::sleep(Duration::from_millis(10));
                }
                match self.group.ended() {
                    Some(Some(code)) => format!("the command ended before it answered (exit {code})"),
                    Some(None) => "a signal ended the command before it answered".to_string(),
                    None => "the command closed its output before it answered".to_string(),
                }
            }
            Silent::Stopped => "the connector was stopped before the command answered".to_string(),
        }
    }
}

/// A program that is ready, or served without saying so. None: the unit is to
/// stop.
fn started(ctx: &Ctx, settings: &Settings, most: usize) -> Result<Option<Program>, String> {
    let mut program = Program::start(&ctx.name, settings, most)?;
    match program.ready(ctx, settings.ready) {
        Ok(()) => Ok(Some(program)),
        Err(Silent::Stopped) => Ok(None),
        Err(silent) => {
            let why = program.why(&silent, settings.ready);
            let said = std::mem::take(&mut program.said);
            Err(if said.is_empty() { why } else { format!("{why}, after: {said}") })
        }
    }
}

/// A request as one line of the program's input; what is not JSON never
/// reaches it. JSON takes a line break between two tokens only, so the text
/// without them is the same request.
fn one_line(request: &[u8]) -> Result<Vec<u8>, String> {
    let why = |e: &dyn std::fmt::Display| format!("the request is not JSON: {e}");
    let text = std::str::from_utf8(request).map_err(|e| why(&e))?;
    serde_json::from_str::<IgnoredAny>(text).map_err(|e| why(&e))?;
    let mut line = text.replace(['\n', '\r'], " ");
    // two separators that JSON takes raw in a text and that some programs
    // read as the end of a line: written as their escapes
    for (raw, code) in [('\u{2028}', "u2028"), ('\u{2029}', "u2029")] {
        if line.contains(raw) {
            line = line.replace(raw, &format!("{}{code}", '\\'));
        }
    }
    line.push('\n');
    Ok(line.into_bytes())
}

/// Answer a request that the program did not answer, and record the failure.
fn refuse(ctx: &Ctx, subject: &str, msg: &bus::Message, why: String) {
    eprintln!("[{}] exec-rpc: {why}", ctx.name);
    if let Err(e) = msg.respond(json!({ "error": why }).to_string()) {
        eprintln!("[{}] exec-rpc: the caller was not answered: {e}", ctx.name);
    }
    ctx.failed(subject, why);
}

pub(super) struct ExecRpc;
impl Driver for ExecRpc {
    fn kind(&self) -> &'static str {
        "rpc:exec"
    }
    fn about(&self) -> &'static str {
        "Runs CMD as a long-running request/reply process (one JSON request per line on stdin -> one JSON reply per line on stdout) and serves it over NATS request/reply on REQUEST_SUBJECT — so MCP tools can drive an interactive connector like SAP (sap_list / sap_describe / sap_call). Keep REQUEST_SUBJECT OUTSIDE the vx.* JetStream subjects (e.g. \"vxrpc.sap\"). ENV = {\"KEY\": secret(\"…\")} is handed to the child environment (secrets never touch argv). One SAP logon is held open and requests are serialized. The program may print one line when it is ready: its first line, if it is not JSON or has \"ready\": true, is that line whenever it comes. It is awaited READY_MS (default 5000), after which requests are served all the same. A line that no request is waiting for is dropped, and the first one of each start is named on the log. A request that is not JSON is answered an error and not given to the program. A program that has not answered after TIMEOUT_MS (default 30000), or that ends, is stopped and started again, and the caller is answered {\"error\": …}. Config: CMD, REQUEST_SUBJECT, ENV (optional), TIMEOUT_MS (optional), READY_MS (optional)."
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let settings = Settings::of(ctx)?;
        let subject = ctx.config.str("REQUEST_SUBJECT").ok_or("REQUEST_SUBJECT required")?;
        if subject.starts_with(&format!("{}.", ctx.subj_root)) {
            return Err(format!(
                "REQUEST_SUBJECT must not be under {}.* (JetStream-captured); use e.g. vxrpc.sap",
                ctx.subj_root
            ));
        }
        let nc = bus::connect(&ctx.nats_url)?;
        // an answer is one message: no longer line is held
        let most = nc.jetstream().max_payload();

        let Some(mut program) = started(ctx, &settings, most)? else { return Ok(()) };
        eprintln!("[{}] exec-rpc: `{}` serving {subject}", ctx.name, settings.cmd);

        // Queue group (not a plain subscribe) so N clustered instances share the
        // requests — exactly one answers each, load-balanced (ADR-0020). Each
        // instance keeps its own child process (e.g. its own SAP logon).
        let mut sub = nc.queue_subscribe(&subject, "vejas")?;
        while ctx.alive() {
            let Ok(msg) = sub.next_timeout(Duration::from_millis(300)) else {
                // Idle timeout: notice if the child died so we restart.
                program.drain();
                if let Some(code) = program.group.ended() {
                    return Err(format!("child exited: {code:?}"));
                }
                continue;
            };
            // A dead letter's replay is for the JetStream consumer the letter
            // died in, never a request (ADR-0015 Amendment C).
            if msg.replay_for().is_some() {
                continue;
            }
            let request = match one_line(&msg.data) {
                Ok(request) => request,
                Err(why) => {
                    refuse(ctx, &subject, &msg, why);
                    continue;
                }
            };
            // a caller that gave up, or asked for no answer, still takes its turn
            match program.ask(ctx, request, settings.within) {
                Ok(Line::Whole(answer)) => {
                    let answer = answer.trim_ascii();
                    match msg.respond(answer) {
                        Ok(()) => ctx.replied(&subject, answer),
                        Err(e) => refuse(ctx, &subject, &msg, format!("the answer was not sent: {e}")),
                    }
                }
                Ok(Line::Long { size, .. }) => {
                    let why = format!("the answer is {size} bytes, more than the bus takes ({most})");
                    refuse(ctx, &subject, &msg, why);
                }
                Err(silent) => {
                    refuse(ctx, &subject, &msg, program.why(&silent, settings.within));
                    if matches!(silent, Silent::Stopped) {
                        break;
                    }
                    // what it would say next answers the request it left
                    drop(program);
                    let Some(next) = started(ctx, &settings, most)? else { break };
                    program = next;
                }
            }
        }
        Ok(())
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let settings = Settings::of(ctx)?;
        let most = bus::connect(&ctx.nats_url).map_or(PROBE_LINE, |nc| nc.jetstream().max_payload());
        let mut program = started(ctx, &settings, most)?.ok_or("the connector is stopped")?;
        let answer = program.ask(ctx, b"{\"op\":\"ping\"}\n".to_vec(), settings.within);
        let line = match answer {
            Ok(Line::Whole(line)) => line,
            Ok(Line::Long { size, .. }) => return Err(format!("ping failed: the answer is {size} bytes")),
            Err(silent) => return Err(format!("ping failed: {}", program.why(&silent, settings.within))),
        };
        let shown = excerpt(line.trim_ascii(), false);
        let ok = serde_json::from_slice::<Value>(&line).map_err(|e| format!("ping failed: {e}: {shown}"))?;
        if ok.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            Ok(format!("ping ok — {shown}"))
        } else {
            Err(format!("ping failed: {shown}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    fn ctx(config: Value) -> Ctx {
        let ctx = Ctx {
            name: "connector:r".into(),
            nats_url: "nats://127.0.0.1:1".into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config: crate::connectors::Config(config.as_object().cloned().unwrap()),
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
        };
        ctx.running.store(true, Ordering::SeqCst);
        ctx
    }

    /// The program `script`, ready or past its ready time.
    fn program(ctx: &Ctx, script: &str, ready_ms: u64) -> Program {
        let settings = Settings {
            cmd: script.into(),
            env: Vec::new(),
            within: Duration::from_secs(5),
            ready: Duration::from_millis(ready_ms),
        };
        started(ctx, &settings, 1024).unwrap().unwrap()
    }

    fn asked(ctx: &Ctx, program: &mut Program, request: &str) -> String {
        match program.ask(ctx, one_line(request.as_bytes()).unwrap(), Duration::from_secs(5)) {
            Ok(Line::Whole(line)) => String::from_utf8(line).unwrap(),
            Ok(Line::Long { size, .. }) => format!("long {size}"),
            Err(silent) => format!("{silent:?}"),
        }
    }

    const ECHO: &str = "while IFS= read -r line; do printf '%s\\n' \"$line\"; done";

    #[test]
    fn a_request_is_one_line_and_what_is_not_json_is_none() {
        let line = |text: &str| one_line(text.as_bytes()).map(|line| String::from_utf8(line).unwrap());
        assert_eq!(line("{\r\n \"a\": 12345678901234567890123\n}").unwrap(), "{   \"a\": 12345678901234567890123 }\n");
        let separated = format!("\"a{}b\"", '\u{2028}');
        assert_eq!(line(&separated).unwrap(), format!("\"a{}u2028b\"\n", '\\'));
        for not in ["", " ", "{", "{} {}", "\"a\nb\"", "ping"] {
            let why = line(not).unwrap_err();
            assert!(why.starts_with("the request is not JSON: "), "{not:?}: {why}");
        }
        assert!(one_line(b"\"\xff\"").is_err());
    }

    #[test]
    fn the_ready_line_is_no_answer_whenever_it_comes() {
        let ctx = ctx(json!({}));
        for ready in ["echo ready", "echo '{\"ok\":true,\"ready\":true}'", ":", "sleep 0.5; echo ready"] {
            let mut program = program(&ctx, &format!("{ready}; {ECHO}"), 100);
            assert_eq!(asked(&ctx, &mut program, "{\"n\":1}"), "{\"n\":1}", "{ready}");
            assert_eq!(asked(&ctx, &mut program, "{\"ready\":true}"), "{\"ready\":true}", "{ready}");
        }
    }

    #[test]
    fn a_line_that_no_request_asked_for_answers_none() {
        let ctx = ctx(json!({}));
        let script = "echo ready; while IFS= read -r line; do printf '%s\\n\\n{\"extra\":1}\\n' \"$line\"; done";
        let mut program = program(&ctx, script, 2000);
        for n in 1..4 {
            let request = format!("{{\"n\":{n}}}");
            assert_eq!(asked(&ctx, &mut program, &request), request);
            thread::sleep(Duration::from_millis(100));
        }
    }

    #[test]
    fn a_program_that_is_late_or_ends_gives_no_answer() {
        let ctx = ctx(json!({}));
        let mut late = program(&ctx, "echo ready; sleep 30", 2000);
        let silent = late.ask(&ctx, b"{}\n".to_vec(), Duration::from_millis(300)).err().unwrap();
        assert_eq!(late.why(&silent, Duration::from_secs(30)), "no answer within 30 s");
        let mut gone = program(&ctx, "echo ready; read line; exit 3", 2000);
        let silent = gone.ask(&ctx, b"{}\n".to_vec(), Duration::from_secs(5)).err().unwrap();
        assert_eq!(gone.why(&silent, Duration::ZERO), "the command ended before it answered (exit 3)");
        // a child that it left holds its output
        let mut left = program(&ctx, "echo ready; read line; sleep 30 & exit 0", 2000);
        assert_eq!(asked(&ctx, &mut left, "{}"), "Ended");
    }

    #[test]
    fn a_program_that_does_not_read_and_an_answer_too_long() {
        let ctx = ctx(json!({}));
        let mut deaf = program(&ctx, "echo ready; sleep 30", 2000);
        let request = format!("\"{}\"\n", "x".repeat(1 << 20)).into_bytes();
        assert!(matches!(deaf.ask(&ctx, request, Duration::from_millis(300)), Err(Silent::Late)));
        let mut long = program(&ctx, "echo ready; read line; printf '%2000s\\n' x", 2000);
        assert_eq!(asked(&ctx, &mut long, "{}"), "long 2000");
    }

    #[test]
    fn a_probe_of_a_program_that_never_answers_ends() {
        let ctx = ctx(json!({"CMD": "sleep 30", "READY_MS": 100, "TIMEOUT_MS": 200}));
        let began = Instant::now();
        assert_eq!(ExecRpc.probe(&ctx).unwrap_err(), "ping failed: no answer within 0.2 s");
        assert!(began.elapsed() < Duration::from_secs(5));
    }
}
