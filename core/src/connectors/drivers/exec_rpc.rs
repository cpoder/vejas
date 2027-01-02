//! `exec-rpc`: a program kept running, one request on a line of its standard
//! input, one answer on a line of its standard output, served over NATS
//! request/reply (ADR-0011, ADR-0014). The program takes one request at a
//! time, and an answer goes to the caller of that request or to nobody: a
//! program that is late, or ends, is stopped and started again before it is
//! given another.

use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::process::{ChildStdout, Stdio};
use std::sync::mpsc::{channel, Sender};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nix::poll::{poll, PollFd, PollFlags, PollTimeout};
use serde::de::IgnoredAny;
use serde_json::{json, Value};
use vejas_connector::settings::{needed, setting, whole, Kind, Setting, DAY_MS};

use crate::bus;
use crate::connectors::drivers::exec::{excerpt, left_alone, named, NOPERM, STARTED_LATER};
use crate::connectors::drivers::lines::{Cutter, Line};
use crate::connectors::process::{shell, Group};
use crate::connectors::{Ctx, Driver};
use crate::units::Owing;

/// `TIMEOUT_MS` and `READY_MS`, when the manifest has none.
const TIMEOUT_MS: u64 = 30_000;
const READY_MS: u64 = 5_000;

/// Up to what a program that had said nothing when a request was late is given
/// to say it is ready, at its next start.
const READY_MOST: Duration = Duration::from_secs(60);

/// How long a wait goes without a look at the stop flag and at the program.
const LOOK: Duration = Duration::from_millis(250);

/// How long, and over how many bytes, what the program wrote on its own is
/// read before a request is given up.
const DRAIN_FOR: Duration = Duration::from_secs(1);
const DRAIN_MOST: usize = 8 << 20;

/// Once it had written something, how long its output stays empty before it is
/// taken to have stopped: a writer that waited on a full pipe, or one that
/// never stops, is not heard from at every instant. A quiet program costs no
/// wait.
const SETTLE: Duration = Duration::from_millis(5);

/// The same where it had written enough to fill its output: it may wait to
/// write the rest, and a machine with much to do gives it its turn late. A
/// write that does not fit in a pipe's last page goes on the next one, so half
/// of what a pipe can hold may fill it.
const SETTLE_FULL: Duration = Duration::from_millis(100);
const FULL: usize = 32 << 10;

/// What is read of the program's output at a time.
const CHUNK: usize = 64 << 10;

/// How long the callers that still wait are given their error, within the time
/// a stop has.
const LAST_WORDS: Duration = Duration::from_secs(1);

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
        let millis = |key| ctx.config.whole(key).map(Duration::from_millis);
        Ok(Settings {
            cmd: ctx.config.need("CMD")?,
            env: ctx.config.fields("ENV"),
            within: millis("TIMEOUT_MS")?,
            ready: millis("READY_MS")?,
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
    /// It writes faster than what it wrote on its own can be read: it was not
    /// given the request.
    Chatty,
}

/// One run of the program. What it was asked and what it says are its own: a
/// run that is stopped feeds no other.
struct Program {
    group: Group,
    /// To the thread that writes on its standard input, so that a program that
    /// does not read holds nobody.
    requests: Sender<Vec<u8>>,
    /// Its standard output, read here so that "nothing is left to read" is
    /// known. None once it is closed.
    out: Option<ChildStdout>,
    /// What was read of it and not yet cut into lines: `chunk[at..read]`.
    chunk: Vec<u8>,
    at: usize,
    read: usize,
    cutter: Cutter,
    /// The line that has begun began before the last request was written: it
    /// answers none.
    stale: bool,
    /// Whether its ready line may still come: its first line, when that is no
    /// JSON or has `ready` true.
    first: bool,
    /// Whether it has written anything since its start.
    heard: bool,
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
        Ok(Program {
            group,
            requests,
            out: Some(stdout),
            chunk: vec![0; CHUNK],
            at: 0,
            read: 0,
            cutter: Cutter::new(most),
            stale: false,
            first: true,
            heard: false,
            unasked: 0,
            said: String::new(),
            name: name.to_string(),
        })
    }

    /// The next line that was read whole, the stale one dropped.
    fn cut(&mut self) -> Option<Line> {
        while self.at < self.read {
            let (used, line) = self.cutter.feed(&self.chunk[self.at..self.read]);
            self.at += used;
            let Some(line) = line else { continue };
            if !std::mem::take(&mut self.stale) {
                return Some(line);
            }
            self.unasked(line);
        }
        None
    }

    /// Wait `wait` at most for output, and read what there is: how many bytes,
    /// none when there is nothing yet or no more to come (`out` is then None).
    fn fill(&mut self, wait: Duration) -> usize {
        let Some(out) = &mut self.out else { return 0 };
        // up to the millisecond, so that a short wait is no busy one
        let millis = u16::try_from(wait.as_micros().div_ceil(1000)).unwrap_or(u16::MAX);
        let mut polled = [PollFd::new(out.as_fd(), PollFlags::POLLIN)];
        // nothing to read, or a signal cut the wait short
        if !matches!(poll(&mut polled, PollTimeout::from(millis)), Ok(1..)) {
            return 0;
        }
        match out.read(&mut self.chunk) {
            Ok(n) if n > 0 => {
                self.heard = true;
                (self.at, self.read) = (0, n);
                return n;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => return 0,
            Ok(_) => {}
            Err(e) => eprintln!("[{}] the command's output cannot be read: {e}", self.name),
        }
        self.out = None;
        0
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
            match self.cut() {
                Some(Line::Whole(line)) if line.trim_ascii().is_empty() => {}
                Some(line) => return Ok(line),
                None if self.fill(left.min(LOOK)) > 0 => {}
                None if self.out.is_none() => {
                    // it may have ended in the middle of its last line, which
                    // is an answer only if it is JSON to its end
                    let last = self.cutter.end().filter(|last| {
                        let whole = |last| serde_json::from_slice::<IgnoredAny>(last).is_ok();
                        !self.stale && !matches!(last, Line::Whole(last) if !whole(last))
                    });
                    return last.ok_or(Silent::Ended);
                }
                // one more look for what it wrote before it ended: a process it
                // left behind may hold its output open
                None if self.group.ended().is_some() => {
                    if std::mem::replace(&mut ended, true) {
                        return Err(Silent::Ended);
                    }
                }
                None => {}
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
            Line::Whole(line) | Line::Unended(line) => (line.as_slice(), false),
            Line::Long { start, .. } => (start.as_slice(), true),
        };
        self.unasked += 1;
        self.said = excerpt(start, cut);
        if self.unasked == 1 {
            eprintln!("[{}] a line that answers no request is dropped: {}", self.name, self.said);
        }
    }

    /// Read all that the program has written on its own, to the last byte,
    /// and drop it. False when it writes without end.
    fn drain(&mut self) -> bool {
        let began = Instant::now();
        let mut bytes = self.read - self.at;
        let mut wait = Duration::ZERO;
        loop {
            while let Some(line) = self.cut() {
                if !matches!(&line, Line::Whole(line) if line.trim_ascii().is_empty()) {
                    self.unasked(line);
                }
            }
            if began.elapsed() >= DRAIN_FOR || bytes >= DRAIN_MOST {
                return false;
            }
            match self.fill(wait) {
                0 => break,
                n => {
                    bytes += n;
                    wait = if bytes < FULL { SETTLE } else { SETTLE_FULL };
                }
            }
        }
        self.stale = self.cutter.begun();
        true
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
        if !self.drain() {
            return Err(Silent::Chatty);
        }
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
            Silent::Late if self.heard => format!("no answer within {} s", within.as_secs_f64()),
            Silent::Late => format!(
                "no answer within {} s, and the command had said nothing since its start (READY_MS is how long its \
                 ready line is awaited)",
                within.as_secs_f64()
            ),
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
            Silent::Chatty => "the command keeps writing on its standard output between requests: only answers go \
                               there, the rest on standard error"
                .to_string(),
        }
    }
}

/// The time a silent program is given at its next start: twice as long, up to
/// `READY_MOST`, or what the manifest says if that is more.
fn longer(ready: Duration) -> Duration {
    (ready.max(Duration::from_millis(READY_MS)) * 2).min(READY_MOST).max(ready)
}

/// Why a run of the program ended, and whether its system refused the
/// credential (status 77).
#[derive(Debug)]
struct Ends {
    why: String,
    refused: bool,
}

impl From<String> for Ends {
    fn from(why: String) -> Ends {
        Ends { why, refused: false }
    }
}

/// A run that failed ends the driver with its error. One whose credential was
/// refused is waited out here: the program is then started again.
fn failed(ctx: &Ctx, subject: &str, ends: Ends) -> Result<(), String> {
    if !ends.refused {
        return Err(ends.why);
    }
    let why = format!("{}; {STARTED_LATER}", ends.why);
    eprintln!("[{}] exec-rpc: {why}", ctx.name);
    ctx.failed(subject, why);
    left_alone(ctx);
    Ok(())
}

/// A program that is ready, or served without saying so after `within`. None:
/// the unit is to stop.
fn started(ctx: &Ctx, settings: &Settings, within: Duration, most: usize) -> Result<Option<Program>, Ends> {
    let mut program = Program::start(&ctx.name, settings, most)?;
    match program.ready(ctx, within) {
        Ok(()) => Ok(Some(program)),
        Err(Silent::Stopped) => Ok(None),
        Err(silent) => {
            let why = program.why(&silent, within);
            let refused = program.group.ended() == Some(Some(NOPERM));
            let said = std::mem::take(&mut program.said);
            Err(Ends { why: if said.is_empty() { why } else { format!("{why}, after: {said}") }, refused })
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

/// How far the clocks of two machines may be apart: a request is late past it.
const CLOCKS: Duration = Duration::from_secs(1);

/// How long ago the caller of a request stopped waiting, when that is past
/// [`CLOCKS`]: `until` is its header [`bus::Bus::EXPIRES`]. None for a request
/// that says nothing of it.
fn late_by(until: Option<&str>, now: SystemTime) -> Option<Duration> {
    let until = Duration::from_millis(until?.trim().parse().ok()?);
    now.duration_since(UNIX_EPOCH).ok()?.checked_sub(until).filter(|late| *late > CLOCKS)
}

/// Answer a request that the program did not answer, and record the failure.
fn refuse(ctx: &Ctx, subject: &str, msg: &bus::Message, why: String) {
    eprintln!("[{}] exec-rpc: {why}", ctx.name);
    if let Err(e) = msg.respond(json!({ "error": why }).to_string()) {
        eprintln!("[{}] exec-rpc: the caller was not answered: {e}", ctx.name);
    }
    ctx.failed(subject, why);
}

/// Give the program the requests of `sub`, one at a time, until the unit is to
/// stop, or for an error that ends its run.
fn serve(
    ctx: &Ctx,
    settings: &Settings,
    subject: &str,
    most: usize,
    sub: &mut bus::Subscription,
    mut program: Program,
) -> Result<(), Ends> {
    let mut ready = settings.ready;
    while ctx.alive() {
        let Ok(msg) = sub.next_timeout(Duration::from_millis(300)) else {
            // Idle timeout: notice if the child died so we restart.
            program.drain();
            if let Some(code) = program.group.ended() {
                return Err(Ends { why: format!("child exited: {code:?}"), refused: code == Some(NOPERM) });
            }
            continue;
        };
        // A dead letter's replay is for the JetStream consumer the letter
        // died in, never a request (ADR-0015 Amendment C).
        if msg.replay_for().is_some() {
            continue;
        }
        if let Some(late) = late_by(msg.header(bus::Bus::EXPIRES), SystemTime::now()) {
            let why = format!("the request came {} s after its caller stopped waiting: it is not run", late.as_secs());
            refuse(ctx, &subject, &msg, why);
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
            Ok(Line::Whole(answer) | Line::Unended(answer)) => {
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
                let why = program.why(&silent, settings.within);
                refuse(ctx, &subject, &msg, why.clone());
                if matches!(silent, Silent::Ended) && program.group.ended() == Some(Some(NOPERM)) {
                    return Err(Ends { why, refused: true });
                }
                match silent {
                    Silent::Stopped => break,
                    // it is as able to answer as before
                    Silent::Chatty => continue,
                    Silent::Late | Silent::Ended => {}
                }
                // one still starting is not to be stopped again at the same point
                if matches!(silent, Silent::Late) && !program.heard {
                    ready = longer(ready);
                }
                // what it would say next answers the request it left
                drop(program);
                let Some(next) = started(ctx, settings, ready, most)? else { break };
                program = next;
            }
        }
    }
    Ok(())
}

/// Answer an error to each request that `sub` still holds: whatever ended the
/// run, a caller is told.
fn turn_away(ctx: &Ctx, mut sub: bus::Subscription, why: &str) {
    if let Err(e) = sub.drain() {
        eprintln!("[{}] exec-rpc: the subscription did not end: {e}", ctx.name);
        return;
    }
    let answer = json!({ "error": why }).to_string();
    let until = Instant::now() + LAST_WORDS;
    let mut told = 0;
    while let Ok(msg) = sub.next_timeout(until.saturating_duration_since(Instant::now())) {
        if msg.replay_for().is_none() && msg.respond(&answer).is_ok() {
            told += 1;
        }
        if Instant::now() >= until {
            break;
        }
    }
    if told > 0 {
        eprintln!("[{}] exec-rpc: {told} requests that waited their turn were answered: {why}", ctx.name);
    }
}

pub(super) struct ExecRpc;
static EXEC_RPC: &[Setting] = &[
    needed("CMD", "the long-running command: one JSON request a line in, one reply a line out"),
    needed("REQUEST_SUBJECT", "where the requests come by NATS request/reply, outside the runtime's subjects (\"vxrpc.sap\")"),
    setting("ENV", Kind::Fields, "handed to CMD's environment, never to its arguments"),
    whole("TIMEOUT_MS", 1, DAY_MS, TIMEOUT_MS, "a program that has not answered by then is stopped and started again"),
    whole("READY_MS", 0, DAY_MS, READY_MS, "how long its ready line (not JSON, or \"ready\": true) is awaited before requests are served"),
];

impl Driver for ExecRpc {
    fn kind(&self) -> &'static str {
        "rpc:exec"
    }
    fn about(&self) -> &'static str {
        "Runs CMD as a long-running request/reply process and serves it over NATS request/reply on REQUEST_SUBJECT, one request at a time, so that MCP tools drive an interactive connector such as SAP. A request that is not JSON is answered an error and not given to the program."
    }
    fn settings(&self) -> &'static [Setting] {
        EXEC_RPC
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let settings = Settings::of(ctx)?;
        let subject = ctx.config.need("REQUEST_SUBJECT")?;
        if subject.starts_with(&format!("{}.", ctx.subj_root)) {
            return Err(format!(
                "REQUEST_SUBJECT must not be under {}.* (JetStream-captured); use e.g. vxrpc.sap",
                ctx.subj_root
            ));
        }
        let nc = bus::connect(&ctx.nats_url)?;
        // an answer is one message: no longer line is held
        let most = nc.jetstream().max_payload();

        let program = match started(ctx, &settings, settings.ready, most) {
            Ok(Some(program)) => program,
            Ok(None) => return Ok(()),
            Err(ends) => return failed(ctx, &subject, ends),
        };
        eprintln!("[{}] exec-rpc: {} serving {subject}", ctx.name, named(&settings.cmd));

        // Queue group (not a plain subscribe) so N clustered instances share the
        // requests — exactly one answers each, load-balanced (ADR-0020). Each
        // instance keeps its own child process (e.g. its own SAP logon).
        let mut sub = nc.queue_subscribe(&subject, "vejas")?;
        // the program is ready and the requests come to it
        ctx.host.works(&ctx.name);
        // a stop of the process waits for the callers to be told
        let owing = Owing::new(&ctx.name);
        let ended = serve(ctx, &settings, &subject, most, &mut sub, program);
        let why = match &ended {
            Ok(()) => "the connector was stopped before the command was asked",
            Err(ends) => &ends.why,
        };
        turn_away(ctx, sub, why);
        let _ = nc.read_by_the_server();
        drop(owing);
        ended.or_else(|ends| failed(ctx, &subject, ends))
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let settings = Settings::of(ctx)?;
        let most = bus::connect(&ctx.nats_url).map_or(PROBE_LINE, |nc| nc.jetstream().max_payload());
        let program = started(ctx, &settings, settings.ready, most).map_err(|ends| ends.why)?;
        let mut program = program.ok_or("the connector is stopped")?;
        let answer = program.ask(ctx, b"{\"op\":\"ping\"}\n".to_vec(), settings.within);
        let line = match answer {
            Ok(Line::Whole(line) | Line::Unended(line)) => line,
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
    use std::os::fd::AsRawFd;
    use std::sync::atomic::Ordering;

    use nix::sys::signal::{killpg, Signal};
    use nix::unistd::Pid;

    use super::*;

    fn ctx(config: Value) -> Ctx {
        let mut given = config.as_object().cloned().unwrap();
        for name in ["CMD", "REQUEST_SUBJECT"] {
            given.entry(name).or_insert_with(|| "x".into());
        }
        let config = vejas_connector::settings::read("exec-rpc", EXEC_RPC, given, &Default::default()).ok().unwrap();
        let ctx = Ctx {
            name: "connector:r".into(),
            place: "connector:r".into(),
            nats_url: "nats://127.0.0.1:1".into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config,
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        };
        ctx.running.store(true, Ordering::SeqCst);
        ctx
    }

    /// The program `script`, ready or past its ready time.
    fn program(ctx: &Ctx, script: &str, ready_ms: u64) -> Program {
        bounded(ctx, script, ready_ms, 1024)
    }

    /// The same, its lines bounded at `most` bytes.
    fn bounded(ctx: &Ctx, script: &str, ready_ms: u64, most: usize) -> Program {
        let settings = Settings {
            cmd: script.into(),
            env: Vec::new(),
            within: Duration::from_secs(5),
            ready: Duration::from_millis(ready_ms),
        };
        started(ctx, &settings, settings.ready, most).unwrap().unwrap()
    }

    fn asked(ctx: &Ctx, program: &mut Program, request: &str) -> String {
        match program.ask(ctx, one_line(request.as_bytes()).unwrap(), Duration::from_secs(5)) {
            Ok(Line::Whole(line) | Line::Unended(line)) => String::from_utf8(line).unwrap(),
            Ok(Line::Long { size, .. }) => format!("long {size}"),
            Err(silent) => format!("{silent:?}"),
        }
    }

    const ECHO: &str = "while IFS= read -r line; do printf '%s\\n' \"$line\"; done";

    /// Lines of 1,001 bytes, more of them than a read and a pipe hold together.
    const MUCH: &str = "seq -f %01000g 200";

    /// How many bytes wait to be read there.
    #[allow(unsafe_code)]
    fn waiting(out: &impl AsFd) -> usize {
        let mut bytes: libc::c_int = 0;
        // SAFETY: FIONREAD writes one c_int, and the descriptor is open for
        // the length of the call.
        let said = unsafe { libc::ioctl(out.as_fd().as_raw_fd(), libc::FIONREAD, &raw mut bytes) };
        assert_eq!(said, 0, "FIONREAD");
        bytes as usize
    }

    /// Wait until `bytes` of what the program writes are there, or until it
    /// has filled its output and waits to write the rest.
    fn written(program: &Program, bytes: usize) {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let piped = waiting(program.out.as_ref().unwrap());
            if piped > 60_000 || program.read - program.at + piped >= bytes {
                return;
            }
            assert!(Instant::now() < until, "{piped} bytes written");
            thread::sleep(Duration::from_millis(1));
        }
    }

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
        // a last line with no line break is an answer only when it is whole
        for (said, answer) in [(r#"{"ok": true}"#, r#"{"ok": true}"#), (r#"{"ok": tr"#, "Ended"), ("  ", "Ended")] {
            let mut last = program(&ctx, &format!("echo ready; read line; printf '%s' '{said}'"), 2000);
            assert_eq!(asked(&ctx, &mut last, "{}"), answer, "{said}");
        }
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
    fn what_was_written_before_a_request_answers_none() {
        let ctx = ctx(json!({}));
        for (before, bytes) in [("seq 200", 692), (MUCH, 200_200), ("printf '%3000s\\n' x", 3001)] {
            let mut program = program(&ctx, &format!("echo ready; {before}; {ECHO}"), 2000);
            written(&program, bytes);
            for n in 0..10 {
                let request = format!("{{\"n\":{n}}}");
                assert_eq!(asked(&ctx, &mut program, &request), request, "{before}");
            }
        }
    }

    /// A program that waited for room in its output writes the rest once it is
    /// given a turn, and a machine with much to do gives it one late.
    #[test]
    fn what_a_program_had_no_room_to_write_answers_none_either() {
        let ctx = ctx(json!({}));
        let mut program = program(&ctx, &format!("echo ready; {MUCH}; {ECHO}"), 2000);
        written(&program, usize::MAX);
        let group = Pid::from_raw(program.group.child().id() as i32);
        killpg(group, Signal::SIGSTOP).unwrap();
        let out = program.out.as_ref().unwrap().as_fd().try_clone_to_owned().unwrap();
        let turn = thread::spawn(move || {
            while waiting(&out) > 0 {
                thread::sleep(Duration::from_millis(1));
            }
            thread::sleep(8 * SETTLE);
            killpg(group, Signal::SIGCONT).unwrap();
        });
        assert_eq!(asked(&ctx, &mut program, "{\"n\":1}"), "{\"n\":1}");
        turn.join().unwrap();
    }

    #[test]
    fn a_line_begun_before_a_request_does_not_answer_it() {
        let ctx = ctx(json!({}));
        let script = "echo ready; printf 'begun '; read -r line; echo ended; printf '%s\\n' \"$line\"";
        let mut program = program(&ctx, script, 2000);
        written(&program, "begun ".len());
        assert_eq!(asked(&ctx, &mut program, "{}"), "{}");
    }

    #[test]
    fn a_program_that_never_stops_writing_is_not_asked() {
        let ctx = ctx(json!({}));
        let mut program = program(&ctx, "echo ready; exec yes", 2000);
        written(&program, usize::MAX);
        let began = Instant::now();
        assert_eq!(asked(&ctx, &mut program, "{}"), "Chatty");
        assert!(began.elapsed() < Duration::from_secs(10), "{:?}", began.elapsed());
    }

    #[test]
    fn an_answer_longer_than_the_pipe_and_one_before_the_end() {
        let ctx = ctx(json!({}));
        let script = "echo ready; read -r line; head -c 300000 /dev/zero | tr '\\0' x; echo";
        let mut long = bounded(&ctx, script, 2000, 1 << 20);
        assert_eq!(asked(&ctx, &mut long, "{}"), "x".repeat(300_000));
        for last in ["echo '{}'", "printf '{}'"] {
            let mut last = program(&ctx, &format!("echo ready; read -r line; {last}; exit 0"), 2000);
            assert_eq!(asked(&ctx, &mut last, "1"), "{}");
        }
        let mut blank = program(&ctx, "echo ready; read -r line; printf '  '", 2000);
        assert_eq!(asked(&ctx, &mut blank, "1"), "Ended");
    }

    #[test]
    fn a_silent_program_is_given_longer_at_its_next_start() {
        let secs = Duration::from_secs;
        let starts: Vec<_> = std::iter::successors(Some(secs(5)), |ready| Some(longer(*ready))).take(6).collect();
        assert_eq!(starts, [5, 10, 20, 40, 60, 60].map(secs));
        assert_eq!(longer(Duration::ZERO), secs(10));
        assert_eq!(longer(secs(90)), secs(90));
    }

    #[test]
    fn a_probe_of_a_program_that_never_answers_ends() {
        let ctx = ctx(json!({"CMD": "sleep 30", "READY_MS": 100, "TIMEOUT_MS": 200}));
        let began = Instant::now();
        let why = ExecRpc.probe(&ctx).unwrap_err();
        assert!(why.starts_with("ping failed: no answer within 0.2 s, and the command had said nothing"), "{why}");
        assert!(began.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_request_is_late_once_its_caller_stopped_waiting_more_than_a_second_ago() {
        let at = |ms: u64| UNIX_EPOCH + Duration::from_millis(ms);
        assert_eq!(late_by(Some("10000"), at(22_500)), Some(Duration::from_millis(12_500)));
        for now in [0, 10_000, 11_000] {
            assert_eq!(late_by(Some("10000"), at(now)), None, "{now}");
        }
        for unsaid in [None, Some(""), Some("soon"), Some("-1"), Some("99999999999999999999999")] {
            assert_eq!(late_by(unsaid, at(22_500)), None, "{unsaid:?}");
        }
    }

}
