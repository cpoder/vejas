//! The exec drivers: exec-source, exec-sink and exec-stream-source (`exec-rpc`
//! is in `exec_rpc`).

use crate::connectors::manifest::Rule;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::fd::AsFd;
use std::process::{ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use nix::fcntl::{fcntl, FcntlArg, OFlag};
use nix::poll::{poll, PollFd, PollFlags};
use serde_json::value::RawValue;
use serde_json::Value;
use vejas_connector::dlq::beginning_to_dlq;
use vejas_connector::{answer_text, drawn_id, Carries, Envelope, Failed, HopEvent, RUNNING};
use vejas_connector::offsets::{offset_get, offset_put, open_offset_store};
use vejas_connector::hold::HOLD;
use vejas_connector::settings::{joined, needed, setting, text, whole, Kind, Setting, DAY_MS, YEAR_SECS};

use crate::bus;
use crate::health;
use crate::connectors::drivers::lines::{self, Line};
use crate::connectors::process::{input, last_of, shell, Group, KEPT};
use crate::connectors::schedule::{self, publish_waiting, First, Missed, Schedule, Through};
use crate::connectors::{emit_to_dlq, Ctx, Died, Driver};
use crate::units::{self, stop_wait, Owing};

//
// The hot-add extension path for NEW connector types without recompiling the
// core and without loading native libraries (no .so/.dll, no unstable ABI, no
// in-process arbitrary code). A connector is an external program in ANY
// language; the runtime bridges it to the bus over stdio, so the program needs
// no NATS client. Isolation is by process. See ADR-0011.

/// What is said of a line that is named, in bytes, and what is read of it
/// to mask that.
const SHOWN: usize = 200;
const READ_TO_SHOW: usize = 4096;

/// The start of a line, for an error: masked as the record masks a text
/// (ADR-0017), then cut. `cut`: `line` is already only its start.
pub(super) fn excerpt(line: &[u8], cut: bool) -> String {
    let read = &line[..line.len().min(READ_TO_SHOW)];
    let text = crate::record::shown().text(&String::from_utf8_lossy(read), cut || read.len() < line.len());
    let mut end = text.len().min(SHOWN);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let more = if end < text.len() || cut || read.len() < line.len() { "…" } else { "" };
    format!("{}{more}", &text[..end])
}

/// What an error keeps of a command's standard error, in bytes: with the
/// unit's name before it, within what `/events` and `/dlq` show of an error,
/// so that the last line is there. What is read of it to mask that.
const SAID: usize = 1900;
const READ_TO_SAY: usize = 64 << 10;

/// The end of what a command wrote on its standard error, for an error: masked
/// as the record masks a text (ADR-0017), then cut.
fn said(stderr: &[u8]) -> String {
    let read = &stderr[stderr.len().saturating_sub(READ_TO_SAY)..];
    // `text` and not `error`, which keeps the start of a long one
    let text = crate::record::shown().text(&String::from_utf8_lossy(read), true);
    let text = text.trim();
    let mut at = text.len().saturating_sub(SAID);
    while !text.is_char_boundary(at) {
        at += 1;
    }
    text[at..].to_string()
}

/// The lines of a source that are no record, or one that goes back to its
/// command: each is a failure of the unit, and the log names the first one,
/// then each power of two.
#[derive(Default)]
struct Skipped(u64);

impl Skipped {
    /// The record a line holds, with its JSON; None for a blank line, and why
    /// for one that is skipped.
    fn record<'l>(&mut self, ctx: &Ctx, subject: &str, line: &'l Line) -> Result<Option<(&'l [u8], Value)>, String> {
        let why = match line {
            Line::Long { size, start } => format!("of {size} bytes is too long, skipped: {}", excerpt(start, true)),
            Line::Unended(line) => format!("has no end, the command was stopped as it printed it, skipped: {}", excerpt(line, false)),
            Line::Whole(line) => {
                let line = line.trim_ascii();
                if line.is_empty() {
                    return Ok(None);
                }
                let read = std::str::from_utf8(line).map_err(|_| "is not UTF-8").and_then(|text| {
                    serde_json::from_str(text).map_err(|_| "is not JSON")
                });
                match read {
                    Ok(record) => return Ok(Some((line, record))),
                    Err(why) => format!("{why}, skipped: {}", excerpt(line, false)),
                }
            }
        };
        let why = format!("a line {why}");
        self.one(ctx, subject, &why);
        Err(why)
    }

    /// One more that goes no further, and why.
    fn one(&mut self, ctx: &Ctx, subject: &str, why: &str) {
        self.0 += 1;
        if self.0.is_power_of_two() {
            eprintln!("[{}] {why} ({} skipped so far)", ctx.name, self.0);
        }
        ctx.failed(subject, why.to_string());
    }
}

/// The longest line a source reads whole: what the answer of a polled system
/// may take, or the largest message the bus takes if that is more. A record
/// between the two is refused by the bus, and is a dead letter.
fn longest_line(js: &bus::JetStream) -> usize {
    js.max_payload().max(8 << 20)
}

/// How long a command that closed its output has to end, and how long what
/// its group left in the pipe is read once the group is killed.
const CLOSING: Duration = Duration::from_secs(5);
/// How long the output of a command that ended gives no line before what still
/// holds it is stopped.
const LEFT_BEHIND: Duration = Duration::from_secs(1);
/// How often a source looks at its stop flag while its command says nothing.
const LOOK: Duration = Duration::from_millis(250);

/// A command of a source that runs on: once it has run `after`, it ends the
/// row of the unit's failures, unless the unit failed at something since it
/// was started.
struct RunsOn {
    since: Instant,
    after: Duration,
    errors: u64,
    said: bool,
}

impl RunsOn {
    fn begin(unit: &str, after: Duration) -> Self {
        RunsOn { since: Instant::now(), after, errors: health::errors(unit), said: false }
    }

    fn look(&mut self, unit: &str) {
        if !self.said && self.since.elapsed() >= self.after {
            self.said = true;
            health::turn_ended(unit, self.errors);
        }
    }

    /// The command ended well.
    fn ended_well(&self, unit: &str) {
        health::turn_ended(unit, self.errors);
    }
}

/// How the run of a source's command ended.
enum Ran {
    /// The unit is to stop: the command's group is killed. How many lines that
    /// it had printed were not given on.
    Stopped(u64),
    /// The command ended: its status, and whether its time ran out.
    Ended(Option<ExitStatus>, bool),
}

/// What `take` says of a line, or between two.
enum Next {
    /// The source goes on.
    On,
    /// It goes on once a command that is told of its lines has this answer.
    Tell(String),
    /// The source is to stop.
    Stop,
}

impl Next {
    /// The bus has nothing of the line, and the command is told why.
    fn refused(why: String) -> Next {
        Next::Tell(format!("{{\"ok\":false,\"error\":{}}}", Value::from(why)))
    }
}

/// How long an answer waits on a command that does not read before the log
/// says so.
const UNREAD: Duration = Duration::from_secs(1);

/// What a command that asked for it (`CONFIRM`) is told of its lines, on its
/// standard input. The pipe does not block: a command that does not read it
/// does not keep the source from its stop.
struct Answers {
    pipe: Option<ChildStdin>,
    unread_said: bool,
}

impl Answers {
    fn of(child: &mut Group) -> Result<Answers, String> {
        let pipe = child.child().stdin.take().ok_or("no child stdin")?;
        fcntl(&pipe, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).map_err(|e| format!("the command's input: {e}"))?;
        Ok(Answers { pipe: Some(pipe), unread_said: false })
    }

    /// Write one answer. False when the source is to stop before it is
    /// written. A command that closed its input, or ended, is told no more.
    fn tell(&mut self, ctx: &Ctx, child: &Group, answer: &str) -> bool {
        let Some(pipe) = &mut self.pipe else { return true };
        let line = format!("{answer}\n");
        let (mut left, began) = (line.as_bytes(), Instant::now());
        while !left.is_empty() {
            match pipe.write(left) {
                Ok(written) if written > 0 => left = &left[written..],
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if !ctx.alive() {
                        return false;
                    }
                    if began.elapsed() >= UNREAD {
                        if child.ended().is_some() {
                            break;
                        }
                        if !std::mem::replace(&mut self.unread_said, true) {
                            eprintln!("[{}] the command does not read its answers: the source waits until it does", ctx.name);
                        }
                    }
                    let _ = poll(&mut [PollFd::new(pipe.as_fd(), PollFlags::POLLOUT)], 100u16);
                }
                _ => {
                    if child.ended().is_none() {
                        eprintln!("[{}] the command closed its input: it does not read its answers", ctx.name);
                    }
                    break;
                }
            }
        }
        if !left.is_empty() {
            self.pipe = None;
        }
        true
    }
}

/// What is left of `VEJAS_STOP_SECS` to the process once a source that stops
/// had its time.
const SPARE: Duration = Duration::from_secs(1);

/// The time a source that stops has: `VEJAS_STOP_SECS` less [`SPARE`], and
/// half of it at least.
fn stop_time() -> Duration {
    let wait = stop_wait();
    wait.saturating_sub(SPARE).max(wait / 2)
}

/// `js` for a source: once it is told to stop, a wait for an answer of the bus
/// ends half of [`stop_time`] after the later of the stop and its own
/// beginning, and [`stop_time`] after the stop at the latest.
fn ending(ctx: &Ctx, js: &bus::JetStream) -> bus::JetStream {
    let (running, time, stop) = (ctx.running.clone(), stop_time(), OnceLock::new());
    js.ending_when(move |lasted| {
        if running.load(Ordering::SeqCst) && RUNNING.load(Ordering::SeqCst) {
            return false;
        }
        let since = stop.get_or_init(Instant::now).elapsed();
        since >= time || since.min(lasted) >= time / 2
    })
}

/// Stop the command of a source. One that is `told` of its lines has seen its
/// input close and has time to end by itself; its output is read meanwhile, so
/// that it does not wait on it. Then the whole command is killed.
fn stopped(child: &mut Group, lines: &Receiver<Line>, told: bool) -> Ran {
    let until = Instant::now() + if told { stop_time() } else { Duration::ZERO };
    while child.ended().is_none() && Instant::now() < until {
        if let Err(RecvTimeoutError::Disconnected) = lines.recv_timeout(Duration::from_millis(10)) {
            thread::sleep(Duration::from_millis(10));
        }
    }
    child.stop();
    Ran::Stopped(0)
}

/// Stop a command whose lines do not come again: its group is killed, and what
/// it had printed still goes to `take`, until a line is not taken or the stop's
/// time is over. The rest is counted; the line that `take` refused is said by
/// `take` itself.
fn stopped_and_read(
    child: &mut Group,
    lines: &Receiver<Line>,
    mut taking: bool,
    take: &mut impl FnMut(Option<Line>) -> Next,
) -> Ran {
    let ended = child.ended().is_some();
    child.stop();
    let until = Instant::now() + stop_time();
    let mut left = 0;
    // nothing for that long: a process that left the group holds the pipe
    while let Ok(line) = lines.recv_timeout(LEFT_BEHIND) {
        let line = match line {
            Line::Unended(line) if ended => Line::Whole(line),
            line => line,
        };
        let late = Instant::now() >= until;
        taking &= !late;
        if taking {
            taking = !matches!(take(Some(line)), Next::Stop);
        } else if match &line {
            Line::Whole(line) => !line.trim_ascii().is_empty(),
            Line::Long { .. } => true,
            // cut by the kill
            Line::Unended(_) => false,
        } {
            left += 1;
        }
        // one that left the group may print for ever
        if late && Instant::now() >= until + LEFT_BEHIND {
            break;
        }
    }
    Ran::Stopped(left)
}

/// Say what a stop left of the lines that a command had printed.
fn say_left(ctx: &Ctx, subject: &str, left: u64) {
    if left > 0 {
        let why = format!(
            "the command was stopped, and {left} lines that it had printed are not on the bus: they come again only if it prints them again"
        );
        eprintln!("[{}] {why}", ctx.name);
        ctx.failed(subject, why);
    }
}

/// Give `take` each line the command prints, until its output ends, and then
/// wait for the command to end. `take` is also called with None between two
/// lines and while the command says nothing. What it answers is written to
/// `answers`, which is closed when the source stops or the output ends.
///
/// `within` is the command's own time, what `take` uses not counted in it:
/// past it the group is killed, and what it had printed is still read. A
/// command that closed its output and runs on is killed `CLOSING` later. One
/// that ended and left something that holds its output is stopped once no line
/// came for `LEFT_BEHIND`.
///
/// At a stop, a command that is not told and whose records do not come again
/// (`again`) has what it printed read to its end ([`stopped_and_read`]). Its
/// last line with no `\n` is a record only if it ended by itself.
fn follow(
    ctx: &Ctx,
    child: &mut Group,
    most: usize,
    within: Option<Duration>,
    mut answers: Option<Answers>,
    again: &Cell<bool>,
    mut take: impl FnMut(Option<Line>) -> Next,
) -> Result<Ran, String> {
    let told = answers.is_some();
    let stdout = child.child().stdout.take().ok_or("no child stdout")?;
    // read a few lines ahead and no more: when the bus is slow the command
    // waits on its pipe, and memory stays bounded
    let lines = lines::read_ahead(stdout, ctx.name.clone(), most);
    let mut deadline = within.and_then(|within| Instant::now().checked_add(within));
    let mut late = false;
    // its time ran out before it ended: what it was printing is cut
    let mut cut = false;
    // since when the command has ended and no line came
    let mut left: Option<Instant> = None;
    let mut held_said = false;
    loop {
        if !ctx.alive() || matches!(take(None), Next::Stop) {
            // the whole command: a pipeline's sides, and what dash runs
            drop(answers);
            return Ok(if told || again.get() {
                stopped(child, &lines, told)
            } else {
                stopped_and_read(child, &lines, true, &mut take)
            });
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            if late {
                // a process that left the group holds the pipe
                break;
            }
            late = true;
            cut = child.ended().is_none();
            child.stop();
            deadline = Instant::now().checked_add(CLOSING);
        }
        match lines.recv_timeout(LOOK) {
            Ok(line) => {
                left = None;
                let taken = Instant::now();
                let line = match line {
                    Line::Unended(line) if !cut => Line::Whole(line),
                    line => line,
                };
                let goes_on = match take(Some(line)) {
                    Next::On => true,
                    Next::Tell(answer) => answers.as_mut().map_or(true, |answers| answers.tell(ctx, child, &answer)),
                    Next::Stop => false,
                };
                if !goes_on {
                    drop(answers);
                    return Ok(if told || again.get() {
                        stopped(child, &lines, told)
                    } else {
                        stopped_and_read(child, &lines, false, &mut take)
                    });
                }
                deadline = deadline.and_then(|deadline| deadline.checked_add(taken.elapsed()));
            }
            Err(RecvTimeoutError::Timeout) if child.ended().is_some() => {
                if left.get_or_insert_with(Instant::now).elapsed() >= LEFT_BEHIND {
                    if held_said {
                        // a process that left the group holds the pipe
                        break;
                    }
                    eprintln!("[{}] the command ended and what it started holds its output: it is stopped", ctx.name);
                    child.stop();
                    (held_said, left) = (true, None);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    // every line has its answer: a command that reads them to their end ends
    drop(answers);
    let until = Instant::now() + CLOSING;
    while child.ended().is_none() {
        if !ctx.alive() {
            return Ok(stopped(child, &lines, told));
        }
        if Instant::now() >= until {
            eprintln!("[{}] the command closed its output and did not end: it is stopped", ctx.name);
            child.stop();
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    Ok(Ran::Ended(child.wait().ok(), late))
}

/// The end of what a command writes on its standard error, read while it
/// runs so that it does not wait on a full pipe.
fn errors_of(child: &mut Group) -> Receiver<Vec<u8>> {
    let (send, errors) = sync_channel(1);
    if let Some(pipe) = child.child().stderr.take() {
        thread::spawn(move || {
            let _ = send.send(last_of(pipe, READ_TO_SAY));
        });
    }
    errors
}

/// Why a command that ended badly did: what it said on its standard error, or
/// how it ended when it said nothing.
fn ended_badly(status: Option<ExitStatus>, stderr: &[u8]) -> String {
    let err = said(stderr);
    match status {
        Some(status) if err.is_empty() => status.to_string(),
        _ => err,
    }
}

/// The standard error of a command that runs on: each line goes to the log as
/// it comes, and the end of it is kept for the error.
struct PassedOn {
    end: Arc<Mutex<Vec<u8>>>,
    closed: Receiver<()>,
}

impl PassedOn {
    /// What the command wrote last, once it has closed its standard error: one
    /// that a program it left holds open is waited for [`CLOSING`].
    fn read(&self) -> Vec<u8> {
        let _ = self.closed.recv_timeout(CLOSING);
        self.end.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

fn passed_on(unit: &str, child: &mut Group) -> PassedOn {
    let end = Arc::new(Mutex::new(Vec::new()));
    let (close, closed) = sync_channel(1);
    if let Some(pipe) = child.child().stderr.take() {
        let (end, unit) = (end.clone(), unit.to_string());
        thread::spawn(move || {
            let (mut pipe, mut line) = (BufReader::new(pipe), Vec::new());
            // a line is read in parts past READ_TO_SAY: nothing is held whole
            while matches!((&mut pipe).take(READ_TO_SAY as u64).read_until(b'\n', &mut line), Ok(1..)) {
                vejas_connector::said::line_of(&unit, format_args!("{}", String::from_utf8_lossy(&line).trim_end()));
                let mut end = end.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                end.append(&mut line);
                if end.len() > 2 * READ_TO_SAY {
                    let past = end.len() - READ_TO_SAY;
                    end.drain(..past);
                }
            }
            let _ = close.send(());
        });
    }
    PassedOn { end, closed }
}

/// What became of one record of a source.
enum Kept {
    /// It is stored, or it is a dead letter: the source goes past it.
    Yes,
    /// The bus takes it at no later try, and its command is told so.
    No(String),
    /// The unit is to stop before either.
    Stopped,
    /// The same of a record that does not come again, which is not stored: its
    /// letter is for the caller to try ([`letter`]), once what else the stop
    /// left is said. Why it is not stored.
    Left(String),
}

/// Put one record of a source on the bus. While the bus does not take it and
/// may later, it is tried again under one id, and the source reads nothing
/// more. A record that has no room with its id goes without it. One that
/// the bus takes at no later try is a dead letter, which holds its beginning;
/// a command that is `told` has all of it, and there is no letter.
///
/// `comes_again` says that the command prints the record again at its next
/// start; without that, one that a stop finds waiting is a dead letter if the
/// bus takes one.
fn kept(
    ctx: &Ctx,
    js: &bus::JetStream,
    subject: &str,
    record: &[u8],
    offset: Option<&str>,
    comes_again: bool,
    told: bool,
) -> Kept {
    let publish = |envelope: &Envelope| {
        publish_waiting(ctx, js, subject, record, envelope, Duration::from_secs(1), true)
    };
    // one id for all the tries, so that the stream stores the record once
    let drawn = Envelope { id: Some(drawn_id(&format!("exec:{}", ctx.place))), ..Envelope::default() };
    let through = match js.fits(record.len(), &drawn).then(|| publish(&drawn)) {
        None | Some(Through::Refused(_)) => publish(&Envelope::default()),
        Some(through) => through,
    };
    let why = match through {
        Through::Stored(_) => return Kept::Yes,
        Through::Refused(error) if told => {
            return Kept::No(format!(
                "the bus takes this record of {} bytes at no later try: publish to {subject}: {error}",
                record.len()
            ));
        }
        Through::Refused(error) => format!("publish to {subject}: {error}; the bus takes this record at no later try"),
        Through::Stopped(_) if comes_again => return Kept::Stopped,
        Through::Stopped(error) => {
            // said before the letter is tried, so that it is there whatever
            // the bus does
            eprintln!(
                "[{}] the source was stopped while a record waited{}: {}",
                ctx.name,
                offset.map_or(String::new(), |offset| format!(", its offset is {}", excerpt(offset.as_bytes(), false))),
                excerpt(record, false)
            );
            return Kept::Left(format!("publish to {subject}: {error}; the source was stopped while the record waited"));
        }
    };
    if letter(ctx, js, subject, record, offset, why, false) { Kept::Yes } else { Kept::Stopped }
}

/// Make a record that the bus has not taken a dead letter, and say what became
/// of it: false when it is none because the unit is to stop. One that `waited`
/// is a whole record, tried once; a refused one is tried until a stop.
fn letter(
    ctx: &Ctx,
    js: &bus::JetStream,
    subject: &str,
    record: &[u8],
    offset: Option<&str>,
    why: String,
    waited: bool,
) -> bool {
    let envelope = Envelope::default();
    let from: Vec<(&str, &str)> = offset.map(|offset| ("offset", offset)).into_iter().collect();
    let mut pause = Duration::from_secs(1);
    let mut troubled = false;
    let lettered = loop {
        // one that waited is a whole record: its replay publishes it. One the
        // bus takes at no try is kept to be read
        let letter = if waited {
            let error = match offset {
                Some(offset) => format!("{why}; its offset is {offset}"),
                None => why.clone(),
            };
            let died = Died {
                unit: &ctx.name,
                subject,
                attempts: 1,
                error: &error,
                payload: record,
                version: "",
                trace: None,
                message: None,
                consumer: "",
                stored: None,
                received: None,
                carried: &envelope,
            };
            emit_to_dlq(js, &died)
        } else {
            beginning_to_dlq(js, &ctx.name, subject, &why, record.len(), &from, record)
        };
        let Err(error) = letter else { break true };
        if waited {
            eprintln!("[{}] a record may be lost: the bus confirmed neither it nor its dead letter ({error}): {}", ctx.name, excerpt(record, false));
            break false;
        }
        if !std::mem::replace(&mut troubled, true) {
            let why = format!("{why}; its dead letter is refused ({error}) and is tried again");
            eprintln!("[{}] {why}", ctx.name);
            ctx.host.trouble(&ctx.name, "letter", Some(&why));
        }
        if !ctx.pause(pause) {
            break false;
        }
        pause = (pause * 2).min(Duration::from_secs(30));
    };
    if troubled {
        ctx.host.trouble(&ctx.name, "letter", None);
    }
    if !lettered {
        return false;
    }
    eprintln!("[{}] {why}: it is a dead letter", ctx.name);
    ctx.host.hop(HopEvent { unit: &ctx.name, subject, error: Some(why), dead_lettered: true, ..HopEvent::default() });
    true
}

/// The longest text that is taken for an offset: it goes back to the command
/// in its environment.
const LONGEST_OFFSET: usize = 4096;

/// A record without its offset is said at most this often, and is no trouble
/// any more once the records of that long had theirs.
const OFFSET_SAID_EVERY: Duration = Duration::from_secs(1);

/// A record's offset as it is, and the one to resume from once the record is
/// stored: the number after a whole number, a text as it is. None when the
/// record's field holds neither, or is not there.
fn offsets_of(field: Option<&Value>) -> Option<(String, String)> {
    match field? {
        Value::Number(n) => match n.as_i64() {
            // none comes after the last one: it is kept as it is
            Some(at) => Some((at.to_string(), at.checked_add(1).unwrap_or(at).to_string())),
            None => n.as_u64().map(|at| (at.to_string(), at.to_string())),
        },
        Value::String(at) if !at.trim().is_empty() && !at.contains('\0') && at.len() <= LONGEST_OFFSET => {
            Some((at.clone(), at.clone()))
        }
        _ => None,
    }
}

/// Commit `pending` if the bus does not hold it yet. One that is not stored
/// is tried again at the next commit, and is said at the first try, the
/// second, the fourth and so on; `failed` counts them.
fn commit(ctx: &Ctx, store: &bus::Kv, key: &str, pending: &Option<String>, committed: &mut Option<String>, failed: &mut u64) {
    let Some(offset) = pending.as_ref().filter(|_| pending != committed) else { return };
    match offset_put(store, key, offset) {
        Ok(()) => {
            *committed = pending.clone();
            if std::mem::take(failed) > 0 {
                eprintln!("[{}] the offsets are stored again", ctx.name);
                ctx.host.trouble(&ctx.name, "offsets", None);
            }
        }
        Err(e) => {
            let why = format!("the offset is not stored ({e}): a restart would read again from the last one that was");
            *failed += 1;
            if failed.is_power_of_two() {
                eprintln!("[{}] {why}", ctx.name);
            }
            ctx.host.trouble(&ctx.name, "offsets", Some(&why));
        }
    }
}

pub(super) struct ExecSource;
const ENV: Setting = setting("ENV", Kind::Fields, "handed to CMD's environment, never to its arguments");

static EXEC_SOURCE: &[Setting] = &[
    needed("CMD", "the command, one JSON object a line on its standard output"),
    needed("SUBJECT", "where each line is published"),
    schedule::interval("the seconds between two runs (10 when unset); not with CRON"),
    schedule::CRON,
    schedule::TIMEZONE,
    whole("TIMEOUT_SECS", 1, YEAR_SECS, 3600, "a run that has not ended by then is killed, its whole group"),
    ENV,
];

static EXEC_SINK: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        needed("CMD", "the command; a message's body is its standard input"),
        needed("SUBJECT", "what it consumes"),
        ENV,
        text(
            "OPTIONS",
            "what CMD reads beside the body, among key, headers, time and id (\"key,headers\"), in VEJAS_KEY, \
             VEJAS_HEADERS, VEJAS_TIME and VEJAS_EMIT_ID; unset, the body alone",
        ),
        // no default here: the check of HEALTH_URL has its own when this is unset
        setting(
            "TIMEOUT_MS",
            Kind::Whole { least: 1, most: DAY_MS, default: None },
            "a run that has not ended by then is killed, its whole group (300000, 5 minutes, when unset)",
        ),
        setting("HEADERS", Kind::Fields, "the headers of the request to HEALTH_URL"),
    ];
    joined(&[&own, HOLD])
});

static EXEC_STREAM_SOURCE: &[Setting] = &[
    needed("CMD", "the long-running command, one JSON object a line on its standard output"),
    needed("SUBJECT", "where each line is published"),
    ENV,
    whole("RESTART_SECS", 1, YEAR_SECS, 2, "the wait before CMD is started again"),
    setting(
        "CONFIRM",
        Kind::Switch { default: false },
        "CMD is told of each line it prints, on its standard input, once the bus has it",
    ),
    text("OFFSET_KV", "the key its offset is kept under: CMD is then given $OFFSET at each start"),
    setting("OFFSET_FIELD", Kind::Text { default: Some("offset") }, "the field of a record that says its offset"),
    setting("OFFSET_START", Kind::Text { default: Some("end") }, "$OFFSET at the first start"),
    whole("OFFSET_COMMIT_MS", 1, DAY_MS, 100, "the wait between two commits of the offset"),
];

impl Driver for ExecSource {
    fn kind(&self) -> &'static str {
        "source:exec"
    }
    fn about(&self) -> &'static str {
        "Runs CMD every INTERVAL_SECS, or at the times of CRON; each JSON line it prints is published to SUBJECT as it comes. Any language, no NATS client."
    }
    fn settings(&self) -> &'static [Setting] {
        EXEC_SOURCE
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let cmd = ctx.config.need("CMD")?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let beat = schedule::beat(ctx, 10, Missed::Once)?;
        let within = Duration::from_secs(ctx.config.whole("TIMEOUT_SECS")?);
        let env = ctx.config.fields("ENV");
        let js = ending(ctx, &ctx.jetstream()?);
        let most = longest_line(&js);
        let mut skipped = Skipped::default();
        let words = beat.words();
        let mut schedule = Schedule::open(ctx, &js, beat, First::AtOnce);
        eprintln!("[{}] exec-source: {} {words} -> {subject}{}", ctx.name, named(&cmd), schedule.ahead());
        while let Some(due) = schedule.wait() {
            // a stop of the process waits for what this run has to say
            let _owing = Owing::new(&ctx.name);
            // the record that a stop left waiting, and why
            let mut waiting = None;
            let mut child = Group::spawn(
                shell(&cmd)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
            )
            .map_err(|e| e.to_string())?;
            let errors = errors_of(&mut child);
            let ran = follow(ctx, &mut child, most, Some(within), None, &Cell::new(false), |line| {
                let record = line.as_ref().and_then(|line| skipped.record(ctx, &subject, line).ok().flatten());
                let goes_on = record.map_or(true, |(record, _)| match kept(ctx, &js, &subject, record, None, false, false) {
                    Kept::Yes => true,
                    Kept::Left(why) => {
                        waiting = Some((record.to_vec(), why));
                        false
                    }
                    Kept::No(_) | Kept::Stopped => false,
                });
                if goes_on { Next::On } else { Next::Stop }
            })?;
            let (status, late) = match ran {
                Ran::Ended(status, late) => (status, late),
                Ran::Stopped(left) => {
                    say_left(ctx, &subject, left);
                    if let Some((record, why)) = waiting {
                        letter(ctx, &js, &subject, &record, None, why, true);
                    }
                    break;
                }
            };
            let failure = if late {
                Some(format!("no end within {} s: the command is stopped", within.as_secs()))
            } else if status.is_some_and(|status| status.success()) {
                None
            } else {
                Some(ended_badly(status, &errors.recv_timeout(CLOSING).unwrap_or_default()))
            };
            if let Some(err) = failure {
                eprintln!("[{}] exec: {err}", ctx.name);
                ctx.failed(&subject, format!("exec: {err}"));
            }
            schedule.done(due);
        }
        Ok(())
    }
}

/// The sink sets these from each message: one that the manifest set would
/// stand or not by whether the message has that part. And no command starts
/// with a NUL byte, whatever the state of its system: the sink would hold.
fn env_refused(env: &[(String, String)]) -> Result<(), String> {
    if let Some((taken, _)) = env.iter().find(|(var, _)| CARRIED_VARS.contains(&var.as_str())) {
        return Err(format!("ENV sets {taken}, which the sink sets from what a message carries: give it another name"));
    }
    // a value may be a secret: it is never printed
    match env.iter().find(|(_, value)| value.contains('\0')) {
        Some((var, _)) => Err(format!("ENV sets {var} to a value that holds a NUL byte")),
        None => Ok(()),
    }
}

fn cmd_refused(cmd: &str) -> Result<(), String> {
    match cmd.contains('\0') {
        true => Err("CMD holds a NUL byte".into()),
        false => Ok(()),
    }
}

pub(super) const SINK_RULES: &[Rule] = &[
    Rule { reads: &["ENV"], of: |config| env_refused(&config.fields("ENV")) },
    Rule { reads: &["CMD"], of: |config| cmd_refused(&config.need("CMD")?) },
];

pub(super) struct ExecSink;
impl Driver for ExecSink {
    fn kind(&self) -> &'static str {
        "sink:exec"
    }
    fn about(&self) -> &'static str {
        "Consumes SUBJECT and pipes each message body to CMD's standard input. Any language, no NATS client. A command that fails is tried again, then the next message says whether the fault is the message's or the system's, unless its status says: 65 the message's, 75 or 77 the system's."
    }
    fn settings(&self) -> &'static [Setting] {
        &EXEC_SINK
    }
    /// It has a place for every part, in the child's environment.
    fn carries(&self) -> Carries {
        Carries::ALL
    }
    /// A command reads what its recipe says it reads: a manifest names the
    /// parts in `OPTIONS`, and with none the sink sends the body alone. A
    /// flow that sets a part on its subject is refused at load until then.
    fn carries_by_default(&self) -> Carries {
        Carries::NOTHING
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let cmd = ctx.config.need("CMD")?;
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let name = ctx.name.clone();
        let env = ctx.config.fields("ENV");
        env_refused(&env)?;
        cmd_refused(&cmd)?;
        let sends = ctx.sends(self.carries(), self.carries_by_default())?;
        let within = Duration::from_millis(ctx.config.whole("TIMEOUT_MS").unwrap_or(TIMEOUT_MS));
        let stream = ctx.stream.clone();
        ctx.consume_numbered(&subject, sends, move |data, envelope, trace, seq| -> Result<Option<String>, Failed> {
            let mut child = shell(&cmd);
            child
                .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
                // The OpenTelemetry carrier for a child process: a program that
                // traces picks its parent up from here (ADR-0034).
                .env("TRACEPARENT", trace.traceparent())
                .env("TRACESTATE", trace.state.as_deref().unwrap_or(""));
            let message = seq.map(|seq| format!("{stream}:{seq}"));
            for (var, value) in carried(envelope)?.into_iter().chain([("VEJAS_MESSAGE", message)]) {
                match value {
                    Some(value) => child.env(var, value),
                    None => child.env_remove(var),
                };
            }
            handed(&name, &mut child, data, within)
        })
    }
}

/// A command as the log names it, at the start of its unit: its first word,
/// and how many follow. What it is given may be a credential.
pub(super) fn named(cmd: &str) -> String {
    let mut words = cmd.split_whitespace();
    let first = words.next().unwrap_or_default();
    match words.count() {
        0 => format!("`{first}`"),
        1 => format!("`{first}` and 1 more word"),
        more => format!("`{first}` and {more} more words"),
    }
}

/// An `exec-sink`'s `TIMEOUT_MS`, when it has none.
const TIMEOUT_MS: u64 = 300_000;

/// Hand one message to its command: what the command printed, or why it did
/// not take the message. A command that has not ended `within` that long is
/// killed, its whole group.
fn handed(name: &str, command: &mut Command, data: &[u8], within: Duration) -> Result<Option<String>, Failed> {
    // a body that cannot be put in its file is, like a command that does not
    // start, no fault of the message's
    let group = input(data)
        .and_then(|body| {
            let piped = std::process::Stdio::piped;
            Group::spawn(command.stdin(body).stdout(piped()).stderr(piped()))
        })
        .map_err(|e| Failed::down(format!("{name}: the command does not start: {e}")))?;
    // From here on its status says whether it took the message, and
    // nothing says whose fault a failure is.
    let (mut out, late) = group.output(within, KEPT_REST).map_err(|e| Failed::answered(e.to_string()))?;
    // one that had ended on its own, a child of it left behind, has a status
    if late && out.status.code().is_none() {
        let within = within.as_secs_f64();
        return Err(Failed::answered(format!("{name}: no end within {within} s: the command is stopped")));
    }
    if out.status.success() {
        out.stdout.truncate(KEPT);
        Ok(answer_text(out.stdout))
    } else {
        let why = format!("{name}: exit {:?}: {}", out.status.code(), said(&out.stderr));
        Err(not_taken(out.status.code(), &out.stdout, why))
    }
}

/// What is read of a sink command's standard output, for the `rest` it says.
const KEPT_REST: usize = 8 << 20;

/// The statuses of a sink's command that say more than "not taken", after
/// sysexits.h: EX_DATAERR, EX_TEMPFAIL, EX_NOPERM.
const DATAERR: i32 = 65;
const TEMPFAIL: i32 = 75;
pub(super) const NOPERM: i32 = 77;

/// How long a system that refuses a credential is left alone: many lock an
/// account after a few refused logons.
const REFUSED: Duration = Duration::from_secs(600);

/// What the error of a command that runs on says once it ended with 77.
pub(super) const STARTED_LATER: &str = "it is started again in 10 min, or at a reload";

/// Leave alone a system that refused a command's credential: until
/// [`REFUSED`] passed, a reload, or the unit's stop.
pub(super) fn left_alone(ctx: &Ctx) {
    let (at, began) = (units::reloads(), Instant::now());
    while began.elapsed() < REFUSED && units::reloads() == at && ctx.pause(Duration::from_millis(200)) {}
}

/// What a command that did not take its message says by its status.
fn not_taken(status: Option<i32>, stdout: &[u8], why: String) -> Failed {
    match status {
        Some(DATAERR) => match rest_of(stdout) {
            Some(rest) => Failed::Part { why, rest },
            None => Failed::Lasting(why),
        },
        Some(TEMPFAIL) => Failed::down(why),
        Some(NOPERM) => Failed::Down { why, status: None, after: Some(REFUSED) },
        _ => Failed::answered(why),
    }
}

/// The value of `rest`, as it is written, when `stdout` is a JSON object with
/// that one key.
fn rest_of(stdout: &[u8]) -> Option<Vec<u8>> {
    let mut said: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(stdout).ok()?;
    let rest = said.remove("rest").filter(|_| said.is_empty())?;
    Some(rest.get().as_bytes().to_vec())
}

/// The variables an exec sink sets from what a message carries (ADR-0043).
const CARRIED_VARS: [&str; 5] = ["VEJAS_KEY", "VEJAS_HEADERS", "VEJAS_TIME", "VEJAS_EMIT_ID", "VEJAS_MESSAGE"];

/// What a message carries beside its body, for its command's environment
/// (ADR-0043, point 3): only what it has, so that a recipe tells "no key" from
/// "". No command starts with a NUL byte in it, whatever the state of the
/// system: a message that has one is refused. The headers' JSON escapes it.
fn carried(envelope: &Envelope) -> Result<[(&'static str, Option<String>); 4], Failed> {
    for (part, value) in [("key", &envelope.key), ("id", &envelope.id)] {
        if value.as_ref().is_some_and(|value| value.contains('\0')) {
            return Err(Failed::Lasting(format!("its {part} holds a NUL byte, which a command's environment cannot")));
        }
    }
    let headers = (!envelope.headers.is_empty()).then(|| {
        let doc: serde_json::Map<String, serde_json::Value> =
            envelope.headers.iter().map(|(n, v)| (n.clone(), v.clone().into())).collect();
        serde_json::Value::Object(doc).to_string()
    });
    Ok([
        ("VEJAS_KEY", envelope.key.clone()),
        ("VEJAS_HEADERS", headers),
        ("VEJAS_TIME", envelope.time.map(|t| t.to_string())),
        ("VEJAS_EMIT_ID", envelope.id.clone()),
    ])
}

// ───────────────────────── source: streaming exec ─────────────────────────

pub(super) struct ExecStreamSource;
impl Driver for ExecStreamSource {
    fn kind(&self) -> &'static str {
        "source:stream"
    }
    fn about(&self) -> &'static str {
        "Runs CMD as a long-running process and publishes each JSON line it streams to SUBJECT, with back-pressure: for push sources (SAP IDoc, Salesforce Bulk, Kafka through kcat). With OFFSET_KV the offset of the last record on the bus is kept there, a whole number as the one after it: publish before commit, at least once. With CONFIRM the command is told on its standard input what the bus has."
    }
    fn settings(&self) -> &'static [Setting] {
        EXEC_STREAM_SOURCE
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let cmd = ctx.config.need("CMD")?;
        let subject = ctx.subject(&ctx.config.need("SUBJECT")?)?;
        let env = ctx.config.fields("ENV");
        let restart = ctx.config.whole("RESTART_SECS")?;
        let confirm = ctx.config.switch("CONFIRM");
        let js = ending(ctx, &ctx.jetstream()?);
        // Optional offset resume: when OFFSET_KV is set, hand the child the last
        // committed offset as $OFFSET at (re)start (e.g. `kcat -o $OFFSET`) and
        // commit each record's OFFSET_FIELD after publishing it.
        let offset_kv = ctx.config.str("OFFSET_KV");
        let offset_field = ctx.config.need("OFFSET_FIELD")?;
        let offset_start = ctx.config.need("OFFSET_START")?;
        // without its offsets the source would start at OFFSET_START and miss
        // what is between: it fails, and is started again
        let offset_store = offset_kv.as_ref().map(|_| open_offset_store(&js)).transpose()?;
        // Offset commit CADENCE (keeps the KV put out of the per-record hot path).
        // A KV put is itself a request/reply, and committing per record would
        // add a round-trip to every record. Commit
        // every OFFSET_COMMIT_MS (default 100ms) and once more when the child
        // drains/exits: publish-before-commit still holds (an offset is committed
        // only for a record already on the bus), the crash duplicate window just
        // widens to one interval — exactly a Kafka consumer's auto-commit-interval.
        let commit_every =
            Duration::from_millis(ctx.config.whole("OFFSET_COMMIT_MS")?);
        eprintln!("[{}] exec-stream-source: {} -> {subject} (streaming)", ctx.name, named(&cmd));
        let most = longest_line(&js);
        let mut skipped = Skipped::default();
        let mut no_offset_said = false;
        // when a record without its offset last came, and when the unit last
        // said so
        let mut no_offset: Option<(Instant, Instant)> = None;
        let mut shared_offset_said = false;
        let mut unstored = 0;

        while ctx.alive() {
            // resume from the last committed offset (or OFFSET_START on first run)
            let mut run_env = env.clone();
            let mut resumed = false;
            if let (Some(store), Some(key)) = (&offset_store, &offset_kv) {
                // a read that fails ends this attempt: the source is started
                // again, and never at OFFSET_START for it
                let stored = offset_get(store, key)?;
                resumed = stored.is_some();
                let start = stored.unwrap_or_else(|| offset_start.clone());
                eprintln!("[{}] resuming at OFFSET={start}", ctx.name);
                run_env.push(("OFFSET".to_string(), start));
            }
            // a stop of the process waits for what this run has to say, and for
            // a command that is told: what it was not told of, it has time to
            // keep
            let owing = Owing::new(&ctx.name);
            // the record that a stop left waiting, its offset and why
            let mut waiting = None;
            let mut child = Group::spawn(
                shell(&cmd)
                    .stdin(if confirm { Stdio::piped() } else { Stdio::null() })
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .envs(run_env.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
            )
            .map_err(|e| e.to_string())?;

            let errors = passed_on(&ctx.name, &mut child);
            let mut runs_on = RunsOn::begin(&ctx.name, health::WORKS_AFTER);

            // per-run offset state: advanced in memory per record, flushed to KV on
            // the cadence below and at drain (never per record).
            let mut pending: Option<String> = None;
            // of this run: a command that starts at its offset prints the last
            // record of the run before again
            let mut previous: Option<String> = None;
            let mut committed: Option<String> = None;
            let mut last_commit = Instant::now();
            let answers = confirm.then(|| Answers::of(&mut child)).transpose()?;
            // as the last record found it
            let comes_again = Cell::new(confirm || resumed);
            let ran = follow(ctx, &mut child, most, None, answers, &comes_again, |line| {
                runs_on.look(&ctx.name);
                // cadence-based offset commit — keeps the KV put out of the per-record path
                if last_commit.elapsed() >= commit_every {
                    if let (Some(store), Some(key)) = (&offset_store, &offset_kv) {
                        commit(ctx, store, key, &pending, &mut committed, &mut unstored);
                    }
                    last_commit = Instant::now();
                }
                let record = line.as_ref().map(|line| skipped.record(ctx, &subject, line));
                let (line, rec) = match record {
                    Some(Ok(Some(record))) => record,
                    Some(Err(why)) if confirm => return Next::refused(why),
                    _ => return Next::On,
                };
                let offset = offset_store.as_ref().and_then(|_| offsets_of(rec.get(&offset_field)));
                if offset_store.is_some() && offset.is_none() {
                    // at most once a second: this is on each record's path
                    let now = Instant::now();
                    let said = no_offset.map(|(_, said)| said).filter(|said| now - *said < OFFSET_SAID_EVERY);
                    no_offset = Some((now, said.unwrap_or(now)));
                    if said.is_none() {
                        let why = format!(
                            "a record has no offset in its field {offset_field}, a whole number or a text: the offset does not move with it"
                        );
                        if !std::mem::replace(&mut no_offset_said, true) {
                            eprintln!("[{}] {why}", ctx.name);
                        }
                        health::passing(&ctx.name, "offset_field", &why);
                    }
                } else if no_offset.is_some_and(|(seen, _)| seen.elapsed() >= OFFSET_SAID_EVERY) {
                    no_offset = None;
                    ctx.host.trouble(&ctx.name, "offset_field", None);
                }
                if let Some((at, _)) = &offset {
                    if previous.as_ref() == Some(at) && !std::mem::replace(&mut shared_offset_said, true) {
                        eprintln!(
                            "[{}] two records have the offset \"{}\": a command that starts after it loses the second \
                             at a stop. Give each record its own, or start at it",
                            ctx.name,
                            excerpt(at.as_bytes(), false)
                        );
                    }
                    previous = Some(at.clone());
                }
                // a command that is told keeps what it has no answer for
                comes_again.set(confirm || resumed || committed.is_some());
                let at = offset.as_ref().map(|(at, _)| at.as_str());
                match kept(ctx, &js, &subject, line, at, comes_again.get(), confirm) {
                    Kept::Yes => {}
                    Kept::No(why) => {
                        skipped.one(ctx, &subject, &why);
                        return Next::refused(why);
                    }
                    Kept::Stopped => return Next::Stop,
                    Kept::Left(why) => {
                        waiting = Some((line.to_vec(), at.map(str::to_string), why));
                        return Next::Stop;
                    }
                }
                // publish-before-commit: advance the offset in MEMORY only once
                // the record is on the bus or a dead letter
                if let Some((_, next)) = offset {
                    pending = Some(next);
                }
                if confirm { Next::Tell(r#"{"ok":true}"#.to_string()) } else { Next::On }
            })?;
            // before the offsets: these are the lines that a stop owes
            if let Ran::Stopped(left) = &ran {
                say_left(ctx, &subject, *left);
                if let Some((record, offset, why)) = waiting {
                    letter(ctx, &js, &subject, &record, offset.as_deref(), why, true);
                }
            }
            // drain/exit: flush the last published offset so a restart resumes
            // correctly — never lose acked progress.
            if let (Some(store), Some(key)) = (&offset_store, &offset_kv) {
                commit(ctx, store, key, &pending, &mut committed, &mut unstored);
            }

            let status = match ran {
                Ran::Ended(status, _) => status,
                Ran::Stopped(_) => return Ok(()),
            };
            let code = status.and_then(|status| status.code());
            let refused = code == Some(NOPERM);
            let next = if refused { STARTED_LATER.to_string() } else { format!("restart in {restart}s") };
            eprintln!("[{}] stream process ended ({code:?}); {next}", ctx.name);
            match status {
                Some(status) if status.success() => runs_on.ended_well(&ctx.name),
                status => {
                    let why = format!("exec: {}", ended_badly(status, &errors.read()));
                    ctx.failed(&subject, if refused { format!("{why}; {next}") } else { why });
                }
            }
            drop(owing);
            if refused {
                left_alone(ctx);
                continue;
            }
            let mut slept = 0;
            while slept < restart * 1000 && ctx.alive() {
                thread::sleep(Duration::from_millis(200));
                slept += 200;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flows::hold::tests::Server;

    #[test]
    fn a_command_gets_what_its_message_carries_and_a_nul_byte_is_refused() {
        let values = |envelope: &Envelope| carried(envelope).unwrap().map(|(_, value)| value);
        let key = |key: &str| Envelope { key: Some(key.into()), ..Envelope::default() };
        let all = Envelope { headers: vec![("a".into(), "1".into())], time: Some(5), id: Some("i".into()), ..key("") };
        assert_eq!(values(&all), ["", r#"{"a":"1"}"#, "5", "i"].map(|v| Some(v.to_string())));
        assert_eq!(values(&Envelope::default()), [None, None, None, None]);
        // the fifth, VEJAS_MESSAGE, is the message's place and nothing it carries
        assert_eq!(carried(&all).unwrap().map(|(var, _)| var), CARRIED_VARS[..4]);
        // taken for a command that is not there, it would hold the sink
        let refused = carried(&key("a\0b")).unwrap_err();
        assert!(matches!(&refused, Failed::Lasting(why) if why.starts_with("its key holds a NUL byte")), "{refused:?}");
    }

    /// No command to hand it to says nothing of the message: the sink holds.
    /// The status of one that ran does not say whose fault a failure is.
    #[test]
    fn a_command_that_does_not_start_is_down_and_one_that_fails_is_an_answer() {
        let hand = |command: &mut Command| handed("sink", command, b"{}", A_MINUTE);
        let none = hand(&mut Command::new("/nowhere/deliver"));
        assert!(matches!(&none, Err(Failed::Down { why, .. }) if why.starts_with("sink: the command does not start: ")), "{none:?}");
        let failed = hand(&mut shell("cat > /dev/null; echo closed >&2; exit 3"));
        assert_eq!(failed, Err(Failed::answered("sink: exit Some(3): closed")));
        assert_eq!(hand(&mut shell("cat")), Ok(Some("{}".into())));
        // one that read none of it took it all the same
        assert!(handed("sink", &mut shell("true"), &[b' '; 1 << 20], A_MINUTE).is_ok());
    }

    const A_MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn the_status_of_a_sink_s_command_says_whose_fault_it_is() {
        let why = || "w".to_string();
        let said = |status| not_taken(status, b"", why());
        assert_eq!(said(Some(65)), Failed::Lasting(why()));
        assert_eq!(said(Some(75)), Failed::down("w"));
        assert_eq!(said(Some(77)), Failed::Down { why: why(), status: None, after: Some(REFUSED) });
        for status in [Some(1), Some(64), Some(76), Some(127), None] {
            assert_eq!(said(status), Failed::answered("w"), "{status:?}");
        }
    }

    #[test]
    fn the_rest_of_a_message_is_the_one_key_of_one_object() {
        let rest = |stdout: &str| rest_of(stdout.as_bytes()).map(|rest| String::from_utf8(rest).unwrap());
        // as it is written: no key moves and no number is rounded
        assert_eq!(rest("{\"rest\": [{\"b\":2,\"a\":123456789012345678901234567890}]}\n").as_deref(), Some("[{\"b\":2,\"a\":123456789012345678901234567890}]"));
        assert_eq!(rest("{\"rest\":null}").as_deref(), Some("null"));
        for other in ["", "taken: 3", "[1]", "{}", "{\"left\":1}", "{\"rest\":1,\"of\":2}", "{\"rest\":1} and more", "{\"rest\":1}{\"rest\":2}", "{\"rest\":"] {
            assert_eq!(rest(other), None, "{other}");
        }
    }

    /// A rest is read past what an error keeps of an output; one that is cut
    /// is no JSON, and the letter is the whole message's.
    #[test]
    fn a_rest_is_read_whole_or_not_at_all() {
        let part = |size: usize| {
            let command = format!("cat > /dev/null; printf '{{\"rest\":\"'; head -c {size} /dev/zero | tr '\\0' a; printf '\"}}'; exit 65");
            handed("sink", &mut shell(&command), b"{}", A_MINUTE)
        };
        assert!(matches!(part(1 << 20), Err(Failed::Part { rest, .. }) if rest.len() == (1 << 20) + 2));
        assert!(matches!(part(KEPT_REST), Err(Failed::Lasting(_))));
    }

    /// Why an exec sink of these settings does not start. It has no bus to
    /// reach: the refusal comes first.
    fn refused(settings: serde_json::Value) -> String {
        let mut config = serde_json::json!({"CMD": "true", "SUBJECT": "a"});
        config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        let read = vejas_connector::settings::read("exec-sink", &EXEC_SINK, config.as_object().unwrap().clone(), &Default::default());
        match read {
            Ok(read) => ExecSink.run(&ctx(read.0.into())).unwrap_err(),
            Err(why) => why,
        }
    }

    fn ctx(config: Value) -> Ctx {
        Ctx {
            name: "connector:s".into(),
            place: "connector:s".into(),
            nats_url: "nats://127.0.0.1:1".into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config: crate::connectors::Config(config.as_object().cloned().unwrap()),
            running: Default::default(),
            host: crate::connectors::host(),
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        }
    }

    /// Run `script` as a source does, its unit running: the lines taken, and
    /// how the run ended.
    fn followed(script: &str, within: Option<Duration>, stop_at: Option<&str>) -> (Vec<String>, Ran) {
        followed_by(script, within, |ctx, line| {
            if stop_at == Some(line) {
                ctx.running.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            Next::On
        })
    }

    /// The same, `on` saying what becomes of each line.
    fn followed_by(script: &str, within: Option<Duration>, mut on: impl FnMut(&Ctx, &str) -> Next) -> (Vec<String>, Ran) {
        let ctx = ctx(serde_json::json!({}));
        ctx.running.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut child = Group::spawn(shell(script).stdout(Stdio::piped())).unwrap();
        let mut taken = Vec::new();
        let ran = follow(&ctx, &mut child, 64, within, None, &Cell::new(false), |line| {
            if let Some(Line::Whole(line)) = line {
                let line = String::from_utf8(line).unwrap();
                let next = on(&ctx, &line);
                taken.push(line);
                return next;
            }
            Next::On
        })
        .unwrap();
        (taken, ran)
    }

    #[test]
    fn a_command_is_answered_in_the_order_of_its_lines_and_one_that_does_not_read_is_stopped() {
        let ctx = ctx(serde_json::json!({}));
        let run = |script: &str, answer: &dyn Fn(usize) -> String| {
            ctx.running.store(true, std::sync::atomic::Ordering::SeqCst);
            let mut child = Group::spawn(shell(script).stdin(Stdio::piped()).stdout(Stdio::piped())).unwrap();
            let answers = Answers::of(&mut child).unwrap();
            let (mut taken, mut said) = (0, Vec::new());
            let ran = follow(&ctx, &mut child, 1 << 10, None, Some(answers), &Cell::new(true), |line| match line {
                Some(Line::Whole(line)) => {
                    said.push(String::from_utf8(line).unwrap());
                    taken += 1;
                    Next::Tell(answer(taken))
                }
                _ => Next::On,
            });
            (said, ran.unwrap())
        };
        let (said, ran) = run("echo a; echo b; read one; read two; echo \"$one $two\"", &|n| n.to_string());
        assert_eq!(said, ["a", "b", "1 2"]);
        assert!(matches!(ran, Ran::Ended(Some(status), false) if status.success()));
        // the answers fill its input, which it never reads: the stop ends the wait
        let running = ctx.running.clone();
        let stop = thread::spawn(move || {
            thread::sleep(Duration::from_secs(2));
            running.store(false, std::sync::atomic::Ordering::SeqCst);
        });
        let began = Instant::now();
        let (said, ran) = run("while :; do echo a; done", &|_| "x".repeat(4000));
        assert!(matches!(ran, Ran::Stopped(0)) && !said.is_empty());
        assert!(began.elapsed() < Duration::from_secs(2) + stop_wait(), "{:?}", began.elapsed());
        stop.join().unwrap();
    }

    /// A source whose command was started again and prints nothing: it works
    /// once it has run long enough, not before.
    #[test]
    fn a_command_that_runs_on_ends_the_row_of_failures() {
        let unit = "connector:runs_on";
        let health = || health::view_at(unit, "running", &Default::default(), None, Instant::now()).health;
        health::event(unit, false, Some("exec: exit Some(3)"));
        let ctx = ctx(serde_json::json!({}));
        ctx.running.store(true, std::sync::atomic::Ordering::SeqCst);
        let run = |after: Duration| {
            let mut child = Group::spawn(shell("sleep 0.7").stdout(Stdio::piped())).unwrap();
            let mut runs_on = RunsOn::begin(unit, after);
            follow(&ctx, &mut child, 64, None, None, &Cell::new(false), |_| {
                runs_on.look(unit);
                Next::On
            })
            .unwrap();
        };
        run(A_MINUTE);
        assert_eq!(health(), "failing");
        run(Duration::from_millis(300));
        assert_eq!(health(), "ok");
    }

    #[test]
    fn a_command_past_its_time_is_killed_and_what_it_printed_is_read() {
        let began = Instant::now();
        let (taken, ran) = followed("echo a; echo b; sleep 30", Some(Duration::from_millis(500)), None);
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
        assert_eq!(taken, ["a", "b"]);
        assert!(matches!(ran, Ran::Ended(_, true)));
        let (taken, ran) = followed("echo a; exit 3", Some(A_MINUTE), None);
        assert_eq!(taken, ["a"]);
        assert!(matches!(ran, Ran::Ended(Some(status), false) if status.code() == Some(3)));
    }

    #[test]
    fn a_command_that_ended_is_not_held_by_what_it_left() {
        let began = Instant::now();
        let (taken, ran) = followed("sleep 30 & echo a; exit 3", None, None);
        assert!(began.elapsed() < Duration::from_secs(10), "{:?}", began.elapsed());
        assert_eq!(taken, ["a"]);
        assert!(matches!(ran, Ran::Ended(Some(status), false) if status.code() == Some(3)));
    }

    #[test]
    fn a_command_that_closed_its_output_and_runs_on_is_stopped() {
        let began = Instant::now();
        let (taken, ran) = followed("echo a; exec >&-; sleep 30", None, None);
        assert!(began.elapsed() >= CLOSING && began.elapsed() < CLOSING * 2, "{:?}", began.elapsed());
        assert_eq!(taken, ["a"]);
        assert!(matches!(ran, Ran::Ended(Some(status), false) if !status.success()));
    }

    #[test]
    fn a_stop_ends_the_run_of_a_command_that_says_nothing_more() {
        for script in ["echo a; sleep 30", "echo a; exec >&-; sleep 30"] {
            let began = Instant::now();
            let (_, ran) = followed(script, None, Some("a"));
            assert!(began.elapsed() < Duration::from_secs(2), "{script}: {:?}", began.elapsed());
            assert!(matches!(ran, Ran::Stopped(0)), "{script}");
        }
    }

    #[test]
    fn what_a_stopped_command_had_printed_is_taken_or_counted() {
        let script = "printf 'a\\nb\\nc\\n'; sleep 30";
        let (taken, ran) = followed(script, None, Some("a"));
        assert_eq!(taken, ["a", "b", "c"]);
        assert!(matches!(ran, Ran::Stopped(0)));
        // the one refused is its taker's to say: what follows it is counted
        let script = "printf 'a\\nb\\nc\\n\\nd\\n'; sleep 30";
        let (taken, ran) = followed_by(script, None, |_, line| if line == "b" { Next::Stop } else { Next::On });
        assert_eq!(taken, ["a", "b"]);
        assert!(matches!(ran, Ran::Stopped(2)));
        // and past the stop's time nothing more is given
        let script = "printf 'a\\nb\\nc\\nd\\n'; sleep 30";
        let (taken, ran) = followed_by(script, None, |ctx, line| {
            ctx.running.store(false, std::sync::atomic::Ordering::SeqCst);
            if line != "a" {
                thread::sleep(stop_time() / 2 + Duration::from_millis(100));
            }
            Next::On
        });
        assert_eq!(taken, ["a", "b", "c"]);
        assert!(matches!(ran, Ran::Stopped(1)));
    }

    #[test]
    fn a_last_line_that_a_kill_cut_is_no_record() {
        let script = "printf 'a\\n12'; sleep 30";
        assert_eq!(followed(script, None, Some("a")).0, ["a"]);
        assert_eq!(followed(script, Some(Duration::from_millis(500)), None).0, ["a"]);
        assert_eq!(followed("printf 'a\\n12'", None, None).0, ["a", "12"]);
    }

    #[test]
    fn a_command_that_prints_for_ever_is_stopped_within_the_time() {
        let began = Instant::now();
        let (_, ran) = followed("while :; do echo a; done", None, Some("a"));
        assert!(began.elapsed() < stop_wait(), "{:?}", began.elapsed());
        assert!(matches!(ran, Ran::Stopped(0)));
    }

    #[test]
    fn a_sink_does_not_start_with_a_time_that_cannot_be() {
        let why = refused(serde_json::json!({"TIMEOUT_MS": 0}));
        assert_eq!(why, "TIMEOUT_MS is a whole number, 1 to 86400000, not 0");
    }

    #[test]
    fn a_sink_does_not_start_with_a_nul_byte_in_its_command_or_its_environment() {
        assert_eq!(refused(serde_json::json!({"CMD": "cat\u{0}"})), "CMD holds a NUL byte");
        // the variable is named, never its value
        let why = refused(serde_json::json!({"ENV": {"USER": "u", "PASS": "S3CRET\u{0}"}}));
        assert_eq!(why, "ENV sets PASS to a value that holds a NUL byte");
    }

    #[test]
    fn what_is_said_of_a_line_is_masked_and_short() {
        let said = excerpt(br#"{"password":"hunter2-hunter2","name":"a"}"#, false);
        assert!(!said.contains("hunter2") && said.contains("name"), "{said}");
        // a line that ends in the middle of its JSON, and one that is no JSON
        for line in [&br#"{"password":"hunter2-hunter2","na"#[..], &b"login failed: password=hunter2-hunter2"[..]] {
            let said = excerpt(line, true);
            assert!(!said.contains("hunter2"), "{said}");
        }
        let said = excerpt("é".repeat(5_000).as_bytes(), false);
        assert_eq!(said, format!("{}…", "é".repeat(100)));
    }

    #[test]
    fn what_a_command_said_is_its_end_masked() {
        let stderr = format!("{}\npassword=hunter2\nthe last line\n", "trace\n".repeat(20_000));
        let said = said(stderr.as_bytes());
        assert!(said.len() <= SAID && said.ends_with("the last line"), "{said}");
        assert!(!said.contains("hunter2"), "{said}");
    }

    /// The log, a letter and an answer mask their error again.
    #[test]
    fn what_a_command_said_is_not_changed_by_a_second_pass_of_the_masks() {
        let stderr = "password=hunter2\nAuthorization: Bearer abc.def-123\nAPI_KEY: k-123456\n\
                      {\"token\": \"t-123456\"} postgres://app:s3cr3t-pw@db/x\nexit 1: refused\n";
        let once = said(stderr.as_bytes());
        assert!(once.contains("<masked>") && !once.contains("hunter2"), "{once}");
        let why = format!("sink: exit Some(1): {once}");
        assert_eq!(crate::record::shown().error(&why), why);
    }

    #[test]
    fn an_offset_is_the_number_after_a_whole_one_or_the_text_itself() {
        let of = |field: Value| offsets_of(Some(&field)).map(|(_, next)| next);
        let text = |s: &str| Some(s.to_string());
        assert_eq!(of(serde_json::json!(105)), text("106"));
        assert_eq!(of(serde_json::json!(-1)), text("0"));
        assert_eq!(of(serde_json::json!(i64::MAX)), text(&i64::MAX.to_string()));
        assert_eq!(of(serde_json::json!(u64::MAX)), text(&u64::MAX.to_string()));
        assert_eq!(of(serde_json::json!("105")), text("105"));
        assert_eq!(of(serde_json::json!("2026-12-24T10:00:00Z")), text("2026-12-24T10:00:00Z"));
        for none in [serde_json::json!(1.5), serde_json::json!(null), serde_json::json!(true), serde_json::json!(""), serde_json::json!("a\u{0}b"), serde_json::json!([1])] {
            assert_eq!(of(none.clone()), None, "{none}");
        }
        assert_eq!(of(Value::String("x".repeat(LONGEST_OFFSET + 1))), None);
        assert_eq!(offsets_of(None), None);
    }

    #[test]
    fn a_command_may_write_what_it_reads() {
        let body = vec![b'x'; 1 << 20];
        let back = handed("sink", &mut shell("cat"), &body, A_MINUTE).unwrap().unwrap();
        assert_eq!(back.as_bytes(), &body[..64 << 10]);
    }

    #[test]
    fn a_command_that_does_not_end_is_killed_with_its_children() {
        let pid_file = std::env::temp_dir().join(format!("vejas-exec-late-{}", std::process::id()));
        let script = format!("sleep 30 & echo $! > {}; wait", pid_file.display());
        let began = Instant::now();
        let late = handed("sink", &mut shell(&script), b"{}", Duration::from_millis(200));
        assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
        assert_eq!(late, Err(Failed::answered("sink: no end within 0.2 s: the command is stopped")));
        let child: i32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        let _ = std::fs::remove_file(&pid_file);
        // init reaps it a moment after the kill
        let there = || nix::sys::signal::kill(nix::unistd::Pid::from_raw(child), None).is_ok();
        while there() && began.elapsed() < Duration::from_secs(5) {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!there(), "its child {child} runs on");
    }

    /// The status says whether the command took the message: one that ended
    /// and left a child holding its output keeps the sink until the time.
    #[test]
    fn a_command_that_ended_and_left_a_child_took_its_message() {
        let left = handed("sink", &mut shell("sleep 30 & echo ok"), b"{}", Duration::from_millis(200));
        assert_eq!(left, Ok(Some("ok\n".into())));
    }

    /// Keeps what a unit records of its hops: what failed, in order.
    #[derive(Default)]
    struct Recorded(Mutex<Vec<String>>);

    impl vejas_connector::Host for Recorded {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            if let Some(error) = hop.error {
                let kind = if hop.dead_lettered { "letter: " } else { "" };
                self.0.lock().unwrap().push(format!("{kind}{error}"));
            }
        }
    }

    /// A stop that finds a record waiting counts the lines behind it, a too
    /// long one among them, before it makes a letter of the record.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_stop_counts_the_lines_before_the_letter_of_the_record_in_hand() {
        let store = std::env::temp_dir().join(format!("vejas-exec-{}", std::process::id()));
        let (mut server, port) = crate::flows::hold::tests::nats_server(&store, &[]);
        let url = format!("nats://127.0.0.1:{port}");
        let js = bus::connect(&url).unwrap().jetstream();
        // one message and no more: the second record waits
        let full = bus::StreamConfig { max_msgs: 1, discard: bus::Discard::New, ..bus::StreamConfig::bus("T", "vx") };
        js.add_stream(&full).unwrap();
        let cmd = r#"echo '{"n":1}'; echo '{"n":2}'; echo '{"n":3}'; printf '%2000000s\n' x; sleep 30"#;
        let recorded = Arc::new(Recorded::default());
        let mut ctx = ctx(serde_json::json!({"CMD": cmd, "SUBJECT": "rows", "RESTART_SECS": 5,
            "OFFSET_FIELD": "offset", "OFFSET_START": "0", "OFFSET_COMMIT_MS": 100}));
        (ctx.nats_url, ctx.stream, ctx.host) = (url, "T".into(), recorded.clone());
        ctx.running.store(true, Ordering::SeqCst);
        let running = ctx.running.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(1500));
            running.store(false, Ordering::SeqCst);
        });
        ExecStreamSource.run(&ctx).unwrap();
        let _ = server.kill();
        let _ = server.wait();
        let _ = std::fs::remove_dir_all(&store);
        let said = recorded.0.lock().unwrap();
        let at = |what: &str| said.iter().position(|line| line.contains(what)).unwrap_or_else(|| panic!("{what}: {said:?}"));
        assert!(at("2 lines that it had printed") < at("letter: publish to vx.rows"), "{said:?}");
    }


    /// An `exec-stream-source` running `cmd` against `server`, and what stops it.
    fn streaming(server: &Server, cmd: &str, recorded: &Arc<Recorded>) -> (thread::JoinHandle<()>, Arc<std::sync::atomic::AtomicBool>) {
        let mut ctx = ctx(serde_json::json!({"CMD": cmd, "SUBJECT": "rows", "RESTART_SECS": 5,
            "OFFSET_FIELD": "offset", "OFFSET_START": "0", "OFFSET_COMMIT_MS": 100}));
        (ctx.nats_url, ctx.stream, ctx.host) = (format!("nats://{}", server.at), "T".into(), recorded.clone());
        ctx.running.store(true, Ordering::SeqCst);
        let running = ctx.running.clone();
        (thread::spawn(move || ExecStreamSource.run(&ctx).unwrap()), running)
    }

    /// The records of the stream `T` once it holds `count`, and what came in
    /// the moment after. It has the message of the server's start before them.
    fn stored(server: &Server, count: u64) -> Vec<String> {
        let held = || server.js.stream_state("T").unwrap().last_seq - 1;
        let until = Instant::now() + Duration::from_secs(60);
        while held() < count {
            assert!(Instant::now() < until, "{} of {count}", held());
            thread::sleep(Duration::from_millis(100));
        }
        thread::sleep(Duration::from_millis(500));
        (2..=held() + 1).map(|at| String::from_utf8_lossy(&server.js.get_message("T", at).unwrap().data).into_owned()).collect()
    }

    /// The stream `T` stores messages of so many bytes at most.
    fn stores_at_most(server: &Server, bytes: i64) {
        let ask = |verb: &str, body: String| -> Value {
            let said = server.nc.request(&format!("$JS.API.STREAM.{verb}.T"), body, Duration::from_secs(5)).unwrap();
            let said: Value = serde_json::from_slice(&said.data).unwrap();
            assert!(said["error"].is_null(), "{said}");
            said
        };
        let mut config = ask("INFO", String::new())["config"].clone();
        config["max_msg_size"] = bytes.into();
        ask("UPDATE", config.to_string());
    }

    /// A server that stands still takes every try once it goes on: the record
    /// is in the stream once.
    #[test]
    #[ignore = "starts a nats-server"]
    fn every_try_of_a_record_has_the_id_of_the_record() {
        let server = Server::start();
        let go = std::env::temp_dir().join(format!("vejas-exec-go-{}", std::process::id()));
        let cmd = format!(
            r#"while [ ! -e {} ]; do sleep 0.1; done; echo '{{"n":1}}'; echo '{{"n":2}}'; sleep 60"#,
            go.display()
        );
        let recorded = Arc::new(Recorded::default());
        let (source, running) = streaming(&server, &cmd, &recorded);
        // the source is connected and its command waits
        thread::sleep(Duration::from_secs(1));
        let signal = |name: &str| assert!(Command::new("kill").args([name, &server.pid().to_string()]).status().unwrap().success());
        signal("-STOP");
        std::fs::write(&go, "").unwrap();
        // each failed try is a hop
        let until = Instant::now() + Duration::from_secs(60);
        while recorded.0.lock().unwrap().len() < 2 {
            assert!(Instant::now() < until, "two tries");
            thread::sleep(Duration::from_millis(100));
        }
        signal("-CONT");
        let bodies = stored(&server, 2);
        running.store(false, Ordering::SeqCst);
        source.join().unwrap();
        let _ = std::fs::remove_file(&go);
        assert_eq!(bodies, [r#"{"n":1}"#, r#"{"n":2}"#]);
    }

    /// A record that the stream, or the server, has room for without an id
    /// alone is stored without one.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_record_that_fits_only_without_its_id_goes_without() {
        let conf = std::env::temp_dir().join(format!("vejas-exec-{}.conf", std::process::id()));
        std::fs::write(&conf, "max_payload: 4096\n").unwrap();
        // the server's limit, then a stream's, whose refusal is the server's to give
        for (more, most, record) in [(vec!["-c", conf.to_str().unwrap()], -1, 4096 - 20), (vec![], 1100, 1000)] {
            let server = Server::start_with(&more, "");
            stores_at_most(&server, most);
            let line = format!(r#"{{"n":"{}"}}"#, "x".repeat(record - 8));
            let cmd = format!("echo '{line}'; echo '{{\"n\":2}}'; sleep 60");
            let recorded = Arc::new(Recorded::default());
            let (source, running) = streaming(&server, &cmd, &recorded);
            let bodies = stored(&server, 2);
            running.store(false, Ordering::SeqCst);
            source.join().unwrap();
            assert_eq!(bodies, [line.as_str(), r#"{"n":2}"#]);
            let rows = ["vx.rows".to_string()];
            server.js.create_pull_consumer_with("T", "ids", &rows, crate::connectors::ack_wait(), None, None).unwrap();
            let pulled = server.js.pull_durable("T", "ids", Some("vx.rows")).unwrap();
            let ids: Vec<_> = pulled.round_of(2).unwrap().map(|message| message.envelope().id.is_some()).collect();
            assert_eq!(ids, [false, true], "{most}");
        }
        let _ = std::fs::remove_file(&conf);
    }
}
