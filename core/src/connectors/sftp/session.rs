//! One session with a server, over the pipes of a program that speaks the
//! protocol on its input and its output.
//!
//! The thread that asks is the one that waits: it polls the program's output,
//! its errors and, when it has something to write, its input at once. So no
//! thread is left behind by a server that is silent, and neither side ever
//! waits for the other to read.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nix::fcntl::{fcntl, FcntlArg, OFlag};
use nix::poll::{poll, PollFd, PollFlags};

use super::wire::{self, Answer, Ask, Attributes, Status, LONGEST};
use crate::connectors::process::Group;

/// How long one wait lasts before the unit's stop is looked at.
const SLICE: Duration = Duration::from_millis(100);
/// How long what is under way may still take once the unit is to stop.
const TO_STOP: Duration = Duration::from_secs(2);
/// How long a program that ended its output may take to say why.
const TO_SAY: Duration = Duration::from_millis(500);
/// How long a program whose input is closed has to end.
const TO_END: Duration = Duration::from_secs(1);
/// What is kept of a program's errors.
const SAID: usize = 4 << 10;
/// The most requests that wait for an answer, wanted or not.
const UNANSWERED: usize = 1000;
/// The bytes of one read and of one write, unless the server takes fewer.
const PART: u32 = 32 << 10;

/// How long a session waits: for each answer, and for whose sake.
#[derive(Clone)]
pub(in crate::connectors) struct Pace {
    pub limit: Duration,
    /// Whether the unit is to go on.
    pub running: Arc<AtomicBool>,
}

/// What speaks the protocol: its pipes, and the program itself, which ends
/// with the session.
pub(in crate::connectors) struct Program {
    pub input: OwnedFd,
    pub output: OwnedFd,
    pub errors: Option<OwnedFd>,
    pub child: Option<Group>,
}

impl Program {
    /// An error keeps its kind: `NotFound` when the machine lacks the program.
    pub(in crate::connectors) fn start(command: &mut Command) -> io::Result<Program> {
        command.process_group(0).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        let name = command.get_program().to_os_string();
        let cannot = |e: io::Error| io::Error::new(e.kind(), format!("{name:?} cannot be started: {e}"));
        let mut group = Group::spawn(command).map_err(cannot)?;
        let child = group.child();
        let (Some(input), Some(output), errors) = (child.stdin.take(), child.stdout.take(), child.stderr.take()) else {
            return Err(cannot(io::Error::other("it has no pipes")));
        };
        Ok(Program { input: input.into(), output: output.into(), errors: errors.map(Into::into), child: Some(group) })
    }
}

/// What a program needs until the server's first answer. It is dropped then, or
/// when there is none.
pub(in crate::connectors) trait Login: Send {
    /// Why there is none, from what the program said on its errors.
    fn why(&self, said: &[u8]) -> String {
        wire::shown_end(said)
    }

    /// Whether what it said so far is that there will be none, though it goes
    /// on.
    fn is_refused(&self, _said: &[u8]) -> bool {
        false
    }
}

impl Login for () {}

/// What becomes of the answer to a request.
enum Wait {
    /// It is to come, with that many bytes of a file at most.
    Coming(u32),
    Came(Answer),
    /// Nobody wants it any more.
    Unwanted,
}

pub(super) struct Session {
    input: File,
    output: File,
    errors: Option<File>,
    child: Option<Group>,
    /// Until the server's first answer.
    login: Option<Box<dyn Login>>,
    pace: Pace,
    /// When the unit's stop was first seen.
    stops: Option<Instant>,
    /// What came and is no whole answer yet. It grows with what came, never
    /// with the length that an answer says.
    got: Vec<u8>,
    /// The end of what the program said on its errors: why it ends comes last,
    /// after the greetings and the warnings.
    said: Vec<u8>,
    next: u32,
    /// Each request made whose answer was not taken.
    waits: BTreeMap<u32, Wait>,
    /// The server has said what it is, and can be asked.
    open: bool,
    over: bool,
    /// The folder of the login, when it was asked for.
    pub home: Option<OsString>,
    pub posix_rename: bool,
    pub fsync: bool,
    /// It says how much room its disk has.
    pub statvfs: bool,
    /// The most bytes of one read, and of one write.
    pub read_most: u32,
    pub write_most: usize,
}

fn lost(why: impl Into<String>) -> (io::ErrorKind, String) {
    (io::ErrorKind::ConnectionAborted, why.into())
}

impl Session {
    /// A session with `program`, ready to be asked. `home`: ask for the folder
    /// of the login too.
    pub(super) fn start(program: Program, login: Box<dyn Login>, pace: Pace, home: bool) -> io::Result<Session> {
        let ours = |pipe: OwnedFd| fcntl(&pipe, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).map(|_| File::from(pipe));
        let mut session = Session {
            input: ours(program.input)?,
            output: ours(program.output)?,
            errors: program.errors.map(ours).transpose()?,
            child: program.child,
            login: Some(login),
            pace,
            stops: None,
            got: Vec::new(),
            said: Vec::new(),
            next: 1,
            waits: BTreeMap::new(),
            open: false,
            over: false,
            home: None,
            posix_rename: false,
            fsync: false,
            statvfs: false,
            read_most: PART,
            write_most: PART as usize,
        };
        session.send(&wire::init())?;
        let first = session.first()?;
        session.login = None;
        let Some((version, extensions)) = wire::greeting(&first) else {
            return Err(session.end(lost("the server's first answer says no version of SFTP")));
        };
        if version != wire::VERSION {
            let why = format!("the server speaks version {version} of SFTP, and version {} is what is asked of it", wire::VERSION);
            return Err(session.end(lost(why)));
        }
        let has = |name: &str, known: &str| extensions.iter().any(|(extension, version)| extension == name && version == known);
        (session.posix_rename, session.fsync) = (has(wire::POSIX_RENAME, "1"), has(wire::FSYNC, "1"));
        session.statvfs = has(wire::STATVFS, "2");
        let limits = has(wire::LIMITS, "1").then(|| session.ask(Ask::Limits)).transpose()?;
        let home = home.then(|| session.ask(Ask::Realpath(b"."))).transpose()?;
        if let Some(id) = limits {
            session.limits(id)?;
        }
        session.home = home.map(|id| session.path(id)).transpose()?;
        session.open = true;
        session.said.clear();
        Ok(session)
    }

    /// What the server takes in one read and in one write. One that refuses
    /// to say has no limit that is known.
    fn limits(&mut self, id: u32) -> io::Result<()> {
        let reply = match self.answer(id)? {
            Answer::Reply(reply) => reply,
            Answer::Status(_) => return Ok(()),
            other => return Err(self.odd(&other)),
        };
        let Some((read, write)) = wire::limits(&reply) else { return Err(self.odd(&Answer::Reply(reply))) };
        // 0 says none, and a server that says next to nothing is not believed
        let within = |most: u64| if most == 0 { PART } else { most.clamp(64, u64::from(PART)) as u32 };
        (self.read_most, self.write_most) = (within(read), within(write) as usize);
        Ok(())
    }

    /// The bytes that the disk of a path takes yet. None: the server does not
    /// say.
    pub(super) fn room(&mut self, path: &[u8]) -> io::Result<Option<u64>> {
        if !self.statvfs {
            return Ok(None);
        }
        let id = self.ask(Ask::Room(path))?;
        match self.answer(id)? {
            Answer::Reply(reply) => Ok(wire::room(&reply)),
            Answer::Status(_) => Ok(None),
            other => Err(self.odd(&other)),
        }
    }

    /// The end of the session, and why.
    fn end(&mut self, (kind, why): (io::ErrorKind, String)) -> io::Error {
        self.over = true;
        self.child = None;
        self.login = None;
        self.waits.clear();
        self.got = Vec::new();
        // what could not be opened took nothing of what was asked
        io::Error::new(if self.open { kind } else { io::ErrorKind::NotConnected }, why)
    }

    pub(super) fn is_over(&self) -> bool {
        self.over
    }

    fn odd(&mut self, answer: &Answer) -> io::Error {
        let kind = match answer {
            Answer::Status(_) => "a status",
            Answer::Handle(_) => "a handle",
            Answer::Data(_) => "data",
            Answer::Names(_) => "names",
            Answer::Attributes(_) => "attributes",
            Answer::Reply(_) => "a reply",
        };
        self.end(lost(format!("the server gives {kind} as an answer to a request that takes none")))
    }

    /// Whether it can be asked more: a server may end a session of which
    /// nothing is asked.
    pub(super) fn lives(&mut self) -> bool {
        while !self.over {
            match self.take_in().and_then(|came| self.sort().map(|_| came)) {
                Ok(true) => {}
                Ok(false) => return true,
                Err(_) => return false,
            }
        }
        false
    }

    /// Ends it as the server expects: the program has a second to end.
    pub(super) fn close(self) {
        let Session { input, child, .. } = self;
        drop(input);
        let until = Instant::now() + TO_END;
        while child.as_ref().is_some_and(|child| child.ended().is_none()) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Makes a request, whose answer is asked for by the id it gives.
    pub(super) fn ask(&mut self, ask: Ask) -> io::Result<u32> {
        if self.waits.len() >= UNANSWERED {
            return Err(self.end(lost("the server leaves requests without an answer")));
        }
        let id = self.next;
        self.next = self.next.wrapping_add(1);
        let most = if let Ask::Read { most, .. } = ask { most } else { 0 };
        self.waits.insert(id, Wait::Coming(most));
        self.send(&ask.packet(id)).map(|()| id)
    }

    /// Closes what was opened, without a wait for the answer, which changes
    /// nothing.
    pub(super) fn let_go(&mut self, handle: &[u8]) {
        if !self.over {
            let _ = self.ask(Ask::Close(handle));
        }
    }

    /// Nobody wants the answers to what was asked so far.
    pub(super) fn forget(&mut self) {
        self.waits.retain(|_, wait| {
            let comes = !matches!(wait, Wait::Came(_));
            *wait = Wait::Unwanted;
            comes
        });
    }

    pub(super) fn done(&mut self, id: u32) -> io::Result<()> {
        match self.answer(id)? {
            Answer::Status(Status { code: Status::OK, .. }) => Ok(()),
            Answer::Status(status) => Err(status.error()),
            other => Err(self.odd(&other)),
        }
    }

    pub(super) fn handle(&mut self, id: u32) -> io::Result<Vec<u8>> {
        match self.refused(id)? {
            Answer::Handle(handle) => Ok(handle),
            other => Err(self.odd(&other)),
        }
    }

    pub(super) fn attributes(&mut self, id: u32) -> io::Result<Attributes> {
        match self.refused(id)? {
            Answer::Attributes(attributes) => Ok(attributes),
            other => Err(self.odd(&other)),
        }
    }

    /// The bytes that were read, fewer than were asked for now and then; None
    /// at the end of the file.
    pub(super) fn data(&mut self, id: u32) -> io::Result<Option<Vec<u8>>> {
        match self.to_the_end(id)? {
            // one that gives nothing would be asked for ever
            Some(Answer::Data(data)) if !data.is_empty() => Ok(Some(data)),
            None => Ok(None),
            Some(other) => Err(self.odd(&other)),
        }
    }

    /// Names of a folder; None when it has no more.
    pub(super) fn names(&mut self, id: u32) -> io::Result<Option<Vec<(OsString, Attributes)>>> {
        match self.to_the_end(id)? {
            Some(Answer::Names(names)) if !names.is_empty() => Ok(Some(names)),
            None => Ok(None),
            Some(other) => Err(self.odd(&other)),
        }
    }

    /// The one path that is the answer to a [`Ask::Realpath`].
    pub(super) fn path(&mut self, id: u32) -> io::Result<OsString> {
        match self.refused(id)? {
            Answer::Names(mut names) if names.len() == 1 => Ok(names.remove(0).0),
            other => Err(self.odd(&other)),
        }
    }

    /// An answer that is no status, unless it is an error.
    fn refused(&mut self, id: u32) -> io::Result<Answer> {
        match self.answer(id)? {
            Answer::Status(status) if status.code != Status::OK => Err(status.error()),
            answer => Ok(answer),
        }
    }

    fn to_the_end(&mut self, id: u32) -> io::Result<Option<Answer>> {
        match self.answer(id)? {
            Answer::Status(Status { code: Status::EOF, .. }) => Ok(None),
            Answer::Status(status) if status.code != Status::OK => Err(status.error()),
            answer => Ok(Some(answer)),
        }
    }

    fn answer(&mut self, id: u32) -> io::Result<Answer> {
        let mut until = Instant::now() + self.pace.limit;
        loop {
            match self.waits.remove(&id) {
                Some(Wait::Came(answer)) => return Ok(answer),
                Some(waits) => self.waits.insert(id, waits),
                // the session is over, or this answer was taken
                None => return Err(self.end(lost("the session is over"))),
            };
            self.hear(until, false)?;
            if self.sort()? {
                until = Instant::now() + self.pace.limit;
            }
        }
    }

    /// The first packet of the server, the only one without an id.
    fn first(&mut self) -> io::Result<Vec<u8>> {
        let until = Instant::now() + self.pace.limit;
        loop {
            if let Some(packet) = self.packet()? {
                return Ok(packet);
            }
            self.hear(until, false)?;
            if let Some(login) = self.login.as_ref().filter(|login| login.is_refused(&self.said)) {
                let why = login.why(&self.said);
                return Err(self.end(lost(why)));
            }
        }
    }

    fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.over {
            return Err(self.end(lost("the session is over")));
        }
        let (mut left, mut until) = (bytes, Instant::now() + self.pace.limit);
        while !left.is_empty() {
            match self.input.write(left) {
                Ok(written) if written > 0 => {
                    left = &left[written..];
                    until = Instant::now() + self.pace.limit;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.hear(until, true)?;
                    if self.sort()? {
                        until = Instant::now() + self.pace.limit;
                    }
                }
                // it reads no more, and may say why
                _ => return Err(self.closed()),
            }
        }
        Ok(())
    }

    /// Waits until the program says something, or takes something when there
    /// is some `to_write`, for [`SLICE`] at most. An error past `until`, and
    /// once the unit has to stop.
    fn hear(&mut self, until: Instant, to_write: bool) -> io::Result<()> {
        let now = Instant::now();
        if self.pace.running.load(Ordering::SeqCst) {
            self.stops = None;
        } else if now >= *self.stops.get_or_insert(now + TO_STOP) {
            return Err(self.end(lost("the unit is to stop")));
        }
        if now >= until {
            let why = format!("the server gives no answer within {:?}", self.pace.limit);
            return Err(self.end((io::ErrorKind::TimedOut, why)));
        }
        let wait = SLICE.min(until - now).as_millis() as u16 + 1;
        let mut pipes = vec![PollFd::new(self.output.as_fd(), PollFlags::POLLIN)];
        if to_write {
            pipes.push(PollFd::new(self.input.as_fd(), PollFlags::POLLOUT));
        }
        if let Some(errors) = &self.errors {
            pipes.push(PollFd::new(errors.as_fd(), PollFlags::POLLIN));
        }
        // what came is found by the reads, which do not wait
        let _ = poll(&mut pipes, wait);
        self.hear_errors();
        self.take_in().map(|_| ())
    }

    /// Takes what the program has written, without a wait. Whether there was
    /// something.
    fn take_in(&mut self) -> io::Result<bool> {
        let mut read = [0; PART as usize];
        match self.output.read(&mut read) {
            Ok(0) => Err(self.closed()),
            Ok(n) => {
                self.got.extend_from_slice(&read[..n]);
                Ok(true)
            }
            Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => Ok(false),
            Err(e) => Err(self.end(lost(format!("the server's answers cannot be read: {e}")))),
        }
    }

    /// Takes what the program has written on its errors, without a wait: their
    /// end is kept.
    fn hear_errors(&mut self) {
        let Some(errors) = &mut self.errors else { return };
        let mut read = [0; SAID];
        match errors.read(&mut read) {
            Ok(n) if n > 0 => {
                self.said.extend_from_slice(&read[..n]);
                self.said.drain(..self.said.len().saturating_sub(SAID));
            }
            Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => {}
            _ => self.errors = None,
        }
    }

    /// The program ended its output, or reads no more: the session is over,
    /// for what it says on one of its pipes.
    fn closed(&mut self) -> io::Error {
        let until = Instant::now() + TO_SAY;
        loop {
            let mut read = [0; SAID];
            if let Ok(n) = self.output.read(&mut read) {
                self.got.extend_from_slice(&read[..n]);
            }
            self.hear_errors();
            let Some(errors) = &self.errors else { break };
            if self.got.len() > LONGEST || Instant::now() >= until {
                break;
            }
            let _ = poll(&mut [PollFd::new(errors.as_fd(), PollFlags::POLLIN)], 10u16);
        }
        let said = match &self.login {
            Some(login) if !self.said.is_empty() => login.why(&self.said),
            _ => wire::shown_end(&self.said),
        };
        let why = match (self.foreign(), said) {
            (Some(text), _) => text,
            (None, said) if !said.is_empty() => said,
            _ if self.got.is_empty() => "the server ended the session".into(),
            _ => "the server ended the session in the middle of an answer".into(),
        };
        self.end(lost(why))
    }

    /// What is said of an output that is none of the protocol's, as the
    /// greeting of a login shell: its first four bytes make a length that no
    /// answer has.
    fn foreign(&self) -> Option<String> {
        let length = u32::from_be_bytes(*self.got.first_chunk()?) as usize;
        let text = || format!("the server answers something else than SFTP, which begins with {:?}", wire::shown(&self.got));
        (length == 0 || length > LONGEST).then(text)
    }

    /// Takes the next whole packet out of what came.
    fn packet(&mut self) -> io::Result<Option<Vec<u8>>> {
        if let Some(why) = self.foreign() {
            return Err(self.end(lost(why)));
        }
        let Some(head) = self.got.first_chunk() else { return Ok(None) };
        let length = 4 + u32::from_be_bytes(*head) as usize;
        if self.got.len() < length {
            return Ok(None);
        }
        let left = self.got.split_off(length);
        let mut packet = std::mem::replace(&mut self.got, left);
        packet.drain(..4);
        Ok(Some(packet))
    }

    /// Gives each answer that came to its request. Whether there was one.
    fn sort(&mut self) -> io::Result<bool> {
        let mut came = false;
        while let Some(packet) = self.packet()? {
            let Some((id, answer)) = wire::answer(&packet) else {
                return Err(self.end(lost("the server's answer is cut, or none of the protocol's")));
            };
            match self.waits.remove(&id) {
                Some(Wait::Coming(most)) => {
                    if matches!(&answer, Answer::Data(data) if data.len() > most as usize) {
                        return Err(self.end(lost("the server gives more bytes of a file than it was asked for")));
                    }
                    self.waits.insert(id, Wait::Came(answer));
                }
                Some(Wait::Unwanted) => {}
                Some(Wait::Came(_)) | None => {
                    return Err(self.end(lost("the server answers a request that was not made")));
                }
            }
            came = true;
        }
        Ok(came)
    }
}
