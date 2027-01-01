//! A folder on a server, through SFTP version 3: a small client of its own,
//! over the input and the output of a program that carries them there.
//!
//! What differs from a folder of this machine is the protocol's: times are
//! whole seconds, a file has neither a number nor a time of its last change,
//! and a name that is given anew is looked at first, since a server may
//! replace what has it.

#[cfg(test)]
pub(super) mod server_tests;
mod session;
mod wire;
#[cfg(test)]
mod wire_tests;

use std::any::Any;
use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};
use std::io::{self, Cursor, Read};
use std::os::unix::ffi::OsStrExt;
use std::sync::{Arc, Mutex, MutexGuard};

use super::folder::{because, no_folder, one_name, At, Entry, Folder, Seen};
pub(super) use session::{Pace, Program};
use session::Session;
use wire::{Ask, Attributes};

/// The parts of a file, and the looks at names, that are on their way at once.
const AT_ONCE: usize = 32;
/// The most memory that the names of a listing take, and the most names that
/// it has: a server could go on for ever.
const LISTED_BYTES: usize = 64 << 20;
const LISTED: usize = 10_000_000;

/// How a session is opened: what speaks the protocol, started, and what it
/// needs until the server's first answer, which is dropped then, or when
/// there is none.
pub(super) type Opens = dyn Fn() -> io::Result<(Program, Box<dyn Any + Send>)> + Send + Sync;

/// A folder on a server. The session is opened by the first operation that
/// needs one; when it is lost, that operation fails and the next one opens
/// another.
pub(super) struct Sftp {
    opens: Box<Opens>,
    /// What stands before the path in the folder's name: `sftp://host:22`.
    server: String,
    /// Its path on the server; one that begins with `/~/` is in the folder of
    /// the login.
    path: String,
    pace: Pace,
    line: Arc<Mutex<Line>>,
}

/// The session, while there is one.
#[derive(Default)]
struct Line {
    session: Option<Session>,
    /// The folder's path in this session.
    root: Vec<u8>,
}

fn lock(line: &Mutex<Line>) -> MutexGuard<'_, Line> {
    line.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What stands after the `~` of a path in the folder of the login.
fn in_home(path: &str) -> Option<&str> {
    path.strip_prefix("/~").filter(|rest| rest.is_empty() || rest.starts_with('/'))
}

fn joined(folder: &[u8], name: &OsStr) -> Vec<u8> {
    let between: &[u8] = if folder.ends_with(b"/") { b"" } else { b"/" };
    [folder, between, name.as_bytes()].concat()
}

/// What a server says of a name. None: it leaves out its kind, its size or its
/// time.
fn seen(said: Attributes) -> Option<Seen> {
    let entry = match said.mode? & 0o170_000 {
        0 => return None,
        0o100_000 => Entry::File,
        0o040_000 => Entry::Folder,
        _ => Entry::Other,
    };
    Some(Seen { entry, size: said.size?, modified: i64::from(said.modified?) * 1_000_000_000, changed: 0, ino: 0 })
}

fn not_said(name: &OsStr) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, format!("{name:?}: the server does not say its kind, its size and its time"))
}

impl Session {
    /// Asks what has the name `path`: None when nothing does.
    fn look(&mut self, id: u32, name: &OsStr) -> io::Result<Option<Seen>> {
        match self.attributes(id) {
            Ok(said) => seen(said).map(Some).ok_or_else(|| not_said(name)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The names of the folder `handle` that `takes` wants.
    fn listed(&mut self, folder: &[u8], handle: &[u8], takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
        let (mut listed, mut unsaid) = (Vec::new(), Vec::new());
        let (mut names, mut bytes) = (0, 0);
        loop {
            let id = self.ask(Ask::Readdir(handle))?;
            let Some(some) = self.names(id)? else { break };
            names += some.len();
            for (name, said) in some {
                if name == "." || name == ".." || !takes(&name) {
                    continue;
                }
                if !one_name(&name) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("the server lists {name:?}, which is no name")));
                }
                bytes += size_of::<(OsString, Seen)>() + name.len();
                match seen(said) {
                    Some(seen) => listed.push((name, seen)),
                    None => unsaid.push(name),
                }
            }
            if bytes > LISTED_BYTES || names > LISTED {
                return Err(io::Error::new(io::ErrorKind::FileTooLarge, "the folder has more names than can be read"));
            }
        }
        if names == 0 {
            // a server leaves out the names that it cannot look at, the
            // folder's own among them
            let id = self.ask(Ask::Lstat(&joined(folder, OsStr::new("."))))?;
            if let Err(e) = self.look(id, OsStr::new(".")) {
                return Err(because("no name of it can be looked at", e));
            }
        }
        for some in unsaid.chunks(AT_ONCE) {
            let asked: io::Result<Vec<u32>> = some.iter().map(|name| self.ask(Ask::Lstat(&joined(folder, name)))).collect();
            for (name, id) in some.iter().zip(asked?) {
                // one that went away meanwhile is no name of it any more
                let seen = self.look(id, name).map_err(|e| because(format!("{name:?}"), e))?;
                listed.extend(seen.map(|seen| (name.clone(), seen)));
            }
        }
        Ok(listed)
    }

    /// Writes all of a file that is open, has the server put it on its disk
    /// where it can, and closes it: each answer counts, the last one too.
    fn write(&mut self, handle: &[u8], bytes: &[u8]) -> io::Result<()> {
        let (mut asked, mut written) = (VecDeque::new(), Ok(()));
        for (nth, part) in bytes.chunks(self.write_most).enumerate() {
            if asked.len() == AT_ONCE {
                written = asked.pop_front().map_or(Ok(()), |id| self.done(id));
            }
            if written.is_err() {
                break;
            }
            asked.push_back(self.ask(Ask::Write { handle, at: (nth * self.write_most) as u64, bytes: part })?);
        }
        if written.is_ok() && self.fsync {
            asked.push_back(self.ask(Ask::Fsync(handle))?);
        }
        asked.push_back(self.ask(Ask::Close(handle))?);
        for id in asked {
            let done = self.done(id);
            written = written.and(done);
        }
        written
    }
}

impl Sftp {
    pub(super) fn new(opens: Box<Opens>, server: String, path: String, pace: Pace) -> Sftp {
        Sftp { opens, server, path, pace, line: Arc::default() }
    }

    /// The folder's name, as it is said and kept.
    pub(super) fn name(&self) -> String {
        format!("{}{}", self.server, self.path)
    }

    fn open_session(&self) -> io::Result<(Session, Vec<u8>)> {
        // whatever it is, it says nothing of the folder's files
        let (program, login) = (self.opens)().map_err(|e| io::Error::new(io::ErrorKind::NotConnected, e.to_string()))?;
        let home = in_home(&self.path);
        let session = Session::start(program, login, self.pace.clone(), home.is_some())?;
        let root = match (home, &session.home) {
            (Some(rest), Some(home)) => [home.as_bytes(), rest.as_bytes()].concat(),
            _ => self.path.as_bytes().to_vec(),
        };
        Ok((session, root))
    }

    /// Does `work` in the session, which is opened when there is none, given
    /// the folder's path.
    fn with<T>(&self, work: impl FnOnce(&mut Session, &[u8]) -> io::Result<T>) -> io::Result<T> {
        let mut line = lock(&self.line);
        // the server may have ended it while nothing was asked of it
        if line.session.as_mut().is_some_and(|session| !session.lives()) {
            line.session = None;
        }
        if line.session.is_none() {
            let (session, root) = self.open_session()?;
            (line.session, line.root) = (Some(session), root);
        }
        let Line { session: Some(session), root, .. } = &mut *line else { return Err(io::ErrorKind::NotConnected.into()) };
        let done = work(session, root);
        if session.is_over() {
            line.session = None;
        }
        done
    }

    /// The path of a name, once the folder it goes through is known to be
    /// one: a link is not followed.
    fn path(session: &mut Session, root: &[u8], At(folder, name): At) -> io::Result<Vec<u8>> {
        if let Some(bad) = folder.into_iter().chain([name]).find(|name| !one_name(name)) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{bad:?} is no name in a folder")));
        }
        let Some(folder) = folder else { return Ok(joined(root, name)) };
        let path = joined(root, folder);
        let id = session.ask(Ask::Lstat(&path))?;
        match session.look(id, folder)? {
            Some(seen) if seen.entry != Entry::Folder => Err(no_folder(folder)),
            _ => Ok(joined(&path, name)),
        }
    }

    fn there(session: &mut Session, path: &[u8], name: &OsStr) -> io::Result<Option<Seen>> {
        let id = session.ask(Ask::Lstat(path))?;
        session.look(id, name)
    }
}

impl Folder for Sftp {
    fn is_at(&self, path: &str) -> bool {
        let Some(path) = path.strip_prefix(&self.server).filter(|path| path.starts_with('/')) else { return false };
        let parts = |path: &str| path.split('/').filter(|part| !matches!(*part, "" | ".")).map(String::from).collect::<Vec<_>>();
        parts(path) == parts(&self.path)
            || self
                .with(|session, root| {
                    let other = match in_home(path) {
                        Some(rest) => {
                            let id = session.ask(Ask::Realpath(b"."))?;
                            [session.path(id)?.as_bytes(), rest.as_bytes()].concat()
                        }
                        None => path.as_bytes().to_vec(),
                    };
                    let asked = [session.ask(Ask::Realpath(root))?, session.ask(Ask::Realpath(&other))?];
                    let [one, other] = asked.map(|id| session.path(id));
                    Ok(one? == other?)
                })
                .unwrap_or(false)
    }

    fn list(&self, takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
        self.with(|session, root| {
            let id = session.ask(Ask::Opendir(root))?;
            let handle = session.handle(id)?;
            let listed = session.listed(root, &handle, takes);
            session.let_go(&handle);
            listed
        })
    }

    fn look(&self, at: At) -> io::Result<Option<Seen>> {
        self.with(|session, root| {
            let path = Sftp::path(session, root, at)?;
            Sftp::there(session, &path, at.1)
        })
    }

    fn open(&self, name: &OsStr) -> io::Result<(Box<dyn Read>, Seen)> {
        let (handle, seen, of, most) = self.with(|session, root| {
            let path = Sftp::path(session, root, At::top(name))?;
            let Some(named) = Sftp::there(session, &path, name)? else { return Err(io::ErrorKind::NotFound.into()) };
            let no_file = || io::Error::new(io::ErrorKind::InvalidInput, "no regular file");
            if named.entry != Entry::File {
                return Err(no_file());
            }
            let id = session.ask(Ask::Open(&path, wire::READ))?;
            let handle = session.handle(id)?;
            let id = session.ask(Ask::Fstat(&handle))?;
            let opened = session.attributes(id).and_then(|said| seen(said).ok_or_else(|| not_said(name)));
            let why = match opened {
                // an open follows a link, which may have taken the name since
                Ok(opened) if opened.alike(&named) => return Ok((handle, opened, session.number, session.read_most)),
                Ok(opened) if opened.entry != Entry::File => no_file(),
                Ok(_) => io::Error::new(io::ErrorKind::NotFound, "another file took its name as it was opened"),
                Err(e) => e,
            };
            session.let_go(&handle);
            Err(why)
        })?;
        let line = self.line.clone();
        let reading = Reading { line, of, handle, size: seen.size, most, asked: VecDeque::new(), next: 0, came: Cursor::default(), ended: false };
        Ok((Box::new(reading), seen))
    }

    fn write_new(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        self.with(|session, root| {
            let path = Sftp::path(session, root, At::top(name))?;
            let id = session.ask(Ask::Open(&path, wire::WRITE_NEW))?;
            let handle = session.handle(id)?;
            let written = session.write(&handle, bytes);
            if written.is_err() && !session.is_over() {
                // a part of the file is of no use, and takes room on a full disk
                let removed = session.ask(Ask::Remove(&path)).and_then(|id| session.done(id));
                let _ = removed;
            }
            written
        })
    }

    /// Where the server has no operation that replaces a name, the name is
    /// without a file for a moment.
    fn rename(&self, from: At, to: At) -> io::Result<()> {
        self.with(|session, root| {
            let (from, to) = (Sftp::path(session, root, from)?, Sftp::path(session, root, to)?);
            if session.posix_rename {
                let id = session.ask(Ask::PosixRename(&from, &to))?;
                return session.done(id);
            }
            let id = session.ask(Ask::Remove(&to))?;
            match session.done(id) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            let id = session.ask(Ask::Rename(&from, &to))?;
            session.done(id)
        })
    }

    fn rename_new(&self, from: At, to: At) -> io::Result<()> {
        self.with(|session, root| {
            let (path, new) = (Sftp::path(session, root, from)?, Sftp::path(session, root, to)?);
            if Sftp::there(session, &new, to.1)?.is_some() {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            let id = session.ask(Ask::Rename(&path, &new))?;
            match session.done(id) {
                // the name may have been taken since, which has no answer of
                // its own
                Err(e) if !session.is_over() && e.kind() != io::ErrorKind::NotFound => {
                    Err(Sftp::there(session, &new, to.1)?.map_or(e, |_| io::ErrorKind::AlreadyExists.into()))
                }
                done => done,
            }
        })
    }

    fn remove(&self, at: At) -> io::Result<()> {
        self.with(|session, root| {
            let path = Sftp::path(session, root, at)?;
            let id = session.ask(Ask::Remove(&path))?;
            session.done(id)
        })
    }

    fn make_folder(&self, name: &OsStr) -> io::Result<()> {
        self.with(|session, root| {
            let path = Sftp::path(session, root, At::top(name))?;
            let there = |seen: Seen| if seen.entry == Entry::Folder { Ok(()) } else { Err(no_folder(name)) };
            if let Some(seen) = Sftp::there(session, &path, name)? {
                return there(seen);
            }
            let id = session.ask(Ask::Mkdir(&path))?;
            match session.done(id) {
                // another one may have made it since
                Err(e) if !session.is_over() => Sftp::there(session, &path, name)?.map_or(Err(e), there),
                made => made,
            }
        })
    }

    /// The server does not say on which disk a folder is: a move that it
    /// refuses says so.
    fn apart(&self, name: &OsStr) -> io::Result<bool> {
        match self.look(At::top(name))? {
            Some(seen) if seen.entry != Entry::Folder => Err(no_folder(name)),
            _ => Ok(false),
        }
    }

    /// A file is on the server's disk once it is written, where the server
    /// can say so; the protocol has nothing for the names.
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn rest(&self) -> bool {
        let session = lock(&self.line).session.take();
        if let Some(session) = session {
            session.close();
        }
        true
    }
}

impl Drop for Sftp {
    fn drop(&mut self) {
        self.rest();
    }
}

/// A file that is read: its parts are asked ahead, several at once, and given
/// in their order.
struct Reading {
    line: Arc<Mutex<Line>>,
    /// The number of the session that opened it.
    of: u64,
    handle: Vec<u8>,
    /// What the server said of its size, which is how far it is asked ahead.
    size: u64,
    /// The most bytes of one part.
    most: u32,
    /// The parts on their way, in their order: the request, where it begins,
    /// and its length.
    asked: VecDeque<(u32, u64, u32)>,
    /// Where the next part to ask for begins.
    next: u64,
    /// The part that is being given.
    came: Cursor<Vec<u8>>,
    ended: bool,
}

impl Reading {
    /// The session that opened the file, unless it is over.
    fn session(line: &mut Line, of: u64) -> Option<&mut Session> {
        line.session.as_mut().filter(|session| session.number == of)
    }

    fn ask(&mut self, session: &mut Session) -> io::Result<()> {
        while self.asked.len() < AT_ONCE {
            // one part past the size says that the file ends there, and what it
            // has beyond is asked for one part after the other
            let most = match self.size.checked_sub(self.next) {
                Some(left @ 1..) => left.min(u64::from(self.most)) as u32,
                _ if self.asked.back().is_some_and(|(_, at, _)| *at >= self.size) => break,
                _ => self.most,
            };
            let id = session.ask(Ask::Read { handle: &self.handle, at: self.next, most })?;
            self.asked.push_back((id, self.next, most));
            self.next += u64::from(most);
        }
        Ok(())
    }

    /// Takes the next part, once the ones after it are on their way.
    fn part(&mut self, session: &mut Session) -> io::Result<()> {
        self.ask(session)?;
        let Some((id, at, most)) = self.asked.pop_front() else { return Ok(()) };
        let Some(data) = session.data(id)? else {
            self.ended = true;
            return Ok(());
        };
        let length = data.len() as u32;
        if at >= self.size {
            self.next = at + u64::from(length);
        } else if length < most {
            // a server may give less than it was asked for: the rest comes
            // before what follows
            let (at, most) = (at + u64::from(length), most - length);
            let id = session.ask(Ask::Read { handle: &self.handle, at, most })?;
            self.asked.push_front((id, at, most));
        }
        self.came = Cursor::new(data);
        Ok(())
    }
}

impl Read for Reading {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        loop {
            let given = self.came.read(into)?;
            if given > 0 || self.ended || into.is_empty() {
                return Ok(given);
            }
            let line = self.line.clone();
            let mut line = lock(&line);
            let Some(session) = Reading::session(&mut line, self.of) else {
                return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "the session that opened the file is over"));
            };
            let came = self.part(session);
            if session.is_over() {
                line.session = None;
            }
            came?;
        }
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        if let Some(session) = Reading::session(&mut lock(&self.line), self.of) {
            self.asked.iter().for_each(|(id, ..)| session.forget(*id));
            session.let_go(&self.handle);
        }
    }
}
