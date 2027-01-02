//! A folder on a server, through SFTP version 3: a small client of its own,
//! over the input and the output of a program that carries them there.
//!
//! What differs from a folder of this machine is the protocol's: times are
//! whole seconds, a file has neither a number nor a time of its last change,
//! and a name that is given anew is looked at first, since a server may
//! replace what has it.

#[cfg(test)]
mod folder_tests;
mod login;
#[cfg(test)]
mod login_tests;
#[cfg(test)]
pub(super) mod server_tests;
mod session;
#[cfg(test)]
mod session_tests;
mod wire;
#[cfg(test)]
mod wire_tests;

use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::sync::{Mutex, PoisonError, TryLockError};

use super::folder::{because, is_away, no_folder, nothing_there, one_name, At, Entry, Folder, Seen};
pub(super) use login::{compared, folder, refused, RULES, SCHEME, SETTINGS};
pub(crate) use login::{answer_ssh, OURS};
use session::{Login, Session};
pub(super) use session::{Pace, Program};
use wire::{Ask, Attributes};

/// The parts of a file, and the looks at names, that are on their way at once.
const AT_ONCE: usize = 32;
/// The most memory that the names of a listing take, and the most names that
/// it has: a server could go on for ever.
const LISTED_BYTES: usize = 64 << 20;
const LISTED: usize = 10_000_000;
/// The room that a disk is to have beside a file, or it is said to be full.
const SPARE: u64 = 1 << 20;

/// How a session is opened: what speaks the protocol, started, and what it
/// needs until the server's first answer.
pub(super) type Opens = dyn Fn() -> io::Result<(Program, Box<dyn Login>)> + Send + Sync;

/// A folder on a server. The session is opened by the first operation that
/// needs one; when it is lost, that operation fails and the next one opens
/// another. What need not wait for an answer is asked with what comes before
/// it, as the server does one request after the other, in their order.
pub(super) struct Sftp {
    opens: Box<Opens>,
    /// What stands before the path in the folder's name: `sftp://host:22`.
    server: String,
    /// Its path on the server; one that begins with `/~/` is in the folder of
    /// the login.
    path: String,
    /// What stands after the path in the folder's name: ` as partner`.
    whose: String,
    pace: Pace,
    /// The session, while there is one, and the folder's path in it.
    line: Mutex<Option<(Session, Vec<u8>)>>,
}

/// What stands after the `~` of a path in the folder of the login.
fn in_home(path: &str) -> Option<&str> {
    path.strip_prefix("/~").filter(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// The path of a name in a folder.
fn path_of(folder: &[u8], name: &OsStr) -> io::Result<Vec<u8>> {
    if !one_name(name) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{name:?} is no name in a folder")));
    }
    let between: &[u8] = if folder.ends_with(b"/") { b"" } else { b"/" };
    Ok([folder, between, name.as_bytes()].concat())
}

/// What a server says of a name. None: it leaves out its kind, its size or its
/// time.
fn seen(said: Attributes) -> Option<Seen> {
    let entry = match said.mode? & 0o170_000 {
        0 => return None,
        0o100_000 => Entry::File,
        0o040_000 => Entry::Folder,
        0o120_000 => Entry::Link,
        0o010_000 => Entry::Pipe,
        _ => Entry::Other,
    };
    Some(Seen { entry, size: said.size?, modified: i64::from(said.modified?) * 1_000_000_000, changed: 0, ino: 0 })
}

/// A place on the server, and the look at the folder that it goes through,
/// which is asked and not waited for.
struct Place<'a> {
    path: Vec<u8>,
    through: Option<(u32, &'a OsStr)>,
}

impl Session {
    fn place<'a>(&mut self, root: &[u8], At(through, name): At<'a>) -> io::Result<Place<'a>> {
        let Some(folder) = through else { return Ok(Place { path: path_of(root, name)?, through: None }) };
        let inner = path_of(root, folder)?;
        let path = path_of(&inner, name)?;
        Ok(Place { path, through: Some((self.ask(Ask::Lstat(&inner))?, folder)) })
    }

    /// An error when the folder that a place goes through is a link, or
    /// anything else that is there and is no folder.
    fn reach(&mut self, place: &Place) -> io::Result<()> {
        let Some((id, folder)) = place.through else { return Ok(()) };
        match self.look(id, folder)? {
            Some(seen) if seen.entry != Entry::Folder => Err(no_folder(folder)),
            _ => Ok(()),
        }
    }

    /// What the answer to a look at `name` says: None when nothing has it.
    fn look(&mut self, id: u32, name: &OsStr) -> io::Result<Option<Seen>> {
        let Some(said) = nothing_there(self.attributes(id))? else { return Ok(None) };
        let not_said = || format!("{name:?}: the server does not say its kind, its size and its time");
        seen(said).map(Some).ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, not_said()))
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
            let id = self.ask(Ask::Lstat(&[folder, b"/."].concat()))?;
            self.look(id, OsStr::new(".")).map_err(|e| because("no name of it can be looked at", e))?;
        }
        for some in unsaid.chunks(AT_ONCE) {
            let asked: io::Result<Vec<u32>> = some.iter().map(|name| self.ask(Ask::Lstat(&path_of(folder, name)?))).collect();
            for (name, id) in some.iter().zip(asked?) {
                // one that went away meanwhile is no name of it any more
                let seen = self.look(id, name).map_err(|e| because(format!("{name:?}"), e))?;
                listed.extend(seen.map(|seen| (name.clone(), seen)));
            }
        }
        Ok(listed)
    }

    /// `length` bytes from byte `from` of the file `handle`, or those that it
    /// has there, when it is the one that was `seen` at `path`. Their parts
    /// are asked several at once, and taken in their order.
    fn range(&mut self, handle: &[u8], path: &[u8], seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
        let name = OsStr::from_bytes(path);
        let untouched = |now: Option<Seen>| now.is_some_and(|now| now.untouched(seen));
        let (mut opened, mut after) = (Some(self.ask(Ask::Fstat(handle))?), None);
        let from = from.min(seen.size);
        let end = from + length.min(seen.size - from);
        // what reaches the end of the file also asks whether it ends there
        let to_the_end = end == seen.size;
        let next = (from < end || to_the_end).then_some(from);
        let (mut asked, mut next, mut bytes) = (VecDeque::new(), next, Vec::new());
        loop {
            while let (true, Some(at)) = (asked.len() < AT_ONCE, next) {
                let left = end - at;
                let most = left.clamp(1, u64::from(self.read_most)) as u32;
                asked.push_back((self.ask(Ask::Read { handle, at, most })?, at, most));
                // at the file's end, the last part begins where it ends, and
                // has nothing
                let after_it = at + u64::from(most);
                next = (left > 0 && (after_it < end || to_the_end)).then_some(after_it);
            }
            if next.is_none() && after.is_none() {
                after = Some(self.ask(Ask::Lstat(path))?);
            }
            if let Some(id) = opened.take() {
                // the open followed a link if one took the name meanwhile
                if !untouched(self.look(id, name)?) {
                    return Ok(None);
                }
            }
            let Some((id, at, most)) = asked.pop_front() else { break };
            match self.data(id)? {
                Some(part) if at < end => {
                    bytes.extend_from_slice(&part);
                    let came = part.len() as u32;
                    if came < most {
                        // a server may give less than it was asked for: the
                        // rest comes before what follows, and the last look
                        // comes after it
                        let (at, most) = (at + u64::from(came), most - came);
                        asked.push_front((self.ask(Ask::Read { handle, at, most })?, at, most));
                        after = None;
                    }
                }
                None if at == seen.size => {}
                // it is shorter or longer by now
                _ => return Ok(None),
            }
        }
        let Some(after) = after else { return Ok(None) };
        Ok(untouched(self.look(after, name)?).then_some(bytes))
    }

    /// Writes all of a file that is open, has the server put it on its disk
    /// where it can, and closes it: each answer counts, the last one too.
    fn write(&mut self, handle: &[u8], bytes: &[u8]) -> io::Result<()> {
        let mut asked = VecDeque::new();
        for (nth, part) in bytes.chunks(self.write_most).enumerate() {
            if asked.len() == AT_ONCE {
                asked.pop_front().map_or(Ok(()), |id| self.done(id))?;
            }
            asked.push_back(self.ask(Ask::Write { handle, at: (nth * self.write_most) as u64, bytes: part })?);
        }
        if self.fsync {
            asked.push_back(self.ask(Ask::Fsync(handle))?);
        }
        asked.push_back(self.ask(Ask::Close(handle))?);
        asked.into_iter().try_for_each(|id| self.done(id))
    }

    /// Asks for another name. What has it is replaced, or else the server
    /// refuses: where it has no operation for it, that is its own choice.
    fn ask_rename(&mut self, from: &[u8], to: &[u8]) -> io::Result<u32> {
        self.ask(if self.posix_rename { Ask::PosixRename(from, to) } else { Ask::Rename(from, to) })
    }

    /// Why a file of so many `bytes` was `refused` in this folder: a server has
    /// one answer for a disk that is full and for most of what else can be.
    fn full(&mut self, folder: &[u8], bytes: usize, refused: io::Error) -> io::Error {
        if self.is_over() || refused.kind() != io::ErrorKind::Other {
            return refused;
        }
        match self.room(folder) {
            Ok(Some(room)) if room < bytes as u64 + SPARE => {
                io::Error::new(io::ErrorKind::StorageFull, format!("{refused}: its disk has room for {room} bytes"))
            }
            _ => refused,
        }
    }
}

impl Sftp {
    pub(super) fn new(opens: Box<Opens>, server: String, path: String, pace: Pace) -> Sftp {
        Sftp { opens, server, path, whose: String::new(), pace, line: Mutex::default() }
    }

    /// The folder of one user: `/~/in` of two of them are two folders. They
    /// stand after the path in its name, as the masks take what is before an
    /// `@` for a credential.
    fn of(mut self, user: &str) -> Sftp {
        self.whose = format!(" as {user}");
        self
    }

    /// The folder's name, as it is said and kept.
    fn name(&self) -> String {
        [&*self.server, &self.path, &self.whose].concat()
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
        let mut line = self.line.lock().unwrap_or_else(PoisonError::into_inner);
        // the server may have ended it while nothing was asked of it
        if !line.as_mut().is_some_and(|(session, _)| session.lives()) {
            *line = None;
        }
        let (session, root) = match &mut *line {
            Some(line) => line,
            none => none.insert(self.open_session()?),
        };
        let done = work(session, root);
        session.forget();
        if session.is_over() {
            *line = None;
        }
        done
    }
}

impl Folder for Sftp {
    fn is_at(&self, path: &str) -> io::Result<bool> {
        let path = path.strip_prefix(&self.server).and_then(|path| path.strip_suffix(&self.whose));
        let Some(path) = path.filter(|path| path.starts_with('/')) else { return Ok(false) };
        let parts = |path: &str| path.split('/').filter(|part| !matches!(*part, "" | ".")).map(String::from).collect::<Vec<_>>();
        if parts(path) == parts(&self.path) {
            return Ok(true);
        }
        let same = self.with(|session, root| {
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
        });
        match same {
            // one of them leads nowhere
            Err(e) if !is_away(&e) => Ok(false),
            same => same,
        }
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
            let place = session.place(root, at)?;
            let id = session.ask(Ask::Lstat(&place.path))?;
            session.reach(&place)?;
            session.look(id, at.1)
        })
    }

    fn looks(&self, places: [At; 2]) -> io::Result<[Option<Seen>; 2]> {
        self.with(|session, root| {
            let [one, other] = places.map(|at| {
                let place = session.place(root, at)?;
                let id = session.ask(Ask::Lstat(&place.path))?;
                Ok::<_, io::Error>((place, id, at.1))
            });
            let [one, other] = [one?, other?].map(|(place, id, name)| session.reach(&place).and_then(|()| session.look(id, name)));
            Ok([one?, other?])
        })
    }

    fn read_range(&self, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
        self.with(|session, root| {
            let path = path_of(root, name)?;
            // looked at before it is opened: an open follows a link, and one of
            // a pipe has the server wait
            let id = session.ask(Ask::Lstat(&path))?;
            if !session.look(id, name)?.is_some_and(|now| now.entry == Entry::File && now.untouched(seen)) {
                return Ok(None);
            }
            let id = session.ask(Ask::Open(&path, wire::READ))?;
            let Some(handle) = nothing_there(session.handle(id))? else { return Ok(None) };
            let range = session.range(&handle, &path, seen, from, length);
            session.let_go(&handle);
            range
        })
    }

    fn write_own(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        self.with(|session, root| {
            let path = path_of(root, name)?;
            let id = session.ask(Ask::Open(&path, wire::WRITE_NEW))?;
            let written = session.handle(id).and_then(|handle| {
                let written = session.write(&handle, bytes);
                if written.is_err() {
                    // a part of the file is of no use, and takes room on a full disk
                    session.let_go(&handle);
                    let _ = session.ask(Ask::Remove(&path)).and_then(|id| session.done(id));
                }
                written
            });
            written.map_err(|e| session.full(root, bytes.len(), e))
        })
    }

    fn rename(&self, from: At, to: At) -> io::Result<()> {
        self.with(|session, root| {
            let (from, to) = (session.place(root, from)?, session.place(root, to)?);
            session.reach(&from)?;
            session.reach(&to)?;
            let id = session.ask_rename(&from.path, &to.path)?;
            let refused = match session.done(id) {
                Err(e) if !session.posix_rename && !session.is_over() && e.kind() != io::ErrorKind::NotFound => e,
                done => return done,
            };
            // the one that has the name goes first, and only here: done late, a
            // request to remove it would take the next one
            let id = session.ask(Ask::Remove(&to.path))?;
            match session.done(id) {
                Err(e) if session.is_over() => return Err(e),
                Err(_) => return Err(refused),
                Ok(()) => {}
            }
            let id = session.ask_rename(&from.path, &to.path)?;
            session.done(id)
        })
    }

    fn rename_and_look(&self, from: At, to: At) -> io::Result<Option<Seen>> {
        self.with(|session, root| {
            let (from, place) = (session.place(root, from)?, session.place(root, to)?);
            session.reach(&from)?;
            session.reach(&place)?;
            let renamed = session.ask_rename(&from.path, &place.path)?;
            let id = session.ask(Ask::Lstat(&place.path))?;
            session.done(renamed)?;
            session.look(id, to.1)
        })
    }

    /// Whether the name is taken is asked first: the answer of a server that
    /// refuses a name for it does not say so, and some replace what has it.
    fn rename_new(&self, from: At, to: At) -> io::Result<()> {
        self.with(|session, root| {
            let (from, new) = (session.place(root, from)?, session.place(root, to)?);
            let id = session.ask(Ask::Lstat(&new.path))?;
            session.reach(&from)?;
            session.reach(&new)?;
            if session.look(id, to.1)?.is_some() {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            let id = session.ask(Ask::Rename(&from.path, &new.path))?;
            let refused = match session.done(id) {
                Err(e) if !session.is_over() && e.kind() != io::ErrorKind::NotFound => e,
                done => return done,
            };
            // it may have been taken since
            let id = session.ask(Ask::Lstat(&new.path))?;
            if session.look(id, to.1)?.is_some() {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            if !session.posix_rename {
                return Err(refused);
            }
            // a server that makes a link of the new name refuses it on a file of
            // another user, which the folder may well let move
            let id = session.ask(Ask::PosixRename(&from.path, &new.path))?;
            session.done(id)
        })
    }

    fn remove(&self, at: At) -> io::Result<()> {
        self.with(|session, root| {
            let place = session.place(root, at)?;
            session.reach(&place)?;
            let id = session.ask(Ask::Remove(&place.path))?;
            session.done(id)
        })
    }

    fn make_folder(&self, name: &OsStr) -> io::Result<()> {
        self.with(|session, root| {
            let path = path_of(root, name)?;
            let id = session.ask(Ask::Mkdir(&path))?;
            let refused = match session.done(id) {
                Err(e) if !session.is_over() => e,
                made => return made,
            };
            // as it is when it is there
            let id = session.ask(Ask::Lstat(&path))?;
            match session.look(id, name)? {
                Some(seen) if seen.entry == Entry::Folder => Ok(()),
                Some(_) => Err(no_folder(name)),
                None => Err(refused),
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
        let line = match self.line.try_lock() {
            Ok(mut line) => line.take(),
            Err(TryLockError::Poisoned(line)) => line.into_inner().take(),
            // it is at work
            Err(TryLockError::WouldBlock) => None,
        };
        if let Some((session, _)) = line {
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
