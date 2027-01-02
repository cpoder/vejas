//! A folder of files, as `file-poll` reads it and `file-out` writes it: its
//! URL, what may be a name in it, the event of one file, and the operations,
//! behind [`Folder`], so that another kind of folder can come beside the one
//! of this machine.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nix::unistd::geteuid;
use serde_json::value::{to_raw_value, RawValue};
use serde_json::Value;
use vejas_connector::clock::iso8601_utc;
use vejas_connector::settings::{setting, Kind, Setting};

use super::silent::Timed;
use super::{body, sftp, Config, Ctx};
use crate::vjs::charsets::{decode, encode, Charset};

pub(super) const URL: Setting = Setting {
    name: "URL",
    kind: Kind::Text { default: None },
    needed: true,
    about: "the folder: file:///data/in, or sftp://host/in on a server",
};
pub(super) const BODY: Setting = Setting {
    name: "BODY",
    kind: Kind::OneOf { among: &["text", "json", "base64"], default: None },
    needed: true,
    about: "what `body` holds of the file: its text, its JSON document, or the base64 of its bytes",
};
pub(super) const CHARSET: Setting = setting(
    "CHARSET",
    Kind::Text { default: None },
    "the encoding of the file with BODY = \"text\", as decode() and encode() name it; utf-8 when unset",
);

/// The folder that `url` names: what stands after `file://` is the path, as it
/// is written.
pub(super) fn path_of(url: &str) -> Result<PathBuf, String> {
    let Some(rest) = url.strip_prefix("file://") else {
        return Err("URL is a folder of this machine, as file:///data/in, or one of a server, as sftp://host/in".into());
    };
    let path = rest.strip_prefix("localhost").filter(|path| path.starts_with('/')).unwrap_or(rest);
    if !path.starts_with('/') {
        return Err("URL has no host, and its path is absolute: three slashes, as in file:///data/in".into());
    }
    as_written(path)?;
    Ok(PathBuf::from(path))
}

/// Why the path of a URL cannot be read as it is written.
pub(super) fn as_written(path: &str) -> Result<(), String> {
    if path.contains(['?', '#']) {
        return Err("URL takes no query and no fragment: it ends with the path".into());
    }
    let escaped = path.as_bytes().windows(3).any(|w| w[0] == b'%' && w[1].is_ascii_hexdigit() && w[2].is_ascii_hexdigit());
    if escaped {
        return Err("URL is read as it is written, with no percent escapes: write the character itself".into());
    }
    Ok(())
}

/// The folder that the settings name, and its name as it is said and kept: the
/// one of a server has its user there. `running` is whether the unit is to go
/// on: what waits for a server ends with it. A folder of this machine is timed,
/// under the name of the `unit` that reads or writes it ([`Timed`]).
pub(super) fn of(config: &Config, running: &Arc<AtomicBool>, unit: &str) -> Result<(Box<dyn Folder>, String), String> {
    let url = config.need("URL")?;
    #[cfg(test)]
    if let Some(folder) = sftp::server_tests::folder(&url, running) {
        return Ok((Box::new(folder), url));
    }
    if url.starts_with(sftp::SCHEME) {
        let (folder, name) = sftp::folder(config, running)?;
        return Ok((Box::new(folder), name));
    }
    let path = path_of(&url)?;
    sftp::refused(config)?;
    let name = path.display().to_string();
    Ok((Box::new(Timed::new(Box::new(Local(path)), unit, &name)), name))
}

/// Whether the URL of these settings names a folder of this machine.
pub(super) fn of_this_machine(config: &Config) -> bool {
    config.str("URL").is_some_and(|url| url.starts_with("file://"))
}

/// Whether `name` is one name in a folder: it leads nowhere else.
pub(super) fn one_name(name: &OsStr) -> bool {
    let bytes = name.as_bytes();
    !matches!(bytes, b"" | b"." | b"..") && !bytes.contains(&b'/') && !bytes.contains(&0)
}

/// A place in a folder: a name, in the folder itself or in one folder of it.
#[derive(Clone, Copy)]
pub(super) struct At<'a>(pub Option<&'a OsStr>, pub &'a OsStr);

impl<'a> At<'a> {
    pub(super) fn top(name: &'a (impl AsRef<OsStr> + ?Sized)) -> At<'a> {
        At(None, name.as_ref())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Entry {
    File,
    Folder,
    Link,
    Pipe,
    /// A socket, a device.
    Other,
}

/// What a folder says of one of its names, without following a link.
#[derive(Clone, Copy, Debug)]
pub(super) struct Seen {
    pub entry: Entry,
    pub size: u64,
    /// When it was last written, in nanoseconds since 1970.
    pub modified: i64,
    /// When anything of it last changed, its name and its rights included; 0
    /// where the folder does not say. A file moved away and back has another.
    pub changed: i64,
    /// Its number on its disk; 0 where nothing says it.
    pub ino: u64,
}

impl Seen {
    /// Whether it is of the same kind and size, and was written at the same
    /// time. A copy can be given the time of another file.
    pub(super) fn alike(&self, other: &Seen) -> bool {
        (self.entry, self.size, self.modified) == (other.entry, other.size, other.modified)
    }

    /// Whether it is alike, and the same file where both have a number.
    pub(super) fn same(&self, other: &Seen) -> bool {
        self.alike(other) && (self.ino == other.ino || self.ino == 0 || other.ino == 0)
    }

    /// Whether nothing of it changed since, its rights and its name included.
    pub(super) fn untouched(&self, other: &Seen) -> bool {
        self.same(other) && self.changed == other.changed
    }

    fn of(metadata: &fs::Metadata) -> Seen {
        let entry = if metadata.is_file() {
            Entry::File
        } else if metadata.is_dir() {
            Entry::Folder
        } else if metadata.is_symlink() {
            Entry::Link
        } else if metadata.file_type().is_fifo() {
            Entry::Pipe
        } else {
            Entry::Other
        };
        let nanos = |secs: i64, nanos: i64| secs.saturating_mul(1_000_000_000).saturating_add(nanos);
        Seen {
            entry,
            size: metadata.len(),
            modified: nanos(metadata.mtime(), metadata.mtime_nsec()),
            changed: nanos(metadata.ctime(), metadata.ctime_nsec()),
            ino: metadata.ino(),
        }
    }
}

/// One folder. A name given to it is one name ([`one_name`]), and a folder of
/// it that a name goes through is a folder and no link: nothing it does
/// reaches past it.
pub(super) trait Folder: Send + Sync {
    /// Whether `path` leads to this folder, however it is written. An error
    /// when a server that could tell is away.
    fn is_at(&self, path: &str) -> io::Result<bool>;
    /// The names in it that `takes` wants, with what each is, in no order. An
    /// error when one of them cannot be looked at.
    fn list(&self, takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>>;
    /// None when there is nothing of that name.
    fn look(&self, at: At) -> io::Result<Option<Seen>>;
    /// Look at two names, the first one first.
    fn looks(&self, [one, other]: [At; 2]) -> io::Result<[Option<Seen>; 2]> {
        Ok([self.look(one)?, self.look(other)?])
    }
    /// What a regular file of it holds, when it is the one that was `seen`.
    /// None when it is another one by now, or when it was written before the
    /// whole of it was read. A link is not followed.
    fn read(&self, name: &OsStr, seen: &Seen) -> io::Result<Option<Vec<u8>>> {
        self.read_range(name, seen, 0, u64::MAX)
    }
    /// The same of `length` bytes of it from byte `from`, or of those that it
    /// has there. Each call opens the file, and looks before and after.
    fn read_range(&self, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>>;
    /// Whether a file of it is another user's, who alone may move it. False
    /// where the folder does not say.
    fn owner_moves(&self, _name: &OsStr) -> io::Result<bool> {
        Ok(false)
    }
    /// A new file of it with `bytes`, on the disk when this returns. The name
    /// is one of ours, that none had before ([`once`]).
    fn write_own(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()>;
    /// Give a file another name. What had that name is replaced.
    fn rename(&self, from: At, to: At) -> io::Result<()>;
    /// Give a file a name that nothing has, then look at what has it.
    fn rename_and_look(&self, from: At, to: At) -> io::Result<Option<Seen>> {
        self.rename(from, to)?;
        self.look(to)
    }
    /// Give a file another name, and fail with `AlreadyExists` when that name
    /// is taken. Done again after a stop, it ends what was begun.
    fn rename_new(&self, from: At, to: At) -> io::Result<()>;
    fn remove(&self, at: At) -> io::Result<()>;
    /// Make a folder in it, unless it is there.
    fn make_folder(&self, name: &OsStr) -> io::Result<()>;
    /// Whether a folder in it is on another file system, where no file can be
    /// moved to. False when nothing has that name, and an error when what has
    /// it is no folder.
    fn apart(&self, name: &OsStr) -> io::Result<bool>;
    /// Have the disk keep the names of the folder as they are. Where the
    /// folder cannot be asked for it, the system writes them in its own time,
    /// and that is no error: the files themselves are on the disk.
    fn sync(&self) -> io::Result<()>;
    /// Let go of what it keeps open from one operation to the next, as a
    /// session with a server: the next one opens it again. False when it
    /// never keeps anything.
    fn rest(&self) -> bool {
        false
    }
}

/// An error of the same kind, which says first what could not be done.
pub(super) fn because(what: impl std::fmt::Display, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

/// Whether this error says that the folder itself is away, and nothing of the
/// file it was met on: its server cannot be reached, is silent, or went away.
pub(super) fn is_away(e: &io::Error) -> bool {
    use io::ErrorKind::{ConnectionAborted, NotConnected, StaleNetworkFileHandle, TimedOut};
    matches!(e.kind(), ConnectionAborted | NotConnected | StaleNetworkFileHandle | TimedOut)
}

/// A folder of this machine.
pub(super) struct Local(pub PathBuf);

impl Local {
    fn path(&self, at: At) -> io::Result<PathBuf> {
        let refused = |name: &OsStr| io::Error::new(io::ErrorKind::InvalidInput, format!("{name:?} is no name in a folder"));
        let mut path = self.0.clone();
        if let Some(folder) = at.0 {
            if !one_name(folder) {
                return Err(refused(folder));
            }
            path.push(folder);
            match fs::symlink_metadata(&path) {
                Ok(metadata) if !metadata.is_dir() => return Err(no_folder(folder)),
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        if !one_name(at.1) {
            return Err(refused(at.1));
        }
        path.push(at.1);
        Ok(path)
    }

    /// The file of this name, when it is the one that was `seen`.
    fn open(&self, name: &OsStr, seen: &Seen) -> io::Result<Option<fs::File>> {
        // O_NONBLOCK: a pipe that took the file's place does not hold the open
        let how = libc::O_NOFOLLOW | libc::O_NONBLOCK;
        let opened = fs::OpenOptions::new().read(true).custom_flags(how).open(self.path(At::top(name))?);
        let Some(file) = nothing_there(opened)? else { return Ok(None) };
        let opened = Seen::of(&file.metadata()?);
        Ok((opened.entry == Entry::File && opened.untouched(seen)).then_some(file))
    }

    /// The bytes of a range of the `file` of this name, unless it is written
    /// meanwhile.
    fn range(&self, mut file: fs::File, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
        let from = from.min(seen.size);
        let most = length.min(seen.size - from);
        file.seek(SeekFrom::Start(from))?;
        let mut bytes = Vec::with_capacity(usize::try_from(most).unwrap_or(0));
        // at its end, one byte more than it had says that it grew
        let more = u64::from(from + most == seen.size);
        file.take(most + more).read_to_end(&mut bytes)?;
        let after = self.look(At::top(name))?;
        let all = bytes.len() as u64 == most && after.is_some_and(|after| after.untouched(seen));
        Ok(all.then_some(bytes))
    }
}

pub(super) fn no_folder(name: &OsStr) -> io::Error {
    io::Error::new(io::ErrorKind::NotADirectory, format!("{name:?} is no folder: a link is not followed"))
}

/// Whether two looks, of a path each, were at one file or one folder.
fn one(looks: [io::Result<fs::Metadata>; 2]) -> bool {
    matches!(looks, [Ok(one), Ok(other)] if (one.dev(), one.ino()) == (other.dev(), other.ino()))
}

/// Whether the sticky bit of a folder of this `mode` keeps the user `me` from
/// moving a file.
fn sticky(mode: u32, file_owner: u32, folder_owner: u32, me: u32) -> bool {
    const ROOT: u32 = 0;
    mode & 0o1000 != 0 && ![file_owner, folder_owner, ROOT].contains(&me)
}

pub(super) fn nothing_there<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl Folder for Local {
    fn is_at(&self, path: &str) -> io::Result<bool> {
        // paths are compared by their parts: a slash more is nothing
        Ok(self.0 == Path::new(path) || one([fs::metadata(&self.0), fs::metadata(path)]))
    }

    fn list(&self, takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
        let mut listed = Vec::new();
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            let name = entry.file_name();
            if !takes(&name) {
                continue;
            }
            // one that went away meanwhile is no name of it any more
            let metadata = nothing_there(entry.metadata()).map_err(|e| because(format!("{name:?}"), e))?;
            listed.extend(metadata.map(|metadata| (name, Seen::of(&metadata))));
        }
        Ok(listed)
    }

    fn look(&self, at: At) -> io::Result<Option<Seen>> {
        Ok(nothing_there(fs::symlink_metadata(self.path(at)?))?.map(|metadata| Seen::of(&metadata)))
    }

    fn read_range(&self, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
        match self.open(name, seen)? {
            Some(file) => self.range(file, name, seen, from, length),
            None => Ok(None),
        }
    }

    fn owner_moves(&self, name: &OsStr) -> io::Result<bool> {
        let (folder, file) = (fs::metadata(&self.0)?, fs::symlink_metadata(self.path(At::top(name))?));
        Ok(nothing_there(file)?.is_some_and(|file| sticky(folder.mode(), file.uid(), folder.uid(), geteuid().as_raw())))
    }

    fn write_own(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(At::top(name))?;
        let mut file = fs::OpenOptions::new().write(true).create_new(true).custom_flags(libc::O_NOFOLLOW).open(&path)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        if written.is_err() {
            // a part of the file is of no use, and takes room on a full disk
            let _ = fs::remove_file(&path);
        }
        written
    }

    fn rename(&self, from: At, to: At) -> io::Result<()> {
        fs::rename(self.path(from)?, self.path(to)?)
    }

    fn rename_new(&self, from: At, to: At) -> io::Result<()> {
        let (from, to) = (self.path(from)?, self.path(to)?);
        match fs::hard_link(&from, &to) {
            Ok(()) => fs::remove_file(&from),
            // a stop came between the two: both are names of one file
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && one([&from, &to].map(fs::symlink_metadata)) => {
                fs::remove_file(&from)
            }
            Err(e) if matches!(e.kind(), io::ErrorKind::AlreadyExists | io::ErrorKind::NotFound) => Err(e),
            // no link can be made: the file system has none, or the file is
            // another user's
            Err(_) => match nothing_there(fs::symlink_metadata(&to))? {
                Some(_) => Err(io::ErrorKind::AlreadyExists.into()),
                None => fs::rename(from, to),
            },
        }
    }

    fn remove(&self, at: At) -> io::Result<()> {
        fs::remove_file(self.path(at)?)
    }

    fn make_folder(&self, name: &OsStr) -> io::Result<()> {
        let path = self.path(At::top(name))?;
        match fs::create_dir(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && fs::symlink_metadata(&path)?.is_dir() => Ok(()),
            made => made,
        }
    }

    fn apart(&self, name: &OsStr) -> io::Result<bool> {
        let path = self.path(At::top(name))?;
        match nothing_there(fs::symlink_metadata(path))? {
            Some(inner) if inner.is_dir() => other_file_system(&self.0, &inner),
            Some(_) => Err(no_folder(name)),
            None => Ok(false),
        }
    }

    fn sync(&self) -> io::Result<()> {
        let folder = match fs::File::open(&self.0) {
            // it may be written and not listed
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => return Ok(()),
            opened => opened?,
        };
        match folder.sync_all() {
            // its file system does not know how
            Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::EBADF)) => Ok(()),
            synced => synced,
        }
    }
}

fn other_file_system(folder: &Path, inner: &fs::Metadata) -> io::Result<bool> {
    Ok(fs::metadata(folder)?.dev() != inner.dev())
}

/// What the names begin with of the files that the two drivers make for
/// themselves. None is ever taken.
pub(super) const OWN: &str = ".vejas-";

/// The most bytes of a name.
pub(super) const NAME_MAX: usize = 255;

/// What the names begin with that one unit gives: other units may use the
/// folder, and other runtimes.
pub(super) fn own(ctx: &Ctx) -> String {
    format!("{OWN}{}-", &digest(format!("{}\0{}", ctx.subj_root, ctx.place).as_bytes())[..8])
}

/// A number for a name that no name had before, in this process or in one that
/// ran before it: the microseconds since 1970, or the one after the last.
///
/// A server may do what a session asked of it long after that session was given
/// up. With a name that is used once, such a request meets nothing that
/// another one put there.
pub(super) fn once() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_micros() as u64);
    let next = |last: u64| now.max(last + 1);
    LAST.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |last| Some(next(last))).map_or(now, next)
}

/// The first 32 hex digits of the sha256 of `bytes`.
pub(super) fn digest(bytes: &[u8]) -> String {
    let hash = ring::digest::digest(&ring::digest::SHA256, bytes);
    hash.as_ref().iter().take(16).map(|byte| format!("{byte:02x}")).collect()
}

/// Whether a file can be made in the folder, by making one and removing it.
pub(super) fn writable(folder: &dyn Folder) -> Result<(), String> {
    let name = OsString::from(format!("{OWN}{}-{:x}", std::process::id(), once()));
    folder
        .write_own(&name, b"")
        .and_then(|()| folder.remove(At::top(&name)))
        .map_err(|e| format!("the folder cannot be written: {e}"))
}

/// What is said of a folder to move files to that is on another file system.
pub(super) fn on_another_file_system(name: &str) -> String {
    format!(
        "the folder {name:?} is on another file system than the one that is read: a file is moved there by renaming it, \
         which cannot cross file systems, and a copy can be cut short"
    )
}

/// How the content of a file stands in `body`.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Way {
    Text(Charset),
    Json,
    Base64,
}

impl Way {
    pub(super) fn of(config: &Config) -> Result<Way, String> {
        let way = config.need("BODY")?;
        let charset = config.str("CHARSET");
        if way != "text" && charset.is_some() {
            return Err(format!("CHARSET goes with BODY = \"text\", and BODY is {way:?}"));
        }
        Ok(match way.as_str() {
            "json" => Way::Json,
            "base64" => Way::Base64,
            _ => {
                let name = charset.unwrap_or_else(|| "utf-8".into());
                Way::Text(Charset::named(&name).ok_or_else(|| {
                    format!("CHARSET {name:?} is no encoding that decode() and encode() know, as utf-8 or windows-1252")
                })?)
            }
        })
    }

    /// The most bytes that a file can have for its `body` to fit in `room`
    /// bytes: two of UTF-16 may make one of the message.
    pub(super) fn most_bytes(self, room: usize) -> u64 {
        let room = room as u64;
        match self {
            Way::Text(Charset::Utf16 | Charset::Utf16Le | Charset::Utf16Be) => room.saturating_mul(2),
            _ => room,
        }
    }

    /// `body`, of the bytes of a file. A JSON document stays as it is written:
    /// its numbers, and the order of its keys.
    pub(super) fn body_of(self, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let text = match self {
            Way::Json => {
                let bytes = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
                return serde_json::from_slice(bytes).map_err(|why| format!("BODY is \"json\", and the file is no JSON: {why}"));
            }
            Way::Text(charset) => decode(bytes, charset, &mut |_| Ok(()))?.map_err(|why| why.told(charset, false))?,
            Way::Base64 => base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes),
        };
        to_raw_value(&text).map_err(|why| why.to_string())
    }

    /// The bytes of the file that `body` says; a JSON document as it stands in
    /// the message.
    pub(super) fn bytes_of(self, body: &RawValue) -> Result<Vec<u8>, String> {
        let value = || serde_json::from_str::<Value>(body.get()).map_err(|why| format!("body cannot be read: {why}"));
        match self {
            Way::Json => Ok(body.get().as_bytes().to_vec()),
            Way::Base64 => body::bytes("base64", "body", &value()?),
            Way::Text(charset) => {
                let Value::String(text) = value()? else {
                    return Err("BODY is \"text\", and body is no text".into());
                };
                encode(&text, charset, &mut |_| Ok(()))?
                    .map_err(|(c, at)| format!("CHARSET has no character U+{:04X}, here character {at} of body", u32::from(c)))
            }
        }
    }
}

/// A time as the event says it, to the millisecond.
fn time_shown(nanos: i64) -> String {
    let nanos = u64::try_from(nanos).unwrap_or(0);
    let seconds = iso8601_utc(nanos / 1_000_000_000);
    format!("{}.{:03}Z", seconds.trim_end_matches('Z'), nanos % 1_000_000_000 / 1_000_000)
}

/// The event of one file, as `file-poll` publishes it.
pub(super) fn event(name: &str, seen: Seen, body: &RawValue) -> Vec<u8> {
    message(name, seen, None, body.get())
}

/// Which part of its file an event holds, where `file-poll` cuts files.
#[derive(Clone, Copy)]
pub(super) struct Piece {
    /// From 1.
    pub part: u64,
    pub last: bool,
    /// The number of its first record in the file.
    pub first_record: u64,
}

/// The event of one part of a file.
pub(super) fn part_event(name: &str, seen: Seen, piece: Piece, body: &RawValue) -> Vec<u8> {
    message(name, seen, Some(piece), body.get())
}

/// The bytes of a part's event beside the digits of its number and of that of
/// its first record, and beside what its text takes between the quotes, with
/// `last` false.
pub(super) fn part_frame(name: &str, seen: Seen) -> usize {
    let none = Piece { part: 0, last: false, first_record: 0 };
    message(name, seen, Some(none), "\"\"").len() - 2
}

fn message(name: &str, seen: Seen, piece: Option<Piece>, body: &str) -> Vec<u8> {
    let (name, modified) = (Value::from(name), Value::from(time_shown(seen.modified)));
    let piece = piece.map_or_else(String::new, |Piece { part, last, first_record }| {
        format!(r#""part":{part},"last":{last},"first_record":{first_record},"#)
    });
    format!(r#"{{"name":{name},"size":{},"modified":{modified},{piece}"body":{body}}}"#, seen.size).into_bytes()
}

/// The name and the body of an event, as `file-out` reads it. One part of a
/// file that `SPLIT` cut is refused: it is not the file. The rest of the event
/// is not looked at.
pub(super) fn read_event(data: &[u8]) -> Result<(String, Box<RawValue>), String> {
    let mut event: BTreeMap<String, Box<RawValue>> =
        serde_json::from_slice(data).map_err(|_| "the message is no JSON object".to_string())?;
    let name = event.get("name").ok_or("the message has no name")?;
    let name = serde_json::from_str(name.get()).map_err(|_| "the message's name is no text".to_string())?;
    let body = event.remove("body").ok_or("the message has no body")?;
    let part = event.get("part").and_then(|part| serde_json::from_str::<u64>(part.get()).ok());
    let last = event.get("last").and_then(|last| serde_json::from_str::<bool>(last.get()).ok());
    if let (Some(part), Some(last)) = (part, last) {
        if part != 1 || !last {
            return Err(format!(
                "this is part {part} of a file that SPLIT cut, and a file with this name would hold that part alone: \
                 a flow that writes each part emits {{name, body}} with a name of its own"
            ));
        }
    }
    Ok((name, body))
}

#[cfg(test)]
pub(super) mod tests {
    use serde_json::json;

    use super::*;

    /// How a test reaches its folder.
    #[derive(Clone, Copy, Debug, PartialEq)]
    pub(crate) enum Kind {
        /// On this machine.
        Here,
        /// Through OpenSSH's server.
        OpenSsh,
        /// Through a server that does the least that the protocol asks.
        Other,
        /// Through one that copies a file to rename it, which has another time
        /// then. Few tests are played on it.
        Copies,
    }

    impl Kind {
        pub(crate) fn url(self, path: &str) -> String {
            let scheme = match self {
                Kind::Here => "file",
                Kind::OpenSsh => "sftp-server",
                Kind::Other => "other-server",
                Kind::Copies => "copying-server",
            };
            format!("{scheme}://{path}")
        }
    }

    /// Plays each test of a list on each kind of folder. Those on OpenSSH's
    /// server start that program, and with `live` all start a `nats-server`.
    macro_rules! on_each_kind {
        ($list:ident: $($name:ident),* $(,)?) => {
            mod $list {
                mod here { $(#[test] fn $name() { super::super::$name(crate::connectors::folder::tests::Kind::Here) })* }
                mod other { $(#[test] fn $name() { super::super::$name(crate::connectors::folder::tests::Kind::Other) })* }
                mod openssh { $(
                    #[test]
                    #[ignore = "starts an sftp-server"]
                    fn $name() { super::super::$name(crate::connectors::folder::tests::Kind::OpenSsh) }
                )* }
            }
        };
        (live $list:ident: $($name:ident),* $(,)?) => {
            mod $list {
                crate::connectors::folder::tests::on_each_kind!(@live here Here $($name)*);
                crate::connectors::folder::tests::on_each_kind!(@live other Other $($name)*);
                crate::connectors::folder::tests::on_each_kind!(@live openssh OpenSsh $($name)*);
            }
        };
        (@live $kind:ident $of:ident $($name:ident)*) => {
            mod $kind { $(
                #[test]
                #[ignore = "starts a nats-server"]
                fn $name() { super::super::$name(crate::connectors::folder::tests::Kind::$of) }
            )* }
        };
    }
    pub(crate) use on_each_kind;

    pub(crate) fn runs() -> Arc<AtomicBool> {
        Arc::new(AtomicBool::new(true))
    }

    /// A folder of a test's own, on this machine, removed with it, and how
    /// the test reaches it.
    pub(crate) struct Temp(pub PathBuf, pub Kind);

    impl Temp {
        pub(crate) fn new() -> Temp {
            Temp::on(Kind::Here)
        }

        pub(crate) fn on(kind: Kind) -> Temp {
            Temp(Temp::under(&std::env::temp_dir()).kept(), kind)
        }

        /// Its path, and it is not removed.
        pub(crate) fn kept(self) -> PathBuf {
            std::mem::ManuallyDrop::new(self).0.clone()
        }

        /// A folder in it, reached in the same way.
        pub(crate) fn inner(&self, name: &str) -> Temp {
            Temp(self.0.join(name), self.1)
        }

        /// It, as a driver has it.
        pub(crate) fn made(&self) -> Box<dyn Folder> {
            let config = json!({"URL": self.url()});
            of(&Config(config.as_object().unwrap().clone()), &runs(), "connector:files").unwrap().0
        }

        pub(crate) fn under(base: &Path) -> Temp {
            static MADE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let nth = MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = base.join(format!("vejas-files-{}-{nth}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Temp(path, Kind::Here)
        }

        pub(crate) fn url(&self) -> String {
            self.1.url(&self.0.display().to_string())
        }

        pub(crate) fn write(&self, name: &str, bytes: impl AsRef<[u8]>) {
            fs::write(self.0.join(name), bytes).unwrap();
        }

        pub(crate) fn read(&self, name: &str) -> Option<Vec<u8>> {
            fs::read(self.0.join(name)).ok()
        }

        /// Every name in it, sorted.
        pub(crate) fn names(&self) -> Vec<String> {
            let listed = Local(self.0.clone()).list(&|_| true).unwrap();
            let mut names: Vec<String> = listed.into_iter().map(|(name, _)| name.to_string_lossy().into_owned()).collect();
            names.sort();
            names
        }

        /// Every file in it and in the folders of it, sorted, as `done/a=` and
        /// its content.
        pub(crate) fn all(&self) -> Vec<String> {
            let mut all = Vec::new();
            for name in self.names() {
                match fs::read_dir(self.0.join(&name)) {
                    Ok(inner) => all.extend(inner.map(|entry| format!("{name}/{}", entry.unwrap().file_name().to_string_lossy()))),
                    Err(_) => all.push(name),
                }
            }
            all.sort();
            all.into_iter().map(|name| format!("{name}={}", String::from_utf8_lossy(&self.read(&name).unwrap()))).collect()
        }

        pub(crate) fn rights(&self, mode: u32) {
            fs::set_permissions(&self.0, std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
        }

        /// Write a file whole under another name, then give it its own. Each
        /// one is written a second later than the one before it: where a time
        /// is said in whole seconds, it is another one too.
        pub(crate) fn put(&self, name: &str, bytes: impl AsRef<[u8]>) {
            static PUT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
            let later = std::time::Duration::from_secs(PUT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
            let under = self.0.join(".of a partner");
            fs::write(&under, &bytes).unwrap();
            fs::File::options().write(true).open(&under).unwrap().set_modified(SystemTime::now() + later).unwrap();
            fs::rename(under, self.0.join(name)).unwrap();
        }

        /// Write a name again with the time that it had: over the file that is
        /// there, as `cp -p` does, or under another name first, as `rsync -t`.
        pub(crate) fn again(&self, name: &str, bytes: impl AsRef<[u8]>, over: bool) {
            let time = fs::metadata(self.0.join(name)).unwrap().modified().unwrap();
            let under = self.0.join(if over { name } else { ".of a partner" });
            fs::write(&under, bytes).unwrap();
            fs::File::options().write(true).open(&under).unwrap().set_modified(time).unwrap();
            fs::rename(under, self.0.join(name)).unwrap();
        }
    }

    /// A folder to which something happens just before each operation on it,
    /// named with the name it is on; the operation is not done when that is an
    /// error.
    pub(crate) struct Meddled<F>(pub Box<dyn Folder>, pub F);

    impl<F: Fn(&str, &OsStr) -> io::Result<()> + Send + Sync> Folder for Meddled<F> {
        fn is_at(&self, path: &str) -> io::Result<bool> {
            self.0.is_at(path)
        }
        fn list(&self, takes: &dyn Fn(&OsStr) -> bool) -> io::Result<Vec<(OsString, Seen)>> {
            (self.1)("list", OsStr::new(""))?;
            self.0.list(takes)
        }
        fn look(&self, at: At) -> io::Result<Option<Seen>> {
            (self.1)("look", at.1)?;
            self.0.look(at)
        }
        fn read_range(&self, name: &OsStr, seen: &Seen, from: u64, length: u64) -> io::Result<Option<Vec<u8>>> {
            (self.1)("read", name)?;
            self.0.read_range(name, seen, from, length)
        }
        /// What is refused with EPERM is another user's.
        fn owner_moves(&self, name: &OsStr) -> io::Result<bool> {
            match (self.1)("owner_moves", name) {
                Err(e) if e.raw_os_error() == Some(libc::EPERM) => Ok(true),
                before => before.and_then(|()| self.0.owner_moves(name)),
            }
        }
        fn write_own(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
            (self.1)("write_own", name)?;
            self.0.write_own(name, bytes)
        }
        fn rename(&self, from: At, to: At) -> io::Result<()> {
            (self.1)("rename", from.1)?;
            self.0.rename(from, to)
        }
        fn rename_new(&self, from: At, to: At) -> io::Result<()> {
            (self.1)("rename_new", from.1)?;
            self.0.rename_new(from, to)
        }
        fn remove(&self, at: At) -> io::Result<()> {
            (self.1)("remove", at.1)?;
            self.0.remove(at)
        }
        fn make_folder(&self, name: &OsStr) -> io::Result<()> {
            (self.1)("make_folder", name)?;
            self.0.make_folder(name)
        }
        fn apart(&self, name: &OsStr) -> io::Result<bool> {
            (self.1)("apart", name)?;
            self.0.apart(name)
        }
        fn sync(&self) -> io::Result<()> {
            (self.1)("sync", OsStr::new(""))?;
            self.0.sync()
        }
        fn rest(&self) -> bool {
            let _ = (self.1)("rest", OsStr::new(""));
            self.0.rest()
        }
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_url_is_file_and_an_absolute_path_as_written() {
        assert_eq!(path_of("file:///data/in").unwrap(), Path::new("/data/in"));
        assert_eq!(path_of("file://localhost/data/in").unwrap(), Path::new("/data/in"));
        assert_eq!(path_of("file:///data/100% in/é").unwrap(), Path::new("/data/100% in/é"));
        for (url, says) in [
            ("file://data/in", "three slashes"),
            ("file://localhost", "three slashes"),
            ("file://user:secret@host/in", "three slashes"),
            ("file://", "three slashes"),
            ("/data/in", "file:///data/in"),
            ("ftp://h/in", "sftp://host/in"),
            ("file:///in?x=1", "no query"),
            ("file:///in#a", "no fragment"),
            ("file:///my%20in", "write the character itself"),
        ] {
            let why = path_of(url).unwrap_err();
            assert!(why.contains(says) && !why.contains("secret"), "{url}: {why}");
        }
    }

    /// Do `act` on a file until its last change is at another time: two
    /// changes within one tick of the file system's clock have the same.
    pub(crate) fn changed(folder: &Temp, name: &str, act: fn(&Temp, &str)) {
        let last = || Local(folder.0.clone()).look(At::top(name)).unwrap().unwrap().changed;
        let before = last();
        while last() == before {
            act(folder, name);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    pub(crate) const RIGHTS: fn(&Temp, &str) = |folder, name| {
        let rights = std::os::unix::fs::PermissionsExt::from_mode(0o600);
        fs::set_permissions(folder.0.join(name), rights).unwrap();
    };
    /// Written again over the file that is there, with the time it had.
    pub(crate) const SAME_OVER: fn(&Temp, &str) = |folder, name| folder.again(name, "1", true);
    pub(crate) const OTHER_OVER: fn(&Temp, &str) = |folder, name| folder.again(name, "2", true);

    on_each_kind!(on_kinds:
        no_name_leads_out_of_the_folder,
        a_folder_is_known_however_its_path_is_written,
        a_listing_says_what_each_wanted_name_is_or_fails,
        a_new_name_is_given_only_when_it_is_free,
        a_range_of_a_file_is_what_it_has_there,
        a_range_of_a_file_that_became_another_one_is_none,
    );

    fn a_range_of_a_file_is_what_it_has_there(on: Kind) {
        let temp = Temp::on(on);
        // more than one answer of a server takes
        let has: Vec<u8> = (0..200_000u32).map(|n| (n % 251) as u8).collect();
        temp.write("a", &has);
        temp.write("empty", "");
        let folder = temp.made();
        for (name, has) in [("a", &has[..]), ("empty", &[][..])] {
            let name = OsStr::new(name);
            let seen = folder.look(At::top(name)).unwrap().unwrap();
            let size = has.len() as u64;
            assert_eq!(folder.read(name, &seen).unwrap().as_deref(), Some(has));
            for (from, length) in [
                (0, u64::MAX),
                (0, size),
                (0, 10),
                (10, 0),
                (10, 20),
                (32_760, 70_000),
                (size.saturating_sub(10), 10),
                (size.saturating_sub(10), 100),
                (size, 10),
                (size + 10, 10),
                (u64::MAX, u64::MAX),
            ] {
                let begin = from.min(size) as usize;
                let end = from.saturating_add(length).min(size) as usize;
                let got = folder.read_range(name, &seen, from, length).unwrap();
                assert_eq!(got.as_deref(), Some(&has[begin..end]), "{name:?}: {length} from {from}");
            }
        }
    }

    /// Between two calls another file takes the name, or it is written again.
    fn a_range_of_a_file_that_became_another_one_is_none(on: Kind) {
        let acts: [(&str, fn(&Temp)); 5] = [
            ("replaced", |temp| temp.put("a", "abcdefgh")),
            ("longer", |temp| temp.again("a", "12345678 and more", true)),
            ("shorter", |temp| temp.again("a", "123", true)),
            ("written again", |temp| temp.put("a", "12345678")),
            ("removed", |temp| fs::remove_file(temp.0.join("a")).unwrap()),
        ];
        for (what, act) in acts {
            let temp = Temp::on(on);
            temp.write("a", "12345678");
            let (folder, name) = (temp.made(), OsStr::new("a"));
            let seen = folder.look(At::top(name)).unwrap().unwrap();
            assert_eq!(folder.read_range(name, &seen, 0, 2).unwrap().unwrap(), b"12", "{what}");
            act(&temp);
            for (from, length) in [(2, 2), (6, 2), (0, u64::MAX), (100, 1)] {
                assert_eq!(folder.read_range(name, &seen, from, length).unwrap(), None, "{what}: {length} from {from}");
            }
        }
    }

    fn no_name_leads_out_of_the_folder(on: Kind) {
        let (temp, outside) = (Temp::on(on), Temp::new());
        outside.write("kept", "kept");
        fs::create_dir(temp.0.join("in")).unwrap();
        let inner = temp.inner("in");
        let folder = inner.made();
        temp.write("in/a", "a");
        let a = folder.look(At::top("a")).unwrap().unwrap();
        for name in ["", ".", "..", "../x", "a/b", "/etc/passwd", "a\0b"] {
            let name = OsStr::new(name);
            assert!(!one_name(name), "{name:?}");
            assert!(folder.look(At::top(name)).is_err(), "{name:?}");
            assert!(folder.looks([At::top("a"), At::top(name)]).is_err(), "{name:?}");
            assert!(folder.read(name, &a).is_err(), "{name:?}");
            assert!(folder.write_own(name, b"x").is_err(), "{name:?}");
            assert!(folder.remove(At::top(name)).is_err(), "{name:?}");
            assert!(folder.make_folder(name).is_err(), "{name:?}");
            assert!(folder.rename(At::top("a"), At::top(name)).is_err(), "{name:?}");
            assert!(folder.rename(At(Some(name), OsStr::new("a")), At::top("b")).is_err(), "{name:?}");
            assert!(folder.rename_and_look(At::top("a"), At::top(name)).is_err(), "{name:?}");
            assert!(folder.rename_new(At::top("a"), At::top(name)).is_err(), "{name:?}");
        }
        // a link is neither read, nor written through, nor gone into
        std::os::unix::fs::symlink(outside.0.join("kept"), temp.0.join("in/link")).unwrap();
        std::os::unix::fs::symlink(&outside.0, temp.0.join("in/done")).unwrap();
        let link = folder.look(At::top("link")).unwrap().unwrap();
        assert_eq!(link.entry, Entry::Link);
        for seen in [a, link, Local(outside.0.clone()).look(At::top("kept")).unwrap().unwrap()] {
            let read = folder.read(OsStr::new("link"), &seen);
            assert!(!matches!(read, Ok(Some(_))), "{read:?}");
        }
        assert!(folder.write_own(OsStr::new("link"), b"x").is_err() && folder.write_own(OsStr::new("a"), b"x").is_err());
        assert_eq!((temp.read("in/a").unwrap(), folder.look(At::top("link")).unwrap().unwrap().entry), (b"a".to_vec(), Entry::Link));
        let done = At(Some(OsStr::new("done")), OsStr::new("a"));
        assert!(folder.make_folder(OsStr::new("done")).is_err());
        assert!(folder.rename(At::top("a"), done).is_err());
        assert!(folder.rename_and_look(At::top("a"), done).is_err());
        assert!(folder.rename_new(At::top("a"), done).is_err());
        let kept = At(Some(OsStr::new("done")), OsStr::new("kept"));
        assert!(folder.look(kept).is_err() && folder.looks([At::top("a"), kept]).is_err() && folder.remove(kept).is_err());
        assert_eq!((outside.names(), temp.names()), (vec!["kept".to_string()], vec!["in".to_string()]));
        assert_eq!(outside.read("kept").unwrap(), b"kept");
    }

    /// Between the listing and the open, then between the open and the last
    /// look.
    #[test]
    fn a_file_that_changes_while_it_is_read_is_not_given() {
        for (while_open, act) in [(false, RIGHTS), (false, OTHER_OVER), (true, RIGHTS), (true, OTHER_OVER)] {
            let temp = Temp::new();
            temp.write("a", "1");
            let (folder, name) = (Local(temp.0.clone()), OsStr::new("a"));
            let seen = folder.look(At::top(name)).unwrap().unwrap();
            assert_eq!(folder.read(name, &seen).unwrap().unwrap(), b"1");
            let file = folder.open(name, &seen).unwrap().unwrap();
            changed(&temp, "a", act);
            if while_open {
                assert!(folder.range(file, name, &seen, 0, u64::MAX).unwrap().is_none());
                // a range that stops short of its end as well
                let file = fs::File::open(temp.0.join("a")).unwrap();
                assert!(folder.range(file, name, &seen, 0, 0).unwrap().is_none());
            } else {
                assert!(folder.open(name, &seen).unwrap().is_none());
            }
            assert!(folder.read(name, &seen).unwrap().is_none());
        }
    }

    #[test]
    fn a_folder_on_another_file_system_is_told_apart() {
        let temp = Temp::new();
        fs::create_dir(temp.0.join("done")).unwrap();
        assert!(!Local(temp.0.clone()).apart(OsStr::new("done")).unwrap());
        assert!(!Local(temp.0.clone()).apart(OsStr::new("missing")).unwrap());
        temp.write("a file", "");
        assert!(Local(temp.0.clone()).apart(OsStr::new("a file")).unwrap_err().to_string().contains("is no folder"));
        let shm = Path::new("/dev/shm");
        let device = |path: &Path| fs::metadata(path).map(|m| m.dev()).ok();
        if device(shm).is_none() || device(shm) == device(&temp.0) {
            eprintln!("skipped: /dev/shm and the temporary folder are on the same file system, or one is missing");
            return;
        }
        let far = Temp::under(shm);
        assert!(other_file_system(&temp.0, &fs::metadata(&far.0).unwrap()).unwrap());
        // what the rename across them says is what this is read from
        temp.write("a", "a");
        let why = fs::rename(temp.0.join("a"), far.0.join("a")).unwrap_err();
        assert_eq!(why.raw_os_error(), Some(libc::EXDEV));
    }

    fn a_folder_is_known_however_its_path_is_written(on: Kind) {
        let (temp, beside) = (Temp::on(on), Temp::new());
        fs::create_dir(temp.0.join("sub")).unwrap();
        std::os::unix::fs::symlink(&temp.0, beside.0.join("link")).unwrap();
        let (folder, path, beside) = (temp.made(), temp.0.display(), beside.0.display());
        // as it is kept: a folder of this machine by its path
        let name = |path: String| if on == Kind::Here { path } else { on.url(&path) };
        for path in [format!("{path}"), format!("{path}/"), format!("/{path}/."), format!("{path}/sub/.."), format!("{beside}/link")] {
            assert!(folder.is_at(&name(path.clone())).unwrap(), "{path}");
        }
        for path in [format!("{path}/sub"), format!("{beside}"), format!("{path}/away"), String::new()] {
            assert!(!folder.is_at(&name(path.clone())).unwrap(), "{path}");
        }
        // the same path somewhere else is another folder
        for other in [Kind::Here, Kind::OpenSsh, Kind::Other] {
            assert_eq!(folder.is_at(&other.url(&path.to_string())).unwrap(), on != Kind::Here && other == on, "{other:?}");
        }
        // each file system counts for itself: both are number 1 of theirs
        assert!(!Local("/proc".into()).is_at("/sys").unwrap());
        // one that is away is known by its path alone
        let away = temp.inner("away").made();
        assert!(away.is_at(&name(format!("{path}//away/"))).unwrap());
        assert!(!away.is_at(&name(format!("{path}/away too"))).unwrap());
    }

    #[test]
    fn a_sticky_folder_lets_only_the_owner_move_a_file() {
        // the folder is of user 1, and the file of user 2
        for (mode, me, keeps) in [(0o1777, 3, true), (0o1777, 2, false), (0o1777, 1, false), (0o1777, 0, false), (0o777, 3, false)] {
            assert_eq!(sticky(mode, 2, 1, me), keeps, "{mode:o} {me}");
        }
        // a file of one's own, and a name that nothing has
        let temp = Temp::new();
        temp.rights(0o1777);
        temp.write("a", "");
        assert!(["a", "none"].iter().all(|name| !Local(temp.0.clone()).owner_moves(OsStr::new(name)).unwrap()));
    }

    /// The file is on the disk already: no message is written twice for the
    /// name alone.
    #[test]
    fn a_folder_that_keeps_no_name_at_once_is_no_failure() {
        // it may be written and not listed
        let temp = Temp::new();
        temp.rights(0o300);
        let synced = Local(temp.0.clone()).sync();
        temp.rights(0o700);
        synced.unwrap();
        // and the file system of /proc syncs no folder
        let proc = Local("/proc".into());
        assert_eq!(fs::File::open(&proc.0).unwrap().sync_all().unwrap_err().raw_os_error(), Some(libc::EINVAL));
        proc.sync().unwrap();
        // one that is not there is a failure
        assert_eq!(Local(temp.0.join("away")).sync().unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    fn a_listing_says_what_each_wanted_name_is_or_fails(on: Kind) {
        let temp = Temp::on(on);
        temp.write("a", "12");
        temp.write("b", "1");
        fs::create_dir(temp.0.join("c")).unwrap();
        let folder = temp.made();
        let mut listed = folder.list(&|name| name != "b").unwrap();
        listed.sort_by(|(a, _), (b, _)| a.cmp(b));
        let said: Vec<_> = listed.iter().map(|(name, seen)| (name.to_str().unwrap(), seen.entry, seen.size)).collect();
        assert_eq!((said.len(), said[0], said[1].1), (2, ("a", Entry::File, 2), Entry::Folder), "{said:?}");
        let looked = folder.look(At::top("a")).unwrap().unwrap();
        assert!(looked.untouched(&listed[0].1));
        // a server says neither its number nor when it last changed
        let ino = fs::metadata(temp.0.join("a")).unwrap().ino();
        assert_eq!((looked.changed > 0, looked.ino), if on == Kind::Here { (true, ino) } else { (false, 0) });
        // a folder that may be listed and not entered: nothing says what a name is
        temp.rights(0o400);
        let (all, none) = (folder.list(&|name| name == "a").map(|listed| listed.len()), folder.list(&|_| false).map(|listed| listed.len()));
        let entered = fs::metadata(temp.0.join("a")).is_ok();
        temp.rights(0o700);
        if entered {
            eprintln!("skipped: this user enters every folder");
            return;
        }
        let why = all.unwrap_err();
        // OpenSSH's server leaves such names out, were they wanted or not
        let of = if on == Kind::OpenSsh { "no name of it can be looked at: " } else { "\"a\": " };
        assert!(why.kind() == io::ErrorKind::PermissionDenied && why.to_string().starts_with(of), "{why}");
        assert_eq!(none.ok(), (on != Kind::OpenSsh).then_some(0));
    }

    #[test]
    fn a_file_is_the_same_by_its_number_where_both_have_one() {
        let one = Seen { entry: Entry::File, size: 1, modified: 2, changed: 3, ino: 4 };
        for (other, alike, same, untouched) in [
            (one, true, true, true),
            (Seen { ino: 0, ..one }, true, true, true),
            (Seen { changed: 9, ..one }, true, true, false),
            (Seen { ino: 9, ..one }, true, false, false),
            (Seen { modified: 9, ..one }, false, false, false),
            (Seen { size: 9, ..one }, false, false, false),
            (Seen { entry: Entry::Other, ..one }, false, false, false),
        ] {
            for (one, other) in [(one, other), (other, one)] {
                assert_eq!((one.alike(&other), one.same(&other), one.untouched(&other)), (alike, same, untouched), "{other:?}");
            }
        }
    }

    fn a_new_name_is_given_only_when_it_is_free(on: Kind) {
        let temp = Temp::on(on);
        let folder = temp.made();
        let give = |from: &str, to: &str| folder.rename_new(At::top(from), At::top(to)).map_err(|e| e.kind());
        temp.write("a", "1");
        temp.write("b", "2");
        assert_eq!(give("a", "b"), Err(io::ErrorKind::AlreadyExists));
        assert_eq!(temp.all(), ["a=1", "b=2"]);
        assert_eq!(give("a", "c"), Ok(()));
        assert_eq!(give("a", "free"), Err(io::ErrorKind::NotFound));
        assert_eq!(temp.all(), ["b=2", "c=1"]);
        // a stop between the two steps left both names: the same again ends it
        fs::hard_link(temp.0.join("c"), temp.0.join("d")).unwrap();
        if on != Kind::Here {
            // where nothing says that both are one file, each name is kept
            assert_eq!(give("c", "d"), Err(io::ErrorKind::AlreadyExists));
            fs::remove_file(temp.0.join("d")).unwrap();
        }
        assert_eq!(give("c", "d"), Ok(()));
        assert_eq!(temp.all(), ["b=2", "d=1"]);
        // what can have no link, as a folder, has the same answer
        for name in ["e", "f"] {
            fs::create_dir(temp.0.join(name)).unwrap();
        }
        assert_eq!(give("e", "f"), Err(io::ErrorKind::AlreadyExists));
        assert_eq!(give("e", "g"), Ok(()));
        assert_eq!(temp.names(), ["b", "d", "f", "g"]);
    }

    /// `body` as a message says it.
    fn raw(body: &str) -> Box<RawValue> {
        RawValue::from_string(body.into()).unwrap()
    }

    #[test]
    fn a_json_document_keeps_its_numbers_and_the_order_of_its_keys() {
        let written = "{\"z\": 1.10, \"a\": [9223372036854775809, 1e400, -0],\r\n \"a\": \"\\u00e9\"}";
        let body = Way::Json.body_of(format!("\u{feff}\n{written}\n").as_bytes()).unwrap();
        assert_eq!(body.get(), written);
        let seen = Seen { entry: Entry::File, size: 1, modified: 0, changed: 0, ino: 0 };
        let message = event("a.json", seen, &body);
        let (name, body) = read_event(&message).unwrap();
        assert_eq!((name.as_str(), String::from_utf8(Way::Json.bytes_of(&body).unwrap()).unwrap()), ("a.json", written.to_string()));
    }

    #[test]
    fn body_says_the_file_as_the_setting_says() {
        let body_of = |way: Way, bytes: &[u8]| way.body_of(bytes).map(|body| serde_json::from_str::<Value>(body.get()).unwrap());
        let bytes_of = |way: Way, body: Value| way.bytes_of(&raw(&body.to_string()));
        let text = Way::Text(Charset::Utf8);
        assert_eq!(body_of(text, "\u{feff}é;1\r\n".as_bytes()).unwrap(), json!("é;1\r\n"));
        assert_eq!(bytes_of(text, json!("é;1\r\n")).unwrap(), "é;1\r\n".as_bytes());
        assert!(body_of(text, b"\xff").unwrap_err().contains("utf-8"));
        assert!(bytes_of(text, json!(1)).is_err());
        let latin = Way::Text(Charset::Latin1);
        assert_eq!(body_of(latin, b"caf\xe9").unwrap(), json!("café"));
        assert_eq!(bytes_of(latin, json!("café")).unwrap(), b"caf\xe9");
        assert!(bytes_of(latin, json!("1 €")).unwrap_err().contains("U+20AC"));
        assert_eq!(body_of(Way::Json, b"\xef\xbb\xbf{\"a\": 1}\n").unwrap(), json!({"a": 1}));
        assert!(body_of(Way::Json, b"a;b").unwrap_err().contains("no JSON"));
        assert!(body_of(Way::Json, b"{} {}").unwrap_err().contains("no JSON"));
        assert!(body_of(Way::Json, b"\"\xff\"").unwrap_err().contains("no JSON"));
        assert_eq!(bytes_of(Way::Json, json!({"a": 1})).unwrap(), br#"{"a":1}"#);
        assert_eq!(body_of(Way::Base64, &[0, 255, 254]).unwrap(), json!("AP/+"));
        assert_eq!(bytes_of(Way::Base64, json!("AP/+")).unwrap(), [0, 255, 254]);
        assert!(bytes_of(Way::Base64, json!("**")).is_err());
        let way = |settings: Value| Way::of(&Config(settings.as_object().unwrap().clone()));
        assert_eq!(way(json!({"BODY": "text"})), Ok(Way::Text(Charset::Utf8)));
        assert_eq!(way(json!({"BODY": "text", "CHARSET": "Windows-1252"})), Ok(Way::Text(Charset::Windows1252)));
        assert!(way(json!({"BODY": "text", "CHARSET": "ebcdic"})).is_err());
        assert!(way(json!({"BODY": "json", "CHARSET": "utf-8"})).is_err());
        assert!(way(json!({})).is_err());
    }

    #[test]
    fn the_event_of_a_file_is_read_back() {
        let seen = Seen { entry: Entry::File, size: 3, modified: 1_798_798_500_123_456_789, changed: 1, ino: 1 };
        let bytes = event("a \"b\".csv", seen, &raw("\"x;y\""));
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value, json!({"name": "a \"b\".csv", "size": 3, "modified": "2027-01-01T10:15:00.123Z", "body": "x;y"}));
        let (name, body) = read_event(&bytes).unwrap();
        assert_eq!((name.as_str(), body.get()), ("a \"b\".csv", "\"x;y\""));
        assert_eq!(read_event(br#"{"name": "n", "body": null}"#).unwrap().1.get(), "null");
        for (message, says) in [
            ("a;b", "no JSON object"),
            ("[1]", "no JSON object"),
            (r#"{"body": 1}"#, "no name"),
            (r#"{"name": 1, "body": 1}"#, "no text"),
            (r#"{"name": "n"}"#, "no body"),
        ] {
            assert!(read_event(message.as_bytes()).unwrap_err().contains(says), "{message}");
        }
    }
}
