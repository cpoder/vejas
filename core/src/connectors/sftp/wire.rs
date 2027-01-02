//! The packets of SFTP version 3, as draft-ietf-secsh-filexfer-02 says them,
//! and the extensions of OpenSSH that are used (its file PROTOCOL): requests
//! as bytes, and answers out of bytes. Nothing here waits for a pipe.

use std::ffi::OsString;
use std::io;
use std::os::unix::ffi::OsStringExt;

/// The longest answer that is read: 256 KB, the longest packet of OpenSSH, and
/// 1 KB more.
pub(super) const LONGEST: usize = (256 + 1) << 10;
/// The version that is spoken.
pub(super) const VERSION: u32 = 3;

pub(super) const POSIX_RENAME: &str = "posix-rename@openssh.com";
pub(super) const FSYNC: &str = "fsync@openssh.com";
pub(super) const LIMITS: &str = "limits@openssh.com";
/// Its version is 2, and that of the others is 1.
pub(super) const STATVFS: &str = "statvfs@openssh.com";

/// How a file is opened.
pub(super) const READ: u32 = 0x01;
/// A new file, to write: it fails when the name is taken, by a link too.
pub(super) const WRITE_NEW: u32 = 0x02 | 0x08 | 0x20;

/// What is asked of a server. A path and a handle are bytes.
pub(super) enum Ask<'a> {
    Open(&'a [u8], u32),
    Close(&'a [u8]),
    Read { handle: &'a [u8], at: u64, most: u32 },
    Write { handle: &'a [u8], at: u64, bytes: &'a [u8] },
    Lstat(&'a [u8]),
    Fstat(&'a [u8]),
    Opendir(&'a [u8]),
    Readdir(&'a [u8]),
    Remove(&'a [u8]),
    Mkdir(&'a [u8]),
    Realpath(&'a [u8]),
    /// Of a name to one that nothing has.
    Rename(&'a [u8], &'a [u8]),
    /// Of a name to one that is replaced ([`POSIX_RENAME`]).
    PosixRename(&'a [u8], &'a [u8]),
    Fsync(&'a [u8]),
    Limits,
    /// How much room the disk of a path has ([`STATVFS`]).
    Room(&'a [u8]),
}

/// A packet: the length of what follows it, its kind, and its fields.
struct Packet(Vec<u8>);

impl Packet {
    fn new(kind: u8, room: usize) -> Packet {
        let mut packet = Vec::with_capacity(4 + 1 + room);
        packet.extend([0, 0, 0, 0, kind]);
        Packet(packet)
    }

    fn u32(mut self, n: u32) -> Packet {
        self.0.extend(n.to_be_bytes());
        self
    }

    fn u64(mut self, n: u64) -> Packet {
        self.0.extend(n.to_be_bytes());
        self
    }

    fn string(self, bytes: &[u8]) -> Packet {
        let mut packet = self.u32(bytes.len() as u32);
        packet.0.extend(bytes);
        packet
    }

    fn done(mut self) -> Vec<u8> {
        let length = (self.0.len() - 4) as u32;
        self.0[..4].copy_from_slice(&length.to_be_bytes());
        self.0
    }
}

/// The first packet of a session.
pub(super) fn init() -> Vec<u8> {
    Packet::new(1, 4).u32(VERSION).done()
}

impl Ask<'_> {
    /// The packet of this request, whose answer has its `id`.
    pub(super) fn packet(&self, id: u32) -> Vec<u8> {
        // no attribute is ever set: the server's own rights for a new file
        const NO_ATTRIBUTE: u32 = 0;
        let of = |kind: u8, bytes: &[u8]| Packet::new(kind, 8 + bytes.len()).u32(id).string(bytes);
        let extended = |name: &str| of(200, name.as_bytes());
        match *self {
            Ask::Open(path, how) => of(3, path).u32(how).u32(NO_ATTRIBUTE),
            Ask::Close(handle) => of(4, handle),
            Ask::Read { handle, at, most } => of(5, handle).u64(at).u32(most),
            Ask::Write { handle, at, bytes } => {
                Packet::new(6, 24 + handle.len() + bytes.len()).u32(id).string(handle).u64(at).string(bytes)
            }
            Ask::Lstat(path) => of(7, path),
            Ask::Fstat(handle) => of(8, handle),
            Ask::Opendir(path) => of(11, path),
            Ask::Readdir(handle) => of(12, handle),
            Ask::Remove(path) => of(13, path),
            Ask::Mkdir(path) => of(14, path).u32(NO_ATTRIBUTE),
            Ask::Realpath(path) => of(16, path),
            Ask::Rename(from, to) => of(18, from).string(to),
            Ask::PosixRename(from, to) => extended(POSIX_RENAME).string(from).string(to),
            Ask::Fsync(handle) => extended(FSYNC).string(handle),
            Ask::Limits => extended(LIMITS),
            Ask::Room(path) => extended(STATVFS).string(path),
        }
        .done()
    }
}

/// What a server says of a file, as far as it says it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Attributes {
    pub size: Option<u64>,
    /// Its kind and its rights, as `st_mode` has them.
    pub mode: Option<u32>,
    /// When it was last written, in seconds since 1970.
    pub modified: Option<u32>,
}

#[derive(Debug, PartialEq)]
pub(super) enum Answer {
    /// That it is done, or why it is not.
    Status(Status),
    Handle(Vec<u8>),
    Data(Vec<u8>),
    Names(Vec<(OsString, Attributes)>),
    Attributes(Attributes),
    /// The answer of an extension.
    Reply(Vec<u8>),
}

#[derive(Debug, PartialEq)]
pub(super) struct Status {
    pub code: u32,
    /// What the server says of it, made to be shown.
    pub said: String,
}

impl Status {
    pub(super) const OK: u32 = 0;
    pub(super) const EOF: u32 = 1;
    pub(super) const NO_SUCH_FILE: u32 = 2;
    pub(super) const PERMISSION_DENIED: u32 = 3;
    pub(super) const FAILURE: u32 = 4;
    pub(super) const BAD_MESSAGE: u32 = 5;
    pub(super) const UNSUPPORTED: u32 = 8;

    /// Why it was not done: what the server says, of the kind that its code
    /// stands for.
    pub(super) fn error(self) -> io::Error {
        let says = |words: &str| self.code == Status::FAILURE && self.said.to_ascii_lowercase().contains(words);
        let (kind, known) = match self.code {
            Status::NO_SUCH_FILE => (io::ErrorKind::NotFound, "No such file"),
            Status::PERMISSION_DENIED => (io::ErrorKind::PermissionDenied, "Permission denied"),
            Status::BAD_MESSAGE => (io::ErrorKind::InvalidInput, "Bad message"),
            Status::UNSUPPORTED => (io::ErrorKind::Unsupported, "Operation unsupported"),
            // the system's own words, where the server gives them
            _ if says("no space left") => (io::ErrorKind::StorageFull, ""),
            _ if says("quota exceeded") => (io::ErrorKind::QuotaExceeded, ""),
            Status::FAILURE => (io::ErrorKind::Other, "Failure"),
            _ => (io::ErrorKind::Other, ""),
        };
        let why = match self.said.as_str() {
            // OpenSSH has this one word for a full disk, a quota, a name on
            // another disk
            "" | "Failure" if self.code == Status::FAILURE => "the server answers \"Failure\" and does not say why".into(),
            "" if known.is_empty() => format!("the server answers the error {} and does not say why", self.code),
            "" => known.into(),
            said => said.to_string(),
        };
        io::Error::new(kind, why)
    }
}

/// The first 300 characters of a text that is not ours, on one line.
pub(super) fn shown(text: &[u8]) -> String {
    const MOST: usize = 300;
    // a character has four bytes at most
    let text = String::from_utf8_lossy(&text[..text.len().min(4 * MOST)]);
    let text: String = text.trim().chars().take(MOST).map(|c| if c.is_control() { ' ' } else { c }).collect();
    text.trim_end().to_string()
}

/// The end of such a text, from the beginning of a line if it has one there.
pub(super) fn shown_end(text: &[u8]) -> String {
    let text = text.trim_ascii_end();
    let end = &text[text.len().saturating_sub(300)..];
    let cut = end.len() < text.len();
    let line = end.iter().position(|byte| cut && *byte == b'\n');
    shown(&end[line.map_or(0, |at| at + 1)..])
}

/// What is left to read of a packet. None: it ends before that.
struct Left<'a>(&'a [u8]);

impl<'a> Left<'a> {
    fn bytes(&mut self, length: usize) -> Option<&'a [u8]> {
        let (bytes, left) = self.0.split_at_checked(length)?;
        self.0 = left;
        Some(bytes)
    }

    fn number<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.bytes(N)?.try_into().ok()
    }

    fn u32(&mut self) -> Option<u32> {
        self.number().map(u32::from_be_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.number().map(u64::from_be_bytes)
    }

    fn string(&mut self) -> Option<&'a [u8]> {
        let length = self.u32()?;
        self.bytes(length as usize)
    }

    fn attributes(&mut self) -> Option<Attributes> {
        let flags = self.u32()?;
        let has = |flag: u32| flags & flag != 0;
        let size = if has(0x01) { Some(self.u64()?) } else { None };
        if has(0x02) {
            // the owner and the group
            self.u64()?;
        }
        let mode = if has(0x04) { Some(self.u32()?) } else { None };
        // when it was last read, then when it was last written
        let modified = if has(0x08) { Some(self.u64()? as u32) } else { None };
        if has(0x8000_0000) {
            for _ in 0..self.u32()? {
                (self.string()?, self.string()?);
            }
        }
        Some(Attributes { size, mode, modified })
    }

    fn names(&mut self) -> Option<Vec<(OsString, Attributes)>> {
        // the vector grows with the names that are there, and not with the
        // number that is said
        let mut names = Vec::new();
        for _ in 0..self.u32()? {
            let name = self.string()?;
            // the line of a listing, for people
            self.string()?;
            names.push((OsString::from_vec(name.to_vec()), self.attributes()?));
        }
        Some(names)
    }
}

/// The id and the answer of a packet, whose length is read off. None: it is
/// cut, or none of the protocol's.
pub(super) fn answer(packet: &[u8]) -> Option<(u32, Answer)> {
    // the longest handle that there may be
    const HANDLE: usize = 256;
    let (kind, rest) = packet.split_first()?;
    let mut left = Left(rest);
    let id = left.u32()?;
    let answer = match kind {
        101 => {
            let code = left.u32()?;
            // some servers say the code alone
            Answer::Status(Status { code, said: left.string().map(shown).unwrap_or_default() })
        }
        102 => Answer::Handle(left.string().filter(|handle| handle.len() <= HANDLE)?.to_vec()),
        103 => Answer::Data(left.string()?.to_vec()),
        104 => Answer::Names(left.names()?),
        105 => Answer::Attributes(left.attributes()?),
        201 => Answer::Reply(left.0.to_vec()),
        _ => return None,
    };
    Some((id, answer))
}

/// What a server says of itself as a session begins: the version that it
/// speaks, and its extensions, by name and version. None: it says none.
pub(super) fn greeting(packet: &[u8]) -> Option<(u32, Vec<(String, String)>)> {
    let (2, rest) = packet.split_first()? else { return None };
    let mut left = Left(rest);
    let version = left.u32()?;
    let mut extensions = Vec::new();
    while !left.0.is_empty() {
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        extensions.push((text(left.string()?), text(left.string()?)));
    }
    Some((version, extensions))
}

/// The most bytes of one read and of one write that the answer to
/// [`Ask::Limits`] says; 0 where it says none.
pub(super) fn limits(reply: &[u8]) -> Option<(u64, u64)> {
    let mut left = Left(reply);
    let _packet = left.u64()?;
    Some((left.u64()?, left.u64()?))
}

/// The bytes that a disk takes yet from the one who asks, by the answer to
/// [`Ask::Room`]: none where it takes no new file.
pub(super) fn room(reply: &[u8]) -> Option<u64> {
    let mut left = Left(reply);
    let mut said = [0; 11];
    for field in &mut said {
        *field = left.u64()?;
    }
    // as statvfs(3) has them; a file system that counts no files says 0 of them
    let [_, block, _, _, blocks, files, _, files_left, ..] = said;
    Some(if files > 0 && files_left == 0 { 0 } else { block.saturating_mul(blocks) })
}
