//! The servers that the tests of a folder are played on: OpenSSH's own
//! `sftp-server`, a program of this machine, and another one, in the test's
//! own process, which does the least that the protocol asks of a server and
//! all that it allows one.

use std::fs::{self, File};
use std::io::{self, PipeWriter, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use nix::poll::{poll, PollFd, PollFlags, PollTimeout};

use super::wire_tests::Said;
use super::{Opens, Pace, Program, Sftp};

/// OpenSSH's server, which speaks the protocol on its input and its output.
pub(in crate::connectors) fn openssh() -> Command {
    let at = std::env::var("SFTP_SERVER").unwrap_or_else(|_| "/usr/lib/openssh/sftp-server".into());
    assert!(fs::exists(&at).unwrap(), "{at} is missing: it comes with the package openssh-sftp-server, or SFTP_SERVER says where it is");
    Command::new(at)
}

/// What a server writes for a request: Err says these bytes and ends there.
pub(super) type Says = Result<Vec<u8>, Vec<u8>>;

/// A server that answers each request with what `answers` makes of its kind,
/// its id and its fields. The first packet has the version in place of an id.
pub(super) fn served(answers: impl FnMut(u8, u32, Fields) -> Says + Send + 'static) -> Program {
    served_while(None, answers)
}

/// The same, which ends when no request comes for `patience`.
pub(super) fn served_while(patience: Option<Duration>, mut answers: impl FnMut(u8, u32, Fields) -> Says + Send + 'static) -> Program {
    let (mut requests, input) = io::pipe().unwrap();
    let (output, mut says) = io::pipe().unwrap();
    std::thread::spawn(move || {
        let mut head = [0; 9];
        let comes = |requests: &io::PipeReader| {
            let wait = patience.map_or(PollTimeout::NONE, |patience| PollTimeout::try_from(patience).unwrap());
            poll(&mut [PollFd::new(requests.as_fd(), PollFlags::POLLIN)], wait) == Ok(1)
        };
        while comes(&requests) && requests.read_exact(&mut head).is_ok() {
            let length = u32::from_be_bytes(head[..4].try_into().unwrap()) as usize;
            let mut fields = vec![0; length - 5];
            requests.read_exact(&mut fields).unwrap();
            let answer = answers(head[4], u32::from_be_bytes(head[5..].try_into().unwrap()), Fields(&fields));
            let ends = answer.is_err();
            if says.write_all(&answer.unwrap_or_else(|last| last)).is_err() || ends {
                return;
            }
        }
    });
    Program { input: input.into(), output: output.into(), errors: None, child: None }
}

/// The same once it has said what it is, a server with these extensions.
pub(super) fn greeted(extensions: &'static [&'static str], mut answers: impl FnMut(u8, u32, Fields) -> Says + Send + 'static) -> Program {
    served(move |kind, id, fields| if kind == 1 { Ok(version(extensions)) } else { answers(kind, id, fields) })
}

/// The first answer of a server with these extensions, each in the version
/// that OpenSSH has of it.
pub(super) fn version(extensions: &[&str]) -> Vec<u8> {
    let of = |name: &str| if name == "statvfs@openssh.com" { "2" } else { "1" };
    extensions.iter().fold(Said(vec![2]).u32(3), |said, name| said.string(name).string(of(name))).packet()
}

/// The fields of a request, taken one after the other.
pub(super) struct Fields<'a>(pub &'a [u8]);

impl Fields<'_> {
    pub(super) fn u32(&mut self) -> u32 {
        let (n, rest) = self.0.split_first_chunk().unwrap();
        self.0 = rest;
        u32::from_be_bytes(*n)
    }
    pub(super) fn u64(&mut self) -> u64 {
        u64::from(self.u32()) << 32 | u64::from(self.u32())
    }
    pub(super) fn text(&mut self) -> String {
        String::from_utf8_lossy(self.bytes()).into_owned()
    }
    pub(super) fn bytes(&mut self) -> &[u8] {
        let length = self.u32() as usize;
        let (text, rest) = self.0.split_at(length);
        self.0 = rest;
        text
    }
}

/// A server that has no extension, says nothing of a file where it lists it,
/// gives few bytes at a time, replaces what has a name when another is renamed
/// to it, gives no reason of a refusal, and answers two requests that it has
/// at once in the other order.
#[derive(Default)]
struct Other {
    files: Vec<Option<File>>,
    lists: Vec<Vec<String>>,
    /// A file is written again as it is renamed.
    copies: bool,
}

impl Other {
    fn answers(&mut self, kind: u8, id: u32, fields: &[u8]) -> Vec<u8> {
        let mut of = Fields(fields);
        let refused = |e: io::Error| {
            let code = match e.kind() {
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => 2,
                io::ErrorKind::PermissionDenied => 3,
                _ => 4,
            };
            Said::new(101, id).u32(code)
        };
        let done = |done: io::Result<()>| done.map(|()| Said::new(101, id).u32(0));
        let about = |found: io::Result<fs::Metadata>| {
            found.map(|metadata| Said::new(105, id).file(metadata.mode(), metadata.len(), metadata.mtime() as u32))
        };
        match kind {
            1 => return version(&[]),
            3 => {
                let (path, how) = (of.text(), of.u32());
                let new = how & 0x20 != 0;
                let opened = File::options().read(how & 1 != 0).write(new).create_new(new).open(path);
                opened.map(|file| {
                    self.files.push(Some(file));
                    Said::handle(id, &format!("f{}", self.files.len() - 1))
                })
            }
            4 => {
                let handle = of.text();
                done(match handle.strip_prefix('f').map(|nth| self.files[nth.parse::<usize>().unwrap()].take()) {
                    Some(None) => Err(io::ErrorKind::NotFound.into()),
                    _ => Ok(()),
                })
            }
            5 => {
                let (file, at) = (of.text(), of.u64());
                let mut bytes = vec![0; (of.u32() as usize).min(1000)];
                let file = self.files[file[1..].parse::<usize>().unwrap()].as_ref().unwrap();
                file.read_at(&mut bytes, at).map(|read| match read {
                    0 => Said::new(101, id).u32(1),
                    _ => Said::data(id, &bytes[..read]),
                })
            }
            6 => {
                let (file, at) = (of.text(), of.u64());
                let file = self.files[file[1..].parse::<usize>().unwrap()].as_ref().unwrap();
                done(file.write_all_at(of.bytes(), at))
            }
            7 => about(fs::symlink_metadata(of.text())),
            8 => about(self.files[of.text()[1..].parse::<usize>().unwrap()].as_ref().unwrap().metadata()),
            11 => fs::read_dir(of.text()).map(|entries| {
                let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
                self.lists.push(names.chain([".".into(), "..".into()]).collect());
                Said::handle(id, &format!("d{}", self.lists.len() - 1))
            }),
            12 => {
                let list = &mut self.lists[of.text()[1..].parse::<usize>().unwrap()];
                let some: Vec<String> = list.drain(..list.len().min(3)).collect();
                Ok(match some.len() {
                    0 => Said::new(101, id).u32(1),
                    n => some.iter().fold(Said::new(104, id).u32(n as u32), |said, name| said.string(name).string("").u32(0)),
                })
            }
            13 => done(fs::remove_file(of.text())),
            14 => done(fs::create_dir(of.text())),
            16 => fs::canonicalize(of.text()).map(|path| Said::new(104, id).u32(1).string(path.to_str().unwrap()).string("").u32(0)),
            18 => {
                let (from, to) = (of.text(), of.text());
                done(fs::rename(from, &to).and_then(|()| match File::options().write(true).open(to) {
                    Ok(file) if self.copies => file.set_modified(SystemTime::now()),
                    _ => Ok(()),
                }))
            }
            _ => Ok(Said::new(101, id).u32(8)),
        }
        .unwrap_or_else(refused)
        .packet()
    }

    fn start(self) -> Program {
        let (mut requests, input) = io::pipe().unwrap();
        let (output, says) = io::pipe().unwrap();
        std::thread::spawn(move || self.serve(&mut requests, says));
        Program { input: input.into(), output: output.into(), errors: None, child: None }
    }

    /// Two requests that came in one read are answered the last one first.
    fn serve(mut self, requests: &mut impl Read, mut says: PipeWriter) {
        let (mut got, mut read) = (Vec::new(), [0; 64 << 10]);
        while let Ok(n @ 1..) = requests.read(&mut read) {
            got.extend_from_slice(&read[..n]);
            let mut answers = Vec::new();
            while let Some(length) = got.first_chunk().map(|head| 4 + u32::from_be_bytes(*head) as usize).filter(|n| *n <= got.len()) {
                let packet: Vec<u8> = got.drain(..length).collect();
                answers.push(self.answers(packet[4], u32::from_be_bytes(packet[5..9].try_into().unwrap()), &packet[9..]));
            }
            for pair in answers.chunks(2) {
                if pair.iter().rev().any(|answer| says.write_all(answer).is_err()) {
                    return;
                }
            }
        }
    }
}

const OPENSSH: &str = "sftp-server://";
const OTHER: &str = "other-server://";
const COPIES: &str = "copying-server://";

/// The folder of a test's URL.
pub(in crate::connectors) fn is_one(url: &str) -> bool {
    [OPENSSH, OTHER, COPIES].iter().any(|scheme| url.starts_with(scheme))
}

pub(in crate::connectors) fn folder(url: &str, running: &Arc<AtomicBool>) -> Option<Sftp> {
    let (server, opens): (&str, Box<Opens>) = if url.starts_with(OPENSSH) {
        (OPENSSH, Box::new(|| Ok((Program::start(&mut openssh())?, Box::new(())))))
    } else if url.starts_with(OTHER) {
        (OTHER, Box::new(|| Ok((Other::default().start(), Box::new(())))))
    } else if url.starts_with(COPIES) {
        (COPIES, Box::new(|| Ok((Other { copies: true, ..Other::default() }.start(), Box::new(())))))
    } else {
        return None;
    };
    let pace = Pace { limit: Duration::from_secs(10), running: running.clone() };
    Some(Sftp::new(opens, server.into(), url[server.len()..].into(), pace))
}
