//! file-out: writes one file for each message of a subject.

use crate::connectors::manifest::Rule;
use std::cell::RefCell;
use std::ffi::OsStr;
use std::io;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, LazyLock};
use std::thread::Scope;
use std::time::Duration;

use vejas_connector::hold::HOLD;
use vejas_connector::settings::{needed, setting, Kind, Setting};
use vejas_connector::Failed;

use crate::connectors::folder::{self, is_away, once, read_event, writable, At, Entry, Folder, Way, NAME_MAX};
use crate::connectors::{sftp, silent, Config, Ctx, Driver};

pub(super) struct FileOut;
static FILE_OUT: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        folder::URL,
        needed("SUBJECT", "what it consumes"),
        folder::BODY,
        folder::CHARSET,
        setting(
            "EXISTS",
            Kind::OneOf { among: &["replace", "refuse"], default: Some("replace") },
            "what becomes of a file of the same name; \"refuse\": one with another content is a dead letter, with the same one the message is done",
        ),
    ];
    // a folder has no URL to ask
    let hold = HOLD.iter().filter(|setting| setting.name != "HEALTH_URL");
    own.iter().chain(sftp::SETTINGS).chain(hold).copied().collect()
});

/// Why a file cannot have this name: it is not one name in the folder, or one
/// that is hidden there.
fn refused_name(name: &str) -> Option<&'static str> {
    if name.is_empty() {
        Some("it is empty")
    } else if name.len() > NAME_MAX {
        Some("it is longer than 255 bytes")
    } else if name.contains(['/', '\\']) {
        Some("it holds a / or a \\")
    } else if name.chars().any(char::is_control) {
        Some("it holds a control character")
    } else if name.starts_with('.') {
        Some("it begins with a dot")
    } else {
        None
    }
}

/// A file under the name that it is written under before it has its own:
/// `.vejas-<unit>-<message>-<once>.part`, short whatever its own is. Each try
/// has another one: a server may do what a session asked of it long after that
/// session was given up, and would begin anew the file that a later try
/// writes, or give it its name half written.
struct Part {
    name: String,
    /// The message that it holds, by its number in the stream. None once it was
    /// removed.
    of: Option<u64>,
    /// When it was begun, or removed, in microseconds since 1970.
    at: u64,
    /// This process began it, and writes it no more.
    ours: bool,
}

/// How long another instance of the unit may take to write a part, and a
/// server to do what a lost session asked, in microseconds.
const LATE: u64 = 600_000_000;

impl Part {
    fn begun(own: &str, sequence: u64) -> Part {
        let at = once();
        Part { name: format!("{own}{sequence}-{at:x}.part"), of: Some(sequence), at, ours: true }
    }

    /// Of a name in the folder, when it is a part of the unit's.
    fn named(own: &str, name: &OsStr) -> Option<Part> {
        let name = name.to_str()?;
        let (sequence, at) = name.strip_prefix(own)?.strip_suffix(".part")?.split_once('-')?;
        Some(Part { name: name.into(), of: Some(sequence.parse().ok()?), at: u64::from_str_radix(at, 16).ok()?, ours: false })
    }

    /// Whether nobody writes it, as the message `sequence` is in the hands of
    /// this process.
    fn is_left(&self, sequence: u64) -> bool {
        self.ours || self.of == Some(sequence) || self.at.saturating_add(LATE) < once()
    }
}

/// What an error of the folder says of the message. A failure of this machine
/// is the folder's, which holds the sink, unless it speaks of the name or of
/// the size. What a server says, or the session with it, is the folder's where
/// it says that the folder takes none; else nothing says whose fault it is.
fn failed(name: &str, e: &io::Error) -> Failed {
    use io::ErrorKind::{
        AlreadyExists, DirectoryNotEmpty, FileTooLarge, InvalidFilename, InvalidInput, IsADirectory, NotADirectory, NotConnected,
        NotFound, PermissionDenied, QuotaExceeded, ReadOnlyFilesystem, StaleNetworkFileHandle, StorageFull,
    };
    let why = format!("{name:?} cannot be written: {e}");
    let folder = match e.raw_os_error() {
        Some(code) => {
            code != libc::EILSEQ
                && !matches!(e.kind(), InvalidFilename | InvalidInput | FileTooLarge | IsADirectory | AlreadyExists | DirectoryNotEmpty)
        }
        // what comes through a server has no number
        None => matches!(
            e.kind(),
            NotFound | NotADirectory | StorageFull | QuotaExceeded | ReadOnlyFilesystem | PermissionDenied | StaleNetworkFileHandle
                | NotConnected
        ),
    };
    if folder {
        Failed::down(why)
    } else {
        Failed::answered(why)
    }
}

/// How long a folder is kept open without a message.
const IDLE: Duration = Duration::from_secs(60);

/// Lets go of the folder each time no message came for `idle`, until nobody
/// can send any.
fn let_go(folder: &dyn Folder, idle: Duration, messages: Receiver<()>) {
    while messages.recv().is_ok() {
        loop {
            match messages.recv_timeout(idle) {
                Ok(()) => {}
                Err(RecvTimeoutError::Timeout) => {
                    folder.rest();
                    break;
                }
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    }
}

/// The thread that lets go of a folder which keeps something open, and what
/// tells it of each message. None for a folder that keeps nothing.
fn watched<'s>(scope: &'s Scope<'s, '_>, folder: &'s dyn Folder) -> Option<Sender<()>> {
    folder.rest().then(|| {
        let (comes, messages) = mpsc::channel();
        scope.spawn(move || let_go(folder, IDLE, messages));
        comes
    })
}

pub(super) const RULES: &[Rule] = &[Rule { reads: &["BODY", "CHARSET"], of: |config| Way::of(config).map(drop) }];

struct Out {
    folder: Box<dyn Folder>,
    way: Way,
    /// `EXISTS = "refuse"`.
    keeps: bool,
    /// What the names begin with that the unit gives.
    own: String,
    /// The parts that the folder may have, as it went away or a stop came.
    /// None: it was not asked for the latter.
    parts: RefCell<Option<Vec<Part>>>,
}

impl Out {
    fn of(config: &Config, running: &Arc<AtomicBool>, unit: &str, own: String) -> Result<Out, String> {
        Ok(Out {
            folder: folder::of(config, running, unit)?.0,
            way: Way::of(config)?,
            keeps: config.need("EXISTS")? == "refuse",
            own,
            parts: RefCell::default(),
        })
    }

    /// The name and the bytes that a message says.
    fn file_of(&self, data: &[u8]) -> Result<(String, Vec<u8>), String> {
        let (name, body) = read_event(data)?;
        if let Some(why) = refused_name(&name) {
            return Err(format!("{name:?} is no name of a file: {why}"));
        }
        let bytes = self.way.bytes_of(&body).map_err(|why| format!("{name:?}: {why}"))?;
        Ok((name, bytes))
    }

    /// Whether the message is done with no write: `EXISTS = "refuse"`, and
    /// the file is there with this content.
    fn done_before(&self, name: &str, bytes: &[u8]) -> Result<bool, Failed> {
        let there = self.folder.look(At::top(name)).map_err(|e| failed(name, &e))?;
        let Some(there) = there else { return Ok(false) };
        let another = || Failed::Lasting(format!("{name:?} is there with another content, and EXISTS is \"refuse\""));
        match there.entry {
            Entry::Folder => Err(Failed::Lasting(format!("{name:?} cannot be written: a folder has that name"))),
            _ if !self.keeps => Ok(false),
            Entry::File if there.size != bytes.len() as u64 => Err(another()),
            Entry::File => match self.folder.read(OsStr::new(name), &there) {
                Ok(Some(holds)) if holds == bytes => Ok(true),
                Ok(Some(_)) => Err(another()),
                Ok(None) => Err(Failed::answered(format!("{name:?} is there and changes while it is compared"))),
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    Err(Failed::Lasting(format!("{name:?} is there and cannot be read to be compared, and EXISTS is \"refuse\": {e}")))
                }
                Err(e) => Err(failed(name, &e)),
            },
            Entry::Link | Entry::Pipe | Entry::Other => Err(another()),
        }
    }

    /// Remove the parts that nobody writes, before another is begun: a request
    /// to give one its name may come yet, and is to find none. An error when
    /// the folder is away, as it may have them then. What is left of them.
    fn clear<'a>(&self, parts: &'a mut Option<Vec<Part>>, sequence: u64) -> io::Result<&'a mut Vec<Part>> {
        let parts = match parts {
            Some(parts) => parts,
            none => match self.folder.list(&|name| Part::named(&self.own, name).is_some()) {
                Ok(listed) => none.insert(listed.iter().filter_map(|(name, _)| Part::named(&self.own, name)).collect()),
                Err(e) if is_away(&e) || e.kind() == io::ErrorKind::NotFound => return Err(e),
                // it may be written and not listed: they stay there
                Err(_) => none.insert(Vec::new()),
            },
        };
        while let Some(nth) = parts.iter().position(|part| part.is_left(sequence)) {
            match self.folder.remove(At::top(&parts[nth].name)) {
                Err(e) if is_away(&e) => return Err(e),
                // what cannot be removed stays
                _ => {}
            }
            let part = parts.swap_remove(nth);
            if part.ours {
                // a request of a lost session may begin it again, empty
                parts.push(Part { of: None, at: once(), ours: false, ..part });
            }
        }
        Ok(parts)
    }

    /// Write the file of a message, under another name until it is whole and
    /// on the disk.
    fn write(&self, name: &str, bytes: &[u8], sequence: u64) -> Result<String, Failed> {
        let cannot = |e: io::Error| failed(name, &e);
        let mut parts = self.parts.borrow_mut();
        // nothing was asked for this message yet
        let parts = self.clear(&mut parts, sequence).map_err(|e| Failed::down(format!("{name:?} cannot be written: {e}")))?;
        let there = || format!("{name:?} is there already");
        // the name may be in memory only: the run that gave it may have ended
        // before its flush
        let flushed = || self.folder.sync().map(|()| there()).map_err(cannot);
        if self.done_before(name, bytes)? {
            return flushed();
        }
        let part = Part::begun(&self.own, sequence);
        let (at, under) = (At::top(name), At::top(&part.name));
        let written = self.folder.write_own(under.1, bytes);
        let named = match &written {
            Ok(()) if self.keeps => self.folder.rename_new(under, at),
            Ok(()) => self.folder.rename(under, at),
            Err(_) => Ok(()),
        };
        let lost = |done: &io::Result<()>| done.as_ref().is_err_and(is_away);
        if lost(&written) || lost(&named) || (named.is_err() && lost(&self.folder.remove(under))) {
            // the folder may have it, or come to have it
            parts.push(part);
        }
        written.map_err(cannot)?;
        if let Err(e) = named {
            return match e.kind() {
                // the name was taken since the look
                io::ErrorKind::AlreadyExists if self.done_before(name, bytes)? => flushed(),
                // the folder took the file under another name: this one is
                // refused, as that of another user's file can be, and not every
                // file system says so in the same way
                io::ErrorKind::PermissionDenied | io::ErrorKind::NotFound => Err(Failed::answered(format!(
                    "{name:?} cannot be written: the folder takes the file, and not under this name: {e}"
                ))),
                _ => Err(cannot(e)),
            };
        }
        self.folder.sync().map_err(cannot)?;
        Ok(format!("{name:?}: {} bytes written", bytes.len()))
    }
}

/// What the test of the connector says of the folder.
fn tested(folder: &dyn Folder) -> Result<String, String> {
    writable(folder)?;
    let hidden = folder.list(&|_| false).is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied);
    Ok(if hidden {
        "the folder can be written · it cannot be listed: after a power cut, the name of a file just written can be missing"
    } else {
        "the folder can be written"
    }
    .into())
}

impl Driver for FileOut {
    fn kind(&self) -> &'static str {
        "sink"
    }
    fn about(&self) -> &'static str {
        "Consumes a subject and writes one file for each {name, body} message, under another name first, so that a file is never seen half written. While the folder is missing, full or refused the sink holds."
    }
    fn settings(&self) -> &'static [Setting] {
        &FILE_OUT
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        sftp::compared(&ctx.config)?;
        let folder = Out::of(&ctx.config, &ctx.running, &ctx.name, folder::own(ctx))?.folder;
        if !folder::of_this_machine(&ctx.config) {
            return tested(folder.as_ref());
        }
        let path = folder::path_of(&ctx.config.need("URL")?)?.display().to_string();
        silent::answered(&ctx.name, &path, silent::TEST_BOUND, move || tested(folder.as_ref()))
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let out = Out::of(&ctx.config, &ctx.running, &ctx.name, folder::own(ctx))?;
        let sends = ctx.sends(self.carries(), self.carries())?;
        std::thread::scope(|scope| {
            // the loop below says nothing while it waits for a message: a
            // folder that keeps something open is watched from a thread of its
            // own, which ends with the sink
            let comes = watched(scope, out.folder.as_ref());
            let out = &out;
            ctx.consume_numbered(&subject, sends, move |data, _, _, sequence| {
                let (name, bytes) = out.file_of(data).map_err(Failed::Lasting)?;
                let written = out.write(&name, &bytes, sequence.unwrap_or(0));
                if let Some(comes) = &comes {
                    let _ = comes.send(());
                }
                written.map(Some)
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Mutex;

    use serde_json::{json, Value};

    use super::*;
    use crate::connectors::drivers::file_poll::tests::{comes, comes as comes_to, config, ctx, Hops, Server};
    use crate::connectors::folder::tests::{on_each_kind, runs, Kind, Meddled, Temp};

    on_each_kind!(on_kinds:
        a_file_is_written_under_another_name_then_given_its_own,
        what_a_stop_left_is_removed_once_nobody_writes_it,
        exists_refuse_keeps_what_is_there,
        exists_refuse_keeps_what_came_since_the_look,
        a_folder_that_takes_no_file_holds_the_sink,
        a_folder_that_may_be_written_and_not_listed_takes_files,
        a_name_that_the_folder_refuses_is_a_failure_of_its_message,
        a_file_that_is_there_already_is_flushed_before_its_ack,
        exists_refuse_says_that_a_file_cannot_be_compared,
        what_a_lost_session_left_goes_before_another_file_is_begun,
        what_a_server_does_late_harms_no_file,
    );
    on_each_kind!(live on_kinds_with_a_bus:
        a_name_with_a_slash_is_a_dead_letter_and_the_next_is_written,
        a_sink_holds_while_its_folder_is_away_and_then_writes,
    );

    /// What the names begin with that the unit of these tests gives.
    const OWN: &str = ".vejas-0123abcd-";

    fn out(folder: &Temp, more: Value) -> Out {
        Out::of(&config("file-out", folder, more), &runs(), "connector:files", OWN.into()).unwrap()
    }

    /// The parts in a folder.
    fn parts(folder: &Temp) -> Vec<String> {
        folder.names().into_iter().filter(|name| name.ends_with(".part")).collect()
    }

    fn lasting(result: Result<String, Failed>) -> String {
        match result {
            Err(Failed::Lasting(why)) => why,
            other => panic!("a dead letter was expected: {other:?}"),
        }
    }

    #[test]
    fn a_part_of_a_file_that_was_cut_is_no_file() {
        let folder = Temp::new();
        let out = out(&folder, json!({}));
        for (part, last) in [(1, false), (2, false), (2, true), (7, true)] {
            let message = json!({"name": "orders.csv", "size": 9, "part": part, "last": last, "body": "x"}).to_string();
            let why = out.file_of(message.as_bytes()).unwrap_err();
            assert_eq!(
                why,
                format!("this is part {part} of a file that SPLIT cut, and a file with this name would hold that part alone: a flow that writes each part emits {{name, body}} with a name of its own"),
            );
        }
        // a file in one part is the whole file; a message of another making may
        // have fields of these names
        for more in [json!({"part": 1, "last": true}), json!({"part": 2}), json!({"last": false}), json!({"part": "A-7", "last": false}), json!({"part": 2, "last": "no"})] {
            let mut message = more.as_object().unwrap().clone();
            message.extend([("name".to_string(), json!("a")), ("body".to_string(), json!("x"))]);
            let message = Value::Object(message).to_string();
            assert_eq!(out.file_of(message.as_bytes()).unwrap(), ("a".to_string(), b"x".to_vec()), "{message}");
        }
    }

    #[test]
    fn a_name_that_is_not_one_in_the_folder_is_refused() {
        let folder = Temp::new();
        let out = out(&folder, json!({}));
        let long = "a".repeat(256);
        for name in ["", long.as_str(), "a/b", "../a", "a\\b", "a\nb", "a\u{7f}", "a\0", ".", "..", ".hidden"] {
            let message = json!({"name": name, "body": "x"}).to_string();
            let why = out.file_of(message.as_bytes()).unwrap_err();
            assert!(why.contains("is no name of a file"), "{name:?}: {why}");
        }
        for name in ["a b.csv", "é'\".txt", "a.", &"a".repeat(255)] {
            let message = json!({"name": name, "size": 99, "modified": "no", "body": "x"}).to_string();
            assert_eq!(out.file_of(message.as_bytes()).unwrap(), (name.to_string(), b"x".to_vec()));
        }
        assert!(out.file_of(br#"{"name": "a", "body": 1}"#).unwrap_err().starts_with("\"a\": BODY is \"text\""));
    }

    fn a_file_is_written_under_another_name_then_given_its_own(on: Kind) {
        let folder = Temp::on(on);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (mut out_, names) = (out(&folder, json!({})), seen.clone());
        out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
            if operation == "write_own" {
                names.lock().unwrap().push(name.to_str().unwrap().to_string());
            }
            Ok(())
        }));
        assert_eq!(out_.write("a", b"whole", 1).unwrap(), "\"a\": 5 bytes written");
        assert_eq!(folder.all(), ["a=whole"]);
        // a name as long as a name may be is written too
        let long = "é".repeat(127) + "a";
        out_.write(&long, b"x", u64::MAX).unwrap();
        assert_eq!(folder.read(&long).unwrap(), b"x");
        out_.write("a", b"again", 1).unwrap();
        // each name is of its message, and used once
        let names = std::mem::take(&mut *seen.lock().unwrap());
        let of = |name: &String| Part::named(OWN, OsStr::new(name)).unwrap();
        assert_eq!(names.iter().map(|name| of(name).of).collect::<Vec<_>>(), [Some(1), Some(u64::MAX), Some(1)]);
        assert!(names[0] != names[2] && of(&names[0]).at < of(&names[2]).at && names.iter().all(|name| name.len() < 60), "{names:?}");
        // a link is replaced, and what it names is not written
        let outside = Temp::on(on);
        outside.write("kept", "kept");
        std::os::unix::fs::symlink(outside.0.join("kept"), folder.0.join("l")).unwrap();
        out_.write("l", b"new", 2).unwrap();
        assert_eq!(outside.read("kept").unwrap(), b"kept");
        assert!(std::fs::symlink_metadata(folder.0.join("l")).unwrap().is_file());
    }

    /// Another instance of the unit may be writing what this one finds.
    fn what_a_stop_left_is_removed_once_nobody_writes_it(on: Kind) {
        let folder = Temp::on(on);
        let part = |sequence: u64, ago: u64| format!("{OWN}{sequence}-{:x}.part", once() - ago);
        let (its, other, old) = (part(1, 0), part(2, 0), part(3, LATE + 1_000_000));
        let another_unit = format!(".vejas-0123abce-1-{:x}.part", 5);
        for name in [&its, &other, &old, &another_unit, &format!("{OWN}1.part"), &format!("{OWN}x-5.part")] {
            folder.write(name, "half of a fil");
        }
        let theirs: Vec<String> = [format!("{OWN}1.part"), format!("{OWN}x-5.part"), another_unit].into();
        let out_ = out(&folder, json!({}));
        out_.write("a", b"1", 1).unwrap();
        assert_eq!(parts(&folder), [&theirs[..1], &[other.clone()], &theirs[1..]].concat());
        // until its message is in the hands of this one, or for too long
        out_.write("a", b"2", 2).unwrap();
        assert_eq!(parts(&folder), theirs);
        // a folder that is not there yet is asked once it is
        let late = folder.inner("late");
        let out_ = out(&late, json!({"EXISTS": "refuse"}));
        assert!(matches!(out_.write("a", b"1", 1), Err(Failed::Down { .. })));
        std::fs::create_dir(&late.0).unwrap();
        late.write(&its, "half");
        late.write("a", "1");
        // and also when there is nothing to write
        assert_eq!(out_.write("a", b"1", 1).unwrap(), "\"a\" is there already");
        assert_eq!(late.names(), ["a"]);
    }

    fn exists_refuse_keeps_what_is_there(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "first");
        let out_ = out(&folder, json!({"EXISTS": "refuse"}));
        assert!(lasting(out_.write("a", b"other", 1)).contains("another content"));
        assert!(lasting(out_.write("a", b"firsT", 1)).contains("another content"));
        assert_eq!(out_.write("a", b"first", 1).unwrap(), "\"a\" is there already");
        assert_eq!(folder.read("a").unwrap(), b"first");
        out_.write("b", b"new", 1).unwrap();
        std::fs::create_dir(folder.0.join("d")).unwrap();
        assert!(lasting(out_.write("d", b"x", 1)).contains("a folder has that name"));
        assert!(lasting(out(&folder, json!({})).write("d", b"x", 1)).contains("a folder has that name"));
        assert_eq!(folder.names(), ["a", "b", "d"]);
    }

    /// Another writer gives the name to its own file just before this one does.
    fn exists_refuse_keeps_what_came_since_the_look(on: Kind) {
        for (theirs, done) in [("mine", true), ("other", false)] {
            let folder = Temp::on(on);
            let mut out_ = out(&folder, json!({"EXISTS": "refuse"}));
            let inside = folder.0.clone();
            out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
                if operation.starts_with("rename") {
                    std::fs::write(inside.join("a"), theirs)?;
                }
                Ok(())
            }));
            let written = out_.write("a", b"mine", 1);
            if done {
                assert_eq!(written.unwrap(), "\"a\" is there already");
            } else {
                assert!(lasting(written).contains("another content"));
            }
            assert_eq!(folder.all(), [format!("a={theirs}")]);
        }
    }

    #[test]
    fn a_folder_is_let_go_once_no_message_came_for_a_while() {
        let (folder, rests) = (Temp::new(), Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        let count = rests.clone();
        let meddled = Meddled(folder.made(), move |_: &str, _: &OsStr| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let (comes, messages) = mpsc::channel();
        let (idle, rested) = (Duration::from_millis(300), || rests.load(Ordering::SeqCst));
        std::thread::scope(|scope| {
            let watch = scope.spawn(|| let_go(&meddled, idle, messages));
            // nothing was opened yet, then a message comes now and then
            std::thread::sleep(2 * idle);
            for _ in 0..10 {
                comes.send(()).unwrap();
                std::thread::sleep(idle / 10);
            }
            assert_eq!(rested(), 0);
            assert!(comes_to(|| rested() == 1));
            std::thread::sleep(2 * idle);
            assert_eq!(rested(), 1, "once for each time it was used");
            comes.send(()).unwrap();
            assert!(comes_to(|| rested() == 2));
            comes.send(()).unwrap();
            drop(comes);
            watch.join().unwrap();
        });
        assert_eq!(rested(), 2);
    }

    #[test]
    fn a_json_document_is_written_as_the_message_has_it() {
        let folder = Temp::new();
        let out = out(&folder, json!({"BODY": "json"}));
        let (name, bytes) = out.file_of(br#"{"body": {"z": 1.10, "a": 9223372036854775809}, "name": "a"}"#).unwrap();
        assert_eq!((name.as_str(), bytes), ("a", br#"{"z": 1.10, "a": 9223372036854775809}"#.to_vec()));
    }

    #[test]
    fn a_folder_has_no_url_to_ask() {
        for name in ["HEALTH_URL", "HEADERS"] {
            assert!(!FILE_OUT.iter().any(|setting| setting.name == name));
        }
        for setting in HOLD.iter().filter(|setting| setting.name != "HEALTH_URL") {
            assert!(FILE_OUT.iter().any(|own| own.name == setting.name), "{}", setting.name);
        }
    }

    fn a_folder_that_takes_no_file_holds_the_sink(on: Kind) {
        let folder = Temp::on(on);
        let gone = out(&folder, json!({"URL": on.url("/vejas-no-such-folder")}));
        assert!(matches!(gone.write("a", b"x", 1), Err(Failed::Down { .. })));
        for code in [
            libc::ENOENT, libc::ENOTDIR, libc::ENOSPC, libc::EDQUOT, libc::EROFS, libc::EACCES, libc::EPERM, libc::EIO, libc::ESTALE,
            libc::ENOTCONN,
        ] {
            assert!(matches!(failed("a", &io::Error::from_raw_os_error(code)), Failed::Down { .. }), "{code}");
        }
        // a share whose machine is away or silent, a network that is down,
        // and what this process lacks
        for code in [
            libc::ETIMEDOUT, libc::EHOSTDOWN, libc::EHOSTUNREACH, libc::ENETDOWN, libc::ENETUNREACH, libc::ECONNABORTED,
            libc::ECONNRESET, libc::EMFILE, libc::ENFILE, libc::ENOMEM,
        ] {
            assert!(matches!(failed("a", &io::Error::from_raw_os_error(code)), Failed::Down { .. }), "{code}");
        }
        // what speaks of the name or of the size is the message's
        for code in [libc::ENAMETOOLONG, libc::EINVAL, libc::EILSEQ, libc::EFBIG, libc::EISDIR, libc::EEXIST, libc::ENOTEMPTY] {
            assert!(matches!(failed("a", &io::Error::from_raw_os_error(code)), Failed::Answered { .. }), "{code}");
        }
        // what a session with a server ends with has no number either
        assert!(matches!(failed("a", &io::ErrorKind::TimedOut.into()), Failed::Answered { .. }));
        assert!(matches!(failed("a", &io::ErrorKind::ConnectionAborted.into()), Failed::Answered { .. }));
        // what a server answers has a kind and no number
        assert!(matches!(failed("a", &io::ErrorKind::NotConnected.into()), Failed::Down { .. }));
        assert!(matches!(failed("a", &io::Error::other("Failure")), Failed::Answered { .. }));
        folder.write("file", "");
        let not_a_folder = out(&folder, json!({"URL": format!("{}/file", folder.url())}));
        assert!(matches!(not_a_folder.write("a", b"x", 1), Err(Failed::Down { .. })));
    }

    /// A partner's drop box: others put files in it and do not list it.
    fn a_folder_that_may_be_written_and_not_listed_takes_files(on: Kind) {
        let folder = Temp::on(on);
        folder.rights(0o300);
        let written = ["refuse", "replace"].map(|exists| out(&folder, json!({"EXISTS": exists})).write(exists, b"x", 1));
        let said = FileOut.probe(&ctx("nats://127.0.0.1:1", config("file-out", &folder, json!({})), Arc::default()));
        let listed = std::fs::read_dir(&folder.0).is_ok();
        folder.rights(0o700);
        assert!(written.iter().all(Result::is_ok), "{written:?}");
        assert_eq!(folder.all(), ["refuse=x", "replace=x"]);
        let hidden = "the folder can be written · it cannot be listed: after a power cut, the name of a file just written can be missing";
        assert_eq!(said.unwrap(), if listed { "the folder can be written" } else { hidden });
    }

    /// A folder of `a=there` that answers `code` to one operation.
    fn refuses(folder: &Temp, operation: &'static str, code: i32) -> Box<dyn Folder> {
        Box::new(Meddled(folder.made(), move |on: &str, _: &OsStr| {
            if on == operation { Err(io::Error::from_raw_os_error(code)) } else { Ok(()) }
        }))
    }

    /// The folder took the file under another name: what it refuses then is
    /// the name, which another user's file has, and the next message may pass.
    fn a_name_that_the_folder_refuses_is_a_failure_of_its_message(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "there");
        let mut out_ = out(&folder, json!({}));
        for code in [libc::EPERM, libc::EACCES, libc::ENOENT] {
            out_.folder = refuses(&folder, "rename", code);
            let Err(Failed::Answered { why, .. }) = out_.write("a", b"new", 1) else { panic!("{code}") };
            assert!(why.starts_with("\"a\" cannot be written: the folder takes the file, and not under this name: "), "{why}");
            assert_eq!(folder.all(), ["a=there"]);
        }
        // the folder itself refuses, or its disk is full
        for (operation, code) in [("write_own", libc::EACCES), ("rename", libc::ENOSPC), ("rename", libc::EROFS), ("sync", libc::EIO)] {
            out_.folder = refuses(&folder, operation, code);
            assert!(matches!(out_.write("b", b"new", 1), Err(Failed::Down { .. })), "{operation} {code}");
        }
    }

    /// There already, before the look or since: the ack waits for the flush
    /// of the folder.
    fn a_file_that_is_there_already_is_flushed_before_its_ack(on: Kind) {
        for since in [false, true] {
            let folder = Temp::on(on);
            if !since {
                folder.write("a", "mine");
            }
            let mut out_ = out(&folder, json!({"EXISTS": "refuse"}));
            let inside = folder.0.clone();
            out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| match operation {
                "rename_new" => std::fs::write(inside.join("a"), "mine"),
                "sync" => Err(io::Error::from_raw_os_error(libc::EIO)),
                _ => Ok(()),
            }));
            let written = out_.write("a", b"mine", 1);
            assert!(matches!(written, Err(Failed::Down { .. })), "{since} {written:?}");
            assert_eq!(folder.all(), ["a=mine"]);
        }
    }

    /// Nothing would read what is sent for a folder that keeps nothing open.
    #[test]
    fn a_folder_of_this_machine_has_no_watch() {
        let folder = Temp::new();
        let out_ = out(&folder, json!({}));
        std::thread::scope(|scope| assert!(watched(scope, out_.folder.as_ref()).is_none()));
    }

    /// What it will hold is not known yet: the next try says.
    #[test]
    fn exists_refuse_judges_no_file_that_is_being_written() {
        let folder = Arc::new(Temp::new());
        folder.write("a", "there");
        let mut out_ = out(&folder, json!({"EXISTS": "refuse"}));
        let theirs = folder.clone();
        out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
            if operation == "read" {
                theirs.put("a", "other");
            }
            Ok(())
        }));
        let Err(Failed::Answered { why, .. }) = out_.write("a", b"there", 1) else { panic!("it is judged") };
        assert_eq!(why, "\"a\" is there and changes while it is compared");
        assert_eq!(folder.all(), ["a=other"]);
    }

    /// The next try does, on the session that it opens.
    #[test]
    fn nothing_more_is_asked_of_a_folder_that_went_away() {
        let (folder, asked) = (Temp::new(), Arc::new(std::sync::Mutex::new(Vec::new())));
        let mut out_ = out(&folder, json!({}));
        let seen = asked.clone();
        out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
            seen.lock().unwrap().push(operation.to_string());
            if operation == "rename" { Err(io::ErrorKind::ConnectionAborted.into()) } else { Ok(()) }
        }));
        assert!(matches!(out_.write("a", b"new", 1), Err(Failed::Answered { .. })));
        assert_eq!(*asked.lock().unwrap(), ["list", "look", "write_own", "rename"]);
        assert_eq!(parts(&folder), folder.names());
        out_.folder = folder.made();
        out_.write("a", b"new", 1).unwrap();
        assert_eq!(folder.all(), ["a=new"]);
    }

    /// The message that it was begun for may be a dead letter since, which
    /// nobody writes again.
    fn what_a_lost_session_left_goes_before_another_file_is_begun(on: Kind) {
        let folder = Temp::on(on);
        let (asked, lost) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
        let mut out_ = out(&folder, json!({}));
        let (seen, loses) = (asked.clone(), lost.clone());
        out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
            let name = name.to_str().unwrap();
            seen.lock().unwrap().push(format!("{operation} {}", if name.ends_with(".part") { "part" } else { name }));
            let mut loses = loses.lock().unwrap();
            if loses.first() == Some(&operation) {
                loses.remove(0);
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            Ok(())
        }));
        let fails = |operations: &[&'static str], name: &str, sequence: u64| {
            *lost.lock().unwrap() = operations.to_vec();
            out_.write(name, b"1", sequence).unwrap_err()
        };
        // the session is lost before the file has its name, or as it is written
        for (sequence, operation) in [(1, "rename"), (3, "write_own")] {
            assert!(matches!(fails(&[operation], "a", sequence), Failed::Answered { .. }), "{operation}");
            assert_eq!(parts(&folder).len(), usize::from(operation == "rename"));
            out_.write("b", b"2", sequence + 1).unwrap();
            assert_eq!(folder.all(), ["b=2"]);
        }
        // of two messages, and it is lost again as what they left is removed:
        // that says nothing of the message that comes then
        fails(&["rename"], "a", 5);
        for left in [1, 1, 1] {
            let Failed::Down { why, .. } = fails(&["remove"], "b", 6) else { panic!("it is no fault of the message") };
            assert!(why.starts_with("\"b\" cannot be written: "), "{why}");
            assert_eq!(parts(&folder).len(), left);
        }
        asked.lock().unwrap().clear();
        out_.write("b", b"7", 6).unwrap();
        assert_eq!(*asked.lock().unwrap(), ["remove part", "look b", "write_own part", "rename part", "sync "]);
        // nothing more is asked for the messages after that
        asked.lock().unwrap().clear();
        out_.write("b", b"8", 7).unwrap();
        assert_eq!(*asked.lock().unwrap(), ["look b", "write_own part", "rename part", "sync "]);
        assert_eq!(folder.all(), ["b=8"]);
    }

    /// The requests of a session that was given up, done while another one is
    /// at work, or after it.
    fn what_a_server_does_late_harms_no_file(on: Kind) {
        for lost in ["write_own", "rename"] {
            let folder = Arc::new(Temp::on(on));
            let begun = Arc::new(Mutex::new(Vec::<String>::new()));
            let mut out_ = out(&folder, json!({}));
            let (names, inside) = (begun.clone(), folder.clone());
            out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
                let mut names = names.lock().unwrap();
                if operation == "write_own" {
                    names.push(name.to_str().unwrap().to_string());
                }
                if names.len() == 1 && operation == lost {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                if names.len() == 2 && operation == "rename" {
                    // the first part is begun only now
                    inside.write(&names[0], "");
                }
                Ok(())
            }));
            assert!(matches!(out_.write("a", b"whole", 1), Err(Failed::Answered { .. })));
            out_.write("a", b"whole", 1).unwrap();
            let first = begun.lock().unwrap()[0].clone();
            assert_eq!(folder.all(), [format!("{first}="), "a=whole".into()], "{lost}");
            // it goes once nothing more can come
            out_.write("b", b"", 2).unwrap();
            assert_eq!(parts(&folder), [first.clone()]);
            out_.parts.borrow_mut().as_mut().unwrap()[0].at -= LATE + 1_000_000;
            out_.write("b", b"", 2).unwrap();
            assert_eq!((folder.all(), out_.parts.borrow().as_ref().unwrap().len()), (vec!["a=whole".into(), "b=".into()], 0));
            // and the first rename finds no part
            let late = folder.made().rename(At::top(&first), At::top("a"));
            assert_eq!(late.map_err(|e| e.kind()), Err(io::ErrorKind::NotFound));
            assert_eq!(folder.read("a").unwrap(), b"whole");
        }
    }

    fn exists_refuse_says_that_a_file_cannot_be_compared(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "there");
        let mut out_ = out(&folder, json!({"EXISTS": "refuse"}));
        out_.folder = refuses(&folder, "read", libc::EACCES);
        let why = lasting(out_.write("a", b"there", 1));
        assert_eq!(why, "\"a\" is there and cannot be read to be compared, and EXISTS is \"refuse\": Permission denied (os error 13)");
        // the disk fails, and not the file
        out_.folder = refuses(&folder, "read", libc::EIO);
        assert!(matches!(out_.write("a", b"there", 1), Err(Failed::Down { .. })));
    }

    fn a_name_with_a_slash_is_a_dead_letter_and_the_next_is_written(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        let hops = Arc::new(Hops::default());
        let ctx = ctx(&server.url, config("file-out", &folder, json!({"SUBJECT": "out"})), hops.clone());
        server.js.publish("vx.out", r#"{"name": "a/b", "body": "x"}"#).unwrap();
        server.js.publish("vx.out", r#"{"name": "c", "body": "y"}"#).unwrap();
        std::thread::scope(|scope| {
            let sink = scope.spawn(|| FileOut.run(&ctx));
            assert!(comes(|| folder.read("c").is_some()), "{:?}", hops.errors());
            ctx.running.store(false, Ordering::SeqCst);
            sink.join().unwrap().unwrap();
        });
        assert_eq!(folder.names(), ["c"]);
        assert_eq!(server.js.stream_state("VEJAS_DLQ").unwrap().messages, 1);
        assert!(hops.errors()[0].contains("\"a/b\" is no name of a file"), "{:?}", hops.errors());
    }

    fn a_sink_holds_while_its_folder_is_away_and_then_writes(on: Kind) {
        let (server, base) = (Server::start(), Temp::on(on));
        let folder = base.inner("partner");
        let hops = Arc::new(Hops::default());
        let settings = json!({"SUBJECT": "out", "DELAY_MS": 50, "PROBE_MAX_MS": 100, "ATTEMPTS": 2});
        let ctx = ctx(&server.url, config("file-out", &folder, settings), hops.clone());
        server.js.publish("vx.out", r#"{"name": "a", "body": "x"}"#).unwrap();
        std::thread::scope(|scope| {
            let sink = scope.spawn(|| FileOut.run(&ctx));
            assert!(comes(|| !hops.errors().is_empty()));
            std::thread::sleep(std::time::Duration::from_millis(500));
            assert_eq!(server.js.stream_state("VEJAS_DLQ").map_or(0, |state| state.messages), 0);
            std::fs::create_dir(&folder.0).unwrap();
            assert!(comes(|| folder.read("a").is_some()), "{:?}", hops.errors());
            ctx.running.store(false, Ordering::SeqCst);
            sink.join().unwrap().unwrap();
        });
        assert_eq!(folder.read("a").unwrap(), b"x");
    }
}
