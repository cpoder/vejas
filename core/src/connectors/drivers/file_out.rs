//! file-out: writes one file for each message of a subject.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::io;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use vejas_connector::hold::HOLD;
use vejas_connector::settings::{needed, setting, Kind, Setting};
use vejas_connector::Failed;

use crate::connectors::folder::{self, digest, is_away, read_event, writable, At, Entry, Folder, Way, OWN};
use crate::connectors::{sftp, Config, Ctx, Driver};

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

/// The most bytes of a name.
const NAME_MAX: usize = 255;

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

/// The name a file is written under before it has its own:
/// `.vejas-<token>.part`, short whatever the file's name is. The token is that
/// of the unit's place and the message, so that two messages that write one
/// name write apart, and one that comes again replaces what it left.
fn part_of(place: &str, sequence: u64) -> String {
    format!("{OWN}{}.part", &digest(format!("{place}\0{sequence}").as_bytes())[..16])
}

/// What an error of the folder says of the message: the folder takes none, as
/// it is missing, full, refused or cannot be reached, or nothing says whose
/// fault it is, as when a session was open and broke.
fn failed(name: &str, e: &io::Error) -> Failed {
    use io::ErrorKind::{
        NotADirectory, NotConnected, NotFound, PermissionDenied, QuotaExceeded, ReadOnlyFilesystem, StaleNetworkFileHandle, StorageFull,
    };
    let why = format!("{name:?} cannot be written: {e}");
    match e.kind() {
        NotFound | NotADirectory | StorageFull | QuotaExceeded | ReadOnlyFilesystem | PermissionDenied | StaleNetworkFileHandle
        | NotConnected => Failed::down(why),
        // a disk that fails has no kind
        _ if e.raw_os_error() == Some(libc::EIO) => Failed::down(why),
        _ => Failed::answered(why),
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

struct Out {
    folder: Box<dyn Folder>,
    way: Way,
    /// `EXISTS = "refuse"`.
    keeps: bool,
    /// The names that files were begun under, and that the folder may have
    /// yet: it went away since, or nothing was asked of it.
    begun: RefCell<BTreeSet<String>>,
}

impl Out {
    fn of(config: &Config, running: &Arc<AtomicBool>) -> Result<Out, String> {
        Ok(Out {
            folder: folder::of(config, running)?.0,
            way: Way::of(config)?,
            keeps: config.need("EXISTS")? == "refuse",
            begun: RefCell::default(),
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
            Entry::Other => Err(another()),
        }
    }

    /// Write the file of a message. Once it is done, or a dead letter, what
    /// was begun of it goes, and of those before it: one that comes again
    /// replaces its own, and a dead letter does not come again.
    fn write(&self, name: &str, bytes: &[u8], part: &str) -> Result<String, Failed> {
        let mut begun = self.begun.borrow_mut();
        // also when nothing is written now: a stop may have left it
        begun.insert(part.into());
        let written = self.put(name, bytes, part, &mut begun);
        if !matches!(written, Err(Failed::Down { .. } | Failed::Answered { .. })) {
            begun.retain(|part| self.folder.remove(At::top(part)).is_err_and(|e| is_away(&e)));
        }
        written
    }

    /// Write the file under another name, on the disk, then give it its own.
    fn put(&self, name: &str, bytes: &[u8], part: &str, begun: &mut BTreeSet<String>) -> Result<String, Failed> {
        let cannot = |e: io::Error| failed(name, &e);
        let (at, under) = (At::top(name), At::top(part));
        let there = || format!("{name:?} is there already");
        if self.done_before(name, bytes)? {
            return Ok(there());
        }
        self.folder.write_own(under.1, bytes).map_err(cannot)?;
        let named = if self.keeps { self.folder.rename_new(under, at) } else { self.folder.rename(under, at) };
        if let Err(e) = named {
            // one that is away has it until the next try
            if !is_away(&e) {
                let _ = self.folder.remove(under);
            }
            return match e.kind() {
                // the name was taken since the look
                io::ErrorKind::AlreadyExists if self.done_before(name, bytes)? => Ok(there()),
                // the folder took the file under another name: this one is
                // refused, as that of another user's file can be, and not every
                // file system says so in the same way
                io::ErrorKind::PermissionDenied | io::ErrorKind::NotFound => Err(Failed::answered(format!(
                    "{name:?} cannot be written: the folder takes the file, and not under this name: {e}"
                ))),
                _ => Err(cannot(e)),
            };
        }
        begun.remove(part);
        self.folder.sync().map_err(cannot)?;
        Ok(format!("{name:?}: {} bytes written", bytes.len()))
    }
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
        let folder = Out::of(&ctx.config, &ctx.running)?.folder;
        writable(folder.as_ref())?;
        let hidden = folder.list(&|_| false).is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied);
        Ok(if hidden {
            "the folder can be written · it cannot be listed: after a power cut, the name of a file just written can be missing"
        } else {
            "the folder can be written"
        }
        .into())
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let subject = ctx.filter(&ctx.config.need("SUBJECT")?)?;
        let out = Out::of(&ctx.config, &ctx.running)?;
        let sends = ctx.sends(self.carries(), self.carries())?;
        let (comes, messages) = mpsc::channel();
        std::thread::scope(|scope| {
            // the loop below says nothing while it waits for a message: a
            // folder that keeps something open is watched from a thread of its
            // own, which ends with the sink
            if out.folder.rest() {
                scope.spawn(|| let_go(out.folder.as_ref(), IDLE, messages));
            }
            let out = &out;
            ctx.consume_numbered(&subject, sends, move |data, _, _, sequence| {
                let (name, bytes) = out.file_of(data).map_err(Failed::Lasting)?;
                let written = out.write(&name, &bytes, &part_of(&ctx.place, sequence.unwrap_or(0)));
                let _ = comes.send(());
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
        exists_refuse_keeps_what_is_there,
        exists_refuse_keeps_what_came_since_the_look,
        a_folder_that_takes_no_file_holds_the_sink,
        a_folder_that_may_be_written_and_not_listed_takes_files,
        a_name_that_the_folder_refuses_is_a_failure_of_its_message,
        exists_refuse_says_that_a_file_cannot_be_compared,
        what_a_lost_session_left_goes_once_another_message_is_written,
    );
    on_each_kind!(live on_kinds_with_a_bus:
        a_name_with_a_slash_is_a_dead_letter_and_the_next_is_written,
        a_sink_holds_while_its_folder_is_away_and_then_writes,
    );

    fn out(folder: &Temp, more: Value) -> Out {
        Out::of(&config("file-out", folder, more), &runs()).unwrap()
    }

    fn lasting(result: Result<String, Failed>) -> String {
        match result {
            Err(Failed::Lasting(why)) => why,
            other => panic!("a dead letter was expected: {other:?}"),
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
        let out = out(&folder, json!({}));
        // what a stop left of the same message is replaced
        let (one, other) = (part_of("connector:out", 1), part_of("connector:out", 2));
        assert!(one != other && one != part_of("connector:two", 1) && one == part_of("connector:out", 1));
        assert!(one.starts_with(".vejas-") && one.ends_with(".part") && one.len() == ".vejas-.part".len() + 16, "{one}");
        folder.write(&one, "half of a fil");
        assert_eq!(out.write("a", b"whole", &one).unwrap(), "\"a\": 5 bytes written");
        assert_eq!((folder.names(), folder.read("a").unwrap()), (vec!["a".to_string()], b"whole".to_vec()));
        // one of another message, being written, is left alone
        folder.write(&other, "another");
        out.write("a", b"again", &one).unwrap();
        assert_eq!((folder.names(), folder.read("a").unwrap()), (vec![other.clone(), "a".to_string()], b"again".to_vec()));
        // a link is replaced, and what it names is not written
        let outside = Temp::on(on);
        outside.write("kept", "kept");
        std::os::unix::fs::symlink(outside.0.join("kept"), folder.0.join("l")).unwrap();
        std::os::unix::fs::symlink(outside.0.join("kept"), folder.0.join(".vejas-t.part")).unwrap();
        out.write("l", b"new", ".vejas-u.part").unwrap();
        out.write("m", b"new", ".vejas-t.part").unwrap();
        assert_eq!(outside.read("kept").unwrap(), b"kept");
        assert!(std::fs::symlink_metadata(folder.0.join("l")).unwrap().is_file());
        // a name as long as a name may be is written too
        let long = "é".repeat(127) + "a";
        out.write(&long, b"x", &one).unwrap();
        assert_eq!(folder.read(&long).unwrap(), b"x");
    }

    fn exists_refuse_keeps_what_is_there(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "first");
        let out_ = out(&folder, json!({"EXISTS": "refuse"}));
        assert!(lasting(out_.write("a", b"other", "t")).contains("another content"));
        assert!(lasting(out_.write("a", b"firsT", "t")).contains("another content"));
        assert_eq!(out_.write("a", b"first", "t").unwrap(), "\"a\" is there already");
        assert_eq!(folder.read("a").unwrap(), b"first");
        out_.write("b", b"new", "t").unwrap();
        std::fs::create_dir(folder.0.join("d")).unwrap();
        assert!(lasting(out_.write("d", b"x", "t")).contains("a folder has that name"));
        assert!(lasting(out(&folder, json!({})).write("d", b"x", "t")).contains("a folder has that name"));
        assert_eq!(folder.names(), ["a", "b", "d"]);
        // what a stop left goes, also when there is nothing to write
        folder.write("t", "half");
        assert_eq!(out_.write("a", b"first", "t").unwrap(), "\"a\" is there already");
        folder.write("t", "half");
        lasting(out_.write("a", b"other", "t"));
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
            let written = out_.write("a", b"mine", "t");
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
        assert!(matches!(gone.write("a", b"x", "t"), Err(Failed::Down { .. })));
        for code in [
            libc::ENOENT, libc::ENOTDIR, libc::ENOSPC, libc::EDQUOT, libc::EROFS, libc::EACCES, libc::EPERM, libc::EIO, libc::ESTALE,
            libc::ENOTCONN,
        ] {
            assert!(matches!(failed("a", &io::Error::from_raw_os_error(code)), Failed::Down { .. }), "{code}");
        }
        for code in [libc::EINVAL, libc::ETIMEDOUT, libc::ECONNABORTED] {
            assert!(matches!(failed("a", &io::Error::from_raw_os_error(code)), Failed::Answered { .. }), "{code}");
        }
        // what a server answers has a kind and no number
        assert!(matches!(failed("a", &io::ErrorKind::NotConnected.into()), Failed::Down { .. }));
        assert!(matches!(failed("a", &io::Error::other("Failure")), Failed::Answered { .. }));
        folder.write("file", "");
        let not_a_folder = out(&folder, json!({"URL": format!("{}/file", folder.url())}));
        assert!(matches!(not_a_folder.write("a", b"x", "t"), Err(Failed::Down { .. })));
    }

    /// A partner's drop box: others put files in it and do not list it.
    fn a_folder_that_may_be_written_and_not_listed_takes_files(on: Kind) {
        let folder = Temp::on(on);
        folder.rights(0o300);
        let written = ["refuse", "replace"].map(|exists| out(&folder, json!({"EXISTS": exists})).write(exists, b"x", "t"));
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
            let Err(Failed::Answered { why, .. }) = out_.write("a", b"new", "t") else { panic!("{code}") };
            assert!(why.starts_with("\"a\" cannot be written: the folder takes the file, and not under this name: "), "{why}");
            assert_eq!(folder.all(), ["a=there"]);
        }
        // the folder itself refuses, or its disk is full
        for (operation, code) in [("write_own", libc::EACCES), ("rename", libc::ENOSPC), ("rename", libc::EROFS), ("sync", libc::EIO)] {
            out_.folder = refuses(&folder, operation, code);
            assert!(matches!(out_.write("b", b"new", "t"), Err(Failed::Down { .. })), "{operation} {code}");
        }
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
        let Err(Failed::Answered { why, .. }) = out_.write("a", b"there", "t") else { panic!("it is judged") };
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
        assert!(matches!(out_.write("a", b"new", "t"), Err(Failed::Answered { .. })));
        assert_eq!(asked.lock().unwrap().last().unwrap(), "rename");
        assert_eq!(folder.all(), ["t=new"]);
        out_.folder = folder.made();
        out_.write("a", b"new", "t").unwrap();
        assert_eq!(folder.all(), ["a=new"]);
    }

    /// The message that it was begun for may be a dead letter since, which
    /// nobody writes again.
    fn what_a_lost_session_left_goes_once_another_message_is_written(on: Kind) {
        let folder = Temp::on(on);
        let (asked, lost) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
        let mut out_ = out(&folder, json!({}));
        let (seen, loses) = (asked.clone(), lost.clone());
        out_.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
            seen.lock().unwrap().push(format!("{operation} {}", name.display()));
            let mut loses = loses.lock().unwrap();
            if loses.first() == Some(&operation) {
                loses.remove(0);
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            Ok(())
        }));
        // the session is lost before the file has its name
        let fails = |operations: &[&'static str], name: &str, part: &str| {
            *lost.lock().unwrap() = operations.to_vec();
            assert!(matches!(out_.write(name, b"1", part), Err(Failed::Answered { .. })), "{operations:?}");
        };
        fails(&["rename"], "a", "p1");
        assert_eq!(folder.all(), ["p1=1"]);
        out_.write("b", b"2", "p2").unwrap();
        assert_eq!(folder.all(), ["b=2"]);
        // or as it is written
        folder.write("p3", "half");
        fails(&["write_own"], "c", "p3");
        out_.write("b", b"4", "p4").unwrap();
        assert_eq!(folder.all(), ["b=4"]);
        // of two messages, and it is lost again as what they left is removed
        fails(&["rename"], "a", "p5");
        fails(&["rename"], "a", "p6");
        *lost.lock().unwrap() = vec!["remove"];
        out_.write("b", b"7", "p7").unwrap();
        assert_eq!(folder.all(), ["b=7", "p5=1"]);
        out_.write("b", b"8", "p8").unwrap();
        assert_eq!(folder.all(), ["b=8"]);
        // nothing more is asked for the messages after that
        asked.lock().unwrap().clear();
        out_.write("b", b"9", "p9").unwrap();
        assert_eq!(*asked.lock().unwrap(), ["look b", "write_own p9", "rename p9", "sync "]);
    }

    fn exists_refuse_says_that_a_file_cannot_be_compared(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "there");
        let mut out_ = out(&folder, json!({"EXISTS": "refuse"}));
        out_.folder = refuses(&folder, "read", libc::EACCES);
        let why = lasting(out_.write("a", b"there", "t"));
        assert_eq!(why, "\"a\" is there and cannot be read to be compared, and EXISTS is \"refuse\": Permission denied (os error 13)");
        // the disk fails, and not the file
        out_.folder = refuses(&folder, "read", libc::EIO);
        assert!(matches!(out_.write("a", b"there", "t"), Err(Failed::Down { .. })));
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
