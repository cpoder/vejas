//! file-poll: takes the files of a folder, publishes each once, and puts it
//! away.

use std::ffi::{OsStr, OsString};
use std::io::Read;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use vejas_connector::envelope::Envelope;
use vejas_connector::offsets::open_offset_store;
use vejas_connector::settings::{needed, setting, text, whole, Kind, Setting, YEAR_SECS};

use crate::bus;
use crate::connectors::drivers::key_token;
use crate::connectors::folder::{self, digest, on_another_file_system, one_name, path_of, writable, At, Entry, Folder, Local, Seen, Way};
use crate::connectors::schedule::{publish_waiting, First, Schedule, Through};
use crate::connectors::{Config, Ctx, Driver};

/// The folder that `AFTER = "delete"` does not move to.
const DELETE: &str = "delete";

pub(super) struct FilePoll;
static FILE_POLL: &[Setting] = &[
    folder::URL,
    needed("SUBJECT", "where it publishes each file"),
    folder::BODY,
    folder::CHARSET,
    setting("PATTERN", Kind::Text { default: Some("*") }, "the names it takes, with `*` and `?`; a name that begins with a dot only by a pattern that does"),
    whole("INTERVAL_SECS", 1, YEAR_SECS, 60, "the seconds between two turns"),
    whole("SETTLE_SECS", 0, YEAR_SECS, 10, "a file is taken once its size and its time have not changed for that long; 0: files come whole"),
    text("READY", "the name of the file that says one is whole, as \"{name}.done\": no wait then, and it is removed with its file"),
    needed("AFTER", "what becomes of a file once published: \"done\", or the name of another folder inside this one, it is moved there; \"delete\""),
    setting("FAILED", Kind::Text { default: Some("failed") }, "the folder inside this one for a file that cannot be published"),
];

/// A name that `PATTERN` takes: `*` for any characters, `?` for one. A name
/// that begins with a dot is taken only by a pattern that begins with one.
fn matches(pattern: &str, name: &str) -> bool {
    if name.starts_with('.') && !pattern.starts_with('.') {
        return false;
    }
    let (pattern, name): (Vec<char>, Vec<char>) = (pattern.chars().collect(), name.chars().collect());
    let (mut p, mut n) = (0, 0);
    // the last `*`, and how far into the name it reaches
    let mut star = None;
    while n < name.len() {
        if pattern.get(p) == Some(&'*') {
            star = Some((p, n));
            p += 1;
        } else if pattern.get(p).is_some_and(|c| *c == '?' || *c == name[n]) {
            p += 1;
            n += 1;
        } else if let Some((at, reached)) = star {
            star = Some((at, reached + 1));
            p = at + 1;
            n = reached + 1;
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|c| *c == '*')
}

/// `READY`: what stands before and after the file's name in that of its ready
/// file.
#[derive(Debug)]
struct Ready(String, String);

impl Ready {
    fn of(written: &str) -> Result<Ready, String> {
        match written.split_once("{name}") {
            Some((before, after))
                if !(before.is_empty() && after.is_empty()) && !after.contains("{name}") && !written.contains('/') =>
            {
                Ok(Ready(before.into(), after.into()))
            }
            _ => Err("READY is a file name that holds {name} once and something beside it, as \"{name}.done\"".into()),
        }
    }

    /// Whether `name` is that of a ready file.
    fn is_one(&self, name: &str) -> bool {
        name.len() > self.0.len() + self.1.len() && name.starts_with(&self.0) && name.ends_with(&self.1)
    }

    fn of_file(&self, name: &OsStr) -> OsString {
        let mut ready = OsString::from(&self.0);
        ready.push(name);
        ready.push(&self.1);
        ready
    }
}

/// A folder of this one that files are moved to.
fn inner(setting: &str, name: &str) -> Result<String, String> {
    if one_name(OsStr::new(name)) {
        Ok(name.into())
    } else {
        Err(format!("{setting} is the name of a folder inside the one that is read, not {name:?}"))
    }
}

struct Settings {
    folder: Box<dyn Folder>,
    /// The folder's path, as it is said and kept.
    path: String,
    way: Way,
    pattern: String,
    ready: Option<Ready>,
    settle: Duration,
    /// The folder a published file is moved to; None: it is removed.
    after: Option<String>,
    failed: String,
}

impl Settings {
    fn of(config: &Config) -> Result<Settings, String> {
        let path = path_of(&config.need("URL")?)?;
        let after = config.need("AFTER")?;
        let after = if after == DELETE { None } else { Some(inner("AFTER", &after)?) };
        let ready = config.str("READY").filter(|ready| !ready.is_empty()).map(|ready| Ready::of(&ready)).transpose()?;
        Ok(Settings {
            path: path.display().to_string(),
            folder: Box::new(Local(path)),
            way: Way::of(config)?,
            pattern: config.need("PATTERN")?,
            ready,
            settle: Duration::from_secs(config.whole("SETTLE_SECS")?),
            after,
            failed: inner("FAILED", &config.need("FAILED")?)?,
        })
    }

    /// Why no file can be moved to a folder that is there.
    fn cannot_move(&self) -> Result<(), String> {
        for name in self.after.iter().chain([&self.failed]) {
            if self.folder.apart(OsStr::new(name)).unwrap_or(false) {
                return Err(on_another_file_system(name));
            }
        }
        Ok(())
    }

    /// The names of the pattern's files, ready files left aside.
    fn takes(&self, name: &str) -> bool {
        matches(&self.pattern, name) && !self.ready.as_ref().is_some_and(|ready| ready.is_one(name))
    }

    /// The regular files the pattern takes, the oldest written first, then by
    /// name.
    fn files(&self) -> Result<Vec<Found>, String> {
        let names = self.folder.list().map_err(|e| format!("the folder {} cannot be read: {e}", self.path))?;
        let mut files: Vec<Found> = names
            .into_iter()
            .filter(|name| self.takes(&name.to_string_lossy()))
            .filter_map(|name| self.look(name))
            .collect();
        files.sort_by(|a, b| (a.seen.modified, &a.name).cmp(&(b.seen.modified, &b.name)));
        Ok(files)
    }

    /// The files that are whole: those with a ready file, or those that did
    /// not change for `SETTLE_SECS`, which `wait` lets pass (false: the unit
    /// is to stop).
    fn whole_files(&self, wait: impl FnOnce(Duration) -> bool) -> Result<Vec<Found>, String> {
        let mut files = self.files()?;
        if let Some(ready) = &self.ready {
            files.retain(|file| self.look(ready.of_file(&file.name)).is_some());
        } else if !self.settle.is_zero() && !files.is_empty() {
            if !wait(self.settle) {
                return Ok(Vec::new());
            }
            files.retain(|file| self.look(file.name.clone()).is_some_and(|now| now.seen == file.seen));
        }
        Ok(files)
    }

    /// The regular file of that name, if there is one now.
    fn look(&self, name: OsString) -> Option<Found> {
        let seen = self.folder.look(At::top(&name)).ok()??;
        (seen.entry == Entry::File).then_some(Found { name, seen })
    }

    /// Move a file into a folder of this one: under its name, or, when that
    /// is taken, under its name and the time in milliseconds.
    fn move_into(&self, name: &OsStr, into: &str) -> Result<(), String> {
        let cannot = |e: std::io::Error| {
            if e.raw_os_error() == Some(libc::EXDEV) {
                on_another_file_system(into)
            } else {
                format!("it cannot be moved to {into:?}: {e}")
            }
        };
        let into_name = OsStr::new(into);
        self.folder.make_folder(into_name).map_err(cannot)?;
        let mut target = name.to_os_string();
        let mut time = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis());
        while self.folder.look(At(Some(into_name), &target)).map_err(cannot)?.is_some() {
            target = stamped(name, time);
            time += 1;
        }
        self.folder.rename(At::top(name), At(Some(into_name), &target)).map_err(cannot)
    }

    /// Remove the ready file of `name`, if there is one: before its file is
    /// put away, so that a later file of the same name does not find it.
    fn unready(&self, name: &OsStr) -> Result<(), String> {
        let Some(ready) = &self.ready else { return Ok(()) };
        match self.folder.remove(At::top(&ready.of_file(name))) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(format!("its ready file cannot be removed: {e}")),
            _ => Ok(()),
        }
    }

    /// Do with a published file what `AFTER` says.
    fn put_away(&self, name: &OsStr) -> Result<(), String> {
        match &self.after {
            Some(into) => self.move_into(name, into),
            None => self.folder.remove(At::top(name)).map_err(|e| format!("it cannot be removed: {e}")),
        }
    }
}

/// `<name>.<time>`, the name cut when the two pass what a name may be.
fn stamped(name: &OsStr, time: u128) -> OsString {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let time = format!(".{time}");
    let mut bytes = name.as_bytes().to_vec();
    let mut kept = bytes.len().min(255 - time.len());
    // not inside a character
    while kept > 0 && kept < bytes.len() && bytes[kept] & 0xC0 == 0x80 {
        kept -= 1;
    }
    bytes.truncate(kept);
    bytes.extend(time.into_bytes());
    OsString::from_vec(bytes)
}

#[derive(Clone)]
struct Found {
    name: OsString,
    seen: Seen,
}

impl Found {
    /// The id of its message: the same for the same name, time and size.
    fn id(&self, place: &str) -> String {
        use std::os::unix::ffi::OsStrExt;
        let mut said = self.name.as_bytes().to_vec();
        said.extend(format!("\0{}\0{}", self.seen.modified, self.seen.size).into_bytes());
        format!("file:{place}:{}", digest(&said))
    }
}

/// What reading a file and publishing it came to.
#[derive(Debug, PartialEq)]
enum Taken {
    /// The bus has it.
    Stored,
    /// It cannot be published, and why.
    Cannot(String),
    /// It is not the file that was seen: it is for a later turn.
    Changed,
    /// The unit is to stop, and the bus has not taken it.
    Stopped,
}

/// The unit at work.
struct Poll<'a> {
    ctx: &'a Ctx,
    js: bus::JetStream,
    settings: Settings,
    subject: String,
    /// The last file taken, among the offsets.
    kept: Option<bus::Kv>,
    key: String,
}

impl<'a> Poll<'a> {
    fn open(ctx: &'a Ctx) -> Result<Poll<'a>, String> {
        Ok(Poll {
            ctx,
            js: ctx.jetstream()?,
            settings: Settings::of(&ctx.config)?,
            subject: ctx.subject(&ctx.config.need("SUBJECT")?)?,
            kept: None,
            key: format!("file.{}", key_token(&ctx.place)),
        })
    }

    fn failed(&self, why: String) {
        eprintln!("[{}] {why}", self.ctx.name);
        self.ctx.failed(&self.subject, why);
    }

    fn store(&mut self) -> Result<&bus::Kv, String> {
        if self.kept.is_none() {
            self.kept = Some(open_offset_store(&self.js)?);
        }
        Ok(self.kept.as_ref().expect("opened above"))
    }

    /// What is kept of a file that was taken.
    fn record(&self, file: &Found) -> Value {
        json!({"folder": self.settings.path, "name": file.name.to_str(), "modified": file.seen.modified, "size": file.seen.size})
    }

    /// Read a file and publish it.
    fn publish(&self, file: &Found) -> Result<Taken, String> {
        let Some(name) = file.name.to_str() else {
            return Ok(Taken::Cannot("its name is not UTF-8".into()));
        };
        let envelope = Envelope { id: Some(file.id(&self.ctx.place)), ..Envelope::default() };
        let room = self.js.room(&envelope);
        let too_large = |bytes: u64| Taken::Cannot(format!("more than a message of the bus takes: {bytes} bytes, {room} at most"));
        if file.seen.size > room as u64 {
            return Ok(too_large(file.seen.size));
        }
        let cannot_read = |e: std::io::Error| format!("it cannot be read: {e}");
        let (reader, seen) = self.settings.folder.open(&file.name).map_err(cannot_read)?;
        if seen != file.seen {
            return Ok(Taken::Changed);
        }
        let mut bytes = Vec::with_capacity(usize::try_from(seen.size).unwrap_or(0));
        // one byte more than it had says that it grew
        reader.take(seen.size + 1).read_to_end(&mut bytes).map_err(cannot_read)?;
        let after = self.settings.folder.look(At::top(&file.name)).map_err(cannot_read)?;
        if bytes.len() as u64 != seen.size || after != Some(seen) {
            return Ok(Taken::Changed);
        }
        let body = match self.settings.way.body_of(&bytes) {
            Ok(body) => body,
            Err(why) => return Ok(Taken::Cannot(why)),
        };
        let message = folder::event(name, seen, body);
        if !self.js.fits(message.len(), &envelope) {
            return Ok(too_large(message.len() as u64));
        }
        let pause = Duration::from_millis(500);
        Ok(match publish_waiting(self.ctx, &self.js, &self.subject, &message, &envelope, pause, false) {
            Through::Stored => Taken::Stored,
            Through::Refused(why) => Taken::Cannot(format!("publish to {}: {why}", self.subject)),
            Through::Stopped(_) => Taken::Stopped,
        })
    }

    /// Write that a file was taken: from here on it is only put away.
    fn mark(&mut self, file: &Found) -> Result<(), String> {
        let (key, record) = (self.key.clone(), self.record(file).to_string());
        self.store()?.put(&key, record).map(|_| ())
    }

    /// Put away the file that was taken and is still there. An error: it
    /// stays, and no other file is taken before it is gone, which would take
    /// its place among the offsets.
    fn finish(&mut self) -> Result<(), String> {
        let key = self.key.clone();
        let cannot = |why: String| format!("which file was taken last cannot be read: {why}");
        let kept = self.store().map_err(cannot)?.get(&key).map_err(cannot)?;
        let Some(record) = kept.and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok()) else { return Ok(()) };
        let Some(file) = record["name"].as_str().and_then(|name| self.settings.look(name.into())) else { return Ok(()) };
        if record != self.record(&file) {
            return Ok(());
        }
        self.settings
            .unready(&file.name)
            .and_then(|()| self.settings.put_away(&file.name))
            .map_err(|why| format!("{:?} is published, and {why}", file.name))
    }

    /// Take one file. An error ends the turn; Ok(false) when the unit is to
    /// stop.
    fn take(&mut self, file: &Found) -> Result<bool, String> {
        let name = &file.name;
        match self.publish(file) {
            Ok(Taken::Stored) => {
                if let Err(why) = self.mark(file) {
                    self.failed(format!("{name:?} is published, and that cannot be written: {why}"));
                }
                self.settings
                    .unready(name)
                    .and_then(|()| self.settings.put_away(name))
                    .map_err(|why| format!("{name:?} is published, and {why}"))?;
            }
            Ok(Taken::Cannot(why)) => {
                let into = &self.settings.failed;
                match self.settings.unready(name).and_then(|()| self.settings.move_into(name, into)) {
                    Ok(()) => self.failed(format!("{name:?} is in {into:?}: {why}")),
                    Err(stays) => self.failed(format!("{name:?} cannot be published ({why}), and {stays}")),
                }
            }
            Ok(Taken::Changed) => {}
            Ok(Taken::Stopped) => return Ok(false),
            // this one alone: the others may be read
            Err(why) => self.failed(format!("{name:?}: {why}")),
        }
        Ok(true)
    }

    /// One turn. False when the unit is to stop.
    fn turn(&mut self) -> bool {
        match self.take_all() {
            Ok(goes_on) => goes_on,
            Err(why) => {
                self.failed(why);
                true
            }
        }
    }

    fn take_all(&mut self) -> Result<bool, String> {
        self.settings.cannot_move()?;
        self.finish()?;
        let ctx = self.ctx;
        for file in self.settings.whole_files(|settle| ctx.pause(settle))? {
            if !self.ctx.alive() || !self.take(&file)? {
                return Ok(false);
            }
        }
        Ok(self.ctx.alive())
    }
}

impl Driver for FilePoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "Takes the files of a folder every INTERVAL_SECS, publishes each once as {name, size, modified, body}, and moves or removes it. A file is taken once it is whole; one that cannot be published goes to the FAILED folder; a link is not followed."
    }
    fn settings(&self) -> &'static [Setting] {
        FILE_POLL
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        let settings = Settings::of(&ctx.config)?;
        let files = settings.files()?;
        let first: Vec<String> = files.iter().take(3).map(|file| format!("{:?}", file.name)).collect();
        let mut said = format!("{} files of the folder match {:?}", files.len(), settings.pattern);
        if !first.is_empty() {
            said = format!("{said}: {}", first.join(", "));
        }
        writable(settings.folder.as_ref())?;
        settings.cannot_move()?;
        Ok(format!("{said} · the folder can be written"))
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let interval = ctx.config.whole("INTERVAL_SECS")?;
        let mut poll = Poll::open(ctx)?;
        poll.settings.cannot_move()?;
        let Settings { path, pattern, .. } = &poll.settings;
        eprintln!("[{}] taking {pattern:?} of {path} every {interval}s -> {}", ctx.name, poll.subject);
        let js = poll.js.clone();
        let mut schedule = Schedule::open(ctx, &js, interval, First::AtOnce);
        while let Some(due) = schedule.wait() {
            if !poll.turn() {
                break;
            }
            schedule.done(due);
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use vejas_connector::{Host, HopEvent};

    use super::*;
    use crate::connectors::folder::tests::Temp;

    fn settings(folder: &Temp, more: Value) -> Settings {
        Settings::of(&config("file-poll", folder, more)).unwrap()
    }

    /// A manifest's settings, read against the driver's table.
    pub(crate) fn config(driver: &str, folder: &Temp, more: Value) -> Config {
        let mut given = json!({"URL": folder.url(), "SUBJECT": "in", "BODY": "text"});
        if driver == "file-poll" {
            given["AFTER"] = "done".into();
        }
        let given = given.as_object_mut().unwrap();
        given.extend(more.as_object().unwrap().clone());
        let table = crate::connectors::driver_for(driver).unwrap().settings();
        vejas_connector::settings::read(driver, table, given.clone(), &Default::default()).unwrap()
    }

    fn names(files: &[Found]) -> Vec<&str> {
        files.iter().map(|file| file.name.to_str().unwrap()).collect()
    }

    /// Say when a file was last written.
    fn written_at(folder: &Temp, name: &str, secs: u64) {
        let file = std::fs::OpenOptions::new().write(true).open(folder.0.join(name)).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(secs)).unwrap();
    }

    #[test]
    fn a_pattern_takes_names_with_stars_and_question_marks() {
        for (pattern, name) in [
            ("*", "a"), ("*.csv", "a.csv"), ("*.csv", "a.b.csv"), ("a?c", "abc"), ("a?c", "aéc"), ("*a*b", "xxaxxab"),
            ("orders-*", "orders-"), (".*", ".hidden"), (".a?", ".ab"), ("a b*", "a b\n'\"c"),
        ] {
            assert!(matches(pattern, name), "{pattern} {name:?}");
        }
        for (pattern, name) in [
            ("*.csv", "a.csvx"), ("*.csv", "a.CSV"), ("a?c", "ac"), ("*", ".hidden"), ("?hidden", ".hidden"), ("*a*b", "aba"), ("", "a"),
        ] {
            assert!(!matches(pattern, name), "{pattern} {name:?}");
        }
    }

    #[test]
    fn the_regular_files_are_taken_the_oldest_first() {
        let (folder, outside) = (Temp::new(), Temp::new());
        for (name, at) in [("b", 100), ("a", 200), ("c", 100), (".x.part", 1), ("d.txt", 300)] {
            folder.write(name, name);
            written_at(&folder, name, at);
        }
        std::fs::create_dir(folder.0.join("sub")).unwrap();
        outside.write("secret", "secret");
        std::os::unix::fs::symlink(outside.0.join("secret"), folder.0.join("link")).unwrap();
        assert_eq!(names(&settings(&folder, json!({})).files().unwrap()), ["b", "c", "a", "d.txt"]);
        assert_eq!(names(&settings(&folder, json!({"PATTERN": "*.txt"})).files().unwrap()), ["d.txt"]);
        let gone = Settings::of(&config("file-poll", &folder, json!({"URL": "file:///vejas-no-such-folder"}))).unwrap();
        assert!(gone.files().map(drop).unwrap_err().contains("/vejas-no-such-folder cannot be read"));
    }

    #[test]
    fn a_file_is_taken_once_it_is_whole() {
        let folder = Temp::new();
        folder.write("done-writing", "1");
        folder.write("still-writing", "1");
        let settle = settings(&folder, json!({"SETTLE_SECS": 5}));
        let files = settle
            .whole_files(|waited| {
                assert_eq!(waited, Duration::from_secs(5));
                let mut file = std::fs::OpenOptions::new().append(true).open(folder.0.join("still-writing")).unwrap();
                file.write_all(b"2").unwrap();
                folder.write("late", "1");
                true
            })
            .unwrap();
        assert_eq!(names(&files), ["done-writing"]);
        // the time alone says that it was written to
        let files = settle.whole_files(|_| { written_at(&folder, "done-writing", 7); true }).unwrap();
        assert!(!names(&files).contains(&"done-writing"), "{:?}", names(&files));
        assert!(settle.whole_files(|_| false).unwrap().is_empty());
        let at_once = settings(&folder, json!({"SETTLE_SECS": 0}));
        assert_eq!(at_once.whole_files(|_| panic!("no wait")).unwrap().len(), 3);
    }

    #[test]
    fn a_ready_file_says_that_its_file_is_whole() {
        let folder = Temp::new();
        for name in ["a", "b", "a.done", "c.done", "c.done.done", ".done"] {
            folder.write(name, "x");
        }
        let ready = settings(&folder, json!({"READY": "{name}.done", "PATTERN": "*"}));
        // a name of that form is never a file, whatever else is there
        assert_eq!(names(&ready.whole_files(|_| panic!("no wait")).unwrap()), ["a"]);
        ready.unready(OsStr::new("a")).unwrap();
        ready.unready(OsStr::new("a")).unwrap();
        assert!(folder.read("a.done").is_none() && folder.read("a").is_some());
        assert!(Ready::of("ok-{name}").is_ok());
        for written in ["{name}", "done", "{name}.{name}", "x/{name}"] {
            assert!(Ready::of(written).unwrap_err().contains("{name}"), "{written}");
        }
    }

    #[test]
    fn a_published_file_is_moved_or_removed_and_takes_no_name_that_is_there() {
        let folder = Temp::new();
        let done = settings(&folder, json!({}));
        for content in ["1", "2", "3"] {
            folder.write("a", content);
            done.put_away(OsStr::new("a")).unwrap();
        }
        assert_eq!(folder.names(), ["done"]);
        let moved = Temp(folder.0.join("done"));
        let names = moved.names();
        assert_eq!((names.len(), names[0].as_str()), (3, "a"), "{names:?}");
        let mut contents: Vec<_> = names.iter().map(|name| moved.read(name).unwrap()).collect();
        contents.sort();
        assert_eq!(contents, [b"1", b"2", b"3"]);
        for name in &names[1..] {
            assert!(name.strip_prefix("a.").is_some_and(|time| time.parse::<u64>().is_ok()), "{name}");
        }
        folder.write("b", "b");
        settings(&folder, json!({"AFTER": "delete"})).put_away(OsStr::new("b")).unwrap();
        assert_eq!(folder.names(), ["done"]);
        let long = "é".repeat(127);
        let cut = stamped(OsStr::new(&long), 1_798_798_500_123);
        assert!(cut.len() <= 255 && cut.to_str().unwrap().ends_with(".1798798500123"), "{cut:?}");
        for (setting, value) in [("AFTER", "a/b"), ("AFTER", ".."), ("FAILED", "/tmp"), ("FAILED", "")] {
            let why = Settings::of(&config("file-poll", &folder, json!({ setting: value }))).map(drop).unwrap_err();
            assert!(why.starts_with(setting), "{why}");
        }
    }

    #[test]
    fn the_id_says_the_name_the_time_and_the_size() {
        let found = |name: &str, modified, size| Found { name: name.into(), seen: Seen { entry: Entry::File, size, modified } };
        let id = |file: Found| file.id("connector:in");
        let one = id(found("a\nb é", 1, 2));
        assert!(one.starts_with("file:connector:in:") && one.len() == "file:connector:in:".len() + 32 && one.is_ascii(), "{one}");
        assert_eq!(one, id(found("a\nb é", 1, 2)));
        for other in [found("a", 1, 2), found("a\nb é", 3, 2), found("a\nb é", 1, 3)] {
            assert_ne!(one, id(other));
        }
    }

    #[test]
    fn the_test_says_what_the_pattern_takes_and_that_the_folder_can_be_written() {
        let folder = Temp::new();
        for (at, name) in ["a.csv", "b.csv", "c.csv", "d.csv", "e.txt"].into_iter().enumerate() {
            folder.write(name, "x");
            written_at(&folder, name, at as u64);
        }
        let ctx = ctx("nats://127.0.0.1:1", config("file-poll", &folder, json!({"PATTERN": "*.csv"})), Arc::new(Hops::default()));
        let said = FilePoll.probe(&ctx).unwrap();
        assert_eq!(said, "4 files of the folder match \"*.csv\": \"a.csv\", \"b.csv\", \"c.csv\" · the folder can be written");
        assert_eq!(folder.names().len(), 5, "its own file is removed");
    }

    /// What a unit told its host: the subject of each hop, and its error.
    #[derive(Default)]
    pub(crate) struct Hops(pub Mutex<Vec<(String, Option<String>)>>);

    impl Hops {
        /// The messages published, or delivered, with no error.
        pub(crate) fn passed(&self) -> usize {
            self.0.lock().unwrap().iter().filter(|(_, error)| error.is_none()).count()
        }

        pub(crate) fn errors(&self) -> Vec<String> {
            self.0.lock().unwrap().iter().filter_map(|(_, error)| error.clone()).collect()
        }
    }

    impl Host for Hops {
        fn observing(&self) -> bool {
            true
        }
        fn hop(&self, event: HopEvent<'_>) {
            self.0.lock().unwrap().push((event.subject.to_string(), event.error));
        }
    }

    pub(crate) fn ctx(url: &str, config: Config, hops: Arc<Hops>) -> Ctx {
        Ctx {
            name: "connector:files".into(),
            place: "connector:files".into(),
            nats_url: url.into(),
            stream: "VEJAS".into(),
            subj_root: "vx".into(),
            config,
            running: Arc::new(AtomicBool::new(true)),
            host: hops,
            acts: Default::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        }
    }

    /// A `nats-server` of the test's own, with the runtime's stream, which
    /// takes messages of 64 KB at most.
    pub(crate) struct Server {
        child: Child,
        store: PathBuf,
        port: u16,
        pub url: String,
        pub js: bus::JetStream,
    }

    impl Server {
        fn run(store: &std::path::Path, port: &str) -> (Child, u16) {
            std::fs::create_dir_all(store).unwrap();
            let conf = store.join("server.conf");
            std::fs::write(&conf, "max_payload: 64KB\n").unwrap();
            let mut child = Command::new("nats-server")
                .args(["-js", "-a", "127.0.0.1", "-p", port, "-c"])
                .arg(&conf)
                .arg("-sd")
                .arg(store)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("nats-server on PATH");
            let mut log = BufReader::new(child.stderr.take().unwrap()).lines().map_while(Result::ok);
            let port: u16 = log
                .by_ref()
                .find_map(|l| l.split("Listening for client connections on ").nth(1)?.rsplit(':').next()?.trim().parse().ok())
                .expect("the port nats-server listens on");
            log.by_ref().find(|l| l.contains("Server is ready")).expect("nats-server ready");
            std::thread::spawn(move || log.count());
            (child, port)
        }

        pub(crate) fn start() -> Server {
            static STARTED: AtomicUsize = AtomicUsize::new(0);
            let nth = STARTED.fetch_add(1, Ordering::Relaxed);
            let store = std::env::temp_dir().join(format!("vejas-files-bus-{}-{nth}", std::process::id()));
            let (child, port) = Server::run(&store, "-1");
            let url = format!("nats://127.0.0.1:{port}");
            let js = bus::connect(&url).unwrap().jetstream();
            js.add_stream(&bus::StreamConfig::bus("VEJAS", "vx")).unwrap();
            Server { child, store, port, url, js }
        }

        fn stop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }

        fn again(&mut self) {
            self.child = Server::run(&self.store, &self.port.to_string()).0;
        }

        /// The messages of the runtime's stream, read as JSON.
        pub(crate) fn published(&self) -> Vec<Value> {
            let held = self.js.stream_state("VEJAS").unwrap().messages;
            (1..=held).map(|n| serde_json::from_slice(&self.js.get_message("VEJAS", n).unwrap().data).unwrap()).collect()
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.stop();
            let _ = std::fs::remove_dir_all(&self.store);
        }
    }

    pub(crate) fn comes(mut what: impl FnMut() -> bool) -> bool {
        let until = Instant::now() + Duration::from_secs(20);
        while !what() {
            if Instant::now() > until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }

    /// A source at work on `folder`, and what it told its host.
    fn source(server: &Server, folder: &Temp, more: Value) -> (Ctx, Arc<Hops>) {
        let hops = Arc::new(Hops::default());
        let mut settings = json!({"SETTLE_SECS": 0});
        settings.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        (ctx(&server.url, config("file-poll", folder, settings), hops.clone()), hops)
    }

    fn done(folder: &Temp) -> Vec<String> {
        Temp::names(&std::mem::ManuallyDrop::new(Temp(folder.0.join("done"))))
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_file_is_published_once() {
        let (server, folder) = (Server::start(), Temp::new());
        folder.write("a b'\"é\n.csv", "x;1\n");
        written_at(&folder, "a b'\"é\n.csv", 1_798_798_500);
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert!(poll.turn());
        let event = json!({"name": "a b'\"é\n.csv", "size": 4, "modified": "2027-01-01T10:15:00.000Z", "body": "x;1\n"});
        assert_eq!(server.published(), [event]);
        assert_eq!(done(&folder), ["a b'\"é\n.csv"]);
        // the same file again, its time kept: it is put away, and not sent
        folder.write("a b'\"é\n.csv", "x;1\n");
        written_at(&folder, "a b'\"é\n.csv", 1_798_798_500);
        assert!(Poll::open(&ctx).unwrap().turn());
        assert_eq!((hops.passed(), done(&folder).len()), (1, 2), "{:?}", hops.errors());
        // another content under that name is another file
        folder.write("a b'\"é\n.csv", "x;22\n");
        assert!(poll.turn());
        assert_eq!((hops.passed(), server.published().len()), (2, 2));
        assert_eq!(hops.errors(), Vec::<String>::new());
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_stop_between_two_steps_of_a_take_loses_nothing() {
        let (server, folder) = (Server::start(), Temp::new());
        // how many of the steps were done: published, written as taken, its
        // ready file removed, put away
        for steps in 1..=4 {
            let name = format!("after-{steps}");
            folder.write(&name, "x");
            folder.write(&format!("{name}.ok"), "");
            let (ctx, hops) = source(&server, &folder, json!({"READY": "{name}.ok"}));
            let mut poll = Poll::open(&ctx).unwrap();
            let file = poll.settings.look(name.as_str().into()).unwrap();
            assert_eq!(poll.publish(&file).unwrap(), Taken::Stored);
            if steps >= 2 {
                poll.mark(&file).unwrap();
            }
            if steps >= 3 {
                poll.settings.unready(&file.name).unwrap();
            }
            if steps >= 4 {
                poll.settings.put_away(&file.name).unwrap();
            }
            drop(poll);
            assert!(Poll::open(&ctx).unwrap().turn());
            // published again only when the stop came before it was written
            // as taken, and then under the same id, which the bus knows
            assert_eq!(hops.passed(), if steps == 1 { 2 } else { 1 }, "{steps}");
            assert_eq!(server.published().len(), steps, "{steps}");
            assert_eq!(folder.names(), ["done"], "{steps}");
            assert_eq!(hops.errors(), Vec::<String>::new());
        }
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_file_that_cannot_be_moved_is_not_sent_again_and_holds_back_the_next() {
        let (server, folder) = (Server::start(), Temp::new());
        folder.write("done", "a file where the folder is to be");
        folder.write("a", "a");
        written_at(&folder, "a", 1);
        folder.write("b", "b");
        let (ctx, hops) = source(&server, &folder, json!({"PATTERN": "?"}));
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert!(poll.turn());
        assert_eq!(server.published().len(), 1);
        assert_eq!(hops.errors().len(), 2, "{:?}", hops.errors());
        assert!(hops.errors()[1].starts_with("\"a\" is published, and it cannot be moved to \"done\""), "{:?}", hops.errors());
        std::fs::remove_file(folder.0.join("done")).unwrap();
        assert!(poll.turn());
        assert_eq!((hops.passed(), done(&folder)), (2, vec!["a".to_string(), "b".to_string()]));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_file_waits_in_the_folder_while_the_bus_is_away() {
        let (mut server, folder) = (Server::start(), Temp::new());
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        let file = poll.settings.look("a".into()).unwrap();
        server.stop();
        assert!(poll.turn());
        assert!(!hops.errors().is_empty());
        std::thread::scope(|scope| {
            // a publish that waits for the bus ends as the unit stops
            let published = scope.spawn(|| poll.publish(&file));
            std::thread::sleep(Duration::from_secs(2));
            ctx.running.store(false, Ordering::SeqCst);
            assert_eq!(published.join().unwrap().unwrap(), Taken::Stopped);
        });
        assert_eq!(folder.names(), ["a"]);
        ctx.running.store(true, Ordering::SeqCst);
        server.again();
        assert!(comes(|| {
            poll.turn();
            folder.names() == ["done"]
        }));
        assert_eq!(server.published().len(), 1);
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_file_that_cannot_be_published_goes_to_failed() {
        let (server, folder) = (Server::start(), Temp::new());
        // over the bus's size before it is read, over it once in the event,
        // not in its charset, and one that passes
        folder.write("large", "x".repeat(70_000));
        folder.write("escaped", "\"".repeat(40_000));
        folder.write("latin", b"caf\xe9");
        folder.write("fine", "fine");
        for (at, name) in ["large", "escaped", "latin", "fine"].into_iter().enumerate() {
            written_at(&folder, name, at as u64);
        }
        folder.write("latin.ok", "");
        let (ctx, hops) = source(&server, &folder, json!({"AFTER": "delete"}));
        assert!(Poll::open(&ctx).unwrap().turn());
        assert_eq!(server.published().len(), 2, "{:?}", hops.errors());
        assert_eq!(folder.names(), ["failed"]);
        let failed = Temp(folder.0.join("failed"));
        assert_eq!(failed.names(), ["escaped", "large", "latin"]);
        let errors = hops.errors();
        assert_eq!(errors.len(), 3, "{errors:?}");
        for (error, starts) in errors.iter().zip([
            "\"large\" is in \"failed\": more than a message of the bus takes: 70000 bytes",
            "\"escaped\" is in \"failed\": more than a message of the bus takes",
            "\"latin\" is in \"failed\": these bytes are no utf-8",
        ]) {
            assert!(error.starts_with(starts), "{error}");
        }
        let json_folder = Temp::new();
        json_folder.write("a.json", "a;b");
        let (ctx, hops) = source(&server, &json_folder, json!({"BODY": "json"}));
        assert!(Poll::open(&ctx).unwrap().turn());
        assert!(hops.errors()[0].starts_with("\"a.json\" is in \"failed\": BODY is \"json\""), "{:?}", hops.errors());
        assert_eq!(server.published().len(), 2);
    }
}
