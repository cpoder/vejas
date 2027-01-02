//! file-poll: takes the files of a folder, publishes each once, and puts it
//! away.

use crate::connectors::manifest::Rule;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use vejas_connector::clock::iso8601_utc;
use vejas_connector::envelope::Envelope;
use vejas_connector::offsets::open_offset_store;
use vejas_connector::settings::{joined, needed, setting, text, Kind, Setting, YEAR_SECS};

use crate::bus;
use crate::connectors::drivers::key_token;
mod parts;
#[cfg(test)]
mod parts_tests;
#[cfg(test)]
mod take_tests;

use parts::{At as Stored, Split};
use crate::connectors::folder::{
    self, because, digest, is_away, nothing_there, on_another_file_system, once, one_name, writable, At, Entry, Folder, Seen, Way,
    NAME_MAX, OWN,
};
use crate::connectors::schedule::{self, publish_waiting, Beat, First, Missed, Schedule, Through};
use crate::connectors::{sftp, silent, Config, Ctx, Driver};

/// The folder that `AFTER = "delete"` does not move to.
const DELETE: &str = "delete";
/// `SETTLE_SECS` when it is not written, which its row says too.
const SETTLE_SECS: u64 = 10;
/// A file is said to wait once it has for this long and for this many turns.
const WAITS: Duration = Duration::from_secs(600);
const WAITS_TURNS: u32 = 3;
/// How many turns end on one file before the others go first.
const ENDED_TURNS: u32 = 3;
/// What ends the name of a file that only says how the folder renames one.
const TRY: &str = ".try";

pub(super) struct FilePoll;
static FILE_POLL: LazyLock<Vec<Setting>> = LazyLock::new(|| {
    let own = [
        folder::URL,
        needed("SUBJECT", "where it publishes each file"),
        folder::BODY,
        folder::CHARSET,
        setting("PATTERN", Kind::Text { default: Some("*") }, "the names it takes, with `*` and `?`; a name that begins with a dot only by a pattern that does"),
        schedule::interval("the seconds between two turns (60 when unset); not with CRON"),
        schedule::CRON,
        schedule::TIMEZONE,
        setting("SETTLE_SECS", Kind::Whole { least: 0, most: YEAR_SECS, default: None }, "a file is taken once its size and its time have not changed for that long (10 when unset); 0: files come whole; not with READY"),
        text("READY", "the name of the file that says one is whole, as \"{name}.done\": no wait then, and it is removed with its file"),
        needed("AFTER", "what becomes of a file once published: \"done\", or the name of another folder inside this one, it is moved there; \"delete\""),
        setting("FAILED", Kind::Text { default: Some("failed") }, "the folder inside this one for a file that cannot be published"),
        setting("SPLIT", Kind::Whole { least: 1, most: parts::MOST, default: None }, "the most records in one message: a file is published in parts, in order; only with BODY = \"text\""),
        setting("HEADER", Kind::Flag, "needed with SPLIT: true where the first record names the columns, and stands at the head of each part"),
        setting("QUOTES", Kind::Flag, "with SPLIT: false where no field is between quotes, and each line is a record (true when unset)"),
        text("SEPARATOR", "with SPLIT: what stands between two fields, asked to know where a quote opens one (\",\" when unset)"),
    ];
    joined(&[&own, sftp::SETTINGS])
});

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

    /// The name of the file that the ready file `name` announces.
    fn announces<'n>(&self, name: &'n OsStr) -> Option<&'n OsStr> {
        let file = name.as_bytes().strip_prefix(self.0.as_bytes())?.strip_suffix(self.1.as_bytes())?;
        (!file.is_empty()).then(|| OsStr::from_bytes(file))
    }

    /// The name of the ready file of `name`.
    fn of_file(&self, name: &OsStr) -> OsString {
        let mut ready = OsString::from(&self.0);
        ready.push(name);
        ready.push(&self.1);
        ready
    }
}

/// `READY` and `SETTLE_SECS`, which say when a file is whole: one of the two.
fn whole_when(config: &Config) -> Result<(Option<Ready>, Option<u64>), String> {
    let ready = config.str("READY").filter(|ready| !ready.is_empty()).map(|ready| Ready::of(&ready)).transpose()?;
    let settle = config.whole("SETTLE_SECS").ok();
    if ready.is_some() && settle.is_some() {
        return Err("READY says when a file is whole, and SETTLE_SECS has no effect then: write one of the two".into());
    }
    Ok((ready, settle))
}

fn pattern_of(config: &Config) -> Result<String, String> {
    let pattern = config.need("PATTERN")?;
    if pattern.is_empty() || pattern.contains('/') {
        return Err(format!("PATTERN is what the names of the files look like, as \"*.csv\", with no folder in it: {pattern:?} takes none"));
    }
    Ok(pattern)
}

pub(super) const RULES: &[Rule] = &[
    Rule { reads: &["AFTER", "FAILED"], of: |config| folders(&config.need("AFTER")?, &config.need("FAILED")?).map(drop) },
    Rule { reads: &["READY", "SETTLE_SECS"], of: |config| whole_when(config).map(drop) },
    Rule { reads: &["PATTERN"], of: |config| pattern_of(config).map(drop) },
    Rule { reads: &["BODY", "CHARSET"], of: |config| Way::of(config).map(drop) },
    Rule {
        reads: &["SPLIT", "HEADER", "QUOTES", "SEPARATOR", "BODY", "CHARSET"],
        of: |config| Split::of(config, Way::of(config)?).map(drop),
    },
];

/// A folder of this one that files are moved to.
fn inner(setting: &str, name: &str) -> Result<String, String> {
    if one_name(OsStr::new(name)) {
        Ok(name.into())
    } else {
        Err(format!("{setting} is the name of a folder inside the one that is read, not {name:?}"))
    }
}

/// The folders that `AFTER` and `FAILED` name; None: a published file is
/// removed.
fn folders(after: &str, failed: &str) -> Result<(Option<String>, String), String> {
    if after == "keep" {
        return Err("AFTER moves a published file or removes it, and \"keep\" is no folder's name: say \"done\", or \"delete\"".into());
    }
    if failed == DELETE {
        return Err("FAILED is the name of a folder: a file that cannot be published is not removed".into());
    }
    if after == failed {
        return Err(format!("AFTER and FAILED are two folders, and both are {failed:?}"));
    }
    let after = if after == DELETE { None } else { Some(inner("AFTER", after)?) };
    Ok((after, inner("FAILED", failed)?))
}

/// What a file is in its take.
#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    File,
    Ready,
}

impl What {
    /// What a name of the connector's own says of it.
    fn word(self) -> &'static str {
        match self {
            What::File => "gone",
            What::Ready => "ready",
        }
    }
}

/// The most bytes of a name of ours: an encrypted folder takes no longer one.
const ASIDE_MAX: usize = 143;

/// A name for a file while it is put away: what `own` begins, a number that is
/// used once, what it is, and the name that it has. That one is cut, and a `~`
/// says so, when the whole is too long.
fn aside(own: &str, what: What, name: &OsStr) -> OsString {
    let begins = |cut: &str| format!("{own}{:x}.{}{cut}.", once(), what.word()).into_bytes();
    let (mut aside, name) = (begins(""), name.as_bytes());
    if aside.len() + name.len() > ASIDE_MAX {
        aside = begins("~");
    }
    aside.extend(cut(name, ASIDE_MAX - aside.len()));
    OsString::from_vec(aside)
}

/// What [`aside`] made a name of: what stands under it, the name that it had,
/// and whether that is the whole of it.
fn was(aside: &OsStr) -> Option<(What, &OsStr, bool)> {
    // it begins with a dot
    let mut parts = aside.as_bytes().splitn(4, |byte| *byte == b'.').skip(2);
    let (word, name) = (parts.next()?, parts.next()?);
    let (word, whole) = word.strip_suffix(b"~").map_or((word, true), |word| (word, false));
    let what = [What::File, What::Ready].into_iter().find(|what| what.word().as_bytes() == word)?;
    Some((what, OsStr::from_bytes(name), whole))
}

/// The first bytes of a name, `most` of them at most and no part of a
/// character.
fn cut(name: &[u8], most: usize) -> &[u8] {
    let Some(next) = name.get(most) else { return name };
    // the first byte of a character is one of the four before the next one
    let begins = |at: &usize| name[*at] & 0xC0 != 0x80;
    let inside = next & 0xC0 == 0x80;
    let kept = if inside { (most.saturating_sub(3)..most).rev().find(begins).unwrap_or(most) } else { most };
    &name[..kept]
}

/// A file of a take, to be set aside.
struct Aside<'a> {
    file: &'a Listed,
    what: What,
    /// The digest of what was read of it, when it was.
    read: Option<&'a str>,
    /// A stop or a failure came since it was listed.
    again: bool,
}

impl Aside<'_> {
    /// Whether this name is one that [`aside`] gives it.
    fn is_named(&self, aside: &OsStr) -> bool {
        was(aside).is_some_and(|(what, name, whole)| {
            what == self.what && if whole { name == self.file.name } else { self.file.name.as_bytes().starts_with(name.as_bytes()) }
        })
    }
}

/// What a turn finds in the folder.
#[derive(Default)]
struct Listing {
    /// The files that are whole.
    whole: Vec<Found>,
    /// Those that wait, and why.
    waiting: Vec<(OsString, Why)>,
    /// What stands under names of the unit's own.
    strays: Vec<OsString>,
    /// What has a name that the pattern takes and is no file, by name.
    others: Vec<(OsString, Entry)>,
}

/// Why a turn leaves a file that the pattern takes where it is.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Why {
    NoReady,
    Changes,
    /// A ready file announces it, written at this time in seconds since 1970,
    /// and it is not there.
    Absent(u64),
}

/// Since when a file waits, and for how many turns.
struct Wait {
    since: Instant,
    turns: u32,
    said: bool,
}

struct Settings {
    folder: Box<dyn Folder>,
    /// The folder's path, as it is said and kept.
    path: String,
    /// What the names begin with that the unit gives.
    own: String,
    /// Whether the folder gives a file another time as it is renamed, once it
    /// was asked.
    renews: OnceLock<bool>,
    way: Way,
    pattern: String,
    ready: Option<Ready>,
    settle: Duration,
    /// The folder a published file is moved to; None: it is removed.
    after: Option<String>,
    failed: String,
    /// `SPLIT`: how a file is published in parts.
    split: Option<Split>,
}

impl Settings {
    fn of(config: &Config, running: &Arc<AtomicBool>, unit: &str, own: String) -> Result<Settings, String> {
        let (folder, path) = folder::of(config, running, unit)?;
        let (after, failed) = folders(&config.need("AFTER")?, &config.need("FAILED")?)?;
        let (ready, settle) = whole_when(config)?;
        let pattern = pattern_of(config)?;
        let way = Way::of(config)?;
        Ok(Settings {
            split: Split::of(config, way)?,
            folder,
            path,
            own,
            renews: OnceLock::new(),
            way,
            pattern,
            ready,
            settle: Duration::from_secs(settle.unwrap_or(SETTLE_SECS)),
            after,
            failed,
        })
    }

    /// Why no file can be moved to a folder that is there.
    fn cannot_move(&self) -> io::Result<()> {
        for name in self.after.iter().chain([&self.failed]) {
            match self.folder.apart(OsStr::new(name)) {
                Ok(false) => {}
                Ok(true) => return Err(io::Error::other(on_another_file_system(name))),
                Err(e) if is_away(&e) => return Err(self.unread(e)),
                Err(e) => return Err(because(format!("no file can be moved to {name:?}"), e)),
            }
        }
        Ok(())
    }

    fn unread(&self, e: io::Error) -> io::Error {
        because(format!("the folder {} cannot be read", self.path), e)
    }

    fn is_ready(&self, name: &str) -> bool {
        self.ready.as_ref().is_some_and(|ready| ready.is_one(name))
    }

    /// The names of the pattern's files, ready files left aside.
    fn takes(&self, name: &str) -> bool {
        matches(&self.pattern, name) && !self.is_ready(name) && !name.starts_with(OWN)
    }

    /// Whether the unit gave this name.
    fn is_own(&self, name: &OsStr) -> bool {
        name.as_bytes().starts_with(self.own.as_bytes())
    }

    /// The regular files the pattern takes, each with its ready file, the
    /// oldest written first, then by name. Beside them, what has names of the
    /// unit's own.
    fn listed(&self) -> Result<(Vec<Found>, Vec<OsString>), String> {
        self.looked().map(|listing| (listing.whole, listing.strays))
    }

    /// What the folder has, no file being asked yet whether it is whole: in
    /// `waiting`, the files that a ready file announces and that are not there,
    /// those the pattern takes, or whose ready file it takes, as the name of a
    /// file of a partner can have the form of a ready file.
    fn looked(&self) -> Result<Listing, String> {
        // with READY, each name of the folder, whatever it is and whether the
        // listing takes it: none of the announced ones is then looked at
        let names = RefCell::new(HashSet::new());
        let wanted = |name: &OsStr| {
            if self.ready.is_some() {
                names.borrow_mut().insert(name.to_os_string());
            }
            let said = name.to_string_lossy();
            self.takes(&said) || self.is_ready(&said) || self.is_own(name)
        };
        let listed = self.folder.list(&wanted).map_err(|e| self.unread(e).to_string())?;
        let names = names.into_inner();
        let (listed, not_files): (HashMap<OsString, Seen>, HashMap<OsString, Seen>) =
            listed.into_iter().partition(|(_, seen)| seen.entry == Entry::File);
        let folder_of_its_own = |name: &OsStr| name == self.failed.as_str() || self.after.as_deref().is_some_and(|after| name == after);
        let mut others: Vec<(OsString, Entry)> = not_files
            .into_iter()
            .filter(|(name, _)| self.takes(&name.to_string_lossy()) && !folder_of_its_own(name))
            .map(|(name, seen)| (name, seen.entry))
            .collect();
        others.sort_by(|a, b| a.0.cmp(&b.0));
        let strays = listed.keys().filter(|name| self.is_own(name)).cloned().collect();
        let file = |name: OsString| listed.get(&name).map(|seen| Listed { name, seen: *seen });
        let mut files: Vec<Found> = listed
            .keys()
            .filter(|name| self.takes(&name.to_string_lossy()))
            .filter_map(|name| {
                let ready = self.ready.as_ref().and_then(|ready| file(ready.of_file(name)));
                Some(Found { file: file(name.clone())?, ready })
            })
            .collect();
        files.sort_by(|a, b| (a.file.seen.modified, &a.file.name).cmp(&(b.file.seen.modified, &b.file.name)));
        let takes = |name: &OsStr| matches(&self.pattern, &name.to_string_lossy());
        let mut absent: Vec<(OsString, Why)> = listed
            .iter()
            .filter_map(|(ready, seen)| {
                let file = self.ready.as_ref()?.announces(ready)?;
                let asked = (takes(file) || takes(ready)) && !self.is_own(ready) && !file.as_bytes().starts_with(OWN.as_bytes());
                // `.` and `..` are in every folder and in no listing
                let there = || !one_name(file) || names.contains(file);
                let since = u64::try_from(seen.modified / 1_000_000_000).unwrap_or(0);
                (asked && !there()).then(|| (file.to_os_string(), Why::Absent(since)))
            })
            .collect();
        absent.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(Listing { whole: files, waiting: absent, strays, others })
    }

    /// What there is for a turn. Whole are the files with a ready file, or
    /// those that did not change for `SETTLE_SECS`, which `wait` lets pass
    /// (false: the unit is to stop).
    fn whole_files(&self, wait: impl FnOnce(Duration) -> bool) -> Result<Listing, String> {
        let Listing { whole: mut files, mut waiting, mut strays, others } = self.looked()?;
        let mut keep = |files: &mut Vec<Found>, why: Why, whole: &dyn Fn(&Found) -> bool| {
            files.retain(|found| {
                let whole = whole(found);
                if !whole {
                    waiting.push((found.file.name.clone(), why));
                }
                whole
            });
        };
        if self.ready.is_some() {
            keep(&mut files, Why::NoReady, &|found| found.ready.is_some());
        } else if !self.settle.is_zero() && !files.is_empty() {
            if !wait(self.settle) {
                return Ok(Listing::default());
            }
            let before: HashMap<OsString, Seen> = files.into_iter().map(|Found { file, .. }| (file.name, file.seen)).collect();
            (files, strays) = self.listed()?;
            keep(&mut files, Why::Changes, &|Found { file, .. }| before.get(&file.name).is_some_and(|seen| seen.same(&file.seen)));
        }
        Ok(Listing { whole: files, waiting, strays, others })
    }

    /// Count a turn for the files that wait, `waits` being what was counted
    /// before: a file that does not wait in this turn is forgotten. The lines
    /// to say of those that have now waited long enough, one for each reason.
    fn overdue(&self, waits: &mut HashMap<OsString, Wait>, waiting: &[(OsString, Why)], now: Instant) -> Vec<String> {
        let mut former = std::mem::take(waits);
        let mut due = Vec::new();
        for (name, why) in waiting {
            let mut wait = former.remove(name).unwrap_or(Wait { since: now, turns: 0, said: false });
            wait.turns = wait.turns.saturating_add(1);
            let waited = now.duration_since(wait.since);
            if !wait.said && wait.turns >= WAITS_TURNS && waited >= WAITS {
                wait.said = true;
                due.push((name, *why, waited));
            }
            waits.insert(name.clone(), wait);
        }
        let line = |why: Why| {
            // the time of a ready file is each file's own
            let files: Vec<_> = due.iter().filter(|(_, its, _)| std::mem::discriminant(its) == std::mem::discriminant(&why)).collect();
            let first = files.first()?.0;
            if let Why::Absent(_) = why {
                let ready = self.ready.as_ref()?;
                let announced: Vec<String> = files
                    .iter()
                    .filter_map(|(name, why, _)| match why {
                        Why::Absent(since) => Some(format!("{name:?} is announced by {:?} since {}", ready.of_file(name), iso8601_utc(*since))),
                        _ => None,
                    })
                    .take(2)
                    .collect();
                return Some(match files[..] {
                    [_] => format!("{}, and is not there", announced.join(", ")),
                    _ => format!("{} files are announced and are not there, as {}", files.len(), announced.join(", ")),
                });
            }
            let why = match &self.ready {
                Some(ready) if why == Why::NoReady => format!("its ready file {:?} is not there", ready.of_file(first)),
                _ => "it changes each time it is looked at".into(),
            };
            // what each of them has waited at least
            let minutes = files.iter().map(|(_, _, waited)| waited.as_secs() / 60).min()?;
            Some(match files[..] {
                [_] => format!("{first:?} has waited for {minutes} minutes: {why}"),
                _ => {
                    let names: Vec<String> = files.iter().take(2).map(|(name, ..)| format!("{name:?}")).collect();
                    format!("{} files have waited for {minutes} minutes, as {}: {why}", files.len(), names.join(", "))
                }
            })
        };
        [Why::NoReady, Why::Changes, Why::Absent(0)].into_iter().filter_map(line).collect()
    }

    /// Whether the file and its ready file can be put away, for what the folder
    /// says of it beforehand: one published and not moved holds back the next.
    fn movable(&self, found: &Found) -> io::Result<()> {
        for (what, file) in [("it", Some(&found.file)), ("its ready file", found.ready.as_ref())] {
            let Some(file) = file else { continue };
            if self.folder.owner_moves(&file.name).map_err(|e| because(format!("{what} cannot be looked at"), e))? {
                return Err(io::Error::other(format!(
                    "{what} belongs to another user, and the folder's sticky bit lets only its owner move it: it is not taken"
                )));
            }
        }
        Ok(())
    }

    /// What a file holds, when it stands as it was listed from its open to its
    /// last byte. None: something of it changed, and it is for a later turn.
    fn read(&self, file: &Listed) -> io::Result<Option<Vec<u8>>> {
        self.folder.read(&file.name, &file.seen)
    }

    /// Where a file goes: the folder of those that cannot be published when
    /// `why` says so, else where `AFTER` says. None: it is removed.
    fn goes_to(&self, why: Option<&str>) -> Option<&str> {
        if why.is_some() { Some(&self.failed) } else { self.after.as_deref() }
    }

    /// Put away the file of a take, its ready file first. What has one of the
    /// two names and is not what was listed is for a later turn: it came
    /// since. Done again after a stop or a failure, it ends what was begun
    /// (`again`).
    fn put_away(&self, take: &Take, again: bool, say: &dyn Fn(String)) -> Result<(), String> {
        let Take { found: Found { file, ready }, why, read } = take;
        // the ready file of a newer file stays with it
        let newer = again && ready.is_some() && file.seen.changed == 0 && self.newer(file, read.as_deref()).map_err(|e| format!("it cannot be put away: {e}"))?;
        if let Some(ready) = ready.as_ref().filter(|_| !newer) {
            let ready = Aside { file: ready, what: What::Ready, read: None, again };
            let removed = self.set_aside(&ready).and_then(|aside| match aside {
                // the one that was listed, or one that a newer one followed
                Some((aside, _)) => self.folder.remove(At::top(&aside)),
                None => Ok(()),
            });
            removed.map_err(|e| format!("its ready file cannot be removed: {e}"))?;
        }
        let its = Aside { file, what: What::File, read: read.as_deref(), again };
        let (aside, into) = match self.set_aside(&its) {
            Ok(Some((aside, true))) => (aside, self.goes_to(why.as_deref())),
            Ok(Some((aside, false))) => {
                say(format!(
                    "{:?} was written again while it was put away, and then once more: the first of these two goes to {:?}",
                    file.name, self.failed
                ));
                (aside, Some(self.failed.as_str()))
            }
            Ok(None) => return Ok(()),
            Err(e) => return Err(format!("it cannot be put away: {e}")),
        };
        let put = match into {
            Some(into) => self.move_into(&aside, &file.name, into),
            None => self.folder.remove(At::top(&aside)).map_err(|e| format!("it cannot be removed: {e}")),
        };
        put.map_err(|why| format!("{why}; it is {aside:?} until then"))
    }

    /// Whether what has the name of `file` and all that was seen of it holds
    /// another content than was `read`.
    fn newer(&self, file: &Listed, read: Option<&str>) -> io::Result<bool> {
        match self.folder.look(At::top(&file.name))? {
            Some(seen) if seen.same(&file.seen) => Ok(!self.holds(&file.name, &seen, read)?),
            _ => Ok(false),
        }
    }

    /// Take the name from a file that was listed: the name under which it
    /// stands then, and true. None: it is in the folder no more. What took its
    /// place before the rename has its name back; when that is taken again,
    /// it is what the first name says, and false.
    ///
    /// Each try gives a name that none gave before it. A server may do what a
    /// session asked of it long after that session was given up: its rename
    /// takes whatever has the file's name by then, and not to where this one
    /// puts the file.
    fn set_aside(&self, it: &Aside) -> io::Result<Option<(OsString, bool)>> {
        let (name, file) = (At::top(&it.file.name), &it.file.seen);
        // a server says no last change: after a stop, a file with the same
        // name, size and second may be another one
        let coarse = it.again && file.changed == 0;
        let there = match self.folder.look(name)? {
            Some(seen) if seen.untouched(file) && !coarse => true,
            // with another last change it has other rights, or it was written
            // again in place and given its time back; after a stop, somebody
            // may have put it back
            Some(seen) if seen.same(file) && (!it.again || coarse) => self.holds(name.1, &seen, it.read)?,
            _ => false,
        };
        if there {
            let aside = aside(&self.own, it.what, name.1);
            match nothing_there(self.folder.rename_and_look(name, At::top(&aside)))?.flatten() {
                Some(seen) if seen.same(file) || self.is_it(it, &aside, &seen)? => return Ok(Some((aside, true))),
                Some(_) => {
                    return match self.folder.rename_new(At::top(&aside), name) {
                        Ok(()) => Ok(None),
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(Some((aside, false))),
                        Err(e) => Err(e),
                    }
                }
                None => {}
            }
        }
        // an earlier request may have set it aside, and only now: its names are
        // listed after the look. And a folder that is away has no file, and
        // says nothing of it
        for (aside, seen) in self.folder.list(&|name| self.is_own(name) && it.is_named(name))? {
            if self.is_it(it, &aside, &seen)? {
                return Ok(Some((aside, true)));
            }
        }
        Ok(None)
    }

    /// Whether `it` is what stands `aside`, by what was read of it: a rename
    /// gives another number where a file is numbered by its name, and another
    /// time where it is copied.
    fn is_it(&self, it: &Aside, aside: &OsStr, seen: &Seen) -> io::Result<bool> {
        let file = &it.file.seen;
        Ok((seen.entry, seen.size) == (file.entry, file.size)
            && self.holds(aside, seen, it.read)?
            && (seen.alike(file) || self.renews()?))
    }

    /// Whether a file holds what was `read`. Of one that was not read, as it is
    /// too large, its size says all that matters.
    fn holds(&self, name: &OsStr, seen: &Seen, read: Option<&str>) -> io::Result<bool> {
        let Some(read) = read else { return Ok(true) };
        // by windows: a file that was cut may be larger than the memory has room for
        let (mut whole, mut from) = (parts::Whole::new(), 0);
        loop {
            let Some(window) = self.folder.read_range(name, seen, from, parts::WINDOW)? else { return Ok(false) };
            whole.update(&window);
            from += window.len() as u64;
            if window.is_empty() || from >= seen.size {
                return Ok(whole.digest() == read);
            }
        }
    }

    /// Whether the folder gives a file another time as it is renamed, as a
    /// server does that copies it. It is asked once, with a file of ours; one
    /// that takes none is not known to.
    fn renews(&self) -> io::Result<bool> {
        if let Some(renews) = self.renews.get() {
            return Ok(*renews);
        }
        let [one, other] = [(); 2].map(|()| OsString::from(format!("{}{:x}{TRY}", self.own, once())));
        match self.folder.write_own(&one, b"vejas") {
            Err(e) if !is_away(&e) => return Ok(false),
            written => written?,
        }
        let before = self.folder.look(At::top(&one))?;
        // a server says whole seconds
        let fine = before.is_some_and(|seen| seen.changed != 0);
        std::thread::sleep(Duration::from_millis(if fine { 50 } else { 1100 }));
        let after = self.folder.rename_and_look(At::top(&one), At::top(&other))?;
        self.folder.remove(At::top(&other))?;
        let renews = matches!((before, after), (Some(before), Some(after)) if before.modified != after.modified);
        Ok(*self.renews.get_or_init(|| renews))
    }

    /// Give their names back to the files that stand under names of the unit
    /// while none is being put away: a request of a session that was given up
    /// came late, and took what had the name by then. `say` has what a person
    /// is to know, and `log` what is over.
    fn give_back(&self, strays: &[OsString], say: &dyn Fn(String), log: &dyn Fn(String)) -> io::Result<()> {
        const LEFT: &str = "was set aside and left there, as when a server does late what a lost session asked";
        for aside in strays {
            let own = At::top(aside);
            let failed = |name: &OsStr| self.move_into(aside, name, &self.failed).map_err(io::Error::other);
            let done = match was(aside) {
                None if aside.as_bytes().ends_with(TRY.as_bytes()) => self.folder.remove(own),
                None => continue,
                Some((_, name, false)) => {
                    say(format!("a file whose name begins with {name:?} {LEFT}, and the rest of its name is not known: it goes to {:?}", self.failed));
                    failed(name)
                }
                Some((what, name, true)) => match self.folder.rename_new(own, At::top(name)) {
                    Ok(()) => {
                        log(format!("{name:?} {LEFT}: it has its name back"));
                        Ok(())
                    }
                    Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e),
                    // the newer one speaks for what has the file's name
                    Err(_) if what == What::Ready => self.folder.remove(own),
                    Err(_) => {
                        say(format!("{name:?} {LEFT}, and was written again since: the first of the two goes to {:?}", self.failed));
                        failed(name)
                    }
                },
            };
            match done {
                Err(e) if is_away(&e) => return Err(e),
                Err(e) if e.kind() != io::ErrorKind::NotFound => say(format!("{aside:?} {LEFT}, and cannot have its name back: {e}")),
                _ => {}
            }
        }
        Ok(())
    }

    /// Move `own` into a folder of this one, under `name`, or, when that is
    /// taken, under the name and the time in milliseconds.
    fn move_into(&self, own: &OsStr, name: &OsStr, into: &str) -> Result<(), String> {
        let cannot = |e: io::Error| {
            if e.raw_os_error() == Some(libc::EXDEV) {
                on_another_file_system(into)
            } else {
                format!("it cannot be moved to {into:?}: {e}")
            }
        };
        let into_name = OsStr::new(into);
        let (mut target, mut made) = (name.to_os_string(), false);
        let mut time = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis());
        loop {
            match self.folder.rename_new(At::top(own), At(Some(into_name), &target)) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    target = stamped(name, time);
                    time += 1;
                }
                // the folder is made by the first file that goes there
                Err(e) if e.kind() == io::ErrorKind::NotFound && !made => {
                    self.folder.make_folder(into_name).map_err(cannot)?;
                    made = true;
                }
                moved => return moved.map_err(cannot),
            }
        }
    }
}

/// `<name>.<time>`, the name cut when the two pass what a name may be.
fn stamped(name: &OsStr, time: u128) -> OsString {
    let time = format!(".{time}");
    let mut stamped = cut(name.as_bytes(), NAME_MAX - time.len()).to_vec();
    stamped.extend(time.into_bytes());
    OsString::from_vec(stamped)
}

/// A regular file, as a listing of its folder said it.
#[derive(Clone)]
struct Listed {
    name: OsString,
    seen: Seen,
}

impl Listed {
    /// Of its name, its time, its size and its last change: another one for a
    /// file put back by someone, the same for one read again after a stop.
    fn digest(&self) -> String {
        let Seen { modified, size, changed, .. } = self.seen;
        let mut said = self.name.as_bytes().to_vec();
        said.extend(format!("\0{modified}\0{size}\0{changed}").into_bytes());
        digest(&said)
    }

    /// The id of its message, whose content has the digest `read`: a folder may
    /// give two files of one name one size and one time, to the second.
    fn id(&self, place: &str, read: &str) -> String {
        let of = digest(format!("{}\0{read}", self.digest()).as_bytes());
        format!("file:{place}:{of}")
    }

    /// As it is kept among the offsets. A name that is not UTF-8 is the list
    /// of its bytes.
    fn kept(&self) -> Value {
        let name = self.name.to_str().map_or_else(|| json!(self.name.as_bytes()), Value::from);
        json!({"name": name, "modified": self.seen.modified, "size": self.seen.size, "changed": self.seen.changed})
    }

    fn of(kept: &Value) -> Option<Listed> {
        let name = match &kept["name"] {
            Value::String(name) => name.into(),
            bytes => OsString::from_vec(serde_json::from_value(bytes.clone()).ok()?),
        };
        let (modified, size, changed) = (kept["modified"].as_i64()?, kept["size"].as_u64()?, kept["changed"].as_i64()?);
        Some(Listed { name, seen: Seen { entry: Entry::File, size, modified, changed, ino: 0 } })
    }
}

/// A file that the pattern takes, and its ready file when it is there.
#[derive(Clone)]
struct Found {
    file: Listed,
    ready: Option<Listed>,
}

/// A file to put away: the bus has it, or it cannot be published, and why.
struct Take {
    found: Found,
    why: Option<String>,
    /// The digest of what was read of it, when it was.
    read: Option<String>,
}

/// 16 hex digits that no other instance draws.
fn own_mark() -> String {
    let drawn = ring::rand::generate::<[u8; 8]>(&ring::rand::SystemRandom::new());
    format!("{:016x}", drawn.map_or_else(|_| once(), |drawn| u64::from_be_bytes(drawn.expose())))
}

/// What a write over the record came to.
#[derive(PartialEq)]
enum Written {
    Done,
    /// Another instance wrote it since it was read.
    Another,
    /// The unit is to stop, and the bus has not taken it.
    Stopped,
}

/// What reading a file and publishing it came to.
#[derive(Debug, PartialEq)]
enum Taken {
    /// The bus has it.
    Stored,
    /// The bus had it: a message of the same id, in its duplicate window.
    Before,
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
    /// The offsets, whose `key` holds the take under way, or nothing.
    kept: Option<bus::Kv>,
    key: String,
    /// The last write of the key, as this instance read or made it: 0 when
    /// there is none.
    revision: u64,
    /// In each record that this instance writes, so that no other writes the
    /// same one.
    turn: String,
    /// This turn wrote the record.
    wrote: bool,
    /// Another instance wrote it since: the rest of the turn is its.
    replaced: bool,
    /// The record that the key holds has no take to end.
    over: bool,
    /// The parts of the take under way that the key says are on the bus.
    parted: Option<u64>,
    /// `parted` is what the record of an earlier turn said.
    recorded: bool,
    /// The files that wait in the turn under way.
    waiting: Vec<(OsString, Why)>,
    /// What the last listing had of names that the pattern takes and that are
    /// no files.
    left: Vec<(OsString, Entry)>,
    /// What was counted of them, which a restart begins anew.
    waits: HashMap<OsString, Wait>,
    /// How many turns ended on a file, as the folder was away by then.
    ended: HashMap<OsString, u32>,
}

impl<'a> Poll<'a> {
    fn open(ctx: &'a Ctx) -> Result<Poll<'a>, String> {
        Ok(Poll {
            ctx,
            js: ctx.jetstream()?,
            settings: Settings::of(&ctx.config, &ctx.running, &ctx.name, folder::own(ctx))?,
            subject: ctx.subject(&ctx.config.need("SUBJECT")?)?,
            kept: None,
            key: format!("file.{}", key_token(&ctx.place)),
            revision: 0,
            turn: own_mark(),
            wrote: false,
            replaced: false,
            over: false,
            parted: None,
            recorded: false,
            waiting: Vec::new(),
            left: Vec::new(),
            waits: HashMap::new(),
            ended: HashMap::new(),
        })
    }

    fn log(&self, line: String) {
        eprintln!("[{}] {line}", self.ctx.name);
    }

    fn failed(&self, why: String) {
        self.log(why.clone());
        self.ctx.failed(&self.subject, why);
    }

    fn store(&mut self) -> Result<&bus::Kv, String> {
        if self.kept.is_none() {
            self.kept = Some(open_offset_store(&self.js)?);
        }
        Ok(self.kept.as_ref().expect("opened above"))
    }

    /// Read a file and publish it. `read` is the digest of what was read, if
    /// it was.
    fn publish(&self, file: &Listed, read: &mut Option<String>) -> io::Result<Taken> {
        let Some(name) = file.name.to_str() else {
            return Ok(Taken::Cannot("its name is not UTF-8".into()));
        };
        // an id is as long as another
        let mut envelope = Envelope { id: Some(file.id(&self.ctx.place, "")), ..Envelope::default() };
        let room = self.js.room(&envelope);
        let too_large = |bytes: u64| Taken::Cannot(format!("more than a message of the bus takes: {bytes} bytes, {room} at most"));
        let too_large = |bytes: u64| match too_large(bytes) {
            Taken::Cannot(why) if parts::can_cut(self.settings.way) => Taken::Cannot(format!("{why}; SPLIT publishes such a file in parts")),
            other => other,
        };
        if file.seen.size > self.settings.way.most_bytes(room) {
            return Ok(too_large(file.seen.size));
        }
        let Some(bytes) = self.settings.read(file).map_err(|e| because("it cannot be read", e))? else {
            return Ok(Taken::Changed);
        };
        envelope.id = Some(file.id(&self.ctx.place, read.insert(digest(&bytes))));
        let body = match self.settings.way.body_of(&bytes) {
            Ok(body) => body,
            Err(why) => return Ok(Taken::Cannot(why)),
        };
        let message = folder::event(name, file.seen, &body);
        if !self.js.fits(message.len(), &envelope) {
            return Ok(too_large(message.len() as u64));
        }
        let pause = Duration::from_millis(500);
        Ok(match publish_waiting(self.ctx, &self.js, &self.subject, &message, &envelope, pause, false) {
            Through::Stored(stored) if stored.duplicate => Taken::Before,
            Through::Stored(_) => Taken::Stored,
            Through::Refused(why) => Taken::Cannot(format!("publish to {}: {why}", self.subject)),
            Through::Stopped(_) => Taken::Stopped,
        })
    }

    /// Write a take among the offsets, however long the bus is away: from
    /// here on the file is only put away, by this turn or by the next. False:
    /// the unit is to stop.
    fn mark(&mut self, take: &Take) -> bool {
        let record = self.record_of(&take.found, take.why.as_deref(), take.read.as_deref());
        self.write_record(&take.found.file.name, record)
    }

    fn record_of(&self, found: &Found, why: Option<&str>, read: Option<&str>) -> Value {
        let mut record = found.file.kept();
        record["folder"] = self.settings.path.as_str().into();
        record["ready"] = found.ready.as_ref().map(Listed::kept).into();
        record["why"] = why.into();
        record["read"] = read.into();
        record["turn"] = self.turn.as_str().into();
        record
    }

    /// Write the record of the take under way. False: the turn is to end, as
    /// the unit is to stop or another instance takes the files.
    fn write_record(&mut self, name: &OsStr, record: Value) -> bool {
        match self.write(&record.to_string(), &format!("that {name:?} is taken")) {
            Written::Done => {
                self.over = false;
                true
            }
            Written::Another => {
                self.leave();
                false
            }
            Written::Stopped => false,
        }
    }

    /// Before a file is published or given its name back, write over the
    /// record that was read: from here on, an instance that read it before
    /// writes nothing.
    fn claim(&mut self) -> Written {
        let written = self.write(&json!({"turn": self.turn}).to_string(), "that a turn takes the files");
        if written == Written::Done {
            self.over = true;
        }
        written
    }

    /// Write `record` over the one that was read or written last, and over no
    /// other, however long the bus is away. `what` says what is not written.
    fn write(&mut self, record: &str, what: &str) -> Written {
        let (key, expected) = (self.key.clone(), self.revision);
        let (mut pause, mut waits) = (Duration::from_millis(500), false);
        let written = loop {
            let why = match self.store().and_then(|kept| kept.update(&key, record, expected)) {
                Ok(revision) => {
                    self.revision = revision;
                    break Written::Done;
                }
                Err(why) => why,
            };
            // what the bus holds says what became of it: a write whose answer
            // was lost may have been made
            if let Ok(last) = self.store().and_then(|kept| kept.last(&key)) {
                let revision = last.as_ref().map_or(0, |last| last.revision);
                if revision != expected {
                    if last.and_then(|last| last.value).is_some_and(|value| value == record.as_bytes()) {
                        self.revision = revision;
                        break Written::Done;
                    }
                    break Written::Another;
                }
            }
            if !std::mem::replace(&mut waits, true) {
                let why = format!("{what} cannot be written: {why}; it is tried again until the bus takes it");
                eprintln!("[{}] {why}", self.ctx.name);
                self.ctx.host.trouble(&self.ctx.name, "take", Some(&why));
            }
            if !self.ctx.pause(pause) {
                return Written::Stopped;
            }
            pause = (pause * 2).min(Duration::from_secs(30));
        };
        if waits {
            self.ctx.host.trouble(&self.ctx.name, "take", None);
        }
        self.wrote |= written == Written::Done;
        written
    }

    /// Another instance wrote the record: nothing more is published, moved or
    /// said to have failed in this turn.
    fn leave(&mut self) {
        (self.replaced, self.over) = (true, false);
        self.log("another instance takes the files of this folder now: this one leaves the rest of its turn".into());
    }

    /// Whether what this turn has to say of a file is still its to say: a turn
    /// that wrote the record looks whether it was written since. A bus that
    /// does not answer leaves it said.
    fn still_mine(&mut self) -> bool {
        if self.replaced || !self.wrote {
            return !self.replaced;
        }
        let key = self.key.clone();
        match self.store().and_then(|kept| kept.last(&key)) {
            Ok(last) if last.as_ref().map_or(0, |last| last.revision) != self.revision => {
                self.leave();
                false
            }
            _ => true,
        }
    }

    /// Delete the record, whose takes are all put away.
    fn forget(&mut self) {
        let (key, expected) = (self.key.clone(), self.revision);
        let Err(why) = self.store().and_then(|kept| kept.delete_answered(&key, expected).map_err(|unwritten| unwritten.error)) else {
            // what the key holds now is this instance's own doing
            (self.over, self.wrote) = (false, false);
            return;
        };
        match self.store().and_then(|kept| kept.last(&key)) {
            // its answer alone was lost
            Ok(None) => (self.over, self.wrote) = (false, false),
            Ok(Some(last)) if last.value.is_none() => (self.over, self.wrote) = (false, false),
            Ok(Some(last)) if last.revision != expected => self.leave(),
            _ => self.failed(format!("that every file taken is put away cannot be written: {why}")),
        }
    }

    /// Put away the file of a take. An error: it is not, and no other file is
    /// taken before it is, as the key has room for one take.
    fn put_away(&mut self, take: &Take, again: bool) -> Result<(), String> {
        self.settings.put_away(take, again, &|why| self.failed(why)).map_err(|stays| match &take.why {
            None => format!("{:?} is published, and {stays}. The other files wait until it can", take.found.file.name),
            Some(why) => format!("{:?} cannot be published ({why}), and {stays}. The other files wait until it can", take.found.file.name),
        })?;
        self.over = true;
        Ok(())
    }

    /// End the take that the key holds, which a stop or a failure left.
    fn finish(&mut self) -> Result<(), String> {
        self.parted = None;
        let key = self.key.clone();
        let cannot = |why: String| format!("which file was taken last cannot be read: {why}");
        let last = self.store().map_err(cannot)?.last(&key).map_err(cannot)?;
        self.revision = last.as_ref().map_or(0, |last| last.revision);
        let Some(mut record) = last.and_then(|last| last.value).and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok()) else { return Ok(()) };
        let Some(file) = Listed::of(&record) else { return Ok(()) };
        // it is this instance's from here on: the one that took the file
        // writes nothing more
        record["turn"] = self.turn.as_str().into();
        if !self.write_record(&file.name, record.clone()) {
            return Ok(());
        }
        let former = record["folder"].as_str().unwrap_or_default();
        let at = Stored::of(&record["at"]);
        if !self.settings.folder.is_at(former).map_err(|e| self.settings.unread(e).to_string())? {
            let published = at.as_ref().map_or_else(String::new, |at| format!(". The bus has at least {} of it", parts::published(at.part)));
            self.failed(format!(
                "{name:?} of the folder {former:?} was taken, and whether it was put away is not known: the unit reads {} now. \
                 If it was not, it is still {name:?} in the former folder, or has a name there that begins with {:?}{published}",
                self.settings.path,
                self.settings.own,
                name = file.name
            ));
            self.over = true;
            return Ok(());
        }
        let found = Found { file, ready: Listed::of(&record["ready"]) };
        let text = |field: &str| record[field].as_str().map(String::from);
        if let Some(at) = at {
            return self.go_on(found, at, text("read").unwrap_or_default());
        }
        let take = Take { found, why: text("why"), read: text("read") };
        self.put_away(&take, true)?;
        self.log(format!("{:?} was taken before, and is put away now", take.found.file.name));
        Ok(())
    }

    /// Take one file. An error ends the turn; Ok(false) when the unit is to
    /// stop, or another instance takes the files.
    fn take(&mut self, found: Found) -> Result<bool, String> {
        let name = &found.file.name;
        let mut read = None;
        self.parted = None;
        let published = self.settings.movable(&found).and_then(|()| match self.settings.split {
            Some(split) => self.publish_parts(&found, found.file.seen, split, None, &mut read),
            None => self.publish(&found.file, &mut read),
        });
        // what follows says or does something of the file, which may be in
        // another instance's hands by now
        if !matches!(published, Ok(Taken::Stored | Taken::Before | Taken::Stopped)) && !self.still_mine() {
            return Ok(false);
        }
        let why = match published {
            Ok(Taken::Stored) => None,
            Ok(Taken::Before) => {
                eprintln!(
                    "[{}] {name:?} is on the bus already, published a moment ago with this time, this size and this content: it is not published twice",
                    self.ctx.name
                );
                None
            }
            Ok(Taken::Cannot(why)) => {
                let why = self.with_parts(why);
                self.failed(format!("{name:?} goes to {:?}: {why}", self.settings.failed));
                Some(why)
            }
            // its last change alone is another: the take goes on as after a
            // stop, from its record
            Ok(Taken::Changed) if self.parted.is_some() && self.rights_alone(name, &found.file.seen).map_err(|e| format!("{name:?}: {e}. The other files wait until it can"))? => {
                self.finish()?;
                return Ok(self.ctx.alive() && !self.replaced);
            }
            // parts of it are on the bus: it is another file from here on
            Ok(Taken::Changed) if self.parted.is_some() => {
                self.lost_in(name)?;
                return Ok(!self.replaced);
            }
            Ok(Taken::Changed) => {
                self.waiting.push((found.file.name, Why::Changes));
                return Ok(true);
            }
            Ok(Taken::Stopped) => return Ok(false),
            // the others would say the same, each in its turn
            Err(e) if is_away(&e) => {
                let turns = self.ended.entry(name.clone()).or_default();
                *turns = turns.saturating_add(1);
                let last = if *turns < ENDED_TURNS { "" } else { ". Several turns ended on this file: the others go first until it is taken" };
                return Err(format!("{name:?}: {e}{last}"));
            }
            // the key holds this take: no other one begins before it ends
            Err(e) if self.parted.is_some() => return Err(format!("{name:?}: {e}. The other files wait until it can")),
            Err(e) => {
                // this one alone: the others may be taken
                self.failed(format!("{name:?}: {e}"));
                return Ok(true);
            }
        };
        let take = Take { found, why, read };
        if !self.mark(&take) {
            return Ok(false);
        }
        self.put_away(&take, false)?;
        Ok(true)
    }

    /// Look at the folder once before the turns: an error is one of the
    /// manifest. A folder that is away may come back: its turns say so, and
    /// the first one waits for `pause`, as a server may count the logins that
    /// it refuses. False when the unit is to stop.
    fn starts(&self, pause: Duration) -> Result<bool, String> {
        match self.settings.cannot_move() {
            Ok(()) => {
                self.settings.folder.rest();
                Ok(true)
            }
            Err(e) if is_away(&e) => {
                self.failed(e.to_string());
                Ok(self.ctx.pause(pause))
            }
            Err(e) => Err(e.to_string()),
        }
    }

    /// One turn. False when the unit is to stop.
    fn turn(&mut self) -> bool {
        // what the turn before wrote, lost, listed or had to remove says
        // nothing of this one: a take that it left is put away again, and the
        // record removed then
        (self.wrote, self.replaced, self.over) = (false, false, false);
        self.waiting.clear();
        let goes_on = self.take_all().unwrap_or_else(|why| {
            if !self.still_mine() {
            } else if self.ctx.alive() {
                self.failed(why);
            } else {
                // what a stop cut short is no failure, and is done by the next start
                eprintln!("[{}] {why}", self.ctx.name);
            }
            self.ctx.alive()
        });
        // a file put back from here on is a new one
        if self.over {
            self.forget();
        }
        self.settings.folder.rest();
        goes_on
    }

    fn take_all(&mut self) -> Result<bool, String> {
        self.settings.cannot_move().map_err(|e| e.to_string())?;
        let ctx = self.ctx;
        let Listing { mut whole, waiting, strays, others } = loop {
            (self.wrote, self.replaced) = (false, false);
            self.finish()?;
            if !ctx.alive() || self.replaced {
                return Ok(ctx.alive());
            }
            let listing = self.settings.whole_files(|settle| ctx.pause(settle))?;
            if listing.whole.is_empty() && listing.strays.is_empty() {
                break listing;
            }
            match self.claim() {
                Written::Done => break listing,
                // what was listed may be another instance's by now
                Written::Another => {}
                Written::Stopped => return Ok(false),
            }
        };
        self.waiting = waiting;
        if let Some(line) = newly_left(&mut self.left, others) {
            self.log(line);
        }
        self.settings.give_back(&strays, &|why| self.failed(why), &|line| self.log(line)).map_err(|e| self.settings.unread(e).to_string())?;
        self.ended.retain(|name, _| whole.iter().any(|found| found.file.name == *name));
        whole.sort_by_key(|found| self.ended.get(&found.file.name).is_some_and(|turns| *turns >= ENDED_TURNS));
        for found in whole {
            if !self.ctx.alive() || !self.take(found)? {
                return Ok(self.ctx.alive());
            }
        }
        // a turn that the unit's stop cut says nothing and counts nothing
        if !self.ctx.alive() {
            return Ok(false);
        }
        for line in self.settings.overdue(&mut self.waits, &self.waiting, Instant::now()) {
            self.failed(line);
        }
        Ok(true)
    }
}

/// The line to say of what the pattern takes and is no file, when `now` is not
/// what was `said` last: five names at most.
fn newly_left(said: &mut Vec<(OsString, Entry)>, now: Vec<(OsString, Entry)>) -> Option<String> {
    if *said == now {
        return None;
    }
    *said = now;
    if said.is_empty() {
        return None;
    }
    let names: Vec<String> = said
        .iter()
        .take(5)
        .map(|(name, entry)| {
            let kind = match entry {
                Entry::Folder => "a folder",
                Entry::Link => "a link",
                Entry::Pipe => "a pipe",
                // no file is listed here
                Entry::File | Entry::Other => "a socket or a device",
            };
            format!("{name:?} ({kind})")
        })
        .collect();
    let mut names = names.join(", ");
    if said.len() > 5 {
        names = format!("{names} and {} more", said.len() - 5);
    }
    Some(match said.len() {
        1 => format!("1 name that PATTERN takes is not a file, and is left: {names}"),
        n => format!("{n} names that PATTERN takes are not files, and are left: {names}"),
    })
}

/// What is said of the files that a turn leaves: three names at most.
fn files_left(names: &[String]) -> String {
    let (files, wait) = if names.len() == 1 { ("file", "is not whole and waits") } else { ("files", "are not whole and wait") };
    let more = match names.len() {
        0..=3 => String::new(),
        n => format!(" and {} more", n - 3),
    };
    format!("{} {files} {wait}: {}{more}", names.len(), names[..names.len().min(3)].join(", "))
}

impl Settings {
    /// What the test of the connector says of the folder.
    fn tested(&self) -> Result<String, String> {
        let Listing { whole: files, others, .. } = self.looked()?;
        let first: Vec<String> = files.iter().take(3).map(|found| format!("{:?}", found.file.name)).collect();
        let mut said = format!("{} files of the folder match {:?}", files.len(), self.pattern);
        if !first.is_empty() {
            said = format!("{said}: {}", first.join(", "));
        }
        match others.len() {
            0 => {}
            1 => said = format!("{said} · 1 name that it takes is not a file"),
            n => said = format!("{said} · {n} names that it takes are not files"),
        }
        writable(self.folder.as_ref())?;
        self.cannot_move().map_err(|e| e.to_string())?;
        Ok(format!("{said} · the folder can be written"))
    }
}

impl Driver for FilePoll {
    fn kind(&self) -> &'static str {
        "source:poll"
    }
    fn about(&self) -> &'static str {
        "Takes the files of a folder every INTERVAL_SECS, or at the times of CRON, publishes each once as {name, size, modified, body}, and moves or removes it. A file is taken once it is whole; one that cannot be published goes to the FAILED folder; a link is not followed."
    }
    fn settings(&self) -> &'static [Setting] {
        &FILE_POLL
    }
    fn probe(&self, ctx: &Ctx) -> Result<String, String> {
        sftp::compared(&ctx.config)?;
        let settings = Settings::of(&ctx.config, &ctx.running, &ctx.name, folder::own(ctx))?;
        if !folder::of_this_machine(&ctx.config) {
            return settings.tested();
        }
        let path = settings.path.clone();
        silent::answered(&ctx.name, &path, silent::TEST_BOUND, move || settings.tested())
    }
    fn run(&self, ctx: &Ctx) -> Result<(), String> {
        let beat = schedule::beat(ctx, 60, Missed::Once)?;
        let soon = match beat {
            Beat::Every(secs) => secs.min(60),
            Beat::At(..) => 60,
        };
        let mut poll = Poll::open(ctx)?;
        if !poll.starts(Duration::from_secs(soon))? {
            return Ok(());
        }
        let Settings { path, pattern, .. } = &poll.settings;
        let js = poll.js.clone();
        let words = beat.words();
        let mut schedule = Schedule::open(ctx, &js, beat, First::AtOnce);
        eprintln!("[{}] taking {pattern:?} of {path} {words} -> {}{}", ctx.name, poll.subject, schedule.ahead());
        while let Some(due) = schedule.wait() {
            if !poll.turn() {
                break;
            }
            // a file that is not there is nothing that a turn left: it holds no
            // calendar back
            let left = poll.waiting.iter().filter(|(_, why)| !matches!(why, Why::Absent(_)));
            let names: Vec<String> = left.map(|(name, _)| format!("{name:?}")).collect();
            schedule.polled(due, (!names.is_empty()).then(|| files_left(&names)));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::io::Write;
    use std::path::PathBuf;
    use std::process::Child;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use vejas_connector::{Host, HopEvent};

    use super::*;

    #[test]
    fn what_a_turn_of_a_calendar_leaves_is_named_three_at_most() {
        let names: Vec<String> = ["a", "b", "c", "d", "e"].iter().map(|n| format!("{n:?}")).collect();
        assert_eq!(files_left(&names[..1]), "1 file is not whole and waits: \"a\"");
        assert_eq!(files_left(&names), "5 files are not whole and wait: \"a\", \"b\", \"c\" and 2 more");
    }
    use crate::connectors::folder::tests::{changed, on_each_kind, runs, Kind, Meddled, Temp, OTHER_OVER, RIGHTS, SAME_OVER};
    use crate::flows::hold::tests::{nats_server, nats_server_at};

    on_each_kind!(on_kinds:
        the_regular_files_are_taken_the_oldest_first,
        a_name_that_cannot_be_looked_at_fails_the_listing,
        a_file_is_taken_once_it_is_whole,
        a_ready_file_says_that_its_file_is_whole,
        a_file_is_moved_or_removed_and_takes_no_name_that_is_there,
        what_is_no_folder_takes_no_file,
        a_put_away_that_is_stopped_is_ended_by_the_next_turn,
        a_file_that_takes_the_name_while_the_former_is_put_away_stays,
        a_ready_file_that_came_since_is_that_of_the_next_file,
        a_file_that_is_another_one_is_not_touched,
        a_folder_that_is_away_says_nothing_of_its_files,
        what_was_set_aside_late_has_its_name_back,
        a_folder_says_once_whether_it_gives_new_times,
        the_test_says_what_the_pattern_takes_and_that_the_folder_can_be_written,
        what_the_pattern_takes_and_is_no_file_is_said,
    );
    on_each_kind!(live on_kinds_with_a_bus:
        a_file_is_published_once_and_again_when_someone_puts_it_back,
        a_stop_at_any_step_of_a_take_loses_nothing,
        a_stop_before_a_take_is_written_sends_the_file_again_under_one_id,
        a_file_written_again_while_the_bus_is_away_is_taken_next,
        a_file_that_cannot_be_put_away_is_not_sent_again_and_holds_back_the_next,
        a_file_that_only_its_owner_moves_is_not_taken_and_the_others_are,
        a_take_of_another_folder_is_told_once,
        a_take_is_ended_in_its_folder_however_the_url_writes_it,
        a_file_waits_in_the_folder_while_the_bus_is_away,
        a_file_put_back_as_it_was_seen_but_with_another_content_is_taken,
        a_rename_done_late_at_any_step_loses_no_file,
        what_a_take_did_not_read_is_not_put_away_for_it,
        a_file_that_waits_is_said_among_the_errors_of_its_unit,
        a_file_that_cannot_be_published_goes_to_failed,
    );

    /// What the names begin with that the unit of these tests gives.
    const OURS: &str = ".vejas-0123abcd-";

    fn checked(folder: &Temp, more: Value) -> Result<Settings, String> {
        Settings::of(&config("file-poll", folder, more), &runs(), "connector:files", OURS.into())
    }

    fn settings(folder: &Temp, more: Value) -> Settings {
        let settings = checked(folder, more).unwrap();
        if folder.1 == Kind::Copies {
            settings.renews.set(true).unwrap();
        }
        settings
    }

    impl Settings {
        fn files(&self) -> Result<Vec<Found>, String> {
            self.listed().map(|(files, _)| files)
        }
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
        files.iter().map(|found| found.file.name.to_str().unwrap()).collect()
    }

    /// Say when a file was last written.
    pub(super) fn written_at(folder: &Temp, name: &str, secs: u64) {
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

    fn the_regular_files_are_taken_the_oldest_first(on: Kind) {
        let (folder, outside) = (Temp::on(on), Temp::on(on));
        for (name, at) in [("b", 100), ("a", 200), ("c", 100), (".x.part", 1), ("d.txt", 300)] {
            folder.write(name, name);
            written_at(&folder, name, at);
        }
        std::fs::create_dir(folder.0.join("sub")).unwrap();
        outside.write("secret", "secret");
        std::os::unix::fs::symlink(outside.0.join("secret"), folder.0.join("link")).unwrap();
        assert_eq!(names(&settings(&folder, json!({})).files().unwrap()), ["b", "c", "a", "d.txt"]);
        assert_eq!(names(&settings(&folder, json!({"PATTERN": "*.txt"})).files().unwrap()), ["d.txt"]);
        let gone = settings(&folder, json!({"URL": on.url("/vejas-no-such-folder")}));
        assert!(gone.files().map(drop).unwrap_err().contains("/vejas-no-such-folder cannot be read"));
        // the files the two drivers make for themselves are nobody's
        folder.write(".vejas-0123456789abcdef.part", "half");
        assert_eq!(names(&settings(&folder, json!({"PATTERN": ".*"})).files().unwrap()), [".x.part"]);
    }

    #[test]
    fn a_setting_that_takes_nothing_or_does_nothing_is_refused() {
        let folder = Temp::new();
        let refused = |more: Value| checked(&folder, more).err().unwrap_or_default();
        for pattern in ["", "sub/*.csv", "/"] {
            let says = format!("PATTERN is what the names of the files look like, as \"*.csv\", with no folder in it: {pattern:?} takes none");
            assert_eq!(refused(json!({"PATTERN": pattern})), says);
        }
        // the default written out is written
        for secs in [0, 10, 30] {
            let says = "READY says when a file is whole, and SETTLE_SECS has no effect then: write one of the two";
            assert_eq!(refused(json!({"READY": "{name}.ok", "SETTLE_SECS": secs})), says);
        }
        let settle = |more: Value| settings(&folder, more).settle.as_secs();
        assert_eq!((settle(json!({})), settle(json!({"SETTLE_SECS": 3, "READY": ""}))), (10, 3));
        assert!(settings(&folder, json!({"READY": "{name}.ok"})).ready.is_some());
    }

    fn a_name_that_cannot_be_looked_at_fails_the_listing(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a", "a");
        folder.rights(0o400);
        let listed = settings(&folder, json!({})).files().map(|files| files.len());
        let entered = std::fs::metadata(folder.0.join("a")).is_ok();
        folder.rights(0o700);
        if entered {
            eprintln!("skipped: this user enters every folder");
            return;
        }
        let why = listed.unwrap_err();
        // OpenSSH's server leaves out a name that it cannot look at
        let of = if on == Kind::OpenSsh { "no name of it can be looked at" } else { "\"a\"" };
        assert!(why.contains(&format!("cannot be read: {of}: Permission denied")), "{why}");
    }

    fn a_file_is_taken_once_it_is_whole(on: Kind) {
        let folder = Temp::on(on);
        folder.write("done-writing", "1");
        folder.write("still-writing", "1");
        let settle = settings(&folder, json!({"SETTLE_SECS": 5}));
        let Listing { whole: files, mut waiting, .. } = settle
            .whole_files(|waited| {
                assert_eq!(waited, Duration::from_secs(5));
                let mut file = std::fs::OpenOptions::new().append(true).open(folder.0.join("still-writing")).unwrap();
                file.write_all(b"2").unwrap();
                folder.write("late", "1");
                true
            })
            .unwrap();
        assert_eq!(names(&files), ["done-writing"]);
        // the one written to and the one that came since wait
        waiting.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(waiting, [("late".into(), Why::Changes), ("still-writing".into(), Why::Changes)]);
        // the time alone says that it was written to
        let files = settle.whole_files(|_| { written_at(&folder, "done-writing", 7); true }).unwrap().whole;
        assert!(!names(&files).contains(&"done-writing"), "{:?}", names(&files));
        // another file of the same size and the same time has its own wait,
        // where a file has a number
        let files = settle.whole_files(|_| { folder.again("late", "2", false); true }).unwrap().whole;
        let mut whole = names(&files);
        whole.sort();
        assert_eq!(whole, if on == Kind::Here { &["done-writing", "still-writing"][..] } else { &["done-writing", "late", "still-writing"] });
        let none = settle.whole_files(|_| false).unwrap();
        assert!(none.whole.is_empty() && none.waiting.is_empty());
        let at_once = settings(&folder, json!({"SETTLE_SECS": 0}));
        assert_eq!(at_once.whole_files(|_| panic!("no wait")).unwrap().whole.len(), 3);
    }

    fn a_ready_file_says_that_its_file_is_whole(on: Kind) {
        let folder = Temp::on(on);
        for name in ["a", "b", "a.done", "c.done", "c.done.done", ".done"] {
            folder.write(name, "x");
        }
        let ready = settings(&folder, json!({"READY": "{name}.done", "PATTERN": "*"}));
        // a name of that form is never a file, whatever else is there
        written_at(&folder, "c.done", 60);
        let Listing { whole: files, mut waiting, .. } = ready.whole_files(|_| panic!("no wait")).unwrap();
        assert_eq!(names(&files), ["a"]);
        waiting.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(waiting, [("b".into(), Why::NoReady), ("c".into(), Why::Absent(60))]);
        assert_eq!(files[0].ready.as_ref().unwrap().name, "a.done");
        assert!(Ready::of("ok-{name}").is_ok());
        for written in ["{name}", "done", "{name}.{name}", "x/{name}"] {
            assert!(Ready::of(written).unwrap_err().contains("{name}"), "{written}");
        }
    }

    fn waiting(why: Why, names: &[&str]) -> Vec<(OsString, Why)> {
        names.iter().map(|name| (name.into(), why)).collect()
    }

    #[test]
    fn a_file_that_has_waited_long_is_said_once() {
        let folder = Temp::new();
        let settings = settings(&folder, json!({"READY": "{name}.ok"}));
        let (start, minutes) = (Instant::now(), |n: u64| Duration::from_secs(60 * n));
        let (mut waits, a) = (HashMap::new(), waiting(Why::NoReady, &["a"]));
        let mut turn = |files: &[(OsString, Why)], at: Duration| settings.overdue(&mut waits, files, start + at);
        let line = |minutes: u64| vec![format!("\"a\" has waited for {minutes} minutes: its ready file \"a.ok\" is not there")];
        let nothing = Vec::<String>::new();
        // ten minutes, and two turns
        assert_eq!(turn(&a, minutes(0)), nothing);
        assert_eq!(turn(&a, minutes(10)), nothing);
        assert_eq!(turn(&a, minutes(10)), line(10));
        assert_eq!(turn(&a, minutes(30)), nothing);
        // it left or was taken, and one of its name is there again
        assert_eq!(turn(&[], minutes(31)), nothing);
        assert_eq!(turn(&a, minutes(32)), nothing);
        assert_eq!(turn(&a, minutes(33)), nothing);
        // three turns, and not yet ten minutes
        assert_eq!(turn(&a, minutes(42) - Duration::from_secs(1)), nothing);
        // the time said is what it has waited
        assert_eq!(turn(&a, minutes(57)), line(25));
    }

    #[test]
    fn many_files_that_wait_make_one_line_for_each_reason() {
        let folder = Temp::new();
        let settings = settings(&folder, json!({"READY": "ok-{name}"}));
        let (start, later) = (Instant::now(), Duration::from_secs(660));
        let mut waits = HashMap::new();
        let mut files = waiting(Why::NoReady, &["b"]);
        assert!(settings.overdue(&mut waits, &files, start).is_empty());
        files.extend(waiting(Why::NoReady, &["a", "c"]));
        files.extend(waiting(Why::Changes, &["d"]));
        assert!(settings.overdue(&mut waits, &files, start + Duration::from_secs(60)).is_empty());
        assert!(settings.overdue(&mut waits, &files[1..], start + later).is_empty());
        // `b` was away for a turn, and the others have their three
        assert_eq!(
            settings.overdue(&mut waits, &files, start + later),
            [
                "2 files have waited for 10 minutes, as \"a\", \"c\": its ready file \"ok-a\" is not there",
                "\"d\" has waited for 10 minutes: it changes each time it is looked at",
            ]
        );
        let mut waits = HashMap::new();
        let files = waiting(Why::Changes, &["a", "b", "c"]);
        // `a` has waited longer than the others: the time said is true of all
        let after = |secs: u64| start + Duration::from_secs(secs);
        assert!(settings.overdue(&mut waits, &files[..1], start).is_empty());
        assert!(settings.overdue(&mut waits, &files, after(60)).is_empty());
        assert!(settings.overdue(&mut waits, &files, after(120)).is_empty());
        assert_eq!(
            settings.overdue(&mut waits, &files, after(960)),
            ["3 files have waited for 15 minutes, as \"a\", \"b\": it changes each time it is looked at"]
        );
    }

    /// Put away the file `a` as it is listed now, and all that is said.
    fn put_away(settings: &Settings, why: Option<&str>) -> (Result<(), String>, Vec<String>) {
        let found = settings.files().unwrap().into_iter().find(|found| found.file.name == "a").unwrap();
        end(settings, &Take { found, why: why.map(String::from), read: None }, false)
    }

    fn end(settings: &Settings, take: &Take, again: bool) -> (Result<(), String>, Vec<String>) {
        let said = std::cell::RefCell::new(Vec::new());
        let ended = settings.put_away(take, again, &|why| said.borrow_mut().push(why));
        (ended, said.into_inner())
    }

    fn a_file_is_moved_or_removed_and_takes_no_name_that_is_there(on: Kind) {
        let folder = Temp::on(on);
        let done = settings(&folder, json!({}));
        for content in ["1", "2", "3"] {
            folder.write("a", content);
            assert_eq!(put_away(&done, None), (Ok(()), vec![]));
        }
        assert_eq!(folder.names(), ["done"]);
        let moved = folder.all();
        assert!(moved.len() == 3 && moved[0] == "done/a=1", "{moved:?}");
        for (at, name) in moved.iter().enumerate().skip(1) {
            let (time, content) = name.strip_prefix("done/a.").and_then(|name| name.split_once('=')).unwrap();
            assert!(time.parse::<u64>().is_ok() && content == ["1", "2", "3"][at], "{moved:?}");
        }
        folder.write("a", "4");
        assert_eq!(put_away(&done, Some("no utf-8")), (Ok(()), vec![]));
        assert_eq!(folder.names(), ["done", "failed"]);
        folder.write("a", "5");
        assert_eq!(put_away(&settings(&folder, json!({"AFTER": "delete"})), None), (Ok(()), vec![]));
        let all = folder.all();
        assert_eq!((all.len(), all[3].as_str()), (4, "failed/a=4"));
        let long = "é".repeat(127);
        let cut = stamped(OsStr::new(&long), 1_798_798_500_123);
        assert!(cut.len() <= 255 && cut.to_str().unwrap().ends_with(".1798798500123"), "{cut:?}");
        for (setting, value) in [
            ("AFTER", "a/b"), ("AFTER", ".."), ("FAILED", "/tmp"), ("FAILED", ""),
            ("AFTER", "keep"), ("FAILED", "delete"), ("AFTER", "failed"),
        ] {
            let why = checked(&folder, json!({ setting: value })).map(drop).unwrap_err();
            assert!(why.starts_with(setting), "{why}");
        }
    }

    fn what_is_no_folder_takes_no_file(on: Kind) {
        let folder = Temp::on(on);
        folder.write("failed", "a file");
        let why = settings(&folder, json!({})).cannot_move().unwrap_err().to_string();
        assert!(why.starts_with("no file can be moved to \"failed\": \"failed\" is no folder"), "{why}");
        std::fs::remove_file(folder.0.join("failed")).unwrap();
        settings(&folder, json!({})).cannot_move().unwrap();
    }

    /// A take as the next turn reads it among the offsets.
    fn recorded(take: &Take) -> Take {
        let read = |listed: &Listed| Listed::of(&listed.kept()).unwrap();
        let Found { file, ready } = &take.found;
        Take { found: Found { file: read(file), ready: ready.as_ref().map(read) }, why: take.why.clone(), read: take.read.clone() }
    }

    /// What a partner does between two steps of a put-away, each once: before
    /// the operation on that name.
    type Partner = (&'static str, &'static str, fn(&Temp));

    /// Play one put-away of `a` with what `partner` does, stopped before its
    /// operation number `stop`, then ended by the next turn, which gives back
    /// what it finds set aside: whether the stop came, the partner's acts that
    /// did, and all that was said.
    fn played(folder: &Arc<Temp>, more: &Value, partner: &[Partner], stop: usize) -> (bool, Vec<bool>, Vec<String>) {
        let acts: Arc<Vec<(Partner, AtomicBool)>> = Arc::new(partner.iter().map(|act| (*act, AtomicBool::new(false))).collect());
        let operations = Arc::new(AtomicUsize::new(0));
        let mut at_work = settings(folder, more.clone());
        let found = at_work.files().unwrap().remove(0);
        let (meddled, done, theirs) = (folder.clone(), operations.clone(), acts.clone());
        at_work.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
            if done.fetch_add(1, Ordering::SeqCst) >= stop {
                return Err(io::Error::other("the unit is killed here"));
            }
            let is_own = was(name).map(|(what, ..)| what.word());
            for ((before, on, act), came) in theirs.iter() {
                if *before == operation && Some(*on) == is_own.or(name.to_str()) && !came.swap(true, Ordering::SeqCst) {
                    act(&meddled);
                }
            }
            Ok(())
        }));
        let take = Take { found, why: None, read: Some(digest(b"1")) };
        let (ended, mut said) = end(&at_work, &take, false);
        let stopped = operations.load(Ordering::SeqCst) > stop;
        assert_eq!(ended.is_err(), stopped, "{ended:?}");
        let next = settings(folder, more.clone());
        let (ended, again) = end(&next, &recorded(&take), true);
        ended.unwrap();
        said.extend(again);
        let (given, again, _) = given_back(&next);
        given.unwrap();
        said.extend(again);
        (stopped, acts.iter().map(|(_, came)| came.load(Ordering::SeqCst)).collect(), said)
    }

    /// [`played`], with a stop before each operation in turn, then with none.
    fn stopped_everywhere(on: Kind, more: Value, partner: &[Partner], check: impl Fn(&Temp, &[bool], &[String])) {
        for stop in 0.. {
            let folder = Arc::new(Temp::on(on));
            for name in ["a", "a.ok"] {
                folder.write(name, "1");
                written_at(&folder, name, 1);
            }
            let (stopped, came, said) = played(&folder, &more, partner, stop);
            check(&folder, &came, &said);
            if !stopped {
                assert!(stop > 3 && came.iter().all(|came| *came), "{stop} {came:?}");
                return;
            }
        }
    }

    fn a_put_away_that_is_stopped_is_ended_by_the_next_turn(on: Kind) {
        for (after, left) in [("done", vec!["done/a=1"]), ("delete", vec![])] {
            let more = json!({"AFTER": after, "READY": "{name}.ok"});
            stopped_everywhere(on, more, &[], |folder, _, said| {
                assert_eq!((folder.all(), said.len()), (left.iter().map(|name| name.to_string()).collect(), 0));
            });
        }
    }

    fn a_file_that_takes_the_name_while_the_former_is_put_away_stays(on: Kind) {
        for after in ["done", "delete"] {
            let more = json!({"AFTER": after, "PATTERN": "a"});
            let first = if after == "done" { vec!["a.ok=1", "done/a=1"] } else { vec!["a.ok=1"] };
            let again: Partner = ("rename", "a", |folder| folder.put("a", "2"));
            stopped_everywhere(on, more.clone(), &[again], |folder, came, said| {
                let left = if came[0] { vec!["a=2", "a.ok=1"] } else { first.clone() };
                assert_eq!((folder.all(), said.len()), (left.iter().map(|name| name.to_string()).collect(), 0));
            });
            // and once more: what came between is told, and where it is
            let once_more: Partner = ("rename_new", "gone", |folder| {
                if folder.read("a").is_none() && folder.read("done/a").is_none() {
                    folder.put("a", "3");
                }
            });
            stopped_everywhere(on, more, &[again, once_more], |folder, came, said| {
                let left = match came {
                    [true, true] => vec!["a=3", "a.ok=1", "failed/a=2"],
                    [true, false] => vec!["a=2", "a.ok=1"],
                    _ => first.clone(),
                };
                assert_eq!(folder.all(), left);
                assert_eq!(said.is_empty(), came != [true, true], "{said:?}");
                let told = |why: &String| ["\"a\" was ", " written again ", "the first of the", "two goes to \"failed\""].iter().all(|part| why.contains(part));
                assert!(said.iter().all(told), "{said:?}");
            });
        }
    }

    fn a_ready_file_that_came_since_is_that_of_the_next_file(on: Kind) {
        // the partner writes the next file and its ready file while the first is published
        let folder = Arc::new(Temp::on(on));
        let more = json!({"READY": "{name}.ok"});
        let at_work = settings(&folder, more.clone());
        folder.write("a", "1");
        folder.write("a.ok", "1");
        let found = at_work.files().unwrap().remove(0);
        folder.put("a", "2");
        folder.put("a.ok", "2");
        assert_eq!(end(&at_work, &Take { found, why: None, read: None }, false), (Ok(()), vec![]));
        assert_eq!(folder.all(), ["a=2", "a.ok=2"]);
        // one that was given other rights goes with its file; after a stop it
        // may have been put back, and is that of the next
        for (again, left) in [(false, vec!["done/a=1"]), (true, vec!["a.ok=1", "done/a=1"])] {
            let folder = Temp::new();
            folder.write("a", "1");
            folder.write("a.ok", "1");
            let at_work = settings(&folder, more.clone());
            let found = at_work.files().unwrap().remove(0);
            changed(&folder, "a.ok", RIGHTS);
            assert_eq!(end(&at_work, &Take { found, why: None, read: None }, again), (Ok(()), vec![]));
            assert_eq!(folder.all(), left);
        }
        // or as the first ones are put away, once, then once more
        let next: Partner = ("rename", "a.ok", |folder| { folder.put("a", "2"); folder.put("a.ok", "2") });
        stopped_everywhere(on, more.clone(), &[next], |folder, came, said| {
            let left = if came[0] { vec!["a=2", "a.ok=2"] } else { vec!["done/a=1"] };
            assert_eq!((folder.all(), said.len()), (left.iter().map(|name| name.to_string()).collect(), 0));
        });
        let then: Partner = ("rename_new", "ready", |folder| { folder.put("a", "3"); folder.put("a.ok", "3") });
        stopped_everywhere(on, more, &[next, then], |folder, came, said| {
            let left = match came {
                [true, true] => vec!["a=3", "a.ok=3"],
                [true, false] => vec!["a=2", "a.ok=2"],
                _ => vec!["done/a=1"],
            };
            assert_eq!((folder.all(), said.len()), (left.iter().map(|name| name.to_string()).collect(), 0));
        });
    }

    fn a_file_that_is_another_one_is_not_touched(on: Kind) {
        // written at another time, or with the time of the first
        let others: [fn(&Temp); 2] = [|folder| folder.put("a", "2"), |folder| folder.again("a", "2", false)];
        for other in &others[..if on == Kind::Here { 2 } else { 1 }] {
            let folder = Arc::new(Temp::on(on));
            folder.write("a", "1");
            let mut at_work = settings(&folder, json!({}));
            let found = at_work.files().unwrap().remove(0);
            other(&folder);
            let operations = Arc::new(Mutex::new(Vec::new()));
            let done = operations.clone();
            at_work.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
                done.lock().unwrap().push(operation.to_string());
                Ok(())
            }));
            assert_eq!(end(&at_work, &Take { found, why: None, read: None }, false), (Ok(()), vec![]));
            assert!(operations.lock().unwrap().iter().all(|operation| operation == "look" || operation == "list"), "{operations:?}");
            assert_eq!(folder.all(), ["a=2"]);
        }
    }

    /// The content says whether a file that was read, and that has another
    /// last change, is the one that was read.
    #[test]
    fn a_file_with_another_last_change_is_known_by_its_content() {
        let one = || Some(digest(b"1"));
        for (act, read, again, left) in [
            (RIGHTS, one(), false, "done/a=1"),
            (SAME_OVER, one(), false, "done/a=1"),
            (OTHER_OVER, one(), false, "a=2"),
            // too large to be read, its size and its time say what it is,
            // and after a stop somebody may have put it back
            (RIGHTS, None, false, "done/a=1"),
            (RIGHTS, None, true, "a=1"),
        ] {
            let folder = Temp::new();
            folder.write("a", "1");
            let at_work = settings(&folder, json!({}));
            let found = at_work.files().unwrap().remove(0);
            changed(&folder, "a", act);
            assert_eq!(end(&at_work, &Take { found, why: None, read }, again), (Ok(()), vec![]));
            assert_eq!(folder.all(), [left]);
        }
    }

    /// Between the last look at a file and its rename, another one of the same
    /// size and time has its name. So has the same one, in effect, where a file
    /// is numbered by its name.
    #[test]
    fn a_file_set_aside_with_another_number_is_known_by_its_content() {
        let same: Partner = ("rename", "a", |folder| folder.again("a", "1", false));
        let other: Partner = ("rename", "a", |folder| folder.again("a", "2", false));
        for (partner, left) in [(same, "done/a=1"), (other, "a=2")] {
            let folder = Arc::new(Temp::new());
            folder.write("a", "1");
            let (stopped, came, said) = played(&folder, &json!({}), &[partner], usize::MAX);
            assert_eq!((stopped, came, said), (false, vec![true], vec![]));
            assert_eq!(folder.all(), [left]);
        }
    }

    /// Some servers copy a file to rename it: what was read says which it is.
    #[test]
    fn a_file_that_has_a_new_time_with_its_new_name_is_put_away() {
        a_file_is_moved_or_removed_and_takes_no_name_that_is_there(Kind::Copies);
        a_put_away_that_is_stopped_is_ended_by_the_next_turn(Kind::Copies);
        a_file_that_takes_the_name_while_the_former_is_put_away_stays(Kind::Copies);
    }

    fn a_folder_says_once_whether_it_gives_new_times(on: Kind) {
        for (on, renews) in [(on, false), (Kind::Copies, true)] {
            let folder = Temp::on(on);
            let (mut at_work, asked) = (checked(&folder, json!({})).unwrap(), Arc::new(AtomicUsize::new(0)));
            let count = asked.clone();
            at_work.folder = Box::new(Meddled(folder.made(), move |_: &str, _: &OsStr| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }));
            assert_eq!(at_work.renews().unwrap(), renews, "{on:?}");
            let times = asked.load(Ordering::SeqCst);
            assert_eq!(at_work.renews().unwrap(), renews, "{on:?}");
            assert_eq!((asked.load(Ordering::SeqCst), folder.names()), (times, vec![]));
            // one that is away is asked again, and one that takes no file is not known to
            let refuses = |kind: io::ErrorKind| {
                let mut at_work = checked(&folder, json!({})).unwrap();
                at_work.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
                    if operation == "write_own" { Err(kind.into()) } else { Ok(()) }
                }));
                at_work.renews().map_err(|e| e.kind())
            };
            assert_eq!(refuses(io::ErrorKind::ConnectionAborted), Err(io::ErrorKind::ConnectionAborted));
            assert_eq!(refuses(io::ErrorKind::PermissionDenied), Ok(false));
        }
    }

    #[test]
    fn a_name_aside_says_what_has_it() {
        for name in ["a", "a.b c.gone.x", ".hidden", "ready.", "é\n"] {
            for what in [What::File, What::Ready] {
                let given = aside(OURS, what, OsStr::new(name));
                assert!(given.to_str().unwrap().starts_with(OURS) && one_name(&given), "{given:?}");
                assert_eq!(was(&given), Some((what, OsStr::new(name), true)), "{given:?}");
                assert_ne!(given, aside(OURS, what, OsStr::new(name)), "it is given once");
            }
        }
        // a name that is too long with the rest is cut, where a character ends
        let room = ASIDE_MAX - aside(OURS, What::File, OsStr::new("")).len();
        let most = "a".repeat(room);
        let longest = aside(OURS, What::File, OsStr::new(&most));
        assert_eq!((longest.len(), was(&longest)), (ASIDE_MAX, Some((What::File, OsStr::new(&most), true))));
        let seen = Seen { entry: Entry::File, size: 1, modified: 1, changed: 0, ino: 0 };
        for long in [format!("{most}a"), "é".repeat(127) + "a", format!("a{}", "é".repeat(127))] {
            let given = aside(OURS, What::File, OsStr::new(&long));
            let Some((What::File, begins, false)) = was(&given) else { panic!("{given:?}") };
            assert!((ASIDE_MAX - 1..=ASIDE_MAX).contains(&given.len()) && long.starts_with(begins.to_str().unwrap()), "{given:?}");
            let file = Listed { name: long.into(), seen };
            let is = |what| Aside { file: &file, what, read: None, again: true }.is_named(&given);
            assert!(is(What::File) && !is(What::Ready));
        }
        let file = Listed { name: "ab".into(), seen };
        let is = |name: &str| Aside { file: &file, what: What::File, read: None, again: true }.is_named(&aside(OURS, What::File, OsStr::new(name)));
        assert!(is("ab") && !is("a") && !is("abc"));
        for other in ["", "a", ".vejas-0123abcd-5-1f.part", ".vejas-0123abcd-1f.try", ".vejas-0123abcd-1f.gone", ".vejas-0123abcd-1f.other.a"] {
            assert_eq!(was(OsStr::new(other)), None, "{other}");
        }
    }

    /// Give what is set aside its name back, and all that is said, then all
    /// that is only logged.
    fn given_back(at_work: &Settings) -> (io::Result<()>, Vec<String>, Vec<String>) {
        let (said, logged) = (std::cell::RefCell::new(Vec::new()), std::cell::RefCell::new(Vec::new()));
        let mut strays = at_work.listed().unwrap().1;
        strays.sort();
        let done = at_work.give_back(&strays, &|why| said.borrow_mut().push(why), &|line| logged.borrow_mut().push(line));
        (done, said.into_inner(), logged.into_inner())
    }

    fn what_was_set_aside_late_has_its_name_back(on: Kind) {
        let folder = Temp::on(on);
        let mut at_work = settings(&folder, json!({"READY": "{name}.ok"}));
        let long = "n".repeat(250);
        // in this order, as each one has a later number
        let late = [(What::File, "back"), (What::File, "taken"), (What::File, &long), (What::Ready, "back.ok"), (What::Ready, "newer.ok")];
        for (what, name) in late {
            folder.write(aside(OURS, what, OsStr::new(name)).to_str().unwrap(), "late");
        }
        for name in ["taken", "newer.ok"] {
            folder.write(name, "since");
        }
        folder.write(".vejas-0123abcd-1f.try", "vejas");
        // those of another unit, and what this one does not know
        let theirs = [".vejas-0123abcd-1f.other", ".vejas-0123abce-1f.gone.a"];
        for name in theirs {
            folder.write(name, "theirs");
        }
        // nothing is asked of a folder that went away, and nothing said of its files
        at_work.folder = Box::new(Meddled(folder.made(), |operation: &str, _: &OsStr| {
            if operation == "list" { Ok(()) } else { Err(io::ErrorKind::TimedOut.into()) }
        }));
        let (done, said, logged) = given_back(&at_work);
        assert_eq!((done.map_err(|e| e.kind()), said, logged), (Err(io::ErrorKind::TimedOut), vec![], vec![]));
        at_work.folder = folder.made();
        let (done, said, logged) = given_back(&at_work);
        done.unwrap();
        let left = "was set aside and left there, as when a server does late what a lost session asked";
        assert_eq!(logged, [format!("\"back\" {left}: it has its name back"), format!("\"back.ok\" {left}: it has its name back")]);
        assert_eq!(said.len(), 2, "{said:?}");
        assert_eq!(said[0], format!("\"taken\" {left}, and was written again since: the first of the two goes to \"failed\""));
        assert!(said[1].starts_with("a file whose name begins with \"nnnn") && said[1].ends_with("its name is not known: it goes to \"failed\""), "{said:?}");
        let mut all = folder.all();
        let cut = all.iter().position(|name| name.starts_with("failed/nnnn")).map(|at| all.remove(at)).unwrap();
        assert!(long.starts_with(cut["failed/".len()..].strip_suffix("=late").unwrap()), "{cut}");
        let kept = theirs.map(|name| format!("{name}=theirs"));
        let back = ["back=late", "back.ok=late", "failed/taken=late", "newer.ok=since", "taken=since"];
        assert_eq!(all, [&kept[..], &back.map(String::from)[..]].concat());
        // and that is over
        let (done, said, logged) = given_back(&at_work);
        assert!(done.is_ok() && said.is_empty() && logged.is_empty());
    }

    fn a_folder_that_is_away_says_nothing_of_its_files(on: Kind) {
        let (base, more) = (Temp::on(on), json!({"AFTER": "delete"}));
        let folder = base.inner("in");
        std::fs::create_dir(&folder.0).unwrap();
        folder.write("a", "1");
        let at_work = settings(&folder, more);
        let found = at_work.files().unwrap().remove(0);
        let take = Take { found, why: None, read: None };
        std::fs::rename(&folder.0, base.0.join("away")).unwrap();
        let (ended, _) = end(&at_work, &take, false);
        assert!(ended.as_ref().is_err_and(|why| why.contains("it cannot be put away")), "{ended:?}");
        std::fs::rename(base.0.join("away"), &folder.0).unwrap();
        assert_eq!(end(&at_work, &take, true), (Ok(()), vec![]));
        assert_eq!(folder.names(), Vec::<String>::new());
        // and one whose file someone removed is done with
        assert_eq!(end(&at_work, &take, true), (Ok(()), vec![]));
    }

    #[test]
    fn the_id_says_the_name_the_time_the_size_the_last_change_and_the_content() {
        let file = |name: &str, modified, size, changed| Listed { name: name.into(), seen: Seen { entry: Entry::File, size, modified, changed, ino: 5 } };
        let id = |file: Listed| file.id("connector:in", "its content");
        let one = id(file("a\nb é", 1, 2, 3));
        assert!(one.starts_with("file:connector:in:") && one.len() == "file:connector:in:".len() + 32 && one.is_ascii(), "{one}");
        assert_eq!(one, id(file("a\nb é", 1, 2, 3)));
        for other in [file("a", 1, 2, 3), file("a\nb é", 3, 2, 3), file("a\nb é", 1, 3, 3), file("a\nb é", 1, 2, 4)] {
            assert_ne!(one, id(other));
        }
        // two files of one name, time, size and last change, whether or not the
        // folder says the last one, are two messages when their content is not
        // the same
        for changed in [0, 3] {
            let [one, other] = ["1", "2"].map(|read| file("a", 1, 2, changed).id("connector:in", read));
            assert!(one != other && one.len() == other.len(), "{one} {other}");
        }
        // and a name is kept as it is, one that is not UTF-8 too
        for name in [OsStr::new("a\nb é"), OsStr::from_bytes(b"caf\xe9")] {
            let kept = Listed { name: name.into(), seen: file("", -1, 2, 3).seen }.kept();
            let read = Listed::of(&serde_json::from_str(&kept.to_string()).unwrap()).unwrap();
            assert!(read.name == name && (read.seen.modified, read.seen.size, read.seen.changed) == (-1, 2, 3), "{kept}");
        }
        assert!(Listed::of(&Value::Null).is_none());
    }

    fn the_test_says_what_the_pattern_takes_and_that_the_folder_can_be_written(on: Kind) {
        let folder = Temp::on(on);
        for (at, name) in ["a.csv", "b.csv", "c.csv", "d.csv", "e.txt"].into_iter().enumerate() {
            folder.write(name, "x");
            written_at(&folder, name, at as u64);
        }
        let ctx = ctx("nats://127.0.0.1:1", config("file-poll", &folder, json!({"PATTERN": "*.csv"})), Arc::new(Hops::default()));
        let said = FilePoll.probe(&ctx).unwrap();
        assert_eq!(said, "4 files of the folder match \"*.csv\": \"a.csv\", \"b.csv\", \"c.csv\" · the folder can be written");
        assert_eq!(folder.names().len(), 5, "its own file is removed");
    }

    fn what_the_pattern_takes_and_is_no_file_is_said(on: Kind) {
        let folder = Temp::on(on);
        folder.write("a.txt", "a");
        for made in ["old", "done", "failed", ".kept"] {
            std::fs::create_dir(folder.0.join(made)).unwrap();
        }
        std::os::unix::fs::symlink("/vejas-nowhere", folder.0.join("a.pdf")).unwrap();
        assert!(std::process::Command::new("mkfifo").arg(folder.0.join("p")).status().unwrap().success());
        let all = settings(&folder, json!({"SETTLE_SECS": 0}));
        let others = |settings: &Settings| settings.whole_files(|_| panic!("no wait")).unwrap().others;
        let found = others(&all);
        // the unit's own folders are none of them
        let expected = [("a.pdf", Entry::Link), ("old", Entry::Folder), ("p", Entry::Pipe)].map(|(name, is)| (OsString::from(name), is));
        assert_eq!(found, expected);
        let mut said = Vec::new();
        assert_eq!(
            newly_left(&mut said, found.clone()).unwrap(),
            "3 names that PATTERN takes are not files, and are left: \"a.pdf\" (a link), \"old\" (a folder), \"p\" (a pipe)"
        );
        assert_eq!(newly_left(&mut said, found), None, "once");
        std::fs::remove_file(folder.0.join("p")).unwrap();
        std::fs::remove_dir(folder.0.join("old")).unwrap();
        assert_eq!(
            newly_left(&mut said, others(&all)).unwrap(),
            "1 name that PATTERN takes is not a file, and is left: \"a.pdf\" (a link)"
        );
        // one that went and comes back is said again
        std::fs::remove_file(folder.0.join("a.pdf")).unwrap();
        assert_eq!(newly_left(&mut said, others(&all)), None);
        for made in 1..=6 {
            std::fs::create_dir(folder.0.join(format!("d{made}"))).unwrap();
        }
        let line = newly_left(&mut said, others(&all)).unwrap();
        assert!(line.starts_with("6 names ") && line.ends_with("\"d5\" (a folder) and 1 more"), "{line}");
        let ctx = ctx("nats://127.0.0.1:1", config("file-poll", &folder, json!({"PATTERN": "d*"})), Arc::new(Hops::default()));
        let said = FilePoll.probe(&ctx).unwrap();
        // `done` is the unit's own
        assert_eq!(said, "0 files of the folder match \"d*\" · 6 names that it takes are not files · the folder can be written");
    }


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
        /// Its configuration file, whose folder is made for it.
        fn conf(store: &std::path::Path) -> String {
            std::fs::create_dir_all(store).unwrap();
            let conf = store.join("server.conf");
            std::fs::write(&conf, "max_payload: 64KB\n").unwrap();
            conf.to_str().unwrap().into()
        }

        pub(crate) fn start() -> Server {
            static STARTED: AtomicUsize = AtomicUsize::new(0);
            let nth = STARTED.fetch_add(1, Ordering::Relaxed);
            let store = std::env::temp_dir().join(format!("vejas-files-bus-{}-{nth}", std::process::id()));
            let (child, port) = nats_server(&store, &["-c", &Server::conf(&store)]);
            let url = format!("nats://127.0.0.1:{port}");
            let js = bus::connect(&url).unwrap().jetstream();
            js.add_stream(&bus::StreamConfig::bus("VEJAS", "vx")).unwrap();
            Server { child, store, port, url, js }
        }

        pub(super) fn stop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }

        pub(super) fn again(&mut self) {
            let conf = Server::conf(&self.store);
            self.run(&conf);
        }

        /// The same store, under another configuration.
        pub(super) fn with(&mut self, conf: &str) {
            let path = self.store.join("server.conf");
            std::fs::write(&path, conf).unwrap();
            self.run(path.to_str().unwrap());
        }

        fn run(&mut self, conf: &str) {
            self.child = nats_server_at(&self.store, &self.port.to_string(), &["-c", conf]).0;
        }

        /// The messages of the runtime's stream, read as JSON.
        pub(crate) fn published(&self) -> Vec<Value> {
            let held = self.js.stream_state("VEJAS").unwrap();
            let all = if held.messages == 0 { 1..=0 } else { held.first_seq..=held.last_seq };
            all.map(|n| serde_json::from_slice(&self.js.get_message("VEJAS", n).unwrap().data).unwrap()).collect()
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
    pub(super) fn source(server: &Server, folder: &Temp, more: Value) -> (Ctx, Arc<Hops>) {
        let hops = Arc::new(Hops::default());
        let mut settings = if more["READY"].is_null() { json!({"SETTLE_SECS": 0}) } else { json!({}) };
        settings.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        (ctx(&server.url, config("file-poll", folder, settings), hops.clone()), hops)
    }

    /// The folder where none can be made in it: a take stops once its file is
    /// set aside.
    fn no_folder_made(folder: &Temp) -> Box<dyn Folder> {
        Box::new(Meddled(folder.made(), |operation: &str, _: &OsStr| match operation {
            "make_folder" => Err(io::Error::from_raw_os_error(libc::EACCES)),
            _ => Ok(()),
        }))
    }

    pub(super) fn done(folder: &Temp) -> Vec<String> {
        Temp::names(&std::mem::ManuallyDrop::new(folder.inner("done")))
    }

    /// What the offsets keep of the take under way.
    pub(super) fn record(poll: &mut Poll) -> Option<Value> {
        let key = poll.key.clone();
        poll.store().unwrap().get(&key).unwrap().map(|bytes| serde_json::from_slice(&bytes).unwrap())
    }

    fn bodies(server: &Server) -> Vec<Value> {
        server.published().into_iter().map(|mut event| event["body"].take()).collect()
    }

    fn a_file_is_published_once_and_again_when_someone_puts_it_back(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        let name = "a b'\"é\n.csv";
        folder.write(name, "x;1\n");
        written_at(&folder, name, 1_798_798_500);
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert!(poll.turn());
        let event = json!({"name": name, "size": 4, "modified": "2027-01-01T10:15:00.000Z", "body": "x;1\n"});
        assert_eq!(server.published(), [event.clone()]);
        assert_eq!(done(&folder), [name]);
        assert_eq!(record(&mut poll), None);
        // its name, its time and its size are those it had
        std::fs::rename(folder.0.join("done").join(name), folder.0.join(name)).unwrap();
        assert!(poll.turn());
        // where nothing says that it was moved, it is the same file, which the
        // bus has not long ago
        let twice = on == Kind::Here;
        assert_eq!(server.published(), vec![event; if twice { 2 } else { 1 }]);
        assert_eq!(done(&folder), [name]);
        // another content under that name is another file, of the same size and
        // the same time too
        for content in ["x;22\n", "x;33\n"] {
            folder.write(name, content);
            written_at(&folder, name, 1_798_798_500);
            assert!(poll.turn());
        }
        assert_eq!((hops.passed(), server.published().len(), done(&folder).len()), (4, if twice { 4 } else { 3 }, 3));
        assert_eq!(hops.errors(), Vec::<String>::new());
    }

    /// Each file after the one on which the folder went away would fail too.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_folder_that_goes_away_ends_the_turn_and_is_said_once() {
        let server = Server::start();
        for kind in [io::ErrorKind::ConnectionAborted, io::ErrorKind::NotConnected, io::ErrorKind::TimedOut, io::ErrorKind::StaleNetworkFileHandle] {
            let folder = Temp::new();
            for (at, name) in ["a", "b", "c", "d"].into_iter().enumerate() {
                folder.write(name, format!("{kind:?}"));
                written_at(&folder, name, at as u64);
            }
            let (ctx, hops) = source(&server, &folder, json!({}));
            let mut poll = Poll::open(&ctx).unwrap();
            let asked = Arc::new(Mutex::new(Vec::new()));
            let seen = asked.clone();
            poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
                seen.lock().unwrap().push(format!("{operation} {}", name.to_string_lossy()));
                if operation == "read" && name != "a" { Err(io::Error::new(kind, "the server went away")) } else { Ok(()) }
            }));
            assert!(poll.turn());
            assert_eq!(hops.errors(), ["\"b\": it cannot be read: the server went away"]);
            assert_eq!(folder.names(), ["b", "c", "d", "done"]);
            // and the folder is let go at the end of the turn
            assert_eq!(asked.lock().unwrap().last().unwrap(), "rest ");
        }
    }

    /// Two of them, so that neither holds the other in front.
    #[test]
    #[ignore = "starts a nats-server"]
    fn files_of_which_the_server_says_nothing_let_the_others_go_first() {
        let (server, folder) = (Server::start(), Temp::new());
        for (at, name) in ["a", "b", "c", "d"].into_iter().enumerate() {
            folder.write(name, name);
            written_at(&folder, name, at as u64);
        }
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        let silent = Arc::new(AtomicBool::new(true));
        let is = silent.clone();
        poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
            if operation == "read" && (name == "a" || name == "b") && is.load(Ordering::SeqCst) { Err(io::ErrorKind::TimedOut.into()) } else { Ok(()) }
        }));
        for _ in 0..7 {
            assert!(poll.turn());
        }
        assert_eq!(bodies(&server), ["c", "d"]);
        let last = ". Several turns ended on this file: the others go first until it is taken";
        let errors: Vec<(char, bool)> = hops.errors().iter().map(|why| (why.chars().nth(1).unwrap(), why.ends_with(last))).collect();
        assert_eq!(errors, [('a', false), ('a', false), ('a', true), ('b', false), ('b', false), ('b', true), ('a', true)], "{:?}", hops.errors());
        silent.store(false, Ordering::SeqCst);
        assert!(poll.turn() && poll.turn());
        assert_eq!((bodies(&server), poll.ended.len(), hops.errors().len()), (["c", "d", "a", "b"].map(Value::from).to_vec(), 0, 7));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn the_first_turn_does_not_follow_a_refused_login_at_once() {
        let (server, folder) = (Server::start(), Temp::new());
        for (answers, started, said) in [
            (Some(io::ErrorKind::NotConnected), Ok(true), 1),
            (Some(io::ErrorKind::PermissionDenied), Err(()), 0),
            (None, Ok(true), 0),
        ] {
            let (ctx, hops) = source(&server, &folder, json!({}));
            let mut poll = Poll::open(&ctx).unwrap();
            let asked = Arc::new(Mutex::new(Vec::new()));
            let seen = asked.clone();
            poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
                seen.lock().unwrap().push(operation.to_string());
                answers.filter(|_| operation == "apart").map_or(Ok(()), |kind| Err(kind.into()))
            }));
            let (pause, at) = (Duration::from_millis(600), Instant::now());
            assert_eq!(poll.starts(pause).map_err(drop), started, "{answers:?}");
            assert_eq!((at.elapsed() >= pause, hops.errors().len()), (said == 1, said), "{answers:?}");
            // and the folder is let go until then
            assert_eq!(asked.lock().unwrap().last().unwrap(), if answers.is_none() { "rest" } else { "apart" });
            ctx.running.store(false, Ordering::SeqCst);
            assert!(poll.starts(Duration::from_secs(60)) != Ok(true) || said == 0);
        }
    }

    /// The next start takes what it left.
    #[test]
    #[ignore = "starts a nats-server"]
    fn what_a_stop_cuts_short_is_no_failure() {
        let (server, folder) = (Server::start(), Temp::new());
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        let running = ctx.running.clone();
        poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
            if operation != "read" {
                return Ok(());
            }
            running.store(false, Ordering::SeqCst);
            Err(io::Error::new(io::ErrorKind::ConnectionAborted, "the unit is to stop"))
        }));
        assert!(!poll.turn(), "the turn is not done");
        assert_eq!((hops.errors(), folder.all(), server.published().len()), (vec![], vec!["a=a".to_string()], 0));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_file_put_back_after_a_stop_is_a_new_one() {
        let (server, folder) = (Server::start(), Temp::new());
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        // a stop once the file is put away, its take still among the offsets
        assert!(poll.take_all().unwrap());
        assert_eq!(record(&mut poll).unwrap()["name"], "a");
        std::fs::rename(folder.0.join("done/a"), folder.0.join("a")).unwrap();
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert_eq!((hops.passed(), server.published().len(), record(&mut poll)), (2, 2, None), "{:?}", hops.errors());
        assert_eq!(folder.all(), ["done/a=a"]);
    }

    fn a_stop_at_any_step_of_a_take_loses_nothing(on: Kind) {
        let server = Server::start();
        // a file that is published, then one that cannot be
        for (content, passed, kept) in [(&b"x"[..], 1, "done/a=x"), (b"\xff", 0, "failed/a=\u{fffd}")] {
            for stop in 0.. {
                let folder = Temp::on(on);
                folder.write("a", content);
                folder.write("a.ok", "");
                let before = server.published().len();
                let (mut ctx, hops) = source(&server, &folder, json!({"READY": "{name}.ok"}));
                ctx.place = format!("connector:files-{passed}-{stop}");
                let mut poll = Poll::open(&ctx).unwrap();
                let operations = Arc::new(AtomicUsize::new(0));
                let (count, told) = (operations.clone(), hops.clone());
                poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| {
                    if count.fetch_add(1, Ordering::SeqCst) >= stop {
                        return Err(io::Error::other("the unit is killed here"));
                    }
                    // why a file cannot be published is said before anything is done of it
                    let said = told.errors().iter().any(|why| why.starts_with("\"a\" goes to \"failed\": "));
                    assert!(operation != "rename" || said == (passed == 0), "{operation} {name:?}");
                    Ok(())
                }));
                poll.turn();
                drop(poll);
                let mut poll = Poll::open(&ctx).unwrap();
                assert!(poll.turn());
                assert_eq!(server.published().len() - before, passed, "{stop}");
                assert_eq!(folder.all(), [kept], "{stop}");
                assert_eq!(record(&mut poll), None, "{stop}");
                assert!(passed == 1 || hops.errors().iter().any(|why| why.starts_with("\"a\" goes to \"failed\": ")));
                if operations.load(Ordering::SeqCst) < stop {
                    assert_eq!(hops.errors().len(), 1 - passed, "{:?}", hops.errors());
                    break;
                }
            }
        }
    }

    /// A server says of a file its name, its size and the second it was
    /// written: what stands there after a stop is read before it is put away.
    fn a_file_put_back_as_it_was_seen_but_with_another_content_is_taken(on: Kind) {
        let server = Server::start();
        for (nth, more) in [json!({}), json!({"READY": "{name}.ok"})].into_iter().enumerate() {
            let folder = Temp::on(on);
            let with_ready = !more["READY"].is_null();
            let put = |content: &str| {
                folder.write("a", content);
                written_at(&folder, "a", 7);
                if with_ready {
                    folder.write("a.ok", "");
                    written_at(&folder, "a.ok", 7);
                }
            };
            put("1");
            let (mut ctx, hops) = source(&server, &folder, more);
            ctx.place = format!("connector:files-{nth}");
            let before = server.published().len();
            // a stop once the file is put away, its take still among the offsets
            let mut poll = Poll::open(&ctx).unwrap();
            assert!(poll.take_all().unwrap());
            put("2");
            let mut poll = Poll::open(&ctx).unwrap();
            assert!(poll.turn());
            assert_eq!(bodies(&server)[before..], ["1", "2"], "{nth}: {:?}", hops.errors());
            assert!(folder.read("a").is_none() && done(&folder).len() == 2, "{:?}", folder.all());
        }
    }

    fn a_stop_before_a_take_is_written_sends_the_file_again_under_one_id(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let poll = Poll::open(&ctx).unwrap();
        let found = poll.settings.files().unwrap().remove(0);
        assert_eq!(poll.publish(&found.file, &mut None).unwrap(), Taken::Stored);
        drop(poll);
        assert!(Poll::open(&ctx).unwrap().turn());
        // the bus knows the second by the id of the first
        assert_eq!((hops.passed(), server.published().len()), (2, 1), "{:?}", hops.errors());
        assert_eq!(folder.all(), ["done/a=a"]);
    }

    fn a_file_written_again_while_the_bus_is_away_is_taken_next(on: Kind) {
        // at another time, or with the time of the first: under another name, then over it
        let again: [fn(&Temp); 3] =
            [|folder| folder.put("a", "2"), |folder| folder.again("a", "2", false), |folder| folder.again("a", "2", true)];
        let settings = [json!({}), json!({"AFTER": "delete"}), json!({"READY": "{name}.ok"})];
        // where a file has neither a number nor a time of its last change, one of
        // the same size and time is the same one
        let again = if on == Kind::Here { &again[..] } else { &again[..1] };
        for (more, again) in settings.iter().flat_map(|more| again.iter().map(move |again| (more, again))) {
            let (mut server, folder) = (Server::start(), Temp::on(on));
            folder.write("a", "1");
            folder.write("a.ok", "");
            let (ctx, hops) = source(&server, &folder, more.clone());
            let mut poll = Poll::open(&ctx).unwrap();
            poll.settings.pattern = "a".into();
            poll.finish().unwrap();
            server.stop();
            std::thread::scope(|scope| {
                let turn = scope.spawn(|| {
                    let found = poll.settings.whole_files(|_| true).unwrap().whole.remove(0);
                    poll.take(found).unwrap()
                });
                std::thread::sleep(Duration::from_millis(300));
                again(&folder);
                folder.put("a.ok", "2");
                server.again();
                assert!(turn.join().unwrap());
            });
            assert!(comes(|| {
                poll.turn();
                folder.read("a").is_none()
            }));
            assert_eq!(bodies(&server), ["1", "2"], "{more}: {:?}", hops.errors());
        }
    }

    fn a_file_that_cannot_be_put_away_is_not_sent_again_and_holds_back_the_next(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        folder.write("a", "a");
        written_at(&folder, "a", 1);
        folder.write("b", "b");
        let (ctx, hops) = source(&server, &folder, json!({"PATTERN": "?"}));
        let mut poll = Poll::open(&ctx).unwrap();
        poll.settings.folder = no_folder_made(&folder);
        assert!(poll.turn());
        assert!(poll.turn());
        assert_eq!(bodies(&server), ["a"]);
        let errors = hops.errors();
        assert!(errors.len() == 2 && errors[0] == errors[1], "{errors:?}");
        let (why, own) = errors[0].split_once("; it is ").unwrap();
        assert!(why.starts_with("\"a\" is published, and it cannot be moved to \"done\": Permission denied"), "{why}");
        // it stands where that says
        let own = own.strip_suffix(" until then. The other files wait until it can").and_then(|own| serde_json::from_str::<String>(own).ok()).unwrap();
        assert_eq!(folder.read(&own).unwrap(), b"a");
        poll.settings.folder = folder.made();
        assert!(poll.turn());
        assert_eq!((bodies(&server), folder.all()), (vec!["a".into(), "b".into()], vec!["done/a=a".to_string(), "done/b=b".into()]));
    }

    fn a_file_that_only_its_owner_moves_is_not_taken_and_the_others_are(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        for name in ["theirs", "a", "a.ok", "b", "b.ok", "theirs.ok"] {
            folder.write(name, name);
        }
        let (ctx, hops) = source(&server, &folder, json!({"READY": "{name}.ok"}));
        let mut poll = Poll::open(&ctx).unwrap();
        // the file of one, and the ready file of the other
        poll.settings.folder = Box::new(Meddled(folder.made(), |operation: &str, name: &OsStr| match operation {
            "owner_moves" if name == "theirs" || name == "a.ok" => Err(io::Error::from_raw_os_error(libc::EPERM)),
            _ => Ok(()),
        }));
        assert!(poll.turn());
        assert_eq!((bodies(&server), done(&folder), record(&mut poll)), (vec!["b".into()], vec!["b".to_string()], None));
        assert_eq!(folder.names(), ["a", "a.ok", "done", "theirs", "theirs.ok"]);
        let mut errors = hops.errors();
        errors.sort();
        let why = "belongs to another user, and the folder's sticky bit lets only its owner move it: it is not taken";
        assert_eq!(errors, [format!("\"a\": its ready file {why}"), format!("\"theirs\": it {why}")]);
    }

    fn a_take_of_another_folder_is_told_once(on: Kind) {
        let (server, former, folder) = (Server::start(), Temp::on(on), Temp::on(on));
        former.write("a", "a");
        folder.write("a", "other");
        let (ctx, _) = source(&server, &former, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        poll.settings.folder = no_folder_made(&former);
        assert!(poll.turn());
        let own = poll.settings.own.clone();
        assert!(former.names().len() == 1 && former.names()[0].starts_with(&own), "{:?}", former.names());
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert!(poll.turn());
        let name = |folder: &Temp| settings(folder, json!({})).path;
        let (was, is) = (name(&former), name(&folder));
        let told = format!(
            "\"a\" of the folder \"{was}\" was taken, and whether it was put away is not known: the unit reads {is} now. \
             If it was not, it is still \"a\" in the former folder, or has a name there that begins with {own:?}"
        );
        assert_eq!(hops.errors(), [told]);
        assert_eq!((bodies(&server), folder.all()), (vec!["a".into(), "other".into()], vec!["done/a=other".to_string()]));
    }

    fn a_take_is_ended_in_its_folder_however_the_url_writes_it(on: Kind) {
        let (server, beside) = (Server::start(), Temp::on(on));
        let ways: [fn(&Temp, &Temp) -> String; 3] = [
            |folder, _| format!("{}/", folder.url()),
            |folder, _| format!("{}/../{}", folder.url(), folder.0.file_name().unwrap().to_str().unwrap()),
            |folder, beside| {
                std::os::unix::fs::symlink(&folder.0, beside.0.join("link")).unwrap();
                format!("{}/link", beside.url())
            },
        ];
        for (nth, way) in ways.into_iter().enumerate() {
            let folder = Temp::on(on);
            folder.write("a", format!("{nth}"));
            let (ctx, _) = source(&server, &folder, json!({}));
            let mut poll = Poll::open(&ctx).unwrap();
            poll.settings.folder = no_folder_made(&folder);
            assert!(poll.turn());
            let url = way(&folder, &beside);
            let (ctx, hops) = source(&server, &folder, json!({"URL": &url}));
            assert!(Poll::open(&ctx).unwrap().turn());
            assert_eq!((folder.all(), hops.errors()), (vec![format!("done/a={nth}")], vec![]), "{url}");
        }
        assert_eq!(server.published().len(), 3);
    }

    fn a_file_waits_in_the_folder_while_the_bus_is_away(on: Kind) {
        let (mut server, folder) = (Server::start(), Temp::on(on));
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        let file = poll.settings.files().unwrap().remove(0).file;
        server.stop();
        assert!(poll.turn());
        assert!(!hops.errors().is_empty());
        std::thread::scope(|scope| {
            // a publish that waits for the bus ends as the unit stops
            let published = scope.spawn(|| poll.publish(&file, &mut None));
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

    /// The session is lost as it sets the first file aside, and the server does
    /// what it asked only later, just before one of the operations that
    /// follow: another file has the name by then.
    fn a_rename_done_late_at_any_step_loses_no_file(on: Kind) {
        let server = Server::start();
        for late in 0.. {
            let folder = Arc::new(Temp::on(on));
            folder.write("a", "1");
            written_at(&folder, "a", 1);
            let (mut ctx, hops) = source(&server, &folder, json!({}));
            ctx.place = format!("connector:files-{late}");
            let before = server.published().len();
            let mut poll = Poll::open(&ctx).unwrap();
            let asked = aside(&poll.settings.own, What::File, OsStr::new("a"));
            let (theirs, came) = (folder.clone(), Arc::new(AtomicBool::new(false)));
            let (lost, next, operations, done) = (AtomicBool::new(false), AtomicBool::new(false), AtomicUsize::new(0), came.clone());
            poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
                if operation == "rename" && !lost.swap(true, Ordering::SeqCst) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                if theirs.read("done/a").is_some() && !next.swap(true, Ordering::SeqCst) {
                    theirs.put("a", "2");
                }
                if next.load(Ordering::SeqCst) && operations.fetch_add(1, Ordering::SeqCst) == late {
                    done.store(std::fs::rename(theirs.0.join("a"), theirs.0.join(&asked)).is_ok(), Ordering::SeqCst);
                }
                Ok(())
            }));
            for _ in 0..5 {
                assert!(poll.turn());
            }
            assert_eq!(bodies(&server)[before..], ["1", "2"], "{late}: {:?}", hops.errors());
            let all = folder.all();
            assert!(all.len() == 2 && all[0] == "done/a=1" && all[1].starts_with("done/a.") && all[1].ends_with("=2"), "{late}: {all:?}");
            // it is said that the session was lost, and nothing else
            assert_eq!((hops.errors().len(), record(&mut poll)), (1, None), "{late}: {:?}", hops.errors());
            if !came.load(Ordering::SeqCst) {
                // the list, whether its owner moves it, the read, the look, the rename
                assert_eq!(late, 5);
                return;
            }
        }
    }

    /// What a take set aside may be the file that came after its own, which
    /// has the same size and the same time.
    fn what_a_take_did_not_read_is_not_put_away_for_it(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
        folder.write("a", "1");
        let (ctx, hops) = source(&server, &folder, json!({}));
        let mut poll = Poll::open(&ctx).unwrap();
        let (found, mut read) = (poll.settings.files().unwrap().remove(0), None);
        assert_eq!(poll.publish(&found.file, &mut read).unwrap(), Taken::Stored);
        assert!(poll.mark(&Take { found, why: None, read }));
        folder.again("a", "2", false);
        std::fs::rename(folder.0.join("a"), folder.0.join(aside(&poll.settings.own, What::File, OsStr::new("a")))).unwrap();
        drop(poll);
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn() && poll.turn());
        assert_eq!((bodies(&server), folder.all()), (vec!["1".into(), "2".into()], vec!["done/a=2".to_string()]));
        assert_eq!(hops.errors(), Vec::<String>::new());
    }

    fn a_file_that_waits_is_said_among_the_errors_of_its_unit(on: Kind) {
        let (server, base) = (Server::start(), Temp::on(on));
        let folder = Arc::new(base.inner("in"));
        std::fs::create_dir(&folder.0).unwrap();
        for name in ["alone", "busy", "busy.done", "theirs", "theirs.done", "taken"] {
            folder.write(name, "x");
        }
        // the oldest: its turn comes before that of `busy`
        written_at(&folder, "theirs", 1);
        let (ctx, hops) = source(&server, &folder, json!({"READY": "{name}.done"}));
        let mut poll = Poll::open(&ctx).unwrap();
        // one is written to at each read, and the take of another fails
        let (theirs, running) = (folder.clone(), ctx.running.clone());
        let stops = Arc::new(AtomicBool::new(false));
        let stop = stops.clone();
        poll.settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, name: &OsStr| match operation {
            "read" if name == "busy" => {
                let mut file = std::fs::OpenOptions::new().append(true).open(theirs.0.join("busy")).unwrap();
                file.write_all(b"x").unwrap();
                if stop.load(Ordering::SeqCst) {
                    running.store(false, Ordering::SeqCst);
                }
                Ok(())
            }
            "owner_moves" if name == "theirs" => Err(io::Error::from_raw_os_error(libc::EPERM)),
            _ => Ok(()),
        }));
        let said = |hops: &Hops| {
            let mut errors = hops.errors();
            errors.retain(|error| error.contains("waited"));
            errors
        };
        let counted = |poll: &Poll| {
            let mut counted: Vec<_> = poll.waits.iter().map(|(name, wait)| (name.clone(), wait.turns)).collect();
            counted.sort();
            counted
        };
        assert!(poll.turn());
        folder.write("taken.done", "");
        assert!(poll.turn());
        let two = [("alone".into(), 2), ("busy".into(), 2)];
        assert_eq!((counted(&poll), said(&hops)), (two.to_vec(), vec![]), "{:?}", hops.errors());
        for wait in poll.waits.values_mut() {
            wait.since -= WAITS;
        }
        // a turn that cannot list, and one that the stop cuts
        std::fs::rename(&folder.0, base.0.join("away")).unwrap();
        assert!(poll.turn());
        std::fs::rename(base.0.join("away"), &folder.0).unwrap();
        // the stop comes as the last file is read
        stops.store(true, Ordering::SeqCst);
        assert!(!poll.turn());
        stops.store(false, Ordering::SeqCst);
        ctx.running.store(true, Ordering::SeqCst);
        assert_eq!((counted(&poll), said(&hops)), (two.to_vec(), vec![]), "{:?}", hops.errors());
        assert!(poll.turn());
        assert_eq!(
            said(&hops),
            [
                "\"alone\" has waited for 10 minutes: its ready file \"alone.done\" is not there",
                "\"busy\" has waited for 10 minutes: it changes each time it is looked at",
            ]
        );
        assert_eq!(done(&folder), ["taken"]);
    }

    fn a_file_that_cannot_be_published_goes_to_failed(on: Kind) {
        let (server, folder) = (Server::start(), Temp::on(on));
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
        let failed = folder.inner("failed");
        assert_eq!(failed.names(), ["escaped", "large", "latin"]);
        let errors = hops.errors();
        assert_eq!(errors.len(), 3, "{errors:?}");
        for (error, starts) in errors.iter().zip([
            "\"large\" goes to \"failed\": more than a message of the bus takes: 70000 bytes",
            "\"escaped\" goes to \"failed\": more than a message of the bus takes",
            "\"latin\" goes to \"failed\": these bytes are no utf-8",
        ]) {
            assert!(error.starts_with(starts), "{error}");
        }
        let json_folder = Temp::on(on);
        json_folder.write("a.json", "a;b");
        let (ctx, hops) = source(&server, &json_folder, json!({"BODY": "json"}));
        assert!(Poll::open(&ctx).unwrap().turn());
        assert!(hops.errors()[0].starts_with("\"a.json\" goes to \"failed\": BODY is \"json\""), "{:?}", hops.errors());
        assert_eq!(server.published().len(), 2);
    }

    /// A character of UTF-16 takes two bytes of the file, and may take one of
    /// the message.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_text_in_utf16_is_measured_once_it_is_decoded() {
        let server = Server::start();
        // a message of this bus takes 64 KiB at most
        let utf16 = |letter: char, count: usize| -> Vec<u8> {
            std::iter::once('\u{feff}').chain(std::iter::repeat_n(letter, count)).flat_map(|c| (c as u16).to_le_bytes()).collect()
        };
        for (charset, starts) in [("utf-16", 0), ("utf-16le", 0), ("utf-16be", 2)] {
            let folder = Temp::new();
            let mut fits = utf16('a', 40_000);
            let (mut over, mut far_over) = (utf16('é', 40_000), utf16('a', 70_000));
            // the other order of the two bytes
            for bytes in [&mut fits, &mut over, &mut far_over] {
                bytes.chunks_exact_mut(2).for_each(|pair| pair.rotate_left(starts / 2));
            }
            for (at, (name, bytes)) in [("fits", fits), ("over", over), ("too-far", far_over)].into_iter().enumerate() {
                folder.write(name, bytes);
                written_at(&folder, name, at as u64);
            }
            let (mut ctx, hops) = source(&server, &folder, json!({"CHARSET": charset}));
            ctx.place = format!("connector:{charset}");
            let before = server.published().len();
            assert!(Poll::open(&ctx).unwrap().turn());
            let published = bodies(&server)[before..].to_vec();
            assert!(published == [Value::from("a".repeat(40_000))], "{charset}: {} {:?}", published.len(), hops.errors());
            let errors = hops.errors();
            let bytes = |line: &str| line.split("takes: ").nth(1)?.split(' ').next()?.parse::<usize>().ok();
            assert_eq!(errors.len(), 2, "{charset}: {errors:?}");
            // the size that the message has
            assert!(bytes(&errors[0]).is_some_and(|n| (80_000..80_200).contains(&n)), "{charset}: {errors:?}");
            // more than twice the room: its message cannot fit, and it is not read
            assert_eq!(bytes(&errors[1]), Some(140_002), "{charset}: {errors:?}");
        }
    }

    /// The listing says of each announced file whether it is there, those that
    /// the pattern leaves and what is no file too: none is looked at by itself.
    #[test]
    fn announced_files_are_not_looked_at_one_by_one() {
        let folder = Temp::new();
        for name in ["a", "b", "c", "d", "e"] {
            folder.write(&format!("{name}.csv.ok.csv"), "");
        }
        // one that is whole, one of a file that the pattern leaves, one of a link
        for name in ["whole.csv", "whole.csv.ok.csv", "kept.txt", "kept.txt.ok.csv", "link.csv.ok.csv"] {
            folder.write(name, "x");
        }
        std::os::unix::fs::symlink("/vejas-nowhere", folder.0.join("link.csv")).unwrap();
        let mut settings = settings(&folder, json!({"READY": "{name}.ok.csv", "PATTERN": "*.csv"}));
        let looks = Arc::new(AtomicUsize::new(0));
        let counted = looks.clone();
        settings.folder = Box::new(Meddled(folder.made(), move |operation: &str, _: &OsStr| {
            if operation == "look" {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }));
        let waiting = settings.whole_files(|_| panic!("no wait")).unwrap().waiting;
        let absent: Vec<&str> = waiting.iter().filter(|(_, why)| matches!(why, Why::Absent(_))).map(|(name, _)| name.to_str().unwrap()).collect();
        assert_eq!(absent, ["a.csv", "b.csv", "c.csv", "d.csv", "e.csv"]);
        assert_eq!(looks.load(Ordering::SeqCst), 0);
    }

    /// What waits is what this turn listed: a turn that cannot list the folder
    /// names none.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_turn_that_does_not_list_the_folder_has_no_file_that_waits() {
        let (server, folder) = (Server::start(), Temp::new());
        folder.write("a", "a");
        let (ctx, hops) = source(&server, &folder, json!({"READY": "{name}.ok"}));
        let mut poll = Poll::open(&ctx).unwrap();
        assert!(poll.turn());
        assert_eq!(poll.waiting, [("a".into(), Why::NoReady)]);
        let away = folder.0.with_extension("away");
        std::fs::rename(&folder.0, &away).unwrap();
        assert!(poll.turn());
        std::fs::rename(&away, &folder.0).unwrap();
        assert_eq!(poll.waiting, [], "{:?}", hops.errors());
    }

    /// A turn removes a record that it has put away itself, and no other: one
    /// whose removal failed is not owed by the turns that follow.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_turn_leaves_the_claim_of_another_instance() {
        let (server, folder) = (Server::start(), Temp::new());
        let (ctx, hops) = source(&server, &folder, json!({}));
        let [mut first, mut next] = [(); 2].map(|()| Poll::open(&ctx).unwrap());
        // a record that `first` could not remove, as after a bus that failed
        assert!(first.claim() == Written::Done);
        next.finish().unwrap();
        assert!(next.claim() == Written::Done);
        let claim = record(&mut next);
        assert!(first.turn());
        assert_eq!(record(&mut next), claim, "{:?}", hops.errors());
    }

    // The partner that sends no file after its ready file, and the file whose
    // own name has the form of a ready file.
    #[test]
    fn a_ready_file_without_its_file_is_said() {
        let folder = Temp::new();
        let settings = settings(&folder, json!({"READY": "ready_{name}", "PATTERN": "*.csv"}));
        // `to_ship.csv` announces nothing here: `ready_to_ship.csv` is a file of
        // the partner's, which has its own ready file
        for name in ["ready_to_ship.csv", "ready_ready_to_ship.csv", "ready_gone.csv", "ready_else.txt", "b.csv", "ready_c.csv", "c.csv"] {
            folder.write(name, "x");
        }
        written_at(&folder, "ready_to_ship.csv", 0);
        written_at(&folder, "ready_gone.csv", 86_400);
        let waiting = settings.whole_files(|_| panic!("no wait")).unwrap().waiting;
        let (mut waits, start) = (HashMap::new(), Instant::now());
        for _ in 0..2 {
            assert!(settings.overdue(&mut waits, &waiting, start).is_empty());
        }
        let later = start + Duration::from_secs(600);
        assert_eq!(
            settings.overdue(&mut waits, &waiting, later),
            [
                "\"b.csv\" has waited for 10 minutes: its ready file \"ready_b.csv\" is not there",
                "2 files are announced and are not there, as \"gone.csv\" is announced by \"ready_gone.csv\" since 1970-01-02T00:00:00Z, \
                 \"to_ship.csv\" is announced by \"ready_to_ship.csv\" since 1970-01-01T00:00:00Z",
            ]
        );
        assert!(settings.overdue(&mut waits, &waiting, later).is_empty(), "once for each name");
        // one alone, and one that the pattern leaves is there all the same
        std::fs::remove_file(folder.0.join("ready_gone.csv")).unwrap();
        folder.write("kept.txt", "x");
        folder.write("ready_kept.txt", "x");
        let waiting = settings.whole_files(|_| panic!("no wait")).unwrap().waiting;
        let absent: Vec<_> = waiting.iter().filter(|(_, why)| matches!(why, Why::Absent(_))).collect();
        assert_eq!(absent, [&("to_ship.csv".into(), Why::Absent(0))]);
        let mut waits = HashMap::new();
        for at in [start, start] {
            settings.overdue(&mut waits, &waiting, at);
        }
        let lines = settings.overdue(&mut waits, &waiting, later);
        let one = "\"to_ship.csv\" is announced by \"ready_to_ship.csv\" since 1970-01-01T00:00:00Z, and is not there";
        assert!(lines.iter().any(|line| line == one), "{lines:?}");
    }
}
