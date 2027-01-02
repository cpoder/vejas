//! `SPLIT`: a file is published in parts, each one message.
//!
//! The file is read twice, by windows at fixed places. The first reading cuts
//! it whole and publishes nothing: a file that cannot be cut goes to `FAILED`
//! with no part of it on the bus. The second one publishes, and uses a window
//! only once it is the one that the first reading had. After each part that the
//! bus has, the take says so among the offsets, and a stop goes on from there.

use std::ffi::OsStr;
use std::io;
use std::time::Duration;

use serde_json::value::to_raw_value;
use serde_json::{json, Value};
use vejas_connector::envelope::Envelope;

use super::{Found, Poll, Take, Taken};
use crate::connectors::folder::{self, because, Piece, Seen, Way};
use crate::connectors::records::{self, Cut, Part, Rules};
use crate::connectors::schedule::{publish_waiting, Through};
use crate::connectors::Config;
use crate::vjs::charsets::Charset;

/// The most that `SPLIT` can say.
pub(super) const MOST: u64 = 1_000_000;
/// The bytes of a file that are read at once. The windows of a file are at
/// fixed places: 0, this, twice this.
pub(super) const WINDOW: u64 = 4 << 20;

/// What the manifest says of the cut.
#[derive(Clone, Copy)]
pub(super) struct Split {
    most: u64,
    header: bool,
    quotes: bool,
    separator: char,
    charset: Charset,
    /// [`WINDOW`], but in a test.
    pub(super) window: u64,
}

/// Whether `SPLIT` can stand beside this `BODY` and `CHARSET`.
pub(super) fn can_cut(way: Way) -> bool {
    matches!(way, Way::Text(charset) if !matches!(charset, Charset::Utf16 | Charset::Utf16Le | Charset::Utf16Be))
}

impl Split {
    pub(super) fn of(config: &Config, way: Way) -> Result<Option<Split>, String> {
        let (header, quotes, separator) = (config.flag("HEADER"), config.flag("QUOTES"), config.str("SEPARATOR"));
        let Ok(most) = config.whole("SPLIT") else {
            let written = [("HEADER", header.is_some()), ("QUOTES", quotes.is_some()), ("SEPARATOR", separator.is_some())];
            return match written.iter().find(|(_, written)| *written) {
                Some((name, _)) => Err(format!("{name} says how SPLIT cuts a file, and there is no SPLIT")),
                None => Ok(None),
            };
        };
        let Way::Text(charset) = way else {
            return Err("SPLIT cuts a text into its records: it goes with BODY = \"text\"".into());
        };
        let Some(header) = header else {
            return Err("HEADER is needed with SPLIT: true where the first record of a file names the columns, \
                        which then stands at the head of each part, else false"
                .into());
        };
        let quotes = quotes.unwrap_or(true);
        if !quotes && separator.is_some() {
            return Err("SEPARATOR is asked to know where a quote opens a field, and QUOTES is false".into());
        }
        let mut characters = separator.as_deref().unwrap_or(",").chars();
        let (Some(separator), None) = (characters.next(), characters.next()) else {
            return Err("SEPARATOR is one character".into());
        };
        let split = Split { most, header, quotes, separator, charset, window: WINDOW };
        Cut::new(split.rules(0, 0)).map_err(|why| format!("SPLIT: {why}"))?;
        Ok(Some(split))
    }

    fn rules(&self, frame: usize, room: usize) -> Rules {
        let Split { most, header, quotes, separator, charset, .. } = *self;
        Rules { most, header, quotes, separator, charset, frame, room }
    }

    /// What of the settings says where a record ends and what a header is: the
    /// end of a part under one is no place to go on from under another.
    fn by(&self) -> String {
        let Split { header, quotes, separator, charset, .. } = *self;
        let separator = if quotes { u32::from(separator) } else { 0 };
        format!("{header} {quotes} {separator} {}", charset.name())
    }
}

/// How far the parts of a take are on the bus, as its record keeps it.
#[derive(Clone)]
pub(super) struct At {
    /// The last part that the bus has.
    pub(super) part: u64,
    /// The bytes of the file behind it, and its records.
    read: u64,
    records: u64,
    by: String,
}

impl At {
    pub(super) fn of(kept: &Value) -> Option<At> {
        Some(At {
            part: kept["part"].as_u64()?,
            read: kept["read"].as_u64()?,
            records: kept["records"].as_u64()?,
            by: kept["by"].as_str()?.into(),
        })
    }

    fn kept(&self) -> Value {
        json!({"part": self.part, "read": self.read, "records": self.records, "by": self.by})
    }
}

/// The digest of a file that is read by windows: [`folder::digest`] of the
/// whole of it.
pub(super) struct Whole(ring::digest::Context);

impl Whole {
    pub(super) fn new() -> Whole {
        Whole(ring::digest::Context::new(&ring::digest::SHA256))
    }

    pub(super) fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    pub(super) fn digest(self) -> String {
        self.0.finish().as_ref().iter().take(16).map(|byte| format!("{byte:02x}")).collect()
    }
}

/// What the first reading keeps of a file: no part of it, and nothing of its
/// bytes but the header.
struct Survey {
    /// The digest of each window.
    windows: Vec<[u8; 16]>,
    whole: String,
    parts: u64,
    head: Vec<u8>,
}

fn short(window: &[u8]) -> [u8; 16] {
    let hash = ring::digest::digest(&ring::digest::SHA256, window);
    hash.as_ref()[..16].try_into().expect("a sha256 has 32 bytes")
}

/// `n` parts, as a line says they are on the bus.
pub(super) fn published(n: u64) -> String {
    if n == 1 { "1 part".into() } else { format!("{n} parts") }
}

impl Poll<'_> {
    /// `why`, and how much of the file the bus has by then.
    pub(super) fn with_parts(&self, why: String) -> String {
        match self.parted {
            Some(n) => format!("{why}; {}{} of it {} on the bus", self.least(), published(n), if n == 1 { "is" } else { "are" }),
            None => why,
        }
    }

    /// What stands before the number of parts on the bus, when it is that of
    /// the record: a stop may have come after one more was stored.
    fn least(&self) -> &'static str {
        if self.recorded {
            "at least "
        } else {
            ""
        }
    }

    /// The file of which parts are on the bus is gone, or another one: the rest
    /// of it is never published. A folder that is away has no file, and says
    /// nothing of it.
    pub(super) fn lost_in(&mut self, name: &OsStr) -> Result<(), String> {
        let away = |e: io::Error| format!("{name:?}: {e}. The other files wait until it can");
        self.settings.folder.list(&|_| false).map_err(away)?;
        let now = match self.settings.folder.look(folder::At::top(name)).map_err(away)? {
            Some(_) => "another one",
            None => "gone",
        };
        if !self.still_mine() {
            return Ok(());
        }
        let (least, n) = (self.least(), self.parted.take().unwrap_or(0));
        self.failed(format!("{name:?} was published up to {least}part {n}, and the file is {now} now: the rest of it is not published"));
        self.over = true;
        Ok(())
    }

    /// Whether nothing of the file but its last change is another than `seen`
    /// says: its rights, or its times put back. It may hold what it held.
    pub(super) fn rights_alone(&self, name: &OsStr, seen: &Seen) -> io::Result<bool> {
        let there = self.settings.folder.look(folder::At::top(name))?;
        Ok(there.is_some_and(|there| there.same(seen) && there.changed != seen.changed))
    }

    /// What ends a turn in which the file of the take changed once more.
    fn again_later(name: &OsStr) -> String {
        format!("{name:?} changed again while it was published, and only its rights or its times: it goes on at the next turn. The other files wait until it can")
    }

    /// Go on with a take whose record says how many of its parts the bus has.
    /// `read` is the digest of the whole file.
    pub(super) fn go_on(&mut self, mut found: Found, at: At, read: String) -> Result<(), String> {
        let name = found.file.name.clone();
        (self.parted, self.recorded) = (Some(at.part), true);
        let failed = |e: io::Error| format!("{name:?}: {e}. The other files wait until it can");
        // With another last change and nothing else, it is read as it is now,
        // and the digest says whether it holds what it held. The ids of the
        // parts stay those of the first look.
        let now = match self.settings.folder.look(folder::At::top(&name)).map_err(failed)? {
            Some(seen) if seen.same(&found.file.seen) => seen,
            _ => return self.lost_in(&name),
        };
        let Some(split) = self.settings.split else {
            self.log(format!(
                "{name:?} was published up to at least part {}, and SPLIT is set no more: the file is taken from its beginning, as a whole",
                at.part
            ));
            self.over = true;
            return Ok(());
        };
        let from = if at.by == split.by() {
            self.log(format!("{name:?} goes on after part {}", at.part));
            Some((at, read.clone()))
        } else {
            self.log(format!(
                "{name:?} was published up to at least part {}, and the settings that cut it are others now: its parts are published again from the first",
                at.part
            ));
            None
        };
        let mut whole = None;
        let from = from.map(|(at, _)| (at, read));
        let why = match self.publish_parts(&found, now, split, from, &mut whole).map_err(failed)? {
            Taken::Stored | Taken::Before => None,
            Taken::Cannot(why) => {
                if !self.still_mine() {
                    return Ok(());
                }
                let why = self.with_parts(why);
                self.failed(format!("{name:?} goes to {:?}: {why}", self.settings.failed));
                Some(why)
            }
            Taken::Changed if self.rights_alone(&name, &now).map_err(failed)? => return Err(Self::again_later(&name)),
            Taken::Changed => return self.lost_in(&name),
            Taken::Stopped => return Ok(()),
        };
        // what is put away is the file as it is now
        found.file.seen = now;
        let take = Take { found, why, read: whole };
        if self.mark(&take) {
            self.put_away(&take, true)?;
        }
        Ok(())
    }

    /// Publish a file in parts, from its first one, or after the one of
    /// `from`, whose digest of the whole file the first reading has to find
    /// again. `whole` is that digest, once it is known. The file is read as it
    /// was seen `now`; what its parts say and their ids are of `found`.
    pub(super) fn publish_parts(
        &mut self,
        found: &Found,
        now: Seen,
        split: Split,
        from: Option<(At, String)>,
        whole: &mut Option<String>,
    ) -> io::Result<Taken> {
        let file = &found.file;
        let Some(name) = file.name.to_str() else {
            return Ok(Taken::Cannot("its name is not UTF-8".into()));
        };
        // an id is as long as another
        let envelope = Envelope { id: Some(file.id(&self.ctx.place, "")), ..Envelope::default() };
        let rules = split.rules(folder::part_frame(name, file.seen), self.js.room(&envelope));

        let survey = match self.survey(found, now, split, rules)? {
            Ok(survey) => survey,
            Err(taken) => return Ok(taken),
        };
        let read = whole.insert(survey.whole.clone()).clone();
        let (mut cut, at) = match &from {
            Some((_, former)) if *former != read => return Ok(Taken::Changed),
            Some((at, _)) => (Cut::resume(rules, &survey.head, at.read, at.part, at.records), Some(at)),
            None => (Cut::new(rules), None),
        };
        let cut = cut.as_mut().map_err(|why| io::Error::other(why.clone()))?;
        if at.is_none() && survey.parts > 1 {
            self.log(format!("{name:?} is cut in {} parts: {} bytes", survey.parts, file.seen.size));
        }

        let start = at.map_or(0, |at| at.read);
        let mut going = Going { name, found, split, read, head: survey.head, records: at.map_or(0, |at| at.records), dup: true };
        // the bytes of the file from `base` on that a part still to come can hold
        let (mut held, mut base) = (Vec::new(), start);
        for (nth, first) in survey.windows.iter().enumerate().skip((start / split.window) as usize) {
            let begins = nth as u64 * split.window;
            let Some(window) = self.window(found, now, split, begins)? else { return Ok(Taken::Changed) };
            if short(&window) != *first {
                return Ok(Taken::Changed);
            }
            let mut fed = held.len();
            held.extend_from_slice(window.get(start.saturating_sub(begins) as usize..).unwrap_or_default());
            drop(window);
            while fed < held.len() {
                let (n, part) = cut.feed(&held[fed..]).map_err(io::Error::other)?;
                fed += n;
                let Some(part) = part else { continue };
                if let Some(ends) = self.part(&mut going, &held, base, part, false)? {
                    return Ok(ends);
                }
            }
            let keep = cut.held_from().max(base);
            held.drain(..((keep - base) as usize).min(held.len()));
            base = keep;
        }
        let (closed, last) = cut.end().map_err(io::Error::other)?;
        for (part, is_last) in closed.map(|part| (part, false)).into_iter().chain([(last, true)]) {
            if let Some(ends) = self.part(&mut going, &held, base, part, is_last)? {
                return Ok(ends);
            }
        }
        if going.dup && from.is_none() {
            return Ok(Taken::Before);
        }
        if last.number > 1 {
            self.log(format!("{name:?}: its last part, {}, is stored", last.number));
        }
        Ok(Taken::Stored)
    }

    /// The window of the file that begins at `begins`. None: the file is
    /// another one by now than was seen `now`.
    fn window(&self, found: &Found, now: Seen, split: Split, begins: u64) -> io::Result<Option<Vec<u8>>> {
        let Found { file, .. } = found;
        let window = self
            .settings
            .folder
            .read_range(&file.name, &now, begins, split.window)
            .map_err(|e| because("it cannot be read", e))?;
        let has = split.window.min(file.seen.size.saturating_sub(begins));
        Ok(window.filter(|window| window.len() as u64 == has))
    }

    /// The first reading. Its refusals are what the take comes to.
    fn survey(&self, found: &Found, now: Seen, split: Split, rules: Rules) -> io::Result<Result<Survey, Taken>> {
        let mut cut = match Cut::new(rules) {
            Ok(cut) => cut,
            Err(why) => return Ok(Err(Taken::Cannot(why))),
        };
        let (mut windows, mut whole, mut from) = (Vec::new(), Whole::new(), 0);
        loop {
            if !self.ctx.alive() {
                return Ok(Err(Taken::Stopped));
            }
            let Some(window) = self.window(found, now, split, from)? else { return Ok(Err(Taken::Changed)) };
            whole.update(&window);
            windows.push(short(&window));
            let mut rest = &window[..];
            while !rest.is_empty() {
                match cut.feed(rest) {
                    Ok((n, _)) => rest = &rest[n..],
                    Err(why) => return Ok(Err(Taken::Cannot(why))),
                }
            }
            from += window.len() as u64;
            if from >= found.file.seen.size {
                break;
            }
        }
        Ok(match cut.end() {
            Ok((_, last)) => Ok(Survey { windows, whole: whole.digest(), parts: last.number, head: cut.head().to_vec() }),
            Err(why) => Err(Taken::Cannot(why)),
        })
    }

    /// Publish one part, whose bytes are among those `held` from byte `base`
    /// of the file on, and say among the offsets that the bus has it. What is
    /// returned ends the take there.
    fn part(&mut self, going: &mut Going, held: &[u8], base: u64, part: Part, last: bool) -> io::Result<Option<Taken>> {
        if !self.ctx.alive() {
            return Ok(Some(Taken::Stopped));
        }
        let Going { name, found, split, .. } = *going;
        let bytes = held.get((part.begin - base) as usize..(part.end - base) as usize);
        let Some(text) = bytes.and_then(|bytes| records::text(&going.head, bytes, split.charset)) else {
            return Err(io::Error::other(format!("part {} cannot be read as a text", part.number)));
        };
        let body = to_raw_value(&text).map_err(io::Error::other)?;
        let piece = Piece { part: part.number, last, first_record: part.first_record };
        let message = folder::part_event(name, found.file.seen, piece, &body);
        // its content is part of the id: other bounds are another message
        let mut of = Whole::new();
        of.update(format!("{}\0{}\0", found.file.digest(), going.read).as_bytes());
        of.update(&message);
        let envelope = Envelope { id: Some(format!("file:{}:{}", self.ctx.place, of.digest())), ..Envelope::default() };
        let pause = Duration::from_millis(500);
        match publish_waiting(self.ctx, &self.js, &self.subject, &message, &envelope, pause, false) {
            Through::Stored(stored) => going.dup &= stored.duplicate,
            Through::Refused(why) => return Ok(Some(Taken::Cannot(format!("publish to {}: {why}", self.subject)))),
            Through::Stopped(_) => return Ok(Some(Taken::Stopped)),
        }
        going.records += part.records;
        // the last one is followed by the record of the take, as a whole file is
        if last {
            return Ok(None);
        }
        let at = At { part: part.number, read: part.end, records: going.records, by: split.by() };
        let mut record = self.record_of(found, None, Some(&going.read));
        record["at"] = at.kept();
        if !self.write_record(&found.file.name, record) {
            return Ok(Some(Taken::Stopped));
        }
        (self.parted, self.recorded) = (Some(part.number), false);
        Ok(None)
    }
}

/// The second reading under way.
struct Going<'a> {
    name: &'a str,
    found: &'a Found,
    split: Split,
    /// The digest of the whole file.
    read: String,
    head: Vec<u8>,
    /// The records of the parts that the bus has.
    records: u64,
    /// Whether it had each of them before.
    dup: bool,
}
