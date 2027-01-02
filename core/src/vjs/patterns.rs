//! `matches`, `capture` and `rewrite`: a text read with a pattern.
//!
//! The pattern is written in the file, as a text or an UPPERCASE constant
//! that holds one, and is compiled once, as the file loads. The syntax is that
//! of the `regex` crate: no look-around and no back reference, so that the
//! time of a search grows with the text and not with what the pattern could
//! try. It grows with the pattern too, and a search cannot be stopped once it
//! has started: before each one, [`Pattern::walked`] sizes it from the length
//! of the text and the places of the pattern, refuses one that could take more
//! than a second, and has the run's budget count it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nix::time::{clock_gettime, ClockId};
use regex::{Captures, Regex, RegexBuilder};
use regex_syntax::hir::{Hir, HirKind};
use serde_json::{Map, Value};

use super::texts::{quoted, Shaped};
use super::{unfit, walk, At, Expr, Node, Stmt, SLOT};
use crate::budget::Meter;

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 3] = ["matches", "capture", "rewrite"];

/// The bytes a compiled pattern may take.
const SIZE: usize = 1 << 20;

/// The most a search may be sized at: the bytes of the text times the places
/// of the pattern. A unit is 60 ns at the most where it was measured, on the
/// slowest patterns found.
const MOST: u64 = 1 << 24;

/// What a unit of a search counts for in the run's budget, as bytes walked.
const WALKED_A_UNIT: u64 = 48;

/// What a byte costs whatever the pattern, in places.
const EACH_BYTE: u64 = 4;

/// The time one `rewrite` has for all its searches.
const REWRITE_TIME: Duration = Duration::from_secs(1);

#[cfg(test)]
thread_local! {
    /// The patterns this thread compiled: a run compiles none.
    pub(super) static COMPILED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A pattern as the file loaded it.
#[derive(Debug)]
pub struct Pattern {
    regex: Regex,
    places: u64,
}

impl Pattern {
    /// Counts one search of `text`, that gives the groups or not, and refuses
    /// one that could take too long.
    fn walked(&self, text: &str, groups: bool, meter: &mut Meter) -> Result<(), String> {
        let places = self.places.saturating_add(EACH_BYTE);
        // following the places one by one, the search carries where each
        // group started, for each of them
        let each = if groups { (self.regex.captures_len() as u64 - 1) / 8 + 1 } else { 1 };
        let units = (text.len() as u64).saturating_mul(places).saturating_mul(each);
        if units > MOST {
            return Err(meter.refuse(format!(
                "a search of {} bytes of text with this pattern may take more than a second: search a shorter text, or repeat less in the pattern",
                text.len()
            )));
        }
        meter.walk(usize::try_from(units.saturating_mul(WALKED_A_UNIT)).unwrap_or(usize::MAX))
    }
}

/// The places of the pattern that a search can be at, all at once: what it
/// goes through for each byte when it follows them one by one.
fn places(hir: &Hir) -> u64 {
    match hir.kind() {
        HirKind::Empty | HirKind::Class(_) | HirKind::Look(_) => 1,
        HirKind::Literal(literal) => literal.0.len() as u64,
        HirKind::Repetition(repeated) => {
            let times = repeated.max.map_or(u64::from(repeated.min) + 1, u64::from);
            places(&repeated.sub).saturating_mul(times.max(1))
        }
        HirKind::Capture(capture) => places(&capture.sub).saturating_add(1),
        HirKind::Concat(parts) => parts.iter().fold(0, |sum, part| sum.saturating_add(places(part))),
        HirKind::Alternation(parts) => parts.iter().fold(1, |sum, part| sum.saturating_add(places(part))),
    }
}

const WRITTEN: &str =
    "a pattern is written in the flow: a text in the call, or an UPPERCASE constant that holds one, set once";

const NO_NAME: &str =
    "the pattern has a group with no name, which `capture` cannot give: write (?<name>…), or (?:…) for a group that only groups";

const NO_GROUP: &str =
    "the pattern names no group, and capture gives the groups that it names: write (?<name>…) around what it takes, or ask matches whether it is there";

const DOLLAR: &str = "in the replacement, `$name` or `${name}` is a named group and `$$` is a dollar";

/// Reads the pattern of each call, as the file loads, and refuses what is
/// wrong in it and in a replacement that the file writes. `constants` are those
/// the flow sets once.
pub(super) fn check(stmts: &[Stmt], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_none() && NAMES.contains(&name.as_str()) {
            refused = look(name, args, constants).err().map(|why| at.say(format!("{name}: {why}")));
        }
    });
    refused.map_or(Ok(()), Err)
}

/// The text that the file says `expr` is, when it says it.
fn written<'v>(expr: &'v Expr, constants: &HashMap<&str, &'v Value>) -> Option<&'v Value> {
    match expr {
        Expr::Lit(value) => Some(value),
        Expr::Var(constant) => constants.get(constant.as_str()).copied(),
        _ => None,
    }
}

fn look(name: &str, args: &[Expr], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let Some(Expr::Shaped(shape, pattern)) = args.get(1) else { return Err(WRITTEN.into()) };
    let Some(Value::String(source)) = written(pattern, constants) else { return Err(WRITTEN.into()) };
    // which constant holds it
    let held = match &**pattern {
        Expr::Var(constant) => format!("{constant}, "),
        _ => String::new(),
    };
    let compiled = compile(source).map_err(|why| format!("{held}the pattern {}: {why}", quoted(source)))?;
    if name == "capture" && compiled.regex.capture_names().skip(1).any(|group| group.is_none()) {
        return Err(format!("{held}{NO_NAME}"));
    }
    if name == "capture" && compiled.regex.capture_names().flatten().next().is_none() {
        return Err(format!("{held}{NO_GROUP}"));
    }
    if name == "rewrite" {
        if let Some(Value::String(with)) = args.get(2).and_then(|with| written(with, constants)) {
            pieces(with, &compiled.regex)?;
        }
    }
    let _ = shape.set(Shaped::Pattern(compiled));
    Ok(())
}

fn compile(source: &str) -> Result<Pattern, String> {
    #[cfg(test)]
    COMPILED.with(|compiled| compiled.set(compiled.get() + 1));
    let regex = RegexBuilder::new(source).size_limit(SIZE).build().map_err(|why| match why {
        regex::Error::CompiledTooBig(_) => format!(
            "it is too large once compiled (the bound is {} MiB): repeat less, and take [0-9] for \\d, [A-Za-z0-9_] for \\w where other scripts are not meant",
            SIZE >> 20
        ),
        why => in_a_line(&why.to_string()),
    })?;
    // the crate has read it: this reads it again, with the same syntax
    let places = regex_syntax::parse(source).map_err(|why| in_a_line(&why.to_string()))?;
    Ok(Pattern { regex, places: self::places(&places) })
}

/// The crate's error, which draws the pattern over several lines, in one: what
/// is wrong, and at which character.
fn in_a_line(said: &str) -> String {
    let lines: Vec<&str> = said.lines().collect();
    let what = lines.iter().rev().find_map(|line| line.strip_prefix("error: "));
    // the line of carets stands under the pattern, four characters in
    let at = lines.iter().find_map(|line| {
        let carets = line.trim_start();
        (carets.starts_with('^') && carets.chars().all(|c| c == '^')).then(|| (line.len() - carets.len()).checked_sub(3))?
    });
    match (what, at) {
        (Some(what), Some(at)) => format!("{what}, at character {at}"),
        (Some(what), None) => what.to_string(),
        _ => lines.join(" "),
    }
}

/// A part of a replacement.
#[derive(Debug, PartialEq)]
enum Piece<'w> {
    Text(&'w str),
    /// A group of the pattern, by its place.
    Group(usize),
}

fn pieces<'w>(with: &'w str, pattern: &Regex) -> Result<Vec<Piece<'w>>, String> {
    let mut pieces = Vec::new();
    let mut rest = with;
    while let Some(at) = rest.find('$') {
        if at > 0 {
            pieces.push(Piece::Text(&rest[..at]));
        }
        let after = &rest[at + 1..];
        if let Some(left) = after.strip_prefix('$') {
            pieces.push(Piece::Text("$"));
            rest = left;
            continue;
        }
        let (name, left) = match after.strip_prefix('{') {
            Some(braced) => braced.split_once('}').ok_or(DOLLAR)?,
            None => after.split_at(after.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(after.len())),
        };
        if !name.starts_with(|c: char| c.is_alphabetic() || c == '_') {
            return Err(DOLLAR.into());
        }
        let group = pattern
            .capture_names()
            .position(|group| group == Some(name))
            .ok_or_else(|| format!("the replacement names {}, which is no group of the pattern ({DOLLAR})", quoted(name)))?;
        pieces.push(Piece::Group(group));
        rest = left;
    }
    if !rest.is_empty() {
        pieces.push(Piece::Text(rest));
    }
    Ok(pieces)
}

/// A call of one of `NAMES` on its values. The second is the pattern, which is
/// read from the call.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    if let Some(why) = unfit(name, args, values) {
        return Err(at.say(why));
    }
    let Some(Expr::Shaped(shape, _)) = args.get(1) else { return Err(at.say(WRITTEN)) };
    let Some(Shaped::Pattern(pattern)) = shape.get() else { return Err(at.say(WRITTEN)) };
    let Some(Value::String(text)) = values.first() else { return Ok(Value::Null) };
    let search = |groups: bool, meter: &mut Meter| {
        pattern.walked(text, groups, meter).map_err(|why| at.say(format!("{name}: {why}")))
    };
    let regex = &pattern.regex;
    Ok(match name {
        "matches" => {
            search(false, meter)?;
            Value::Bool(regex.is_match(text))
        }
        "capture" => {
            search(true, meter)?;
            match regex.captures(text) {
                Some(found) => captured(regex, &found, meter)?,
                None => Value::Null,
            }
        }
        _ => {
            let Some(Value::String(with)) = values.get(2) else {
                return Err(at.say("rewrite: the replacement is a text, and this one is null"));
            };
            meter.walk(with.len())?;
            let pieces = pieces(with, regex).map_err(|why| at.say(format!("rewrite: {why}")))?;
            search(pieces.iter().any(|piece| matches!(piece, Piece::Group(_))), meter)?;
            Value::String(rewritten(text, regex, &pieces, at, meter)?)
        }
    })
}

/// The named groups of a match: a text each, null for one that took no part.
fn captured(pattern: &Regex, found: &Captures, meter: &mut Meter) -> Result<Value, String> {
    let named = || pattern.capture_names().enumerate().filter_map(|(i, name)| Some((name?, found.get(i))));
    // one group may stand inside another, each with a copy of its own
    let size = named().fold(0usize, |size, (name, group)| {
        size.saturating_add(name.len() + SLOT + group.map_or(0, |group| group.len()))
    });
    meter.room(size)?;
    meter.walk(size)?;
    let groups: Map<String, Value> = named()
        .map(|(name, group)| (name.to_string(), group.map_or(Value::Null, |group| group.as_str().into())))
        .collect();
    Ok(Value::Object(groups))
}

/// The time this thread has worked.
fn worked() -> Duration {
    clock_gettime(ClockId::CLOCK_THREAD_CPUTIME_ID).map(Duration::from).unwrap_or_default()
}

/// `text` with each match of the pattern replaced.
fn rewritten(
    text: &str,
    pattern: &Regex,
    pieces: &[Piece],
    at: &At,
    meter: &mut Meter,
) -> Result<String, String> {
    let started = (Instant::now(), worked());
    let mut out = String::new();
    let mut last = 0;
    let mut replace = |found: std::ops::Range<usize>, groups: Option<&Captures>| -> Result<(), String> {
        // a search may read far past its match, so that the searches of one
        // call are not bounded by the length of the text alone
        // the thread's own time, asked once the clock has passed it: a busy
        // machine fails no rewrite that asks nothing unusual
        if started.0.elapsed() > REWRITE_TIME && worked().saturating_sub(started.1) > REWRITE_TIME {
            return Err(meter.refuse(at.say(format!(
                "rewrite: its searches have taken more than {} s: a pattern that reads far past each match does that",
                REWRITE_TIME.as_secs()
            ))));
        }
        push(&mut out, &text[last..found.start], meter)?;
        last = found.end;
        for piece in pieces {
            let part = match *piece {
                Piece::Text(part) => part,
                Piece::Group(i) => groups.and_then(|groups| groups.get(i)).map_or("", |group| group.as_str()),
            };
            push(&mut out, part, meter)?;
        }
        // each match is a step of its own, whatever takes it
        meter.walk(SLOT.saturating_mul(pieces.len().saturating_add(1)))
    };
    if pieces.iter().any(|piece| matches!(piece, Piece::Group(_))) {
        for groups in pattern.captures_iter(text) {
            let Some(found) = groups.get(0) else { continue };
            replace(found.range(), Some(&groups))?;
        }
    } else {
        for found in pattern.find_iter(text) {
            replace(found.range(), None)?;
        }
    }
    push(&mut out, &text[last..], meter)?;
    Ok(out)
}

fn push(out: &mut String, part: &str, meter: &mut Meter) -> Result<(), String> {
    meter.room(out.len().saturating_add(part.len()))?;
    out.push_str(part);
    Ok(())
}
