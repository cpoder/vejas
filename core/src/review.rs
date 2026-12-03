//! What a person reads before approving a change (ADR-0024, amended
//! 2026-12-03): a line diff of what approving writes against what it
//! replaces, every line of it, a value the panel masks still masked, and the
//! SHA-256 of that text, which the approval carries back. The panel shows the
//! text raw, with the characters that could hide or reorder a line shown as
//! escapes ([`ESCAPED`], injected into the page). ADR-0045's action card takes
//! the same pieces: raw text, the escapes, an approval bound to a SHA-256.

use serde_json::{json, Value};
use std::collections::HashMap;

/// The most lines a change shows. Past it a change is too big to read before
/// approving it, and the proposal is refused (about ten screens).
pub const MAX_LINES: usize = 500;
/// The most bytes a change's text holds, for the same reason: a few long
/// lines can be too much to read as well.
pub const MAX_BYTES: usize = 64 * 1024;
/// The largest source a change is computed from.
const MAX_SOURCE: usize = 1024 * 1024;
/// Unchanged lines shown around a change.
const CONTEXT: usize = 3;
/// What a masked part reads as in the text an approval names.
pub const MASK: &str = "hidden";

/// The characters a reviewed text shows as escapes, so that none of them can
/// hide or reorder what a line says: the control characters but the newline,
/// every format character (the bidirectional controls among them), the
/// characters that print nothing (zero-width ones, fillers, tags, variation
/// selectors), the spaces other than the ASCII one, the line and paragraph
/// separators, private use, and the noncharacters of the first plane.
/// Inclusive ranges of code points.
pub const ESCAPED: &[(u32, u32)] = &[
    (0x0000, 0x0009),    // C0 controls, tab included
    (0x000B, 0x001F),    // C0 controls after the newline: carriage return, escape
    (0x007F, 0x009F),    // delete, C1 controls, next line
    (0x00A0, 0x00A0),    // no-break space
    (0x00AD, 0x00AD),    // soft hyphen
    (0x034F, 0x034F),    // combining grapheme joiner
    (0x0600, 0x0605),    // Arabic number signs
    (0x061C, 0x061C),    // Arabic letter mark
    (0x06DD, 0x06DD),    // Arabic end of ayah
    (0x070F, 0x070F),    // Syriac abbreviation mark
    (0x0890, 0x0891),    // Arabic pound and piastre marks
    (0x08E2, 0x08E2),    // Arabic disputed end of ayah
    (0x115F, 0x1160),    // Hangul fillers
    (0x1680, 0x1680),    // Ogham space mark
    (0x17B4, 0x17B5),    // Khmer inherent vowels
    (0x180B, 0x180F),    // Mongolian variation selectors, vowel separator
    (0x2000, 0x200F),    // spaces, zero-width space and joiners, left-to-right and right-to-left marks
    (0x2028, 0x202F),    // line and paragraph separators, bidirectional embeddings and overrides
    (0x205F, 0x206F),    // word joiner, invisible operators, bidirectional isolates
    (0x2800, 0x2800),    // Braille blank
    (0x3000, 0x3000),    // ideographic space
    (0x3164, 0x3164),    // Hangul filler
    (0xE000, 0xF8FF),    // private use
    (0xFDD0, 0xFDEF),    // noncharacters
    (0xFE00, 0xFE0F),    // variation selectors
    (0xFEFF, 0xFEFF),    // byte order mark
    (0xFFA0, 0xFFA0),    // halfwidth Hangul filler
    (0xFFF0, 0xFFFB),    // specials, interlinear annotation
    (0xFFFE, 0xFFFF),    // noncharacters
    (0x110BD, 0x110BD),  // Kaithi number sign
    (0x110CD, 0x110CD),  // Kaithi number sign above
    (0x13430, 0x1343F),  // Egyptian hieroglyph format controls
    (0x1BCA0, 0x1BCA3),  // shorthand format controls
    (0x1D173, 0x1D17A),  // musical formatting
    (0xE0000, 0xE0FFF),  // tags, variation selectors, and what is reserved around them
    (0xF0000, 0x10FFFF), // private use planes
];

/// [`ESCAPED`] as a regular expression class, which the panel is served
/// (`{{ESCAPED}}`): one definition, so what the server and the page take for
/// an escape cannot drift.
pub fn escaped_class() -> String {
    let mut class = String::from("[");
    for &(from, to) in ESCAPED {
        class.push_str(&format!("\\u{{{from:X}}}"));
        if to != from {
            class.push_str(&format!("-\\u{{{to:X}}}"));
        }
    }
    class.push(']');
    class
}

/// One line of a change: `+` added, `-` removed, ` ` unchanged, `@` where a
/// part of the file starts, `\` a file that does not end in a newline. A part
/// is text, or None where a value the panel masks stands.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    pub op: char,
    pub parts: Vec<Option<String>>,
    /// The line holds a masked value, and the masked values change where it
    /// is: a secret value changes there.
    pub secret: bool,
}

/// A change as a person reads it before approving it.
#[derive(Debug)]
pub struct Change {
    pub lines: Vec<Line>,
}

impl Change {
    /// The text an approval names: the kind and the file, then each line, its
    /// op first, a masked part read as [`MASK`].
    pub fn text(&self, kind: &str, file: &str) -> String {
        let mut out = format!("{kind} {file}");
        for line in &self.lines {
            out.push('\n');
            out.push(line.op);
            for part in &line.parts {
                out.push_str(part.as_deref().unwrap_or(MASK));
            }
        }
        out
    }

    /// The SHA-256 of [`Change::text`], in lowercase hex: what the approval
    /// carries.
    pub fn sha256(&self, kind: &str, file: &str) -> String {
        sha256_hex(&self.text(kind, file))
    }

    /// Whether a secret value changes somewhere in it.
    pub fn secret(&self) -> bool {
        self.lines.iter().any(|line| line.secret)
    }

    /// The change as a proposal keeps it: each line `[op, parts]`, and
    /// `[op, parts, true]` where a secret value changes.
    pub fn json(&self, kind: &str, file: &str) -> Value {
        let lines: Vec<Value> = self
            .lines
            .iter()
            .map(|line| match line.secret {
                true => json!([line.op.to_string(), line.parts, true]),
                false => json!([line.op.to_string(), line.parts]),
            })
            .collect();
        json!({"lines": lines, "sha256": self.sha256(kind, file), "secret": self.secret()})
    }
}

/// SHA-256 in lowercase hex.
pub fn sha256_hex(text: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, text.as_bytes());
    digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// The change from `before`, what approving replaces, to `after`, what it
/// writes. Refused when it changes nothing, or when it is too big to read
/// ([`MAX_LINES`], [`MAX_BYTES`]).
pub fn of(kind: &str, file: &str, before: &str, after: &str) -> Result<Change, String> {
    let too_big = |what: String| {
        format!(
            "the change is too big to read before approving it ({what}): a proposal shows at most \
             {MAX_LINES} lines and {} KiB (ADR-0024). Propose it in smaller parts, or change the \
             file in the repository",
            MAX_BYTES / 1024
        )
    };
    let largest = before.len().max(after.len());
    if largest > MAX_SOURCE {
        return Err(too_big(format!("a source of {largest} bytes")));
    }
    if before == after {
        return Err(format!("the proposal changes nothing: {file} stays as it is"));
    }
    let (a, b) = (lines(before), lines(after));
    let (a_ids, b_ids) = interned(&a, &b);
    let edits = edits(&a_ids, &b_ids, MAX_LINES).ok_or_else(|| too_big(format!("more than {MAX_LINES} lines change")))?;
    let (a_hidden, b_hidden) = (hidden(before), hidden(after));
    // each step as a line: its op, its raw text, its parts, the masked texts it holds
    let steps: Vec<(char, &str, Vec<Option<String>>, Vec<&str>)> = edits
        .iter()
        .map(|step| {
            let (op, (_, raw), cuts) = match *step {
                // a line both sides hold is masked where either side masks it
                Edit::Same(i, j) => (' ', b[j], [cuts_in(a[i], &a_hidden), cuts_in(b[j], &b_hidden)].concat()),
                Edit::Del(i) => ('-', a[i], cuts_in(a[i], &a_hidden)),
                Edit::Ins(j) => ('+', b[j], cuts_in(b[j], &b_hidden)),
            };
            let (parts, held) = masked(raw.strip_suffix('\n').unwrap_or(raw), cuts);
            (op, raw, parts, held)
        })
        .collect();
    // in each run of changed lines, a secret value changes when the masked
    // values its removed lines hold are not those its added lines hold
    let mut secret = vec![false; steps.len()];
    let mut i = 0;
    while i < steps.len() {
        if steps[i].0 == ' ' {
            i += 1;
            continue;
        }
        let start = i;
        while i < steps.len() && steps[i].0 != ' ' {
            i += 1;
        }
        let held = |op: char| -> Vec<&str> {
            steps[start..i].iter().filter(|s| s.0 == op).flat_map(|s| s.3.iter().copied()).collect()
        };
        if held('-') != held('+') {
            for at in start..i {
                secret[at] = !steps[at].3.is_empty();
            }
        }
    }
    let mut out = Vec::new();
    for (start, end) in hunks(&edits) {
        let ahead = &edits[..start];
        let a_ahead = ahead.iter().filter(|e| !matches!(e, Edit::Ins(_))).count();
        let b_ahead = ahead.iter().filter(|e| !matches!(e, Edit::Del(_))).count();
        let hunk = &edits[start..end];
        let a_count = hunk.iter().filter(|e| !matches!(e, Edit::Ins(_))).count();
        let b_count = hunk.iter().filter(|e| !matches!(e, Edit::Del(_))).count();
        let first = |ahead: usize, count: usize| if count > 0 { ahead + 1 } else { ahead };
        out.push(Line {
            op: '@',
            parts: vec![Some(format!(
                "@ -{},{a_count} +{},{b_count} @@",
                first(a_ahead, a_count),
                first(b_ahead, b_count)
            ))],
            secret: false,
        });
        for at in start..end {
            let (op, raw, parts, _) = &steps[at];
            out.push(Line { op: *op, parts: parts.clone(), secret: secret[at] });
            if !raw.ends_with('\n') {
                out.push(Line { op: '\\', parts: vec![Some(" No newline at end of file".into())], secret: false });
            }
        }
    }
    let change = Change { lines: out };
    let size = change.text(kind, file).len();
    if change.lines.len() > MAX_LINES || size > MAX_BYTES {
        return Err(too_big(format!("{} lines, {size} bytes", change.lines.len())));
    }
    Ok(change)
}

/// A source's lines, each with where it starts and its newline, if it has one.
fn lines(src: &str) -> Vec<(usize, &str)> {
    let mut out = Vec::new();
    let mut at = 0;
    for line in src.split_inclusive('\n') {
        out.push((at, line));
        at += line.len();
    }
    out
}

/// The lines of both sides as numbers, one per distinct line, so that the diff
/// compares numbers.
fn interned<'a>(a: &[(usize, &'a str)], b: &[(usize, &'a str)]) -> (Vec<usize>, Vec<usize>) {
    let mut ids: HashMap<&'a str, usize> = HashMap::new();
    let mut id = |line: &'a str| {
        let next = ids.len();
        *ids.entry(line).or_insert(next)
    };
    let a_ids = a.iter().map(|&(_, line)| id(line)).collect();
    let b_ids = b.iter().map(|&(_, line)| id(line)).collect();
    (a_ids, b_ids)
}

/// The masked spans that fall in a line's text, its newline left out, from
/// the line's start.
fn cuts_in((at, raw): (usize, &str), hidden: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let end = at + raw.strip_suffix('\n').unwrap_or(raw).len();
    hidden
        .iter()
        .filter_map(|&(from, to)| {
            let (from, to) = (from.max(at), to.min(end));
            (from < to).then(|| (from - at, to - at))
        })
        .collect()
}

/// A line's text in parts, None for each masked span, and the masked texts.
fn masked(text: &str, mut cuts: Vec<(usize, usize)>) -> (Vec<Option<String>>, Vec<&str>) {
    // a span that does not fall between characters masks the whole line
    if cuts.iter().any(|&(from, to)| !text.is_char_boundary(from) || !text.is_char_boundary(to)) {
        return (vec![None], vec![text]);
    }
    cuts.sort_unstable();
    let (mut parts, mut held) = (Vec::new(), Vec::new());
    let mut at = 0;
    for (from, to) in cuts {
        if to <= at {
            continue;
        }
        let from = from.max(at);
        if from > at {
            parts.push(Some(text[at..from].to_string()));
        }
        if parts.last() != Some(&None) {
            parts.push(None);
        }
        held.push(&text[from..to]);
        at = to;
    }
    if at < text.len() || parts.is_empty() {
        parts.push(Some(text[at..].to_string()));
    }
    (parts, held)
}

/// The spans of a source's values the panel masks (ADR-0017), as it masks a
/// literal: one whose name reads as a credential's, whole; in a table, an
/// entry whose key names one, an entry that holds one at any depth, and the
/// value of a pair that names one; a list that holds one, whole. A source the
/// parser refuses has no literal to mask.
fn hidden(src: &str) -> Vec<(usize, usize)> {
    use crate::record::{key_hides, masks_in, pair_named, pair_value, path_hides};
    let Ok(program) = crate::vjs::parse(src) else { return Vec::new() };
    // a span ends where the next token starts: its trailing blanks are not the value's
    let trimmed = |(from, to): (usize, usize)| {
        let mut to = to.min(src.len());
        while to > from && src.as_bytes()[to - 1].is_ascii_whitespace() {
            to -= 1;
        }
        (from, to)
    };
    let mut spans = Vec::new();
    for entry in &program.surface {
        if key_hides(&entry.name) {
            spans.push(trimmed(entry.value_span));
            continue;
        }
        match &entry.value {
            Value::Object(table) => {
                let named = pair_named(table);
                for (key, span) in &entry.entry_spans {
                    let value = table.get(key).unwrap_or(&Value::Null);
                    if path_hides(key) || (named && !value.is_null() && pair_value(key)) || masks_in(value) {
                        spans.push(trimmed(*span));
                    }
                }
            }
            Value::Array(_) if masks_in(&entry.value) => spans.push(trimmed(entry.value_span)),
            _ => {}
        }
    }
    spans
}

/// One step of a line diff: a line both sides hold, one removed, one added.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Edit {
    Same(usize, usize),
    Del(usize),
    Ins(usize),
}

/// The shortest edit from `a` to `b`, None when it takes more than `max_d`
/// lines removed and added. In each run of changes the removed lines come
/// first.
fn edits<T: PartialEq>(a: &[T], b: &[T], max_d: usize) -> Option<Vec<Edit>> {
    let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let suffix = a[prefix..].iter().rev().zip(b[prefix..].iter().rev()).take_while(|(x, y)| x == y).count();
    let (a_mid, b_mid) = (&a[prefix..a.len() - suffix], &b[prefix..b.len() - suffix]);
    if a_mid.len().abs_diff(b_mid.len()) > max_d {
        return None;
    }
    let mut out: Vec<Edit> = (0..prefix).map(|i| Edit::Same(i, i)).collect();
    out.extend(myers(a_mid, b_mid, max_d)?.into_iter().map(|step| match step {
        Edit::Same(i, j) => Edit::Same(prefix + i, prefix + j),
        Edit::Del(i) => Edit::Del(prefix + i),
        Edit::Ins(j) => Edit::Ins(prefix + j),
    }));
    out.extend((0..suffix).map(|k| Edit::Same(a.len() - suffix + k, b.len() - suffix + k)));
    Some(grouped(out))
}

/// The removed lines of each run of changes first, then its added ones.
fn grouped(edits: Vec<Edit>) -> Vec<Edit> {
    let mut out = Vec::with_capacity(edits.len());
    let mut run = Vec::new();
    let flush = |run: &mut Vec<Edit>, out: &mut Vec<Edit>| {
        out.extend(run.iter().filter(|e| matches!(e, Edit::Del(_))));
        out.extend(run.iter().filter(|e| matches!(e, Edit::Ins(_))));
        run.clear();
    };
    for step in edits {
        if matches!(step, Edit::Same(..)) {
            flush(&mut run, &mut out);
            out.push(step);
        } else {
            run.push(step);
        }
    }
    flush(&mut run, &mut out);
    out
}

/// Myers' shortest edit, None past `max_d`.
fn myers<T: PartialEq>(a: &[T], b: &[T], max_d: usize) -> Option<Vec<Edit>> {
    let (n, m) = (a.len() as isize, b.len() as isize);
    let limit = (max_d as isize).min(n + m);
    let offset = limit + 1;
    let mut v = vec![0isize; (2 * limit + 3) as usize];
    let mut trace: Vec<Vec<isize>> = Vec::new();
    let mut reached = None;
    'search: for d in 0..=limit {
        trace.push(v.clone());
        let mut k = -d;
        while k <= d {
            let i = (k + offset) as usize;
            let mut x = if k == -d || (k != d && v[i - 1] < v[i + 1]) { v[i + 1] } else { v[i - 1] + 1 };
            let mut y = x - k;
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            v[i] = x;
            if x >= n && y >= m {
                reached = Some(d);
                break 'search;
            }
            k += 2;
        }
    }
    let last = reached?;
    let mut out = Vec::new();
    let (mut x, mut y) = (n, m);
    for d in (0..=last).rev() {
        let v = &trace[d as usize];
        let k = x - y;
        let at = |k: isize| v[(k + offset) as usize];
        let prev_k = if k == -d || (k != d && at(k - 1) < at(k + 1)) { k + 1 } else { k - 1 };
        let prev_x = at(prev_k);
        let prev_y = prev_x - prev_k;
        while x > prev_x && y > prev_y {
            out.push(Edit::Same((x - 1) as usize, (y - 1) as usize));
            x -= 1;
            y -= 1;
        }
        if d > 0 {
            out.push(if x == prev_x { Edit::Ins(prev_y as usize) } else { Edit::Del(prev_x as usize) });
        }
        x = prev_x;
        y = prev_y;
    }
    out.reverse();
    Some(out)
}

/// The parts of a diff shown: each change with [`CONTEXT`] unchanged lines
/// around it, parts that touch merged. Ranges of `edits`.
fn hunks(edits: &[Edit]) -> Vec<(usize, usize)> {
    let mut out: Vec<(usize, usize)> = Vec::new();
    for (i, _) in edits.iter().enumerate().filter(|(_, e)| !matches!(e, Edit::Same(..))) {
        let (start, end) = (i.saturating_sub(CONTEXT), (i + CONTEXT + 1).min(edits.len()));
        match out.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => out.push((start, end)),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether a reviewed text shows `c` as an escape.
    fn escaped(c: char) -> bool {
        let c = c as u32;
        ESCAPED.iter().any(|&(from, to)| (from..=to).contains(&c))
    }

    fn shown(change: &Change) -> Vec<String> {
        change
            .lines
            .iter()
            .map(|l| {
                let text: String = l.parts.iter().map(|p| p.as_deref().unwrap_or("<hidden>")).collect();
                format!("{}{text}{}", l.op, if l.secret { " [secret changes]" } else { "" })
            })
            .collect()
    }

    #[test]
    fn a_change_shows_its_lines_with_three_around_them() {
        let before = "a\nb\nc\nd\ne\nf\ng\nh\ni\nj\n";
        let after = "a\nb\nc\nd\nE\nf\ng\nh\ni\nj\nk\n";
        let change = of("version", "flows/x.vjs", before, after).unwrap();
        assert_eq!(
            shown(&change),
            ["@@ -2,9 +2,10 @@", " b", " c", " d", "-e", "+E", " f", " g", " h", " i", " j", "+k"],
            "changes whose context lines meet share a part"
        );
        assert!(!change.secret());
        let far = of("version", "flows/x.vjs", "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n", "0\n2\n3\n4\n5\n6\n7\n8\n9\n11\n").unwrap();
        assert_eq!(
            shown(&far),
            ["@@ -1,4 +1,4 @@", "-1", "+0", " 2", " 3", " 4", "@@ -7,4 +7,4 @@", " 7", " 8", " 9", "-10", "+11"]
        );
        // a run of changes reads removed lines first, then added ones
        let run = of("version", "f.vjs", "x\na\nb\ny\n", "x\nA\nB\ny\n").unwrap();
        assert_eq!(shown(&run), ["@@ -1,4 +1,4 @@", " x", "-a", "-b", "+A", "+B", " y"]);
    }

    #[test]
    fn a_change_shows_every_line_it_makes() {
        let before: String = (0..300).map(|i| format!("line {i}\n")).collect();
        let long = "x".repeat(20_000);
        let after: String = (0..300)
            .map(|i| if i % 2 == 0 { format!("line {i} changed\n") } else { format!("line {i}\n") })
            .chain([format!("TAIL = \"{long}\"\n")])
            .collect();
        let change = of("version", "flows/x.vjs", &before, &after).unwrap();
        let text = change.text("version", "flows/x.vjs");
        for i in (0..300).step_by(2) {
            assert!(text.contains(&format!("\n-line {i}\n")), "line {i} removed");
            assert!(text.contains(&format!("\n+line {i} changed\n")), "line {i} added");
        }
        assert!(text.ends_with(&format!("\n+TAIL = \"{long}\"")), "the long line, whole");
    }

    #[test]
    fn a_file_without_a_final_newline_says_so() {
        let change = of("version", "f.vjs", "a\nb\n", "a\nb").unwrap();
        assert_eq!(shown(&change), ["@@ -1,2 +1,2 @@", " a", "-b", "+b", "\\ No newline at end of file"]);
        let both = of("version", "f.vjs", "a\nb", "A\nb").unwrap();
        assert_eq!(shown(&both), ["@@ -1,2 +1,2 @@", "-a", "+A", " b", "\\ No newline at end of file"]);
    }

    #[test]
    fn a_change_too_big_to_read_is_refused() {
        let before: String = (0..600).map(|i| format!("{i}\n")).collect();
        let after: String = (0..600).map(|i| format!("{i} changed\n")).collect();
        let why = of("version", "f.vjs", &before, &after).unwrap_err();
        assert!(why.contains("too big to read") && why.contains("500 lines and 64 KiB"), "{why}");
        // a few long lines
        let wide = format!("A = \"{}\"\n", "y".repeat(70_000));
        let why = of("version", "f.vjs", "A = 1\n", &wide).unwrap_err();
        assert!(why.contains("too big to read"), "{why}");
        // a source past the largest
        let huge = "z\n".repeat(MAX_SOURCE);
        assert!(of("version", "f.vjs", "z\n", &huge).unwrap_err().contains("too big to read"));
        // under both bounds: 200 lines removed and 200 added, 400 shown
        let fits: String = (0..200).map(|i| format!("{i} changed\n")).collect();
        let first: String = (0..200).map(|i| format!("{i}\n")).collect();
        assert_eq!(of("version", "f.vjs", &first, &fits).unwrap().lines.len(), 401);
    }

    #[test]
    fn a_change_that_changes_nothing_is_refused() {
        let why = of("set_literal", "f.vjs", "A = 1\n", "A = 1\n").unwrap_err();
        assert!(why.contains("changes nothing"), "{why}");
    }

    /// The text a proposal keeps, read back from its lines as the panel reads
    /// it.
    fn text_of(kind: &str, file: &str, lines: &Value) -> String {
        let mut out = format!("{kind} {file}");
        for line in lines.as_array().unwrap() {
            out.push('\n');
            out.push_str(line[0].as_str().unwrap());
            for part in line[1].as_array().unwrap() {
                out.push_str(part.as_str().unwrap_or(MASK));
            }
        }
        out
    }

    #[test]
    fn the_hash_names_the_text_the_kind_and_the_file() {
        let change = of("version", "flows/x.vjs", "A = 1\n", "A = 2\n").unwrap();
        let text = change.text("version", "flows/x.vjs");
        assert_eq!(text, "version flows/x.vjs\n@@ -1,1 +1,1 @@\n-A = 1\n+A = 2");
        assert_eq!(change.sha256("version", "flows/x.vjs"), sha256_hex(&text));
        assert_eq!(sha256_hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assert_ne!(change.sha256("version", "flows/y.vjs"), change.sha256("version", "flows/x.vjs"));
        assert_ne!(change.sha256("set_literal", "flows/x.vjs"), change.sha256("version", "flows/x.vjs"));
        // what a proposal keeps reads back as the same text
        let kept = change.json("version", "flows/x.vjs");
        assert_eq!(text_of("version", "flows/x.vjs", &kept["lines"]), text);
        assert_eq!(kept["sha256"], change.sha256("version", "flows/x.vjs"));
        // a masked part reads as `hidden`, the raw text as it is
        let rlo = '\u{202E}';
        let secret = of("version", "s.vjs", "API_TOKEN = \"t-1\"\n", &format!("API_TOKEN = \"t-2\"\nB = \"x{rlo}y\"\n")).unwrap();
        let kept = secret.json("version", "s.vjs");
        let text = text_of("version", "s.vjs", &kept["lines"]);
        assert_eq!(text, format!("version s.vjs\n@@ -1,1 +1,2 @@\n-API_TOKEN = hidden\n+API_TOKEN = hidden\n+B = \"x{rlo}y\""));
        assert_eq!(kept["sha256"], sha256_hex(&text));
        assert_eq!(kept["lines"][1], json!(["-", ["API_TOKEN = ", null], true]));
        assert_eq!(kept["lines"][3], json!(["+", [format!("B = \"x{rlo}y\"")]]));
        assert_eq!(kept["secret"], true);
    }

    #[test]
    fn a_value_the_panel_masks_stays_masked_and_says_it_changes() {
        let before = "API_TOKEN = \"tok-old-1\"\nPREFIX = \"a\"\nCONN = {user: \"u\", password: \"pw-old-2\"}\n\
                      HDR = {name: \"Authorization\", value: \"Bearer old-3\"}\nHDRS = [{name: \"X-Api-Key\", value: \"k-old-4\"}]\n\
                      DEEP = {db: {secret: \"s-old-5\"}, host: \"h\"}\nPATHS = {\"auth.pass\": \"p-old-6\"}\n";
        let after = "API_TOKEN = \"tok-new-1\"\nPREFIX = \"b\"\nCONN = {user: \"u\", password: \"pw-new-2\"}\n\
                     HDR = {name: \"Authorization\", value: \"Bearer new-3\"}\nHDRS = [{name: \"X-Api-Key\", value: \"k-new-4\"}]\n\
                     DEEP = {db: {secret: \"s-new-5\"}, host: \"h\"}\nPATHS = {\"auth.pass\": \"p-new-6\"}\n";
        let change = of("version", "services/x.vjs", before, after).unwrap();
        let text = change.text("version", "services/x.vjs");
        for value in ["tok-", "pw-", "Bearer", "k-old", "k-new", "s-old", "s-new", "p-old", "p-new"] {
            assert!(!text.contains(value), "{value} shows: {text}");
        }
        assert!(change.secret());
        let lines = shown(&change);
        for line in [
            "-API_TOKEN = <hidden> [secret changes]",
            "+API_TOKEN = <hidden> [secret changes]",
            "-PREFIX = \"a\"",
            "+PREFIX = \"b\"",
            "+CONN = {user: \"u\", password: <hidden>} [secret changes]",
            "+HDR = {name: \"Authorization\", value: <hidden>} [secret changes]",
            "+HDRS = <hidden> [secret changes]",
            "+DEEP = {db: <hidden>, host: \"h\"} [secret changes]",
            "+PATHS = {\"auth.pass\": <hidden>} [secret changes]",
        ] {
            assert!(lines.iter().any(|l| l == line), "{line} in {lines:?}");
        }
        // nothing to mask, nothing said
        let plain = of("version", "services/x.vjs", "PREFIX = \"a\"\n", "PREFIX = \"b\"\n").unwrap();
        assert!(!plain.secret());
        // a context line keeps its mask
        let around = of("version", "s.vjs", "API_TOKEN = \"t-5\"\nA = 1\n", "API_TOKEN = \"t-5\"\nA = 2\n").unwrap();
        assert_eq!(shown(&around), ["@@ -1,2 +1,2 @@", " API_TOKEN = <hidden>", "-A = 1", "+A = 2"]);
        assert!(!around.secret(), "the masked value did not change");
        // a line that changes beside a masked value that stays: masked, and no secret changes
        let beside = of("version", "s.vjs", "CONN = {user: \"u\", password: \"p-7\"}\n", "CONN = {user: \"v\", password: \"p-7\"}\n").unwrap();
        assert_eq!(
            shown(&beside),
            ["@@ -1,1 +1,1 @@", "-CONN = {user: \"u\", password: <hidden>}", "+CONN = {user: \"v\", password: <hidden>}"]
        );
        // a literal over several lines is masked on each of them
        let tall = of("version", "s.vjs", "A = 1\nCREDS = {\n  user: \"u\",\n  password: \"p-8\"\n}\n", "A = 2\nCREDS = {\n  user: \"u\",\n  password: \"p-9\"\n}\n").unwrap();
        let text = tall.text("version", "s.vjs");
        assert!(!text.contains("p-8") && !text.contains("p-9"), "{text}");
        assert!(shown(&tall).contains(&"+  password: <hidden> [secret changes]".to_string()), "{:?}", shown(&tall));
        assert!(shown(&tall).contains(&" }".to_string()), "the closing brace is not masked: {:?}", shown(&tall));
        // a set_literal of a credential
        let set = of("set_literal", "s.vjs", "API_KEY = \"k-10\"\n", "API_KEY = \"k-11\"\n").unwrap();
        assert!(set.secret() && !set.text("set_literal", "s.vjs").contains("k-1"));
    }

    #[test]
    fn the_escapes_take_what_can_hide_or_reorder_a_line() {
        for c in [
            '\u{202E}', '\u{202D}', '\u{202A}', '\u{2066}', '\u{2067}', '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}',
            '\u{061C}', '\u{200B}', '\u{200C}', '\u{200D}', '\u{2060}', '\u{FEFF}', '\u{00AD}', '\u{0000}', '\u{0009}',
            '\u{000D}', '\u{001B}', '\u{007F}', '\u{0085}', '\u{00A0}', '\u{2028}', '\u{2029}', '\u{3000}', '\u{3164}',
            '\u{E0041}', '\u{E0100}', '\u{FE0F}', '\u{E000}', '\u{10FFFD}', '\u{180E}', '\u{1D173}',
        ] {
            assert!(escaped(c), "U+{:04X}", c as u32);
        }
        for c in ['a', ' ', '\n', 'é', '中', 'ß', '€', '😀', '{', '\\', 'א', 'ع'] {
            assert!(!escaped(c), "U+{:04X}", c as u32);
        }
    }

    #[test]
    fn the_panel_escapes_what_the_table_names() {
        let class = regex::Regex::new(&escaped_class()).expect("the class compiles");
        let mut checked = 0;
        let mut check = |cp: u32| {
            if let Some(c) = char::from_u32(cp) {
                assert_eq!(class.is_match(c.encode_utf8(&mut [0; 4])), escaped(c), "U+{cp:04X}");
                checked += 1;
            }
        };
        for cp in 0..0x3200 {
            check(cp);
        }
        for &(from, to) in ESCAPED {
            for cp in [from.saturating_sub(1), from, to, to + 1] {
                check(cp);
            }
        }
        assert!(checked > 0x3000);
    }

    /// The edits rebuild `b` from `a`, and take as few lines as the longest
    /// common subsequence allows.
    #[test]
    fn the_diff_is_a_shortest_edit() {
        let mut seed: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..400 {
            let (n, m) = ((next() % 12) as usize, (next() % 12) as usize);
            let words = ["a", "b", "c", "d"];
            let a: Vec<&str> = (0..n).map(|_| words[(next() % 4) as usize]).collect();
            let b: Vec<&str> = (0..m).map(|_| words[(next() % 4) as usize]).collect();
            let found = edits(&a, &b, 100).expect("within the bound");
            let mut rebuilt = Vec::new();
            let (mut i, mut j) = (0, 0);
            for e in &found {
                match *e {
                    Edit::Same(x, y) => {
                        assert_eq!((x, y), (i, j));
                        assert_eq!(a[x], b[y]);
                        rebuilt.push(b[y]);
                        i += 1;
                        j += 1;
                    }
                    Edit::Del(x) => {
                        assert_eq!(x, i);
                        i += 1;
                    }
                    Edit::Ins(y) => {
                        assert_eq!(y, j);
                        rebuilt.push(b[y]);
                        j += 1;
                    }
                }
            }
            assert_eq!((i, j), (n, m));
            assert_eq!(rebuilt, b);
            let mut lcs = vec![vec![0usize; m + 1]; n + 1];
            for x in (0..n).rev() {
                for y in (0..m).rev() {
                    lcs[x][y] = if a[x] == b[y] { lcs[x + 1][y + 1] + 1 } else { lcs[x + 1][y].max(lcs[x][y + 1]) };
                }
            }
            let changed = found.iter().filter(|e| !matches!(e, Edit::Same(..))).count();
            assert_eq!(changed, n + m - 2 * lcs[0][0], "{a:?} -> {b:?}");
        }
        assert_eq!(edits(&["a"; 10], &["b"; 10], 5), None, "past the bound");
        assert_eq!(edits(&["a"; 1], &["a"; 9], 5), None, "past the bound by length alone");
    }
}
