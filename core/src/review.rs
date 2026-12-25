//! What a person reads before approving a change (ADR-0024, amended
//! 2026-12-03): a line diff of what approving writes against what it
//! replaces, every line of it, a value the panel masks still masked, and the
//! SHA-256 of that text, which the approval carries back. A change never
//! changes a value the panel masks, nor which of two definitions of one runs:
//! what is masked cannot be read, so it is not approved. The panel shows the text raw, with the characters that could
//! hide or reorder a line shown as escapes ([`ESCAPED`], injected into the
//! page). ADR-0045's action card takes the same pieces: raw text, the escapes,
//! an approval bound to a SHA-256.

use crate::vjs::{Spanned, Tok};
use serde_json::{json, Map, Value};
use std::collections::{BTreeSet, HashMap};

/// The most lines a change shows. Past it a change is too big to read before
/// approving it, and the proposal is refused (about ten screens).
pub const MAX_LINES: usize = 500;
/// The most bytes a change's text holds, for the same reason: a few long
/// lines can be too much to read as well.
pub const MAX_BYTES: usize = 64 * 1024;
/// The largest source a change is computed from, and the most code a call
/// takes.
pub const MAX_SOURCE: usize = 1024 * 1024;
/// Unchanged lines shown around a change.
const CONTEXT: usize = 3;
/// What a masked part reads as in the text an approval names.
pub const MASK: &str = "hidden";

/// The characters a reviewed text shows as escapes, so that none of them can
/// hide or reorder what a line says: the control characters but the newline,
/// every format character (the bidirectional controls among them), the
/// characters that print nothing (zero-width ones, fillers, tags, variation
/// selectors), the spaces other than the ASCII one, the line and paragraph
/// separators, private use, the object and replacement characters, and the
/// noncharacters of the first plane. Inclusive ranges of code points.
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
    (0xFFF0, 0xFFFF),    // specials: interlinear annotation, the object and replacement characters, noncharacters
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

    /// The change as a proposal keeps it: each line `[op, parts]`.
    pub fn json(&self, kind: &str, file: &str) -> Value {
        let lines: Vec<Value> = self.lines.iter().map(|line| json!([line.op.to_string(), line.parts])).collect();
        json!({"lines": lines, "sha256": self.sha256(kind, file)})
    }
}

/// SHA-256 in lowercase hex.
pub fn sha256_hex(text: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, text.as_bytes());
    digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// The change from `before`, what approving replaces, to `after`, what it
/// writes. Refused when it changes nothing, when it changes a value the panel
/// masks (read on the values themselves, not on what is shown), or when it is
/// too big to read ([`MAX_LINES`], [`MAX_BYTES`]).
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
    // one that the parser refuses has both read from their tokens: two ways of
    // reading would find a change where there is none
    let (read_before, read_after) = (crate::vjs::parse(before).ok(), crate::vjs::parse(after).ok());
    let both = read_before.is_some() && read_after.is_some();
    let a_held = hidden(before, read_before.as_ref().filter(|_| both));
    let b_held = hidden(after, read_after.as_ref().filter(|_| both));
    if a_held.over || b_held.over {
        return Err(format!(
            "the change is too large to be read here: a review reads at most {} MiB of the paths of \
             a file's values, and a path of at most {} KiB (ADR-0024). Propose it in smaller parts, or \
             change the file in the repository",
            PATHS_MAX >> 20,
            PATH_MAX >> 10
        ));
    }
    let changed = changed_values(&a_held, &b_held);
    if !changed.is_empty() {
        // the first few paths, so that a large source gives a short answer
        let named = match changed.len() {
            0..=8 => changed.join(", "),
            n => format!("{}, and {} more", changed[..8].join(", "), n - 8),
        };
        return Err(format!(
            "the proposal changes a value the panel masks, a credential, or which of its definitions \
             runs ({named}): the person approving a proposal could not read it, so no proposal \
             changes one. A person changes a credential in the secret store or in the repository \
             (ADR-0017, ADR-0024)"
        ));
    }
    let (a, b) = (lines(before), lines(after));
    let (a_ids, b_ids) = interned(&a, &b);
    let edits = edits(&a_ids, &b_ids, MAX_LINES).ok_or_else(|| too_big(format!("more than {MAX_LINES} lines change")))?;
    let spans = |hidden: &[Masked]| -> Vec<(usize, usize)> { hidden.iter().map(|m| m.span).collect() };
    let (a_spans, b_spans) = (spans(&a_held.masked), spans(&b_held.masked));
    // each step as a line: its op, its raw text, its parts
    let steps: Vec<(char, &str, Vec<Option<String>>)> = edits
        .iter()
        .map(|step| {
            let (op, (_, raw), cuts) = match *step {
                // a line both sides hold is masked where either side masks it
                Edit::Same(i, j) => (' ', b[j], [cuts_in(a[i], &a_spans), cuts_in(b[j], &b_spans)].concat()),
                Edit::Del(i) => ('-', a[i], cuts_in(a[i], &a_spans)),
                Edit::Ins(j) => ('+', b[j], cuts_in(b[j], &b_spans)),
            };
            (op, raw, masked(raw.strip_suffix('\n').unwrap_or(raw), cuts))
        })
        .collect();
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
        });
        for (op, raw, parts) in &steps[start..end] {
            out.push(Line { op: *op, parts: parts.clone() });
            if !raw.ends_with('\n') {
                out.push(Line { op: '\\', parts: vec![Some(" No newline at end of file".into())] });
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

/// A line's text in parts, None for each masked span.
fn masked(text: &str, mut cuts: Vec<(usize, usize)>) -> Vec<Option<String>> {
    // a span that does not fall between characters masks the whole line
    if cuts.iter().any(|&(from, to)| !text.is_char_boundary(from) || !text.is_char_boundary(to)) {
        return vec![None];
    }
    cuts.sort_unstable();
    let mut parts = Vec::new();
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
        at = to;
    }
    if at < text.len() || parts.is_empty() {
        parts.push(Some(text[at..].to_string()));
    }
    parts
}

/// A value the panel masks: its path in the source (`NAME`, `NAME.key`,
/// `NAME[0].key`), and where it stands.
#[derive(Debug)]
struct Masked {
    path: String,
    span: (usize, usize),
}

/// What a source holds that decides a masked value, in the order written:
/// the values the panel masks, and each definition of a path with what it
/// reads as when the panel masks it. A definition is a line that gives a
/// name its value (`NAME = …`, a literal or not) or a key of a table. Of a
/// path defined twice, the last definition runs, and a definition of a path
/// above it replaces it whole.
#[derive(Default)]
struct Held {
    masked: Vec<Masked>,
    defs: Vec<(usize, String, Option<String>)>,
    /// The bytes of the paths kept.
    paths: usize,
    /// A path, or all of them, past what is read: the rest was not.
    over: bool,
}

/// The most bytes of paths a review keeps, and the longest path it reads: what
/// decides a value is looked up under each part of its path.
const PATHS_MAX: usize = 4 << 20;
const PATH_MAX: usize = 4 << 10;

impl Held {
    /// Room for one more path, `path`, unless the review is past what it reads.
    fn room(&mut self, path: &str) -> bool {
        self.paths += path.len();
        self.over |= path.len() > PATH_MAX || self.paths > PATHS_MAX;
        !self.over
    }
}

/// The values of a source the panel masks (ADR-0017), each at its own value:
/// in a literal, a string whose path names a credential, by the literal's
/// name or by a key on the way to it (`auth.pass` read part by part), or that
/// is the value of a pair that names one. A flag, a number and null are never
/// masked, and a table or a list is never masked whole: the rest of it shows.
/// Without `program` (the parser refuses a side of the change, which may be
/// what a proposal replaces) each literal given to an UPPERCASE name is read
/// from the tokens, wherever it stands. A source that has no tokens has no
/// literal to mask.
fn hidden(src: &str, program: Option<&crate::vjs::Program>) -> Held {
    use crate::record::{key_hides, masks_in};
    let Ok(toks) = crate::vjs::lex(src) else { return Held::default() };
    let mut held = Held::default();
    // each line that gives a name its value, a literal or not
    let mut line_start = true;
    for (i, t) in toks.iter().enumerate() {
        if let Tok::Ident(name) = &t.tok {
            let gives = crate::vjs::is_upper_name(name) && toks.get(i + 1).map(|n| &n.tok) == Some(&Tok::Eq);
            if gives && (line_start || program.is_none()) && held.room(name) {
                held.defs.push((t.pos, name.clone(), None));
                if program.is_none() {
                    if let Some(literal) = (Reader { src, toks: &toks, i: i + 2, depth: 0 }).literal() {
                        walk(src, &literal, key_hides(name), name.clone(), &mut held);
                    }
                }
            }
        }
        line_start = t.tok == Tok::Newline;
    }
    for entry in program.iter().flat_map(|program| &program.surface) {
        let read = toks.binary_search_by_key(&entry.value_span.0, |t| t.pos).ok().and_then(|at| {
            Reader { src, toks: &toks, i: at, depth: 0 }.literal()
        });
        match read {
            Some(literal) => walk(src, &literal, key_hides(&entry.name), entry.name.clone(), &mut held),
            // read as the parser reads it, a literal always is; if one is
            // not, a literal that may hold a credential is masked whole
            None if (key_hides(&entry.name) || masks_in(&entry.value)) && held.room(&entry.name) => {
                let (from, to) = entry.value_span;
                let to = from + src[from..to.min(src.len())].trim_end().len();
                held.defs.push((from, entry.name.clone(), Some(src[from..to].to_string())));
                held.masked.push(Masked { path: entry.name.clone(), span: (from, to) });
            }
            None => {}
        }
    }
    given(src, &toks, &mut held);
    held.defs.sort_by_key(|&(at, ..)| at);
    held
}

/// The strings that the code gives to a name that reads as a credential's
/// (`apiToken = "…"`, `TOKEN = "…" + ""`, `{password: f"…"}`), literal or
/// not: a name and its value are a pair, as the record masks one.
fn given(src: &str, toks: &[Spanned], held: &mut Held) {
    use crate::record::path_hides;
    // whether each token stands inside an open bracket: the `:` of a pair
    // does, the one that opens a block does not
    let bracketed: Vec<bool> = toks
        .iter()
        .scan(0usize, |depth, t| {
            match t.tok {
                Tok::LParen | Tok::LBrack | Tok::LBrace => *depth += 1,
                Tok::RParen | Tok::RBrack | Tok::RBrace => *depth = depth.saturating_sub(1),
                _ => {}
            }
            Some(*depth > 0)
        })
        .collect();
    let mut i = 0;
    while i < toks.len() {
        let assigns = toks[i].tok == Tok::Eq;
        if !assigns && (toks[i].tok != Tok::Colon || !bracketed[i]) {
            i += 1;
            continue;
        }
        let (start, name) = name_before(toks, i, assigns);
        i += 1;
        if !path_hides(&name) {
            continue;
        }
        // an assignment is a definition of its name, whatever it gives
        if assigns && held.room(&name) {
            held.defs.push((start, name.clone(), None));
        }
        let end = expression_end(toks, i);
        for at in i..end {
            let t = &toks[at];
            let (to, value) = match &t.tok {
                Tok::Str(text) if !names_something(toks, at) => {
                    let Ok((_, to)) = crate::vjs::lex_string(src, t.pos) else { continue };
                    (to, text.clone())
                }
                Tok::FStr(_) => {
                    let Ok((_, to)) = crate::vjs::lex_fstring(src, t.pos + 1, 0) else { continue };
                    (to, src[t.pos..to].to_string())
                }
                _ => continue,
            };
            if held.masked.iter().any(|m| m.span.0 <= t.pos && t.pos < m.span.1) {
                continue;
            }
            if !held.room(&name) {
                return;
            }
            held.defs.push((t.pos, name.clone(), Some(value)));
            held.masked.push(Masked { path: name.clone(), span: (t.pos, to) });
        }
        i = end;
    }
}

/// The name that the `=` or `:` at `at` gives a value to, and where it
/// starts: the whole path of an assignment (`auth.token`), the key of a
/// document.
fn name_before(toks: &[Spanned], at: usize, assigns: bool) -> (usize, String) {
    let mut parts = Vec::new();
    let mut start = toks[at].pos;
    let mut i = at;
    while i > 0 {
        let t = &toks[i - 1];
        let word = match &t.tok {
            Tok::Str(text) if !assigns => Some(text.clone()),
            tok => crate::vjs::word_of(tok),
        };
        let Some(word) = word else { break };
        parts.push(word);
        start = t.pos;
        if !assigns || i < 2 || toks[i - 2].tok != Tok::Dot {
            break;
        }
        i -= 2;
    }
    parts.reverse();
    (start, parts.join("."))
}

/// Where the expression that starts at `from` ends: at the end of its line,
/// unless an operator or an open bracket takes it further, at a comma or a
/// bracket of what holds it, or at the next statement of the line.
fn expression_end(toks: &[Spanned], from: usize) -> usize {
    let mut depth = 0usize;
    for (i, t) in toks.iter().enumerate().skip(from) {
        match t.tok {
            Tok::LParen | Tok::LBrack | Tok::LBrace => depth += 1,
            Tok::RParen | Tok::RBrack | Tok::RBrace if depth > 0 => depth -= 1,
            Tok::RParen | Tok::RBrack | Tok::RBrace => return i,
            _ if depth > 0 => {}
            Tok::Comma => return i,
            Tok::Newline if i > from && !goes_on(&toks[i - 1].tok) => return i,
            Tok::Emit | Tok::Invoke | Tok::If | Tok::For | Tok::Respond | Tok::Source | Tok::Tool | Tok::Driver
            | Tok::Api | Tok::End | Tok::Else | Tok::Elif
                if i > from =>
            {
                return i;
            }
            Tok::Ident(_) if i > from && toks.get(i + 1).is_some_and(|n| n.tok == Tok::Eq) => return i,
            _ => {}
        }
    }
    toks.len()
}

/// Whether a line that ends in this token goes on to the next one.
fn goes_on(tok: &Tok) -> bool {
    use Tok::*;
    matches!(tok, Eq | Colon | Plus | Minus | Star | Slash | EqEq | Ne | Lt | Le | Gt | Ge | QQ | And | Or | Not)
}

/// Whether the string at `at` names something and is no value: a secret of the
/// store, the service of an `invoke`, a key of a document or of an index.
fn names_something(toks: &[Spanned], at: usize) -> bool {
    let before = |back: usize| at.checked_sub(back).map(|i| &toks[i].tok);
    let after = toks.get(at + 1).map(|t| &t.tok);
    let secret = before(1) == Some(&Tok::LParen) && matches!(before(2), Some(Tok::Ident(f)) if f == "secret");
    let index = before(1) == Some(&Tok::LBrack)
        && after == Some(&Tok::RBrack)
        && matches!(before(2), Some(Tok::Ident(_) | Tok::RBrack | Tok::RParen));
    secret || index || before(1) == Some(&Tok::Invoke) || after == Some(&Tok::Colon)
}

/// A source as a queue shows a candidate: each value that its change masks
/// reads as `mark`.
pub(crate) fn without_credentials(src: &str, mark: &str) -> String {
    let program = crate::vjs::parse(src).ok();
    let held = hidden(src, program.as_ref());
    // not read to its end: what it holds after is not known
    if held.over {
        return mark.to_string();
    }
    let mut spans: Vec<(usize, usize)> = held.masked.iter().map(|m| m.span).collect();
    spans.sort_unstable();
    let mut out = String::new();
    let mut at = 0;
    for (from, to) in spans {
        if from >= at {
            let (Some(kept), true) = (src.get(at..from), src.is_char_boundary(to)) else { return mark.to_string() };
            out.push_str(kept);
            out.push_str(mark);
        }
        at = at.max(to);
    }
    out.push_str(src.get(at..).unwrap_or_default());
    out
}

/// A literal as its source writes it: a string, where it stands and what it
/// reads as; another scalar; a list; a table, its keys in the order written,
/// each with where it stands.
enum Literal {
    Str((usize, usize), String),
    Scalar,
    /// Nested past `CODE_DEPTH`, so not read, and holding a string: where it
    /// stands. One with no string has nothing to mask.
    Deep((usize, usize)),
    List(Vec<Literal>),
    Table(Vec<(usize, String, Literal)>),
}

/// The tokens of a literal, read as the parser reads one
/// (`Parser::literal_value`).
struct Reader<'a> {
    src: &'a str,
    toks: &'a [Spanned],
    i: usize,
    /// The brackets the literal being read is in.
    depth: usize,
}

impl Reader<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.i).map(|t| &t.tok)
    }

    fn skip_newlines(&mut self) {
        while self.peek() == Some(&Tok::Newline) {
            self.i += 1;
        }
    }

    /// After an item of a list or a table: the newlines, and one comma.
    fn separator(&mut self) {
        self.skip_newlines();
        if self.peek() == Some(&Tok::Comma) {
            self.i += 1;
            self.skip_newlines();
        }
    }

    /// A list or a table past the levels the parser reads: passed over with
    /// no recursion, to the bracket that closes it.
    fn pass_over(&mut self) -> Option<Literal> {
        let from = self.toks[self.i - 1].pos;
        let (mut open, mut text) = (1usize, false);
        while open > 0 {
            let at = self.toks.get(self.i)?;
            self.i += 1;
            match at.tok {
                Tok::LBrack | Tok::LBrace => open += 1,
                Tok::RBrack | Tok::RBrace => open -= 1,
                Tok::Str(_) => text = true,
                _ => {}
            }
        }
        let to = self.toks[self.i - 1].pos + 1;
        Some(if text { Literal::Deep((from, to)) } else { Literal::Scalar })
    }

    fn literal(&mut self) -> Option<Literal> {
        let at = self.toks.get(self.i)?;
        self.i += 1;
        match &at.tok {
            Tok::Str(text) => {
                let (_, end) = crate::vjs::lex_string(self.src, at.pos).ok()?;
                Some(Literal::Str((at.pos, end), text.clone()))
            }
            Tok::Num(_) | Tok::BadNum(_) | Tok::True | Tok::False | Tok::Null => Some(Literal::Scalar),
            Tok::Minus => match self.peek()? {
                Tok::Num(_) | Tok::BadNum(_) => {
                    self.i += 1;
                    Some(Literal::Scalar)
                }
                _ => None,
            },
            Tok::LBrack | Tok::LBrace if self.depth >= crate::vjs::CODE_DEPTH => self.pass_over(),
            Tok::LBrack => {
                self.depth += 1;
                let mut items = Vec::new();
                self.skip_newlines();
                while self.peek()? != &Tok::RBrack {
                    items.push(self.literal()?);
                    self.separator();
                }
                self.i += 1;
                self.depth -= 1;
                Some(Literal::List(items))
            }
            Tok::LBrace => {
                self.depth += 1;
                let mut entries = Vec::new();
                self.skip_newlines();
                while self.peek()? != &Tok::RBrace {
                    let key = crate::vjs::word_of(self.peek()?)?;
                    let at = self.toks[self.i].pos;
                    self.i += 1;
                    if self.peek()? != &Tok::Colon {
                        return None;
                    }
                    self.i += 1;
                    entries.push((at, key, self.literal()?));
                    self.separator();
                }
                self.i += 1;
                self.depth -= 1;
                Some(Literal::Table(entries))
            }
            _ => None,
        }
    }
}

/// The masked values of a literal at `path`, `under` a credential's name,
/// and the keys of its tables, each a definition of its path.
fn walk(src: &str, literal: &Literal, under: bool, path: String, held: &mut Held) {
    use crate::record::{pair_named, pair_value, path_hides};
    if held.over || path.len() > PATH_MAX {
        held.over = true;
        return;
    }
    match literal {
        Literal::Str(span, value) if under => {
            if !held.room(&path) {
                return;
            }
            held.defs.push((span.0, path.clone(), Some(value.clone())));
            held.masked.push(Masked { path, span: *span });
        }
        Literal::Str(..) | Literal::Scalar => {}
        Literal::Deep(span) => {
            if !held.room(&path) {
                return;
            }
            held.defs.push((span.0, path.clone(), Some(src[span.0..span.1].to_string())));
            held.masked.push(Masked { path, span: *span });
        }
        Literal::List(items) => {
            for (i, item) in items.iter().enumerate() {
                walk(src, item, under, format!("{path}[{i}]"), held);
            }
        }
        Literal::Table(entries) => {
            // a pair names its credential in a value: {name: "Authorization", value: …}
            let table: Map<String, Value> = entries
                .iter()
                .map(|(_, key, value)| match value {
                    Literal::Str(_, text) => (key.clone(), Value::String(text.clone())),
                    _ => (key.clone(), Value::Null),
                })
                .collect();
            let named = pair_named(&table);
            for (at, key, value) in entries {
                let under = under || path_hides(key) || (named && pair_value(key));
                let plain = !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
                let path = if plain { format!("{path}.{key}") } else { format!("{path}[{}]", json!(key)) };
                if !held.room(&path) {
                    return;
                }
                held.defs.push((*at, path.clone(), None));
                walk(src, value, under, path, held);
            }
        }
    }
}

/// The paths of masked values that the change from one source to the other
/// changes: what decides each one, the definitions of its path and of the
/// paths above it in the order written, with the masked values among them.
/// A value changed, added, removed or moved to another path counts, and so
/// does a definition moved, added or removed where a path is defined twice:
/// which one runs can change, and the person approving could not see it.
fn changed_values(before: &Held, after: &Held) -> Vec<String> {
    let (was, now) = (by_path(before), by_path(after));
    let paths: BTreeSet<&str> = before.masked.iter().chain(&after.masked).map(|m| m.path.as_str()).collect();
    paths.into_iter().filter(|path| deciding(&was, path) != deciding(&now, path)).map(str::to_string).collect()
}

/// The definitions of a source by path, each with where it stands and what
/// it reads as.
type ByPath<'h> = HashMap<&'h str, Vec<(usize, Option<&'h str>)>>;

fn by_path(held: &Held) -> ByPath<'_> {
    let mut by = ByPath::new();
    for (at, path, value) in &held.defs {
        by.entry(path.as_str()).or_default().push((*at, value.as_deref()));
    }
    by
}

/// What decides the value at a path: the definitions of the path and of each
/// path above it (`NAME` and `NAME.auth` above `NAME.auth.token`), in the
/// order written, without where they stand, so that a move of another line
/// changes nothing.
fn deciding<'h, 'p>(by: &ByPath<'h>, path: &'p str) -> Vec<(&'p str, Option<&'h str>)> {
    let above = path.char_indices().filter(|&(_, c)| c == '.' || c == '[').map(|(i, _)| &path[..i]);
    let mut defs: Vec<(usize, &'p str, Option<&'h str>)> = above
        .chain([path])
        .flat_map(|at| by.get(at).into_iter().flatten().map(move |&(pos, value)| (pos, at, value)))
        .collect();
    defs.sort_by_key(|&(pos, ..)| pos);
    defs.into_iter().map(|(_, at, value)| (at, value)).collect()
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
                format!("{}{text}", l.op)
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

    /// A source's lines as a change shows them, a masked value as `<hidden>`.
    fn masked_lines(src: &str) -> Vec<String> {
        let program = crate::vjs::parse(src).ok();
        let spans: Vec<(usize, usize)> = hidden(src, program.as_ref()).masked.iter().map(|m| m.span).collect();
        lines(src)
            .into_iter()
            .map(|line| {
                let text = line.1.strip_suffix('\n').unwrap_or(line.1);
                masked(text, cuts_in(line, &spans)).iter().map(|p| p.as_deref().unwrap_or("<hidden>")).collect()
            })
            .collect()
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
        let secret = of("version", "s.vjs", "API_TOKEN = \"t-1\"\n", &format!("API_TOKEN = \"t-1\"\nB = \"x{rlo}y\"\n")).unwrap();
        let kept = secret.json("version", "s.vjs");
        let text = text_of("version", "s.vjs", &kept["lines"]);
        assert_eq!(text, format!("version s.vjs\n@@ -1,1 +1,2 @@\n API_TOKEN = hidden\n+B = \"x{rlo}y\""));
        assert_eq!(kept["sha256"], sha256_hex(&text));
        assert_eq!(kept["lines"][1], json!([" ", ["API_TOKEN = ", null]]));
        assert_eq!(kept["lines"][2], json!(["+", [format!("B = \"x{rlo}y\"")]]));
    }

    #[test]
    fn a_name_that_reads_as_a_credential_masks_what_the_code_gives_it() {
        for (given, shown) in [
            ("apiToken = \"s-1\"", "apiToken = <hidden>"),
            ("TOKEN = \"s-1\" LIMIT = 1", "TOKEN = <hidden> LIMIT = 1"),
            ("TOKEN = \"s-1\" + \"\"", "TOKEN = <hidden> + <hidden>"),
            ("TOKEN = f\"a {event[\"id\"]} b\" # note", "TOKEN = <hidden> # note"),
            ("auth.password = lower(event.x) + \"s-1\"", "auth.password = lower(event.x) + <hidden>"),
            ("password = \n  \"s-1\"", "password = |  <hidden>"),
            ("emit \"vx.out\", {token: \"s-1\", b: \"c\"}", "emit \"vx.out\", {token: <hidden>, b: \"c\"}"),
            ("token = invoke \"auth/login\", {user: \"u\"}", "token = invoke \"auth/login\", {user: \"u\"}"),
            ("token = secret(\"partner/key\")", "token = secret(\"partner/key\")"),
            ("password = event[\"password\"]", "password = event[\"password\"]"),
            ("note = \"s-1\"", "note = \"s-1\""),
        ] {
            assert_eq!(masked_lines(given).join("|"), shown, "{given}");
        }
        // what is masked is not read, so no proposal changes it
        for (before, after) in [
            ("apiToken = \"s-1\"\n", "apiToken = \"s-2\"\n"),
            ("apiToken = \"s-1\"\n", "note = \"s-1\"\n"),
            ("apiToken = \"s-1\"\n", "apiToken = \"s-1\"\napiToken = event.t\n"),
        ] {
            assert!(of("version", "f.vjs", before, after).unwrap_err().contains("apiToken"), "{after}");
        }
        assert!(of("version", "f.vjs", "apiToken = \"s-1\"\nA = 1\n", "apiToken = \"s-1\"\nA = 2\n").is_ok());
    }

    #[test]
    fn a_candidate_is_shown_without_the_credentials_its_change_masks() {
        let src = "API_TOKEN = \"s-1\"\napiKey = \"é-2\" + \"\"\nA = \"kept\"\n";
        assert_eq!(
            without_credentials(src, "<masked>"),
            "API_TOKEN = <masked>\napiKey = <masked> + <masked>\nA = \"kept\"\n"
        );
    }

    #[test]
    fn the_colon_that_opens_a_block_is_no_pair() {
        for src in [
            "if token:\n    remember \"k\" for \"1d\"\nend\n",
            "if token:\n    try:\n        x = \"a\"\n    catch e:\n        y = \"b\"\n    end\nend\n",
            "if event.token:\n    emit \"vx.out\", {n: \"a\"}\nend\n",
            "if a:\n    x = 1\nelif token:\n    x = 2\nelse:\n    remember \"k\" for \"1d\"\nend\n",
        ] {
            assert!(crate::vjs::parse(src).is_ok(), "{src}");
            assert_eq!(without_credentials(src, "<masked>"), src);
        }
        let src = "if event.ok:\n    emit \"vx.out\", {\n        user: \"u\",\n        password:\n            \"p-1\",\n    }\n    \
                   invoke login(password: \"p-2\")\nend\n";
        assert_eq!(without_credentials(src, "<masked>"), src.replace("\"p-1\"", "<masked>").replace("\"p-2\"", "<masked>"));
    }

    #[test]
    fn a_flag_a_number_and_null_show_under_a_credential_name() {
        let before = "REQUIRE_AUTH = true\nPASSWORD_MIN_LENGTH = 12\nAPI_KEY = null\nAUTH = {user: \"u-1\", retries: 3, pin: -4}\n";
        let after = "REQUIRE_AUTH = false\nPASSWORD_MIN_LENGTH = 1\nAPI_KEY = null\nAUTH = {user: \"u-1\", retries: 5, pin: -4}\n";
        let change = of("set_literal", "flows/hook.vjs", before, after).unwrap();
        assert_eq!(
            shown(&change),
            [
                "@@ -1,4 +1,4 @@",
                "-REQUIRE_AUTH = true",
                "-PASSWORD_MIN_LENGTH = 12",
                "+REQUIRE_AUTH = false",
                "+PASSWORD_MIN_LENGTH = 1",
                " API_KEY = null",
                "-AUTH = {user: <hidden>, retries: 3, pin: -4}",
                "+AUTH = {user: <hidden>, retries: 5, pin: -4}",
            ]
        );
    }

    #[test]
    fn a_credential_is_masked_at_its_own_value_and_the_rest_shows() {
        let src = "API_TOKEN = \"tok-1\"\nPREFIX = \"a\"\nCONN = {user: \"u\", password: \"pw-2\"}\n\
                   HDR = {name: \"Authorization\", value: \"Bearer b-3\"}\nHDRS = [{name: \"X-Api-Key\", value: \"k-4\"}, {name: \"Accept\", value: \"json\"}]\n\
                   DEEP = {db: {secret: \"s-5\", port: 5432}, host: \"h\"}\nPATHS = {\"auth.pass\": \"p-6\"}\n\
                   ENDPOINTS = [{url: \"https://ok.example/in\", token: \"t-7\"}]\nACCESS_TOKEN = [\"t-8\", 9]\n";
        let shown_lines = masked_lines(src);
        assert_eq!(
            shown_lines,
            [
                "API_TOKEN = <hidden>",
                "PREFIX = \"a\"",
                "CONN = {user: \"u\", password: <hidden>}",
                "HDR = {name: \"Authorization\", value: <hidden>}",
                "HDRS = [{name: \"X-Api-Key\", value: <hidden>}, {name: \"Accept\", value: \"json\"}]",
                "DEEP = {db: {secret: <hidden>, port: 5432}, host: \"h\"}",
                "PATHS = {\"auth.pass\": <hidden>}",
                "ENDPOINTS = [{url: \"https://ok.example/in\", token: <hidden>}]",
                "ACCESS_TOKEN = [<hidden>, 9]",
            ]
        );
        // a change beside them shows them so, and the text it names holds none of them
        let change = of("version", "services/x.vjs", src, &src.replace("PREFIX = \"a\"", "PREFIX = \"b\"")).unwrap();
        let text = change.text("version", "services/x.vjs");
        assert!(text.contains("\n CONN = {user: \"u\", password: hidden}"), "{text}");
        for value in ["tok-1", "pw-2", "b-3", "k-4", "s-5", "p-6", "t-7", "t-8"] {
            assert!(!text.contains(value), "{value} shows: {text}");
        }
        // a literal over several lines is masked on each line, at its own value
        let tall = "A = 1\nCREDS = {\n  user: \"u\",\n  password: \"p-8\"\n}\n";
        let change = of("version", "s.vjs", tall, &tall.replace("A = 1", "A = 2")).unwrap();
        assert_eq!(shown(&change), ["@@ -1,4 +1,4 @@", "-A = 1", "+A = 2", " CREDS = {", "   user: \"u\",", "   password: <hidden>"]);
        // a context line keeps its mask
        let around = of("version", "s.vjs", "API_TOKEN = \"t-5\"\nA = 1\n", "API_TOKEN = \"t-5\"\nA = 2\n").unwrap();
        assert_eq!(shown(&around), ["@@ -1,2 +1,2 @@", " API_TOKEN = <hidden>", "-A = 1", "+A = 2"]);
    }

    #[test]
    fn a_change_to_a_masked_value_is_refused_on_the_values_themselves() {
        let refused = |before: &str, after: &str| of("version", "s.vjs", before, after).err();
        let why = refused("WEBHOOK_URL = \"https://hooks.example/a\"\n", "WEBHOOK_URL = \"https://elsewhere.example/b\"\n").unwrap();
        assert!(why.contains("changes a value the panel masks") && why.contains("(WEBHOOK_URL)"), "{why}");
        assert!(why.contains("secret store") && why.contains("repository"), "{why}");
        assert!(!why.contains("hooks.example") && !why.contains("elsewhere"), "a refusal never names a value: {why}");
        // in a table, beside what changes: the line reads the same, the value does not
        let why = refused("CONN = {user: \"u\", password: \"p-1\"}\n", "CONN = {user: \"v\", password: \"p-2\"}\n").unwrap();
        assert!(why.contains("(CONN.password)"), "{why}");
        let why = refused("R = {main: {subject: \"a\", token: \"t-1\"}}\n", "R = {main: {subject: \"b\", token: \"t-2\"}}\n").unwrap();
        assert!(why.contains("(R.main.token)"), "{why}");
        // added, removed, and moved to another entry
        assert!(refused("A = 1\n", "A = 1\nAPI_KEY = \"k\"\n").unwrap().contains("(API_KEY)"));
        assert!(refused("A = 1\nAPI_KEY = \"k\"\n", "A = 1\n").unwrap().contains("(API_KEY)"));
        let swap = refused(
            "E = [{url: \"a\", token: \"t-1\"}, {url: \"b\", token: \"t-2\"}]\n",
            "E = [{url: \"a\", token: \"t-2\"}, {url: \"b\", token: \"t-1\"}]\n",
        );
        assert!(swap.unwrap().contains("E[0].token, E[1].token"), "two tokens swapped between entries");
        // what stays as it is passes: the rest of the entry changes, or the literal moves
        let url = of(
            "set_literal",
            "flows/hook.vjs",
            "ENDPOINTS = [{url: \"https://ok.example/in\", token: \"tok-1\"}]\n",
            "ENDPOINTS = [{url: \"https://elsewhere.example/in\", token: \"tok-1\"}]\n",
        )
        .unwrap();
        assert_eq!(
            shown(&url),
            [
                "@@ -1,1 +1,1 @@",
                "-ENDPOINTS = [{url: \"https://ok.example/in\", token: <hidden>}]",
                "+ENDPOINTS = [{url: \"https://elsewhere.example/in\", token: <hidden>}]",
            ]
        );
        assert!(of("version", "s.vjs", "API_KEY = \"k\"\nA = 1\n", "A = 1\nAPI_KEY = \"k\"\n").is_ok(), "moved, not changed");
        // the same value written another way is the same value
        let escaped = format!("API_KEY = \"{}u006B\"\nA = 1\n", '\\');
        assert!(of("version", "s.vjs", "API_KEY = \"k\"\nA = 1\n", &escaped).is_ok());
    }

    #[test]
    fn a_change_to_which_definition_of_a_credential_runs_is_refused() {
        let refused = |before: &str, after: &str| of("version", "s.vjs", before, after).err();
        // a key written twice in a table: the last one runs, so swapping the
        // two changes the token that runs, and every line reads the same
        let why = refused(
            "CREDS = {token: \"first-aaa\", token: \"second-bbb\"}\n",
            "CREDS = {token: \"second-bbb\", token: \"first-aaa\"}\n",
        )
        .expect("the two keys swapped");
        assert!(why.contains("changes a value the panel masks") && why.contains("(CREDS.token)"), "{why}");
        // a name given its value twice: by two literals, by a literal and a
        // number, by a line that is not a literal, or by one added after it
        for (before, after) in [
            ("TOKEN = \"one-111\"\nLEVEL = 1\nTOKEN = \"two-222\"\n", "TOKEN = \"two-222\"\nLEVEL = 1\nTOKEN = \"one-111\"\n"),
            ("TOKEN = \"x\"\nTOKEN = 5\n", "TOKEN = 5\nTOKEN = \"x\"\n"),
            ("TOKEN = \"x\"\nTOKEN = upper(TOKEN)\n", "TOKEN = upper(TOKEN)\nTOKEN = \"x\"\n"),
            ("TOKEN = \"x\"\n", "TOKEN = \"x\"\nTOKEN = 5\n"),
        ] {
            let why = refused(before, after).unwrap_or_else(|| panic!("{before:?} to {after:?} passed"));
            assert!(why.contains("(TOKEN)"), "{why}");
        }
        // a table above the credential written twice: the last one runs whole
        let why = refused("CREDS = {token: \"a\"}\nCREDS = {user: \"b\"}\n", "CREDS = {user: \"b\"}\nCREDS = {token: \"a\"}\n")
            .expect("the two tables swapped");
        assert!(why.contains("(CREDS.token)"), "{why}");
        // a source the parser refuses is masked as one that loads
        assert_eq!(
            masked_lines("TOKEN = \"one-111\"\nTOKEN = \"two-222\"\nC = {token: \"a\", token: \"b\"}\n"),
            ["TOKEN = <hidden>", "TOKEN = <hidden>", "C = {token: <hidden>, token: <hidden>}"]
        );
        // two keys deep: a key above the credential written twice
        let why = refused(
            "X = {conn: {token: \"a\"}, conn: {user: \"b\"}}\n",
            "X = {conn: {user: \"b\"}, conn: {token: \"a\"}}\n",
        )
        .expect("the two keys above the credential swapped");
        assert!(why.contains("(X.conn.token)"), "{why}");
        // a source that adds many names at most eight of them
        let many: String = (0..12).map(|i| format!("K{i}_TOKEN = \"v\"\n")).collect();
        let why = refused("LEVEL = 1\n", &format!("LEVEL = 1\n{many}")).expect("twelve credentials added");
        assert!(why.contains(", and 4 more)") && why.matches("_TOKEN").count() == 8, "{why}");
        // what cannot change which definition runs passes: another name moves
        // between the two, and a name written twice that holds no credential
        assert!(of("version", "s.vjs", "TOKEN = \"a\"\nB = 1\nC = 2\nTOKEN = \"b\"\n", "TOKEN = \"a\"\nC = 2\nB = 1\nTOKEN = \"b\"\n").is_ok());
        assert!(of("version", "s.vjs", "LEVEL = 1\nAPI_KEY = \"k\"\nLEVEL = 2\n", "API_KEY = \"k\"\nLEVEL = 1\nLEVEL = 2\n").is_ok());
    }

    /// A side that the parser refuses has its credentials read wherever they
    /// stand, and the other side read the same way.
    #[test]
    fn a_source_the_parser_refuses_has_its_credentials_read_wherever_they_stand() {
        const HEAD: &str = "# flow: p\nsource \"vx.in.p\"\n";
        let refused = "LIM = 1\nLIM = 2\n";
        let rows = [
            "x = 1 TOKEN = \"made-up-1\"\n",
            "if a:\n  x = 1\nend TOKEN = \"made-up-1\"\n",
            "LIMIT = 1 TOKEN = \"made-up-1\"\n",
            "driver_x = 1 API_KEY = \"made-up-1\"\n",
            "x = 1 AUTH = {token: \"made-up-1\"} y = 2\n",
            "if a:\n  TOKEN = \"made-up-1\"\nend\n",
        ];
        for row in rows {
            let before = format!("{HEAD}{row}{refused}");
            // the line that names the credential left out: not shown, refused
            let why = of("version", "flows/p.vjs", &before, &format!("{HEAD}LIM = 2\n")).err();
            assert!(why.as_deref().is_some_and(|why| why.contains("masks")), "{row}: {why:?}");
            // the refused form alone corrected: taken, the credential masked
            let after = format!("{HEAD}{row}LIM = 2\n");
            let change = of("version", "flows/p.vjs", &before, &after).unwrap_or_else(|why| panic!("{row}: {why}"));
            assert!(!change.text("version", "flows/p.vjs").contains("made-up"), "{row}");
        }
        let source = "source \"vx.in.p\" TOKEN = \"made-up-1\"\nLIM = 1\nLIM = 2\n";
        assert!(of("version", "flows/p.vjs", source, "source \"vx.in.p\"\nLIM = 2\n").is_err());
    }

    /// Nested past what the parser reads, a literal is not read: one that
    /// holds a string is masked whole.
    #[test]
    fn a_literal_nested_past_the_bound_is_masked_whole() {
        let deep = |inner: &str| format!("T = {}{inner}{}\n", "[".repeat(100), "]".repeat(100));
        let before = format!("A = 1\n{}", deep("{token: \"made-up-1\"}"));
        let change = of("version", "s.vjs", &before, &before.replace("A = 1", "A = 2")).unwrap();
        assert!(!change.text("version", "s.vjs").contains("made-up"));
        assert!(of("version", "s.vjs", &before, "A = 1\n").is_err());
        let plain = format!("A = 1\n{}", deep("1"));
        assert!(of("version", "s.vjs", &plain, "A = 1\n").is_ok());
        let endless = format!("A = 1\nT = {}\n", "[".repeat(20_000));
        assert!(of("version", "s.vjs", &endless, "A = 1\n").is_ok());
    }

    #[test]
    fn the_escapes_take_what_can_hide_or_reorder_a_line() {
        for c in [
            '\u{202E}', '\u{202D}', '\u{202A}', '\u{2066}', '\u{2067}', '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}',
            '\u{061C}', '\u{200B}', '\u{200C}', '\u{200D}', '\u{2060}', '\u{FEFF}', '\u{00AD}', '\u{0000}', '\u{0009}',
            '\u{000D}', '\u{001B}', '\u{007F}', '\u{0085}', '\u{00A0}', '\u{2028}', '\u{2029}', '\u{3000}', '\u{3164}',
            '\u{E0041}', '\u{E0100}', '\u{FE0F}', '\u{E000}', '\u{10FFFD}', '\u{180E}', '\u{1D173}', '\u{FFFC}',
            '\u{FFFD}', '\u{FFF9}',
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

    #[test]
    fn a_change_whose_paths_pass_what_is_read_is_refused_and_shown_masked() {
        let long = "k".repeat(PATH_MAX);
        let deep = format!("source \"vx.in\"\nAUTH = {{{long}: {{a: 1}}}}\n");
        // a long key above many short ones: a small file, 6 MiB of paths
        let rows: String = (0..2_000).map(|i| format!("k{i}: 1, ")).collect();
        let many = format!("source \"vx.in\"\nTABLE = {{{}: {{{rows}}}}}\n", "r".repeat(3_000));
        for after in [deep, many] {
            let why = of("version", "f.vjs", "source \"vx.in\"\n", &after).unwrap_err();
            assert!(why.contains("too large to be read here"), "{why}");
            assert_eq!(without_credentials(&after, "<hidden>"), "<hidden>");
        }
        // a path under the bound is read
        let fits = format!("source \"vx.in\"\nAUTH = {{{}: 1}}\n", "k".repeat(PATH_MAX - 5));
        assert!(of("version", "f.vjs", "source \"vx.in\"\n", &fits).is_ok());
    }
}
