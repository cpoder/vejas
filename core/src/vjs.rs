// VejasScript — embedded interpreter.
//
// The native flow language of Vejas, a small flow language
// interpreted in Rust, in-process.
// Design goals, in order: readable on one screen, safely editable from the
// dashboard (no imports, no I/O, no clock — the only side effects are `emit`
// and `invoke`), statically analyzable (business surface, pipeline graph and
// service composition are exact), instantly reloadable.
//
// Language:
//   source "vx.subject"                     flow input declaration (flows only)
//   NAME = <literal>                        business surface (tables/constants)
//   x = expr / a.b = expr                   assignments (pipeline variables)
//   if expr: / elif expr: / else: / end     blocks close with `end`
//   for x in expr: ... end
//   emit "vx.subject", expr
//   invoke svc(k: v, ...)                   composition, MERGES the service's
//                                           pipeline into the caller (pipeline merge)
//   x = invoke svc(k: v, ...)               composition, captured as a document
//   expressions: literals, {doc: exprs}, [arrays], f"strings {expr}",
//     a.b.c paths, a?.b null-safe, x ?? y, == != < <= > >= in, and/or/not,
//     + - * /, doc[key], orders[].id projection, orders[status == "active"],
//     builtins: upper lower trim len str num split join replace round abs
//
// Pipeline model: the incoming event's top-level fields ARE
// the variable space (`event` also holds the whole document). An invoked
// service starts with exactly its named arguments as pipeline and returns
// its whole final pipeline.

use crate::tool_reach::{reads_claim, Files, Snapshot};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{json, Map, Number, Value};
use vejas_connector::pull::subject_matches;
use vejas_connector::subject;

pub(crate) mod charsets;
pub(crate) mod sample;
mod dated;
mod csv;
pub(crate) mod model;
pub(crate) mod numbers;
mod texts;
mod patterns;
mod digests;
mod sorted;
pub(crate) mod shape;
pub(crate) mod times;
mod written;
mod xml;
#[cfg(test)]
mod acting_tests;
#[cfg(test)]
mod dated_tests;
#[cfg(test)]
mod kept_tests;
#[cfg(test)]
mod received_tests;
#[cfg(test)]
mod patterns_tests;
#[cfg(test)]
mod digests_tests;
#[cfg(test)]
mod sorted_tests;
pub(crate) mod tape;
#[cfg(test)]
pub(crate) mod tool_tests;
use numbers::num;

// ───────────────────────────── lexer ─────────────────────────────

#[derive(Clone, Debug, PartialEq)]
pub enum Tok {
    Ident(String),
    Str(String),
    FStr(Vec<FPart>),
    Num(Number),
    /// A number that something touches, and what to write: the parser refuses
    /// it where it meets it, and a reader of tokens takes it for a number.
    BadNum(String),
    True,
    False,
    Null,
    If,
    Elif,
    Else,
    End,
    For,
    In,
    And,
    Or,
    Not,
    Emit,
    Invoke,
    Source,
    Tool,
    Driver,
    Api,
    Respond,
    Newline,
    Colon,
    Comma,
    Dot,
    QDot,
    /// The `?` of `name?:`, a name of a model that may be missing: no token
    /// where no `:` follows.
    Q,
    QQ,
    LBrace,
    RBrace,
    LBrack,
    RBrack,
    LParen,
    RParen,
    Eq,
    EqEq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Star,
    Slash,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FPart {
    Lit(String),
    Expr(Vec<Spanned>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Spanned {
    pub tok: Tok,
    pub pos: usize,
    /// The byte past its last.
    pub end: usize,
}

fn err_at(pos: usize, src: &str, msg: &str) -> String {
    let line = src[..pos.min(src.len())].bytes().filter(|&b| b == b'\n').count() + 1;
    format!("line {line}: {msg}")
}

pub fn lex(src: &str) -> Result<Vec<Spanned>, String> {
    // a byte-order mark, which some editors write, is not code
    let from = if src.as_bytes().starts_with(&[0xEF, 0xBB, 0xBF]) { 3 } else { 0 };
    lex_from(src, from, 0)
}

/// How deep code nests, at most: blocks, parentheses, brackets and braces,
/// f-strings in f-strings, and each operator, field read, index and call of
/// an expression count one level each. Each level is a frame of the stack
/// when the code is read, walked and run, so deeper code is refused as it
/// is read, wherever it comes from. The flows of the repository's tests and
/// examples nest at most a dozen levels.
pub const CODE_DEPTH: usize = 64;

fn too_deep() -> String {
    crate::budget::note();
    format!(
        "the code nests deeper than {CODE_DEPTH} levels, the most it may: blocks, brackets and \
         each operator of an expression count one level each. Give a part of it a name of its own"
    )
}

/// The tokens of `src` from `from` to its end, at their places in `src`. An
/// f-string's `{…}` is lexed in place, `src` cut at its closing brace, so that
/// an error in it, and the parser's after it, say the line of the file.
/// `within` counts the f-strings `src` is in.
fn lex_from(src: &str, from: usize, within: usize) -> Result<Vec<Spanned>, String> {
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut i = from;
    while i < b.len() {
        let c = b[i] as char;
        match c {
            ' ' | '\t' | '\r' => i += 1,
            '\n' => {
                out.push(Spanned { tok: Tok::Newline, pos: i, end: i + 1 });
                i += 1;
            }
            '#' => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            '"' => {
                let (s, ni) = lex_string(src, i)?;
                out.push(Spanned { tok: Tok::Str(s), pos: i, end: ni });
                i = ni;
            }
            'f' if i + 1 < b.len() && b[i + 1] == b'"' => {
                let (parts, ni) = lex_fstring(src, i + 1, within)?;
                out.push(Spanned { tok: Tok::FStr(parts), pos: i, end: ni });
                i = ni;
            }
            '0'..='9' => {
                let (tok, end) = lex_number(src, i)?;
                out.push(Spanned { tok, pos: i, end });
                i = end;
            }
            'a'..='z' | 'A'..='Z' | '_' => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                let w = &src[start..i];
                let tok = match w {
                    "if" => Tok::If,
                    "elif" => Tok::Elif,
                    "else" => Tok::Else,
                    "end" => Tok::End,
                    "for" => Tok::For,
                    "in" => Tok::In,
                    "and" => Tok::And,
                    "or" => Tok::Or,
                    "not" => Tok::Not,
                    "emit" => Tok::Emit,
                    "invoke" => Tok::Invoke,
                    "source" => Tok::Source,
                    "tool" => Tok::Tool,
                    "driver" => Tok::Driver,
                    "api" => Tok::Api,
                    "respond" => Tok::Respond,
                    "true" => Tok::True,
                    "false" => Tok::False,
                    "null" => Tok::Null,
                    _ => Tok::Ident(w.to_string()),
                };
                out.push(Spanned { tok, pos: start, end: i });
            }
            _ => {
                // `get`: a character of several bytes has no boundary at `i + 2`
                let two = src.get(i..i + 2).unwrap_or("");
                let (tok, len) = match two {
                    "?." => (Tok::QDot, 2),
                    "??" => (Tok::QQ, 2),
                    "==" => (Tok::EqEq, 2),
                    "!=" => (Tok::Ne, 2),
                    "<=" => (Tok::Le, 2),
                    ">=" => (Tok::Ge, 2),
                    _ => match c {
                        '?' if src[i + 1..].trim_start_matches([' ', '\t', '\r']).starts_with(':') => (Tok::Q, 1),
                        ':' => (Tok::Colon, 1),
                        ',' => (Tok::Comma, 1),
                        '.' => (Tok::Dot, 1),
                        '{' => (Tok::LBrace, 1),
                        '}' => (Tok::RBrace, 1),
                        '[' => (Tok::LBrack, 1),
                        ']' => (Tok::RBrack, 1),
                        '(' => (Tok::LParen, 1),
                        ')' => (Tok::RParen, 1),
                        '=' => (Tok::Eq, 1),
                        '<' => (Tok::Lt, 1),
                        '>' => (Tok::Gt, 1),
                        '+' => (Tok::Plus, 1),
                        '-' => (Tok::Minus, 1),
                        '*' => (Tok::Star, 1),
                        '/' => (Tok::Slash, 1),
                        _ => {
                            let found = src.get(i..).and_then(|rest| rest.chars().next()).unwrap_or(c);
                            return Err(err_at(i, src, &format!("unexpected character {found:?}")));
                        }
                    },
                };
                out.push(Spanned { tok, pos: i, end: i + len });
                i += len;
            }
        }
    }
    out.push(Spanned { tok: Tok::Newline, pos: b.len(), end: b.len() });
    Ok(out)
}

/// The number that starts at `start`, as JSON writes one, its exponent
/// included (`set_literal` may write one), and where it ends. A letter or `_`
/// that touches it is taken with it, for the parser to refuse.
fn lex_number(src: &str, start: usize) -> Result<(Tok, usize), String> {
    let b = src.as_bytes();
    let run = |mut i: usize, more: fn(u8) -> bool| {
        while b.get(i).is_some_and(|&c| more(c)) {
            i += 1;
        }
        i
    };
    let mut end = run(start, |c| c.is_ascii_digit() || c == b'.');
    if matches!(b.get(end), Some(b'e' | b'E')) {
        let digits = end + 1 + usize::from(matches!(b.get(end + 1), Some(b'+' | b'-')));
        if b.get(digits).is_some_and(u8::is_ascii_digit) {
            end = run(digits, |c| c.is_ascii_digit());
        }
    }
    let text = &src[start..end];
    // an integer keeps its digits; a point or an exponent makes a float
    let n = if text.bytes().all(|c| c.is_ascii_digit()) {
        numbers::integer(text)
    } else {
        match text.parse::<f64>().map(num) {
            Ok(Value::Number(n)) => Some(n),
            _ => return Err(err_at(start, src, "bad number")),
        }
    };
    let touched = run(end, |c| c.is_ascii_alphanumeric() || c == b'_');
    let why = match b.get(end) {
        _ if touched == end => return Ok((n.map_or_else(|| Tok::BadNum(numbers::too_long(text)), Tok::Num), end)),
        Some(b'_') => {
            let whole = src[start..run(end, |c| c.is_ascii_digit() || c == b'_' || c == b'.')].replace('_', "");
            format!("a number holds no `_`: write `{whole}`")
        }
        _ => format!("a number ends before `{}`: write a text, or a space", &src[end..touched]),
    };
    Ok((Tok::BadNum(why), touched))
}

/// One escape in a string, the backslash at `at`: what it stands for goes to
/// `out`, and its length comes back. These are JSON's escapes, since a literal
/// set live is written back as JSON (`set_literal`), and `\{` `\}` for a brace
/// in an f-string. Any other is an error: it used to keep its letter alone, so
/// a CR set live came back as an `r`.
fn unescape(src: &str, at: usize, out: &mut Vec<u8>) -> Result<usize, String> {
    let b = src.as_bytes();
    let byte = match b.get(at + 1) {
        Some(b'n') => b'\n',
        Some(b't') => b'\t',
        Some(b'r') => b'\r',
        Some(b'b') => 0x08,
        Some(b'f') => 0x0c,
        Some(&c @ (b'"' | b'\\' | b'/' | b'{' | b'}')) => c,
        Some(b'u') => {
            let unit = |i: usize| {
                src.get(i..i + 4)
                    .filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit()))
                    .and_then(|h| u32::from_str_radix(h, 16).ok())
            };
            let alone = || {
                err_at(at, src, "a \\u surrogate stands alone: a character above U+FFFF is written as a pair of \\u escapes")
            };
            let hi = unit(at + 2).ok_or_else(|| err_at(at, src, "\\u takes four hex digits"))?;
            let (code, len) = if (0xD800..0xDC00).contains(&hi) {
                let lo = (b.get(at + 6..at + 8) == Some(&b"\\u"[..]))
                    .then(|| unit(at + 8))
                    .flatten()
                    .filter(|lo| (0xDC00..0xE000).contains(lo))
                    .ok_or_else(alone)?;
                (0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00), 12)
            } else {
                (hi, 6)
            };
            let c = char::from_u32(code).ok_or_else(alone)?;
            out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
            return Ok(len);
        }
        _ => {
            let c = src[at + 1..].chars().next().unwrap_or(' ');
            return Err(err_at(at, src, &format!("unknown escape \\{c} in a string: a backslash is written \\\\")));
        }
    };
    out.push(byte);
    Ok(2)
}

/// A string from its opening quote at `start`: what it reads as, and where
/// it ends, past its closing quote.
pub(crate) fn lex_string(src: &str, start: usize) -> Result<(String, usize), String> {
    let b = src.as_bytes();
    let mut s: Vec<u8> = Vec::new();
    let mut i = start + 1;
    while i < b.len() {
        match b[i] {
            b'"' => return Ok((String::from_utf8_lossy(&s).into_owned(), i + 1)),
            b'\\' if i + 1 < b.len() => i += unescape(src, i, &mut s)?,
            other => {
                s.push(other);
                i += 1;
            }
        }
    }
    Err(err_at(start, src, "unterminated string"))
}

/// A token in key position read as a name (`Parser::word`): a name, a
/// string, or a keyword, which a key may be.
pub(crate) fn word_of(tok: &Tok) -> Option<String> {
    let w = match tok {
        Tok::Ident(s) | Tok::Str(s) => return Some(s.clone()),
        Tok::If => "if",
        Tok::Elif => "elif",
        Tok::Else => "else",
        Tok::End => "end",
        Tok::For => "for",
        Tok::In => "in",
        Tok::And => "and",
        Tok::Or => "or",
        Tok::Not => "not",
        Tok::Emit => "emit",
        Tok::Invoke => "invoke",
        Tok::Source => "source",
        Tok::Tool => "tool",
        Tok::Driver => "driver",
        Tok::Api => "api",
        Tok::Respond => "respond",
        Tok::True => "true",
        Tok::False => "false",
        Tok::Null => "null",
        _ => return None,
    };
    Some(w.into())
}

pub(crate) fn lex_fstring(src: &str, quote: usize, within: usize) -> Result<(Vec<FPart>, usize), String> {
    let b = src.as_bytes();
    let mut parts = Vec::new();
    let mut lit: Vec<u8> = Vec::new();
    let flush = |lit: &mut Vec<u8>, parts: &mut Vec<FPart>| {
        if !lit.is_empty() {
            parts.push(FPart::Lit(String::from_utf8_lossy(lit).into_owned()));
            lit.clear();
        }
    };
    let mut i = quote + 1;
    while i < b.len() {
        match b[i] {
            b'"' => {
                flush(&mut lit, &mut parts);
                return Ok((parts, i + 1));
            }
            b'{' if i + 1 < b.len() && b[i + 1] == b'{' => {
                lit.push(b'{');
                i += 2;
            }
            b'}' if i + 1 < b.len() && b[i + 1] == b'}' => {
                lit.push(b'}');
                i += 2;
            }
            b'{' => {
                flush(&mut lit, &mut parts);
                let mut depth = 1;
                let start = i + 1;
                let mut j = start;
                while j < b.len() && depth > 0 {
                    match b[j] {
                        b'{' => depth += 1,
                        b'}' => depth -= 1,
                        _ => {}
                    }
                    j += 1;
                }
                if depth != 0 {
                    return Err(err_at(i, src, "unterminated { in f-string"));
                }
                if within >= CODE_DEPTH {
                    return Err(err_at(i, src, &too_deep()));
                }
                let inner = lex_from(&src[..j - 1], start, within + 1)?;
                parts.push(FPart::Expr(inner));
                i = j;
            }
            b'\\' if i + 1 < b.len() => i += unescape(src, i, &mut lit)?,
            other => {
                lit.push(other);
                i += 1;
            }
        }
    }
    Err(err_at(quote, src, "unterminated f-string"))
}

// ───────────────────────────── ast ─────────────────────────────

#[derive(Clone, Debug)]
pub enum Expr {
    Lit(Value),
    FString(Vec<FStringPart>),
    Var(String),
    Doc(Vec<(String, Expr)>),
    Array(Vec<Expr>),
    Field(Box<Expr>, String, bool),
    Index(Box<Expr>, Box<Expr>, Box<Keyed>),
    Projection(Box<Expr>),
    Filter(Box<Expr>, Box<Expr>, Box<Scope>),
    Call(String, Vec<Expr>, At),
    /// The model of a call of `read_csv`, `write_csv`, `read_xml` or
    /// `write_xml`, as written, with what was read of it (and of the options)
    /// as the flow loaded.
    Shaped(texts::Shape, Box<Expr>),
    Invoke(String, Vec<(String, Expr)>),
    Unary(UnOp, Box<Expr>, At),
    Bin(BinOp, Box<Expr>, Box<Expr>, At),
}

/// Where the source writes an operation, for the error it may end a run with.
#[derive(Clone, Debug)]
pub struct At {
    src: Arc<Source>,
    start: usize,
    end: usize,
}

/// A file as a program keeps it: its text, and the service that it is.
#[derive(Debug)]
struct Source {
    text: Box<str>,
    service: Option<Box<str>>,
}

/// The characters of an operation that an error quotes, at most.
const CODE_QUOTED: usize = 80;

impl At {
    /// Whether the text of the operation holds a `name?:`.
    fn writes_optional(&self) -> bool {
        lex(&self.src.text[self.start..self.end]).is_ok_and(|toks| toks.iter().any(|t| t.tok == Tok::Q))
    }

    /// The line of the operation.
    fn line(&self) -> usize {
        1 + self.src.text[..self.start].matches('\n').count()
    }

    /// `what`, on the line of the operation, and in the service that it is.
    fn say(&self, what: impl std::fmt::Display) -> String {
        // a comma after the name: the log reads a word before `: ` as a name
        match &self.src.service {
            Some(service) => format!("service {service}, line {}: {what}", self.line()),
            None => format!("line {}: {what}", self.line()),
        }
    }

    /// The operation as the source has it, on one line, masked and then cut.
    fn code(&self) -> String {
        let written: Vec<&str> = self.src.text[self.start..self.end].lines().map(str::trim).collect();
        let shown = crate::record::shown().text(&written.join(" "), false);
        if shown.chars().count() <= CODE_QUOTED {
            return shown.to_string();
        }
        shown.chars().take(CODE_QUOTED - 1).chain(['…']).collect()
    }

    /// `what`, and then the operation.
    fn error(&self, what: impl std::fmt::Display) -> String {
        self.say(format_args!("{what}: {}", self.code()))
    }
}

/// Where the source writes a key in brackets: the whole, and the key.
#[derive(Clone, Debug)]
pub struct Keyed {
    whole: At,
    key: At,
}

/// What a filter keeps of its source: where its list, its condition and the
/// whole are written, and whose its condition's names are, which the whole
/// file settles once it is read.
#[derive(Clone, Debug)]
pub struct Scope {
    list: At,
    key: At,
    whole: At,
    whose: std::sync::OnceLock<Whose>,
}

/// Whose the names of a filter's condition are.
#[derive(Clone, Debug, Default)]
struct Whose {
    /// The names that are the items' fields, null for an item without one.
    items: Vec<String>,
    /// The names that a run has to look at before the first item.
    looked: Vec<Looked>,
    /// The names of the filters written in the condition: an item that has
    /// one gives it to them.
    nested: Vec<String>,
}

#[derive(Clone, Debug)]
struct Looked {
    name: String,
    look: Look,
    /// The names that may be the items' and that the name is compared with.
    mates: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Look {
    /// An item's name that is the flow's where an `invoke` merged it and the
    /// list does not have it.
    Merged(Written),
    /// A name of the flow that is an item's where the list has it.
    Flows(Written),
    /// An item's name that the run may have too, and that nothing says an
    /// item may lack.
    Lacked,
}

/// How a condition writes a name of the flow: alone, or before the next step
/// of its paths, a field or a `[…]`.
#[derive(Clone, Debug, Default, PartialEq, PartialOrd)]
struct Written {
    alone: bool,
    then: Vec<Option<String>>,
}

impl Written {
    fn add(&mut self, named: &Named) {
        if named.path {
            self.then.push(named.after.map(String::from));
        } else {
            self.alone = true;
        }
    }

    /// Whether `field`, an item's of the name, is what the condition may mean.
    fn may_read(&self, field: &Value) -> bool {
        self.alone
            || self.then.iter().any(|next| match next {
                Some(next) => field.get(next).is_some(),
                None => field.is_array() || field.is_object(),
            })
    }

    fn first_field(&self) -> Option<&str> {
        self.then.iter().find_map(|next| next.as_deref())
    }
}

#[derive(Clone, Debug)]
pub enum FStringPart {
    Lit(String),
    Expr(Expr),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum UnOp {
    Not,
    Neg,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum BinOp {
    Or,
    And,
    Coalesce,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Clone, Debug)]
pub enum Stmt {
    Assign(Vec<String>, Expr),
    /// Each arm is (condition, condition source span, body). The span lets the
    /// rules-view (ADR-0019) show a non-projectable guard's exact source rather
    /// than a paraphrase; the interpreter ignores it.
    If(Vec<(Expr, (usize, usize), Block)>, Option<Block>),
    For(String, Expr, Block, At),
    /// `emit <subject>, <payload>[, <options>]`: the options doc sets the
    /// key, headers and time the emit carries (ADR-0042, point 1).
    /// The last is where a payload that the source names is written: null
    /// there is an error, as `null` written out is not.
    Emit(Expr, Expr, Option<Expr>, Option<At>),
    /// `respond <status>, <body>` — set the synchronous HTTP response of an
    /// `api` flow (status code + JSON body). Side-effect `emit`s still go to the
    /// bus; `respond` is what the caller gets back.
    Respond(Expr, Expr, Option<Box<RespondAs>>),
    InvokeMerge(String, Vec<(String, Expr)>),
    /// `try:` … `catch e:` … `end` (ADR-0039, point 3): the statements, the
    /// name the catch gives the failure, and the catch's statements.
    Try(Block, Option<String>, Block),
    /// `remember <key> for <window>` (ADR-0039, point 4): the key, and the
    /// window, a duration the flow writes (`"7d"`) or a constant that holds one.
    Remember(Expr, Expr),
}

/// Statements in order, with the source line each one starts on: the trace
/// record says which statements an event went through (ADR-0034, point 8).
/// It reads as a slice of statements everywhere else.
#[derive(Clone, Debug, Default)]
pub struct Block {
    stmts: Vec<Stmt>,
    /// 0 for a statement the record leaves out: a business-surface constant,
    /// which every run assigns the same way. As long as `stmts`: only `push`
    /// adds to either.
    lines: Vec<u32>,
}

impl Block {
    fn push(&mut self, line: u32, stmt: Stmt) {
        self.stmts.push(stmt);
        self.lines.push(line);
    }

    fn followed_by(mut self, rest: Block) -> Block {
        self.stmts.extend(rest.stmts);
        self.lines.extend(rest.lines);
        self
    }
}

impl std::ops::Deref for Block {
    type Target = [Stmt];
    fn deref(&self) -> &[Stmt] {
        &self.stmts
    }
}

impl Block {
    /// Each statement with its line, 0 for a business-surface constant.
    pub(crate) fn numbered(&self) -> impl Iterator<Item = (u32, &Stmt)> {
        self.lines.iter().copied().zip(&self.stmts)
    }
}

impl<'a> IntoIterator for &'a Block {
    type Item = &'a Stmt;
    type IntoIter = std::slice::Iter<'a, Stmt>;
    fn into_iter(self) -> Self::IntoIter {
        self.stmts.iter()
    }
}

pub struct SurfaceEntry {
    pub name: String,
    pub value: Value,
    pub value_span: (usize, usize),
    pub entry_spans: Vec<(String, (usize, usize))>,
}

/// A value of the environment that a constant holds: `config("erp/url")`.
#[derive(Clone, Debug, PartialEq)]
pub struct Configured {
    pub constant: String,
    /// Where it stands inside the constant: the keys, and the places in a
    /// list; empty for the whole.
    pub at: Vec<String>,
    /// The name it was asked by.
    pub name: String,
    pub value: Value,
    pub(crate) from: crate::configured::Origin,
}

/// What the parser says of a `config` that is not a constant's value.
const CONFIG_PLACE: &str = "config(...) gives a constant its value: write URL = config(\"erp/url\") at the head of the file, and use URL";

/// What a parse keeps of the values of the environment.
#[derive(Default)]
struct Config {
    /// Read at the first `config` of the file.
    table: Option<Arc<crate::configured::Table>>,
    /// Where the literal being read stands inside its constant.
    path: Vec<String>,
    /// Those of the constant being read, then of the file.
    read: Vec<Configured>,
    /// The first of the constant being read that has no value: its line, why.
    unset: Option<String>,
    /// A constant is read again as an expression, which its model is read
    /// from: a `config` there is its value.
    again: bool,
    /// One of those values holds a document of several names, as it was read.
    unordered: bool,
}

pub struct Program {
    pub source: Option<String>,
    /// When set, this flow/service is exposed as an MCP tool (and as an API):
    /// `tool "one-line description of what calling it does"`.
    pub tool: Option<String>,
    /// When set, this flow is exposed as a synchronous HTTP endpoint:
    /// `api "POST /orders"` / `api "GET /orders/{id}"`. The runtime routes
    /// (method, path) here, runs it on the body as sent with its {path params}
    /// as variables (ADR-0039), and returns the flow's `respond`. Several flows
    /// (one per verb) compose a REST resource.
    pub api: Option<String>,
    /// When set, this file is a connector instance manifest: `driver "http-in"`
    /// plus UPPERCASE literal config. It is run by a native driver, not as a flow.
    pub driver: Option<String>,
    /// The shape of what it takes, `EVENT` (ADR-0061): checked at the head of
    /// each run, before the first statement.
    pub(crate) event: Option<Arc<model::Model>>,
    /// The shape that `API_RESPONSE` writes, for OpenAPI alone.
    pub(crate) response: Option<Arc<model::Model>>,
    pub stmts: Block,
    pub surface: Vec<SurfaceEntry>,
    /// The values of `surface` that the environment gave.
    pub configured: Vec<Configured>,
    pub emit_subjects: Vec<String>,
    pub invokes: Vec<String>,
    /// What loads and runs, and likely not as meant: said at load and by
    /// `vjs-check`.
    pub warnings: Vec<String>,
    /// Top-level `NAME = secret("path/key")` references (name, reference).
    /// Lets the panel show which secrets a flow/connector uses, never values.
    pub secret_refs: Vec<(String, String)>,
    /// The names of `surface`, sorted: an `invoke` never writes over them.
    constants: Arc<[String]>,
    /// Whether a run keeps the names that its `invoke` statements merge, for
    /// a filter to read them.
    keeps_merged: bool,
    /// Where each top-level statement that is no constant starts in the
    /// source, in their order.
    starts: Vec<usize>,
}

impl Program {
    /// The statuses of the `respond`s, wherever they are written: the literal
    /// ones, and whether one is computed.
    pub fn statuses(&self) -> (std::collections::BTreeSet<u16>, bool) {
        let (mut written, mut computed) = (std::collections::BTreeSet::new(), false);
        walk(&self.stmts, &mut |node| {
            if let Node::Stmt(Stmt::Respond(status, ..)) = node {
                match status {
                    Expr::Lit(status) => written.extend(http_status(status)),
                    _ => computed = true,
                }
            }
        });
        (written, computed)
    }

    /// The fields of the document that the file writes for `name`, each with
    /// its text, or None for one that is no text there: no field when it never
    /// sets it. None when only a run can tell.
    #[allow(clippy::type_complexity)]
    pub(crate) fn fields_of<'a>(&'a self, name: &str) -> Option<Vec<(&'a str, Option<&'a str>)>> {
        match self.sets(name) {
            0 => Some(Vec::new()),
            1 => self.stmts.iter().find_map(|stmt| match stmt {
                Stmt::Assign(path, Expr::Doc(fields)) if path.len() == 1 && path[0] == name => {
                    let text = |value: &'a Expr| if let Expr::Lit(Value::String(text)) = value { Some(text.as_str()) } else { None };
                    Some(fields.iter().map(|(key, value)| (key.as_str(), text(value))).collect())
                }
                Stmt::Assign(path, Expr::Lit(Value::Object(fields))) if path.len() == 1 && path[0] == name => {
                    Some(fields.iter().map(|(key, value)| (key.as_str(), value.as_str())).collect())
                }
                _ => None,
            }),
            _ => None,
        }
    }

    /// For each literal status of a `respond` (None: a computed one), what is
    /// sent there: None for the value as JSON, else the type where the file
    /// writes it, and whether it is `base64: true`.
    #[allow(clippy::type_complexity)]
    pub(crate) fn replies(&self) -> Vec<(Option<u16>, Option<(Option<&str>, bool)>)> {
        let constants: HashMap<&str, &Value> =
            self.surface.iter().filter(|e| self.sets(&e.name) == 1).map(|e| (e.name.as_str(), &e.value)).collect();
        let mut out = Vec::new();
        walk(&self.stmts, &mut |node| {
            let Node::Stmt(Stmt::Respond(status, _, sent_as)) = node else { return };
            let status = match status {
                Expr::Lit(status) => http_status(status),
                _ => None,
            };
            let sent = sent_as.as_ref().map(|sent_as| {
                let Expr::Doc(fields) = &sent_as.part else { return (None, false) };
                let written = |key: &str| match &fields.iter().find(|(name, _)| name == key)?.1 {
                    Expr::Lit(value) => Some(value),
                    Expr::Var(constant) => constants.get(constant.as_str()).copied(),
                    _ => None,
                };
                (written("type").and_then(Value::as_str), written("base64") == Some(&Value::Bool(true)))
            });
            out.push((status, sent));
        });
        out
    }

    /// How many statements set the variable `name`.
    pub fn sets(&self, name: &str) -> usize {
        assignments(&self.stmts).get(name).copied().unwrap_or(0)
    }

    /// Every name the code gives a value to.
    pub fn assigned(&self) -> Vec<&str> {
        assignments(&self.stmts).into_keys().collect()
    }
}

// ───────────────────────── rules-view projection (ADR-0019) ─────────────────────────
//
// N2 of the rule-editing doctrine: a READ-ONLY projection of a flow's top-level
// `if/elif/else` into sentences a domain expert can read, with the surface
// literals they reference marked inline-editable (they reuse the existing
// Apply→replay→Promote loop — no new write path). The projection is FAITHFUL or
// RAW, never a lossy paraphrase and never half-French/half-code: an arm whose
// guard is EXACTLY renderable (one comparison of simple operands) becomes a
// sentence; anything composed (and/or, optional `?.`, projections, calls) is
// shown as its verbatim source, flagged "advanced", and pointed at the agent
// loop (N3). Granularity is per-arm and binary.

/// Render an operand of a comparison, faithfully, or None if it is not a simple
/// value navigation (which forces the whole guard to RAW).
fn render_atom(e: &Expr) -> Option<String> {
    match e {
        Expr::Var(n) => Some(n.clone()),
        Expr::Lit(Value::String(s)) => Some(format!("\"{s}\"")),
        Expr::Lit(v) => Some(v.to_string()),
        // plain field access only: an optional `?.` (flag = true) is "advanced".
        Expr::Field(b, name, false) => Some(format!("{}.{name}", render_atom(b)?)),
        Expr::Index(b, idx, _) => Some(format!("{}[{}]", render_atom(b)?, render_atom(idx)?)),
        _ => None,
    }
}

/// Collect the surface-constant names an expression references (UPPERCASE Vars
/// that exist in the flow's surface), wherever they sit in it: those become the
/// inline-editable literals, in a projected comparison and in a raw condition.
fn collect_surface_refs(e: &Expr, surface: &HashMap<&str, &Value>, out: &mut Names) {
    match e {
        Expr::Var(n) => {
            if surface.contains_key(n.as_str()) {
                out.add(n);
            }
        }
        Expr::Lit(_) => {}
        Expr::FString(parts) => {
            for p in parts {
                if let FStringPart::Expr(e) = p {
                    collect_surface_refs(e, surface, out);
                }
            }
        }
        Expr::Doc(fields) | Expr::Invoke(_, fields) => {
            for (_, v) in fields {
                collect_surface_refs(v, surface, out);
            }
        }
        Expr::Array(items) | Expr::Call(_, items, _) => {
            for i in items {
                collect_surface_refs(i, surface, out);
            }
        }
        Expr::Field(b, _, _) | Expr::Projection(b) | Expr::Unary(_, b, _) | Expr::Shaped(_, b) => {
            collect_surface_refs(b, surface, out)
        }
        Expr::Index(a, b, _) | Expr::Filter(a, b, _) | Expr::Bin(_, a, b, _) => {
            collect_surface_refs(a, surface, out);
            collect_surface_refs(b, surface, out);
        }
    }
}

fn cmp_symbol(op: BinOp) -> Option<&'static str> {
    match op {
        BinOp::Eq => Some("="),
        BinOp::Ne => Some("≠"),
        BinOp::Lt => Some("<"),
        BinOp::Le => Some("≤"),
        BinOp::Gt => Some(">"),
        BinOp::Ge => Some("≥"),
        BinOp::In => Some("in"),
        _ => None, // and/or/coalesce/arithmetic are not a single comparison
    }
}

/// A projectable guard is exactly ONE comparison of two simple operands. Returns
/// the rendered sentence fragment and the surface literals it references.
fn render_guard(cond: &Expr, surface: &HashMap<&str, &Value>) -> Option<(String, Vec<String>)> {
    if let Expr::Bin(op, a, b, _) = cond {
        let sym = cmp_symbol(*op)?;
        let (la, lb) = (render_atom(a)?, render_atom(b)?);
        let mut refs = Names::default();
        collect_surface_refs(a, surface, &mut refs);
        collect_surface_refs(b, surface, &mut refs);
        return Some((format!("{la} {sym} {lb}"), refs.list));
    }
    None
}

/// Resolve an emit subject to a concrete string IFF it is statically known: a
/// string literal, or a Var naming a surface string constant (already in the
/// business surface, so resolvable without loss). None otherwise (dynamic).
fn resolve_subject(subject: &Expr, surface: &HashMap<&str, &Value>) -> Option<String> {
    match subject {
        Expr::Lit(Value::String(s)) => Some(s.clone()),
        Expr::Var(name) => surface.get(name.as_str()).and_then(|v| v.as_str()).map(str::to_string),
        _ => None,
    }
}

/// What a projectable arm does, a sentence for each statement that acts: its
/// emits, with what their options set, `respond`, `remember` and each service
/// it invokes. An emit subject must be statically resolvable (a literal or a
/// surface string constant) and the body has no nested control flow; None means
/// the arm is RAW. Assignments that only compute are not shown.
fn render_action(body: &[Stmt], surface: &HashMap<&str, &Value>) -> Option<Vec<String>> {
    let mut acts = Vec::new();
    for st in body {
        // nested control flow makes the arm advanced → RAW
        if matches!(st, Stmt::If(..) | Stmt::For(..) | Stmt::Try(..)) {
            return None;
        }
        // a call of a service acts, wherever the statement writes it
        walk(std::slice::from_ref(st), &mut |node| {
            if let Node::Expr(Expr::Invoke(name, _)) | Node::Stmt(Stmt::InvokeMerge(name, _)) = node {
                acts.push(format!("invoke {name}"));
            }
        });
        match st {
            // a dynamic subject is not exactly renderable
            Stmt::Emit(subject, _, options, _) => {
                let subject = resolve_subject(subject, surface)?;
                acts.push(format!("→ {subject}{}", options.as_ref().map(options_shown).unwrap_or_default()));
            }
            Stmt::Respond(status, ..) => acts.push(match status {
                Expr::Lit(v) => format!("respond {v}"),
                _ => "respond".to_string(),
            }),
            Stmt::Remember(..) => acts.push("remember".to_string()),
            _ => {}
        }
    }
    if acts.is_empty() {
        None // no visible action to project
    } else {
        Some(acts)
    }
}

/// What an emit's options set, in brackets after its subject: the names when
/// the code writes them, `(options)` when it computes the whole.
fn options_shown(options: &Expr) -> String {
    let unset = |v: &Value| v.is_null() || v.as_object().is_some_and(Map::is_empty);
    let names: Vec<&str> = match options {
        Expr::Lit(Value::Null) => Vec::new(),
        Expr::Lit(Value::Object(set)) => set.iter().filter(|(_, v)| !unset(v)).map(|(n, _)| n.as_str()).collect(),
        Expr::Doc(fields) => fields
            .iter()
            .filter(|(_, e)| !matches!(e, Expr::Lit(v) if unset(v)) && !matches!(e, Expr::Doc(d) if d.is_empty()))
            .map(|(n, _)| n.as_str())
            .collect(),
        _ => return " (options)".to_string(),
    };
    if names.is_empty() {
        String::new()
    } else {
        format!(" ({})", names.join(", "))
    }
}

/// Project a flow's top-level `if/elif/else` arms into rule views (ADR-0019).
/// `src` is the flow source (for the verbatim RAW slice); `surface` is the flow's
/// business-surface entries — their names drive the inline-editable condition
/// literals, and their string values let an emit subject held in a constant
/// (`emit OUT, …`) resolve statically instead of falling to RAW.
pub fn flow_rules(prog: &Program, src: &str, surface: &[SurfaceEntry]) -> Vec<Value> {
    let surface = &by_name(surface);
    let mut rules = Vec::new();
    for st in &prog.stmts {
        let Stmt::If(arms, otherwise) = st else { continue };
        for (i, (cond, span, body)) in arms.iter().enumerate() {
            let kind = if i == 0 { "if" } else { "elif" };
            let raw = src.get(span.0..span.1).map(|s| s.trim()).unwrap_or("");
            match (render_guard(cond, surface), render_action(body, surface)) {
                (Some((when, literals)), Some(then)) => rules.push(json!({
                    "kind": kind, "projectable": true,
                    "when": when, "then": then, "literals": literals,
                })),
                // shown verbatim, its business values still editable in place
                _ => {
                    let mut literals = Names::default();
                    collect_surface_refs(cond, surface, &mut literals);
                    rules.push(json!({
                        "kind": kind, "projectable": false, "raw": raw, "literals": literals.list,
                    }))
                }
            }
        }
        if let Some(body) = otherwise {
            match render_action(body, surface) {
                Some(then) => rules.push(json!({
                    "kind": "else", "projectable": true,
                    "when": Value::Null, "then": then, "literals": [],
                })),
                None => rules.push(json!({
                    "kind": "else", "projectable": false, "raw": "…",
                })),
            }
        }
    }
    rules
}

// ───────────────────────── flow shape (the panel's flow page) ─────────────────────────
//
// The rules-view widened to the whole flow: what it reads from the event, how
// each value it computes is made, where it sends. Read-only like the
// rules-view: the panel changes a flow's literals through the surface, never
// through this.

/// Names in the order they came, each once: a file can hold as many as it
/// has lines, so what asks whether it holds one does not read them all.
#[derive(Default)]
struct Names {
    list: Vec<String>,
    has: HashSet<String>,
}

impl Names {
    fn add(&mut self, name: &str) {
        if !self.has.contains(name) {
            self.has.insert(name.to_string());
            self.list.push(name.to_string());
        }
    }

    fn extend(&mut self, more: Names) {
        more.list.iter().for_each(|n| self.add(n));
    }
}

/// The business literals by their names, for what asks of each name.
fn by_name(surface: &[SurfaceEntry]) -> HashMap<&str, &Value> {
    surface.iter().map(|e| (e.name.as_str(), &e.value)).collect()
}

/// The comment block just above a literal: what its author wrote for whoever
/// changes it ("Only payments strictly above this amount raise an alert"). The
/// panel shows it as the literal's label. `value_start` is where the literal's
/// value starts in `src`; a blank line or a file header (`# flow: name`) ends
/// the block.
pub fn literal_doc(src: &str, value_start: usize) -> Option<String> {
    let before = src.get(..value_start)?;
    let mut end = before.rfind('\n')?; // the newline that ends the line above
    let mut docs = Vec::new();
    loop {
        let start = src[..end].rfind('\n').map(|i| i + 1).unwrap_or(0);
        let Some(text) = src[start..end].trim().strip_prefix('#') else { break };
        let text = text.trim();
        let header = ["flow:", "service:", "connector:", "package:"].iter().any(|h| text.starts_with(h));
        if header {
            break;
        }
        docs.push(text);
        if start == 0 {
            break;
        }
        end = start - 1;
    }
    docs.reverse();
    let doc = docs.join(" ");
    (!doc.trim().is_empty()).then_some(doc)
}

/// What a flow reads from its event, in the order the code first reads it:
/// the bare names it never assigns (`id`, `email`), and the paths under them
/// or under `event` (`shipping_address.country`, `event.total` as `total`).
fn collect_reads(e: &Expr, own: &HashSet<String>, out: &mut Names) {
    reads_of(e, own, false, out)
}

/// `own` holds names (`total`) and the paths the flow set inside one
/// (`customer.email`): a path under one of them is the flow's. `item_keys`:
/// inside a filter's condition, `line_items[qty > 10]`, where a bare name is
/// a key of each item, which only the run knows; there only the `event.`
/// paths and the business literals are the flow's.
fn reads_of(e: &Expr, own: &HashSet<String>, item_keys: bool, out: &mut Names) {
    let mut push = |name: String| out.add(&name);
    let the_flows = |root: &str| !item_keys || is_upper_name(root);
    match e {
        Expr::Var(n) if n != "event" && !own.contains(n.as_str()) && the_flows(n) => push(n.clone()),
        Expr::Field(..) => {
            // the dotted path, when it bottoms out at a name
            let mut segments = Vec::new();
            let mut at = e;
            while let Expr::Field(base, name, _) = at {
                segments.push(name.clone());
                at = base;
            }
            segments.reverse();
            let set_by_the_flow = |root: &str| {
                let mut path = root.to_string();
                own.contains(&path)
                    || segments.iter().any(|s| {
                        path.push('.');
                        path.push_str(s);
                        own.contains(&path)
                    })
            };
            match at {
                Expr::Var(root) if root == "event" => {
                    if !segments.is_empty() {
                        push(segments.join("."));
                    }
                }
                Expr::Var(root) if the_flows(root) && !set_by_the_flow(root) => {
                    segments.insert(0, root.clone());
                    push(segments.join("."));
                }
                // a path the flow set, or an item's key: not the event's
                Expr::Var(_) => {}
                other => reads_of(other, own, item_keys, out),
            }
        }
        Expr::Var(_) | Expr::Lit(_) => {}
        Expr::Shaped(_, model) => reads_of(model, own, item_keys, out),
        Expr::FString(parts) => {
            for p in parts {
                if let FStringPart::Expr(e) = p {
                    reads_of(e, own, item_keys, out);
                }
            }
        }
        Expr::Doc(fields) => fields.iter().for_each(|(_, v)| reads_of(v, own, item_keys, out)),
        Expr::Array(items) => items.iter().for_each(|i| reads_of(i, own, item_keys, out)),
        Expr::Projection(b) | Expr::Unary(_, b, _) => reads_of(b, own, item_keys, out),
        Expr::Index(a, b, _) | Expr::Bin(_, a, b, _) => {
            reads_of(a, own, item_keys, out);
            reads_of(b, own, item_keys, out);
        }
        Expr::Filter(items, cond, _) => {
            reads_of(items, own, item_keys, out);
            reads_of(cond, own, true, out);
        }
        Expr::Call(_, args, _) => args.iter().for_each(|a| reads_of(a, own, item_keys, out)),
        Expr::Invoke(_, args) => args.iter().for_each(|(_, v)| reads_of(v, own, item_keys, out)),
    }
}

/// Every name a flow gives a value to, anywhere: its assignments, its loop
/// variables, its business literals.
fn collect_own(stmts: &[Stmt], out: &mut Names) {
    for s in stmts {
        match s {
            Stmt::Assign(path, _) => {
                if let Some(root) = path.first() {
                    out.add(root);
                }
            }
            Stmt::For(var, _, body, _) => {
                out.add(var);
                collect_own(body, out);
            }
            Stmt::If(arms, otherwise) => {
                arms.iter().for_each(|(_, _, body)| collect_own(body, out));
                if let Some(body) = otherwise {
                    collect_own(body, out);
                }
            }
            Stmt::Try(body, name, handler) => {
                collect_own(body, out);
                if let Some(name) = name {
                    out.add(name);
                }
                collect_own(handler, out);
            }
            Stmt::Emit(..) | Stmt::Respond(..) | Stmt::InvokeMerge(..) | Stmt::Remember(..) => {}
        }
    }
}

/// How many statements give each name a value, at any depth: an assignment, a
/// loop's variable, a catch's name.
fn assignments(block: &Block) -> HashMap<&str, usize> {
    let mut counts = HashMap::new();
    let mut count = |name| *counts.entry(name).or_insert(0) += 1;
    walk(&block.stmts, &mut |node| match node {
        Node::Stmt(Stmt::Assign(path, _)) => path.first().into_iter().for_each(|first| count(first.as_str())),
        Node::Stmt(Stmt::For(var, ..)) => count(var.as_str()),
        Node::Stmt(Stmt::Try(_, Some(name), _)) => count(name.as_str()),
        _ => {}
    });
    counts
}

/// Each `remember` whose window names a constant gets the constant's literal
/// (ADR-0039): the parser checked it holds a duration.
fn windows_from_constants(block: &mut Block, constants: &HashMap<&str, &Value>) {
    for st in block.stmts.iter_mut() {
        match st {
            Stmt::Remember(_, window) => {
                if let Expr::Var(name) = window {
                    if let Some(value) = constants.get(name.as_str()) {
                        *window = Expr::Lit((*value).clone());
                    }
                }
            }
            Stmt::If(arms, otherwise) => {
                for (_, _, body) in arms.iter_mut() {
                    windows_from_constants(body, constants);
                }
                if let Some(body) = otherwise {
                    windows_from_constants(body, constants);
                }
            }
            Stmt::For(_, _, body, _) => windows_from_constants(body, constants),
            Stmt::Try(body, _, handler) => {
                windows_from_constants(body, constants);
                windows_from_constants(handler, constants);
            }
            Stmt::Assign(..) | Stmt::Emit(..) | Stmt::Respond(..) | Stmt::InvokeMerge(..) => {}
        }
    }
}

/// A name in capitals (`MIN_TOTAL_EUR`): how a business literal is named.
pub(crate) fn is_upper_name(name: &str) -> bool {
    name.chars().all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
        && name.chars().any(|c| c.is_ascii_uppercase())
}

/// What a flow reads from its event, in the order it runs: a name read before
/// the flow gives it a value (`email = lower(email)` reads the event's email).
/// A branch or a loop body starts from what was set before it, and what it
/// sets counts after it. An invoke gives back its arguments and what the
/// service sets (`makes`, keyed by the name the invoke uses).
/// The top-level fields of its event a flow may read, or `event` alone when
/// it reads the event whole (`event[KEY]`, `emit "x", event`): what a field
/// hidden from a shadow run can change (ADR-0034). Every name the code reads
/// counts, but its business literals, even one a branch sets first: the
/// other branch leaves it to the event. That errs on the side of naming a
/// field.
pub fn event_reads(prog: &Program) -> Vec<String> {
    if stmts_read_whole_event(&prog.stmts) {
        return vec!["event".to_string()];
    }
    let mut own: HashSet<String> = prog.surface.iter().map(|e| e.name.clone()).collect();
    let mut reads = Names::default();
    reads_of_stmts(&prog.stmts, &mut own, &mut reads);
    let mut top = Names::default();
    for r in &reads.list {
        top.add(r.split('.').next().unwrap_or(r));
    }
    // a name that is compared with an item's and that no item has fails the
    // run that has it
    walk(&prog.stmts, &mut |node| {
        let Node::Expr(Expr::Filter(_, _, scope)) = node else { return };
        for looked in scope.whose.get().iter().flat_map(|whose| &whose.looked) {
            if looked.look == Look::Lacked {
                top.add(&looked.name);
            }
        }
    });
    top.list
}

/// Every name that a condition of a filter of `stmts` writes: a name of a
/// filter is read, whoever's it is.
fn filter_names(stmts: &[Stmt]) -> HashSet<&str> {
    let mut names = HashSet::new();
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Filter(_, cond, _)) = node else { return };
        walk_expr(cond, &mut |node| {
            if let Node::Expr(Expr::Var(name)) = node {
                names.insert(name.as_str());
            }
        });
    });
    names
}

fn stmts_read_whole_event(stmts: &[Stmt]) -> bool {
    stmts.iter().any(|s| match s {
        Stmt::Assign(_, e) => reads_whole_event(e),
        Stmt::For(_, iter, body, _) => reads_whole_event(iter) || stmts_read_whole_event(body),
        Stmt::If(arms, otherwise) => {
            arms.iter().any(|(cond, _, body)| reads_whole_event(cond) || stmts_read_whole_event(body))
                || otherwise.as_ref().is_some_and(|body| stmts_read_whole_event(body))
        }
        Stmt::Emit(a, b, o, _) => reads_whole_event(a) || reads_whole_event(b) || o.as_ref().is_some_and(reads_whole_event),
        Stmt::Respond(a, b, c) => {
            reads_whole_event(a) || reads_whole_event(b) || c.as_ref().is_some_and(|c| reads_whole_event(&c.part))
        }
        Stmt::Remember(a, b) => reads_whole_event(a) || reads_whole_event(b),
        Stmt::InvokeMerge(_, args) => args.iter().any(|(_, v)| reads_whole_event(v)),
        Stmt::Try(body, _, handler) => stmts_read_whole_event(body) || stmts_read_whole_event(handler),
    })
}

/// Does `e` read the event whole? `event.total` reads one field of it.
fn reads_whole_event(e: &Expr) -> bool {
    match e {
        Expr::Var(name) => name == "event",
        Expr::Lit(_) => false,
        Expr::FString(parts) => parts.iter().any(|p| matches!(p, FStringPart::Expr(e) if reads_whole_event(e))),
        Expr::Doc(pairs) | Expr::Invoke(_, pairs) => pairs.iter().any(|(_, e)| reads_whole_event(e)),
        Expr::Array(es) | Expr::Call(_, es, _) => es.iter().any(reads_whole_event),
        Expr::Field(base, _, _) => !matches!(**base, Expr::Var(_)) && reads_whole_event(base),
        Expr::Index(a, b, _) | Expr::Filter(a, b, _) | Expr::Bin(_, a, b, _) => reads_whole_event(a) || reads_whole_event(b),
        Expr::Projection(b) | Expr::Unary(_, b, _) | Expr::Shaped(_, b) => reads_whole_event(b),
    }
}

/// The names a flow has set where it is read: one set, and the order they
/// came in, so that a branch is undone without a copy of the set.
#[derive(Default)]
struct Set {
    has: HashSet<String>,
    undo: Vec<String>,
}

impl Set {
    fn add(&mut self, name: &str) {
        if !self.has.contains(name) {
            self.has.insert(name.to_string());
            self.undo.push(name.to_string());
        }
    }

    /// Take out what was added since the set held `mark` additions.
    fn back_to(&mut self, mark: usize) -> Vec<String> {
        let added = self.undo.split_off(mark);
        added.iter().for_each(|n| {
            self.has.remove(n);
        });
        added
    }
}

fn reads_in_order(stmts: &[Stmt], set: &mut Set, makes: &HashMap<&str, Vec<&str>>, out: &mut Names) {
    for s in stmts {
        match s {
            Stmt::Assign(path, e) => {
                collect_reads(e, &set.has, out);
                // `customer.email = …` sets that field: the event's other
                // fields under `customer` are still the event's
                if !path.is_empty() {
                    set.add(&path.join("."));
                }
            }
            Stmt::For(var, iter, body, _) => {
                collect_reads(iter, &set.has, out);
                set.add(var);
                reads_in_order(body, set, makes, out);
            }
            // each branch starts from what was set before the statement; what
            // any of them sets counts after it
            Stmt::If(arms, otherwise) => {
                let (mark, mut after) = (set.undo.len(), Vec::new());
                for (cond, _, body) in arms {
                    collect_reads(cond, &set.has, out);
                    reads_in_order(body, set, makes, out);
                    after.append(&mut set.back_to(mark));
                }
                if let Some(body) = otherwise {
                    reads_in_order(body, set, makes, out);
                }
                after.iter().for_each(|n| set.add(n));
            }
            Stmt::Emit(a, b, o, _) => {
                collect_reads(a, &set.has, out);
                collect_reads(b, &set.has, out);
                if let Some(o) = o {
                    collect_reads(o, &set.has, out);
                }
            }
            Stmt::Respond(a, b, c) => {
                collect_reads(a, &set.has, out);
                collect_reads(b, &set.has, out);
                if let Some(c) = c {
                    collect_reads(&c.part, &set.has, out);
                }
            }
            Stmt::Remember(a, b) => {
                collect_reads(a, &set.has, out);
                collect_reads(b, &set.has, out);
            }
            // the catch starts from what was set before the try, and its
            // failure; what either sets counts after it
            Stmt::Try(body, name, handler) => {
                let mark = set.undo.len();
                reads_in_order(body, set, makes, out);
                let after = set.back_to(mark);
                if let Some(name) = name {
                    set.add(name);
                }
                reads_in_order(handler, set, makes, out);
                after.iter().for_each(|n| set.add(n));
            }
            Stmt::InvokeMerge(service, args) => {
                args.iter().for_each(|(_, v)| collect_reads(v, &set.has, out));
                args.iter().for_each(|(name, _)| set.add(name));
                makes.get(service.as_str()).into_iter().flatten().for_each(|n| set.add(n));
            }
        }
    }
}

fn reads_of_stmts(stmts: &[Stmt], own: &mut HashSet<String>, out: &mut Names) {
    for s in stmts {
        match s {
            Stmt::Assign(_, e) => collect_reads(e, own, out),
            Stmt::For(_, iter, body, _) => {
                collect_reads(iter, own, out);
                reads_of_stmts(body, own, out);
            }
            Stmt::If(arms, otherwise) => {
                for (cond, _, body) in arms {
                    collect_reads(cond, own, out);
                    reads_of_stmts(body, own, out);
                }
                if let Some(body) = otherwise {
                    reads_of_stmts(body, own, out);
                }
            }
            Stmt::Emit(a, b, o, _) => {
                collect_reads(a, own, out);
                collect_reads(b, own, out);
                if let Some(o) = o {
                    collect_reads(o, own, out);
                }
            }
            Stmt::Respond(a, b, c) => {
                collect_reads(a, own, out);
                collect_reads(b, own, out);
                if let Some(c) = c {
                    collect_reads(&c.part, own, out);
                }
            }
            Stmt::Remember(a, b) => {
                collect_reads(a, own, out);
                collect_reads(b, own, out);
            }
            Stmt::InvokeMerge(_, args) => args.iter().for_each(|(_, v)| collect_reads(v, own, out)),
            Stmt::Try(body, name, handler) => {
                reads_of_stmts(body, own, out);
                // the catch's name is the flow's in the catch alone
                let added = name.as_ref().filter(|n| own.insert(n.to_string()));
                reads_of_stmts(handler, own, out);
                if let Some(name) = added {
                    own.remove(name);
                }
            }
        }
    }
}

/// The emits under `stmts`, wherever they sit, with the fields they send.
fn collect_sends(stmts: &[Stmt], surface: &HashMap<&str, &Value>, inside: Option<&str>, out: &mut Vec<Value>) {
    for s in stmts {
        match s {
            Stmt::Emit(subject, body, _, _) => {
                let constant = match subject {
                    Expr::Var(n) if surface.contains_key(n.as_str()) => Some(n.clone()),
                    _ => None,
                };
                let fields: Vec<Value> = match body {
                    Expr::Doc(pairs) => pairs
                        .iter()
                        .map(|(name, v)| json!({"name": name, "from": render_atom(v)}))
                        .collect(),
                    _ => Vec::new(),
                };
                out.push(json!({
                    "subject": resolve_subject(subject, surface),
                    "constant": constant,
                    "fields": fields,
                    "whole": match body { Expr::Doc(_) => None, other => render_atom(other) },
                    "inside": inside,
                }));
            }
            Stmt::If(arms, otherwise) => {
                arms.iter().for_each(|(_, _, body)| collect_sends(body, surface, Some("when"), out));
                if let Some(body) = otherwise {
                    collect_sends(body, surface, Some("when"), out);
                }
            }
            Stmt::For(_, _, body, _) => collect_sends(body, surface, Some("each"), out),
            // what a catch sends goes out on a failure: a condition too
            Stmt::Try(body, _, handler) => {
                collect_sends(body, surface, inside, out);
                collect_sends(handler, surface, Some("when"), out);
            }
            Stmt::Assign(..) | Stmt::Respond(..) | Stmt::InvokeMerge(..) | Stmt::Remember(..) => {}
        }
    }
}

/// The source of one top-level statement, from where it starts to where the
/// next one does: `src` from `start` to `end`, without the blank and comment
/// lines that trail it. A statement that begins its line keeps its indent.
fn statement_text(src: &str, start: usize, end: usize) -> String {
    let before = &src[..start];
    let indent = before.len() - before.trim_end_matches([' ', '\t']).len();
    let start = match before[..start - indent].chars().next_back() {
        None | Some('\n' | '\u{feff}') => start - indent,
        _ => start,
    };
    let mut lines: Vec<&str> = src[start..end].lines().collect();
    while lines.last().is_some_and(|l| l.trim().is_empty() || l.trim_start().starts_with('#')) {
        lines.pop();
    }
    lines.join("\n").trim_end().to_string()
}

/// One flow as its page shows it: the event fields it reads, its top-level
/// statements in order with their source text, and where it sends. A `set`
/// step is a value the flow computes (`order_ref = split(id, "#")[1]`); `each`
/// a loop and what it builds; `when` a condition, which the rules-view
/// renders; `invoke` a service it composes. A business literal is no step: the
/// surface carries it. `services` holds what each service the flow invokes
/// gives a value to: those values come from the service, not the event.
pub fn flow_shape(prog: &Program, src: &str, services: &[(String, Vec<String>)]) -> Value {
    let surface = by_name(&prog.surface);
    let mut own = Names::default();
    prog.surface.iter().for_each(|e| own.add(&e.name));
    collect_own(&prog.stmts, &mut own);
    let mut made_by = serde_json::Map::new();
    for (service, names) in services {
        for name in names {
            if !own.has.contains(name) {
                own.add(name);
                made_by.entry(name.clone()).or_insert_with(|| json!(service));
            }
        }
    }
    let mut reads = Names::default();
    let mut set = Set::default();
    prog.surface.iter().for_each(|e| set.add(&e.name));
    let mut makes: HashMap<&str, Vec<&str>> = HashMap::new();
    for (service, names) in services {
        makes.entry(service).or_default().extend(names.iter().map(String::as_str));
    }
    reads_in_order(&prog.stmts, &mut set, &makes, &mut reads);

    // A value a loop builds (`positions = []`, then `positions = positions + …`
    // in the loop) is one step, the loop's: its empty start is no step.
    let mut built = Names::default();
    for s in prog.stmts.iter() {
        if let Stmt::For(_, _, body, _) = s {
            collect_own(body, &mut built);
        }
    }

    let lines = &prog.stmts.lines;
    let mut steps = Vec::new();
    for (i, s) in prog.stmts.iter().enumerate() {
        let line = lines[i];
        if line == 0 {
            continue; // a business literal
        }
        // the constants are first; `starts` has one place for each of the
        // others, and the next statement or constant ends this one
        let start = prog.starts[i - prog.surface.len()];
        let end = prog.starts.get(i - prog.surface.len() + 1).copied().unwrap_or(src.len());
        let constant = prog.surface.partition_point(|e| e.value_span.0 < start);
        // a constant begins at its name, before its value
        let named = prog.surface.get(constant).and_then(|e| src[..e.value_span.0].rfind(&e.name));
        let end = named.map_or(end, |at| end.min(at));
        let text = statement_text(src, start, end);
        // every name a statement reads (event fields, values made before,
        // literals), the literals apart: the page edits them in place
        let split = |read: Names| {
            let (mut used, mut literals) = (Names::default(), Names::default());
            for n in &read.list {
                let root = n.split('.').next().unwrap_or(n);
                if surface.contains_key(root) {
                    literals.add(root);
                } else {
                    used.add(n);
                }
            }
            (used, literals)
        };
        let uses = |e: &Expr| {
            let mut read = Names::default();
            collect_reads(e, &HashSet::new(), &mut read);
            split(read)
        };
        match s {
            Stmt::Assign(path, e) => {
                let name = path.join(".");
                let empty_start = matches!(e, Expr::Array(a) if a.is_empty())
                    || matches!(e, Expr::Doc(d) if d.is_empty())
                    || matches!(e, Expr::Lit(_));
                if path.len() == 1 && built.has.contains(&path[0]) && empty_start {
                    continue;
                }
                let code = text.split_once('=').map(|(_, rhs)| rhs.trim()).unwrap_or(&text).to_string();
                let (used, literals) = uses(e);
                steps.push(json!({"kind": "set", "line": line, "name": name, "code": code,
                                  "uses": used.list, "literals": literals.list}));
            }
            Stmt::For(var, iter, body, _) => {
                let mut builds = Names::default();
                collect_own(body, &mut builds);
                builds.list.retain(|n| n != var);
                let mut read = Names::default();
                collect_reads(iter, &HashSet::new(), &mut read);
                reads_of_stmts(body, &mut HashSet::from([var.clone()]), &mut read);
                let (used, literals) = split(read);
                steps.push(json!({"kind": "each", "line": line, "var": var, "over": render_atom(iter),
                                  "builds": builds.list, "code": text, "uses": used.list, "literals": literals.list}));
            }
            // a try runs its catch on a failure: a condition, as the page shows one
            Stmt::If(..) | Stmt::Try(..) => steps.push(json!({"kind": "when", "line": line, "code": text})),
            Stmt::Remember(key, window) => {
                let (mut used, mut literals) = uses(key);
                let (more, more_literals) = uses(window);
                used.extend(more);
                literals.extend(more_literals);
                steps.push(json!({"kind": "remember", "line": line, "code": text, "uses": used.list, "literals": literals.list}));
            }
            Stmt::Emit(a, b, _, _) | Stmt::Respond(a, b, _) => {
                let kind = if matches!(s, Stmt::Emit(..)) { "emit" } else { "respond" };
                let (mut used, mut literals) = uses(a);
                let options = match s {
                    Stmt::Emit(_, _, Some(o), _) => Some(o),
                    Stmt::Respond(_, _, Some(c)) => Some(&c.part),
                    _ => None,
                };
                for e in std::iter::once(b).chain(options) {
                    let (more, more_literals) = uses(e);
                    used.extend(more);
                    literals.extend(more_literals);
                }
                steps.push(json!({"kind": kind, "line": line, "code": text, "uses": used.list, "literals": literals.list}));
            }
            Stmt::InvokeMerge(service, args) => {
                let (mut used, mut literals) = (Names::default(), Names::default());
                for (_, v) in args {
                    let (u, l) = uses(v);
                    used.extend(u);
                    literals.extend(l);
                }
                steps.push(json!({"kind": "invoke", "line": line, "service": service, "code": text,
                                  "uses": used.list, "literals": literals.list}))
            }
        }
    }
    let mut sends = Vec::new();
    collect_sends(&prog.stmts, &surface, None, &mut sends);
    let mut out = json!({
        "reads": reads.list,
        "steps": steps,
        "sends": sends,
        "invokes": prog.invokes,
        "made_by": made_by,
        "docs": prog.surface.iter()
            .filter_map(|e| literal_doc(src, e.value_span.0).map(|d| (e.name.clone(), Value::String(d))))
            .collect::<serde_json::Map<String, Value>>(),
    });
    // the shape it takes (`EVENT`), a line a name
    if let Some(model) = &prog.event {
        let line = |l: shape::Line| json!({"name": l.name, "kind": l.kind, "optional": l.optional});
        out["takes"] = Value::Array(shape::lines(model).into_iter().map(line).collect());
    }
    out
}

// ───────────────────────────── parser ─────────────────────────────

struct Parser<'a> {
    toks: &'a [Spanned],
    i: usize,
    src: &'a str,
    /// Where each line ends in `src`, to give a statement its line.
    newlines: &'a [usize],
    /// Each `remember` window a constant holds, with where it is named: the
    /// constant is checked once the file is read, wherever it is written.
    windows: Vec<(String, usize)>,
    /// Where the model of each `check` is written.
    models: Vec<ModelAt>,
    /// The first line that gives each UPPERCASE name a value, a constant or a
    /// statement: no constant is written below it.
    assigned: HashMap<String, u32>,
    /// The levels the code being read is in: blocks, and the expressions an
    /// expression is part of (`CODE_DEPTH`).
    depth: usize,
    /// What is read is only tried: its errors have no message.
    quiet: bool,
    /// The source, for what a program keeps of it.
    text: Arc<Source>,
    config: Config,
}

/// What a flow that holds a constant of another use under `EVENT` is told.
const OTHER_NAME: &str = "; a constant of another use takes another name";

/// Where the model of a `check` is written: at the call, as these bytes, or
/// as the literal of a constant.
enum ModelAt {
    Here(usize, usize),
    Constant(String),
}

/// Each `name?` of `toks`, those of the f-strings too: where the name stands,
/// and where its `?` does.
fn optional_names(toks: &[Spanned], out: &mut Vec<(usize, usize, usize)>) {
    for (n, t) in toks.iter().enumerate() {
        match &t.tok {
            Tok::Q => {
                if let Some(name) = n.checked_sub(1).map(|before| &toks[before]) {
                    out.push((name.pos, name.end, t.pos));
                }
            }
            Tok::FStr(parts) => {
                for part in parts {
                    if let FPart::Expr(inner) = part {
                        optional_names(inner, out);
                    }
                }
            }
            _ => {}
        }
    }
}

impl<'a> Parser<'a> {
    /// Refuses a `name?:` that no model reads (ADR-0061): the key would be
    /// sent with its `?`. `models` are the bytes that a model is written in.
    fn only_models_write_optional(&self, models: &[(usize, usize)]) -> Result<(), String> {
        let mut names = Vec::new();
        optional_names(self.toks, &mut names);
        let within = |at: usize| models.iter().any(|&(from, to)| from <= at && at < to);
        match names.into_iter().find(|&(_, _, at)| !within(at)) {
            None => Ok(()),
            Some((from, to, at)) => {
                let name: String = self.src[from..to].chars().take(40).collect();
                let why = format!("`{name}?:` says that a name may be missing, which only a model says (EVENT, API_RESPONSE, check)");
                Err(self.err_on(at, &why))
            }
        }
    }

    /// What `read` reads, one level deeper than here: refused past
    /// `CODE_DEPTH` before it is read, so that the parser's own stack stays
    /// within the bound.
    fn deeper<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        if self.depth >= CODE_DEPTH {
            return Err(self.err(&too_deep()));
        }
        self.depth += 1;
        let out = read(self);
        self.depth -= 1;
        out
    }

    /// An expression `depth` levels deep, read at this level: refused when it
    /// puts code past `CODE_DEPTH`. A chain of operators, field reads or
    /// indexes deepens it with no recursion of the parser's, so a chain is
    /// checked as it grows, and so is what recursion gives back.
    fn fits(&self, depth: usize) -> Result<usize, String> {
        // the expression being read is the last level `self.depth` counts
        if self.depth.saturating_sub(1) + depth > CODE_DEPTH {
            return Err(self.err(&too_deep()));
        }
        Ok(depth)
    }

    fn peek(&self) -> &Tok {
        self.toks.get(self.i).map(|s| &s.tok).unwrap_or(&Tok::Newline)
    }
    fn peek2(&self) -> Option<&Tok> {
        self.toks.get(self.i + 1).map(|s| &s.tok)
    }
    fn pos(&self) -> usize {
        self.toks
            .get(self.i)
            .map(|s| s.pos)
            .unwrap_or_else(|| self.toks.last().map(|s| s.pos).unwrap_or(0))
    }
    fn next(&mut self) -> Tok {
        let t = self
            .toks
            .get(self.i)
            .map(|s| s.tok.clone())
            .unwrap_or(Tok::Newline);
        self.i += 1;
        t
    }
    /// The error `msg` on the line of `pos`, or nothing where what it reads
    /// is only tried, and no error is kept (`quiet`).
    fn err_on(&self, pos: usize, msg: &str) -> String {
        if self.quiet {
            return String::new();
        }
        format!("line {}: {msg}", self.line_of(pos))
    }
    fn err(&self, msg: &str) -> String {
        self.err_on(self.pos(), msg)
    }
    /// Where the token just read ends.
    fn read_to(&self) -> usize {
        self.toks[self.i - 1].end
    }
    /// An error on the line of the token just read.
    fn err_before(&self, msg: &str) -> String {
        self.err_on(self.toks[self.i - 1].pos, msg)
    }
    /// After an item of a list, a document or a call: a comma, the closing
    /// bracket or, where `lines` part the items, a line break.
    fn separator(&mut self, close: Tok, lines: bool) -> Result<(), String> {
        let broke = lines && *self.peek() == Tok::Newline;
        if lines {
            self.skip_newlines();
        }
        if *self.peek() == Tok::Comma {
            self.next();
            if lines {
                self.skip_newlines();
            }
        } else if !broke && *self.peek() != close && *self.peek() != Tok::Newline {
            // what follows, as it is written
            let from = self.pos();
            let rest = &self.src[from..];
            let end = match lex_string(self.src, from) {
                Ok((_, end)) if rest.starts_with('"') => end - from,
                _ => rest.find(|c: char| c.is_whitespace() || ",)]}".contains(c)).unwrap_or(rest.len()).max(1),
            };
            let next: String = rest[..end].chars().take(40).collect();
            return Err(self.err(&format!("a comma is missing before `{next}`")));
        }
        Ok(())
    }
    /// The line the next token is on, from 1.
    fn line(&self) -> u32 {
        self.line_of(self.pos())
    }
    fn line_of(&self, pos: usize) -> u32 {
        (self.newlines.partition_point(|&nl| nl < pos) + 1) as u32
    }
    /// A line a file holds once, as `source` or `api`: `first` is where it
    /// was read.
    fn once(&self, first: &mut Option<u32>, word: &str) -> Result<(), String> {
        match first.replace(self.line()) {
            Some(first) => Err(self.err(&format!("a second `{word}` line, the first is on line {first}: a file holds one"))),
            None => Ok(()),
        }
    }
    fn eat(&mut self, t: Tok, what: &str) -> Result<(), String> {
        if *self.peek() == t {
            self.i += 1;
            Ok(())
        } else {
            Err(self.err(&format!("expected {what}, found {:?}", self.peek())))
        }
    }
    fn skip_newlines(&mut self) {
        while self.i < self.toks.len() && *self.peek() == Tok::Newline {
            self.i += 1;
        }
    }
    /// A name in key position: doc keys, field names after `.`, assignment
    /// path segments, invoke argument names. Keywords are allowed HERE (an
    /// EvidenceFact has a field literally called `source`; real-world JSON has
    /// keys named `in`, `end`, `tool`…) — but never as variable names.
    fn word(&mut self, what: &str) -> Result<String, String> {
        match word_of(self.peek()) {
            Some(w) => {
                self.i += 1;
                Ok(w)
            }
            None => Err(self.err(&format!("expected {what}, found {:?}", self.peek()))),
        }
    }
    /// The key of a document, with the `?` that may follow it: `name?:` is
    /// `"name?":`, which a shape reads as a name that may be missing.
    fn optional(&mut self, mut key: String) -> String {
        if *self.peek() == Tok::Q {
            self.next();
            key.push('?');
        }
        key
    }
    fn at_end(&self) -> bool {
        self.i >= self.toks.len() - 1
    }
    /// Whether a `catch` starts here: `catch:` or `catch e:`. `try`, `catch`
    /// and `remember` are words of the language only where they start their
    /// statement, so that a variable or a field of an event keeps such a name.
    fn at_catch(&self) -> bool {
        matches!(self.peek(), Tok::Ident(w) if w == "catch")
            && match self.peek2() {
                Some(Tok::Colon) => true,
                Some(Tok::Ident(_)) => matches!(self.toks.get(self.i + 2).map(|s| &s.tok), Some(Tok::Colon)),
                _ => false,
            }
    }

    fn program(&mut self) -> Result<Program, String> {
        let mut source = None;
        let mut tool = None;
        let mut driver = None;
        let mut api = None;
        // the constants go before every other statement
        let mut constants = Block::default();
        let mut stmts = Block::default();
        let mut surface: Vec<SurfaceEntry> = Vec::new();
        let mut starts = Vec::new();
        // where each constant's literal begins, in the tokens
        let mut written = HashMap::new();
        let [mut source_at, mut tool_at, mut driver_at, mut api_at] = [None; 4];
        loop {
            self.skip_newlines();
            if self.at_end() {
                break;
            }
            if *self.peek() == Tok::Source {
                let at = self.pos();
                self.once(&mut source_at, "source")?;
                self.next();
                match self.next() {
                    Tok::Str(s) => {
                        subject::reads(subject::root(), &s).map_err(|e| self.err_on(at, &format!("source {e}")))?;
                        source = Some(s)
                    }
                    _ => return Err(self.err("source expects a string subject")),
                }
                continue;
            }
            if *self.peek() == Tok::Tool {
                self.once(&mut tool_at, "tool")?;
                self.next();
                match self.next() {
                    Tok::Str(s) => tool = Some(s),
                    _ => return Err(self.err("tool expects a string description")),
                }
                continue;
            }
            if *self.peek() == Tok::Driver {
                self.once(&mut driver_at, "driver")?;
                self.next();
                match self.next() {
                    Tok::Str(s) => driver = Some(s),
                    _ => return Err(self.err("driver expects a string driver name")),
                }
                continue;
            }
            if *self.peek() == Tok::Api {
                self.once(&mut api_at, "api")?;
                let at = self.pos();
                self.next();
                match self.next() {
                    Tok::Str(s) => {
                        check_api(&s).map_err(|e| self.err_on(at, &e))?;
                        api = Some(s)
                    }
                    _ => return Err(self.err("api expects a string like \"POST /orders\"")),
                }
                continue;
            }
            if let Tok::Ident(name) = self.peek().clone() {
                if is_upper_name(&name) && self.peek2() == Some(&Tok::Eq) {
                    let save = self.i;
                    let line = self.line();
                    self.i += 2;
                    let start = self.pos();
                    let read = self.config.read.len();
                    if let Some((value, entry_spans, end)) = self.try_literal()? {
                        for configured in &mut self.config.read[read..] {
                            configured.constant.clone_from(&name);
                        }
                        if let Some(first) = self.assigned.insert(name.clone(), line) {
                            let other = if name == "EVENT" && driver.is_none() { OTHER_NAME } else { "" };
                            return Err(format!("line {line}: the constant {name} is written twice, first on line {first}{other}"));
                        }
                        written.insert(name.clone(), save + 2);
                        constants.push(0, Stmt::Assign(vec![name.clone()], Expr::Lit(value.clone())));
                        surface.push(SurfaceEntry {
                            name,
                            value,
                            value_span: (start, end),
                            entry_spans,
                        });
                        continue;
                    }
                    self.i = save;
                }
            }
            let line = self.line();
            starts.push(self.pos());
            let stmt = self.stmt()?;
            stmts.push(line, stmt);
        }
        let mut stmts = constants.followed_by(stmts);
        let counts = assignments(&stmts);
        let literals = by_name(&surface);
        for (name, at) in &self.windows {
            match literals.get(name.as_str()) {
                Some(Value::String(text)) => {
                    window_of(text).map_err(|e| self.err_on(*at, &format!("{name}: {e}")))?;
                    // the window is the constant's literal: another value
                    // the flow gives it would not be the window
                    if counts.get(name.as_str()).is_some_and(|&n| n > 1) {
                        return Err(self.err_on(*at, &format!("the window of `remember` is the literal of {name}, and the flow sets {name} elsewhere too: give that window a constant of its own")));
                    }
                }
                _ => {
                    return Err(self.err_on(*at, &format!("the window of `remember` is a duration: {name} is no constant of the flow that holds one, as {name} = \"7d\" does")))
                }
            }
        }
        // A window a constant holds is the constant's literal, whatever the
        // flow reads at run time.
        // only an `api` flow has a caller to give a content type to
        if api.is_none() {
            let mut first = None;
            walk(&stmts, &mut |node| {
                if let Node::Stmt(Stmt::Respond(_, _, Some(sent_as))) = node {
                    first.get_or_insert(sent_as.at);
                }
            });
            if let Some(at) = first {
                return Err(self.err_on(at, "only an `api` flow answers a request: leave out the third part of this respond"));
            }
        }
        let windows: HashMap<&str, &Value> = self
            .windows
            .iter()
            .filter_map(|(name, _)| literals.get(name.as_str()).map(|v| (name.as_str(), *v)))
            .collect();
        if !windows.is_empty() {
            windows_from_constants(&mut stmts, &windows);
        }
        let mut warnings = Vec::new();
        let counts = assignments(&stmts);
        // what a date or a number is read and written with, as the source
        // says it (ADR-0053)
        let set_once: HashMap<&str, &Value> = surface
            .iter()
            .filter(|e| counts.get(e.name.as_str()) == Some(&1))
            .map(|e| (e.name.as_str(), &e.value))
            .collect();
        dated::check(&stmts, &set_once)?;
        charsets::check(&stmts, &set_once)?;
        patterns::check(&stmts, &set_once)?;
        digests::check(&stmts, &set_once)?;
        // a model is read from the literal its constant was written with,
        // which keeps the order of its keys
        let event_at = written.get("EVENT").and_then(|&i| self.toks.get(i)).map_or(0, |t| t.pos);
        let mut literal = |name: &str| {
            set_once.get(name).filter(|value| value.is_object() || value.is_array())?;
            let end = self.i;
            self.i = *written.get(name)?;
            (self.config.again, self.config.unordered) = (true, false);
            let kept = self.config.read.len();
            let read = self.expr_deep(0).ok();
            self.config.read.truncate(kept);
            self.config.again = false;
            let optional = self.toks.get(*written.get(name)?..self.i)?.iter().any(|t| t.tok == Tok::Q);
            self.i = end;
            let unordered = self.config.unordered;
            read.map(|(expr, _)| texts::Constant { expr, optional, unordered })
        };
        texts::check(&stmts, &mut literal)?;
        // a connector's constants are its settings: it takes no message
        let (mut event, mut response) = (None, None);
        if driver.is_none() {
            let shaped = |name: &str| set_once.contains_key(name);
            if counts.contains_key("EVENT") {
                let refused = |why: String| format!("EVENT: {why}");
                let no_shape = |why: &str| format!("EVENT: {why}{OTHER_NAME}");
                if !shaped("EVENT") {
                    return Err(no_shape("the shape of what the flow takes is a literal, `EVENT = {…}`, written once"));
                }
                let at = event_at;
                let read = literal("EVENT").map(|it| model::read(&it.expr, model::Of::Shape));
                let model = match read {
                    Some(Ok(model)) => model,
                    // a text or a number: no model was meant there
                    Some(Err(why)) if !set_once.get("EVENT").is_some_and(|v| v.is_object() || v.is_array()) => {
                        return Err(self.err_on(at, &no_shape(&why)))
                    }
                    Some(Err(why)) => return Err(self.err_on(at, &refused(why))),
                    None => return Err(self.err_on(at, &no_shape("it is the model of a document or of a list: `{name: \"string\"}`"))),
                };
                match &model {
                    model::Model::Doc(_) => {}
                    model::Model::List(_) if tool.is_none() => {}
                    model::Model::List(_) => {
                        return Err(self.err_on(at, &refused("the arguments of a tool are a document, never a list".into())))
                    }
                    _ => return Err(self.err_on(at, &no_shape("it is the model of a document or of a list"))),
                }
                if api.is_some() && counts.contains_key("API_REQUEST") {
                    return Err(self.err_on(at, "API_REQUEST stands beside EVENT: EVENT says it, and checks it. Leave API_REQUEST out"));
                }
                if api.as_deref().is_some_and(|spec| spec.starts_with("GET ")) {
                    return Err(self.err_on(at, "EVENT is the shape of a body, and a GET has none"));
                }
                event = Some(Arc::new(model));
            }
            // in the same notation, and for OpenAPI alone: what is none in it
            // is read as before
            if api.is_some() {
                let read = literal("API_RESPONSE").and_then(|it| model::read(&it.expr, model::Of::Shape).ok());
                response = read.map(Arc::new);
            }
        }
        // `name?:` is read in a model, and nowhere else
        let mut models = Vec::new();
        for at in &self.models {
            match at {
                ModelAt::Here(from, to) => models.push((*from, *to)),
                ModelAt::Constant(name) => models.extend(surface.iter().filter(|e| e.name == *name).map(|e| e.value_span)),
            }
        }
        if driver.is_none() {
            let named = |e: &&SurfaceEntry| e.name == "EVENT" || e.name == "API_RESPONSE";
            models.extend(surface.iter().filter(named).map(|e| e.value_span));
        }
        self.only_models_write_optional(&models)?;
        let constants: HashMap<&str, &str> = surface
            .iter()
            .filter(|e| counts.get(e.name.as_str()) == Some(&1))
            .filter_map(|e| e.value.as_str().map(|s| (e.name.as_str(), s)))
            .collect();
        check_emits(&stmts, &constants, source.as_deref(), &mut warnings)?;
        check_responds(&stmts, None, &mut warnings)?;
        let mut prog = Program {
            source,
            tool,
            driver,
            api,
            event,
            response,
            stmts,
            surface,
            configured: std::mem::take(&mut self.config.read),
            emit_subjects: Vec::new(),
            invokes: Vec::new(),
            warnings,
            secret_refs: Vec::new(),
            constants: Arc::default(),
            keeps_merged: false,
            starts,
        };
        let mut names: Vec<String> = prog.surface.iter().map(|e| e.name.clone()).collect();
        names.sort_unstable();
        prog.constants = names.into();
        let consts: HashMap<&str, &str> =
            prog.surface.iter().filter_map(|e| Some((e.name.as_str(), e.value.as_str()?))).collect();
        let (mut emits, mut invokes) = (Names::default(), Names::default());
        collect_static(&prog.stmts, &consts, &mut emits, &mut invokes);
        prog.emit_subjects = emits.list;
        prog.invokes = invokes.list;
        if prog.driver.as_deref().is_some_and(|d| crate::connectors::answer::DRIVERS.contains(&d)) {
            if let Some(Err(why)) = reads_claim(&prog) {
                prog.warnings.push(why);
            }
        }
        // static secret references: EVERY secret("path/key") call, wherever it
        // sits — a direct assignment, a HEADERS doc, an f-string, a condition.
        // The panel's Secrets inventory depends on this being exhaustive.
        fn walk_expr(e: &Expr, ctx: &str, out: &mut Vec<(String, String)>) {
            match e {
                Expr::Call(name, args, _) => {
                    if name == "secret" {
                        if let Some(Expr::Lit(Value::String(r))) = args.first() {
                            let entry = (ctx.to_string(), r.clone());
                            out.push(entry);
                        }
                    }
                    for a in args {
                        walk_expr(a, ctx, out);
                    }
                }
                Expr::FString(parts) => {
                    for p in parts {
                        if let FStringPart::Expr(e) = p {
                            walk_expr(e, ctx, out);
                        }
                    }
                }
                Expr::Doc(fields) => {
                    for (_, v) in fields {
                        walk_expr(v, ctx, out);
                    }
                }
                Expr::Array(items) => {
                    for i in items {
                        walk_expr(i, ctx, out);
                    }
                }
                Expr::Field(b, _, _) | Expr::Projection(b) | Expr::Unary(_, b, _) | Expr::Shaped(_, b) => {
                    walk_expr(b, ctx, out)
                }
                Expr::Index(a, b, _) | Expr::Filter(a, b, _) | Expr::Bin(_, a, b, _) => {
                    walk_expr(a, ctx, out);
                    walk_expr(b, ctx, out);
                }
                Expr::Invoke(_, args) => {
                    for (_, v) in args {
                        walk_expr(v, ctx, out);
                    }
                }
                Expr::Lit(_) | Expr::Var(_) => {}
            }
        }
        fn walk_stmts(stmts: &[Stmt], out: &mut Vec<(String, String)>) {
            for s in stmts {
                match s {
                    Stmt::Assign(path, e) => walk_expr(e, &path.join("."), out),
                    Stmt::Emit(a, b, o, _) => {
                        walk_expr(a, "emit", out);
                        walk_expr(b, "emit", out);
                        if let Some(o) = o {
                            walk_expr(o, "emit", out);
                        }
                    }
                    Stmt::Respond(a, b, c) => {
                        walk_expr(a, "respond", out);
                        walk_expr(b, "respond", out);
                        if let Some(c) = c {
                            walk_expr(&c.part, "respond", out);
                        }
                    }
                    Stmt::InvokeMerge(_, args) => {
                        for (_, v) in args {
                            walk_expr(v, "invoke", out);
                        }
                    }
                    Stmt::If(arms, els) => {
                        for (c, _span, b) in arms {
                            walk_expr(c, "if", out);
                            walk_stmts(b, out);
                        }
                        if let Some(b) = els {
                            walk_stmts(b, out);
                        }
                    }
                    Stmt::For(_, it, b, _) => {
                        walk_expr(it, "for", out);
                        walk_stmts(b, out);
                    }
                    Stmt::Try(body, _, handler) => {
                        walk_stmts(body, out);
                        walk_stmts(handler, out);
                    }
                    Stmt::Remember(key, window) => {
                        walk_expr(key, "remember", out);
                        walk_expr(window, "remember", out);
                    }
                }
            }
        }
        walk_stmts(&prog.stmts, &mut prog.secret_refs);
        // each once, where it was first
        let mut seen = HashSet::new();
        prog.secret_refs.retain(|r| seen.insert(r.clone()));
        Ok(prog)
    }

    fn try_literal(
        &mut self,
    ) -> Result<Option<(Value, Vec<(String, (usize, usize))>, usize)>, String> {
        let save = self.i;
        let configured = self.config.read.len();
        self.config.unset = None;
        self.config.path.clear();
        self.quiet = true;
        let read = self.literal_value();
        self.quiet = false;
        match read {
            Ok((v, spans, end)) if *self.peek() == Tok::Newline => match self.config.unset.take() {
                // a literal, whose name has no value: no expression to try
                Some(why) => Err(why),
                None => Ok(Some((v, spans, end))),
            },
            _ => {
                self.i = save;
                self.config.read.truncate(configured);
                Ok(None)
            }
        }
    }

    /// The value of `config("…")`, whose `config` was just read: a `null`
    /// where the name has none, which `try_literal` says.
    fn configured_value(&mut self) -> Result<Value, String> {
        let line = self.line_of(self.toks[self.i - 1].pos);
        self.next();
        let Tok::Str(name) = self.next() else { return Err(self.err_before(CONFIG_PLACE)) };
        self.eat(Tok::RParen, ")")?;
        let table = self.config.table.get_or_insert_with(crate::configured::current);
        match table.value(&name) {
            Ok((value, from)) => {
                let (at, constant) = (self.config.path.clone(), String::new());
                self.config.read.push(Configured { constant, at, name, value: value.clone(), from });
                Ok(value)
            }
            Err(why) => {
                self.config.unset.get_or_insert_with(|| format!("line {line}: {why}"));
                Ok(Value::Null)
            }
        }
    }

    /// Parse a pure literal, returning (value, doc entry spans, end byte):
    /// the byte past its last token.
    fn literal_value(&mut self) -> Result<(Value, Vec<(String, (usize, usize))>, usize), String> {
        self.deeper(Self::literal_here)
    }

    fn literal_here(&mut self) -> Result<(Value, Vec<(String, (usize, usize))>, usize), String> {
        match self.next() {
            Tok::Ident(word) if word == "config" && *self.peek() == Tok::LParen => {
                let value = self.configured_value()?;
                Ok((value, vec![], self.read_to()))
            }
            Tok::Str(_) | Tok::Num(_) | Tok::True | Tok::False | Tok::Null => {
                let v = match &self.toks[self.i - 1].tok {
                    Tok::Str(s) => Value::String(s.clone()),
                    Tok::Num(n) => Value::Number(n.clone()),
                    Tok::True => Value::Bool(true),
                    Tok::False => Value::Bool(false),
                    _ => Value::Null,
                };
                Ok((v, vec![], self.read_to()))
            }
            Tok::BadNum(why) => Err(self.err_before(&why)),
            Tok::Minus => match self.next() {
                Tok::BadNum(why) => Err(self.err_before(&why)),
                Tok::Num(n) => match numbers::minus_refusal(&n) {
                    Some(why) => Err(self.err_before(&why)),
                    None => Ok((numbers::neg(&n), vec![], self.read_to())),
                },
                _ => Err(self.err("expected number")),
            },
            Tok::LBrack => {
                let mut items = Vec::new();
                self.skip_newlines();
                while *self.peek() != Tok::RBrack {
                    self.config.path.push(items.len().to_string());
                    let read = self.literal_value();
                    self.config.path.pop();
                    items.push(read?.0);
                    self.separator(Tok::RBrack, true)?;
                }
                self.next();
                Ok((Value::Array(items), vec![], self.read_to()))
            }
            Tok::LBrace => {
                let mut map = Map::new();
                let mut spans = Vec::new();
                self.skip_newlines();
                while *self.peek() != Tok::RBrace {
                    let key = self.word("key")?;
                    let key = self.optional(key);
                    // no literal: the expression's parser says where
                    if map.contains_key(&key) {
                        return Err(self.err("a key written twice"));
                    }
                    self.eat(Tok::Colon, ":")?;
                    let vstart = self.pos();
                    self.config.path.push(key.clone());
                    let read = self.literal_value();
                    self.config.path.pop();
                    let (v, _, vend) = read?;
                    spans.push((key.clone(), (vstart, vend)));
                    map.insert(key, v);
                    self.separator(Tok::RBrace, true)?;
                }
                self.next();
                Ok((Value::Object(map), spans, self.read_to()))
            }
            _ => Err(self.err("not a literal")),
        }
    }

    fn block(&mut self) -> Result<Block, String> {
        self.deeper(Self::block_here)
    }

    fn block_here(&mut self) -> Result<Block, String> {
        let mut block = Block::default();
        loop {
            self.skip_newlines();
            match self.peek() {
                Tok::End | Tok::Elif | Tok::Else => break,
                _ if self.at_catch() => break,
                _ => {}
            }
            if self.at_end() {
                return Err(self.err("missing `end`"));
            }
            let line = self.line();
            let stmt = self.stmt()?;
            block.push(line, stmt);
        }
        Ok(block)
    }

    /// An invoke's service and arguments, and how deep its deepest argument
    /// is.
    fn invoke_args(&mut self) -> Result<(String, Vec<(String, Expr)>, usize), String> {
        let mut name = match self.next() {
            Tok::Ident(n) => n,
            _ => return Err(self.err("expected service name after invoke")),
        };
        // qualified reference: invoke pkg:service(...)
        if *self.peek() == Tok::Colon {
            if let Some(Tok::Ident(_)) = self.peek2() {
                self.next();
                if let Tok::Ident(svc) = self.next() {
                    name = format!("{name}:{svc}");
                }
            }
        }
        self.eat(Tok::LParen, "(")?;
        let mut args = Vec::new();
        let mut deepest = 0;
        let mut given = HashSet::new();
        while *self.peek() != Tok::RParen {
            if word_of(self.peek()).as_deref() == Some("event") {
                return Err(self.err("an argument is not named `event`: in a service, `event` is all its arguments, so write `order: event`"));
            }
            let key = self.word("argument name")?;
            if !given.insert(key.clone()) {
                return Err(self.err_before(&format!("the argument {key:?} is given twice to this invoke")));
            }
            self.eat(Tok::Colon, ":")?;
            let (arg, depth) = self.expr_deep(0)?;
            deepest = deepest.max(depth);
            args.push((key, arg));
            self.separator(Tok::RParen, false)?;
        }
        self.next();
        Ok((name, args, deepest))
    }

    fn stmt(&mut self) -> Result<Stmt, String> {
        match self.peek().clone() {
            Tok::Emit => {
                self.next();
                let subject = self.expr(0)?;
                self.eat(Tok::Comma, ",")?;
                let start = self.pos();
                let payload = self.expr(0)?;
                let named = match &payload {
                    Expr::Var(name) => name != "event",
                    Expr::Field(..) | Expr::Index(..) | Expr::Projection(_) => true,
                    _ => false,
                };
                let named = named.then(|| self.at(start));
                let options = if *self.peek() == Tok::Comma {
                    self.next();
                    let options = self.expr(0)?;
                    check_literal_options(&options)?;
                    Some(options)
                } else {
                    None
                };
                Ok(Stmt::Emit(subject, payload, options, named))
            }
            Tok::Respond => {
                self.next();
                let status = self.expr(0)?;
                self.eat(Tok::Comma, ",")?;
                let body = self.expr(0)?;
                let sent_as = if *self.peek() == Tok::Comma {
                    self.next();
                    let at = self.pos();
                    let part = self.expr(0)?;
                    check_respond_as(&part).map_err(|why| self.err_on(at, &why))?;
                    Some(Box::new(RespondAs { part, at }))
                } else {
                    None
                };
                Ok(Stmt::Respond(status, body, sent_as))
            }
            Tok::Invoke => {
                self.next();
                let (name, args, _) = self.deeper(Self::invoke_args)?;
                Ok(Stmt::InvokeMerge(name, args))
            }
            Tok::If => {
                self.next();
                let mut arms = Vec::new();
                let cstart = self.pos();
                let cond = self.expr(0)?;
                let cend = self.pos(); // the ':' token position — condition is src[cstart..cend]
                self.eat(Tok::Colon, ":")?;
                arms.push((cond, (cstart, cend), self.block()?));
                let mut otherwise = None;
                let mut else_at = 0;
                loop {
                    match self.peek() {
                        Tok::Elif if otherwise.is_some() => {
                            return Err(self.err(&format!("`elif` after the `else:` of line {else_at}: an `else:` comes last")))
                        }
                        Tok::Else if otherwise.is_some() => {
                            return Err(self.err(&format!("a second `else:`, the first is on line {else_at}: an `if` holds one")))
                        }
                        Tok::Elif => {
                            self.next();
                            let cstart = self.pos();
                            let c = self.expr(0)?;
                            let cend = self.pos();
                            self.eat(Tok::Colon, ":")?;
                            arms.push((c, (cstart, cend), self.block()?));
                        }
                        Tok::Else => {
                            else_at = self.line();
                            self.next();
                            self.eat(Tok::Colon, ":")?;
                            otherwise = Some(self.block()?);
                        }
                        Tok::End => {
                            self.next();
                            break;
                        }
                        _ => return Err(self.err("expected elif/else/end")),
                    }
                }
                Ok(Stmt::If(arms, otherwise))
            }
            Tok::For => {
                self.next();
                let var = match self.next() {
                    Tok::Ident(v) => v,
                    _ => return Err(self.err("expected loop variable")),
                };
                self.eat(Tok::In, "in")?;
                let start = self.pos();
                let iter = self.expr(0)?;
                let list = self.at(start);
                self.eat(Tok::Colon, ":")?;
                let body = self.block()?;
                self.eat(Tok::End, "end")?;
                Ok(Stmt::For(var, iter, body, list))
            }
            Tok::Ident(w) if w == "try" && self.peek2() == Some(&Tok::Colon) => {
                self.next();
                self.next();
                let body = self.block()?;
                if !self.at_catch() {
                    return Err(self.err("expected `catch:` or `catch e:` after the statements of `try`"));
                }
                self.next();
                let name = match self.peek().clone() {
                    Tok::Ident(name) => {
                        self.next();
                        Some(name)
                    }
                    _ => None,
                };
                self.eat(Tok::Colon, ":")?;
                let handler = self.block()?;
                self.eat(Tok::End, "end")?;
                Ok(Stmt::Try(body, name, handler))
            }
            Tok::Ident(_) if self.at_catch() => Err(self.err("`catch` without `try`")),
            Tok::Ident(w) if w == "remember" && !matches!(self.peek2(), Some(Tok::Eq | Tok::Dot)) => {
                self.next();
                let key = self.expr(0)?;
                self.eat(Tok::For, "for and a window, as in `remember key for \"7d\"`")?;
                let at = self.pos();
                let window = self.expr(0)?;
                match &window {
                    Expr::Lit(Value::String(text)) => {
                        window_of(text).map_err(|e| self.err_on(at, &e))?;
                    }
                    Expr::Var(name) if is_upper_name(name) => self.windows.push((name.clone(), at)),
                    _ => {
                        return Err(self.err_on(at, "the window of `remember` is a duration the flow writes, \"7d\", or a constant that holds one"))
                    }
                }
                Ok(Stmt::Remember(key, window))
            }
            Tok::Ident(first) => {
                let line = self.line();
                self.next();
                let mut path = vec![first];
                while *self.peek() == Tok::Dot {
                    self.next();
                    path.push(self.word("field name")?);
                    // a field set at a path nests the variable as deep
                    self.fits(path.len())?;
                }
                self.eat(Tok::Eq, "=")?;
                if path.len() == 1 && is_upper_name(&path[0]) {
                    self.assigned.entry(path[0].clone()).or_insert(line);
                }
                if *self.peek() == Tok::Invoke {
                    self.next();
                    let (name, args, _) = self.deeper(Self::invoke_args)?;
                    return Ok(Stmt::Assign(path, Expr::Invoke(name, args)));
                }
                let value = self.expr(0)?;
                Ok(Stmt::Assign(path, value))
            }
            _ => Err(self.err("expected a statement")),
        }
    }

    fn expr(&mut self, min_bp: u8) -> Result<Expr, String> {
        self.expr_deep(min_bp).map(|(expr, _)| expr)
    }

    /// An expression, and how deep it nests: a name or a literal is one
    /// level, and what holds an expression one more than it.
    fn expr_deep(&mut self, min_bp: u8) -> Result<(Expr, usize), String> {
        self.deeper(|p| p.expr_here(min_bp))
    }

    /// Where what was read from `start` to here is written.
    fn at(&self, start: usize) -> At {
        At { src: self.text.clone(), start, end: self.read_to() }
    }

    fn expr_here(&mut self, min_bp: u8) -> Result<(Expr, usize), String> {
        let start = self.pos();
        let (mut lhs, mut depth) = match self.next() {
            Tok::Num(n) => (Expr::Lit(Value::Number(n)), 1),
            Tok::BadNum(why) => return Err(self.err_before(&why)),
            Tok::Str(s) => (Expr::Lit(Value::String(s)), 1),
            Tok::True => (Expr::Lit(Value::Bool(true)), 1),
            Tok::False => (Expr::Lit(Value::Bool(false)), 1),
            Tok::Null => (Expr::Lit(Value::Null), 1),
            Tok::FStr(parts) => {
                let mut out = Vec::new();
                let mut deepest = 0;
                for p in parts {
                    match p {
                        FPart::Lit(s) => out.push(FStringPart::Lit(s)),
                        FPart::Expr(toks) => {
                            let mut sub = Parser {
                                toks: &toks,
                                i: 0,
                                src: self.src,
                                text: self.text.clone(),
                                config: Config::default(),
                                newlines: self.newlines,
                                windows: Vec::new(),
                                models: Vec::new(),
                                assigned: HashMap::new(),
                                depth: self.depth,
                                quiet: false,
                            };
                            let (expr, depth) = sub.expr_deep(0)?;
                            sub.skip_newlines();
                            if sub.i < sub.toks.len() {
                                return Err(sub.err("a hole holds one expression: nothing follows it before the `}`"));
                            }
                            deepest = deepest.max(depth);
                            self.models.append(&mut sub.models);
                            out.push(FStringPart::Expr(expr));
                        }
                    }
                }
                (Expr::FString(out), deepest + 1)
            }
            // `not` takes a whole comparison, but as the operand of a tighter
            // operator it takes what follows it alone
            Tok::Not => {
                let (expr, depth) = self.expr_deep(if min_bp < COMPARE { AND } else { UNARY })?;
                (Expr::Unary(UnOp::Not, Box::new(expr), self.at(start)), depth + 1)
            }
            Tok::Minus => {
                if let Tok::Num(n) = self.peek() {
                    if let Some(why) = numbers::minus_refusal(n) {
                        return Err(self.err_before(&why));
                    }
                }
                let (expr, depth) = self.expr_deep(UNARY)?;
                (Expr::Unary(UnOp::Neg, Box::new(expr), self.at(start)), depth + 1)
            }
            // source/tool/driver are contextual directives (line-start only):
            // in expression position they are ordinary variable reads — an
            // invoke argument named `source` (EvidenceFact) must be readable.
            Tok::Source => (Expr::Var("source".into()), 1),
            Tok::Tool => (Expr::Var("tool".into()), 1),
            Tok::Driver => (Expr::Var("driver".into()), 1),
            Tok::Api => (Expr::Var("api".into()), 1),
            Tok::Invoke => {
                let (name, args, depth) = self.invoke_args()?;
                (Expr::Invoke(name, args), depth + 1)
            }
            Tok::LParen => {
                let (expr, depth) = self.expr_deep(0)?;
                self.eat(Tok::RParen, ")")?;
                // a parenthesis is a level, as a bracket is
                (expr, depth + 1)
            }
            Tok::LBrack => {
                let mut items = Vec::new();
                let mut deepest = 0;
                self.skip_newlines();
                while *self.peek() != Tok::RBrack {
                    let (item, depth) = self.expr_deep(0)?;
                    deepest = deepest.max(depth);
                    items.push(item);
                    self.separator(Tok::RBrack, true)?;
                }
                self.next();
                (Expr::Array(items), deepest + 1)
            }
            Tok::LBrace => {
                let mut fields = Vec::new();
                let mut keys = HashMap::new();
                let mut deepest = 0;
                self.skip_newlines();
                while *self.peek() != Tok::RBrace {
                    let line = self.line();
                    let at = self.pos();
                    let key = self.word("key")?;
                    let key = self.optional(key);
                    if let Some(first) = keys.insert(key.clone(), line) {
                        let twice = format!("the key {key:?} is written twice in this document, first on line {first}");
                        return Err(self.err_on(at, &twice));
                    }
                    self.eat(Tok::Colon, ":")?;
                    let (value, depth) = self.expr_deep(0)?;
                    deepest = deepest.max(depth);
                    fields.push((key, value));
                    self.separator(Tok::RBrace, true)?;
                }
                self.next();
                (Expr::Doc(fields), deepest + 1)
            }
            Tok::Ident(name) if name == "config" && *self.peek() == Tok::LParen => {
                if !self.config.again {
                    return Err(self.err_before(CONFIG_PLACE));
                }
                let value = self.configured_value()?;
                self.config.unordered |= names_several(&value);
                (written_as(value), 1)
            }
            Tok::Ident(name) => {
                if *self.peek() == Tok::LParen {
                    let at = self.toks[self.i - 1].pos;
                    self.next();
                    let mut args = Vec::new();
                    let mut deepest = 0;
                    while *self.peek() != Tok::RParen {
                        let from = self.pos();
                        let (arg, depth) = self.expr_deep(0)?;
                        deepest = deepest.max(depth);
                        if name == "check" && args.len() == 1 {
                            self.models.push(match &arg {
                                Expr::Var(constant) => ModelAt::Constant(constant.clone()),
                                _ => ModelAt::Here(from, self.read_to()),
                            });
                        }
                        args.push(arg);
                        self.separator(Tok::RParen, false)?;
                    }
                    self.next();
                    if let Some(why) = arity_refusal(&name, args.len()) {
                        return Err(self.err_on(at, &why));
                    }
                    if (texts::shaped(&name) || patterns::NAMES.contains(&name.as_str())) && args.len() > 1 {
                        let model = args.remove(1);
                        args.insert(1, Expr::Shaped(Default::default(), Box::new(model)));
                    }
                    (Expr::Call(name, args, self.at(start)), deepest + 1)
                } else {
                    if let "True" | "False" | "None" = name.as_str() {
                        let word = if name == "None" { "null".into() } else { name.to_lowercase() };
                        return Err(self.err_before(&format!("`{name}` is no value: write `{word}`")));
                    }
                    (Expr::Var(name), 1)
                }
            }
            other => return Err(self.err(&format!("unexpected {other:?} in expression"))),
        };
        self.fits(depth)?;

        loop {
            match self.peek() {
                Tok::Dot => {
                    self.next();
                    let f = self.word("field name")?;
                    lhs = Expr::Field(Box::new(lhs), f, false);
                    depth = self.fits(depth + 1)?;
                }
                Tok::QDot => {
                    self.next();
                    let f = self.word("field name")?;
                    lhs = Expr::Field(Box::new(lhs), f, true);
                    depth = self.fits(depth + 1)?;
                }
                Tok::LBrack => {
                    self.next();
                    if *self.peek() == Tok::RBrack {
                        self.next();
                        lhs = Expr::Projection(Box::new(lhs));
                        depth = self.fits(depth + 1)?;
                    } else {
                        // where the list is written, before the bracket
                        let list = At { src: self.text.clone(), start, end: self.toks[self.i - 2].end };
                        let key_at = self.pos();
                        let (inner, inner_depth) = self.expr_deep(0)?;
                        let key_end = self.read_to();
                        self.eat(Tok::RBrack, "]")?;
                        let is_filter = matches!(
                            inner,
                            Expr::Bin(
                                BinOp::Eq
                                    | BinOp::Ne
                                    | BinOp::Lt
                                    | BinOp::Le
                                    | BinOp::Gt
                                    | BinOp::Ge
                                    | BinOp::In
                                    | BinOp::And
                                    | BinOp::Or,
                                _,
                                _,
                                _
                            ) | Expr::Unary(UnOp::Not, ..)
                        );
                        let key = At { src: self.text.clone(), start: key_at, end: key_end };
                        lhs = if is_filter {
                            let scope = Scope { list, key, whole: self.at(start), whose: Default::default() };
                            Expr::Filter(Box::new(lhs), Box::new(inner), Box::new(scope))
                        } else {
                            let written = Keyed { whole: self.at(start), key };
                            Expr::Index(Box::new(lhs), Box::new(inner), Box::new(written))
                        };
                        depth = self.fits(depth.max(inner_depth) + 1)?;
                    }
                }
                _ => break,
            }
        }

        // whether `lhs` is a comparison written with no parentheses
        let mut comparison = false;
        loop {
            if *self.peek() == Tok::Not && self.peek2() == Some(&Tok::In) {
                return Err(self.err("`x not in L` is not read: write `not x in L`"));
            }
            let Some((op, bp)) = binary(self.peek()) else { break };
            if bp <= min_bp {
                break;
            }
            if comparison && bp == COMPARE {
                return Err(self.err("two comparisons in a row: write `0 < x and x < 10`, or put the first in parentheses, `(x in LIST) == false`"));
            }
            if comparison && bp == COALESCE {
                return Err(self.err("a comparison on the left of `??` needs parentheses: write `(total > limit) ?? false` or `total > (limit ?? 100)`"));
            }
            self.next();
            // the right side of `??` is one operand: what follows it binds
            // neither to it nor, without parentheses, to the whole
            let (rhs, rhs_depth) = self.expr_deep(if bp == COALESCE { UNARY } else { bp })?;
            if bp == COALESCE && binary(self.peek()).is_some_and(|(_, next)| next >= COMPARE) {
                return Err(self.err("`??` beside a comparison or arithmetic needs parentheses: write `(a ?? 0) > 5` or `a ?? (0 > 5)`"));
            }
            comparison = bp == COMPARE;
            lhs = Expr::Bin(op, Box::new(lhs), Box::new(rhs), self.at(start));
            depth = self.fits(depth.max(rhs_depth) + 1)?;
        }
        Ok((lhs, depth))
    }
}

/// A name as a condition writes it: alone, or the first of a path.
struct Named<'a> {
    name: &'a str,
    path: bool,
    /// The field read first from a path.
    after: Option<&'a str>,
    /// Whether `??` or `?.` right after it says that it may be missing.
    marked: bool,
    /// The names of the smallest comparison that holds it.
    compared: Option<(usize, usize)>,
}

/// The names of a condition, and the filters written in it, whose conditions
/// have names of their own.
fn names_in<'a>(e: &'a Expr, names: &mut Vec<Named<'a>>, nested: &mut Vec<(&'a Expr, &'a Scope)>) -> Result<(), String> {
    match e {
        Expr::Var(name) => names.push(Named { name, path: false, after: None, marked: false, compared: None }),
        Expr::Lit(_) => {}
        Expr::Field(base, field, safe) => {
            let at = names.len();
            path_in(base, Some(field), names, nested)?;
            if *safe && matches!(**base, Expr::Var(_)) {
                names[at].marked = true;
            }
        }
        Expr::Projection(base) => path_in(base, None, names, nested)?,
        Expr::Index(base, key, _) => {
            path_in(base, None, names, nested)?;
            names_in(key, names, nested)?;
        }
        Expr::Filter(base, cond, scope) => {
            names_in(base, names, nested)?;
            nested.push((cond, scope));
        }
        Expr::Unary(_, base, _) | Expr::Shaped(_, base) => names_in(base, names, nested)?,
        Expr::Bin(op, a, b, at) => {
            let from = names.len();
            if let (Expr::Var(x), Expr::Var(y)) = (&**a, &**b) {
                if x == y && binary_compares(*op) {
                    return Err(format!(
                        "line {}: {} compares a value with itself: in a filter {x} is the item's field on both \
                         sides; write event.{x} for the event's, or a path as line.{x} for the flow's",
                        at.line(),
                        at.code()
                    ));
                }
            }
            names_in(a, names, nested)?;
            if *op == BinOp::Coalesce && matches!(**a, Expr::Var(_)) {
                names[from].marked = true;
            }
            names_in(b, names, nested)?;
            if binary_compares(*op) {
                let to = names.len();
                for named in &mut names[from..] {
                    named.compared.get_or_insert((from, to));
                }
            }
        }
        Expr::FString(parts) => {
            for part in parts {
                if let FStringPart::Expr(e) = part {
                    names_in(e, names, nested)?;
                }
            }
        }
        Expr::Doc(pairs) | Expr::Invoke(_, pairs) => {
            for (_, v) in pairs {
                names_in(v, names, nested)?;
            }
        }
        Expr::Array(es) | Expr::Call(_, es, _) => {
            for e in es {
                names_in(e, names, nested)?;
            }
        }
    }
    Ok(())
}

fn path_in<'a>(
    base: &'a Expr,
    after: Option<&'a str>,
    names: &mut Vec<Named<'a>>,
    nested: &mut Vec<(&'a Expr, &'a Scope)>,
) -> Result<(), String> {
    match base {
        Expr::Var(name) => names.push(Named { name, path: true, after, marked: false, compared: None }),
        other => names_in(other, names, nested)?,
    }
    Ok(())
}

/// The names that a run is given beside its event's fields, which a path
/// starts from.
fn is_run_name(name: &str) -> bool {
    matches!(name, "event" | "request" | "envelope")
}

/// Whose the names of a filter's condition are, `set` holding those that the
/// file gives a value to. A name that could be the item's and the flow's is
/// refused.
fn settle<'a>(cond: &Expr, scope: &'a Scope, set: &HashMap<&str, usize>) -> Result<&'a Whose, String> {
    if let Some(whose) = scope.whose.get() {
        return Ok(whose);
    }
    let (mut names, mut nested) = (Vec::new(), Vec::new());
    names_in(cond, &mut names, &mut nested)?;
    let flows = |n: &Named| match set.contains_key(n.name) {
        true => n.path || is_upper_name(n.name),
        false => n.path && is_run_name(n.name),
    };
    // the names that may be the items' in the comparison that holds one
    let mates = |n: &Named| -> Vec<String> {
        let (from, to) = n.compared.unwrap_or_default();
        let others = names[from..to].iter().filter(|m| m.name != n.name && !flows(m));
        others.map(|m| m.name.to_string()).collect()
    };
    // counted from the start of the file: for a refusal alone
    let line = || scope.key.line();
    let mut whose = Whose::default();
    for n in names.iter().filter(|n| !flows(n)) {
        let name = n.name;
        if set.contains_key(name) && (n.compared.is_none() || !mates(n).is_empty()) {
            let upper = name.to_uppercase();
            return Err(format!(
                "line {}: {name} in a filter is the item's field, and the flow sets {name} too: write {upper} \
                 for a value of the flow's own, a path from it as line.{name}, or event.{name} for the event's; for \
                 the item's field, give the flow's value another name",
                line()
            ));
        }
        whose.items.push(name.to_string());
    }
    whose.items.sort_unstable();
    whose.items.dedup();
    for n in names.iter().filter(|n| flows(n)) {
        let name = n.name;
        if whose.items.iter().any(|item| item == name) {
            let after = n.after.map_or("[…]".to_string(), |field| format!(".{field}"));
            return Err(format!(
                "line {}: {name} is the item's field and the flow's in one filter: write e = {name} before \
                 it, then e{after}",
                line()
            ));
        }
        // once a name: a run takes it aside once
        let at = whose.looked.iter().position(|looked| looked.name == name).unwrap_or_else(|| {
            let look = Look::Flows(Written::default());
            whose.looked.push(Looked { name: name.to_string(), look, mates: Vec::new() });
            whose.looked.len() - 1
        });
        let looked = &mut whose.looked[at];
        looked.mates.extend(mates(n));
        if let Look::Flows(written) = &mut looked.look {
            written.add(n);
        }
    }
    for name in &whose.items {
        let of_it = || names.iter().filter(|n| n.name == name && !flows(n));
        let looked = |look, mates| Looked { name: name.clone(), look, mates };
        if is_upper_name(name) || of_it().all(|n| n.path) {
            let mut written = Written::default();
            of_it().for_each(|n| written.add(n));
            whose.looked.push(looked(Look::Merged(written), of_it().flat_map(mates).collect()));
        }
        if of_it().any(|n| !n.marked) {
            whose.looked.push(looked(Look::Lacked, Vec::new()));
        }
    }
    // what an `invoke` merged is settled first, then what the list has
    whose.looked.sort_by(|a, b| a.look.partial_cmp(&b.look).unwrap_or(std::cmp::Ordering::Equal));
    for (cond, inner) in nested {
        let inner = settle(cond, inner, set)?;
        whose.nested.extend(inner.items.iter().chain(&inner.nested).cloned());
    }
    whose.nested.sort_unstable();
    whose.nested.dedup();
    whose.nested.retain(|name| !whose.items.contains(name));
    Ok(scope.whose.get_or_init(|| whose))
}

/// Settle every filter of `stmts`, and say whether a run has to keep what its
/// `invoke` statements merge.
fn settle_filters(stmts: &Block) -> Result<bool, String> {
    let set = assignments(stmts);
    let (mut refused, mut merges, mut reads) = (None, false, false);
    walk(stmts, &mut |node| match node {
        Node::Stmt(Stmt::InvokeMerge(..)) => merges = true,
        Node::Expr(Expr::Filter(_, cond, scope)) if refused.is_none() => match settle(cond, scope, &set) {
            Ok(whose) => reads |= whose.looked.iter().any(|l| matches!(l.look, Look::Merged(_))),
            Err(why) => refused = Some(why),
        },
        _ => {}
    });
    match refused {
        Some(why) => Err(why),
        None => Ok(merges && reads),
    }
}

fn binary_compares(op: BinOp) -> bool {
    cmp_symbol(op).is_some()
}

/// How tightly an operator binds its operands, the loosest first; `UNARY` is
/// that of `-`, tighter than every binary one.
const OR: u8 = 1;
const AND: u8 = 2;
const COALESCE: u8 = 3;
const COMPARE: u8 = 4;
const SUM: u8 = 5;
const PRODUCT: u8 = 6;
const UNARY: u8 = 9;

fn binary(tok: &Tok) -> Option<(BinOp, u8)> {
    Some(match tok {
        Tok::Or => (BinOp::Or, OR),
        Tok::And => (BinOp::And, AND),
        Tok::QQ => (BinOp::Coalesce, COALESCE),
        Tok::EqEq => (BinOp::Eq, COMPARE),
        Tok::Ne => (BinOp::Ne, COMPARE),
        Tok::Lt => (BinOp::Lt, COMPARE),
        Tok::Le => (BinOp::Le, COMPARE),
        Tok::Gt => (BinOp::Gt, COMPARE),
        Tok::Ge => (BinOp::Ge, COMPARE),
        Tok::In => (BinOp::In, COMPARE),
        Tok::Plus => (BinOp::Add, SUM),
        Tok::Minus => (BinOp::Sub, SUM),
        Tok::Star => (BinOp::Mul, PRODUCT),
        Tok::Slash => (BinOp::Div, PRODUCT),
        _ => return None,
    })
}

/// A statement or an expression of a program, as `walk` meets it.
enum Node<'a> {
    Stmt(&'a Stmt),
    Expr(&'a Expr),
}

/// Every statement of `stmts` and every expression in them, wherever it is
/// written, each before its own parts, in the order of the source.
fn walk<'a>(stmts: &'a [Stmt], see: &mut impl FnMut(Node<'a>)) {
    for stmt in stmts {
        see(Node::Stmt(stmt));
        match stmt {
            Stmt::Assign(_, e) => walk_expr(e, see),
            Stmt::If(arms, otherwise) => {
                for (cond, _, body) in arms {
                    walk_expr(cond, see);
                    walk(body, see);
                }
                if let Some(body) = otherwise {
                    walk(body, see);
                }
            }
            Stmt::For(_, iter, body, _) => {
                walk_expr(iter, see);
                walk(body, see);
            }
            Stmt::Emit(subject, payload, options, _) => {
                walk_expr(subject, see);
                walk_expr(payload, see);
                if let Some(options) = options {
                    walk_expr(options, see);
                }
            }
            Stmt::Respond(a, b, c) => {
                walk_expr(a, see);
                walk_expr(b, see);
                if let Some(c) = c {
                    walk_expr(&c.part, see);
                }
            }
            Stmt::Remember(a, b) => {
                walk_expr(a, see);
                walk_expr(b, see);
            }
            Stmt::InvokeMerge(_, args) => args.iter().for_each(|(_, v)| walk_expr(v, see)),
            Stmt::Try(body, _, handler) => {
                walk(body, see);
                walk(handler, see);
            }
        }
    }
}

/// `e` and every expression in it, as `walk` meets them.
pub(crate) fn each_expr<'a>(e: &'a Expr, see: &mut impl FnMut(&'a Expr)) {
    walk_expr(e, &mut |node| {
        if let Node::Expr(e) = node {
            see(e);
        }
    });
}

fn walk_expr<'a>(e: &'a Expr, see: &mut impl FnMut(Node<'a>)) {
    see(Node::Expr(e));
    match e {
        Expr::Lit(_) | Expr::Var(_) => {}
        Expr::FString(parts) => parts.iter().for_each(|part| match part {
            FStringPart::Expr(e) => walk_expr(e, see),
            FStringPart::Lit(_) => {}
        }),
        Expr::Doc(pairs) | Expr::Invoke(_, pairs) => pairs.iter().for_each(|(_, v)| walk_expr(v, see)),
        Expr::Array(es) | Expr::Call(_, es, _) => es.iter().for_each(|e| walk_expr(e, see)),
        Expr::Field(base, _, _) | Expr::Projection(base) | Expr::Unary(_, base, _) | Expr::Shaped(_, base) => {
            walk_expr(base, see)
        }
        Expr::Index(a, b, _) | Expr::Filter(a, b, _) | Expr::Bin(_, a, b, _) => {
            walk_expr(a, see);
            walk_expr(b, see);
        }
    }
}

/// A text written out that a program gives a name.
pub struct WrittenText {
    /// `API_TOKEN`, `out.token`, `HEADERS.Authorization`, or the key of a
    /// document that stands in no assignment.
    pub at: String,
    /// The name it is given: the last one of `at`.
    pub name: String,
    pub text: String,
}

/// An expression that is text alone: a string, an f-string without a hole, a
/// `+` of such.
fn text_alone(e: &Expr) -> Option<String> {
    match e {
        Expr::Lit(Value::String(text)) => Some(text.clone()),
        Expr::FString(parts) => parts
            .iter()
            .map(|part| match part {
                FStringPart::Lit(text) => Some(text.as_str()),
                FStringPart::Expr(_) => None,
            })
            .collect(),
        Expr::Bin(BinOp::Add, a, b, _) => Some(text_alone(a)? + &text_alone(b)?),
        _ => None,
    }
}

/// Every string of a literal value, its keys among them.
fn value_strings<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::String(text) => out.push(text),
        Value::Array(items) => items.iter().for_each(|v| value_strings(v, out)),
        Value::Object(table) => table.iter().for_each(|(key, v)| {
            out.push(key);
            value_strings(v, out);
        }),
        _ => {}
    }
}

/// The texts a literal value gives a name: itself, or those under its keys at
/// any depth. A text of a list is given none.
fn literal_texts(at: String, name: Option<&str>, value: &Value, out: &mut Vec<WrittenText>) {
    match value {
        Value::String(text) => {
            out.extend(name.map(|name| WrittenText { at, name: name.to_string(), text: text.clone() }))
        }
        Value::Object(table) => {
            for (key, value) in table {
                literal_texts(format!("{at}.{key}"), Some(key), value, out);
            }
        }
        Value::Array(items) => {
            for (n, value) in items.iter().enumerate() {
                literal_texts(format!("{at}.{n}"), None, value, out);
            }
        }
        _ => {}
    }
}

impl Program {
    /// The texts of the expressions given to `name`, and of those given to the
    /// names these read, until nothing new comes. A name that they read is
    /// among the texts.
    pub fn texts_of(&self, name: &str) -> Vec<&str> {
        let mut given: HashMap<&str, Vec<&Expr>> = HashMap::new();
        walk(&self.stmts, &mut |node| {
            if let Node::Stmt(Stmt::Assign(path, e)) = node {
                if let Some(first) = path.first() {
                    given.entry(first).or_default().push(e);
                }
            }
        });
        let mut texts = Vec::new();
        let mut names = vec![name];
        let mut seen = HashSet::from([name]);
        while let Some(name) = names.pop() {
            for e in given.get(name).into_iter().flatten() {
                walk_expr(e, &mut |node| match node {
                    Node::Expr(Expr::Lit(value)) => value_strings(value, &mut texts),
                    Node::Expr(Expr::FString(parts)) => texts.extend(parts.iter().filter_map(|part| match part {
                        FStringPart::Lit(text) => Some(text.as_str()),
                        FStringPart::Expr(_) => None,
                    })),
                    Node::Expr(Expr::Var(read)) => {
                        texts.push(read);
                        if seen.insert(read) {
                            names.push(read);
                        }
                    }
                    _ => {}
                });
            }
        }
        texts
    }

    /// Each place of the program that gives a text written out to a name: an
    /// assignment, a key of a document at any depth, a named argument of an
    /// `invoke`. A constant whose name holds `BODY` or `PAYLOAD` is test data:
    /// left out.
    pub fn written_texts(&self) -> Vec<WrittenText> {
        let mut out = Vec::new();
        // the place of a document or a list that an outer one gives a name,
        // which `walk` meets after it: None in test data
        let mut places: HashMap<*const Expr, Option<String>> = HashMap::new();
        fn give(
            at: String,
            name: &str,
            e: &Expr,
            places: &mut HashMap<*const Expr, Option<String>>,
            out: &mut Vec<WrittenText>,
        ) {
            if let Expr::Lit(value) = e {
                literal_texts(at, Some(name), value, out);
            } else if let Some(text) = text_alone(e) {
                out.push(WrittenText { at, name: name.to_string(), text });
            } else {
                places.insert(e, Some(at));
            }
        }
        walk(&self.stmts, &mut |node| match node {
            Node::Stmt(Stmt::Assign(path, e)) => {
                let (Some(first), Some(last)) = (path.first(), path.last()) else { return };
                if is_upper_name(first) && (first.contains("BODY") || first.contains("PAYLOAD")) {
                    places.insert(e, None);
                } else {
                    give(path.join("."), last, e, &mut places, &mut out);
                }
            }
            Node::Stmt(Stmt::InvokeMerge(_, args)) | Node::Expr(Expr::Invoke(_, args)) => {
                for (name, e) in args {
                    give(name.clone(), name, e, &mut places, &mut out);
                }
            }
            Node::Expr(doc @ Expr::Doc(pairs)) => match places.get(&std::ptr::from_ref(doc)).cloned() {
                Some(None) => pairs.iter().for_each(|(_, e)| {
                    places.insert(e, None);
                }),
                within => {
                    let within = within.flatten();
                    for (key, e) in pairs {
                        let at = within.as_ref().map_or_else(|| key.clone(), |at| format!("{at}.{key}"));
                        give(at, key, e, &mut places, &mut out);
                    }
                }
            },
            Node::Expr(list @ Expr::Array(items)) => {
                if let Some(within) = places.get(&std::ptr::from_ref(list)).cloned() {
                    for (n, e) in items.iter().enumerate() {
                        places.insert(e, within.as_ref().map(|at| format!("{at}.{n}")));
                    }
                }
            }
            _ => {}
        });
        // what the environment gives is not written in the file
        let given: Vec<String> = self
            .configured
            .iter()
            .map(|c| std::iter::once(&c.constant).chain(&c.at).map(String::as_str).collect::<Vec<_>>().join("."))
            .collect();
        let of_the_environment = |at: &str| {
            given.iter().any(|from| at.strip_prefix(from.as_str()).is_some_and(|rest| rest.is_empty() || rest.starts_with('.')))
        };
        out.retain(|written| !of_the_environment(&written.at));
        out
    }
}

/// The subjects the emits name as a literal or a constant, and the services
/// the program calls, each once.
fn collect_static(stmts: &[Stmt], consts: &HashMap<&str, &str>, emits: &mut Names, invokes: &mut Names) {
    walk(stmts, &mut |node| match node {
        Node::Stmt(Stmt::Emit(subj, _, _, _)) => match subj {
            Expr::Lit(Value::String(s)) => emits.add(s),
            Expr::Var(name) => {
                if let Some(v) = consts.get(name.as_str()) {
                    emits.add(v);
                }
            }
            _ => {}
        },
        Node::Stmt(Stmt::InvokeMerge(name, _)) | Node::Expr(Expr::Invoke(name, _)) => invokes.add(name),
        _ => {}
    });
}

impl Program {
    /// Does this flow write to the bus — directly via `emit`, or INDIRECTLY via a
    /// service `invoke` (a service can `emit`, and its emits are appended to this
    /// flow's at runtime)? This is the "is it a pure read?" test the write gate
    /// needs: a read-method /api route may run unauthenticated ONLY if it neither
    /// emits nor invokes ANYWHERE.
    ///
    /// Not `emit_subjects`: it lists the subjects known before a run, so a
    /// dynamic emit subject is not in it (Finding A'). Conservative
    /// over-approximation: ANY emit or ANY invoke, wherever it sits, counts. A
    /// read flow that invokes a pure-formatting service is gated too
    /// (fail-closed — the operator adds the token); resolving invoked services
    /// transitively to un-gate those is a later refinement. Exhaustive matches
    /// (no `_`) so a new Stmt/Expr variant fails to compile here rather than
    /// silently escaping the gate. What acts is named in two more places:
    /// `tool_reach`, which judges a tool before its run, and the engine of a
    /// tool that reads (`Calls::Reads`), which refuses it during the run.
    pub fn writes_bus(&self) -> bool {
        let mut writes = false;
        walk(&self.stmts, &mut |node| {
            writes |= match node {
                Node::Stmt(s) => match s {
                    Stmt::Emit(..) | Stmt::InvokeMerge(..) => true,
                    // a mark that later runs read: a write (ADR-0039, point 4)
                    Stmt::Remember(..) => true,
                    Stmt::Assign(..) | Stmt::If(..) | Stmt::For(..) | Stmt::Respond(..) | Stmt::Try(..) => false,
                },
                Node::Expr(e) => match e {
                    Expr::Invoke(..) => true,
                    Expr::Lit(_)
                    | Expr::FString(_)
                    | Expr::Var(_)
                    | Expr::Doc(_)
                    | Expr::Array(_)
                    | Expr::Field(..)
                    | Expr::Index(..)
                    | Expr::Projection(_)
                    | Expr::Filter(..)
                    | Expr::Call(..)
                    | Expr::Shaped(..)
                    | Expr::Unary(..)
                    | Expr::Bin(..) => false,
                },
            }
        });
        writes
    }

    /// Whether the code reads the variable `name` anywhere. A flow that reads
    /// `unreadable` takes the messages that are not JSON (ADR-0039).
    pub fn reads_var(&self, name: &str) -> bool {
        let mut reads = false;
        walk(&self.stmts, &mut |node| reads |= matches!(node, Node::Expr(Expr::Var(n)) if n == name));
        reads
    }

    /// The variables that the file's expressions read.
    pub(crate) fn names_read(&self) -> std::collections::BTreeSet<String> {
        let mut names = std::collections::BTreeSet::new();
        walk(&self.stmts, &mut |node| {
            if let Node::Expr(Expr::Var(name)) = node {
                names.insert(name.clone());
            }
        });
        names
    }

    /// The variables that the file's statements give a value, or a part of one.
    pub(crate) fn names_set(&self) -> std::collections::BTreeSet<String> {
        assignments(&self.stmts).into_keys().map(String::from).collect()
    }

    /// The services whose call is a whole statement: what they give back can
    /// land in the pipeline by their names.
    pub fn statement_invokes(&self) -> Vec<&str> {
        let (mut names, mut known) = (Vec::new(), HashSet::new());
        walk(&self.stmts, &mut |node| {
            if let Node::Stmt(Stmt::InvokeMerge(name, _) | Stmt::Assign(_, Expr::Invoke(name, _))) = node {
                if known.insert(name.as_str()) {
                    names.push(name.as_str());
                }
            }
        });
        names
    }
}

/// `api "VERB /path"`: the route the runtime serves the flow on.
fn check_api(spec: &str) -> Result<(), String> {
    let segment = |s: &str| {
        let name = s.strip_prefix('{').and_then(|s| s.strip_suffix('}'));
        !name.unwrap_or(s).contains(['{', '}']) && name != Some("")
    };
    let route = spec.split_once(' ').is_some_and(|(verb, path)| {
        ["GET", "POST", "PUT", "PATCH", "DELETE"].contains(&verb)
            && path.starts_with('/')
            && !path.contains(char::is_whitespace)
            && path.split('/').all(segment)
    });
    if route {
        return Ok(());
    }
    Err(format!(
        "api {}: an api is a verb (GET, POST, PUT, PATCH, DELETE), one space and a path that begins with /, each segment a text or {{name}}",
        subject::shown(spec)
    ))
}

/// The emits whose subject the text of the flow gives: a literal, a constant
/// the flow sets once, or an f-string by its first part. One outside the root
/// refuses the flow; one that the flow's own `source` matches is a warning.
/// The others are looked at when they run.
fn check_emits(block: &Block, constants: &HashMap<&str, &str>, source: Option<&str>, warnings: &mut Vec<String>) -> Result<(), String> {
    for (stmt, line) in block.stmts.iter().zip(&block.lines) {
        match stmt {
            Stmt::Emit(subj, _, _, _) => {
                let known = match subj {
                    Expr::Lit(Value::String(s)) => Some(s.as_str()),
                    Expr::Var(name) => constants.get(name.as_str()).copied(),
                    Expr::FString(parts) => match parts.as_slice() {
                        [FStringPart::Lit(s)] => Some(s.as_str()),
                        [FStringPart::Lit(start), ..] => {
                            subject::may_begin(subject::root(), start).map_err(|e| format!("line {line}: emit f{e}"))?;
                            None
                        }
                        _ => None,
                    },
                    _ => None,
                };
                let Some(known) = known else { continue };
                subject::own(subject::root(), known).map_err(|e| format!("line {line}: emit {e}"))?;
                if source.is_some_and(|source| subject_matches(source, known)) {
                    warnings.push(format!(
                        "line {line}: this emit is read by the flow itself: each run starts another unless a condition ends it"
                    ));
                }
            }
            Stmt::If(arms, otherwise) => {
                for body in arms.iter().map(|(_, _, body)| body).chain(otherwise) {
                    check_emits(body, constants, source, warnings)?;
                }
            }
            Stmt::For(_, _, body, _) => check_emits(body, constants, source, warnings)?,
            Stmt::Try(body, _, handler) => {
                check_emits(body, constants, source, warnings)?;
                check_emits(handler, constants, source, warnings)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// The line of the last `respond` written in `block`, at any depth.
fn last_respond(block: &Block) -> Option<u32> {
    block
        .stmts
        .iter()
        .zip(&block.lines)
        .map(|(stmt, &line)| match stmt {
            Stmt::Respond(..) => Some(line),
            Stmt::If(arms, otherwise) => {
                arms.iter().map(|(_, _, body)| body).chain(otherwise).filter_map(last_respond).max()
            }
            Stmt::For(_, _, body, _) => last_respond(body),
            Stmt::Try(body, _, handler) => last_respond(body).max(last_respond(handler)),
            _ => None,
        })
        .max()
        .flatten()
}

/// A literal status that is none refuses the flow, and so does a `respond`
/// that every run reaching the one before it in the same block reaches too.
/// One that a run may reach after another is a warning. `answered` is the
/// line of the last `respond` that may have run before `block`; the answer is
/// that line once `block` ran.
fn check_responds(block: &Block, mut answered: Option<u32>, warnings: &mut Vec<String>) -> Result<Option<u32>, String> {
    // the `respond` of this block since which nothing can have failed the run
    let mut just: Option<u32> = None;
    for (stmt, &line) in block.stmts.iter().zip(&block.lines) {
        match stmt {
            Stmt::Respond(status, ..) => {
                if let Expr::Lit(status) = status {
                    if http_status(status).is_none() {
                        // a literal of the file, quoted as its author wrote it
                        return Err(format!("line {line}: {}", no_status(&status.to_string())));
                    }
                }
                if let Some(first) = just {
                    return Err(format!("line {line}: {}", answered_already(first)));
                }
                if let Some(first) = answered {
                    warnings.push(format!(
                        "line {line}: a run that answered at line {first} answers again here, which fails it: put this under an else"
                    ));
                }
                answered = Some(line);
                just = Some(line);
                continue;
            }
            // a value or a variable set under a name of its own cannot fail
            Stmt::Assign(path, Expr::Lit(_) | Expr::Var(_)) if path.len() == 1 => continue,
            Stmt::If(arms, otherwise) => {
                let mut after = if otherwise.is_none() { answered } else { None };
                for body in arms.iter().map(|(_, _, body)| body).chain(otherwise) {
                    after = after.max(check_responds(body, answered, warnings)?);
                }
                answered = after;
            }
            // the body may run again after itself
            Stmt::For(_, _, body, _) => {
                answered = answered.max(last_respond(body));
                check_responds(body, answered, warnings)?;
            }
            // what a `try` that failed answered is undone: its catch starts
            // from what was there before
            Stmt::Try(body, _, handler) => {
                let tried = check_responds(body, answered, warnings)?;
                answered = tried.max(check_responds(handler, answered, warnings)?);
            }
            _ => {}
        }
        just = None;
    }
    Ok(answered)
}

pub fn parse(src: &str) -> Result<Program, String> {
    parse_as(src, None)
}

/// An instant as the language writes it: `2026-11-27T10:15:00.123Z`.
pub(crate) fn instant_text(millis: i64) -> Result<String, String> {
    times::write_instant(millis)
}

/// The instant a text writes, as `time(x)` takes it.
pub(crate) fn instant_of(text: &str) -> Result<i64, String> {
    times::instant(text)
}

/// [`parse`], for the service `service`: an error of its run names it.
fn parse_as(src: &str, service: Option<&str>) -> Result<Program, String> {
    let toks = lex(src)?;
    let newlines: Vec<usize> = src.bytes().enumerate().filter(|(_, b)| *b == b'\n').map(|(i, _)| i).collect();
    let text = Arc::new(Source { text: src.into(), service: service.map(Into::into) });
    let mut p = Parser {
        toks: &toks,
        i: 0,
        src,
        newlines: &newlines,
        windows: Vec::new(),
        models: Vec::new(),
        assigned: HashMap::new(),
        depth: 0,
        quiet: false,
        text,
        config: Config::default(),
    };
    let mut program = p.program()?;
    // what a name means in a filter hangs on the names that the flow sets,
    // which the whole file gives
    program.keeps_merged = settle_filters(&program.stmts)?;
    no_message_yet(&program)?;
    Ok(program)
}

/// Refuses `received()` where no message is: in the file of a connector or of
/// a service that a driver runs, whose statements are its settings, and in an
/// UPPERCASE constant, which is read as a setting of the file is.
fn no_message_yet(prog: &Program) -> Result<(), String> {
    let called = |stmts: &[Stmt]| {
        let mut at = None;
        walk(stmts, &mut |node| {
            if let Node::Expr(Expr::Call(name, _, here)) = node {
                if name == "received" && at.is_none() {
                    at = Some(here.clone());
                }
            }
        });
        at
    };
    if prog.driver.is_some() {
        if let Some(at) = called(&prog.stmts) {
            return Err(at.say("there is no message when a connector's settings are read"));
        }
    }
    for stmt in prog.stmts.iter() {
        let Stmt::Assign(path, _) = stmt else { continue };
        if path.len() == 1 && is_upper_name(&path[0]) {
            if let Some(at) = called(std::slice::from_ref(stmt)) {
                let name = &path[0];
                return Err(at.say(format!(
                    "`{name}` is a setting, read before there is a message: a name in small letters holds what `received()` gives"
                )));
            }
        }
    }
    Ok(())
}

// ───────────────────────────── eval ─────────────────────────────

fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|f| f != 0.0).unwrap_or(false),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(_) => true,
    }
}

fn to_display(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// How many services one run may be in at once.
pub(crate) const INVOKE_DEPTH: usize = 32;

/// A line on stderr that each load would say again, said once.
fn said_once(line: String) {
    static SAID: std::sync::Mutex<Option<HashSet<String>>> = std::sync::Mutex::new(None);
    let mut said = SAID.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let said = said.get_or_insert_with(HashSet::new);
    if !said.contains(&line) {
        eprintln!("{line}");
        said.insert(line);
    }
}

/// Loads and caches composed services.
///
/// Resolution (package-scoped, with a strict coupling rule):
///   - `invoke fmt(...)`          -> <caller package>/services/fmt.vjs
///   - `invoke billing:fmt(...)`  -> packages/billing/services/fmt.vjs
///     (or the project root when the package is "default")
///   - a cross-package invoke is allowed ONLY if the target package's
///     package.vjs manifest lists the service in EXPORTS = [...]. Private by
///     default: no manifest, or not listed, means denied with a clear error.
///     Between packages, prefer the bus; EXPORTS is the deliberate exception.
pub struct Engine {
    pub project_root: PathBuf,
    pub caller_pkg: String,
    cache: HashMap<String, Arc<Service>>,
    /// What each package's manifest exports, or why it refuses the package.
    exports: HashMap<String, Result<Option<Vec<String>>, String>>,
    secrets: Arc<dyn crate::secrets::SecretStore>,
    /// What resolves the settings of a declaration: `secrets`, except for a
    /// tool that reads, whose code reads placeholders.
    declared: Arc<dyn crate::secrets::SecretStore>,
    /// Where the services and the manifests are read.
    pub(crate) files: Files,
    depth: usize,
    /// While spans are exported: the hop a run belongs to and the `invoke`
    /// spans it left (ADR-0034). None otherwise, so an untraced run pays one
    /// test per invoke.
    trace: Option<InvokeTrace>,
    /// While the trace record is on: the statements the run goes through
    /// (ADR-0034, point 8). None otherwise, so a run pays one test per
    /// statement.
    steps: Option<Steps>,
    /// The service whose statements are running, for `steps`; None in the
    /// flow itself.
    in_service: Option<Arc<str>>,
    /// Which invokes of a service that answers reach its system (ADR-0032,
    /// ADR-0045), and whether the run may act.
    calls: Calls,
    /// The tape and the digest of a preview or of an action; None for every
    /// other run.
    acting: Option<Box<tape::Acting>>,
    /// The effect, `emit` or `remember`, whose values are being written: the
    /// call that acts is refused among them (`tape`).
    writing: Option<&'static str>,
    /// Why a call of the last run got no answer: what its message does next.
    failure: Option<crate::connectors::answer::Failure>,
    /// The trace a call carries when the run's invokes have no span.
    carried: Option<crate::trace::Context>,
    /// When the services and exports in the cache were loaded.
    loaded_at: std::time::Instant,
    /// The first call a run that is shown could not make, its answer not
    /// recorded: that run's outputs say nothing of the flow's.
    unrecorded: Option<String>,
    /// The arguments of a call a shown run is at whose text it may quote.
    open_args: Vec<String>,
    /// Whether a run of this engine has called a system.
    called: bool,
    /// The age of the answer that the invoke in hand was given without a call,
    /// for its span.
    kept_ms: Option<u64>,
    /// The delivery of the message the run takes, when a later one may
    /// follow: a message on the bus. None for a request, which has none.
    delivery: Option<i64>,
    /// When the message, the request or the call of the runs arrived, in
    /// milliseconds since 1970 (`Engine::arrived`), and whether the run has
    /// called `received()`.
    received: Option<i64>,
    asked_received: bool,
    /// What `seen` reads: the keys the flow's runs remembered (ADR-0039).
    memory: Option<Arc<dyn Memory>>,
    /// A person released the held message (ADR-0040): the failure its
    /// service gave, which a call to it answers with, and which its catch
    /// takes now, whatever its deliveries.
    releasing: Option<crate::connectors::answer::Failure>,
    /// What the run spends of its budget (`crate::budget`): started anew by
    /// each run, and spent by the services it invokes as well.
    meter: crate::budget::Meter,
    /// The declared services that did not load, with why and the failure
    /// that was, as long as `cache` keeps those that did.
    unloaded: HashMap<String, (String, Option<crate::connectors::answer::Failure>)>,
    /// The time a run has (`Engine::allow`), and when the run started. None:
    /// no bound, as for a run that calls nothing.
    time: Option<std::time::Duration>,
    started: Option<std::time::Instant>,
    /// Why the run was refused at its head (`take_unfit`), and whether its
    /// message was not JSON (`not_json`).
    unfit: Option<Box<shape::Unfit>>,
    not_json: Option<bool>,
}

/// The keys a flow's runs remembered (ADR-0039, point 4), which `seen` reads.
/// The runtime writes a run's marks once its emits are stored.
pub trait Memory: Send + Sync {
    /// Whether a run remembered `key` and the window it gave has not passed.
    fn seen(&self, key: &str) -> Result<bool, String>;
}

/// The longest window `remember` takes.
pub const WINDOW_MAX: std::time::Duration = std::time::Duration::from_secs(3650 * 86_400);

/// The window `remember` gives a key: a whole number and its unit, seconds,
/// minutes, hours or days (`90s`, `30m`, `24h`, `7d`).
pub fn window_of(text: &str) -> Result<std::time::Duration, String> {
    let text = text.trim();
    let digits = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let (number, unit) = text.split_at(digits);
    let unit_secs: u64 = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return Err(format!("{text:?} is no window: a whole number and s, m, h or d, as \"7d\"")),
    };
    let secs = number
        .parse::<u64>()
        .ok()
        .filter(|&n| n > 0)
        .and_then(|n| n.checked_mul(unit_secs))
        .ok_or_else(|| format!("{text:?} is no window: a whole number above 0 and its unit, as \"7d\""))?;
    let window = std::time::Duration::from_secs(secs);
    if window > WINDOW_MAX {
        return Err(format!("{text:?} is longer than the longest window, 3650d"));
    }
    Ok(window)
}

/// The text of a key `seen` and `remember` take: a string as it is, another
/// value as JSON writes it. Null is no key.
fn key_of(value: Value, what: &str, meter: &mut crate::budget::Meter) -> Result<String, String> {
    match value {
        Value::Null => Err(format!("{what} takes a key, and this one is null")),
        Value::Number(n) => Ok(numbers::key(&n)),
        other => text_of(other, meter),
    }
}

/// A value as a text: a string as it is, null as nothing, another value as
/// JSON writes it, within the budget of one value (`budget::VALUE`).
fn text_of(v: Value, meter: &mut crate::budget::Meter) -> Result<String, String> {
    match v {
        Value::Null => Ok(String::new()),
        Value::String(s) => Ok(s),
        other => meter.json_text(&other),
    }
}

/// The characters of a text that an error quotes, at most.
const QUOTED: usize = 40;

/// A value as an error tells it, `expr` being what gave it: a number, a
/// boolean and null as they are; a text quoted when it reads as an amount or
/// a date and was read by a path; else its size alone. Under a credential's
/// name, a number is not told either.
fn told(expr: Option<&Expr>, v: &Value) -> String {
    match v {
        Value::Number(_) if expr.is_some_and(hides) => "a number".to_string(),
        Value::String(s) => told_as(reads_as_amount(s) && expr.is_some_and(open_path), v),
        _ => told_as(false, v),
    }
}

/// Whether `text` reads as an amount, a date or a time: a few characters,
/// digits and what stands between them.
fn reads_as_amount(text: &str) -> bool {
    text.len() <= AMOUNT && text.bytes().all(|b| b.is_ascii_digit() || b" +-.,:/%".contains(&b))
}

const AMOUNT: usize = 12;

/// Whether `expr` reads a value under a name that reads as a credential's.
fn hides(expr: &Expr) -> bool {
    let mut hidden = false;
    walk_expr(expr, &mut |node| {
        let name = match node {
            Node::Expr(Expr::Var(name) | Expr::Field(_, name, _)) => name,
            Node::Expr(Expr::Index(_, key, _)) => match &**key {
                Expr::Lit(Value::String(name)) => name,
                _ => return,
            },
            _ => return,
        };
        hidden |= crate::record::key_hides(name);
    });
    hidden
}

fn told_as(open: bool, v: &Value) -> String {
    let sized = |what: &str, n: usize, unit: &str| format!("{what} of {n} {unit}{}", if n == 1 { "" } else { "s" });
    match v {
        Value::String(s) if open => {
            // masked whole, then cut: a cut value is one no mask knows
            let shown = crate::record::shown().text(s, false);
            let mut head: String = shown.chars().take(QUOTED).collect();
            if head.len() < shown.len() {
                head.push('…');
            }
            Value::String(head).to_string()
        }
        Value::String(s) => sized("a text", s.chars().count(), "character"),
        Value::Array(items) => format!("a list of {}", items.len()),
        Value::Object(fields) => sized("a document", fields.len(), "field"),
        other => other.to_string(),
    }
}

/// Whether `expr` reads a value by names, `order.status` or
/// `event["status"]`, none of which reads as a credential's.
fn open_path(expr: &Expr) -> bool {
    let open = |name: &str| !crate::record::key_hides(name);
    match expr {
        Expr::Var(name) => open(name),
        Expr::Field(base, name, _) => open(name) && open_path(base),
        Expr::Index(base, key, _) => match &**key {
            Expr::Lit(Value::String(name)) => open(name) && open_path(base),
            Expr::Lit(Value::Number(_)) => open_path(base),
            _ => false,
        },
        Expr::Projection(base) => open_path(base),
        _ => false,
    }
}

/// The expression of a field, where a doc is written out.
fn field_of<'e>(expr: Option<&'e Expr>, name: &str) -> Option<&'e Expr> {
    match expr? {
        Expr::Doc(fields) => fields.iter().rev().find(|(field, _)| field == name).map(|(_, v)| v),
        _ => None,
    }
}

/// Whether a run's calls reach a system (ADR-0032).
#[derive(Clone, Copy, PartialEq)]
enum Calls {
    Made,
    /// A run that is shown (a preview, a replay, the canary): it reads the
    /// answers recorded with the event, and calls nothing.
    Shown,
    /// The run of a tool that only reads (ADR-0045): it calls the services
    /// that hold `READS = true`, `left` times more, and nothing in it acts.
    Reads { left: u32 },
    /// The preview of a tool that acts (`tape`): it reads as `Reads`, holds
    /// what it would send and remember, and stops at the call that acts.
    Previews { left: u32 },
    /// The action a person approved (`tape`): it goes as its preview went,
    /// makes the call that acts once, then only reads and answers.
    Acts { left: u32, acted: bool },
}

/// The most calls of a system the run of a tool that only reads makes.
fn tool_calls_max() -> u32 {
    u32::try_from(vejas_connector::environment::number("VEJAS_TOOL_CALLS_MAX")).unwrap_or(u32::MAX)
}

/// A service as the engine runs it: its statements, and the version of the
/// source they came from, which the trace record joins the code with.
struct Service {
    stmts: Block,
    constants: Arc<[String]>,
    keeps_merged: bool,
    /// The shape of its arguments, its `EVENT`, checked before its first
    /// statement (ADR-0061).
    takes: Option<Arc<model::Model>>,
    /// A service that answers from a system instead of running statements.
    answers: Option<Declared>,
    /// `package:service`, as its steps name it.
    name: Arc<str>,
    /// Its source, hashed into its version the first time a run that records
    /// steps invokes it: a run that records none never pays for the hash.
    src: Box<str>,
    version: std::sync::OnceLock<Arc<str>>,
}

/// A service that answers from a system (ADR-0032): its driver, its settings
/// with their secrets resolved by the engine that loaded it (none for a run
/// that is shown), and what a check of its arguments reads.
struct Declared {
    driver: Arc<str>,
    config: crate::connectors::Config,
    /// Every setting the declaration names, resolved or not.
    settings: Vec<String>,
    /// Whether the declaration holds `READS = true`.
    reads: bool,
    /// How long an answer is kept, its `CACHE_SECS`: only where `READS = true`
    /// holds.
    keeps: Option<std::time::Duration>,
    /// What says which arguments it takes, its `URL` or its `SQL`, when the
    /// declaration writes it as a literal.
    takes: Option<Value>,
}

/// A service that declares a driver answers a call only as a declaration can.
pub(crate) fn answers_calls(prog: &Program, key: &str) -> Result<(), String> {
    let Some(driver) = &prog.driver else { return Ok(()) };
    if !crate::connectors::answer::DRIVERS.contains(&driver.as_str()) {
        return Err(format!(
            "service {key} declares driver {driver:?}, which answers no call: a service declares {}",
            crate::connectors::answer::DRIVERS.join(", ")
        ));
    }
    // Its file holds settings. One that invoked a service would call it each
    // time it loads, itself included.
    if prog.writes_bus() {
        return Err(format!(
            "service {key} declares driver {driver:?}: its file holds settings, and invokes and emits nothing"
        ));
    }
    Ok(())
}

/// The settings a declaration names, and what says which arguments it takes
/// when written as a literal.
fn declared_shape(prog: &Program) -> (Vec<String>, Option<Value>) {
    let settings = prog
        .stmts
        .iter()
        .filter_map(|stmt| match stmt {
            Stmt::Assign(path, _) if path.len() == 1 && is_upper_name(&path[0]) => Some(path[0].clone()),
            _ => None,
        })
        .collect();
    let key = crate::connectors::answer::takes(prog.driver.as_deref().unwrap_or_default());
    let takes = prog.surface.iter().find(|e| e.name == key).map(|e| e.value.clone());
    (settings, takes)
}

/// Each invoke of `stmts`, with the names of its arguments.
fn invoke_sites(stmts: &[Stmt], out: &mut Vec<(String, Vec<String>)>) {
    walk(stmts, &mut |node| {
        if let Node::Stmt(Stmt::InvokeMerge(name, args)) | Node::Expr(Expr::Invoke(name, args)) = node {
            out.push((name.clone(), args.iter().map(|(k, _)| k.clone()).collect()));
        }
    });
}

impl Service {
    fn version(&self) -> Arc<str> {
        self.version.get_or_init(|| crate::versions::hash_content(&self.src).into()).clone()
    }
}

/// How many statements of one run the record keeps: the first `STEPS_HEAD`
/// and the last `STEPS_TAIL`. A loop over a long array costs a bounded record,
/// and the statement a run failed on is always the last one kept.
pub const STEPS_HEAD: usize = 192;
pub const STEPS_TAIL: usize = 64;

/// The statements one run went through, in order (ADR-0034, point 8).
pub struct Steps {
    head: Vec<Step>,
    tail: std::collections::VecDeque<Step>,
    count: u64,
    /// Each service the run invoked, once, with the version of its source:
    /// its lines find their code by it even when the step where it started
    /// is among those left out.
    services: Vec<(Arc<str>, Arc<str>)>,
    /// A statement has said the run failed on it.
    failed: bool,
}

/// The services a run's steps name with their versions, at most.
pub const SERVICES_MAX: usize = 32;

/// Step buffers handed back, emptied, when their steps are dropped. A run's
/// steps are filled on its flow's thread and written on the record's: freed
/// there, a buffer costs a lock in glibc's malloc that the flow's thread
/// takes too, and that measured more than recording the steps.
static SPARE: std::sync::Mutex<Vec<Vec<Step>>> = std::sync::Mutex::new(Vec::new());
const SPARE_MAX: usize = 64;

impl Drop for Steps {
    fn drop(&mut self) {
        let mut head = std::mem::take(&mut self.head);
        if head.capacity() == 0 {
            return;
        }
        head.clear();
        if let Ok(mut spare) = SPARE.try_lock() {
            if spare.len() < SPARE_MAX {
                spare.push(head);
            }
        }
    }
}

/// A statement that ran, or an invoked service that started.
pub struct Step {
    /// The service the statement is in, `package:service`; None in the flow.
    pub service: Option<Arc<str>>,
    pub what: What,
}

pub enum What {
    /// A statement started on this line.
    Line(u32),
    /// The `emit` on this line sent to this subject.
    Emit(u32, String),
    /// The flow's `respond` on this line set this HTTP status: the caller
    /// gets the last one set, if the run succeeds.
    Respond(u32, u16),
    /// An invoked service started, at this version of its source.
    Enter(Arc<str>),
    /// An invoked service that gave an answer it kept (`CACHE_SECS`), this old
    /// in milliseconds, and made no call.
    Kept(Arc<str>, u64),
    /// The statement on this line failed, and a `catch` took the failure.
    Caught(u32),
}

impl Steps {
    pub(crate) fn new() -> Steps {
        let head = SPARE.try_lock().ok().and_then(|mut spare| spare.pop());
        Steps {
            head: head.unwrap_or_else(|| Vec::with_capacity(16)),
            tail: std::collections::VecDeque::new(),
            count: 0,
            services: Vec::new(),
            failed: false,
        }
    }

    /// A service the run invoked, at this version of its source.
    pub(crate) fn entered(&mut self, name: &Arc<str>, version: &Arc<str>) {
        if self.services.len() < SERVICES_MAX && !self.services.iter().any(|(n, _)| n == name) {
            self.services.push((name.clone(), version.clone()));
        }
    }

    /// The service that started at the `k`th step answered from what it keeps.
    fn answered_kept(&mut self, k: u64, age_ms: u64) {
        if let Some(step) = self.get_mut(k) {
            if let What::Enter(version) = &step.what {
                step.what = What::Kept(version.clone(), age_ms);
            }
        }
    }

    /// Each service the run invoked, with the version of its source.
    pub fn services(&self) -> &[(Arc<str>, Arc<str>)] {
        &self.services
    }

    pub(crate) fn push(&mut self, step: Step) -> u64 {
        let k = self.count;
        self.count += 1;
        if self.head.len() < STEPS_HEAD {
            self.head.push(step);
        } else {
            if self.tail.len() == STEPS_TAIL {
                self.tail.pop_front();
            }
            self.tail.push_back(step);
        }
        k
    }

    /// The `k`th step pushed, if it is still kept.
    fn get_mut(&mut self, k: u64) -> Option<&mut Step> {
        if (k as usize) < self.head.len() {
            return self.head.get_mut(k as usize);
        }
        let first_in_tail = self.count - self.tail.len() as u64;
        if k >= first_in_tail {
            self.tail.get_mut((k - first_in_tail) as usize)
        } else {
            None
        }
    }

    /// The first steps kept, in order.
    pub fn head(&self) -> &[Step] {
        &self.head
    }

    /// The last steps kept, in order, after `skipped()` left out.
    pub fn tail(&self) -> impl Iterator<Item = &Step> {
        self.tail.iter()
    }

    /// How many steps ran between the head and the tail, not kept.
    pub fn skipped(&self) -> u64 {
        self.count - (self.head.len() + self.tail.len()) as u64
    }

    /// How many are kept.
    pub fn len(&self) -> usize {
        self.head.len() + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// A statement failed, and the run ended on it: its step is the last.
    pub fn failed(&self) -> bool {
        self.failed
    }

    #[cfg(test)]
    pub(crate) fn set_failed(&mut self) {
        self.failed = true;
    }

    /// The statements from the `first`th step on sent and answered nothing:
    /// a `catch` dropped what its `try` emitted or responded before the
    /// failure.
    fn dropped_since(&mut self, first: u64) {
        let first_in_tail = self.count - self.tail.len() as u64;
        let head = self.head.iter_mut().skip(first as usize);
        let tail = self.tail.iter_mut().skip(first.saturating_sub(first_in_tail) as usize);
        for step in head.chain(tail) {
            if let What::Emit(line, _) | What::Respond(line, _) = step.what {
                step.what = What::Line(line);
            }
        }
    }

    /// A `catch` took the failure the last step said: the run goes on.
    fn caught(&mut self) {
        if !std::mem::replace(&mut self.failed, false) {
            return;
        }
        let last = match self.tail.back_mut() {
            Some(step) => Some(step),
            None => self.head.last_mut(),
        };
        if let Some(step) = last {
            if let What::Line(line) = step.what {
                step.what = What::Caught(line);
            }
        }
    }
}

struct InvokeTrace {
    /// The hop, then each invoke in progress: the last is the parent of the next.
    stack: Vec<crate::trace::Hop>,
    done: Vec<InvokeSpan>,
}

/// One `invoke`, timed, under the hop or the invoke that made it.
pub struct InvokeSpan {
    pub hop: crate::trace::Hop,
    /// `package:service`.
    pub service: String,
    /// The service file, relative to the project root.
    pub file: String,
    pub start_nanos: u128,
    pub end_nanos: u128,
    pub error: Option<String>,
    /// The age of the answer that the service gave without a call, from what it
    /// keeps (`CACHE_SECS`); None when it made one.
    pub kept_ms: Option<u64>,
}

impl Engine {
    /// An engine for a REAL run: `secret()` yields the value. Only what performs
    /// a flow or a connector takes this; anything that returns a run's result to
    /// a caller takes `shadow`. There is deliberately no `new`, so that a new
    /// proof path cannot inherit real secrets by default.
    pub fn live(project_root: PathBuf, caller_pkg: String) -> Self {
        Self::with_secrets(project_root, caller_pkg, crate::secrets::default_store())
    }

    /// An engine for a SHADOW run: `secret()` stays fail-closed and yields a
    /// placeholder, never the value (see `secrets::RedactedStore`).
    pub fn shadow(project_root: PathBuf, caller_pkg: String) -> Self {
        let store = crate::secrets::RedactedStore::new(crate::secrets::default_store());
        let mut engine = Self::with_secrets(project_root, caller_pkg, Arc::new(store));
        engine.calls = Calls::Shown;
        engine
    }
    /// An engine for the run of a tool that only reads, on the files it was
    /// checked on: its calls are made, `secret()` yields a placeholder as in a
    /// shown run, and the settings of a declaration resolve with the store.
    pub(crate) fn of_tool(project_root: PathBuf, caller_pkg: String, snapshot: Arc<Snapshot>) -> Self {
        let mut engine = Self::checked(project_root, caller_pkg, snapshot);
        engine.calls = Calls::Reads { left: tool_calls_max() };
        engine
    }
    /// What the engines of a tool share.
    fn checked(project_root: PathBuf, caller_pkg: String, snapshot: Arc<Snapshot>) -> Self {
        let store = crate::secrets::default_store();
        let shown = crate::secrets::RedactedStore::new(store.clone());
        let mut engine = Self::with_secrets(project_root, caller_pkg, Arc::new(shown));
        engine.declared = store;
        engine.files = Files::Checked(snapshot);
        engine
    }
    pub fn with_secrets(
        project_root: PathBuf,
        caller_pkg: String,
        secrets: Arc<dyn crate::secrets::SecretStore>,
    ) -> Self {
        Engine {
            project_root,
            caller_pkg,
            cache: HashMap::new(),
            exports: HashMap::new(),
            declared: secrets.clone(),
            secrets,
            files: Files::Disk,
            depth: 0,
            trace: None,
            steps: None,
            in_service: None,
            calls: Calls::Made,
            acting: None,
            writing: None,
            failure: None,
            carried: None,
            loaded_at: std::time::Instant::now(),
            unrecorded: None,
            open_args: Vec::new(),
            called: false,
            kept_ms: None,
            delivery: None,
            received: None,
            asked_received: false,
            memory: None,
            releasing: None,
            meter: crate::budget::Meter::start(crate::budget::STEPS),
            unloaded: HashMap::new(),
            time: None,
            started: None,
            unfit: None,
            not_json: None,
        }
    }
    /// Whether the message of the runs that follow was not JSON, where that is
    /// known: a run on a document that nobody received judges by its form.
    pub fn not_json(&mut self, not_json: bool) {
        self.not_json = Some(not_json);
    }
    /// Why the last run was refused at its head, if it was.
    pub(crate) fn take_unfit(&mut self) -> Option<Box<shape::Unfit>> {
        self.unfit.take()
    }
    /// What stands for a masked value where a run is on a record's message.
    fn masked(&self) -> Option<&'static str> {
        (self.calls == Calls::Shown).then_some(crate::record::MASKED)
    }
    /// The time each run that follows has: past it, no call that waits is
    /// made.
    pub fn allow(&mut self, time: std::time::Duration) {
        self.time = Some(time);
    }
    /// Before a call that waits: refused once the run has taken its time, as
    /// a failure that a later try may change.
    fn in_time(&mut self, call: &str) -> Result<(), String> {
        let (Some(time), Some(started)) = (self.time, self.started) else { return Ok(()) };
        if started.elapsed() < time {
            return Ok(());
        }
        let why = format!("the run has taken more than {} s: {call} is not called", time.as_secs());
        let failure = crate::connectors::answer::Failure::unanswered(why);
        let error = failure.error.clone();
        self.failure = Some(failure);
        Err(error)
    }
    /// The steps the last run took.
    pub fn spent(&self) -> u64 {
        self.meter.spent()
    }
    /// Asked before each effect: under a tool that only reads, and after the
    /// call that acts, `what` ends the run, and no `catch` takes it. Under a
    /// tool, `tool_reach` judged that it does not get there, and the engine
    /// holds that by itself.
    fn may(&mut self, what: &str) -> Result<(), String> {
        match self.calls {
            Calls::Reads { .. } => Err(self.meter.refuse(format!("this tool only reads: {what} is refused"))),
            Calls::Acts { acted: true, .. } => Err(self.meter.end(format!(
                "after the call that acts, a run sends and remembers nothing: write this {what} before it"
            ))),
            Calls::Made | Calls::Shown | Calls::Previews { .. } | Calls::Acts { .. } => Ok(()),
        }
    }
    /// The values of an effect `what`, which `write` evaluates: a call that
    /// acts among them would be made before the card lists the effect.
    fn while_writing<T>(&mut self, what: &'static str, write: impl FnOnce(&mut Engine) -> Result<T, String>) -> Result<T, String> {
        let outer = self.writing.replace(what);
        let written = write(self);
        self.writing = outer;
        written
    }
    /// The calls a tool's run has left after this one of `name`.
    fn one_call_less(&mut self, left: u32, name: &str) -> Result<u32, String> {
        left.checked_sub(1).ok_or_else(|| {
            let max = tool_calls_max();
            let why = format!("a tool's run makes {max} calls of a system at most (VEJAS_TOOL_CALLS_MAX): {name} is not called");
            self.meter.refuse(why)
        })
    }
    /// Call a service that answers (ADR-0032), carrying the trace of `hop`, the
    /// invoke's span, or else of the run. A run that is shown calls nothing: it
    /// says which arguments the service does not take, if any, and otherwise
    /// that the answer is not recorded.
    fn answer(
        &mut self,
        name: &str,
        resolved: &Arc<str>,
        declared: &Declared,
        args: &Map<String, Value>,
        hop: Option<&crate::trace::Hop>,
    ) -> Result<Map<String, Value>, String> {
        if self.calls == Calls::Shown {
            if let Some(takes) = &declared.takes {
                let given: Vec<&str> = args.keys().map(String::as_str).collect();
                let settings: Vec<&str> = declared.settings.iter().map(String::as_str).collect();
                crate::connectors::answer::fits_declared(&declared.driver, takes, &given, &settings)
                    .map_err(|e| format!("{name}: {e}"))?;
            }
            let given = |(k, v): (&String, &Value)| format!("{k}: {}", told_as(self.open_args.contains(k), v));
            let mut call: String = args.iter().map(given).collect::<Vec<_>>().join(", ");
            if call.len() > 200 {
                let cut = (0..=200).rev().find(|&i| call.is_char_boundary(i)).unwrap_or(0);
                call.truncate(cut);
                call.push('…');
            }
            let call = format!("{name}({call})");
            let error = format!("{call} answers from a system, and a run that is shown calls none: no answer was recorded for it");
            self.unrecorded.get_or_insert(call);
            return Err(error);
        }
        if let Some(held) = self.releasing.as_ref().filter(|held| held.service == name) {
            // released: the system is not called again (ADR-0040)
            let failure = held.clone();
            let error = failure.error.clone();
            self.failure = Some(failure);
            return Err(error);
        }
        if self.acting.is_some() {
            return self.acting_answer(name, resolved, declared, args, hop);
        }
        if let Calls::Reads { left } = self.calls {
            if !declared.reads {
                self.may(&format!("the call of {name}, which does not hold READS = true,"))?;
            }
            self.calls = Calls::Reads { left: self.one_call_less(left, name)? };
        }
        let answer = self.reach(name, resolved, declared, args, hop, false);
        self.taken(answer)
    }
    /// The call, made: the one that acts by `answer::act`. A run that is made,
    /// and that of a tool that only reads, take the answer that a declaration
    /// keeps instead of a call (`kept`); a preview and an approved action ask
    /// the system, and neither read nor keep.
    fn reach(
        &mut self,
        name: &str,
        resolved: &Arc<str>,
        declared: &Declared,
        args: &Map<String, Value>,
        hop: Option<&crate::trace::Hop>,
        acts: bool,
    ) -> Result<Map<String, Value>, crate::connectors::answer::Failure> {
        use crate::connectors::answer::{act, call};
        let trace = hop.map(|hop| hop.context()).or_else(|| self.carried.clone());
        let made = if acts { act } else { call };
        let made = || made(name, &declared.driver, &declared.config, args, trace.as_ref());
        let read = !acts && matches!(self.calls, Calls::Made | Calls::Reads { .. });
        let Some(keeps) = declared.keeps.filter(|_| read) else {
            self.called = true;
            return made();
        };
        let mut called = false;
        let given = crate::connectors::kept::table().answer(resolved, name, &declared.driver, &declared.config, keeps, args, || {
            called = true;
            made()
        });
        // a failure was waited for as a call is, whoever made it
        self.called |= called || given.is_err();
        let given = given?;
        self.kept_ms = given.kept.map(|age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX));
        Ok(Arc::unwrap_or_clone(given.answer))
    }
    /// What a call gave, its failure kept for what takes the run's error.
    fn taken(
        &mut self,
        answer: Result<Map<String, Value>, crate::connectors::answer::Failure>,
    ) -> Result<Map<String, Value>, String> {
        answer.map_err(|failure| {
            let error = failure.error.clone();
            self.failure = Some(failure);
            error
        })
    }
    /// The first call a run that is shown could not make, its answer not
    /// recorded (ADR-0032, point 4): what that run gave says nothing of the
    /// flow's outputs, and a comparison leaves its event out.
    pub fn take_unrecorded(&mut self) -> Option<String> {
        self.unrecorded.take()
    }
    /// Whether a run of this engine has called a system.
    pub fn made_a_call(&self) -> bool {
        self.called
    }
    /// The delivery of the message the runs that follow take, on the bus;
    /// None for a run no later delivery follows. A `catch` takes a failure
    /// that a later delivery may change only on the message's last one.
    pub fn delivered(&mut self, delivery: Option<i64>) {
        self.delivery = delivery;
    }
    /// When what the runs that follow take arrived: the stored time of a
    /// message, the moment a request or a call came (ADR-0053). It is noted
    /// once and given by whoever runs, never read here, so that each run of
    /// the same thing gives the same. None where nothing arrived: `received()`
    /// then fails.
    pub fn arrived(&mut self, millis: Option<i64>) {
        self.received = millis;
    }
    /// Whether the last run called `received()`, in the flow or in a service.
    pub fn asked_received(&self) -> bool {
        self.asked_received
    }
    /// What the last run got from `received()`, if it called it.
    pub fn received_read(&self) -> Option<i64> {
        self.received.filter(|_| self.asked_received)
    }
    /// The runs that follow are the release of a held message (ADR-0040),
    /// whose service gave `held`: a call to that service answers with that
    /// failure and is not made, and a catch takes any failure, as on a last
    /// delivery. None ends the release.
    pub fn releasing(&mut self, held: Option<crate::connectors::answer::Failure>) {
        self.releasing = held;
    }
    /// What `seen` reads in the runs that follow.
    pub fn remember_in(&mut self, memory: Option<Arc<dyn Memory>>) {
        self.memory = memory;
    }
    /// Whether the flow's runs remembered `key`. A run that is shown reads no
    /// state: a key is new to it.
    fn seen(&mut self, key: &str) -> Result<bool, String> {
        // a tool that remembers is not one that reads, so it reads no memory
        if matches!(self.calls, Calls::Shown | Calls::Reads { .. }) {
            return Ok(false);
        }
        if self.acting.is_some() {
            return self.acting_seen(key);
        }
        self.remembered(key)
    }
    fn remembered(&mut self, key: &str) -> Result<bool, String> {
        let memory = self.memory.as_ref().ok_or("seen() reads what a flow on the bus or an api flow remembered: this run has no memory")?;
        memory.seen(key).map_err(|e| {
            // a bucket that did not answer may answer the next delivery
            let failure = crate::connectors::answer::Failure::unanswered(format!("seen(): {e}"));
            let error = failure.error.clone();
            self.failure = Some(failure);
            error
        })
    }
    /// The failure a `catch` takes, as its name holds it, or None when it
    /// takes none (ADR-0039, point 3). It takes any failure no later delivery
    /// may change: an error in the code, a call the service does not try
    /// again, or one on the delivery that spends its attempts. A call a later
    /// delivery may answer fails the run, so that the message comes back,
    /// and so does a call a run that is shown could not make.
    fn caught(&mut self, error: &str) -> Option<Value> {
        // a run past its budget ends there
        if self.unrecorded.is_some() || self.meter.over() {
            return None;
        }
        let attempt = self.delivery.unwrap_or(1);
        if let Some(f) = self.failure.as_ref().filter(|_| self.releasing.is_none() && self.delivery.is_some()) {
            // A flow on the bus holds its message while the system is down
            // (ADR-0040): no delivery is its last, until a person releases it.
            if f.holds() {
                return None;
            }
            if f.retry && attempt < f.attempts.min(vejas_connector::MAX_DELIVERIES) {
                return None;
            }
        }
        let failure = self.failure.take();
        // a failure that one of the two runs alone takes makes their ways differ
        if let Some(acting) = self.acting.as_mut() {
            acting.went.part("caught", &[tape::piece(error)]);
        }
        if let Some(steps) = self.steps.as_mut() {
            steps.caught();
        }
        Some(json!({
            "error": error,
            "service": failure.as_ref().map(|f| f.service.as_str()).filter(|s| !s.is_empty()),
            "status": failure.as_ref().and_then(|f| f.status),
            "code": failure.as_ref().and_then(|f| f.code.as_deref()),
            "attempts": attempt,
        }))
    }
    /// Whether a run of `prog` may call a system: a service it invokes, or one
    /// those invoke, declares a driver (ADR-0032). Read from the files as they
    /// are now. A service that cannot be read fails its run without calling.
    pub fn reaches_system(&mut self, prog: &Program) -> bool {
        self.systems(prog).0
    }
    /// Whether a run of `prog` may call a service that holds its source while
    /// its system is down (ADR-0040): every declared service, unless it says
    /// `WHEN_DOWN = "dead-letter"`. Its flow then takes one message at a time
    /// across instances.
    pub fn holds_its_source(&mut self, prog: &Program) -> bool {
        self.systems(prog).1
    }
    /// Whether a run of `prog` may call a system, and whether one of those
    /// holds its source.
    fn systems(&mut self, prog: &Program) -> (bool, bool) {
        let caller = self.caller_pkg.clone();
        let mut seen: HashSet<String> = HashSet::new();
        let mut todo: Vec<(String, String)> = prog.invokes.iter().map(|n| (caller.clone(), n.clone())).collect();
        let mut reaches = false;
        let mut holds = false;
        while let Some((pkg, name)) = todo.pop() {
            self.caller_pkg = pkg;
            let Ok((pkg, svc)) = self.resolve(&name) else { continue };
            let key = format!("{pkg}:{svc}");
            if !seen.insert(key) {
                continue;
            }
            let path = self.pkg_dir(&pkg).join("services").join(format!("{svc}.vjs"));
            let Ok(service) = std::fs::read_to_string(&path).map_err(|e| e.to_string()).and_then(|src| parse(&src)) else {
                continue;
            };
            if service.driver.is_some() {
                reaches = true;
                let down = service.surface.iter().find(|e| e.name == "WHEN_DOWN").and_then(|e| e.value.as_str());
                if down != Some("dead-letter") {
                    holds = true;
                    break;
                }
                continue;
            }
            todo.extend(service.invokes.iter().map(|n| (pkg.clone(), n.clone())));
        }
        self.caller_pkg = caller;
        (reaches, holds)
    }
    /// The emits that set options in the services a run of `prog` invokes by
    /// name, and in those they invoke (ADR-0043, point 3), each with the
    /// service's `pkg:name`: a service's emit is its caller's run's. Read
    /// from the files as they are now; a service that cannot be read is left
    /// to the run.
    pub fn services_option_emits(&mut self, prog: &Program) -> Vec<(String, OptionEmit)> {
        let caller = self.caller_pkg.clone();
        let mut seen: HashSet<String> = HashSet::new();
        let mut todo: Vec<(String, String)> = prog.invokes.iter().map(|n| (caller.clone(), n.clone())).collect();
        let mut out = Vec::new();
        while let Some((pkg, name)) = todo.pop() {
            self.caller_pkg = pkg;
            let Ok((pkg, svc)) = self.resolve(&name) else { continue };
            let key = format!("{pkg}:{svc}");
            if !seen.insert(key.clone()) {
                continue;
            }
            let path = self.pkg_dir(&pkg).join("services").join(format!("{svc}.vjs"));
            let Ok(service) = std::fs::read_to_string(&path).map_err(|e| e.to_string()).and_then(|src| parse(&src)) else {
                continue;
            };
            out.extend(service.option_emits().into_iter().map(|emit| (key.clone(), emit)));
            todo.extend(service.invokes.iter().map(|n| (pkg.clone(), n.clone())));
        }
        self.caller_pkg = caller;
        out
    }
    /// What a check of a flow tells of its invokes without running it: the
    /// arguments a service that answers does not take (ADR-0032, point 1). A
    /// service that cannot be found, or whose URL is not a literal, is left to
    /// the run.
    pub fn check_invokes(&mut self, prog: &Program) -> Vec<String> {
        let mut sites = Vec::new();
        invoke_sites(&prog.stmts, &mut sites);
        let mut problems = Vec::new();
        for (name, args) in sites {
            let Ok((pkg, svc)) = self.resolve(&name) else { continue };
            let path = self.pkg_dir(&pkg).join("services").join(format!("{svc}.vjs"));
            let Ok(service) = std::fs::read_to_string(&path).map_err(|e| e.to_string()).and_then(|src| parse(&src)) else {
                continue;
            };
            if service.driver.is_none() {
                let (read, filtered) = (event_reads(&service), filter_names(&service.stmts));
                let unread = args
                    .iter()
                    .filter(|arg| read != ["event"] && !read.contains(*arg) && !filtered.contains(arg.as_str()));
                problems.extend(unread.map(|arg| format!("invoke {name}: the service never reads the argument {arg}")));
                continue;
            }
            if let Some(down) = service.surface.iter().find(|e| e.name == "WHEN_DOWN").map(|e| &e.value) {
                if !down.as_str().is_some_and(|d| vejas_connector::hold::WHEN_DOWN.contains(&d)) {
                    problems.push(format!("invoke {name}: its WHEN_DOWN is {down}, not \"hold\" or \"dead-letter\""));
                    continue;
                }
            }
            if let Err(e) = crate::connectors::manifest::check(&service) {
                problems.push(format!("invoke {name}: {e}"));
                continue;
            }
            let (settings, takes) = declared_shape(&service);
            let Some(takes) = takes else { continue };
            let given: Vec<&str> = args.iter().map(String::as_str).collect();
            let settings: Vec<&str> = settings.iter().map(String::as_str).collect();
            let driver = service.driver.as_deref().unwrap_or_default();
            if let Err(e) = crate::connectors::answer::fits_declared(driver, &takes, &given, &settings) {
                problems.push(format!("invoke {name}: {e}"));
            }
        }
        problems
    }
    /// The invokes that no run could answer, in the words of the run: a
    /// service that is not there, that its package does not export, or that
    /// loads for no call. One whose file does not parse is left to the check of
    /// that file.
    pub fn unanswered_invokes(&mut self, prog: &Program) -> Vec<String> {
        let mut said = Vec::new();
        for name in &prog.invokes {
            let why = match self.resolve(name) {
                Err(why) => why,
                Ok((pkg, svc)) => {
                    let path = self.pkg_dir(&pkg).join("services").join(format!("{svc}.vjs"));
                    if std::fs::read_to_string(path).is_ok_and(|src| parse(&src).is_err()) {
                        continue;
                    }
                    match self.service(&pkg, &svc) {
                        Ok(_) => continue,
                        Err(why) => why,
                    }
                }
            };
            said.push(format!("invoke {name}: {why}"));
        }
        said
    }
    /// A warning for each name that a service called as a statement gives and
    /// that is a constant of the calling file, which keeps its own.
    pub fn kept_constants(&mut self, prog: &Program) -> Vec<String> {
        let mut said = Vec::new();
        walk(&prog.stmts, &mut |node| {
            let Node::Stmt(Stmt::InvokeMerge(name, _)) = node else { return };
            for given in self.service_makes(name).unwrap_or_default() {
                let warning = format!(
                    "`{name}` gives {given}, a constant of this file: the flow keeps its own; take the service's \
                     with `o = invoke {name}(…)`, or write the default in lower case"
                );
                if prog.constants.contains(&given) && !said.contains(&warning) {
                    said.push(warning);
                }
            }
        });
        said
    }
    /// Why a call of the last run got no answer, if one did not (ADR-0032).
    pub fn take_failure(&mut self) -> Option<crate::connectors::answer::Failure> {
        self.failure.take()
    }
    /// The trace the runs that follow carry to the systems they call, when
    /// their invokes have no span of their own.
    pub fn carry(&mut self, context: Option<crate::trace::Context>) {
        self.carried = context;
    }
    /// Record a span per `invoke` under `hop` in the runs that follow, or stop
    /// recording (None). What was recorded and not taken is dropped.
    pub fn trace_under(&mut self, hop: Option<&crate::trace::Hop>) {
        match (hop, &mut self.trace) {
            // Once per message: keep the allocations of the last one.
            (Some(hop), Some(t)) => {
                t.stack.clear();
                t.stack.push(hop.clone());
                t.done.clear();
            }
            (Some(hop), None) => {
                self.trace = Some(InvokeTrace { stack: vec![hop.clone()], done: Vec::new() })
            }
            (None, _) => self.trace = None,
        }
    }
    /// The `invoke` spans recorded since `trace_under`, oldest first.
    pub fn take_spans(&mut self) -> Vec<InvokeSpan> {
        self.trace.as_mut().map(|t| std::mem::take(&mut t.done)).unwrap_or_default()
    }
    /// Record the statements of the run that follows (ADR-0034, point 8), or
    /// stop recording. What was recorded and not taken is dropped.
    pub fn record_steps(&mut self, on: bool) {
        self.steps = on.then(Steps::new);
    }
    /// The statements recorded since `record_steps(true)`, in order.
    pub fn take_steps(&mut self) -> Option<Steps> {
        self.steps.take()
    }
    fn step(&mut self, what: What) -> Option<u64> {
        let steps = self.steps.as_mut()?;
        Some(steps.push(Step { service: self.in_service.clone(), what }))
    }
    /// The run failed on the statement of step `k`, on `line`. Unless a
    /// statement inside it failed first and said so, the steps end on it: an
    /// `invoke` in the statement may have added steps of its own after it.
    fn failed_on(&mut self, k: Option<u64>, line: u32) {
        // a preview that stops at its call that acts has not failed there
        if self.stopped() {
            return;
        }
        let Some(steps) = self.steps.as_mut() else { return };
        if std::mem::replace(&mut steps.failed, true) {
            return;
        }
        if k.is_some_and(|k| steps.count != k + 1) {
            steps.push(Step { service: self.in_service.clone(), what: What::Line(line) });
        }
    }
    /// Say what the statement of step `k` did, once it has done it.
    fn mark(&mut self, k: Option<u64>, what: impl FnOnce(u32) -> What) {
        let step = k.and_then(|k| self.steps.as_mut().and_then(|s| s.get_mut(k)));
        if let Some(step) = step {
            if let What::Line(line) = step.what {
                step.what = what(line);
            }
        }
    }
    /// Forget the services and exports loaded `max_age` ago or more: an edit
    /// of a service, or of a secret a declaration reads, is picked up within
    /// that time, and a declaration's secrets are resolved at most once in it.
    pub fn refresh(&mut self, max_age: std::time::Duration) {
        if self.loaded_at.elapsed() >= max_age {
            self.cache.clear();
            self.unloaded.clear();
            self.exports.clear();
            self.loaded_at = std::time::Instant::now();
        }
    }
    fn pkg_dir(&self, pkg: &str) -> PathBuf {
        if pkg == "default" {
            self.project_root.clone()
        } else {
            self.project_root.join("packages").join(pkg)
        }
    }
    /// What package `pkg` exports, None with no manifest; an error for a
    /// package that its manifest refuses.
    fn exports_of(&mut self, pkg: &str) -> Result<Option<Vec<String>>, String> {
        if let Some(read) = self.exports.get(pkg) {
            return read.clone();
        }
        let shown = match pkg {
            "default" => "package.vjs".to_string(),
            _ => format!("packages/{pkg}/package.vjs"),
        };
        let src = self.files.read(&self.project_root, &self.pkg_dir(pkg).join("package.vjs"));
        let read = crate::units::manifest_read(src, &shown).map(|m| m.map(|m| m.exports));
        self.exports.insert(pkg.to_string(), read.clone());
        read
    }
    /// The names an invoked service gives a value to: they land in the
    /// caller's pipeline (the flow page says where a value comes from).
    pub fn service_makes(&mut self, name: &str) -> Result<Vec<String>, String> {
        let (pkg, svc) = self.resolve(name)?;
        let service = self.service(&pkg, &svc)?;
        if let Some(declared) = &service.answers {
            let names: &[&str] = match (&*declared.driver, &declared.takes) {
                ("sql-rpc", Some(Value::Array(_))) => &["results"],
                ("sql-rpc", _) => &["rows", "count"],
                _ => &["status", "body", "headers"],
            };
            return Ok(names.iter().map(|name| name.to_string()).collect());
        }
        let mut own = Names::default();
        collect_own(&service.stmts, &mut own);
        Ok(own.list)
    }
    /// Resolve an invoke target to (package, service) and enforce EXPORTS.
    pub(crate) fn resolve(&mut self, name: &str) -> Result<(String, String), String> {
        let (pkg, svc) = match name.split_once(':') {
            Some((p, s)) => (p.to_string(), s.to_string()),
            None => (self.caller_pkg.clone(), name.to_string()),
        };
        let valid = |s: &str| {
            !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        };
        if !valid(&pkg) || !valid(&svc) {
            return Err(format!("invalid service reference {name:?}"));
        }
        // no service of a refused package is called, by its own files either
        let across = pkg != self.caller_pkg;
        if across || pkg != "default" {
            let exports = self.exports_of(&pkg)?;
            if !across {
                return Ok((pkg, svc));
            }
            let Some(exports) = exports else {
                return Err(format!(
                    "package {pkg:?} has no package.vjs manifest; cross-package invoke requires an EXPORTS list"
                ));
            };
            if !exports.iter().any(|e| e == &svc) {
                return Err(format!(
                    "service {pkg}:{svc} is not exported by package {pkg:?} (add {svc:?} to EXPORTS in its package.vjs, or talk to it over the bus)"
                ));
            }
        }
        Ok((pkg, svc))
    }
    fn service(&mut self, pkg: &str, svc: &str) -> Result<Arc<Service>, String> {
        let key = format!("{pkg}:{svc}");
        if let Some(service) = self.cache.get(&key) {
            return Ok(service.clone());
        }
        if let Some((error, failure)) = self.unloaded.get(&key) {
            self.failure = failure.clone();
            return Err(error.clone());
        }
        match self.load(pkg, svc, &key) {
            Ok(service) => {
                self.cache.insert(key, service.clone());
                Ok(service)
            }
            Err(error) => {
                // a run past its budget says nothing of the declaration
                if !self.meter.over() {
                    self.unloaded.insert(key, (error.clone(), self.failure.clone()));
                }
                Err(error)
            }
        }
    }

    /// The file of a service, parsed, with its path from the root: that of a
    /// declaration only when a service can be one.
    pub(crate) fn program_of(&mut self, pkg: &str, svc: &str) -> Result<(String, Program), String> {
        let path = self.pkg_dir(pkg).join("services").join(format!("{svc}.vjs"));
        let (_, prog) = self.source_of(pkg, svc, &format!("{pkg}:{svc}"))?;
        let from_root = path.strip_prefix(&self.project_root).unwrap_or(&path);
        Ok((from_root.display().to_string(), prog))
    }

    fn source_of(&mut self, pkg: &str, svc: &str, key: &str) -> Result<(Arc<str>, Program), String> {
        let path = self.pkg_dir(pkg).join("services").join(format!("{svc}.vjs"));
        let src = self.files.read(&self.project_root, &path).map_err(|e| match e.kind() {
            std::io::ErrorKind::Unsupported => format!("service {key}: {e}"),
            _ => format!("unknown service {key:?} (no {})", path.display()),
        })?;
        let prog = parse_as(&src, Some(svc)).map_err(|e| format!("service {key}: {e}"))?;
        answers_calls(&prog, key)?;
        Ok((src, prog))
    }

    /// Run a declaration's file for its settings, and say whether a store
    /// did not answer. Under a tool that only reads, the file does nothing
    /// either, whatever it holds: no emit, no memory, no call.
    fn run_settings(&mut self, pkg: &str, prog: &Program) -> (Result<Ctx, String>, bool) {
        let mut resolving = Engine::with_secrets(self.project_root.clone(), pkg.to_string(), self.declared.clone());
        if matches!(self.calls, Calls::Reads { .. } | Calls::Previews { .. } | Calls::Acts { .. }) {
            resolving.calls = Calls::Reads { left: 0 };
        }
        // on the meter of the run that invokes
        std::mem::swap(&mut self.meter, &mut resolving.meter);
        let settings = run_on(prog, &Value::Object(Map::new()), Map::new(), &mut resolving);
        std::mem::swap(&mut self.meter, &mut resolving.meter);
        (settings, resolving.failure.is_some())
    }

    fn load(&mut self, pkg: &str, svc: &str, key: &str) -> Result<Arc<Service>, String> {
        let (src, prog) = self.source_of(pkg, svc, key)?;
        if self.calls != Calls::Shown {
            if let Some(Err(why)) = prog.driver.as_ref().and_then(|_| reads_claim(&prog)) {
                said_once(format!("[vejas] service {key}: {why}"));
            }
        }
        let answers = match &prog.driver {
            None => None,
            Some(driver) => {
                let (settings, takes) = declared_shape(&prog);
                // Its settings are its UPPERCASE names, evaluated as a
                // connector's manifest is: secret() resolves here. A run that
                // is shown calls nothing, so it resolves nothing either.
                let config = match self.calls {
                    Calls::Shown => Map::new(),
                    Calls::Made | Calls::Reads { .. } | Calls::Previews { .. } | Calls::Acts { .. } => {
                        let (settings, later) = self.run_settings(pkg, &prog);
                        match settings {
                            Ok(ctx) => {
                                let table = crate::connectors::answer::settings_of(driver).unwrap_or_default();
                                crate::connectors::manifest::of_run(&prog, driver, table, ctx.vars)
                                    .map_err(|e| format!("service {key}: {e}"))?
                                    .0
                            }
                            // a store that did not answer may answer a later
                            // delivery; a secret it does not have will not
                            Err(e) => {
                                let failure =
                                    crate::connectors::answer::Failure::unresolved(key, format!("service {key}: {e}"), later);
                                let error = failure.error.clone();
                                self.failure = Some(failure);
                                return Err(error);
                            }
                        }
                    }
                };
                let reads = matches!(reads_claim(&prog), Some(Ok(())));
                let config = crate::connectors::Config(config);
                // asked only where it is written: an absent one costs nothing
                let keeps = (reads && config.0.contains_key("CACHE_SECS"))
                    .then(|| config.whole("CACHE_SECS").ok().map(std::time::Duration::from_secs))
                    .flatten();
                Some(Declared {
                    reads,
                    keeps,
                    driver: Arc::from(driver.as_str()),
                    config,
                    settings,
                    takes,
                })
            }
        };
        let service = Arc::new(Service {
            answers,
            stmts: prog.stmts,
            constants: prog.constants,
            keeps_merged: prog.keeps_merged,
            takes: prog.event,
            name: Arc::from(key),
            src: Box::from(&*src),
            version: std::sync::OnceLock::new(),
        });
        Ok(service)
    }
}

impl Ctx {
    /// The options of the emit at `index` in `emits`, if it has any.
    pub fn options_of(&self, index: usize) -> Option<&vejas_connector::Envelope> {
        self.options.iter().find(|(i, _)| *i == index).map(|(_, o)| o)
    }

    /// The emits as a shown run lists them: subject, payload, and the
    /// options of those that set some (ADR-0042, point 5).
    pub fn shown_emits(&self) -> Vec<Value> {
        self.emits
            .iter()
            .enumerate()
            .map(|(n, (subject, payload))| match self.options_of(n) {
                Some(options) => json!({"subject": subject, "payload": payload, "options": options.to_kept()}),
                None => json!({"subject": subject, "payload": payload}),
            })
            .collect()
    }

    /// What the run answers, as a shown run says it: `{status, body}`, the
    /// body as the flow gave it, with the `type` it is sent under where the
    /// flow gives one, and `base64: true` where the body is the base64 of
    /// bytes. None for a run that answers nothing.
    pub fn shown_answer(&self) -> Option<Value> {
        let (status, body, _) = self.response.as_ref()?;
        let mut answer = json!({"status": status, "body": body});
        if let Some(reply) = &self.reply {
            answer["type"] = Value::String(reply.content_type.clone());
            if reply.base64 {
                answer["base64"] = Value::Bool(true);
            }
        }
        Some(answer)
    }

    /// The emits as `shown_emits` lists them, moved out of the run: its
    /// payloads are not copied, and what else the run held goes with it.
    pub fn into_shown_emits(self) -> Vec<Value> {
        let Ctx { emits, options, .. } = self;
        emits
            .into_iter()
            .enumerate()
            .map(|(n, (subject, payload))| {
                let mut emit = Map::new();
                emit.insert("subject".into(), Value::String(subject));
                emit.insert("payload".into(), payload);
                if let Some((_, o)) = options.iter().find(|(i, _)| *i == n) {
                    emit.insert("options".into(), o.to_kept());
                }
                Value::Object(emit)
            })
            .collect()
    }
}

/// An emit that sets options, as the flow's text tells it (ADR-0043, point 3):
/// its line, its subject when it is known before the run, the parts it may
/// set, and the names of the headers a literal headers doc sets. Computed
/// options may set any part, and any header.
#[derive(Debug, PartialEq)]
pub struct OptionEmit {
    pub line: u32,
    pub subject: Option<String>,
    pub sets: vejas_connector::Carries,
    pub header_names: Vec<String>,
}

impl Program {
    /// The names of a doc a manifest assigns at its top, `HEADERS = {…}`,
    /// whatever its values: a value may be computed (`secret()`), a name is
    /// not. None when the manifest assigns no doc of that name.
    pub fn doc_names(&self, name: &str) -> Option<Vec<String>> {
        self.stmts.stmts.iter().find_map(|stmt| match stmt {
            Stmt::Assign(names, Expr::Doc(fields)) if names.len() == 1 && names[0] == name => {
                Some(fields.iter().map(|(n, _)| n.clone()).collect())
            }
            Stmt::Assign(names, Expr::Lit(Value::Object(fields))) if names.len() == 1 && names[0] == name => {
                Some(fields.keys().cloned().collect())
            }
            _ => None,
        })
    }

    /// The emits of this program that set options, wherever they sit.
    pub fn option_emits(&self) -> Vec<OptionEmit> {
        fn walk(block: &Block, surface: &HashMap<&str, &Value>, out: &mut Vec<OptionEmit>) {
            for (stmt, &line) in block.stmts.iter().zip(&block.lines) {
                match stmt {
                    Stmt::Emit(subject, _, Some(options), _) => {
                        let mut header_names = Vec::new();
                        let sets = match options {
                            Expr::Lit(Value::Null) => continue,
                            Expr::Doc(fields) => {
                                // null, or a doc of no header, sets nothing
                                let set = |name: &str| {
                                    fields.iter().any(|(n, v)| {
                                        n == name && !matches!(v, Expr::Lit(Value::Null)) && !matches!(v, Expr::Doc(d) if d.is_empty())
                                    })
                                };
                                header_names = match fields.iter().find(|(n, _)| n == "headers").map(|(_, v)| v) {
                                    Some(Expr::Doc(headers)) => headers.iter().map(|(name, _)| name.clone()).collect(),
                                    Some(Expr::Lit(Value::Object(headers))) => headers.keys().cloned().collect(),
                                    _ => Vec::new(),
                                };
                                vejas_connector::Carries { key: set("key"), headers: set("headers"), time: set("time"), id: false }
                            }
                            // an emit's options never set its id
                            _ => vejas_connector::Carries { id: false, ..vejas_connector::Carries::ALL },
                        };
                        if sets != vejas_connector::Carries::NOTHING {
                            out.push(OptionEmit { line, subject: resolve_subject(subject, surface), sets, header_names });
                        }
                    }
                    Stmt::If(arms, otherwise) => {
                        for (_, _, body) in arms {
                            walk(body, surface, out);
                        }
                        if let Some(body) = otherwise {
                            walk(body, surface, out);
                        }
                    }
                    Stmt::For(_, _, body, _) => walk(body, surface, out),
                    Stmt::Try(body, _, handler) => {
                        walk(body, surface, out);
                        walk(handler, surface, out);
                    }
                    _ => {}
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.stmts, &by_name(&self.surface), &mut out);
        out
    }
}

/// `respond`'s third part: how its value is sent (ADR-0054).
#[derive(Clone, Debug)]
pub struct RespondAs {
    /// The document written in the call: `type`, and `base64`.
    part: Expr,
    /// Where it is written, for a load's refusal.
    at: usize,
}

impl RespondAs {
    pub(crate) fn part(&self) -> &Expr {
        &self.part
    }
}

/// A content type that HTTP carries: visible ASCII and spaces, with a `/`.
fn is_content_type(text: &str) -> bool {
    text.contains('/') && text.len() <= 200 && text.bytes().all(|b| (0x20..0x7F).contains(&b))
}

fn not_a_type(told: &str) -> String {
    format!("the type is a text that holds a /, such as \"text/csv\", and {told} is none")
}

/// What a load can tell of `respond`'s third part.
fn check_respond_as(part: &Expr) -> Result<(), String> {
    const FORM: &str = "the third part of respond is a document written in the call: {type: \"text/csv\"}";
    let Expr::Doc(fields) = part else { return Err(FORM.into()) };
    for (name, value) in fields {
        match (name.as_str(), value) {
            ("type", Expr::Lit(Value::String(text))) if is_content_type(text) => {}
            ("type", Expr::Lit(value)) => return Err(format!("respond: {}", not_a_type(&value.to_string()))),
            ("base64", Expr::Lit(value)) if !value.is_boolean() => {
                return Err(format!("respond: base64 is {value}: it is true or false"))
            }
            ("type" | "base64", _) => {}
            _ => return Err(format!("respond's third part takes type and base64, not {name:?}")),
        }
    }
    match fields.iter().any(|(name, _)| name == "type") {
        true => Ok(()),
        false => Err(FORM.into()),
    }
}

/// An `api` flow's answer under a type of its own.
#[derive(Clone, Debug, PartialEq)]
pub struct Reply {
    pub content_type: String,
    /// What is sent in place of the value's JSON.
    pub bytes: Option<Vec<u8>>,
    /// Whether the flow gave the bytes as their base64.
    pub base64: bool,
}

/// How `body` is sent under `part`, the value of `respond`'s third part: as
/// JSON under a JSON type, else the text, or the bytes that a base64 holds.
/// A value that is none of what the type takes fails the run.
fn reply_of(part: &Value, body: &Value, meter: &mut crate::budget::Meter) -> Result<Reply, String> {
    let kind = part.get("type").unwrap_or(&NULL);
    let Some(kind) = kind.as_str().filter(|text| is_content_type(text)) else {
        return Err(not_a_type(&told(None, kind)));
    };
    let base64 = match part.get("base64") {
        None => false,
        Some(Value::Bool(base64)) => *base64,
        Some(other) => return Err(format!("base64 is {}: it is true or false", told(None, other))),
    };
    let mut content_type = kind.to_string();
    let bytes = if base64 {
        let Value::String(text) = body else {
            return Err(format!("with base64: true the value is the base64 of the bytes, a text: {} is none", told(None, body)));
        };
        meter.walk(text.len())?;
        let decoded = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, text);
        let none = |why| format!("with base64: true the value is base64, and this is none: {}", charsets::no_base64(why));
        Some(decoded.map_err(none)?)
    } else if crate::connectors::answer::is_json(kind) {
        None
    } else {
        let Value::String(text) = body else {
            return Err(format!("a {kind} answer is a text, and the value is {}", told(None, body)));
        };
        if let Some(other) = crate::connectors::answer::other_than_utf8(kind) {
            return Err(format!(
                "a text is sent in UTF-8, and the type says charset={other}: say utf-8, or send the bytes with base64: true"
            ));
        }
        meter.walk(text.len())?;
        let named = kind.split(';').skip(1).any(|p| p.trim_start().get(..8).is_some_and(|p| p.eq_ignore_ascii_case("charset=")));
        if kind.get(..5).is_some_and(|start| start.eq_ignore_ascii_case("text/")) && !named {
            content_type.push_str("; charset=utf-8");
        }
        Some(text.clone().into_bytes())
    };
    Ok(Reply { content_type, bytes, base64 })
}

/// The fields an emit's options doc may have (ADR-0042, point 1).
const OPTION_FIELDS: [&str; 3] = ["key", "headers", "time"];

/// What `vjs-check` can tell of an options doc written out in the flow: its
/// fields, its header names, the bounds (ADR-0042, ADR-0043). Computed
/// options are checked when the run makes them.
fn check_literal_options(options: &Expr) -> Result<(), String> {
    let Expr::Doc(fields) = options else {
        return match options {
            Expr::Lit(Value::Null) | Expr::Var(_) | Expr::Field(..) | Expr::Index(..) | Expr::Call(..)
            | Expr::Invoke(..) | Expr::Bin(BinOp::Coalesce, ..) => Ok(()),
            _ => Err("an emit's options are a doc: {key, headers, time}".into()),
        };
    };
    // what the doc writes out counts toward the bound (ADR-0043, point 2)
    let mut size = 0;
    for (name, value) in fields {
        if !OPTION_FIELDS.contains(&name.as_str()) {
            return Err(format!("an emit's options take key, headers and time, not {name:?}"));
        }
        match (name.as_str(), value) {
            ("headers", Expr::Doc(headers)) => {
                if headers.len() > vejas_connector::envelope::MAX_HEADERS {
                    return Err(format!(
                        "{} headers on one emit, at most {}",
                        headers.len(),
                        vejas_connector::envelope::MAX_HEADERS
                    ));
                }
                for (header, value) in headers {
                    let written = match value {
                        Expr::Lit(Value::String(text)) => text.as_str(),
                        _ => "",
                    };
                    vejas_connector::envelope::check_header(header, written)?;
                    // HTTP carries no other: an http-out sink would dead-letter
                    // it (a computed one is, at once, with the reason)
                    if !written.is_ascii() {
                        return Err(format!("the value of header {header:?} is not ASCII text, which an HTTP header cannot carry"));
                    }
                    size += header.len() + written.len();
                }
            }
            ("headers", Expr::Lit(v)) if !v.is_null() => return Err("an emit's headers are a doc of names and values".into()),
            ("headers", Expr::Array(_)) => return Err("an emit's headers are a doc of names and values".into()),
            ("key", Expr::Doc(_) | Expr::Array(_)) => return Err("an emit's key is a text".into()),
            ("time", Expr::Doc(_) | Expr::Array(_)) => {
                return Err("an emit's time is milliseconds or an RFC 3339 text with its offset".into())
            }
            ("key", Expr::Lit(v)) if !(v.is_string() || v.is_number() || v.is_null()) => {
                return Err("an emit's key is a text".into())
            }
            ("time", Expr::Lit(Value::String(t))) if vejas_connector::envelope::rfc3339_millis(t).is_none() => {
                return Err(format!("an emit's time is milliseconds or an RFC 3339 text with its offset, not {t:?}"))
            }
            ("time", Expr::Lit(v)) if !(v.is_number() || v.is_string() || v.is_null()) => {
                return Err("an emit's time is milliseconds or an RFC 3339 text with its offset".into())
            }
            ("key", Expr::Lit(Value::String(key))) => {
                if let Some(why) = vejas_connector::envelope::uncarried(key) {
                    return Err(format!("a key with {why} cannot be carried"));
                }
                size += key.len();
            }
            _ => {}
        }
    }
    let most = vejas_connector::envelope::MAX_BYTES;
    if size > most {
        return Err(format!("the key and the headers of one emit are {size} bytes, at most {most}"));
    }
    Ok(())
}

/// The options an emit gives, as the run computed them: None for null or an
/// empty doc, the reason when one cannot be used, which fails the run
/// (ADR-0042, point 1).
fn emit_options(expr: Option<&Expr>, options: Value) -> Result<Option<vejas_connector::Envelope>, String> {
    let fields = match options {
        Value::Null => return Ok(None),
        Value::Object(fields) => fields,
        other => return Err(format!("an emit's options are a doc: {{key, headers, time}}, got {}", told(expr, &other))),
    };
    let mut envelope = vejas_connector::Envelope::default();
    for (name, value) in fields {
        let expr = field_of(expr, &name);
        match name.as_str() {
            "key" => {
                envelope.key = match value {
                    Value::Null => None,
                    Value::String(s) => Some(s),
                    n @ Value::Number(_) => Some(to_display(&n)),
                    other => return Err(format!("an emit's key is a text, got {}", told(expr, &other))),
                }
            }
            "headers" => match value {
                Value::Null => {}
                Value::Object(headers) => {
                    for (header, value) in headers {
                        let value = match value {
                            Value::Null => continue,
                            Value::String(s) => s,
                            v @ (Value::Number(_) | Value::Bool(_)) => to_display(&v),
                            other => return Err(format!("the header {header:?} of an emit is a text, got {}", told(field_of(expr, &header), &other))),
                        };
                        envelope.headers.push((header, value));
                    }
                }
                other => return Err(format!("an emit's headers are a doc of names and values, got {}", told(expr, &other))),
            },
            "time" => {
                envelope.time = match value {
                    Value::Null => None,
                    Value::Number(n) => match n.as_i64() {
                        Some(ms) => Some(ms),
                        None => match n.as_f64() {
                            Some(f) if f.fract() == 0.0 && f.abs() < 9.0e15 => Some(f as i64),
                            _ => return Err(format!("an emit's time is whole milliseconds, got {n}")),
                        },
                    },
                    Value::String(t) => Some(vejas_connector::envelope::rfc3339_millis(&t).ok_or_else(|| {
                        format!("an emit's time is milliseconds or an RFC 3339 text with its offset, not {}", told(expr, &Value::String(t.clone())))
                    })?),
                    other => return Err(format!("an emit's time is milliseconds or an RFC 3339 text, got {}", told(expr, &other))),
                }
            }
            other => return Err(format!("an emit's options take key, headers and time, not {other:?}")),
        }
    }
    envelope.check()?;
    Ok((!envelope.is_empty()).then_some(envelope))
}

pub struct Ctx {
    /// The run's variables. A statement writes them through `set` and
    /// `set_at`, which forget what `grown` knows of what they write, and a
    /// filter through `unset`.
    pub vars: Map<String, Value>,
    pub emits: Vec<(String, Value)>,
    /// The options of the emits that have some (ADR-0042), each with its
    /// place in `emits`: an emit without options costs nothing here.
    pub options: Vec<(usize, vejas_connector::Envelope)>,
    /// Set by `respond <status>, <body>` in an `api` flow: the HTTP response,
    /// and the line that gave it. A run answers once.
    pub response: Option<(u16, Value, u32)>,
    /// The type and the bytes of `response`, where the flow gives a type.
    pub reply: Option<Reply>,
    /// What the run remembers, each key with its window: the runtime marks
    /// them once the run's emits are stored (ADR-0039, point 4).
    pub marks: Vec<(String, std::time::Duration)>,
    /// The lists that grew where they are (`grow`), each by its path in the
    /// run's variables, with what it takes as `budget::measure` counts it,
    /// bytes and depth: the next `x = x + [..]` on it measures only what it
    /// adds. Kept in order of their paths, so that a write finds the lists
    /// it changes without looking at the others.
    grown: std::collections::BTreeMap<Vec<String>, (usize, usize)>,
    /// The constants of the file that runs (`Program::constants`).
    constants: Arc<[String]>,
    /// The names that `invoke` statements merged, kept where a filter reads
    /// them (`Program::keeps_merged`).
    merged: Option<HashSet<String>>,
}

impl Ctx {
    pub(crate) fn new(vars: Map<String, Value>) -> Ctx {
        Ctx {
            vars,
            emits: Vec::new(),
            options: Vec::new(),
            response: None,
            reply: None,
            marks: Vec::new(),
            grown: std::collections::BTreeMap::new(),
            constants: Arc::default(),
            merged: None,
        }
    }

    /// Set the variable `name`, and give back what it held.
    fn set(&mut self, name: String, v: Value) -> Option<Value> {
        self.forget(std::slice::from_ref(&name));
        self.vars.insert(name, v)
    }

    /// Unset the variable `name`, as a filter does once its condition ran:
    /// `set` forgot what was known of `name` before, and a condition grows
    /// no list.
    fn unset(&mut self, name: &str) {
        self.vars.remove(name);
    }

    /// Set what is at `path`, as `x.a.b = v` does: a doc is made where the
    /// path finds no value, or null, and a value of another kind is an error.
    fn set_at(&mut self, path: &[String], v: Value) -> Result<(), String> {
        let mut at = self.vars.get(&path[0]);
        for (i, key) in path.iter().enumerate().skip(1) {
            let kind = match at {
                None | Some(Value::Null) => break,
                Some(Value::Object(o)) => {
                    at = o.get(key);
                    continue;
                }
                Some(Value::String(_)) => "a text",
                Some(Value::Number(_)) => "a number",
                Some(Value::Bool(_)) => "a boolean",
                Some(Value::Array(_)) => "a list",
            };
            return Err(format!("{} is {kind}: {} cannot be set", path[..i].join("."), path.join(".")));
        }
        self.forget(path);
        let root = self.vars.entry(path[0].clone()).or_insert_with(|| Value::Object(Map::new()));
        set_path(root, &path[1..], v);
        Ok(())
    }

    /// Forget what is known of the lists that a write at `path` changes:
    /// the one at `path` and those in it, whose paths start with `path` and
    /// come together in order from it. A list that a write goes into is a
    /// doc after it (`set_path`), and is known again only once it is a list
    /// again, written at its own path or one before it.
    fn forget(&mut self, path: &[String]) {
        if self.grown.is_empty() {
            return;
        }
        use std::ops::Bound;
        let inside: Vec<Vec<String>> = self
            .grown
            .range::<[String], _>((Bound::Included(path), Bound::Unbounded))
            .map(|(known, _)| known)
            .take_while(|known| known.starts_with(path))
            .cloned()
            .collect();
        for known in inside {
            self.grown.remove(&known);
        }
    }
}

pub fn run(prog: &Program, event: &Value, engine: &mut Engine) -> Result<Ctx, String> {
    run_with(prog, event, Map::new(), engine)
}

/// [`run`], with variables of the run's own over the event's fields: an `api`
/// flow's path parameters and its `request` (ADR-0039).
pub fn run_with(prog: &Program, event: &Value, given: Map<String, Value>, engine: &mut Engine) -> Result<Ctx, String> {
    start(engine);
    let ran = run_on(prog, event, given, engine);
    engine.meter.release();
    ran
}

fn start(engine: &mut Engine) {
    engine.failure = None;
    engine.unfit = None;
    engine.asked_received = false;
    // each run has its budget, from its first copy of the event on
    engine.meter = crate::budget::Meter::start(crate::budget::STEPS);
    engine.started = engine.time.map(|_| std::time::Instant::now());
    crate::budget::not_crowded();
}

/// A run on the engine's meter as it stands.
#[inline]
fn run_on(prog: &Program, event: &Value, given: Map<String, Value>, engine: &mut Engine) -> Result<Ctx, String> {
    if let Some(model) = &prog.event {
        taken(prog, model, event, engine)?;
    }
    let mut ctx = ctx_of(prog, event, given);
    exec_block(&prog.stmts, &mut ctx, engine)?;
    Ok(ctx)
}

/// Refuses, before the first statement, what has not the shape that the flow
/// takes: a failure that no later delivery may change. A flow that reads
/// `unreadable` is given what is not JSON unchecked.
#[inline(never)]
fn taken(prog: &Program, model: &model::Model, event: &Value, engine: &mut Engine) -> Result<(), String> {
    if unreadable_event_shaped(event) && engine.not_json.unwrap_or(true) && prog.reads_var("unreadable") {
        return Ok(());
    }
    let (unfit, walked) = shape::check(model, event, engine.masked());
    engine.meter.walk(walked)?;
    let Some(unfit) = unfit else { return Ok(()) };
    let failure = crate::connectors::answer::Failure::unfit(format!("what came is not what this flow takes: {unfit}"));
    let error = failure.error.clone();
    engine.failure = Some(failure);
    engine.unfit = Some(Box::new(unfit));
    Err(error)
}

/// Refuses, before the first statement of a service, arguments that have not
/// the shape of its `EVENT`: a failure of the `invoke`, which a `catch` takes
/// and a later delivery may not meet, since what the flow passed may come from
/// a system that answers otherwise then.
#[inline(never)]
fn passed(name: &str, model: &model::Model, ctx: &Ctx, engine: &mut Engine) -> Result<(), String> {
    let (unfit, walked) = shape::check(model, ctx.vars.get("event").unwrap_or(&NULL), engine.masked());
    engine.meter.walk(walked)?;
    match unfit {
        None => Ok(()),
        Some(unfit) => Err(format!("invoke {name}: {unfit}")),
    }
}

/// Whether `event` is what the runtime makes of a message that is not JSON.
fn unreadable_event_shaped(event: &Value) -> bool {
    let Value::Object(event) = event else { return false };
    let only = |doc: &Map<String, Value>| doc.len() == 3 && ["error", "text", "base64"].iter().all(|k| doc.contains_key(*k));
    event.len() == 1 && matches!(event.get("unreadable"), Some(Value::Object(doc)) if only(doc))
}

/// What a run of `prog` starts from.
#[inline]
fn ctx_of(prog: &Program, event: &Value, given: Map<String, Value>) -> Ctx {
    let mut vars = Map::new();
    if let Value::Object(obj) = event {
        for (k, v) in obj {
            vars.insert(k.clone(), v.clone());
        }
    }
    vars.extend(given);
    vars.insert("event".into(), event.clone());
    let mut ctx = Ctx::new(vars);
    ctx.constants = prog.constants.clone();
    ctx.merged = prog.keeps_merged.then(Default::default);
    ctx
}

fn invoke(name: &str, args: &[(String, Expr)], ctx: &mut Ctx, engine: &mut Engine) -> Result<Value, String> {
    let mut arg_map = Map::new();
    for (k, e) in args {
        arg_map.insert(k.clone(), eval(e, ctx, engine)?);
    }
    if engine.calls == Calls::Shown {
        let open = args.iter().filter(|(k, e)| !crate::record::key_hides(k) && open_path(e));
        engine.open_args = open.map(|(k, _)| k.clone()).collect();
    }
    run_service(name, arg_map, engine, ctx)
}

fn run_service(name: &str, args: Map<String, Value>, engine: &mut Engine, caller: &mut Ctx) -> Result<Value, String> {
    if engine.depth >= INVOKE_DEPTH {
        return Err(format!("invoke depth exceeded at {name}"));
    }
    engine.in_time(name)?;
    let (pkg, svc) = engine.resolve(name)?;
    engine.depth += 1;
    let service = match engine.service(&pkg, &svc) {
        Ok(s) => s,
        Err(e) => {
            engine.depth -= 1;
            // a failure names the service as the flow does, as a call's does
            if let Some(failure) = engine.failure.as_mut() {
                failure.service = name.to_string();
            }
            return Err(e);
        }
    };
    // The steps that follow are this service's, until it returns.
    let saved_service = engine.steps.as_mut().map(|steps| {
        let version = service.version();
        steps.entered(&service.name, &version);
        let entered = steps.push(Step { service: Some(service.name.clone()), what: What::Enter(version) });
        (entered, engine.in_service.replace(service.name.clone()))
    });
    // A span for this invoke, under whatever is running it (ADR-0034).
    let span = engine.trace.as_mut().map(|t| {
        let hop = t.stack.last().expect("the hop is at the bottom").child();
        t.stack.push(hop.clone());
        (hop, crate::metrics::now_nanos())
    });
    let names = span.is_some().then(|| {
        (format!("{pkg}:{svc}"), engine.pkg_dir(&pkg).join("services").join(format!("{svc}.vjs")))
    });
    // The invoked service's own invokes resolve within ITS package.
    let saved_pkg = std::mem::replace(&mut engine.caller_pkg, pkg);
    let mut ctx = Ctx::new(Map::new());
    let result = match &service.answers {
        Some(declared) => {
            let hop = span.as_ref().map(|(hop, _)| hop);
            // What the flow passed comes back with the answer, as it does from
            // a service of code: a merge gives the flow its arguments too.
            engine.answer(name, &service.name, declared, &args, hop).map(|answer| {
                ctx.vars = args;
                ctx.vars.extend(answer);
            })
        }
        None => {
            ctx.vars = args.clone();
            ctx.vars.insert("event".into(), Value::Object(args));
            ctx.constants = service.constants.clone();
            ctx.merged = service.keeps_merged.then(Default::default);
            match &service.takes {
                Some(model) => passed(name, model, &ctx, engine),
                None => Ok(()),
            }
            .and_then(|()| exec_block(&service.stmts, &mut ctx, engine))
        }
    };
    let kept_ms = engine.kept_ms.take();
    engine.caller_pkg = saved_pkg;
    if let Some((entered, saved)) = saved_service {
        engine.in_service = saved;
        if let (Some(age_ms), Some(steps)) = (kept_ms, engine.steps.as_mut()) {
            steps.answered_kept(entered, age_ms);
        }
    }
    engine.depth -= 1;
    if let (Some((hop, start_nanos)), Some((service, file))) = (span, names) {
        let file = file.strip_prefix(&engine.project_root).unwrap_or(&file).display().to_string();
        // the stop of a preview goes up as an error, and is none
        let stopped = engine.stopped();
        let t = engine.trace.as_mut().expect("a span was opened, so the engine traces");
        t.stack.pop();
        t.done.push(InvokeSpan {
            hop,
            service,
            file,
            start_nanos,
            end_nanos: crate::metrics::now_nanos(),
            error: result.as_ref().err().filter(|_| !stopped).cloned(),
            kept_ms,
        });
    }
    if result.is_err() && engine.stopped() {
        hand_over(&mut ctx, caller);
    }
    result?;
    hand_over(&mut ctx, caller);
    ctx.vars.remove("event");
    let out = Value::Object(ctx.vars);
    // what a service gives back is a doc of its variables, a level deeper
    // than they are: a loop that invokes it on what it gave back would
    // nest without end
    engine.meter.nests(0, &out)?;
    Ok(out)
}

/// What a service sends and remembers is its caller's.
fn hand_over(ctx: &mut Ctx, caller: &mut Ctx) {
    let at = caller.emits.len();
    caller.options.extend(ctx.options.drain(..).map(|(i, o)| (at + i, o)));
    caller.emits.append(&mut ctx.emits);
    caller.marks.append(&mut ctx.marks);
}

fn exec_block(block: &Block, ctx: &mut Ctx, engine: &mut Engine) -> Result<(), String> {
    engine.meter.deeper()?;
    exec_statements(block, ctx, engine)
}

fn exec_statements(block: &Block, ctx: &mut Ctx, engine: &mut Engine) -> Result<(), String> {
    for (stmt, &line) in block.stmts.iter().zip(&block.lines) {
        let step = if line > 0 { engine.step(What::Line(line)) } else { None };
        // a statement is a step of the run's budget
        if let Err(e) = engine.meter.tick().and_then(|()| exec_stmt(stmt, line, step, ctx, engine)) {
            engine.failed_on(step, line);
            return Err(e);
        }
    }
    Ok(())
}

/// One statement, on `line`; `step` is its own, if the run records steps.
fn exec_stmt(stmt: &Stmt, line: u32, step: Option<u64>, ctx: &mut Ctx, engine: &mut Engine) -> Result<(), String> {
    match stmt {
        Stmt::Assign(path, e) => {
            let v = match e {
                Expr::Bin(BinOp::Add, l, r, at) => {
                    // the step and the level `eval` takes for `l + r`
                    engine.meter.tick()?;
                    engine.meter.deeper()?;
                    let held = read(l, ctx, engine)?;
                    let more = eval(r, ctx, engine)?;
                    // `x = x + more`: the list or the text grows where it is
                    match grow(path, &held, more, ctx, engine)? {
                        None => return Ok(()),
                        Some(more) => {
                            let held = held.value(&ctx.vars);
                            adds(&held, &more).map_err(|()| cannot(BinOp::Add, (l, &held), (r, &more), at))?;
                            add(held, more, &mut engine.meter)?
                        }
                    }
                }
                _ => eval(e, ctx, engine)?,
            };
            if path.len() == 1 {
                ctx.set(path[0].clone(), v);
            } else {
                // set at a path, it is as deep in the variable as the path
                engine.meter.nests(path.len() - 1, &v)?;
                ctx.set_at(path, v)?;
            }
        }
        Stmt::InvokeMerge(name, args) => {
            let out = invoke(name, args, ctx, engine)?;
            if let Value::Object(o) = out {
                if let Some(merged) = &mut ctx.merged {
                    merged.extend(o.keys().cloned());
                }
                for (k, v) in o {
                    // a constant of this file stays its own
                    if ctx.constants.binary_search(&k).is_err() {
                        ctx.set(k, v);
                    }
                }
            }
        }
        Stmt::If(arms, otherwise) => {
            let mut done = false;
            for (cond, _span, body) in arms {
                if read(cond, ctx, engine)?.is_true(&ctx.vars) {
                    exec_block(body, ctx, engine)?;
                    done = true;
                    break;
                }
            }
            if !done {
                if let Some(body) = otherwise {
                    exec_block(body, ctx, engine)?;
                }
            }
        }
        Stmt::For(var, iter, body, list) => match eval(iter, ctx, engine)? {
            Value::Array(items) => {
                for item in items {
                    ctx.set(var.clone(), item);
                    exec_block(body, ctx, engine)?;
                }
            }
            Value::Null => {}
            other => return Err(not_a_list("for", &format!("one {var} alone"), list, iter, &other)),
        },
        Stmt::Emit(subj, payload, options, named) => {
            engine.may("emit")?;
            let (s, p, options) = engine.while_writing("emit", |engine| {
                let s = match eval(subj, ctx, engine)? {
                    Value::String(s) => s,
                    other => return Err(format!("emit subject must be a string, got {}", told(Some(subj), &other))),
                };
                subject::own(subject::root(), &s).map_err(|e| format!("emit {e}"))?;
                let p = eval(payload, ctx, engine)?;
                if let Some(at) = named.as_ref().filter(|_| p.is_null()) {
                    let subject = crate::record::shown().text(&s, false);
                    return Err(at.say(format_args!("emit \"{subject}\": {} is null", at.code())));
                }
                // what the run emits is held, and sent as JSON, once it ends
                engine.meter.emit(&p)?;
                let options = match options {
                    Some(o) => emit_options(Some(o), eval(o, ctx, engine)?)?,
                    None => None,
                };
                Ok((s, p, options))
            })?;
            engine.mark(step, |line| What::Emit(line, s.clone()));
            if let Some(acting) = engine.acting.as_mut() {
                let options = options.as_ref().map(|o| (&o.key, &o.headers, &o.time));
                acting.went.part("emit", &[tape::piece(&s), tape::piece(&p), tape::piece(&options)]);
            }
            if let Some(options) = options {
                ctx.options.push((ctx.emits.len(), options));
            }
            ctx.emits.push((s, p));
        }
        Stmt::Try(body, name, handler) => {
            // what the statements of the try sent, remembered and answered
            // is dropped with their failure: a run's effects stay all or none
            let (emits, marks) = (ctx.emits.len(), ctx.marks.len());
            // a run answers once: an answer given before the try stays
            let answered = ctx.response.is_some();
            let first = engine.steps.as_ref().map(|steps| steps.count);
            if let Err(error) = exec_block(body, ctx, engine) {
                let failure = engine.caught(&error).ok_or(error)?;
                ctx.emits.truncate(emits);
                ctx.options.retain(|(i, _)| *i < emits);
                ctx.marks.truncate(marks);
                if !answered {
                    ctx.response = None;
                    ctx.reply = None;
                }
                if let (Some(first), Some(steps)) = (first, engine.steps.as_mut()) {
                    steps.dropped_since(first);
                }
                if let Some(name) = name {
                    ctx.set(name.clone(), failure);
                }
                exec_block(handler, ctx, engine)?;
            }
        }
        Stmt::Remember(key, window) => {
            engine.may("remember")?;
            engine.in_time("remember")?;
            let (key, window) = engine.while_writing("remember", |engine| {
                let key = eval(key, ctx, engine)?;
                let key = key_of(key, "remember", &mut engine.meter)?;
                let written = window;
                let window = match eval(window, ctx, engine)? {
                    Value::String(text) => window_of(&text)?,
                    other => return Err(format!("the window of remember is a duration, as \"7d\": got {}", told(Some(written), &other))),
                };
                Ok((key, window))
            })?;
            if let Some(acting) = engine.acting.as_mut() {
                acting.went.part("remember", &[tape::piece(&key), tape::piece(&window.as_secs())]);
            }
            ctx.marks.push((key, window));
        }
        Stmt::Respond(status, body, sent_as) => {
            // a service's `respond` answers no one: run_service drops it
            let answers = engine.depth == 0;
            if let Some((_, _, first)) = ctx.response.as_ref().filter(|_| answers) {
                return Err(format!("line {line}: {}", answered_already(*first)));
            }
            let st = eval(status, ctx, engine)?;
            let code = http_status(&st).ok_or_else(|| format!("line {line}: {}", no_status(&told(Some(status), &st))))?;
            let b = eval(body, ctx, engine)?;
            let reply = match sent_as {
                Some(sent_as) => {
                    let part = eval(&sent_as.part, ctx, engine)?;
                    let reply = reply_of(&part, &b, &mut engine.meter);
                    Some(reply.map_err(|why| format!("line {line}: respond: {why}"))?)
                }
                None => None,
            };
            // sent as JSON once the run ends
            engine.meter.json(&b)?;
            if answers {
                engine.mark(step, |line| What::Respond(line, code));
            }
            ctx.response = Some((code, b, line));
            ctx.reply = reply;
        }
    }
    Ok(())
}

/// The HTTP status a `respond` sets: a whole number from 200 to 599, or a
/// text that holds one. None for anything else.
fn http_status(status: &Value) -> Option<u16> {
    let n = status.as_f64().or_else(|| status.as_str()?.parse::<u16>().ok().map(f64::from))?;
    (n.fract() == 0.0 && (200.0..600.0).contains(&n)).then_some(n as u16)
}

fn no_status(status: &str) -> String {
    format!("respond: the status is {status}: it is a whole number from 200 to 599")
}

fn answered_already(first: u32) -> String {
    format!("this run has answered at line {first} already: put what follows under an else")
}

fn set_path(root: &mut Value, path: &[String], v: Value) {
    if !root.is_object() {
        *root = Value::Object(Map::new());
    }
    let obj = root.as_object_mut().unwrap();
    if path.len() == 1 {
        obj.insert(path[0].clone(), v);
    } else {
        let next = obj
            .entry(path[0].clone())
            .or_insert_with(|| Value::Object(Map::new()));
        set_path(next, &path[1..], v);
    }
}

/// An expression's value: a step of the run's budget, and a level of its
/// stack.
fn eval(e: &Expr, ctx: &mut Ctx, engine: &mut Engine) -> Result<Value, String> {
    engine.meter.tick()?;
    engine.meter.deeper()?;
    eval_here(e, ctx, engine)
}

fn eval_here(e: &Expr, ctx: &mut Ctx, engine: &mut Engine) -> Result<Value, String> {
    Ok(match e {
        Expr::Lit(v) => v.clone(),
        Expr::Var(name) => {
            engine.meter.charge(name.len());
            ctx.vars.get(name).cloned().unwrap_or(Value::Null)
        }
        Expr::FString(parts) => {
            let mut s = String::new();
            for p in parts {
                let part = match p {
                    FStringPart::Lit(l) => Read::Got(Value::String(l.clone())),
                    FStringPart::Expr(e) => read(e, ctx, engine)?,
                };
                let text = text_ref(part.get(&ctx.vars), &mut engine.meter)?;
                engine.meter.room(s.len() + text.len())?;
                s.push_str(&text);
            }
            Value::String(s)
        }
        // read as the flow loaded: a call takes it from its arguments
        Expr::Shaped(..) => Value::Null,
        Expr::Doc(fields) => {
            let mut m = Map::new();
            for (k, v) in fields {
                m.insert(k.clone(), eval(v, ctx, engine)?);
            }
            let doc = Value::Object(m);
            engine.meter.built(&doc)?;
            doc
        }
        Expr::Array(items) => {
            let list = Value::Array(
                items
                    .iter()
                    .map(|i| eval(i, ctx, engine))
                    .collect::<Result<Vec<_>, _>>()?,
            );
            engine.meter.built(&list)?;
            list
        }
        Expr::Invoke(name, args) => invoke(name, args, ctx, engine)?,
        Expr::Field(..) | Expr::Index(..) | Expr::Projection(_) => read_here(e, ctx, engine)?.value(&ctx.vars),
        Expr::Filter(base, cond, scope) => filtered(base, cond, scope, ctx, engine)?,
        Expr::Call(name, args, at) => {
            let reads = args.iter().map(|a| read(a, ctx, engine)).collect::<Result<Vec<_>, _>>()?;
            let vals: Vec<&Value> = reads.iter().map(|r| r.get(&ctx.vars)).collect();
            if name == "seen" {
                engine.in_time("seen")?;
                let key = key_of(vals.first().map_or(Value::Null, |v| Value::clone(v)), "seen()", &mut engine.meter)?;
                Value::Bool(engine.seen(&key)?)
            } else if name == "secret" {
                // resolve a secret at run time; never a literal, never exposed.
                // fail closed: a missing secret aborts the run.
                engine.in_time("secret")?;
                let reference = vals
                    .first()
                    .and_then(|v| v.as_str())
                    .ok_or("secret() needs a string reference, e.g. secret(\"slack/webhook\")")?;
                let value = engine.secrets.read(reference).map_err(|mut missing| {
                    // a visitor reads no name of a secret and no path of the host
                    if crate::public::on() {
                        missing.error = "a secret is not set".into();
                    }
                    if !missing.later {
                        return missing.error;
                    }
                    // a store that did not answer may answer the next
                    // delivery: a catch waits for the last (ADR-0039)
                    let failure = crate::connectors::answer::Failure::unanswered(missing.error);
                    let error = failure.error.clone();
                    engine.failure = Some(failure);
                    error
                })?;
                Value::String(value)
            } else if name == "received" {
                engine.asked_received = true;
                let came = engine.received.ok_or_else(|| at.say("there is no message here, so `received()` has nothing to give"))?;
                Value::String(times::write_instant(came).map_err(|why| at.say(why))?)
            } else if dated::NAMES.contains(&name.as_str()) {
                dated::charge(name, &vals, &mut engine.meter)?;
                dated::call(name, args, &vals).map_err(|why| at.say(why))?
            } else if charsets::NAMES.contains(&name.as_str()) {
                charsets::call(name, args, &vals, at, &mut engine.meter)?
            } else if patterns::NAMES.contains(&name.as_str()) {
                patterns::call(name, args, &vals, at, &mut engine.meter)?
            } else if digests::NAMES.contains(&name.as_str()) {
                digests::call(name, args, &vals, at, &mut engine.meter)?
            } else if name == "sort" {
                sorted::call(args, &vals, at, &mut engine.meter)?
            } else if name == "check" {
                shaped_as(args, &vals, at, engine)?
            } else if csv::NAMES.contains(&name.as_str()) {
                csv::call(name, args, &vals, at, &mut engine.meter)?
            } else if xml::NAMES.contains(&name.as_str()) {
                xml::call(name, args, &vals, at, &mut engine.meter)?
            } else {
                if let Some(why) = unfit(name, args, &vals) {
                    return Err(at.say(why));
                }
                builtin(name, &vals, &mut engine.meter)?
            }
        }
        Expr::Unary(op, e, at) => {
            let v = read(e, ctx, engine)?;
            let v = v.get(&ctx.vars);
            match op {
                UnOp::Not => Value::Bool(!truthy(v)),
                UnOp::Neg => match v {
                    Value::Number(n) => numbers::neg(n),
                    _ => return Err(not_negated(e, v, at)),
                },
            }
        }
        Expr::Bin(op, l, r, at) => {
            match op {
                BinOp::And => {
                    let lv = read(l, ctx, engine)?;
                    return Ok(if lv.is_true(&ctx.vars) { eval(r, ctx, engine)? } else { lv.value(&ctx.vars) });
                }
                BinOp::Or => {
                    let lv = read(l, ctx, engine)?;
                    return Ok(if lv.is_true(&ctx.vars) { lv.value(&ctx.vars) } else { eval(r, ctx, engine)? });
                }
                BinOp::Coalesce => {
                    let lv = read(l, ctx, engine)?;
                    return Ok(if lv.get(&ctx.vars).is_null() { eval(r, ctx, engine)? } else { lv.value(&ctx.vars) });
                }
                _ => {}
            }
            let left = read(l, ctx, engine)?;
            let right = read(r, ctx, engine)?;
            if let BinOp::Add = op {
                let (lv, rv) = (left.value(&ctx.vars), right.value(&ctx.vars));
                adds(&lv, &rv).map_err(|()| cannot(*op, (l, &lv), (r, &rv), at))?;
                return add(lv, rv, &mut engine.meter);
            }
            let (lv, rv) = (left.get(&ctx.vars), right.get(&ctx.vars));
            // what an operation walks where it is takes a step a KiB, as the
            // copy it no longer makes did
            let meter = &mut engine.meter;
            match op {
                BinOp::Eq | BinOp::Ne => {
                    let mut walked: usize = 0;
                    let same = equal(lv, rv, &mut walked);
                    meter.walk(walked)?;
                    Value::Bool(same == (*op == BinOp::Eq))
                }
                BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                    let ord = match (lv, rv) {
                        (Value::Number(a), Value::Number(b)) => numbers::order(a, b),
                        (Value::String(a), Value::String(b)) => {
                            meter.walk(a.len().min(b.len()))?;
                            Some(a.cmp(b))
                        }
                        _ => None,
                    };
                    let Some(ord) = ord else {
                        return Err(cannot(*op, (l, lv), (r, rv), at));
                    };
                    Value::Bool(match op {
                        BinOp::Lt => ord == std::cmp::Ordering::Less,
                        BinOp::Le => ord != std::cmp::Ordering::Greater,
                        BinOp::Gt => ord == std::cmp::Ordering::Greater,
                        _ => ord != std::cmp::Ordering::Less,
                    })
                }
                BinOp::In => match rv {
                    Value::Array(a) => {
                        let mut walked: usize = 0;
                        let found = a.iter().any(|item| {
                            walked = walked.saturating_add(SLOT);
                            equal(item, lv, &mut walked)
                        });
                        meter.walk(walked)?;
                        Value::Bool(found)
                    }
                    Value::String(s) => match lv {
                        Value::String(needle) => {
                            meter.walk(search_walk(s, needle))?;
                            Value::Bool(s.contains(needle.as_str()))
                        }
                        _ => Value::Bool(false),
                    },
                    Value::Object(o) => {
                        let k = match lv {
                            Value::String(k) => Cow::Borrowed(k),
                            Value::Number(n) => Cow::Owned(numbers::key(n)),
                            _ => return Ok(Value::Bool(false)),
                        };
                        meter.walk(lookup_walk(&k, o.len()))?;
                        Value::Bool(o.contains_key(k.as_str()))
                    }
                    _ => Value::Bool(false),
                },
                BinOp::Sub | BinOp::Mul | BinOp::Div => match (lv, rv) {
                    (Value::Number(a), Value::Number(b)) if !(matches!(op, BinOp::Div) && b.as_f64() == Some(0.0)) => {
                        numbers::compute(op, a, b)
                    }
                    _ => return Err(cannot(*op, (l, lv), (r, rv), at)),
                },
                _ => unreachable!(),
            }
        }
    })
}

/// The items of the list `base` that `cond` keeps.
#[inline(never)]
fn filtered(base: &Expr, cond: &Expr, scope: &Scope, ctx: &mut Ctx, engine: &mut Engine) -> Result<Value, String> {
    let mut items = match eval(base, ctx, engine)? {
        Value::Array(items) => items,
        Value::Null => return Ok(Value::Array(vec![])),
        other => return Err(not_a_list("filter", "one alone", &scope.list, base, &other)),
    };
    if holds_lists(&items, &mut engine.meter)? {
        items = one_level_in(&items);
    }
    let whose = scope.whose.get_or_init(Default::default);
    let names = names_of_run(whose, &items, &scope.whole, ctx)?;
    // the items' names read null where an item has none: the run's variables
    // of those names wait aside, once for the whole list
    let aside: Vec<(&String, Option<Value>)> = names.iter().map(|name| (name, ctx.set(name.clone(), Value::Null))).collect();
    let out = kept(items, cond, &names, &whose.nested, ctx, engine);
    // they come back, also when the condition failed: a catch runs with them
    for (name, value) in aside {
        match value {
            Some(value) => {
                if let Some(place) = ctx.vars.get_mut(name) {
                    *place = value;
                }
            }
            None => ctx.unset(name),
        }
    }
    out.map(Value::Array)
}

/// The names that are the items' in this run of a filter, `items` being its
/// list and `at` where it is written.
fn names_of_run<'w>(whose: &'w Whose, items: &[Value], at: &At, ctx: &Ctx) -> Result<std::borrow::Cow<'w, [String]>, String> {
    let mut names = std::borrow::Cow::Borrowed(&whose.items[..]);
    if items.is_empty() {
        return Ok(names);
    }
    let listed = |name: &str| items.iter().any(|item| item.get(name).is_some());
    let may_read = |name: &str, written: &Written| items.iter().any(|item| item.get(name).is_some_and(|field| written.may_read(field)));
    let merged = |name: &str| ctx.merged.as_ref().is_some_and(|merged| merged.contains(name));
    // what an `invoke` merged and no item has is the flow's, before any other
    // name is looked at
    for Looked { name, look, .. } in &whose.looked {
        match look {
            Look::Merged(written) if merged(name) && !may_read(name, written) => names.to_mut().retain(|n| n != name),
            _ => {}
        }
    }
    for Looked { name, look, mates } in &whose.looked {
        // one of the items' names is compared with it
        let beside = mates.iter().any(|mate| names.contains(mate));
        match look {
            Look::Merged(written) => {
                if beside && merged(name) && names.contains(name) {
                    return Err(taken_twice(name, written.first_field(), at));
                }
            }
            Look::Flows(written) => {
                if may_read(name, written) {
                    if beside {
                        return Err(taken_twice(name, written.first_field(), at));
                    }
                    names.to_mut().push(name.clone());
                }
            }
            Look::Lacked => {
                let run_has = ctx.vars.get(name).is_some_and(|value| !value.is_null());
                if run_has && names.contains(name) && !listed(name) {
                    return Err(no_item_has(name, at, &ctx.vars));
                }
            }
        }
    }
    Ok(names)
}

/// A name of the flow that the items have too, compared with one of theirs.
#[cold]
#[inline(never)]
fn taken_twice(name: &str, after: Option<&str>, at: &At) -> String {
    let write = if is_run_name(name) || !is_upper_name(name) {
        let after = after.map_or("[…]".to_string(), |field| format!(".{field}"));
        let short = name.chars().next().unwrap_or('x');
        format!("for the flow's write {short} = {name} before the filter, then {short}{after}")
    } else {
        format!("give the flow's {name} another name")
    };
    at.error(format_args!("{name} is a field of the items too; {write}"))
}

/// An item's name that no item has and that the run has: what to write.
#[cold]
#[inline(never)]
fn no_item_has(name: &str, at: &At, vars: &Map<String, Value>) -> String {
    let value = vars.get(name);
    let given = |root: &str| vars.get(root).and_then(|v| v.get(name)) == value;
    let params = vars.get("request").and_then(|r| r.get("params")).and_then(|p| p.get(name));
    let write = if given("event") {
        format!("event.{name} for the event's")
    } else if params == value {
        format!("request.params.{name} for the path's")
    } else {
        format!("a path from a name the flow sets, as line.{name}, for the flow's")
    };
    at.error(format_args!(
        "{name} is the item's field in a filter, and no item has one: write {write}, or ({name} ?? null) where an \
         item may lack it"
    ))
}

/// The items that `cond` keeps, `names` being their fields that it reads.
fn kept(
    items: Vec<Value>,
    cond: &Expr,
    names: &[String],
    nested: &[String],
    ctx: &mut Ctx,
    engine: &mut Engine,
) -> Result<Vec<Value>, String> {
    let mut out = Vec::new();
    for mut item in items {
        // the item's fields are its variables while its condition runs: moved
        // there, and back
        swap_fields(&mut item, names, &mut ctx.vars);
        let shown = if nested.is_empty() { Vec::new() } else { show(&mut item, nested, names, ctx) };
        // read while the item's fields are there
        let keep = read(cond, ctx, engine).map(|keep| keep.is_true(&ctx.vars));
        for (name, old) in shown {
            if let (Some(field), Some(value)) = (item.get_mut(name), ctx.vars.remove(name)) {
                *field = value;
            }
            if let Some(old) = old {
                ctx.vars.insert(name.clone(), old);
            }
        }
        swap_fields(&mut item, names, &mut ctx.vars);
        if keep? {
            out.push(item);
        }
    }
    Ok(out)
}

/// Each field of `item` that `names` has changes places with the variable of
/// its name.
fn swap_fields(item: &mut Value, names: &[String], vars: &mut Map<String, Value>) {
    if let Value::Object(item) = item {
        for name in names {
            if let (Some(field), Some(var)) = (item.get_mut(name), vars.get_mut(name)) {
                std::mem::swap(field, var);
            }
        }
    }
}

/// The fields of `item` that the filters in its condition read, set as
/// variables, but for those that `moved` names: each name with what its
/// variable held.
fn show<'n>(item: &mut Value, nested: &'n [String], moved: &[String], ctx: &mut Ctx) -> Vec<(&'n String, Option<Value>)> {
    let set = |name: &'n String| {
        let field = item.get_mut(name.as_str())?.take();
        Some((name, ctx.set(name.clone(), field)))
    };
    nested.iter().filter(|name| !moved.contains(name)).filter_map(set).collect()
}

/// Why `value`, which `list` writes, is no list to go through.
#[cold]
#[inline(never)]
fn not_a_list(what: &str, alone: &str, list: &At, expr: &Expr, value: &Value) -> String {
    let code = list.code();
    let value = told(Some(expr), value);
    list.say(format_args!("{what}: {code} is {value}, not a list ({alone}: [{code}])"))
}

#[cold]
fn not_negated(e: &Expr, v: &Value, at: &At) -> String {
    at.error(format_args!("cannot negate {}", told(Some(e), v)))
}

/// The error of an operation on values it cannot take.
#[cold]
#[inline(never)]
fn cannot(op: BinOp, (le, l): (&Expr, &Value), (re, r): (&Expr, &Value), at: &At) -> String {
    let (l, r) = (told(Some(le), l), told(Some(re), r));
    at.error(match op {
        BinOp::Add => format!("cannot add {r} to {l}"),
        BinOp::Sub => format!("cannot subtract {r} from {l}"),
        BinOp::Mul => format!("cannot multiply {l} by {r}"),
        BinOp::Div => format!("cannot divide {l} by {r}"),
        _ => format!("cannot compare {l} with {r}"),
    })
}

/// Whether `l + r` is something: two numbers, two lists, or a text with
/// anything.
fn adds(l: &Value, r: &Value) -> Result<(), ()> {
    match (l, r) {
        (Value::Number(_), Value::Number(_)) | (Value::Array(_), Value::Array(_)) => Ok(()),
        (Value::String(_), _) | (_, Value::String(_)) => Ok(()),
        _ => Err(()),
    }
}

/// Why a function cannot take what it is given.
fn unfit(name: &str, args: &[Expr], values: &[&Value]) -> Option<String> {
    let text = |v: &Value| v.is_null() || v.is_string();
    let (at, wanted) = values.iter().enumerate().find_map(|(i, v)| {
        let (fits, wanted) = match name {
            "upper" | "lower" | "trim" | "replace" | "split" | "matches" | "capture" | "rewrite" | "uuid" => (text(v), "a text"),
            // the last argument of the others is a document
            "hash" if i < 2 => (text(v), "a text"),
            "hmac" if i < 3 => (text(v), "a text"),
            "sort" if i == 0 => (v.is_null() || v.is_array(), "a list"),
            "sort" => (text(v), "a text"),
            "join" if i == 0 => (v.is_null() || v.is_array(), "a list"),
            "join" => (text(v), "a text"),
            "len" => (!(v.is_number() || v.is_boolean()), "a text, a list or a document"),
            "num" => (!(v.is_array() || v.is_object()), "a number or a text"),
            "round" | "abs" => (v.is_number(), "a number"),
            _ => (true, ""),
        };
        (!fits).then_some((i, wanted))
    })?;
    let value = values[at];
    let told = told(args.get(at), value);
    // a number that is not told goes by its name
    let told = match value {
        Value::Number(_) if args.get(at).is_some_and(hides) => args.get(at).and_then(render_atom).unwrap_or_else(|| "it".to_string()),
        _ => told,
    };
    Some(match value {
        Value::Number(_) | Value::Bool(_) => {
            let kind = if value.is_number() { "number" } else { "boolean" };
            let hint = if wanted == "a text" { ": str(…) makes one" } else { "" };
            format!("{name}: {told} is a {kind}, not {wanted}{hint}")
        }
        _ => format!("{name}: {told} is not {wanted}"),
    })
}

/// What an expression reads: a variable, and the keys and places that lead
/// to the value read in it, or the value the expression gave. A variable is
/// read where it is, and only the value read is copied, when it is kept
/// (F3): a field of the event read in a loop copies the field, not the
/// event. An expression leaves the run's variables as it found them (a
/// filter puts back those it hid), so that a place read stays the value it
/// was while the expression that read it ends.
enum Read {
    At(String, Vec<Seg>),
    Got(Value),
}

/// A step into a value: a doc's key, or a list's place.
enum Seg {
    Key(String),
    Item(usize),
}

static NULL: Value = Value::Null;

impl Read {
    /// What is read, where it is: null where nothing is.
    fn get<'v>(&'v self, vars: &'v Map<String, Value>) -> &'v Value {
        match self {
            Read::At(name, path) => at(vars, name, path).unwrap_or(&NULL),
            Read::Got(v) => v,
        }
    }

    /// What is read, to keep: the value read is copied, and nothing around it.
    fn value(self, vars: &Map<String, Value>) -> Value {
        match self {
            Read::At(name, path) => at(vars, &name, &path).cloned().unwrap_or(Value::Null),
            Read::Got(v) => v,
        }
    }

    fn is_true(&self, vars: &Map<String, Value>) -> bool {
        truthy(self.get(vars))
    }
}

/// The value at `path` in the variable `name`, as [`at`] gives it, adding to
/// `walked` what the search for each key walks ([`lookup_walk`]).
fn at_walked<'v>(vars: &'v Map<String, Value>, name: &str, path: &[Seg], walked: &mut usize) -> Option<&'v Value> {
    path.iter().try_fold(vars.get(name)?, |v, seg| match (seg, v) {
        (Seg::Key(k), Value::Object(o)) => {
            *walked = walked.saturating_add(lookup_walk(k, o.len()));
            o.get(k)
        }
        (Seg::Item(i), Value::Array(a)) => a.get(*i),
        _ => None,
    })
}

/// The value at `path` in the variable `name`, if there is one.
fn at<'v>(vars: &'v Map<String, Value>, name: &str, path: &[Seg]) -> Option<&'v Value> {
    path.iter().try_fold(vars.get(name)?, |v, seg| match (seg, v) {
        (Seg::Key(k), Value::Object(o)) => o.get(k),
        (Seg::Item(i), Value::Array(a)) => a.get(*i),
        // a path goes through docs and lists only, as `read` makes it
        _ => None,
    })
}

/// The value at `path`, a variable and the keys of the docs in it, to
/// change where it is, if there is one.
fn at_mut<'v>(vars: &'v mut Map<String, Value>, path: &[String]) -> Option<&'v mut Value> {
    path[1..].iter().try_fold(vars.get_mut(&path[0])?, |v, k| v.as_object_mut()?.get_mut(k))
}

/// What `e` reads, a step of the run's budget and a level of its stack as
/// `eval` counts it.
fn read(e: &Expr, ctx: &mut Ctx, engine: &mut Engine) -> Result<Read, String> {
    engine.meter.tick()?;
    engine.meter.deeper()?;
    read_here(e, ctx, engine)
}

fn read_here(e: &Expr, ctx: &mut Ctx, engine: &mut Engine) -> Result<Read, String> {
    Ok(match e {
        Expr::Var(name) => {
            engine.meter.charge(name.len());
            Read::At(name.clone(), Vec::new())
        }
        Expr::Projection(base) => {
            let b = read(base, ctx, engine)?;
            match b.get(&ctx.vars) {
                Value::Array(items) if holds_lists(items, &mut engine.meter)? => {
                    let list = Value::Array(one_level_in(items));
                    engine.meter.built(&list)?;
                    Read::Got(list)
                }
                _ => b,
            }
        }
        Expr::Field(base, f, safe) => match read(base, ctx, engine)? {
            Read::At(name, mut path) => match walk_to(&name, &path, ctx, engine)? {
                Some(Value::Object(_)) => {
                    path.push(Seg::Key(f.clone()));
                    Read::At(name, path)
                }
                // the field of each item, a list as long
                Some(Value::Array(items)) => {
                    engine.meter.walk(items.len().saturating_mul(f.len()))?;
                    Read::Got(Value::Array(items.iter().map(|it| it.get(f).cloned().unwrap_or(Value::Null)).collect()))
                }
                Some(Value::Null) | None => Read::Got(Value::Null),
                Some(_) if *safe => Read::Got(Value::Null),
                Some(other) => return Err(format!("cannot read field {f:?} of {}", told(Some(base), other))),
            },
            Read::Got(b) => Read::Got(match b {
                Value::Object(mut o) => o.remove(f).unwrap_or(Value::Null),
                Value::Array(items) => {
                    engine.meter.walk(items.len().saturating_mul(f.len()))?;
                    let fields = items.into_iter().map(|it| match it {
                        Value::Object(mut o) => o.remove(f).unwrap_or(Value::Null),
                        _ => Value::Null,
                    });
                    Value::Array(fields.collect())
                }
                Value::Null => Value::Null,
                _ if *safe => Value::Null,
                other => return Err(format!("cannot read field {f:?} of {}", told(Some(base), &other))),
            }),
        },
        Expr::Index(base, key, written) => {
            let b = read(base, ctx, engine)?;
            let k = eval(key, ctx, engine)?;
            match b {
                Read::At(name, mut path) => {
                    let seg = match walk_to(&name, &path, ctx, engine)? {
                        Some(Value::Array(_)) => Some(Seg::Item(place(key, &k, written)?)),
                        found => field_key(key, &k)?.filter(|_| matches!(found, Some(Value::Object(_)))).map(Seg::Key),
                    };
                    match seg {
                        Some(seg) => {
                            path.push(seg);
                            Read::At(name, path)
                        }
                        None => Read::Got(Value::Null),
                    }
                }
                Read::Got(Value::Array(mut a)) => {
                    let i = place(key, &k, written)?;
                    Read::Got(if i < a.len() { a.swap_remove(i) } else { Value::Null })
                }
                Read::Got(b) => Read::Got(match (field_key(key, &k)?, b) {
                    (Some(k), Value::Object(mut o)) => o.remove(&k).unwrap_or(Value::Null),
                    _ => Value::Null,
                }),
            }
        }
        _ => Read::Got(eval_here(e, ctx, engine)?),
    })
}

/// The place in a list that the key `value` names: a whole number. A place
/// before the first is past every list.
fn place(key: &Expr, value: &Value, written: &Keyed) -> Result<usize, String> {
    if let Some(n) = match value {
        Value::Number(n) => numbers::whole(n),
        _ => None,
    } {
        return Ok(usize::try_from(n).unwrap_or(usize::MAX));
    }
    Err(no_place(key, value, written))
}

#[cold]
#[inline(never)]
fn no_place(key: &Expr, value: &Value, written: &Keyed) -> String {
    let (whole, name) = (written.whole.code(), written.key.code());
    // a literal says itself in the code
    if let Expr::Lit(_) = key {
        return written.whole.say(format_args!("{whole}: a list takes a whole number or a condition"));
    }
    let example = match (key, whole.strip_suffix(&format!("[{name}]"))) {
        (Expr::Var(_), Some(list)) => format!(" ({list}[{name} == true])"),
        _ => String::new(),
    };
    let value = told(Some(key), value);
    written.whole.say(format_args!("{whole}: {name} is {value}, and a list takes a whole number or a condition{example}"))
}

/// The key of a document that `value` names: none for null, which no
/// document holds.
fn field_key(key: &Expr, value: &Value) -> Result<Option<String>, String> {
    Ok(match value {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(numbers::key(n)),
        other => return Err(format!("an index is a number or a text, this one is {}; to filter, write a comparison", told(Some(key), other))),
    })
}

fn holds_lists(items: &[Value], meter: &mut crate::budget::Meter) -> Result<bool, String> {
    meter.walk(items.len().saturating_mul(SLOT))?;
    Ok(items.iter().any(Value::is_array))
}

/// What `[]` and a filter read in a list of lists: the items of each item that
/// is a list, and each other item as it is.
fn one_level_in(items: &[Value]) -> Vec<Value> {
    items.iter().flat_map(|item| item.as_array().map_or(std::slice::from_ref(item), Vec::as_slice)).cloned().collect()
}

/// The value at `path` in the variable `name`, where a read finds it: each
/// read of a path walks its keys from the variable on, and takes a step for
/// each KiB of them.
fn walk_to<'v>(name: &str, path: &[Seg], ctx: &'v Ctx, engine: &mut Engine) -> Result<Option<&'v Value>, String> {
    let mut walked = 0;
    let found = at_walked(&ctx.vars, name, path, &mut walked);
    engine.meter.walk(walked)?;
    Ok(found)
}

/// `path = l + more`, where `l` reads `path` itself: a list there takes the
/// items of the list `more` at its end, or a text there takes `more` as
/// text, where it is and with nothing copied, as the variable is the only
/// one to hold it (F3). The bounds are those of `l + more` set at `path`. A
/// list that grew so is known by what it takes, so that only `more` is
/// measured the next time. Gives `more` back when `path` holds neither.
fn grow(path: &[String], l: &Read, more: Value, ctx: &mut Ctx, engine: &mut Engine) -> Result<Option<Value>, String> {
    let Read::At(name, segs) = l else { return Ok(Some(more)) };
    let here = *name == path[0]
        && segs.len() + 1 == path.len()
        && segs.iter().zip(&path[1..]).all(|(seg, key)| matches!(seg, Seg::Key(k) if k == key));
    if !here {
        return Ok(Some(more));
    }
    let Some(place) = at_mut(&mut ctx.vars, path) else { return Ok(Some(more)) };
    let levels = path.len() - 1;
    match place {
        Value::String(text) => {
            let more = text_of(more, &mut engine.meter)?;
            engine.meter.room(text.len() + more.len())?;
            engine.meter.nested(levels)?;
            text.push_str(&more);
        }
        Value::Array(_) if more.is_array() => {
            use crate::budget::{end_to_end, measure, VALUE};
            let measured = match ctx.grown.get(path) {
                Some(&known) => known,
                None => {
                    // nothing is known of it: the run walks it whole
                    let walked = measure(place, VALUE);
                    engine.meter.walk(walked.0)?;
                    walked
                }
            };
            // the tests check what is known against the list itself
            #[cfg(test)]
            if place.as_array().is_some_and(|list| list.len() <= 1000) {
                assert_eq!(measured, measure(place, VALUE), "what is known of the list at {path:?}");
            }
            let (bytes, depth) = end_to_end(measured, &more, VALUE);
            engine.meter.within(bytes, depth)?;
            engine.meter.nested(levels + depth)?;
            if let (Value::Array(list), Value::Array(more)) = (place, more) {
                list.extend(more);
            }
            match ctx.grown.get_mut(path) {
                Some(known) => *known = (bytes, depth),
                None => _ = ctx.grown.insert(path.to_vec(), (bytes, depth)),
            }
        }
        _ => return Ok(Some(more)),
    }
    Ok(None)
}

/// The place a value takes in a list or a doc.
const SLOT: usize = std::mem::size_of::<Value>();

/// `a == b` as the language reads it: two numbers are equal by their value.
pub(crate) fn same(a: &Value, b: &Value) -> bool {
    equal(a, b, &mut 0)
}

/// `a == b`, as `Value`'s `==` gives it, adding to `walked` the bytes it
/// walks: the place of each item and each field it visits in a list or a
/// doc, the field's key, and each text it compares byte for byte.
fn equal(a: &Value, b: &Value, walked: &mut usize) -> bool {
    match (a, b) {
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len()
                && x.iter().zip(y).all(|(x, y)| {
                    *walked = walked.saturating_add(SLOT);
                    equal(x, y, walked)
                })
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter().zip(y).all(|((kx, vx), (ky, vy))| {
                    *walked = walked.saturating_add(SLOT + kx.len().min(ky.len()));
                    kx == ky && equal(vx, vy, walked)
                })
        }
        (Value::String(x), Value::String(y)) => {
            // texts of two lengths differ without a look at their bytes
            if x.len() == y.len() {
                *walked = walked.saturating_add(x.len());
            }
            x == y
        }
        (Value::Number(x), Value::Number(y)) => numbers::order(x, y) == Some(std::cmp::Ordering::Equal),
        _ => a == b,
    }
}

/// What a search for the key `k` among the `n` fields of a doc walks: the
/// key, compared with about one field for each time `n` halves.
fn lookup_walk(k: &str, n: usize) -> usize {
    k.len().saturating_mul(1 + n.saturating_add(1).ilog2() as usize)
}

/// What a search for `needle` in `text` walks, as a step's KiB count it: the
/// two-way search of std reads the needle some times over before it starts,
/// and goes back over the text where the needle repeats itself (`x…xy` in
/// `x…x`). Measured in release: 2.3 ns a byte of the text and 4.2 ns a byte
/// of the needle at worst, where an operation that walks takes about 0.5 ns
/// a byte at its KiB a step.
pub(crate) fn search_walk(text: &str, needle: &str) -> usize {
    text.len().saturating_mul(4).saturating_add(needle.len().saturating_mul(8))
}

/// A text without the spaces around it. Each character taken off is read
/// and tested on its own, `TRIMMED` times what a walk takes a byte:
/// measured in release, 1.6 ns a byte of spaces.
fn trimmed<'s>(s: &'s str, meter: &mut crate::budget::Meter) -> Result<&'s str, String> {
    const TRIMMED: usize = 4;
    let kept = s.trim();
    meter.walk(s.len().saturating_add((s.len() - kept.len()).saturating_mul(TRIMMED)))?;
    Ok(kept)
}

/// What changing the case of a character past ASCII walks: it goes through
/// the tables of Unicode, and a final sigma looks around it. Measured in
/// release: 30 ns for `ı`, 70 ns for `Σ`, against 0.6 ns a byte of ASCII.
const CASED: usize = 256;

/// An ASCII text whose letters from `first` on, `a` or `A`, are in the other
/// case. Eight bytes at a time: a program that is built for its size has no
/// vector instructions for a loop over bytes, which takes four times as long.
fn in_the_other_case(text: &str, first: u8) -> String {
    const EACH: u64 = u64::from_ne_bytes([1; 8]);
    let mut bytes = text.as_bytes().to_vec();
    let (eights, rest) = bytes.as_chunks_mut::<8>();
    for eight in eights {
        // the high bit of a byte of ASCII is free: it says, of each sum, that
        // the byte is `first` or more, or that it is past the last letter
        let all = u64::from_ne_bytes(*eight);
        let from = all + EACH * u64::from(0x80 - first);
        let past = all + EACH * u64::from(0x80 - 26 - first);
        let letters = from & !past & (EACH << 7);
        *eight = (all ^ (letters >> 2)).to_ne_bytes();
    }
    for byte in rest {
        if (first..first + 26).contains(byte) {
            *byte ^= 0x20;
        }
    }
    String::from_utf8(bytes).expect("ASCII in either case")
}

/// `l + r`: numbers add up, lists go end to end, and anything else is put
/// together as text.
fn add(l: Value, r: Value, meter: &mut crate::budget::Meter) -> Result<Value, String> {
    Ok(match (l, r) {
        (Value::Number(a), Value::Number(b)) => numbers::compute(&BinOp::Add, &a, &b),
        (Value::Array(mut a), Value::Array(b)) => {
            // array concatenation: how lists are built in a loop
            a.extend(b);
            let list = Value::Array(a);
            meter.built(&list)?;
            list
        }
        (l, r) => {
            let mut text = text_of(l, meter)?;
            let more = text_of(r, meter)?;
            meter.room(text.len() + more.len())?;
            text.push_str(&more);
            Value::String(text)
        }
    })
}

/// A value as text, as `text_of` gives it, read where it is: a text is
/// not copied.
fn text_ref<'v>(v: &'v Value, meter: &mut crate::budget::Meter) -> Result<std::borrow::Cow<'v, str>, String> {
    Ok(match v {
        Value::Null => Cow::Borrowed(""),
        Value::String(s) => Cow::Borrowed(s),
        other => Cow::Owned(meter.json_text(other)?),
    })
}

/// `check(value, MODEL)`: the value as it is when it has the shape, else the
/// failure that says why not, which a `catch` takes.
fn shaped_as(args: &[Expr], values: &[&Value], at: &At, engine: &mut Engine) -> Result<Value, String> {
    let Some(Expr::Shaped(shape, _)) = args.get(1) else { return Err(at.say(texts::WRITTEN)) };
    let Some(texts::Shaped::Check(model)) = shape.get() else { return Err(at.say(texts::WRITTEN)) };
    let value = values.first().copied().unwrap_or(&NULL);
    let (unfit, walked) = shape::check(model, value, engine.masked());
    engine.meter.walk(walked)?;
    match unfit {
        None => Ok(value.clone()),
        Some(unfit) => Err(at.say(format_args!("check: {unfit}"))),
    }
}

/// The arguments each function takes: its name, the fewest, the most. `seen`,
/// `secret`, `received` and `sort` are read in `eval`, those of `dated::NAMES`, of
/// `charsets::NAMES`, of `patterns::NAMES`, of `digests::NAMES`, of
/// `csv::NAMES` and of `xml::NAMES` there, the others in `builtin`.
const ARITY: [(&str, usize, usize); 36] = [
    ("upper", 1, 1),
    ("lower", 1, 1),
    ("trim", 1, 1),
    ("len", 1, 1),
    ("str", 1, 1),
    ("num", 1, 1),
    ("split", 2, 2),
    ("join", 2, 2),
    ("replace", 3, 3),
    ("round", 1, 2),
    ("abs", 1, 1),
    ("base64", 1, 1),
    ("decode", 2, 2),
    ("encode", 2, 2),
    ("seen", 1, 1),
    ("secret", 1, 1),
    ("time", 1, 3),
    ("day", 1, 2),
    ("format", 2, 3),
    ("later", 2, 2),
    ("earlier", 2, 2),
    ("between", 3, 3),
    ("slice", 2, 3),
    ("received", 0, 0),
    ("read_csv", 1, 3),
    ("write_csv", 2, 3),
    ("read_xml", 2, 2),
    ("write_xml", 2, 2),
    ("check", 2, 2),
    ("matches", 2, 2),
    ("capture", 2, 2),
    ("rewrite", 3, 3),
    ("hash", 2, 3),
    ("hmac", 3, 4),
    ("uuid", 1, 1),
    ("sort", 1, 3),
];

/// Why a call of `name` with `given` arguments does not load.
fn arity_refusal(name: &str, given: usize) -> Option<String> {
    let Some(&(_, least, most)) = ARITY.iter().find(|(known, ..)| *known == name) else {
        let instead = dated::instead_of(name).map(|what| format!(": {what}")).unwrap_or_default();
        return Some(format!("there is no function `{name}`{instead}"));
    };
    let takes = match (least, most) {
        _ if (least..=most).contains(&given) => return None,
        (0, 0) => "no argument".to_string(),
        (1, 1) => "1 argument".to_string(),
        _ if least == most => format!("{most} arguments"),
        _ if most == least + 1 => format!("{least} or {most} arguments"),
        _ => format!("{least} to {most} arguments"),
    };
    Some(format!("`{name}` takes {takes}, and has {given}"))
}

/// A function of the language, on its arguments where they are. What it
/// builds is checked against the budget of one value before it is built,
/// from what it is given (`budget::VALUE`).
fn builtin(name: &str, args: &[&Value], meter: &mut crate::budget::Meter) -> Result<Value, String> {
    let arg = |i: usize| args.get(i).copied().unwrap_or(&NULL);
    Ok(match name {
        "upper" | "lower" => match arg(0) {
            Value::Null => Value::Null,
            v => {
                let text = text_ref(v, meter)?;
                // ASCII changes case in place; each character past it walks
                // `CASED` bytes
                let wide = if text.is_ascii() { 0 } else { text.chars().filter(|c| !c.is_ascii()).count() };
                meter.walk(text.len().saturating_add(wide.saturating_mul(CASED)))?;
                // a character may change its length as its case changes, to
                // three times at most: a text that may then pass a value is
                // sized before it is made, which walks it once more
                let size: usize = if wide == 0 || text.len().saturating_mul(3) <= crate::budget::VALUE {
                    text.len()
                } else {
                    meter.walk(text.len().saturating_add(wide.saturating_mul(CASED)))?;
                    if name == "upper" {
                        text.chars().map(|c| c.to_uppercase().map(char::len_utf8).sum::<usize>()).sum()
                    } else {
                        text.chars().map(|c| c.to_lowercase().map(char::len_utf8).sum::<usize>()).sum()
                    }
                };
                meter.room(size)?;
                Value::String(match (name, wide) {
                    ("upper", 0) => in_the_other_case(&text, b'a'),
                    (_, 0) => in_the_other_case(&text, b'A'),
                    ("upper", _) => text.to_uppercase(),
                    _ => text.to_lowercase(),
                })
            }
        },
        "trim" => match arg(0) {
            Value::String(s) => Value::String(trimmed(s, meter)?.to_string()),
            v => v.clone(),
        },
        "len" => match arg(0) {
            Value::String(s) => {
                meter.walk(s.len())?;
                num(s.chars().count() as f64)
            }
            Value::Array(a) => num(a.len() as f64),
            Value::Object(o) => num(o.len() as f64),
            _ => num(0.0),
        },
        "str" => match arg(0) {
            // a text: a missing value is nothing in it, as in an f-string
            Value::Null => Value::String(String::new()),
            v => Value::String(text_ref(v, meter)?.into_owned()),
        },
        "num" => match arg(0) {
            Value::Number(n) => Value::Number(n.clone()),
            Value::String(s) => {
                numbers::of_text(trimmed(s, meter)?)
            }
            Value::Bool(b) => num(if *b { 1.0 } else { 0.0 }),
            _ => Value::Null,
        },
        "split" => match (arg(0), arg(1)) {
            (Value::String(s), Value::String(sep)) => {
                // the text is searched to count its pieces, and again to cut
                // them, which may copy nothing
                meter.walk(search_walk(s, sep).saturating_mul(2))?;
                // an empty separator cuts before and after each character
                let pieces = if sep.is_empty() { s.chars().count() + 2 } else { s.matches(sep.as_str()).count() + 1 };
                meter.room(pieces.saturating_mul(SLOT).saturating_add(s.len()))?;
                Value::Array(s.split(sep.as_str()).map(|p| Value::String(p.to_string())).collect())
            }
            _ => Value::Null,
        },
        "join" => match (arg(0), arg(1)) {
            (Value::Array(a), Value::String(sep)) => {
                // a list of empty texts is walked with nothing to copy
                meter.walk(a.len().saturating_mul(SLOT))?;
                let mut out = String::new();
                for (i, item) in a.iter().enumerate() {
                    let text = text_ref(item, meter)?;
                    let between = if i > 0 { sep.as_str() } else { "" };
                    meter.room(out.len() + between.len() + text.len())?;
                    out.push_str(between);
                    out.push_str(&text);
                }
                Value::String(out)
            }
            _ => Value::Null,
        },
        "replace" => match (arg(0), arg(1), arg(2)) {
            (Value::String(s), Value::String(from), Value::String(to)) => {
                // the text is searched to count what it replaces, and again to
                // replace it, which may copy nothing
                meter.walk(search_walk(s, from).saturating_mul(2))?;
                // an empty `from` stands before and after each character
                let count = if from.is_empty() { s.chars().count() + 1 } else { s.matches(from.as_str()).count() };
                // and each place replaced is a step of its own, whatever
                // takes it
                meter.walk(count.saturating_mul(SLOT))?;
                meter.room((s.len() - count * from.len()).saturating_add(count.saturating_mul(to.len())))?;
                Value::String(s.replace(from.as_str(), to))
            }
            _ => Value::Null,
        },
        "round" => match arg(0) {
            Value::Number(n) => numbers::round(n, arg(1).as_f64().map_or(0, |places| places as i32)),
            _ => Value::Null,
        },
        "abs" => match arg(0) {
            Value::Number(n) => numbers::abs(n),
            _ => Value::Null,
        },
        // The base64 of a text's UTF-8 bytes (ADR-0039): a value that is not
        // a string is read as `str` gives it, and null stays null.
        "base64" => match arg(0) {
            Value::Null => Value::Null,
            v => {
                let text = text_ref(v, meter)?;
                meter.room(text.len().div_ceil(3).saturating_mul(4))?;
                // the text is read to be encoded
                meter.walk(text.len())?;
                let encoded = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, text.as_bytes());
                // a credential in it is masked in its base64 as in the clear;
                // each value looked for in it walks it
                meter.walk(crate::secrets::derived(&text, &encoded))?;
                Value::String(encoded)
            }
        },
        _ => return Err(format!("unknown function {name}()")),
    })
}

// ───────────────────────────── editing ─────────────────────────────

/// The `key` of an edit as a request gives it: absent or null is none. Any
/// other value but a text is refused, never read as none.
pub fn edit_key(key: &Value) -> Result<Option<&str>, String> {
    match key {
        Value::Null => Ok(None),
        Value::String(key) => Ok(Some(key)),
        _ => Err("`key` is a row's name in quotes, or null for the whole constant".into()),
    }
}

/// Which value of a constant an edit is of.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Part<'a> {
    Whole,
    /// A row of a table, one it has or a new one.
    Row(&'a str),
    /// A row of the mapping that a row of the table holds.
    Rule(&'a str, &'a str),
}

impl<'a> Part<'a> {
    /// The one reading of an edit's `key` against the constant's value. No
    /// key is the whole constant. A key is the row of that name, else the
    /// rule `<row>/map/<field>`. Else `-` and the empty key are the whole
    /// constant, and any other key is a new row.
    pub fn of(value: &Value, key: Option<&'a str>) -> Result<Part<'a>, String> {
        let Some(key) = key else { return Ok(Part::Whole) };
        if value.get(key).is_some() {
            return Ok(Part::Row(key));
        }
        for (at, between) in key.match_indices("/map/") {
            let (row, field) = (&key[..at], &key[at + between.len()..]);
            if value[row]["map"].get(field).is_some() {
                return Ok(Part::Rule(row, field));
            }
        }
        if key.is_empty() || key == "-" {
            return Ok(Part::Whole);
        }
        match key.split_once("/map/") {
            Some((row, field)) => Err(format!("no rule {field:?} in the mapping of {row:?}")),
            None => Ok(Part::Row(key)),
        }
    }

    /// The value it names, None for a row that is not there.
    fn value_in<'v>(&self, value: &'v Value) -> Option<&'v Value> {
        match self {
            Part::Whole => Some(value),
            Part::Row(row) => value.get(row),
            Part::Rule(row, field) => value[*row]["map"].get(field),
        }
    }
}

impl Program {
    /// Refuses an edit of `part` of the constant `name` where the environment
    /// gives it, whole or in part: it is changed where it is written.
    fn not_configured(&self, name: &str, part: &Part) -> Result<(), String> {
        let edited: Vec<&str> = match part {
            Part::Whole => vec![],
            Part::Row(row) => vec![row],
            Part::Rule(row, field) => vec![row, "map", field],
        };
        // the one holds the other
        let touches = |c: &&Configured| c.constant == name && c.at.iter().zip(&edited).all(|(a, b)| a == b);
        let Some(c) = self.configured.iter().find(touches) else { return Ok(()) };
        let place = match &c.from {
            crate::configured::Origin::File(file) => file,
            crate::configured::Origin::Variable(variable) => variable,
        };
        let constant = std::iter::once(name).chain(c.at.iter().map(String::as_str)).collect::<Vec<_>>().join(".");
        Err(format!("{constant} comes from config(\"{}\"): change it in {place}", c.name))
    }
}

/// `value` as the expression that writes it, which a model is read from.
fn written_as(value: Value) -> Expr {
    match value {
        Value::Object(table) => Expr::Doc(table.into_iter().map(|(key, value)| (key, written_as(value))).collect()),
        Value::Array(items) => Expr::Array(items.into_iter().map(written_as).collect()),
        value => Expr::Lit(value),
    }
}

/// Whether `value` holds a document of more than one name, whose order a table
/// of the environment does not keep.
fn names_several(value: &Value) -> bool {
    match value {
        Value::Object(table) => table.len() > 1 || table.values().any(names_several),
        Value::Array(items) => items.iter().any(names_several),
        _ => false,
    }
}

/// The names that `src` reads with `config`, as it is written.
pub(crate) fn config_names(src: &str) -> Vec<String> {
    let Ok(toks) = lex(src) else { return Vec::new() };
    let named = toks.windows(3).filter_map(|three| match (&three[0].tok, &three[1].tok, &three[2].tok) {
        (Tok::Ident(word), Tok::LParen, Tok::Str(name)) if word == "config" => Some(name.clone()),
        _ => None,
    });
    named.collect()
}

/// The current value a `key` names in a business-surface literal, None when
/// the literal or the value is absent.
pub fn get_literal(src: &str, name: &str, key: Option<&str>) -> Option<Value> {
    let prog = parse(src).ok()?;
    let entry = prog.surface.iter().find(|e| e.name == name)?;
    Part::of(&entry.value, key).ok()?.value_in(&entry.value).cloned()
}

/// The `key` the audit records for an edit of `src`: null for the whole
/// constant, however it was asked.
pub fn audit_key(src: &str, name: &str, key: Option<&str>) -> Value {
    let prog = parse(src).ok();
    let held = prog.iter().flat_map(|p| &p.surface).find(|e| e.name == name);
    match held.map(|e| Part::of(&e.value, key)) {
        Some(Ok(Part::Whole)) => Value::Null,
        _ => key.into(),
    }
}

/// The entries of the table written at `at`, each with where its value stands.
fn entries_at(src: &str, toks: &[Spanned], at: usize) -> Result<Vec<(String, (usize, usize))>, String> {
    let i = toks.binary_search_by_key(&at, |t| t.pos).map_err(|_| "malformed table literal")?;
    let mut p = Parser { toks, i, src, newlines: &[], windows: Vec::new(), models: Vec::new(), assigned: HashMap::new(), depth: 0, quiet: false, text: Arc::new(Source { text: "".into(), service: None }), config: Config::default() };
    Ok(p.literal_value()?.1)
}

/// Where the text of the value `part` names stands, None for a row that is
/// not there.
fn span_of(src: &str, toks: &[Spanned], entry: &SurfaceEntry, part: Part) -> Result<Option<(usize, usize)>, String> {
    let find = |entries: &[(String, (usize, usize))], key: &str| entries.iter().find(|(k, _)| k == key).map(|(_, at)| *at);
    Ok(match part {
        Part::Whole => Some(entry.value_span),
        Part::Row(row) => find(&entry.entry_spans, row),
        Part::Rule(row, field) => {
            let mut at = find(&entry.entry_spans, row);
            for key in ["map", field] {
                let Some((start, _)) = at else { break };
                at = find(&entries_at(src, toks, start)?, key);
            }
            at
        }
    })
}

/// Rewrite one value of a business-surface literal in place, the one `key`
/// names (`Part::of`): its own text and nothing else. A value that is there
/// already leaves the source as it is. The result must re-parse.
pub fn set_literal(src: &str, name: &str, key: Option<&str>, new_value: &Value) -> Result<String, String> {
    let prog = parse(src)?;
    let entry = prog
        .surface
        .iter()
        .find(|e| e.name == name)
        .ok_or_else(|| format!("no literal assignment {name:?}"))?;
    let part = Part::of(&entry.value, key)?;
    prog.not_configured(name, &part)?;
    let toks = lex(src)?;
    let span = span_of(src, &toks, entry, part)?;
    let rendered = serde_json::to_string(new_value).map_err(|e| e.to_string())?;
    let out = match (span, part) {
        (Some((start, end)), _) => format!("{}{rendered}{}", &src[..start], &src[end..]),
        // A new row of a table is data, not structure (N1, ADR-0019): the
        // expert adds it without an agent. Only a table can gain a key.
        (None, Part::Row(row)) if entry.value.is_object() => {
            let row = format!("{}: {rendered}", Value::from(row));
            add_row(src, &toks, entry, &row)?
        }
        _ => return Err(format!("{name} has no key {:?} and is not a table: cannot add a key", key.unwrap_or_default())),
    };
    let after = parse(&out)?;
    let now = after.surface.iter().find(|e| e.name == name).and_then(|e| part.value_in(&e.value));
    // as the runtime reads them: `1.50` over `1.5` changes nothing
    if now.is_some() && now == part.value_in(&entry.value) {
        return Ok(src.to_string());
    }
    Ok(out)
}

/// `src` with `row` after the last row of the table: on a line of its own with
/// that row's indentation when it begins a line, else beside it.
fn add_row(src: &str, toks: &[Spanned], entry: &SurfaceEntry, row: &str) -> Result<String, String> {
    let Some(&(_, (start, end))) = entry.entry_spans.last() else {
        // an empty table: before its closing brace
        let close = entry.value_span.1 - 1;
        return Ok(format!("{}{row}{}", &src[..close], &src[close..]));
    };
    // the row's key stands two tokens before its value: key, colon
    let value = toks.binary_search_by_key(&start, |t| t.pos).ok().filter(|&i| i >= 2);
    let key = toks[value.ok_or("malformed table literal")? - 2].pos;
    let indent = &src[src[..key].rfind('\n').map_or(0, |at| at + 1)..key];
    let next = toks.iter().find(|t| t.pos >= end && t.tok != Tok::Newline);
    let comma = next.filter(|t| t.tok == Tok::Comma);
    let after = comma.map_or(end, |t| t.end);
    let out = if !indent.trim().is_empty() {
        let before = if comma.is_some() { " " } else { ", " };
        format!("{}{before}{row}{}", &src[..after], &src[after..])
    } else {
        // past a comment that stands beside the last row
        let line = src[after..].split('\n').next().unwrap_or("");
        let rest = line.trim();
        let at = if rest.is_empty() || rest.starts_with('#') { after + line.trim_end_matches('\r').len() } else { after };
        let newline = if src.contains("\r\n") { "\r\n" } else { "\n" };
        // a table whose rows end with a comma keeps to it
        let (sep, trail) = if comma.is_some() { ("", ",") } else { (",", "") };
        format!("{}{sep}{}{newline}{indent}{row}{trail}{}", &src[..after], &src[after..at], &src[at..])
    };
    Ok(out)
}

/// Take the row that `key` names (`Part::of`) out of the table `name`, with
/// the comma that parted it from the others: the source as it was before a
/// promote added that row. A promote adds no rule of a mapping, so none is
/// taken out. A source that has no such row is returned as it is.
pub fn remove_key(src: &str, name: &str, key: &str) -> Result<String, String> {
    let prog = parse(src)?;
    let entry = prog.surface.iter().find(|e| e.name == name).ok_or_else(|| format!("no literal assignment {name:?}"))?;
    let Part::Row(row) = Part::of(&entry.value, Some(key))? else { return Ok(src.to_string()) };
    prog.not_configured(name, &Part::Row(row))?;
    let Some(&(_, (start, end))) = entry.entry_spans.iter().find(|(k, _)| k == row) else { return Ok(src.to_string()) };
    let tokens = lex(src)?;
    let significant = |t: &&Spanned| !matches!(t.tok, Tok::Newline);
    let mut back = tokens.iter().rev().filter(significant).filter(|t| t.pos < start);
    let malformed = || format!("{name}: malformed table literal");
    back.find(|t| matches!(t.tok, Tok::Colon)).ok_or_else(malformed)?;
    let at = back.next().ok_or_else(malformed)?.pos;
    let comma_before = back.next().filter(|t| matches!(t.tok, Tok::Comma)).map(|t| t.pos);
    let after = tokens.iter().filter(significant).find(|t| t.pos >= end);
    let out = match (after, comma_before) {
        (Some(comma), _) if matches!(comma.tok, Tok::Comma) => {
            let rest = src[comma.pos + 1..].trim_start_matches([' ', '\t', '\r']);
            let head = &src[..at];
            let line = head.trim_end_matches([' ', '\t']);
            // the entry was alone on its line: the line goes with it
            match rest.strip_prefix('\n') {
                Some(next) if line.ends_with('\n') => format!("{line}{next}"),
                _ => format!("{head}{rest}"),
            }
        }
        (_, Some(comma)) => {
            let between = &src[comma + 1..at];
            let kept = if between.trim().is_empty() && !between.contains('\n') { "" } else { between.trim_end() };
            format!("{}{kept}{}", &src[..comma], &src[end..])
        }
        _ => format!("{}{}", &src[..at], &src[end..]),
    };
    parse(&out)?;
    Ok(out)
}

// ───────────────────────────── tests ─────────────────────────────

#[cfg(test)]
mod tests {
    #[test]
    fn what_a_branch_may_leave_to_the_event_is_read_from_it() {
        let prog = super::parse("source \"vx.a\"\nif urgent:\n  password = \"a\"\nend\nemit \"vx.o\", {p: password}\n").unwrap();
        assert_eq!(super::event_reads(&prog), ["urgent", "password"]);
        let prog = super::parse("source \"vx.a\"\nK = \"id\"\nemit \"vx.o\", {v: event[K]}\n").unwrap();
        assert_eq!(super::event_reads(&prog), ["event"]);
    }

    use super::*;
    use serde_json::json;

    fn eval_flow(src: &str, event: Value) -> Result<Vec<(String, Value)>, String> {
        let prog = parse(src)?;
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, &event, &mut engine).map(|c| c.emits)
    }

    #[test]
    fn a_service_that_gives_a_constant_of_the_flow_is_a_warning() {
        let dir = std::env::temp_dir().join(format!("vejas-kept-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("services")).unwrap();
        std::fs::write(dir.join("services/prioritize.vjs"), "PRIORITY = TABLE[subject] ?? \"P4\"\nother = 1\n").unwrap();
        let mut engine = Engine::shadow(dir.clone(), "default".into());
        let kept = |engine: &mut Engine, src: &str| engine.kept_constants(&parse(src).unwrap());
        let said = kept(&mut engine, "PRIORITY = \"P3\"\ninvoke prioritize()\nif other:\n  invoke prioritize()\nend");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].starts_with("`prioritize` gives PRIORITY, a constant of this file"), "{said:?}");
        for src in ["PRIORITY = \"P3\"\no = invoke prioritize()", "priority = \"P3\"\ninvoke prioritize()", "PRIORITY = \"P3\""] {
            assert!(kept(&mut engine, src).is_empty(), "{src}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Each function says how many arguments it takes, and takes that many:
    /// none of them is unknown to the run.
    #[test]
    fn a_call_has_the_arguments_its_function_takes() {
        let call = |name: &str, n: usize| parse(&format!("x = 1\ny = {name}({})", vec!["x"; n].join(", ")));
        for (name, least, most) in ARITY {
            for n in 0..=most + 1 {
                // `x` is no model, and a call that takes one is refused for that
                let loads = call(name, n)
                    .err()
                    .is_none_or(|why| why.contains("a model is written in the flow") || why.contains("a pattern is written in the flow") || why.contains("the algorithm is") || why.contains("the last argument is"));
                assert_eq!(loads, (least..=most).contains(&n), "{name} with {n}");
            }
            if !["seen", "secret", "received"].contains(&name) && !dated::NAMES.contains(&name) && !charsets::NAMES.contains(&name) && !texts::shaped(name) && !patterns::NAMES.contains(&name) && !digests::NAMES.contains(&name) && name != "sort" {
                let mut meter = crate::budget::Meter::start(u64::MAX);
                assert!(builtin(name, &vec![&NULL; most], &mut meter).is_ok(), "{name}");
            }
        }
        assert_eq!(call("upper", 2).err().unwrap(), "line 2: `upper` takes 1 argument, and has 2");
        assert_eq!(call("round", 3).err().unwrap(), "line 2: `round` takes 1 or 2 arguments, and has 3");
        assert_eq!(call("replace", 1).err().unwrap(), "line 2: `replace` takes 3 arguments, and has 1");
        assert_eq!(call("unheard_of", 4).err().unwrap(), "line 2: there is no function `unheard_of`");
    }

    /// Each text that is not read to its end, or has two readings, with the
    /// line of its error and words of it.
    #[test]
    fn what_would_be_read_in_part_is_refused_with_its_line() {
        // a number as JSON writes one, and items parted by a line break
        let read = parse("A = 1e3\nB = [2.5E-7, -1e+2]\nT = {\n  a: 1\n  b: [\n 1\n 2,\n ]\n}\n").unwrap();
        let values: Vec<String> = read.surface.iter().map(|e| e.value.to_string()).collect();
        assert_eq!(values, ["1000", "[2.5e-7,-100]", r#"{"a":1,"b":[1,2]}"#]);
        // `1 -1` is a subtraction wherever it stands: no list of two
        let both = eval_flow("L = [1 -1]\nemit \"vx.o\", [L, [1 -1]]", json!({})).unwrap();
        assert_eq!(both[0].1, json!([[0], [0]]));
        let hole = "a hole holds one expression";
        let beside = "write `(a ?? 0) > 5` or `a ?? (0 > 5)`";
        let left = "write `(total > limit) ?? false`";
        let two = "write `0 < x and x < 10`, or put the first in parentheses, `(x in LIST) == false`";
        let event = "write `order: event`";
        let rows: &[(&str, &str, &str)] = &[
            ("x = f\"{total:.2f}\"", "line 1", hole),
            ("x = 1\ny = f\"{first last}\"", "line 2", hole),
            ("x = f\"{a if b else c}\"", "line 1", hole),
            ("x = f\"{n:05d}\"", "line 1", hole),
            ("x = f\"{total,}\"", "line 1", hole),
            ("x = f\"{f\"{a b}\"}\"", "line 1", hole),
            ("x = a ?? 0 > 5", "line 1", beside),
            ("x = a ?? 0 + 10", "line 1", beside),
            ("x = a ?? 0 - 1", "line 1", beside),
            ("x = a ?? 0 * 2", "line 1", beside),
            ("x = a ?? 0 / 2", "line 1", beside),
            ("x = a ?? 0 == 0", "line 1", beside),
            ("x = a ?? 0 in L", "line 1", beside),
            ("x = a ?? -b + 1", "line 1", beside),
            ("x = a ?? b ?? c > 1", "line 1", beside),
            ("x = a ?? not b > 1", "line 1", beside),
            ("x = not a ?? 0 > 5", "line 1", beside),
            ("x = f\"{a ?? 0 > 5}\"", "line 1", beside),
            ("x = L[qty ?? 0 > 5]", "line 1", beside),
            ("x = total > limit ?? 100", "line 1", left),
            ("x = a == b ?? c", "line 1", left),
            ("x = a in b ?? c", "line 1", left),
            ("x = a and b < c ?? d", "line 1", left),
            ("x = a + b > c ?? d", "line 1", left),
            ("x = a == not b ?? c", "line 1", left),
            ("x = 0 < x < 10", "line 1", two),
            ("x = 1_000", "line 1", "a number holds no `_`: write `1000`"),
            ("x = 1\ny = total / 1_000.5", "line 2", "write `1000.5`"),
            ("L = [1_000, 5_000]", "line 1", "write `1000`"),
            ("x = 5m", "line 1", "a number ends before `m`: write a text, or a space"),
            ("x = -10ms", "line 1", "before `ms`"),
            ("x = 1e", "line 1", "before `e`"),
            ("x = f\"{n + 1_0}\"", "line 1", "write `10`"),
            ("T = {a: 2days}", "line 1", "before `days`"),
            ("x = [\"a\" \"b\"]", "line 1", "before `\"b\"`"),
            ("x = 1\nL = [\"a b\" \"c d\"]", "line 2", "before `\"c d\"`"),
            ("T = {a: 1 b: 2}", "line 1", "before `b:`"),
            ("x = {a: c d: 2}", "line 1", "before `d:`"),
            ("x = upper(first last)", "line 1", "before `last`"),
            ("x = f\"{upper(a b)}\"", "line 1", "before `b`"),
            ("x = invoke s(a: b c: d)", "line 1", "before `c:`"),
            ("invoke s(a: 1, a: 2)", "line 1", "the argument \"a\" is given twice"),
            ("x = a == b == c", "line 1", two),
            ("x = a != b in c", "line 1", two),
            ("x = a < b + 1 >= c", "line 1", two),
            ("x = not a == b == c", "line 1", two),
            ("x = a == not b == c", "line 1", two),
            ("if x not in L:\nend", "line 1", "write `not x in L`"),
            ("if a:\nelse:\nelse:\nend", "line 3", "the first is on line 2"),
            ("if a:\nelse:\nelif b:\nend", "line 3", "`else:` of line 2"),
            ("source \"vx.a\"\nsource \"vx.b\"", "line 2", "the first is on line 1"),
            ("api \"GET /a\"\n\napi \"GET /b\"", "line 3", "the first is on line 1"),
            ("tool \"a\"\ntool \"b\"", "line 2", "a second `tool` line"),
            ("driver \"a\"\ndriver \"b\"", "line 2", "a second `driver` line"),
            ("LIMIT = 1\n\nLIMIT = 2", "line 3", "LIMIT is written twice, first on line 1"),
            ("T = {\"a\": 1,\n  \"a\": 2}", "line 2", "\"a\" is written twice in this document, first on line 1"),
            ("x = {a: y, b: 1, a: z}", "line 1", "\"a\" is written twice"),
            ("x = [{\"a\": 1, \"a\": 1}]", "line 1", "\"a\" is written twice"),
            ("emit \"vx.o\", {a: 1}, {key: a, key: b}", "line 1", "\"key\" is written twice"),
            ("LIMIT = num(x)\nLIMIT = 100", "line 2", "LIMIT is written twice, first on line 1"),
            ("if x:\n  LIMIT = 5\nend\nLIMIT = 100", "line 4", "LIMIT is written twice, first on line 2"),
            ("invoke check(event: event)", "line 1", event),
            ("x = 1\no = invoke check(id: x, event: x)", "line 2", event),
        ];
        for (src, line, words) in rows {
            let error = parse(src).map(|_| ()).expect_err(src);
            assert!(error.starts_with(&format!("{line}: ")) && error.contains(words), "{src:?}: {error}");
        }
    }

    /// The value `out` has once the lines of `src` ran on `event`.
    fn value_of(src: &str, event: &Value) -> Result<Value, String> {
        let prog = parse(src)?;
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, event, &mut engine).map(|c| c.vars.get("out").cloned().unwrap_or(Value::Null))
    }

    #[test]
    fn what_loads_is_read_one_way() {
        let event = json!({
            "a": null, "b": 3, "country": "US", "status": "new", "total": 1234.5,
            "orders": [{"lines": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}]}, {"lines": [{"sku": "C", "qty": 3}]}, {}],
            "mixed": [[1, [2]], 3],
        });
        let rows: &[(&str, Value)] = &[
            // `??` with what it always bound to
            ("out = b + b ?? 7", json!(6)),
            ("out = a.b ?? c.d ?? 0", json!(0)),
            ("out = num(a) ?? -1", json!(-1)),
            ("out = a ?? -b", json!(-3)),
            ("out = a ?? b ?? 9", json!(3)),
            ("out = a ?? not b", json!(false)),
            ("out = (a ?? 0) > 5", json!(false)),
            ("out = a ?? (0 > 5)", json!(false)),
            ("out = (b > 1) ?? false", json!(true)),
            ("out = (b == 3) == true", json!(true)),
            ("out = f\"{ round(total, 2) }\"", json!("1234.5")),
            // `not` takes the whole comparison
            ("ALLOWED = [\"FR\", \"BE\"]\nout = not country in ALLOWED", json!(true)),
            ("out = not status == \"paid\"", json!(true)),
            ("out = not b > 5", json!(true)),
            ("out = not a and false", json!(false)),
            ("out = not b == 3 or b == 3", json!(true)),
            ("out = not not b == 3", json!(true)),
            ("out = not a ?? b", json!(false)),
            ("out = [1, 2][not event.b == 3]", json!([])),
            ("out = \"1\" + not a + 2", json!("1true2")),
            // the constants are there before the first line
            ("out = b > LIMIT\nLIMIT = 100", json!(false)),
            ("if total > LIMIT:\n  out = LIMIT\nend\nLIMIT = 100", json!(100)),
            ("out = LIMIT\nLIMIT = 100\nLATER = upper(\"x\")", json!(100)),
            ("out = LATER\nLATER = upper(\"x\")", json!(null)),
            // a statement below a constant gives it another value
            ("LIMIT = 100\nLIMIT = LIMIT + b\nout = LIMIT", json!(103)),
            ("LIMIT = 100\nif b:\n  LIMIT = 5\nend\nout = LIMIT", json!(5)),
            // `[]` goes one level in
            // an order with no lines is one null item
            ("out = orders[].lines[].sku", json!(["A", "B", "C", null])),
            ("out = orders[].lines[(qty ?? 0) > 1].sku", json!(["B", "C"])),
            ("out = orders[].lines[]", json!([{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}, {"sku": "C", "qty": 3}, null])),
            ("out = orders[].lines.sku", json!([null, null, null])),
            ("out = mixed[]", json!([1, [2], 3])),
            ("x = mixed\nx = x[] + [4]\nout = x", json!([1, [2], 3, 4])),
            // an index of no value finds nothing
            ("T = {\"x\": 1}\nout = T[a] ?? \"none\"", json!("none")),
            // a doc is made where there is no value, or null
            ("c.email = 1\nout = c", json!({"email": 1})),
            ("a.x.y = 1\nout = a", json!({"x": {"y": 1}})),
        ];
        for (src, value) in rows {
            assert_eq!(value_of(src, &event).as_ref(), Ok(value), "{src:?}");
        }
        // an event's field never takes a constant's place
        assert_eq!(value_of("out = LIMIT\nLIMIT = 100", &json!({"LIMIT": 1})), Ok(json!(100)));
    }

    #[test]
    fn what_cannot_be_read_or_set_is_an_error_of_the_run() {
        let event = json!({"name": "Ann", "n": 2, "ok": true, "list": [1], "doc": {"email": "a@b"}});
        let rows: &[(&str, &str)] = &[
            ("name.email = 1", "name is a text: name.email cannot be set"),
            ("n.email = 1", "n is a number: n.email cannot be set"),
            ("ok.email = 1", "ok is a boolean: ok.email cannot be set"),
            ("list.email = 1", "list is a list: list.email cannot be set"),
            ("doc.email.domain = 1", "doc.email is a text: doc.email.domain cannot be set"),
            ("out = list[ok]", "list[ok]: ok is true, and a list takes a whole number or a condition (list[ok == true])"),
            ("out = list[list]", "list is a list of 1, and a list takes"),
            ("out = doc[doc]", "an index is a number or a text"),
            ("out = missing[ok]", "this one is true"),
        ];
        for (src, words) in rows {
            let error = value_of(src, &event).expect_err(src);
            assert!(error.contains(words), "{src:?}: {error}");
        }
    }

    #[test]
    fn an_invoke_leaves_the_constants_of_the_flow() {
        let root = std::env::temp_dir().join(format!("vjs-merge-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services/scale.vjs"), "LIMIT = 5\nRATE = 2\nstatus = \"scaled\"\ntotal = n * RATE\n").unwrap();
        std::fs::write(root.join("services/outer.vjs"), "RATE = 7\ninvoke scale(n: n)\nseen_rate = RATE\n").unwrap();
        let prog = parse(
            "LIMIT = 100\nstatus = \"open\"\ninvoke scale(n: 3)\nd = invoke outer(n: 1)\nemit \"vx.o\", [LIMIT, status, total, RATE, d.seen_rate, d.RATE]\n",
        )
        .unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        let emits = run(&prog, &json!({}), &mut engine).map(|c| c.emits);
        std::fs::remove_dir_all(&root).ok();
        assert_eq!(emits.unwrap()[0].1, json!([100, "scaled", 6, 2, 7, 7]));
    }

    #[test]
    fn a_flow_says_whether_it_reads_a_variable() {
        let reads = |src: &str| parse(src).unwrap().reads_var("unreadable");
        assert!(reads("source \"vx.a\"\nif unreadable:\n  emit \"vx.bad\", {raw: unreadable.base64}\nend\n"));
        assert!(reads("source \"vx.a\"\nfor x in [1]:\n  emit f\"vx.{unreadable?.error}\", {}\nend\n"));
        assert!(reads("source \"vx.a\"\ninvoke log(m: unreadable)\n"));
        assert!(!reads("source \"vx.a\"\nemit \"vx.o\", {u: \"unreadable\", v: event.unreadable_x}\n"));
    }

    #[test]
    fn a_run_given_variables_keeps_its_event_as_sent() {
        let prog = parse("api \"PUT /orders/{id}\"\nrespond 200, {id: id, body_id: event.id, n: len(event), page: request.query.page}\n").unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let given = json!({"id": "from-path", "request": {"query": {"page": "2"}}});
        let Value::Object(given) = given else { unreachable!() };
        let ctx = run_with(&prog, &json!({"id": "from-body", "x": 1}), given, &mut engine).unwrap();
        let (_, body, _) = ctx.response.unwrap();
        assert_eq!(body, json!({"id": "from-path", "body_id": "from-body", "n": 2, "page": "2"}));
        // an array is the event as it came
        let prog = parse("api \"POST /bulk\"\nrespond 200, {n: len(event), first: event[0].id}\n").unwrap();
        let ctx = run(&prog, &json!([{"id": "a"}, {"id": "b"}]), &mut engine).unwrap();
        assert_eq!(ctx.response.unwrap().1, json!({"n": 2, "first": "a"}));
    }

    #[test]
    fn a_composed_condition_still_names_its_business_values() {
        // the README's example, as an agent wrote it: the threshold sits inside
        // arithmetic, so the guard is raw, and the panel still needs its name
        let src = "source \"vx.demo.orders\"\n\
                   ALERT_THRESHOLD_EUR = 1000\n\
                   if total_cents > ALERT_THRESHOLD_EUR * 100:\n\
                     emit \"vx.slack.out\", { text: \"big\" }\n\
                   end\n";
        let prog = parse(src).unwrap();
        let rules = flow_rules(&prog, src, &prog.surface);
        assert_eq!(rules[0]["projectable"], false);
        assert_eq!(rules[0]["raw"], "total_cents > ALERT_THRESHOLD_EUR * 100");
        assert_eq!(rules[0]["literals"], json!(["ALERT_THRESHOLD_EUR"]));
    }

    #[test]
    fn rules_projection_faithful_or_raw() {
        let src = "source \"vx.orders.in\"\n\
                   MIN_TOTAL_EUR = 1000\n\
                   if event.total >= MIN_TOTAL_EUR:\n\
                     emit \"vx.erp.dispatch\", { id: event.id }\n\
                   elif event.total > 0 and event.status == \"OPEN\":\n\
                     emit \"vx.review.queue\", { id: event.id }\n\
                   else:\n\
                     emit \"vx.orders.reject\", { id: event.id }\n\
                   end\n";
        let prog = parse(src).unwrap();
        let rules = flow_rules(&prog, src, &prog.surface);
        assert_eq!(rules.len(), 3);
        // arm 1: a single comparison against a surface literal → projectable
        assert_eq!(rules[0]["projectable"], true);
        assert_eq!(rules[0]["when"], "event.total ≥ MIN_TOTAL_EUR");
        assert_eq!(rules[0]["then"][0], "→ vx.erp.dispatch");
        assert_eq!(rules[0]["literals"][0], "MIN_TOTAL_EUR");
        // arm 2: composed (and) → RAW, verbatim source, no paraphrase
        assert_eq!(rules[1]["projectable"], false);
        assert_eq!(rules[1]["raw"], "event.total > 0 and event.status == \"OPEN\"");
        assert_eq!(rules[1]["literals"], json!([]));
        // else: simple action → projectable, no condition
        assert_eq!(rules[2]["kind"], "else");
        assert_eq!(rules[2]["projectable"], true);
        assert_eq!(rules[2]["then"][0], "→ vx.orders.reject");
    }

    #[test]
    fn rules_resolve_emit_subject_from_surface_constant() {
        // The showcase flows emit to a subject held in a surface constant
        // (`emit OUT, …`). That is statically resolvable, so the arm must
        // project, not fall to RAW (the peer's edge case).
        let src = "source \"vx.orders.in\"\n\
                   MIN_TOTAL_EUR = 1000\n\
                   OUT = \"vx.bench.out\"\n\
                   if event.total >= MIN_TOTAL_EUR:\n\
                     tag = \"big\"\n\
                     emit OUT, { id: event.id, tag: tag }\n\
                   end\n";
        let prog = parse(src).unwrap();
        let rules = flow_rules(&prog, src, &prog.surface);
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0]["projectable"], true, "constant subject must project");
        // resolved to the constant's value, and a pure assign before the emit is fine
        assert_eq!(rules[0]["then"][0], "→ vx.bench.out");
        assert_eq!(rules[0]["literals"][0], "MIN_TOTAL_EUR");
    }
    // The flow page reads a flow top to bottom: what comes in, how each value
    // is made, what it checks, where it sends.
    const SHAPE_SRC: &str = "# flow: order_sync\n\
source \"vx.shop.orders\"\n\
\n\
# The shop sends country names (\"France\"); the ERP wants ISO codes (\"FR\").\n\
COUNTRY_CODES = {\"France\": \"FR\", \"Germany\": \"DE\"}\n\
\n\
MIN_TOTAL_EUR = 0\n\
ERP_QUEUE = \"vx.erp.orders.upsert\"\n\
\n\
order_ref = split(id, \"#\")[1]\n\
customer_email = lower(email)\n\
total_eur = num(total_price)\n\
country = COUNTRY_CODES[shipping_address.country] ?? shipping_address.country\n\
\n\
# project order lines into ERP positions\n\
positions = []\n\
for line in line_items:\n\
    positions = positions + [{sku: line.sku, qty: num(line.quantity)}]\n\
end\n\
\n\
if total_eur >= MIN_TOTAL_EUR:\n\
    emit ERP_QUEUE, {order_ref: order_ref, country: country, positions: positions}\n\
end\n";

    #[test]
    fn a_flow_shape_reads_the_event_then_each_value_then_the_sends() {
        let prog = parse(SHAPE_SRC).unwrap();
        let shape = flow_shape(&prog, SHAPE_SRC, &[]);
        assert_eq!(
            shape["reads"],
            json!(["id", "email", "total_price", "shipping_address.country", "line_items"]),
            "what the flow reads from its event, in the order it reads it; never a name it assigns or a loop variable"
        );
        let steps = shape["steps"].as_array().unwrap();
        let kinds: Vec<&str> = steps.iter().map(|s| s["kind"].as_str().unwrap()).collect();
        // no step for the literals, nor for the empty start of what the loop builds
        assert_eq!(kinds, ["set", "set", "set", "set", "each", "when"]);
        assert_eq!(steps[0]["name"], "order_ref");
        assert_eq!(steps[0]["code"], "split(id, \"#\")[1]");
        assert_eq!(steps[0]["line"], 10);
        assert_eq!(steps[0]["uses"], json!(["id"]));
        assert_eq!(steps[3]["name"], "country");
        assert_eq!(steps[3]["literals"], json!(["COUNTRY_CODES"]), "the literal it uses, to edit in place");
        assert_eq!(steps[3]["uses"], json!(["shipping_address.country"]));
        assert_eq!(steps[4]["var"], "line");
        assert_eq!(steps[4]["over"], "line_items");
        assert_eq!(steps[4]["builds"], json!(["positions"]));
        assert_eq!(steps[4]["literals"], json!([]));
        assert_eq!(steps[5]["line"], 21);
        let sends = shape["sends"].as_array().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0]["subject"], "vx.erp.orders.upsert");
        assert_eq!(sends[0]["constant"], "ERP_QUEUE");
        assert_eq!(sends[0]["inside"], "when");
        assert_eq!(sends[0]["fields"][0], json!({"name": "order_ref", "from": "order_ref"}));
        assert_eq!(
            shape["docs"],
            json!({"COUNTRY_CODES": "The shop sends country names (\"France\"); the ERP wants ISO codes (\"FR\")."}),
            "a literal's comment is its label; a blank line or the file header ends it"
        );
    }

    #[test]
    fn a_literal_a_loop_uses_belongs_to_the_loop() {
        let src = "source \"vx.in\"\nUNITS = {\"kg\": 1000}\nout = []\nfor l in lines:\n  out = out + [l.qty * UNITS[l.unit]]\nend\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[]);
        assert_eq!(shape["steps"][0]["kind"], "each");
        assert_eq!(shape["steps"][0]["literals"], json!(["UNITS"]));
        assert_eq!(shape["reads"], json!(["lines"]), "a loop variable's fields are no event field");
    }

    #[test]
    fn a_value_an_invoked_service_makes_is_no_event_field() {
        let src = "source \"vx.in\"\ninvoke fmt(sev: severity)\nemit \"vx.out\", {text: alert_text}\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[("fmt".into(), vec!["alert_text".into()])]);
        assert_eq!(shape["reads"], json!(["severity"]));
        assert_eq!(shape["made_by"], json!({"alert_text": "fmt"}));
        let src = "source \"vx.in\"\nGREETING = \"hi\"\ninvoke fmt(text: f\"{GREETING} {origin}\")\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[]);
        assert_eq!(shape["steps"][0]["kind"], "invoke");
        assert_eq!(shape["steps"][0]["literals"], json!(["GREETING"]), "a literal an invoke passes is editable where it is passed");
        assert_eq!(shape["steps"][0]["uses"], json!(["origin"]));
    }

    #[test]
    fn a_field_the_flow_rewrites_is_still_read_from_the_event() {
        let src = "source \"vx.in\"\nemail = lower(email)\ncountry = country ?? \"FR\"\nemit \"vx.out\", {email: email, country: country}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["email", "country"]));
    }

    #[test]
    fn what_a_branch_sets_counts_after_it_not_in_the_next_branch() {
        let src = "source \"vx.in\"\nif big:\n  label = \"big\"\nelif small:\n  label = label\nelse:\n  label = \"mid\"\nend\nemit \"vx.out\", {label: label}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["big", "small", "label"]),
                   "the elif reads the event's label: the first branch did not run");
    }

    #[test]
    fn a_filter_reads_its_items_keys_not_the_event() {
        let src = "source \"vx.in\"\nMIN_QTY = 10\nbig = line_items[qty > MIN_QTY]\nemit \"vx.out\", {big: big}\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[]);
        assert_eq!(shape["reads"], json!(["line_items"]));
        assert_eq!(shape["steps"][0]["literals"], json!(["MIN_QTY"]));
        // what the condition reads through `event.` is the event's
        let src = "source \"vx.in\"\nbig = line_items[qty > event.min_qty and sku in event.wanted]\nemit \"vx.out\", {big: big}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["line_items", "min_qty", "wanted"]));
    }

    #[test]
    fn setting_one_field_leaves_the_others_read_from_the_event() {
        let src = "source \"vx.in\"\ncustomer.email = lower(customer.email)\nname = customer.name\nemit \"vx.out\", {email: customer.email, name: name, all: customer}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["customer.email", "customer.name", "customer"]));
        // what it set it does not read, and the rest of `customer` stays unread
        let src = "source \"vx.in\"\ncustomer.email = \"x@y\"\nemit \"vx.out\", {email: customer.email}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!([]));
        let src = "source \"vx.in\"\ncustomer.email = lower(customer.email)\nemit \"vx.out\", {email: customer.email}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["customer.email"]));
    }

    #[test]
    fn what_an_invoke_passes_comes_back_to_the_flow() {
        let src = "source \"vx.in\"\ninvoke fmt(text: f\"{id}\")\nemit \"vx.out\", {text: text}\n";
        let prog = parse(src).unwrap();
        assert_eq!(flow_shape(&prog, src, &[])["reads"], json!(["id"]));
        let src = "source \"vx.in\"\nemit \"vx.early\", {t: alert_text}\ninvoke fmt(sev: severity)\nemit \"vx.out\", {t: alert_text}\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[("fmt".into(), vec!["alert_text".into()])]);
        assert_eq!(shape["reads"], json!(["alert_text", "severity"]), "read before the invoke, it is the event's");
    }

    #[test]
    fn a_literal_doc_joins_its_comment_lines_and_stops_at_a_blank_line() {
        let src = "# flow: alerts\n# Only payments strictly above this amount\n#   raise a Slack alert.\nALERT = 250\n\n# unrelated\n\nOTHER = 1\n";
        let prog = parse(src).unwrap();
        let doc = |name: &str| {
            let e = prog.surface.iter().find(|e| e.name == name).unwrap();
            literal_doc(src, e.value_span.0)
        };
        assert_eq!(doc("ALERT").as_deref(), Some("Only payments strictly above this amount raise a Slack alert."));
        assert_eq!(doc("OTHER"), None, "a comment cut off by a blank line belongs to nothing");
    }

    #[test]
    fn a_flow_that_reads_its_event_by_name_lists_the_paths_under_it() {
        let src = "source \"vx.in\"\nif event.total > 10 and event.customer.tier == \"gold\":\n  emit \"vx.out\", event\nend\n";
        let prog = parse(src).unwrap();
        let shape = flow_shape(&prog, src, &[]);
        assert_eq!(shape["reads"], json!(["total", "customer.tier"]));
        assert_eq!(shape["sends"][0]["whole"], "event");
    }

    #[test]
    fn a_flow_computes_numbers_as_they_are_written() {
        let event = json!({
            "id": 1234567890123456789u64, "total": 100.0, "qty": 0.0, "code": 404, "one": 1.0,
            "lines": [{"sku": "A", "qty": 0.0}, {"sku": "B", "qty": 2}],
        });
        let rows: &[(&str, Value)] = &[
            ("out = [0.1 + 0.2, num(\"19.99\") * 100, round(1.005, 2), 1.1 - 1]", json!([0.3, 1999, 1.01, 0.1])),
            ("out = [qty == 0, qty != 0, total == 100, num(total) == 100]", json!([true, false, true, true])),
            ("out = [one in [1, 2], 1 in [one], [one] == [1], {a: one} == {a: 1}]", json!([true, true, true, true])),
            ("out = lines[qty == 0].sku", json!(["A"])),
            (
                "ID = 1234567890123456789\nout = [id == ID, id == ID + 1, id + 0, num(\"1234567890123456789\"), abs(id), round(id), id > ID - 1]",
                json!([true, false, 1234567890123456789u64, 1234567890123456789u64, 1234567890123456789u64, 1234567890123456789u64, true]),
            ),
            ("out = [18446744073709551615, -9223372036854775808]", json!([u64::MAX, i64::MIN])),
            ("LEAST = -9223372036854775808\nout = [LEAST, -LEAST]", json!([i64::MIN, 9223372036854775808u64])),
            ("out = [num(\"-9223372036854775808\"), num(\"18446744073709551616\")]", json!([i64::MIN, 18446744073709551616.0])),
            ("L = {\"404\": \"not found\"}\nout = [L[code], L[404.0], 404 in L, code in L, 405 in L]", json!(["not found", "not found", true, true, false])),
            ("t = {\"404\": {a: 1}}\nout = [t[code].a, {\"1\": 2}[one]]", json!([1, 2])),
            ("out = [str(total), f\"{total}\", str(total + 0)]", json!(["100.0", "100.0", "100"])),
        ];
        for (src, out) in rows {
            assert_eq!(value_of(src, &event).as_ref(), Ok(out), "{src}");
        }
        // an emit carries the digits, and what a flow passes on is not touched
        let out = one_emit("emit \"vx.t\", {id: id + 1, total: total}", event);
        assert_eq!(out.to_string(), r#"{"id":1234567890123456790,"total":100.0}"#);
        // an integer that no number keeps does not load
        for (src, digits) in [
            ("x = 18446744073709551616", "18446744073709551616"),
            ("x = -9223372036854775809", "-9223372036854775809"),
            ("LIMIT = -9223372036854775809", "-9223372036854775809"),
            ("x = f\"{ 100000000000000000000 }\"", "100000000000000000000"),
        ] {
            let refused = parse(src).err().unwrap_or_default();
            assert!(refused.contains(&format!("{digits} has more digits than a number keeps: write it as a text")), "{src}: {refused}");
        }
    }

    fn one_emit(src: &str, event: Value) -> Value {
        let emits = eval_flow(src, event).expect("run");
        assert_eq!(emits.len(), 1, "expected exactly one emit");
        emits[0].1.clone()
    }

    #[test]
    fn fstring_utf8_and_escapes() {
        let p = one_emit(
            "emit \"vx.t\", {r: f\"héllo {upper(name)} — 100 % {{brace}}\"}",
            json!({"name": "josé"}),
        );
        assert_eq!(p["r"], "héllo JOSÉ — 100 % {brace}");
    }

    #[test]
    fn null_safe_and_coalesce() {
        let p = one_emit(
            "emit \"vx.t\", {a: user?.email, b: user?.email ?? \"none\", c: missing ?? 0}",
            json!({}),
        );
        assert_eq!(p["a"], Value::Null);
        assert_eq!(p["b"], "none");
        assert_eq!(p["c"], 0);
    }

    #[test]
    fn projection_and_filter_with_outer_scope() {
        let p = one_emit(
            "MIN = 10\nemit \"vx.t\", {ids: orders[].id, big: orders[total > MIN][].id}",
            json!({"orders": [{"id": "a", "total": 5}, {"id": "b", "total": 50}]}),
        );
        assert_eq!(p["ids"], json!(["a", "b"]));
        assert_eq!(p["big"], json!(["b"]));
    }

    #[test]
    fn index_by_expression_and_table() {
        let p = one_emit(
            "T = {\"fr\": \"France\"}\nemit \"vx.t\", {c: T[code] ?? \"?\", n: xs[1]}",
            json!({"code": "fr", "xs": [10, 20, 30]}),
        );
        assert_eq!(p["c"], "France");
        assert_eq!(p["n"], 20);
    }

    /// What each operator, `for`, a filter and each function give or say, for
    /// a left and a right of each kind: `n`ull, a `u` number, a `t`ext, a
    /// `b`oolean, a `l`ist and a `d`oc. Each row names the pairs that give a
    /// value; every other pair ends the run.
    #[test]
    fn each_kind_of_value_gives_or_is_said() {
        let kinds = [
            ('n', json!(null)),
            ('u', json!(3)),
            ('t', json!("ab")),
            ('b', json!(true)),
            ('l', json!([1])),
            ('d', json!({"k": 1})),
        ];
        let any = "nn nu nt nb nl nd un uu ut ub ul ud tn tu tt tb tl td bn bu bt bb bl bd ln lu lt lb ll ld dn du dt db dl dd";
        let rows: &[(&str, &str)] = &[
            ("out = a < b", "uu tt"),
            ("out = a <= b", "uu tt"),
            ("out = a > b", "uu tt"),
            ("out = a >= b", "uu tt"),
            ("out = a == b", any),
            ("out = a != b", any),
            ("out = a in b", any),
            ("out = a + b", "uu ll tn tu tt tb tl td nt ut bt lt dt"),
            ("out = a - b", "uu"),
            ("out = a * b", "uu"),
            ("out = a / b", "uu"),
        ];
        let single: &[(&str, &str)] = &[
            ("out = -a", "u"),
            ("out = abs(a)", "u"),
            ("out = round(a)", "u"),
            ("out = round(1.25, a)", "u"),
            ("out = upper(a)", "nt"),
            ("out = lower(a)", "nt"),
            ("out = trim(a)", "nt"),
            ("out = len(a)", "ntld"),
            ("out = str(a)", "nutbld"),
            ("out = num(a)", "nutb"),
            ("out = split(a, \",\")", "nt"),
            ("out = split(\"x\", a)", "nt"),
            ("out = join(a, \",\")", "nl"),
            ("out = join([1], a)", "nt"),
            ("out = replace(a, \"a\", \"b\")", "nt"),
            ("out = replace(\"x\", a, \"b\")", "nt"),
            ("out = replace(\"x\", \"a\", a)", "nt"),
            ("out = base64(a)", "nutbld"),
            ("for x in a:\n  out = x\nend", "nl"),
            ("out = a[k == 1]", "nl"),
        ];
        let mut wrong = Vec::new();
        for (src, gives) in rows {
            for (l, a) in &kinds {
                for (r, b) in &kinds {
                    let said = value_of(src, &json!({"a": a, "b": b}));
                    let wanted = gives.split(' ').any(|pair| pair == format!("{l}{r}"));
                    if said.is_ok() != wanted {
                        wrong.push(format!("{src} with {a} and {b}: {said:?}"));
                    }
                }
            }
        }
        for (src, gives) in single {
            for (k, a) in &kinds {
                let said = value_of(src, &json!({"a": a}));
                if said.is_ok() != gives.contains(*k) {
                    wrong.push(format!("{src} with {a}: {said:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    }

    /// The words of each error: the operation as the file has it, its values
    /// and its line.
    #[test]
    fn an_operation_that_cannot_be_done_names_its_values() {
        let event = json!({
            "total": null, "text": "12.50", "doc": {"a": 1, "b": 2, "c": 3}, "password": "hunter22", "n": 5,
            "orders": [{"sku": "A"}],
        });
        let rows: &[(&str, &str)] = &[
            ("MIN = 0\nout = total >= MIN", "line 2: cannot compare null with 0: total >= MIN"),
            ("out = text > 3", "line 1: cannot compare \"12.50\" with 3: text > 3"),
            ("out = password > 3", "line 1: cannot compare a text of 8 characters with 3: password > 3"),
            ("out = n - total", "line 1: cannot subtract null from 5: n - total"),
            ("out = 2 * \"abcde\"", "line 1: cannot multiply 2 by a text of 5 characters: 2 * \"abcde\""),
            ("out = n / (n - 5)", "line 1: cannot divide 5 by 0: n / (n - 5)"),
            ("out = 80 + total + 76.5", "line 1: cannot add null to 80: 80 + total"),
            ("out = 0\nout = out + total", "line 2: cannot add null to 0: out + total"),
            ("out = -total", "line 1: cannot negate null: -total"),
            ("out = round(total, 2)", "line 1: round: null is not a number"),
            ("out = f\"{n - total}\"", "line 1: cannot subtract null from 5: n - total"),
            ("out = replace(n, \",\", \".\")", "line 1: replace: 5 is a number, not a text: str(…) makes one"),
            ("out = len(n)", "line 1: len: 5 is a number, not a text, a list or a document"),
            ("for line in doc:\nend", "line 1: for: doc is a document of 3 fields, not a list (one line alone: [doc])"),
            ("out = doc[a == 1]", "line 1: filter: doc is a document of 3 fields, not a list (one alone: [doc])"),
            ("out = orders[paid]", "line 1: orders[paid]: paid is null, and a list takes a whole number or a condition (orders[paid == true])"),
            ("out = 1\nout = orders[sku == \"A\"][text]", "line 2: orders[sku == \"A\"][text]: text is \"12.50\", and a list takes a whole number or a condition (orders[sku == \"A\"][text == true])"),
            ("out = [1, 2][n / 4]", "line 1: [1, 2][n / 4]: n / 4 is 1.25, and a list takes a whole number or a condition"),
            ("emit \"vx.o\", ordr", "line 1: emit \"vx.o\": ordr is null"),
            ("emit \"vx.o\", doc.ordr", "line 1: emit \"vx.o\": doc.ordr is null"),
        ];
        for (src, words) in rows {
            assert_eq!(value_of(src, &event).expect_err(src), *words, "{src:?}");
        }
        let long = format!("out = total - ({})", ["1"; 30].join(" + "));
        let error = value_of(&long, &event).expect_err("a long one");
        assert!(error.ends_with('…') && error.len() < 130, "{error}");
        // what says that null is meant is sent, and `event` goes on as it came
        for src in ["emit \"vx.o\", null", "emit \"vx.o\", total ?? null", "emit \"vx.o\", event"] {
            assert_eq!(eval_flow(src, Value::Null).map(|emits| emits.len()), Ok(1), "{src}");
        }
    }

    /// What an error says of a value: a text that reads as an amount or a
    /// date as it is, any other by its size, and nothing of what a
    /// credential's name holds.
    #[test]
    fn an_error_quotes_amounts_and_dates_alone() {
        let event = json!({
            "api_key": "1234", "password_n": 86421.5, "secret_n": 86421.5, "key": "Zq9SECRETvalue",
            "amount": "1 234,50 %", "day": "2026-12-25", "none": "", "long": "1234567890123", "list": [1],
        });
        let rows: &[(&str, &str)] = &[
            ("out = amount > 1", "line 1: cannot compare \"1 234,50 %\" with 1: amount > 1"),
            ("out = day > 1", "line 1: cannot compare \"2026-12-25\" with 1: day > 1"),
            ("out = none > 1", "line 1: cannot compare \"\" with 1: none > 1"),
            ("out = long > 1", "line 1: cannot compare a text of 13 characters with 1: long > 1"),
            ("k = key\nout = k > 5", "line 2: cannot compare a text of 14 characters with 5: k > 5"),
            ("out = api_key > 5", "line 1: cannot compare a text of 4 characters with 5: api_key > 5"),
            ("out = password_n > \"x\"", "line 1: cannot compare a number with a text of 1 character: password_n > \"x\""),
            ("out = replace(password_n, \"a\", \"b\")", "line 1: replace: password_n is a number, not a text: str(…) makes one"),
            ("out = list[secret_n]", "line 1: list[secret_n]: secret_n is a number, and a list takes a whole number or a condition (list[secret_n == true])"),
            ("out = list[1.5]", "line 1: list[1.5]: a list takes a whole number or a condition"),
            ("out = list[\"first\"]", "line 1: list[\"first\"]: a list takes a whole number or a condition"),
        ];
        for (src, words) in rows {
            assert_eq!(value_of(src, &event).expect_err(src), *words, "{src:?}");
        }
        assert_eq!(value_of("out = str(nothing)", &event), Ok(json!("")));
    }

    /// In a filter a name is the item's own field, and a value of the flow is
    /// a path or an UPPERCASE name: each row is an event, a program, and what
    /// it gives in `out`, or a part of the error of its run or of its load.
    #[test]
    fn a_filter_reads_the_names_it_compares() {
        let prog = parse("x = lines[sku == wanted]\ny = orders[(status ?? \"\") == \"paid\" and opts?.on]\n").unwrap();
        assert_eq!(super::event_reads(&prog), ["lines", "orders", "sku", "wanted"]);
        let root = std::env::temp_dir().join(format!("vejas-filter-args-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services/pick.vjs"), "r = lines[sku == wanted and on == opts.on]\n").unwrap();
        let flow = parse("o = invoke pick(lines: [], wanted: \"a\", opts: {}, other: 1)\n").unwrap();
        let problems = Engine::live(root.clone(), "default".into()).check_invokes(&flow);
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(problems, ["invoke pick: the service never reads the argument other"]);
    }

    #[test]
    fn whose_a_name_in_a_filter_is() {
        use Then::{Fails, Gives, Refused};
        enum Then {
            Gives(Value),
            Fails(&'static str),
            Refused(&'static str),
        }
        let root = std::env::temp_dir().join(format!("vejas-filter-names-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services/ctx.vjs"), "cfg = {sku: \"a\"}\nLIMIT = 1\nwanted = \"a\"\n").unwrap();
        std::fs::write(root.join("services/pick.vjs"), "r = lines[sku == wanted]\n").unwrap();
        std::fs::write(root.join("services/plant.vjs"), "WERKS = \"2000\"\n").unwrap();
        let (a, b) = (json!({"sku": "a", "qty": 1}), json!({"sku": "b", "qty": 5}));
        let lines = || json!({"lines": [a, b]});
        let with = |more: Value| {
            let mut event = lines();
            event.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            event
        };
        let paid = json!({"id": 2, "status": "paid"});
        let orders = json!({"orders": [{"id": 1, "status": "new"}, paid]});
        let priced = json!({"lines": [{"sku": "a"}], "prices": [{"sku": "a", "line": 3}, {"sku": "b", "line": 3}]});
        let items = json!({"ITEMS": [{"WERKS": "1000", "MENGE": 1}, {"WERKS": "2000", "MENGE": 2}]});
        let owned = json!({"orders": [{"wanted": "a", "lines": [{"sku": "a"}]}]});
        let nested = json!({"orders": [{"id": 1, "lines": [a]}, {"id": 2, "lines": [b]}, {"id": 3}]});
        let logs = json!({"logs": [{"event": "login", "user": "u"}, {"event": "logout"}]});
        let requests = json!({"logs": [{"request": {"status": 200}}, {"request": {"status": 500}}]});
        let rows: Vec<(Value, &str, Then)> = vec![
            (lines(), "out = lines[qty > 1]", Gives(json!([b]))),
            (json!({"lines": [{"sku": "a"}, b], "qty": 9}), "out = lines[(qty ?? 0) > 1]", Gives(json!([b]))),
            (json!({"status": "paid", "orders": [{"id": 1}]}), "out = orders[status == \"paid\"]", Fails("status is the item's field in a filter, and no item has one: write event.status for the event's, or (status ?? null) where an item may lack it: ")),
            (json!({"status": "paid", "orders": [{"id": 1}]}), "out = orders[(status ?? null) == \"paid\"]", Gives(json!([]))),
            (json!({"status": "paid", "orders": [{"id": 1, "status": "new"}, {"id": 2}]}), "out = orders[status == \"paid\"]", Gives(json!([]))),
            (with(json!({"country": "FR"})), "out = lines[country == \"FR\" and qty > 1]", Fails("write event.country for the event's")),
            (with(json!({"express": true})), "out = lines[express or qty > 1]", Fails("write event.express for the event's")),
            (lines(), "out = lines[express or qty > 1]", Gives(json!([b]))),
            (with(json!({"express": null})), "out = lines[express or qty > 1]", Gives(json!([b]))),
            (lines(), "status = \"b\"\nout = lines[sku == status]", Refused("line 2: status in a filter is the item's field, and the flow sets status too")),
            (orders.clone(), "status = \"new\"\nout = orders[status == \"paid\"]", Gives(json!([paid]))),
            (lines(), "min = 5\nout = lines[qty > min]", Refused("line 2: min in a filter is the item's field")),
            (lines(), "include = true\nout = lines[include or qty > 1]", Refused("line 2: include in a filter is the item's field")),
            (with(json!({"wanted": "a"})), "out = lines[sku == wanted]", Fails("line 1: wanted is the item's field in a filter, and no item has one: write event.wanted for the event's, or (wanted ?? null) where an item may lack it: lines[sku == wanted]")),
            (json!({"lines": [], "wanted": "a"}), "out = lines[sku == wanted]", Gives(json!([]))),
            (json!({"lines": null, "wanted": "a"}), "out = lines[sku == wanted]", Gives(json!([]))),
            (lines(), "out = lines[sku == wanted]", Gives(json!([]))),
            (with(json!({"wanted": null})), "out = lines[sku == wanted]", Gives(json!([]))),
            (json!({"lines": [{"sku": "a"}, {"sku": "b", "wanted": "b"}], "wanted": "a"}), "out = lines[sku == wanted]", Gives(json!([{"sku": "b", "wanted": "b"}]))),
            (with(json!({"wanted": "a"})), "out = lines[sku == event.wanted]", Gives(json!([a]))),
            (with(json!({"p": {"sku": "a"}})), "out = lines[sku == p.sku]", Fails("p is the item's field in a filter, and no item has one: write event.p for the event's")),
            (lines(), "out = invoke pick(lines: lines, wanted: \"a\")", Fails("service pick, line 1: wanted is the item's field in a filter, and no item has one: write event.wanted for the event's")),
            (lines(), "invoke ctx()\nout = lines[sku == cfg.sku]", Gives(json!([a]))),
            (lines(), "invoke ctx()\nout = lines[qty > LIMIT]", Gives(json!([b]))),
            (items.clone(), "invoke plant()\nout = ITEMS[WERKS == \"1000\"]", Gives(json!([{"WERKS": "1000", "MENGE": 1}]))),
            (json!({"lines": [{"sku": "a", "cfg": 1}]}), "invoke ctx()\nout = lines[sku == cfg.sku]", Gives(json!([{"sku": "a", "cfg": 1}]))),
            (json!({"lines": [{"sku": "a", "cfg": {"sku": "b"}}]}), "invoke ctx()\nout = lines[sku == cfg.sku]", Fails("line 2: cfg is a field of the items too; for the flow's write c = cfg before the filter, then c.sku: lines[sku == cfg.sku]")),
            (json!({"lines": [{"sku": "a", "LIMIT": 3}]}), "invoke ctx()\nout = lines[qty > LIMIT]", Fails("line 2: LIMIT is a field of the items too; give the flow's LIMIT another name: lines[qty > LIMIT]")),
            (lines(), "invoke ctx()\nout = lines[sku == wanted]", Fails("line 2: wanted is the item's field in a filter, and no item has one: write a path from a name the flow sets, as line.wanted, for the flow's")),
            (json!({"lines": [{"sku": "a", "event": 1}, b], "sku": "a"}), "out = lines[sku == event.sku]", Gives(json!([{"sku": "a", "event": 1}]))),
            (json!({"lines": [{"sku": "a", "event": {"sku": "b"}}, b], "sku": "a"}), "out = lines[sku == event.sku]", Fails("line 1: event is a field of the items too; for the flow's write e = event before the filter, then e.sku: lines[sku == event.sku]")),
            (json!({"lines": [{"sku": "a", "LIMIT": 3}]}), "LIMIT = 0\nout = lines[qty > LIMIT]", Fails("line 2: LIMIT is a field of the items too; give the flow's LIMIT another name: ")),
            (logs.clone(), "out = logs[event == \"login\"]", Gives(json!([{"event": "login", "user": "u"}]))),
            (logs.clone(), "out = logs[event == \"login\" and user == event.user]", Refused("line 1: event is the item's field and the flow's in one filter: write e = event before it, then e.user")),
            (requests.clone(), "out = logs[request.status == 500]", Gives(json!([{"request": {"status": 500}}]))),
            // a name written twice comes back as it was
            (json!({"kept": 1, "logs": [{"request": {"status": 500}}]}), "a = logs[request.status == 500 or request.status == 200]\nout = event.kept", Gives(json!(1))),
            (json!({"logs": [{"MAX": 2}]}), "MAX = 7\na = logs[MAX == 2 or MAX == 3]\nout = [a, MAX]", Gives(json!([[{"MAX": 2}], 7]))),
            // the filter written inside reads what the outer one took from the item
            (json!({"logs": [{"request": {"ok": true}, "parts": [1]}]}), "out = logs[request.ok == true and len(parts[request.ok == true]) > 0]", Gives(json!([{"request": {"ok": true}, "parts": [1]}]))),
            (with(json!({"kind": "x"})), "out = lines[event.kind == \"x\" and qty > 1]", Gives(json!([b]))),
            (lines(), "ALL = true\nout = lines[ALL == true or qty > 1]", Gives(json!([a, b]))),
            (items.clone(), "out = ITEMS[WERKS == \"1000\"]", Gives(json!([{"WERKS": "1000", "MENGE": 1}]))),
            (items.clone(), "WERKS = \"2000\"\nout = ITEMS[WERKS == \"1000\"]", Gives(json!([{"WERKS": "1000", "MENGE": 1}]))),
            (priced.clone(), "for line in lines:\n  out = prices[sku == line.sku]\nend", Gives(json!([{"sku": "a", "line": 3}]))),
            (json!({"lines": [{"sku": "a"}], "prices": [{"sku": "a", "line": {"sku": "x"}}]}), "for line in lines:\n  out = prices[sku == line.sku]\nend", Fails("line 2: line is a field of the items too; for the flow's write l = line before the filter, then l.sku: ")),
            (json!({"shops": [{"address": {"city": "Paris"}}, {"address": {"city": "Lyon"}}]}), "address = {city: \"Lyon\"}\nout = shops[address.city == \"Paris\"]", Gives(json!([{"address": {"city": "Paris"}}]))),
            (json!({"orders": [{"billing": {"city": "x"}, "shipping": {"city": "y"}}]}), "shipping = {city: \"x\"}\nout = orders[billing.city == shipping.city]", Fails("shipping is a field of the items too; for the flow's write s = shipping before the filter, then s.city: ")),
            (with(json!({"p": {"sku": "a"}})), "out = lines[p?.sku == \"a\"]", Gives(json!([]))),
            (priced.clone(), "out = prices[sku == sku]", Refused("line 1: sku == sku compares a value with itself")),
            (priced.clone(), "out = prices[SKU == SKU]", Refused("line 1: SKU == SKU compares a value with itself")),
            (owned.clone(), "out = orders[len(lines[sku == wanted]) > 0]", Fails("write a path from a name the flow sets, as line.wanted, for the flow's, or (wanted ?? null) where an item may lack it: lines[sku == wanted]")),
            (nested.clone(), "out = orders[len(lines[qty > 1]) > 0][].id", Gives(json!([2]))),
            (json!({"qty": 7, "lines": [{"id": "L", "qty": 3}]}), "try:\n  open = lines[qty.n > 0]\ncatch e:\n  out = qty\nend", Gives(json!(7))),
        ];
        let mut wrong = Vec::new();
        for (event, src, then) in &rows {
            let ran = parse(src).map(|prog| {
                let mut engine = Engine::live(root.clone(), "default".into());
                run(&prog, event, &mut engine).map(|c| c.vars.get("out").cloned().unwrap_or(Value::Null))
            });
            let right = match (&ran, then) {
                // a service called for its value gives its variables
                (Ok(Ok(out)), Gives(wanted)) => out == wanted,
                (Ok(Err(error)), Fails(part)) | (Err(error), Refused(part)) => error.contains(part),
                _ => false,
            };
            if !right {
                wrong.push(format!("{src:?} on {event}: {ran:?}"));
            }
        }
        // what a run is given beside its event: a route's parameters, and the
        // envelope of a message
        let routed = |src: &str, given: Value, event: Value| {
            let prog = parse(src).unwrap();
            let mut engine = Engine::live(root.clone(), "default".into());
            let given = given.as_object().unwrap().clone();
            run_with(&prog, &event, given, &mut engine).map(|c| c.vars.get("out").cloned().unwrap_or(Value::Null))
        };
        let route = json!({"id": "b", "request": {"params": {"id": "b"}}});
        let by_id = json!({"lines": [{"id": "a"}, {"id": "b"}]});
        assert_eq!(routed("out = lines[id == request.params.id]", route.clone(), by_id), Ok(json!([{"id": "b"}])));
        let error = routed("out = lines[ref == id]", route, json!({"lines": [{"ref": "b"}]})).unwrap_err();
        assert!(error.contains("write request.params.id for the path's, or (id ?? null) where an item may lack it: lines[ref == id]"), "{error}");
        let envelope = json!({"envelope": {"key": "a"}});
        assert_eq!(routed("out = lines[sku == envelope.key]", envelope, lines()), Ok(json!([a])));
        let _ = std::fs::remove_dir_all(&root);
        assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    }

    #[test]
    fn a_name_in_a_filter_is_the_items_field() {
        let event = json!({
            "discount": 10, "status": "refused", "sku": "B",
            "lines": [{"sku": "A"}, {"sku": "B", "discount": 5, "status": "refused"}],
            "codes": {"fr": "France"}, "code": "fr", "rows": [1, 2],
        });
        let rows: &[(&str, Value)] = &[
            ("out = lines[status == \"refused\"][].sku", json!(["B"])),
            ("out = lines[discount != null][].sku", json!(["B"])),
            ("out = lines[sku == event.sku][].sku", json!(["B"])),
            ("SKU = \"A\"\nout = lines[sku == SKU][].sku", json!(["A"])),
            ("out = []\nfor l in lines:\n  out = out + lines[sku == l.sku][].sku\nend", json!(["A", "B"])),
            // the flow's values come back after the filter, as they were
            ("x = lines[status == sku]\nout = [status, sku, discount]", json!(["refused", "B", 10])),
            ("TABLE = {\"fr\": 1}\nout = TABLE[code]", json!(1)),
            ("t = {\"fr\": 1}\nout = t[code]", json!(1)),
            ("out = codes[code]", json!("France")),
            ("out = codes[absent] ?? \"?\"", json!("?")),
            ("out = codes[\"de\"] ?? \"?\"", json!("?")),
            ("out = rows[1.0]", json!(2)),
            ("out = [rows[2], rows[-1], rows[99999999999999999999.0]]", json!([null, null, null])),
        ];
        for (src, value) in rows {
            assert_eq!(value_of(src, &event).as_ref(), Ok(value), "{src:?}");
        }
        let refused: &[(&str, &str)] = &[
            ("min = 1\nout = lines[qty > min]", "line 2: min in a filter is the item's field, and the flow sets min too"),
            ("for qty in rows:\n  out = lines[qty > min]\nend", "line 2: qty in a filter"),
            ("sku = \"A\"\nout = lines[sku == sku]", "line 2: sku == sku compares a value with itself"),
            ("out = lines[sku == sku]", "line 1: sku == sku compares a value with itself"),
            ("out = True", "line 1: `True` is no value: write `true`"),
            ("out = None ?? 1", "line 1: `None` is no value: write `null`"),
            ("out = uper(sku)", "line 1: there is no function `uper`"),
        ];
        for (src, words) in refused {
            let error = parse(src).err().unwrap_or_else(|| panic!("{src} loads"));
            assert!(error.starts_with(words), "{src:?}: {error}");
        }
    }

    #[test]
    fn a_quotient_is_a_decimal() {
        let p = one_emit(
            "emit \"vx.t\", {a: 7 / 2, c: round(10 / 3, 2)}",
            json!({}),
        );
        assert_eq!(p["a"], 3.5);
        assert_eq!(p["c"], 3.33);
    }

    #[test]
    fn array_concat_builds_lists_in_for() {
        let p = one_emit(
            "out = []\nfor l in lines:\n  out = out + [{s: l.sku, q: num(l.q)}]\nend\nemit \"vx.t\", {out: out}",
            json!({"lines": [{"sku": "A", "q": "2"}, {"sku": "B", "q": "3"}]}),
        );
        assert_eq!(p["out"], json!([{"s": "A", "q": 2}, {"s": "B", "q": 3}]));
    }

    #[test]
    fn keywords_as_keys_and_fields() {
        // `source`, `tool`, `in`, `end`… are valid doc keys and field names
        // (an EvidenceFact literally has a `source` field) — never variables.
        let p = one_emit(
            "fact = {source: \"graph\", tool: 1, in: 2, end: doc.source}\nemit \"vx.t\", fact",
            json!({"doc": {"source": "s1"}}),
        );
        assert_eq!(p, json!({"source": "graph", "tool": 1, "in": 2, "end": "s1"}));
        // null-safe field access on a keyword-named field
        let q = one_emit("emit \"vx.t\", {a: e?.driver ?? \"none\"}", json!({"e": {}}));
        assert_eq!(q["a"], "none");
        // assignment path segments too
        let r = one_emit("d.source = 7\nemit \"vx.t\", d", json!({}));
        assert_eq!(r, json!({"source": 7}));
        // surface literal with a keyword key keeps working (span-based editing)
        let prog = parse("T = {\"end\": \"x\", source: \"y\"}\n").unwrap();
        assert_eq!(prog.surface[0].value, json!({"end": "x", "source": "y"}));
        // source/tool/driver are READABLE as variables (an invoke arg is
        // literally named `source` in the evidence contract), incl. f-strings
        let s = one_emit(
            "emit \"vx.t\", {k: f\"{source}|x\", v: source, t: tool ?? \"none\"}",
            json!({"source": "microsoft-graph"}),
        );
        assert_eq!(s["k"], "microsoft-graph|x");
        assert_eq!(s["v"], "microsoft-graph");
        assert_eq!(s["t"], "none");
    }

    #[test]
    fn nested_assignment_builds_documents() {
        let p = one_emit(
            "doc.head.id = 1\ndoc.head.kind = \"x\"\nemit \"vx.t\", doc",
            json!({}),
        );
        assert_eq!(p, json!({"head": {"id": 1, "kind": "x"}}));
    }

    #[test]
    fn in_operator_array_string_object() {
        let p = one_emit(
            "emit \"vx.t\", {a: \"P1\" in codes, b: \"P9\" in codes, c: \"ell\" in \"hello\", d: \"k\" in {\"k\": 1}}",
            json!({"codes": ["P1", "P2"]}),
        );
        assert_eq!(p["a"], true);
        assert_eq!(p["b"], false);
        assert_eq!(p["c"], true);
        assert_eq!(p["d"], true);
    }

    #[test]
    fn builtins_split_join_replace_trim_len() {
        let p = one_emit(
            "parts = split(ref, \"-\")\nemit \"vx.t\", {p1: parts[1], j: join(parts, \"/\"), r: replace(ref, \"-\", \".\"), t: trim(pad), l: len(parts)}",
            json!({"ref": "FA-2026-77", "pad": "  x  "}),
        );
        assert_eq!(p["p1"], "2026");
        assert_eq!(p["j"], "FA/2026/77");
        assert_eq!(p["r"], "FA.2026.77");
        assert_eq!(p["t"], "x");
        assert_eq!(p["l"], 3);
    }

    #[test]
    fn base64_gives_the_utf8_bytes_of_a_text() {
        let p = one_emit(
            r#"emit "vx.t", {a: base64("a"), e: base64(word), n: base64(nothing), d: base64(doc), raw: unreadable.base64 ?? base64(unreadable.text)}"#,
            json!({"word": "é", "nothing": null, "doc": {"k": 1}, "unreadable": {"error": "x", "text": "id=42;bad", "base64": null}}),
        );
        assert_eq!(p["a"], "YQ==");
        assert_eq!(p["e"], "w6k=");
        assert_eq!(p["n"], Value::Null);
        assert_eq!(p["d"], "eyJrIjoxfQ==");
        // a message that is not JSON, in base64 whatever its bytes are
        assert_eq!(p["raw"], "aWQ9NDI7YmFk");
    }

    #[test]
    fn unknown_function_and_parse_errors() {
        assert!(eval_flow("x = nope(1)\nemit \"vx.t\", {x: x}", json!({})).unwrap_err().contains("no function `nope`"));
        match parse("if x:\n  y = 1\n") {
            Err(e) => assert!(e.contains("missing `end`")),
            Ok(_) => panic!("expected parse error"),
        }
        assert!(parse("x = ").is_err());
    }

    #[test]
    fn emit_subject_via_constant_is_collected() {
        let prog = parse("Q = \"vx.out.q\"\nemit Q, {a: 1}").unwrap();
        assert_eq!(prog.emit_subjects, vec!["vx.out.q"]);
    }

    #[test]
    fn surface_extraction_kinds() {
        let prog =
            parse("T = {\"a\": \"b\"}\nN = 5\nL = [1, 2]\nS = \"x\"\nlower_ignored = 1\n").unwrap();
        let names: Vec<&str> = prog.surface.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["T", "N", "L", "S"]);
    }

    #[test]
    fn an_edit_changes_the_value_chosen_and_nothing_else() {
        let rows: &[(&str, Option<&str>, Value, &str)] = &[
            // the whole constant, its comment beside it
            ("N = 100  # euros\n", None, json!(200), "N = 200  # euros\n"),
            ("N = -1.5 # low\n", Some("-"), json!(2), "N = 2 # low\n"),
            ("N = 1\n# below\n", Some(""), json!(2), "N = 2\n# below\n"),
            ("L = [\n  \"a\",  # first\n]  # all\n", None, json!(["b"]), "L = [\"b\"]  # all\n"),
            ("T = {a: 1}\n", None, json!({}), "T = {}\n"),
            // a row, the last one with its comment
            ("T = {\n  a: 1,  # one\n  b: 2   # two\n}\n", Some("b"), json!(3), "T = {\n  a: 1,  # one\n  b: 3   # two\n}\n"),
            // rows named `-` and empty
            (r#"T = {"-": "none", "": "empty"}"#, Some("-"), json!("P9"), r#"T = {"-": "P9", "": "empty"}"#),
            (r#"T = {"-": "none", "": "empty"}"#, Some(""), json!("P9"), r#"T = {"-": "none", "": "P9"}"#),
            (r#"T = {"a/map/b": 1}"#, Some("a/map/b"), json!(2), r#"T = {"a/map/b": 2}"#),
            // a rule of a mapping
            (
                "M = {id: \"n\", lines: {each: \"items\", map: {sku: \"art\",  # code\n  qty: \"q\"}}}\n",
                Some("lines/map/sku"),
                json!("code"),
                "M = {id: \"n\", lines: {each: \"items\", map: {sku: \"code\",  # code\n  qty: \"q\"}}}\n",
            ),
            // a new row
            ("T = {a: 1}  # t\n", Some("b"), json!(2), "T = {a: 1, \"b\": 2}  # t\n"),
            ("T = {a: 1, }\n", Some("b"), json!(2), "T = {a: 1, \"b\": 2 }\n"),
            ("T = {}\n", Some("b"), json!(2), "T = {\"b\": 2}\n"),
            ("T = {\n  a: 1, b: 2\n}\n", Some("c"), json!(3), "T = {\n  a: 1, b: 2, \"c\": 3\n}\n"),
            ("T = {\n    a: 1,\n    b: 2  # two\n}\n", Some("c"), json!(3), "T = {\n    a: 1,\n    b: 2,  # two\n    \"c\": 3\n}\n"),
            ("T = {\n  a: 1,\n  b: 2,  # two\n}\n", Some("c"), json!(3), "T = {\n  a: 1,\n  b: 2,  # two\n  \"c\": 3,\n}\n"),
            ("T = {\n\ta: {\n\t\tx: 1\n\t}\n}\n", Some("c"), json!(3), "T = {\n\ta: {\n\t\tx: 1\n\t},\n\t\"c\": 3\n}\n"),
            ("T = {\r\n  a: 1  # one\r\n}\r\n", Some("c"), json!(3), "T = {\r\n  a: 1,  # one\r\n  \"c\": 3\r\n}\r\n"),
            ("T = {\n  a: 1,\n  b: 2}  # t\n", Some("c"), json!(3), "T = {\n  a: 1,\n  b: 2,\n  \"c\": 3}  # t\n"),
            // a value that is there already, however it is written
            ("N = 1.50\n", None, json!(1.5), "N = 1.50\n"),
            ("T = {a: \"x\"}\n", Some("a"), json!("x"), "T = {a: \"x\"}\n"),
            ("T = {a: {b: 1}}\n", Some("a"), json!({"b": 1}), "T = {a: {b: 1}}\n"),
        ];
        for (src, key, value, out) in rows {
            let name = &src[..1];
            assert_eq!(set_literal(src, name, *key, value).as_deref(), Ok(*out), "{src:?} {key:?}");
            assert_eq!(get_literal(out, name, *key).as_ref().and_then(Value::as_f64), value.as_f64(), "{out:?}");
        }
    }

    #[test]
    fn a_key_names_one_value_or_is_refused() {
        let table = json!({"-": 1, "lines": {"map": {"sku": "a"}}, "x/map/y": 2});
        assert_eq!(Part::of(&table, None), Ok(Part::Whole));
        assert_eq!(Part::of(&table, Some("-")), Ok(Part::Row("-")));
        assert_eq!(Part::of(&table, Some("")), Ok(Part::Whole));
        assert_eq!(Part::of(&table, Some("x/map/y")), Ok(Part::Row("x/map/y")));
        assert_eq!(Part::of(&table, Some("lines/map/sku")), Ok(Part::Rule("lines", "sku")));
        assert_eq!(Part::of(&table, Some("new")), Ok(Part::Row("new")));
        assert_eq!(Part::of(&json!(1), Some("-")), Ok(Part::Whole));
        let refused = r#"no rule "qty" in the mapping of "lines""#.to_string();
        assert_eq!(set_literal("M = {lines: {map: {sku: \"a\"}}}\n", "M", Some("lines/map/qty"), &json!(1)), Err(refused));
        assert!(set_literal("N = 5\n", "N", Some("k"), &json!(1)).unwrap_err().contains("not a table"));
        // the audit names the whole constant by null, however it was asked
        assert_eq!(audit_key("N = 5\n", "N", Some("-")), Value::Null);
        assert_eq!(audit_key("N = 5\n", "N", None), Value::Null);
        assert_eq!(audit_key("T = {\"-\": 1}\n", "T", Some("-")), json!("-"));
    }

    /// Every value of every constant of every `.vjs` of the repository takes
    /// a new value and back: each edit changes the text of that value alone,
    /// so the way back gives the file as it was, byte for byte, wherever the
    /// file writes the value as JSON does.
    #[test]
    fn every_value_of_the_repository_is_edited_and_put_back() {
        fn files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let (path, name) = (entry.path(), entry.file_name());
                let skipped = ["target", "node_modules", "third_party", ".git"];
                if entry.file_type().is_ok_and(|t| t.is_dir()) && !skipped.iter().any(|s| name == *s) {
                    files(&path, out);
                } else if path.extension().is_some_and(|e| e == "vjs") {
                    out.push(path);
                }
            }
        }
        /// Other values of the same kind: a constant may be a subject or a
        /// window, which not every text is.
        fn others(old: &Value) -> [Value; 2] {
            match old {
                Value::String(s) => [json!(format!("{s}x")), json!(format!("1{s}"))],
                Value::Number(n) => [json!(n.as_f64().unwrap() + 1.0), json!(1)],
                Value::Bool(b) => [json!(!b), json!(!b)],
                _ => [json!([old]), json!({"other": old})],
            }
        }
        let mut paths = Vec::new();
        files(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".."), &mut paths);
        let (mut edited, mut same) = (0, 0);
        for path in paths {
            let src = std::fs::read_to_string(&path).unwrap();
            let Ok(prog) = parse(&src) else { continue };
            let toks = lex(&src).unwrap();
            for entry in &prog.surface {
                let mut keys = vec![None];
                for (row, value) in entry.value.as_object().into_iter().flatten() {
                    keys.push(Some(row.clone()));
                    let rules = value["map"].as_object().into_iter().flatten();
                    keys.extend(rules.map(|(field, _)| Some(format!("{row}/map/{field}"))));
                }
                for key in keys {
                    let (name, key) = (entry.name.as_str(), key.as_deref());
                    let at = format!("{} {name} {key:?}", path.display());
                    let old = get_literal(&src, name, key).expect("a value");
                    let part = Part::of(&entry.value, key).unwrap();
                    let (from, to) = span_of(&src, &toks, entry, part).unwrap().expect("a span");
                    let with = |v: &Value| format!("{}{v}{}", &src[..from], &src[to..]);
                    let (new, edit) = others(&old)
                        .into_iter()
                        .find_map(|v| set_literal(&src, name, key, &v).ok().map(|out| (v, out)))
                        .unwrap_or_else(|| panic!("{at}: no other value loads"));
                    assert_eq!(edit, with(&new), "{at}");
                    let back = set_literal(&edit, name, key, &old).expect("edits back");
                    assert_eq!(back, with(&old), "{at}");
                    same += usize::from(back == src);
                    edited += 1;
                }
            }
        }
        println!("{same} of {edited} values put back byte for byte");
        assert!(edited > 50 && same * 2 > edited, "{same} of {edited}");
    }

    #[test]
    fn a_branch_names_each_statement_that_acts() {
        let src = "OUT = \"vx.big.out\"\nif n > 1:\n  invoke refund(id: id)\n  remember id for \"30d\"\n  r = invoke score(id: id)\n  n = 1\n  emit OUT, {id: id}, {key: id, headers: {\"X-A\": \"y\"}}\nelif n > 2:\n  emit OUT, {}, opts\nelif n > 3:\n  emit OUT, {}, {key: null, headers: {}}\nend\n";
        let prog = parse(src).unwrap();
        let then: Vec<Value> = flow_rules(&prog, src, &prog.surface).iter().map(|r| r["then"].clone()).collect();
        assert_eq!(
            then,
            [
                json!(["invoke refund", "remember", "invoke score", "→ vx.big.out (key, headers)"]),
                json!(["→ vx.big.out (options)"]),
                json!(["→ vx.big.out"]),
            ]
        );
    }

    #[test]
    fn set_literal_constant_and_table_entry_and_list() {
        let src = "T = {\"haute\": \"P2\", \"basse\": \"P4\"}\nN = 250\nL = [\"P1\", \"P2\"]\nemit \"vx.t\", {n: N}\n";
        let s1 = set_literal(src, "N", None, &json!(999)).unwrap();
        assert!(s1.contains("N = 999"));
        let s2 = set_literal(&s1, "T", Some("haute"), &json!("P9")).unwrap();
        assert!(s2.contains("\"haute\": \"P9\""));
        assert!(s2.contains("\"basse\": \"P4\""));
        let s3 = set_literal(&s2, "L", None, &json!(["P1"])).unwrap();
        assert!(s3.contains("L = [\"P1\"]"));
        // and the result still runs
        let emits = eval_flow(&s3, json!({})).unwrap();
        assert_eq!(emits[0].1["n"], 999);
        // Adding a NEW key to an existing table is a data extension (N1): it
        // inserts span-exact and still parses/runs.
        let s4 = set_literal(&s2, "T", Some("bloquante"), &json!("P1")).unwrap();
        assert!(s4.contains("\"bloquante\": \"P1\""));
        assert!(s4.contains("\"haute\": \"P9\"")); // existing entries intact
        eval_flow(&s4, json!({})).unwrap();
        // …but only a table can gain a key — a constant or a list cannot, and a
        // missing literal is still an error.
        assert!(set_literal(src, "N", Some("bloquante"), &json!("x")).is_err());
        assert!(set_literal(src, "L", Some("bloquante"), &json!("x")).is_err());
        assert!(set_literal(src, "NOPE", None, &json!(1)).is_err());
    }

    /// A JSON escape spelled out: a backslash, a u, four hex digits.
    fn esc(hex: &str) -> String {
        format!("{}u{hex}", '\\')
    }

    #[test]
    fn an_error_in_an_fstring_says_the_line_it_is_on() {
        let e = parse("x = 1\ny = 2\nz = f\"{x ?? \"C:\\q\"}\"\n").err().unwrap();
        assert!(e.starts_with("line 3: unknown escape"), "{e}");
        let e = parse("x = 1\n\nz = f\"a {x +} b\"\n").err().unwrap();
        assert!(e.starts_with("line 3: "), "{e}");
        // what the f-string's {…} holds still runs
        assert_eq!(one_emit("a = 2\nz = f\"{a + 1}{{x}}\"\nemit \"vx.t\", {z: z}\n", json!({})), json!({"z": "3{x}"}));
    }

    #[test]
    fn a_table_gains_a_key_whatever_its_text_holds() {
        // an escape JSON does not read, bare keys, and a brace in a comment after it
        let src = "T = {\"a\": \"x\\{y\", b: \"}\"}  # rows like {a: b}\n";
        let out = set_literal(src, "T", Some("c"), &json!("z")).unwrap();
        assert_eq!(get_literal(&out, "T", None).unwrap(), json!({"a": "x{y", "b": "}", "c": "z"}));
        assert!(out.ends_with("# rows like {a: b}\n"), "{out}");
        let empty = set_literal("T = {}\n", "T", Some("k"), &json!(1)).unwrap();
        assert_eq!(get_literal(&empty, "T", None).unwrap(), json!({"k": 1}));
        assert!(set_literal("N = 5\n", "N", Some("k"), &json!(1)).unwrap_err().contains("not a table"));
    }

    #[test]
    fn a_literal_set_live_reads_back_as_it_was_set() {
        // `set_literal` writes JSON: a CR, a control character, a quote and a
        // backslash come back as they were set, not as their letter.
        for v in ["a\r\nb", "\u{1}bell", "say \"hi\"", "back\\slash", "tab\there", "é😀"] {
            let src = set_literal("V = \"x\"\nemit \"vx.t\", {v: V}\n", "V", None, &json!(v)).unwrap();
            assert_eq!(one_emit(&src, json!({}))["v"], v, "{src}");
        }
        // JSON's escapes written by hand, in a string and in an f-string.
        let src = format!(
            "emit \"vx.t\", {{a: \"{e}{pair}\\/\\b\\f\", b: f\"{e}\\{{x\\}}\"}}",
            e = esc("00e9"),
            pair = esc("d83d") + &esc("de00"),
        );
        let p = one_emit(&src, json!({}));
        assert_eq!(p["a"], "é😀/\u{8}\u{c}");
        assert_eq!(p["b"], "é{x}");
        // An escape that stands for nothing says how a backslash is written.
        let e = eval_flow("emit \"vx.t\", {v: \"C:\\qa\"}", json!({})).unwrap_err();
        assert!(e.contains("line 1") && e.contains("unknown escape \\q") && e.contains("\\\\"), "{e}");
        // A surrogate alone, or a \u without its four digits.
        for bad in [esc("d83d") + "x", esc("de00"), esc("12") + "\""] {
            let e = eval_flow(&format!("emit \"vx.t\", {{v: \"{bad}\"}}"), json!({})).unwrap_err();
            assert!(e.contains("\\u"), "{bad}: {e}");
        }
    }

    /// A system to call on 127.0.0.1. It answers each request with what
    /// `reply` gives for its URL (a status, a body, a delay in ms), and keeps
    /// what it was sent: the method and URL, then each header.
    fn system(reply: fn(&str) -> (u16, &'static str, u64)) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let url = format!("http://{}", server.server_addr().to_ip().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = seen.clone();
        std::thread::spawn(move || {
            for request in server.incoming_requests() {
                let mut sent = format!("{} {}", request.method(), request.url());
                for h in request.headers() {
                    sent.push_str(&format!("\n{}: {}", h.field, h.value));
                }
                kept.lock().unwrap().push(sent.to_ascii_lowercase());
                // each answer on a thread of its own: a slow one holds up no other
                std::thread::spawn(move || {
                    let (status, body, delay) = reply(request.url());
                    std::thread::sleep(std::time::Duration::from_millis(delay));
                    let json = "Content-Type: application/json".parse::<tiny_http::Header>().unwrap();
                    let answer = tiny_http::Response::from_string(body).with_status_code(status).with_header(json);
                    let _ = request.respond(answer);
                });
            }
        });
        (url, seen)
    }

    /// A project whose service `get_order` answers from `url`, with `extra`
    /// settings; its token is a secret.
    fn declared(name: &str, url: &str, extra: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vejas-answers-{name}-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        let declaration = r#"driver "http-rpc"
BASE_URL = "@URL@"
URL = "{BASE_URL}/orders/{id}"
HEADERS = {Authorization: f"Bearer {secret("orders/token")}"}
"#
        .replace("@URL@", url)
            + extra;
        std::fs::write(root.join("services").join("get_order.vjs"), declaration).unwrap();
        root
    }

    fn live(root: PathBuf) -> Engine {
        let store = MapStore([("orders/token".to_string(), "s3cr3t-token".to_string())].into());
        Engine::with_secrets(root, "default".into(), Arc::new(store))
    }

    /// The error of a run that must fail.
    fn failed(run: Result<Ctx, String>) -> String {
        match run {
            Err(e) => e,
            Ok(ctx) => panic!("the run did not fail: {:?}", ctx.emits),
        }
    }

    /// A store that says it has nothing, and counts what it was asked.
    struct Asked(Arc<std::sync::atomic::AtomicUsize>);

    impl crate::secrets::SecretStore for Asked {
        fn kind(&self) -> &'static str {
            "asked"
        }
        fn get(&self, reference: &str) -> Result<String, String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(format!("no secret {reference}"))
        }
    }

    #[test]
    fn an_id_of_19_digits_goes_into_a_url_whole() {
        let (url, seen) = system(|_| (200, "{}", 0));
        let prog = parse("o = invoke get_order(id: event.id + 0)\n").unwrap();
        let root = declared("digits", &url, "");
        run(&prog, &json!({"id": 1234567890123456789u64}), &mut live(root)).unwrap();
        let sent = seen.lock().unwrap()[0].clone();
        assert!(sent.starts_with("get /orders/1234567890123456789\n"), "{sent}");
    }

    #[test]
    fn a_declaration_is_read_once_and_on_the_budget_of_its_caller() {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let root = declared("once", "http://127.0.0.1:9", "");
        let mut engine = Engine::with_secrets(root, "default".into(), Arc::new(Asked(asked.clone())));
        let prog = parse(
            "for n in [1, 2, 3]:\n    try:\n        o = invoke get_order(id: n)\n    catch e:\n        \
             emit \"vx.t\", {e: e.error, s: e.service}\n    end\nend\n",
        )
        .unwrap();
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.emits.len(), 3);
        assert_eq!(ctx.emits[0], ctx.emits[2], "each invoke fails as the first did");
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        // the settings' steps are the run's
        let settings = "LIST = split(\"a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a\", \",\")\nfor x in LIST:\n    for y in LIST:\n        n = x\n    end\nend\n";
        let prog = parse("o = invoke get_order(id: 1)\n").unwrap();
        let spent = |extra: &str| {
            let mut engine = live(declared(&format!("steps{}", extra.len()), "http://127.0.0.1:9", extra));
            failed(run(&prog, &json!({}), &mut engine));
            engine.spent()
        };
        assert!(spent(settings) > spent("") + 500, "{} {}", spent(settings), spent(""));
    }

    #[test]
    fn a_run_past_its_time_calls_nothing_and_may_be_tried_again() {
        let (url, calls) = system(|_| (200, "{}", 0));
        let mut engine = live(declared("time", &url, ""));
        engine.allow(std::time::Duration::ZERO);
        engine.remember_in(Some(Arc::new(Remembered(std::sync::Mutex::new(Vec::new())))));
        for (code, what) in [
            ("o = invoke get_order(id: 1)\n", "get_order"),
            ("x = seen(\"k\")\n", "seen"),
            ("remember \"k\" for \"1d\"\n", "remember"),
            ("x = secret(\"orders/token\")\n", "secret"),
        ] {
            let e = failed(run(&parse(code).unwrap(), &json!({}), &mut engine));
            assert_eq!(e, format!("the run has taken more than 0 s: {what} is not called"));
            assert!(engine.take_failure().is_some_and(|f| f.retry && !f.holds()));
        }
        assert!(calls.lock().unwrap().is_empty());
        engine.allow(std::time::Duration::from_secs(60));
        run(&parse("o = invoke get_order(id: 1)\n").unwrap(), &json!({}), &mut engine).unwrap();
    }

    #[test]
    fn a_field_read_on_a_list_and_a_name_are_paid_for() {
        let name = "f".repeat(64 * 1024);
        let code = format!("x = event.list.{name}\ny = [1].{name}\n{name} = 1\nz = {name}\n");
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let list: Vec<Value> = (0..100).map(|_| json!({})).collect();
        run(&parse(&code).unwrap(), &json!({"list": list}), &mut engine).unwrap();
        assert!(engine.spent() > 101 * 64, "{}", engine.spent());
    }

    #[test]
    fn a_statement_is_shown_from_where_it_starts_to_where_the_next_does() {
        let src = "a = one b = a + two LAST = 1\nif b > 1:\n    emit \"vx.t\", {b: b}  # sent\nend\n\n# the next\nLIMIT = 3\nc = LIMIT\n";
        let shape = flow_shape(&parse(src).unwrap(), src, &[]);
        let code: Vec<&str> = shape["steps"].as_array().unwrap().iter().map(|s| s["code"].as_str().unwrap()).collect();
        assert_eq!(code, ["one", "a + two", "if b > 1:\n    emit \"vx.t\", {b: b}  # sent\nend", "LIMIT"]);
    }

    #[test]
    fn a_flow_reads_what_a_service_answers() {
        let (url, seen) = system(|_| (200, r#"{"total": 42}"#, 0));
        let mut engine = live(declared("reads", &url, ""));
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        engine.carry(crate::trace::Context::parse(tp, None));
        let prog = parse(
            "o = invoke get_order(id: event.id)\nemit \"vx.t\", {status: o.status, total: o.body.total, kind: o.headers[\"content-type\"]}\n",
        )
        .unwrap();
        let ctx = run(&prog, &json!({"id": "A/1"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"status": 200, "total": 42, "kind": "application/json"}));
        let sent = seen.lock().unwrap()[0].clone();
        assert!(sent.starts_with("get /orders/a%2f1\n"), "{sent}");
        assert!(sent.contains("\nauthorization: bearer s3cr3t-token"), "{sent}");
        assert!(sent.contains("\ntraceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-"), "{sent}");
        assert_eq!(engine.service_makes("get_order").unwrap(), ["status", "body", "headers"]);
    }

    #[test]
    fn a_service_that_gives_no_answer_fails_the_run_and_says_what_comes_next() {
        let (url, _) = system(|path| match path {
            p if p.ends_with("/down") => (503, r#"{"error":"down"}"#, 0),
            p if p.ends_with("/gone") => (404, "", 0),
            p if p.ends_with("/slow") => (200, "{}", 600),
            _ => (200, "{}", 0),
        });
        let prog = parse("o = invoke get_order(id: event.id)\nemit \"vx.t\", {s: o.status}\n").unwrap();
        let mut engine = live(declared("fails", &url, "ATTEMPTS = 2\nDELAY_MS = 250\nTIMEOUT_MS = 200\n"));
        let e = failed(run(&prog, &json!({"id": "down"}), &mut engine));
        assert_eq!(e, "get_order: HTTP 503: {\"error\":\"down\"}");
        let f = engine.take_failure().unwrap();
        assert!(f.retry && !f.timed_out, "{f:?}");
        assert_eq!((f.attempts, f.delay), (2, std::time::Duration::from_millis(250)));
        assert_eq!(failed(run(&prog, &json!({"id": "gone"}), &mut engine)), "get_order: HTTP 404");
        assert!(!engine.take_failure().unwrap().retry, "a 404 is not tried again");
        assert_eq!(failed(run(&prog, &json!({"id": "slow"}), &mut engine)), "get_order: timeout after 200 ms");
        let f = engine.take_failure().unwrap();
        assert!(f.retry && f.timed_out, "{f:?}");
        // A run that gets its answer leaves no failure behind.
        run(&prog, &json!({"id": "ok"}), &mut engine).unwrap();
        assert!(engine.take_failure().is_none());
        // A status the service lists is an answer the flow decides on.
        let mut engine = live(declared("answers", &url, "ANSWERS = [200, 404]\n"));
        assert_eq!(run(&prog, &json!({"id": "gone"}), &mut engine).unwrap().emits[0].1, json!({"s": 404}));
        // Nothing listens: a later delivery may get through.
        let mut engine = live(declared("network", "http://127.0.0.1:9", ""));
        let e = failed(run(&prog, &json!({"id": "x"}), &mut engine));
        assert!(e.starts_with("get_order: network: "), "{e}");
        assert!(engine.take_failure().unwrap().retry);
        // An argument the URL does not take is an error, not a request without it.
        let typo = parse("o = invoke get_order(id: 1, idd: 2)\n").unwrap();
        let e = failed(run(&typo, &json!({}), &mut live(declared("typo", &url, ""))));
        assert!(e.contains("idd appears nowhere"), "{e}");
    }

    #[test]
    fn an_error_quotes_an_amount_read_by_a_path_that_names_no_credential() {
        let event = json!({
            "status": "12.50",
            "password": "Kr41-told-0041-abcdefgh",
            "note": "x".repeat(60),
            "rows": [1, 2],
            "doc": {"a": 1},
        });
        for (flow, told) in [
            ("x = event.status.value", "\"12.50\""),
            ("x = event[\"status\"].value", "\"12.50\""),
            ("x = password.value", "a text of 23 characters"),
            ("x = event[\"password\"].value", "a text of 23 characters"),
            ("p = \"status\"\nx = event[p].value", "a text of 5 characters"),
            ("x = lower(status).value", "a text of 5 characters"),
            ("x = note.value", "a text of 60 characters"),
            ("emit rows, {}", "a list of 2"),
            ("emit doc, {}", "a document of 1 field"),
            ("emit event.doc.a, {}", "1"),
            ("emit \"vx.a\", {}, {key: rows}", "a list of 2"),
            ("emit \"vx.a\", {}, {time: password}", "a text of 23 characters"),
        ] {
            let error = failed(run(&parse(&format!("{flow}\n")).unwrap(), &event, &mut Engine::shadow(".".into(), "default".into())));
            assert!(error.ends_with(&format!(" {told}")), "{flow}: {error}");
        }
    }

    #[test]
    fn a_run_that_is_shown_calls_no_system() {
        let (url, seen) = system(|_| (200, "{}", 0));
        let root = declared("shown", &url, "");
        std::fs::write(root.join("services").join("post_it.vjs"), "driver \"http-out\"\nURL = \"http://x\"\n").unwrap();
        let prog = parse("o = invoke get_order(id: event.id)\nemit \"vx.t\", {s: o.status}\n").unwrap();
        let mut engine = Engine::shadow(root.clone(), "default".into());
        let e = failed(run(&prog, &json!({"id": "A1"}), &mut engine));
        assert!(e.starts_with("get_order(id: \"A1\") answers from a system") && e.contains("calls none"), "{e}");
        assert!(seen.lock().unwrap().is_empty(), "the system was called");
        // the run names the call it could not make, so a comparison leaves it out
        assert_eq!(engine.take_unrecorded().as_deref(), Some("get_order(id: \"A1\")"));
        assert!(!engine.made_a_call());
        // an argument the service does not take is what a shown run reports
        let typo = parse("o = invoke get_order(idd: event.id)\n").unwrap();
        let e = failed(run(&typo, &json!({"id": "A1"}), &mut engine));
        assert_eq!(e, "get_order: the argument idd appears nowhere in its URL");
        assert!(engine.take_unrecorded().is_none());
        // Only a driver that answers can stand behind a service.
        let e = failed(run(&parse("o = invoke post_it(a: 1)\n").unwrap(), &json!({}), &mut live(root)));
        assert!(e.contains("declares driver \"http-out\", which answers no call"), "{e}");
    }

    #[test]
    fn what_a_flow_passes_comes_back_with_the_answer() {
        let (url, _) = system(|_| (200, r#"{"total": 42}"#, 0));
        let mut engine = live(declared("merge", &url, ""));
        let prog = parse("invoke get_order(id: event.ref)\nemit \"vx.t\", {id: id, s: status, total: body.total}\n").unwrap();
        let ctx = run(&prog, &json!({"ref": "X1"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"id": "X1", "s": 200, "total": 42}));
        assert!(engine.made_a_call());
    }

    #[test]
    fn a_call_follows_no_redirect() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let url = format!("http://{}", server.server_addr().to_ip().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = seen.clone();
        let elsewhere = format!("Location: {url}/elsewhere").parse::<tiny_http::Header>().unwrap();
        std::thread::spawn(move || {
            for request in server.incoming_requests() {
                kept.lock().unwrap().push(request.url().to_string());
                let _ = request.respond(tiny_http::Response::empty(302).with_header(elsewhere.clone()));
            }
        });
        let prog = parse("o = invoke get_order(id: event.id)\n").unwrap();
        let mut engine = live(declared("redirect", &url, ""));
        assert_eq!(failed(run(&prog, &json!({"id": "A1"}), &mut engine)), "get_order: HTTP 302");
        assert!(!engine.take_failure().unwrap().retry);
        assert_eq!(*seen.lock().unwrap(), ["/orders/A1"]);
    }

    #[test]
    fn a_call_error_shows_no_secret_its_system_echoes() {
        crate::secrets::hand_out("s3cr3t-token");
        let (url, _) = system(|_| (401, r#"{"error": "bad token s3cr3t-token"}"#, 0));
        let prog = parse("o = invoke get_order(id: event.id)\n").unwrap();
        let e = failed(run(&prog, &json!({"id": "A1"}), &mut live(declared("echo", &url, ""))));
        assert!(e.starts_with("get_order: HTTP 401") && !e.contains("s3cr3t-token"), "{e}");
    }

    #[test]
    fn a_declaration_holds_settings_and_a_secret_its_store_lacks_is_not_tried_again() {
        let (url, seen) = system(|_| (200, "{}", 0));
        let root = declared("settings", &url, "");
        let services = root.join("services");
        std::fs::write(services.join("loops.vjs"), "driver \"http-rpc\"\nURL = \"http://x/{id}\"\nX = invoke loops(id: 1)\n").unwrap();
        std::fs::write(
            services.join("locked.vjs"),
            format!("driver \"http-rpc\"\nURL = \"{url}/{{id}}\"\nHEADERS = {{Authorization: secret(\"missing/key\")}}\n"),
        )
        .unwrap();
        // a declaration that invokes is refused, never run
        let mut engine = live(root.clone());
        let e = failed(run(&parse("o = invoke loops(id: 1)\n").unwrap(), &json!({}), &mut engine));
        assert!(e.contains("its file holds settings, and invokes and emits nothing"), "{e}");
        // a secret the store says it does not have: no delivery gives it (a
        // store that does not answer: what_the_runtime_did_not_give_...)
        let e = failed(run(&parse("o = invoke locked(id: 1)\n").unwrap(), &json!({}), &mut engine));
        assert!(e.contains("missing/key") && e.contains("not found"), "{e}");
        let f = engine.take_failure().unwrap();
        assert!(!f.retry && !f.timed_out && f.service == "locked", "{f:?}");
        assert!(seen.lock().unwrap().is_empty());
    }

    #[test]
    fn a_check_reads_what_a_flow_calls_without_running_it() {
        let (url, _) = system(|_| (200, "{}", 0));
        let root = declared("check", &url, "");
        let services = root.join("services");
        std::fs::write(services.join("tag.vjs"), "t = x\n").unwrap();
        std::fs::write(services.join("enrich.vjs"), "o = invoke get_order(id: 1)\n").unwrap();
        let mut engine = Engine::shadow(root.clone(), "default".into());
        let flow = parse("o = invoke get_order(idd: 1)\np = invoke get_order(id: 1, BASE_URL: \"h\")\ninvoke tag(x: 1)\n").unwrap();
        assert_eq!(
            engine.check_invokes(&flow),
            [
                "invoke get_order: the argument idd appears nowhere in its URL",
                "invoke get_order: the argument BASE_URL has the name of a setting of the service",
            ]
        );
        assert!(engine.reaches_system(&flow));
        assert!(!engine.reaches_system(&parse("invoke tag(x: 1)\n").unwrap()));
        assert!(engine.reaches_system(&parse("invoke enrich(x: 1)\n").unwrap()), "through a service of code");
        assert!(engine.check_invokes(&parse("o = invoke get_order(id: 1)\n").unwrap()).is_empty());
    }

    #[test]
    fn an_engine_picks_up_a_service_edit_once_its_cache_is_old_enough() {
        let root = std::env::temp_dir().join(format!("vejas-refresh-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("tag.vjs"), "t = 1\n").unwrap();
        let prog = parse("invoke tag(x: 1)\nemit \"vx.t\", {t: t}\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        let t = |engine: &mut Engine| run(&prog, &json!({}), engine).unwrap().emits[0].1["t"].clone();
        assert_eq!(t(&mut engine), 1);
        std::fs::write(root.join("services").join("tag.vjs"), "t = 2\n").unwrap();
        engine.refresh(std::time::Duration::from_secs(3600));
        assert_eq!(t(&mut engine), 1, "loaded less than an hour ago");
        engine.refresh(std::time::Duration::ZERO);
        assert_eq!(t(&mut engine), 2);
    }

    struct MapStore(std::collections::HashMap<String, String>);
    impl crate::secrets::SecretStore for MapStore {
        fn kind(&self) -> &'static str { "map" }
        fn get(&self, r: &str) -> Result<String, String> {
            self.0.get(r).cloned().ok_or_else(|| format!("secret {r:?} not found"))
        }
    }

    #[test]
    fn an_emit_outside_the_root_fails_the_run() {
        let prog = parse("emit f\"vx.{t}\", {a: 1}\nemit t2, {a: 1}\n").unwrap();
        let run_with = |t: &str, t2: &str| {
            let mut engine = Engine::live(std::env::temp_dir(), "default".into());
            run(&prog, &json!({"t": t, "t2": t2}), &mut engine).map(|ctx| ctx.emits.len())
        };
        assert_eq!(run_with("orders.eu-west_1", "vx.a"), Ok(2));
        for bad in ["a b", "a\tb", "a\nb", "a\r\nPUB b 0", "a\u{0}b", "a\u{a0}b"] {
            let err = run_with(bad, "vx.a").unwrap_err();
            assert!(err.contains("white space nor control character"), "{bad:?}: {err}");
        }
        let err = run_with("a", "elsewhere.x").unwrap_err();
        assert_eq!(err, "emit \"elsewhere.x\": a subject begins with vx. (VEJAS_SUBJECT_ROOT)");
    }

    #[test]
    fn what_a_flow_says_of_its_subjects_is_looked_at_when_it_loads() {
        let refused = |src: &str| parse(src).map(|_| ()).unwrap_err();
        assert_eq!(
            refused("source \"vx.a\"\n\nemit \"orders.out\", {}\n"),
            "line 3: emit \"orders.out\": a subject begins with vx. (VEJAS_SUBJECT_ROOT)"
        );
        for src in [
            "emit f\"orders.{x}\", {}",
            "emit f\"orders.out\", {}",
            "emit f\"vx.a b.{x}\", {}",
            "emit f\"vx..{x}\", {}",
            "emit f\"vx.*.{x}\", {}",
            "OUT = \"orders.out\"\nemit OUT, {}",
            "for x in items:\n    if x:\n        emit \"vx.*\", {}\n    end\nend",
            "source \"orders.>\"",
            "source \"vx.>.a\"",
            "api \"FETCH /x\"",
            "api \"GET  /x\"",
            "api \"GET x\"",
            "api \"GET /x/{}\"",
            "api \"GET /x/a{id}\"",
        ] {
            refused(src);
        }
        for src in [
            "source \"vx.*.in\"\napi \"PATCH /a/{id}/b/\"",
            "api \"GET /\"\nemit f\"vx.region.{x}\", {}\nemit f\"{x}.y\", {}\nemit x, {}",
            "OUT = \"orders.out\"\nOUT = event.to\nemit OUT, {}",
        ] {
            assert!(parse(src).unwrap().warnings.is_empty(), "{src}");
        }
        let prog = parse("source \"vx.a.>\"\nif n < 3:\n    emit \"vx.a.again\", {n: n + 1}\nend\nemit \"vx.b\", {}\n").unwrap();
        assert_eq!(
            prog.warnings,
            ["line 3: this emit is read by the flow itself: each run starts another unless a condition ends it"]
        );
    }

    #[test]
    fn shadow_never_sees_a_secret_value() {
        let mut map = std::collections::HashMap::new();
        map.insert("a/b".to_string(), "s3cret".to_string());
        let store = std::sync::Arc::new(MapStore(map));
        let shadow = std::sync::Arc::new(crate::secrets::RedactedStore::new(store));
        let prog = parse("v = secret(\"a/b\")\nemit \"vx.o\", {v: v, up: upper(v)}\n").unwrap();
        let mut engine = Engine::with_secrets(std::env::temp_dir(), "default".into(), shadow.clone());
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        let shown = serde_json::to_string(&ctx.emits).unwrap() + &format!("{:?}", ctx.vars);
        assert!(!shown.contains("s3cret") && !shown.contains("S3CRET"), "{shown}");
        assert!(shown.contains("<secret:a/b>"), "{shown}");
        // fail-closed like a real run: a missing secret still aborts
        let prog = parse("v = secret(\"missing/x\")\n").unwrap();
        let mut engine = Engine::with_secrets(std::env::temp_dir(), "default".into(), shadow);
        assert!(run(&prog, &json!({}), &mut engine).is_err());
    }

    #[test]
    fn secret_resolves_and_fails_closed() {
        let mut m = std::collections::HashMap::new();
        m.insert("api/key".to_string(), "TOP-SECRET".to_string());
        let store = std::sync::Arc::new(MapStore(m));
        let prog = parse("k = secret(\"api/key\")\nemit \"vx.t\", {len: len(k), auth: len(k) > 0}").unwrap();
        // static reference is captured for the panel, value is not
        assert_eq!(prog.secret_refs, vec![("k".to_string(), "api/key".to_string())]);
        // NESTED references are captured too (a HEADERS doc with an f-string)
        let nested = parse(
            "HEADERS = {\"Authorization\": f\"Bearer {secret(\"reglyze/api_token\")}\"}\n",
        )
        .unwrap();
        assert_eq!(
            nested.secret_refs,
            vec![("HEADERS".to_string(), "reglyze/api_token".to_string())]
        );
        let mut eng = Engine::with_secrets(std::env::temp_dir(), "default".into(), store.clone());
        let ctx = run(&prog, &json!({}), &mut eng).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"len": 10, "auth": true}));
        // missing secret fails closed
        let bad = parse("k = secret(\"nope/x\")\nemit \"vx.t\", {k: k}").unwrap();
        let mut eng2 = Engine::with_secrets(std::env::temp_dir(), "default".into(), store);
        match run(&bad, &json!({}), &mut eng2) {
            Err(e) => assert!(e.contains("not found")),
            Ok(_) => panic!("expected fail-closed on missing secret"),
        }
    }

    #[test]
    fn invoke_capture_and_merge_and_exports() {
        let root = std::env::temp_dir().join(format!("vejas-test-{}", std::process::id()));
        let svc_default = root.join("services");
        let pkg = root.join("packages").join("billing");
        std::fs::create_dir_all(&svc_default).unwrap();
        std::fs::create_dir_all(pkg.join("services")).unwrap();
        std::fs::write(svc_default.join("double.vjs"), "twice = n * 2\n").unwrap();
        std::fs::write(pkg.join("services").join("fmt.vjs"), "label = f\"<{x}>\"\n").unwrap();
        std::fs::write(pkg.join("services").join("secret.vjs"), "y = 1\n").unwrap();
        std::fs::write(pkg.join("package.vjs"), "ENABLED = true\nEXPORTS = [\"fmt\"]\n").unwrap();

        let mut engine = Engine::live(root.clone(), "default".into());
        // merge form
        let prog = parse("invoke double(n: 21)\nemit \"vx.t\", {t: twice}").unwrap();
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1["t"], 42);
        // capture form + cross-package exported
        let prog2 = parse("d = invoke billing:fmt(x: \"ok\")\nemit \"vx.t\", {l: d.label}").unwrap();
        let ctx2 = run(&prog2, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx2.emits[0].1["l"], "<ok>");
        // cross-package private -> denied
        let prog3 = parse("invoke billing:secret(a: 1)\n").unwrap();
        let err = match run(&prog3, &json!({}), &mut engine) {
            Err(e) => e,
            Ok(_) => panic!("expected exports denial"),
        };
        assert!(err.contains("not exported"), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn service_emits_propagate_and_pkg_context_switches() {
        let root = std::env::temp_dir().join(format!("vejas-test2-{}", std::process::id()));
        let pkg = root.join("packages").join("n");
        std::fs::create_dir_all(pkg.join("services")).unwrap();
        std::fs::write(pkg.join("services").join("inner.vjs"), "r = a + 1\n").unwrap();
        std::fs::write(
            pkg.join("services").join("outer.vjs"),
            "invoke inner(a: v)\nemit \"vx.deep\", {r: r}\n",
        )
        .unwrap();
        std::fs::write(pkg.join("package.vjs"), "EXPORTS = [\"outer\"]\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        // outer is exported; inner is private but called FROM WITHIN pkg n -> allowed
        let prog = parse("invoke n:outer(v: 9)\n").unwrap();
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.emits, vec![("vx.deep".to_string(), json!({"r": 10}))]);
        // a refused package: none of its services is called, by itself either
        std::fs::write(pkg.join("package.vjs"), "ENABLED = 1\nEXPORTS = [\"outer\"]\n").unwrap();
        for (caller, call) in [("default", "invoke n:outer(v: 9)\n"), ("n", "invoke inner(a: 1)\n")] {
            let mut engine = Engine::live(root.clone(), caller.into());
            let err = run(&parse(call).unwrap(), &json!({}), &mut engine).err().expect("refused");
            let said = "packages/n/package.vjs: ENABLED is true or false, not 1";
            assert_eq!(err.find(said).map(|_| ()), Some(()), "{err}");
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A run's steps, written short: `3` a line, `3>vx.s` an emit, `3<201` a
    /// respond, `3 caught` a failure a catch took, `enter p:s` a service
    /// starting, `p:s:2` a line in it, `...n` the steps left out.
    fn steps_of(engine: &mut Engine) -> Vec<String> {
        let steps = engine.take_steps().expect("the engine records steps");
        let one = |st: &Step| {
            let at = st.service.as_deref().map(|s| format!("{s}:")).unwrap_or_default();
            match &st.what {
                What::Line(l) => format!("{at}{l}"),
                What::Emit(l, subject) => format!("{at}{l}>{subject}"),
                What::Respond(l, status) => format!("{at}{l}<{status}"),
                What::Enter(_) => format!("enter {}", st.service.as_deref().unwrap_or("?")),
                What::Kept(..) => format!("kept {}", st.service.as_deref().unwrap_or("?")),
                What::Caught(l) => format!("{at}{l} caught"),
            }
        };
        let mut out: Vec<String> = steps.head().iter().map(one).collect();
        if steps.skipped() > 0 {
            out.push(format!("...{}", steps.skipped()));
        }
        out.extend(steps.tail().map(one));
        // `!`: the run failed on this statement
        if let (true, Some(last)) = (steps.failed(), out.last_mut()) {
            last.push('!');
        }
        out
    }

    #[test]
    fn steps_are_the_lines_a_run_went_through() {
        let src = [
            "LIMIT = 100",
            "# a comment",
            "total = amount * 2",
            "if total > LIMIT:",
            "  emit \"vx.big\", {t: total}",
            "elif total > 10:",
            "  emit \"vx.mid\", {t: total}",
            "else:",
            "  x = 1",
            "end",
            "for i in items:",
            "  n = i",
            "end",
            "doc = {",
            "  a: 1,",
            "  b: 2",
            "}",
            "",
            "respond 201, doc",
        ]
        .join("\n");
        let prog = parse(&src).unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        run(&prog, &json!({"amount": 30, "items": [1, 2]}), &mut engine).unwrap();
        // the surface constant on line 1 runs the same way every time: left out
        assert_eq!(steps_of(&mut engine), ["3", "4", "7>vx.mid", "11", "12", "12", "14", "19<201"]);
        // nothing is recorded unless asked
        engine.record_steps(false);
        run(&prog, &json!({"amount": 30, "items": []}), &mut engine).unwrap();
        assert!(engine.take_steps().is_none());
    }

    #[test]
    fn steps_name_the_service_a_line_is_in_and_its_version() {
        let root = std::env::temp_dir().join(format!("vejas-steps-{}", std::process::id()));
        let pkg = root.join("packages").join("billing");
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::create_dir_all(pkg.join("services")).unwrap();
        let double = "twice = n * 2\nhalf = n / 2\n";
        std::fs::write(root.join("services").join("double.vjs"), double).unwrap();
        std::fs::write(pkg.join("services").join("fmt.vjs"), "invoke inner(v: x)\nlabel = f\"<{r}>\"\n").unwrap();
        std::fs::write(pkg.join("services").join("inner.vjs"), "r = v\n").unwrap();
        std::fs::write(pkg.join("package.vjs"), "EXPORTS = [\"fmt\"]\n").unwrap();
        let prog = parse("invoke double(n: 4)\nd = invoke billing:fmt(x: twice)\nemit \"vx.t\", {l: d.label}\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        engine.record_steps(true);
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1["l"], "<8>");
        engine.record_steps(true);
        run(&prog, &json!({}), &mut engine).unwrap();
        let steps = engine.take_steps().unwrap();
        let version = steps.head().iter().find_map(|st| match &st.what {
            What::Enter(v) if st.service.as_deref() == Some("default:double") => Some(v.to_string()),
            _ => None,
        });
        assert_eq!(version, Some(crate::versions::hash_content(double)));
        // each service once, with its version: a reader finds a service's
        // code by it even when the step where it started was left out
        let services: Vec<(String, String)> =
            steps.services().iter().map(|(name, version)| (name.to_string(), version.to_string())).collect();
        assert_eq!(services.len(), 3, "{services:?}");
        assert_eq!(services[0], ("default:double".to_string(), crate::versions::hash_content(double)));
        assert_eq!(services[1].0, "billing:fmt");
        assert_eq!(services[2].0, "billing:inner");
        // a run that records no steps never hashes a service
        let mut quiet = Engine::live(root.clone(), "default".into());
        run(&prog, &json!({}), &mut quiet).unwrap();
        assert!(quiet.cache.values().all(|service| service.version.get().is_none()));
        engine.record_steps(true);
        run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(
            steps_of(&mut engine),
            [
                "1",
                "enter default:double",
                "default:double:1",
                "default:double:2",
                "2",
                "enter billing:fmt",
                "billing:fmt:1",
                "enter billing:inner",
                "billing:inner:1",
                "billing:fmt:2",
                "3>vx.t",
            ]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_long_run_keeps_its_first_and_last_steps() {
        let prog = parse("for i in items:\n  n = i\nend\nemit \"vx.done\", {n: n}\n").unwrap();
        let items: Vec<i32> = (0..1000).collect();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        run(&prog, &json!({"items": items}), &mut engine).unwrap();
        let steps = steps_of(&mut engine);
        // the `for`, a thousand times its body, the emit
        assert_eq!(steps.len(), STEPS_HEAD + 1 + STEPS_TAIL);
        assert_eq!(steps[..3], ["1", "2", "2"]);
        assert_eq!(steps[STEPS_HEAD], format!("...{}", 1002 - STEPS_HEAD - STEPS_TAIL));
        assert_eq!(steps.last().unwrap(), "4>vx.done");
    }

    #[test]
    fn a_failed_run_ends_on_the_statement_that_failed() {
        let prog = parse("a = 1\nfor i in items:\n  emit f\"vx.{i}\", {i: i}\nend\nb = 2\n").unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        let Err(err) = run(&prog, &json!({"items": ["ok", "not ok"]}), &mut engine) else {
            panic!("a subject with a space must fail the run");
        };
        assert!(err.contains("white space nor control character"), "{err}");
        assert_eq!(steps_of(&mut engine), ["1", "2", "3>vx.ok", "3!"]);

        let root = std::env::temp_dir().join(format!("vejas-failed-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("route.vjs"), "o = 1\nsubject = \"vx.bad subject\"\n").unwrap();
        std::fs::write(root.join("services").join("broken.vjs"), "emit lower(\"vx.bad subject\"), {}\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        let mut failed = |src: &str| {
            engine.record_steps(true);
            assert!(run(&parse(src).unwrap(), &json!({"a": true}), &mut engine).is_err(), "{src}");
            steps_of(&mut engine)
        };
        // the statement fails once an invoke in it has returned: the service's
        // steps came after its own, so it says it again
        assert_eq!(
            failed("a = 1\nemit (invoke route(o: 1)).subject, {a: a}\nb = 2\n"),
            ["1", "2", "enter default:route", "default:route:1", "default:route:2", "2!"]
        );
        // the service's statement failed: the run ends there, and the
        // statement that invoked it does not say it again
        assert_eq!(failed("r = invoke broken()\n"), ["1", "enter default:broken", "default:broken:1!"]);
        // nor does the block around a statement that failed
        assert_eq!(failed("if a:\n  emit lower(\"vx.bad subject\"), {}\nend\n"), ["1", "2!"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_status_is_a_whole_number_from_200_to_599() {
        let run_with_status = |status: Value| {
            let prog = parse("api \"GET /x\"\n\nrespond event.s, {}\n").unwrap();
            let mut engine = Engine::shadow(std::env::temp_dir(), "default".into());
            run(&prog, &json!({"s": status}), &mut engine).map(|ctx| ctx.response.map(|(code, _, _)| code))
        };
        for (status, code) in [(json!(200), 200), (json!(599), 599), (json!(404.0), 404), (json!("404"), 404)] {
            assert_eq!(run_with_status(status.clone()), Ok(Some(code)), "{status}");
        }
        for status in [json!(null), json!(199), json!(600), json!(200.5), json!(-200), json!(65736), json!("ok"), json!(true), json!([200])] {
            assert_eq!(
                run_with_status(status.clone()),
                // a list, and a text that is no amount, are told by their size
                Err(format!(
                    "line 3: respond: the status is {}: it is a whole number from 200 to 599",
                    match &status {
                        Value::Array(_) => "a list of 1".into(),
                        Value::String(_) => "a text of 2 characters".into(),
                        other => other.to_string(),
                    },
                )),
            );
        }
        // `??` gives its right side for a null
        let prog = parse("respond event.status ?? 503, {}\n").unwrap();
        let mut engine = Engine::shadow(std::env::temp_dir(), "default".into());
        assert_eq!(run(&prog, &json!({}), &mut engine).unwrap().response.unwrap().0, 503);
        // a literal is refused as the flow is loaded
        for status in ["null", "0", "199", "600", "200.5", "\"ok\"", "true"] {
            let refused = parse(&format!("x = 1\nif x:\n  respond {status}, {{}}\nend\n")).err().unwrap();
            assert!(refused.starts_with("line 3: respond: the status is "), "{refused}");
        }
    }

    #[test]
    fn a_run_answers_once() {
        // a flow, and the lines that a warning names: (again, first)
        let loads: [(&str, &[(u32, u32)]); 13] = [
            ("if event.a:\n respond 400, {}\nelse:\n respond 200, {}\nend\n", &[]),
            ("if event.a:\n respond 400, {}\nend\nrespond 200, {}\n", &[(4, 2)]),
            ("if event.a:\n respond 400, {}\nelif event.b:\n x = 1\nend\nrespond 200, {}\n", &[(6, 2)]),
            ("if event.a:\n if event.b:\n  respond 400, {}\n end\nend\nrespond 200, {}\n", &[(6, 3)]),
            ("for x in event.l:\n respond 200, {}\nend\n", &[(2, 2)]),
            ("for x in event.l:\n for y in x:\n  emit \"vx.a\", {}\n end\nend\nrespond 200, {}\n", &[]),
            ("try:\n respond 200, {}\ncatch:\n respond 500, {}\nend\n", &[]),
            ("try:\n respond 200, {}\ncatch:\n x = 1\nend\nrespond 201, {}\n", &[(6, 2)]),
            ("try:\n x = 1\ncatch:\n respond 500, {}\nend\nrespond 201, {}\n", &[(6, 4)]),
            ("try:\n respond 200, {}\ncatch:\n respond 500, {}\nend\nrespond 201, {}\n", &[(6, 4)]),
            ("respond 200, {}\nemit \"vx.a\", {}\nrespond 201, {}\n", &[(3, 1)]),
            // a field set in a value may fail the run
            ("respond 200, {}\nevent.a = 1\nrespond 201, {}\n", &[(3, 1)]),
            ("if event.a:\n respond 400, {}\nelse:\n respond 200, {}\nend\nx = len(event.l)\nrespond 201, {}\n", &[(7, 4)]),
        ];
        for (src, again) in loads {
            let said: Vec<String> = again
                .iter()
                .map(|(line, first)| format!(
                    "line {line}: a run that answered at line {first} answers again here, which fails it: put this under an else"
                ))
                .collect();
            assert_eq!(parse(src).map(|prog| prog.warnings), Ok(said), "{src}");
        }
        for (src, line, first) in [
            ("respond 200, {}\nrespond 201, {}\n", 2, 1),
            ("respond 200, {}\nstatus = 201\ny = status\nrespond status, {}\n", 4, 1),
            ("for x in event.l:\n respond 200, {}\n respond 201, {}\nend\n", 3, 2),
        ] {
            assert_eq!(
                parse(src).err(),
                Some(format!("line {line}: this run has answered at line {first} already: put what follows under an else")),
                "{src}"
            );
        }
    }

    #[test]
    fn a_shown_run_says_what_the_flow_answers() {
        let shown = |src: &str| {
            let mut engine = Engine::shadow(std::env::temp_dir(), "default".into());
            let src = format!("api \"GET /x\"\n{src}");
            run(&parse(&src).unwrap(), &json!({}), &mut engine).unwrap().shown_answer()
        };
        assert_eq!(shown("respond 200, {id: 1}\n"), Some(json!({"status": 200, "body": {"id": 1}})));
        assert_eq!(shown("respond 204, null\n"), Some(json!({"status": 204, "body": null})));
        // a type of its own is said as it is sent, the charset added
        assert_eq!(
            shown("respond 200, \"a;b\", {type: \"text/csv\"}\n"),
            Some(json!({"status": 200, "body": "a;b", "type": "text/csv; charset=utf-8"}))
        );
        // bytes are said as the flow gave them, in base64
        assert_eq!(
            shown("respond 200, \"AAH/\", {type: \"application/pdf\", base64: true}\n"),
            Some(json!({"status": 200, "body": "AAH/", "type": "application/pdf", "base64": true}))
        );
        assert_eq!(
            shown("respond 200, [1], {type: \"application/json\", base64: false}\n"),
            Some(json!({"status": 200, "body": [1], "type": "application/json"}))
        );
        assert_eq!(shown("emit \"vx.a\", {}\n"), None);
        // a `try` that fails answers nothing
        assert_eq!(shown("try:\n  respond 200, {}\n  x = 1 / 0\ncatch:\nend\n"), None);
    }

    #[test]
    fn a_second_respond_fails_the_run() {
        let go = |src: &str, event: Value| {
            let mut engine = Engine::shadow(std::env::temp_dir(), "default".into());
            run(&parse(src).unwrap(), &event, &mut engine)
        };
        let guard = "if event.bad:\n  respond 400, {}\nend\nemit \"vx.stored\", {}\nrespond 201, {}\n";
        assert_eq!(
            go(guard, json!({"bad": true})).err().unwrap(),
            "line 5: this run has answered at line 2 already: put what follows under an else"
        );
        assert_eq!(go(guard, json!({})).unwrap().response.unwrap().0, 201);
        // a `respond` in a `try` that failed is undone with it
        let undone = "try:\n  respond 200, {}\n  emit event.to, {}\ncatch:\n  respond 500, {}\nend\n";
        assert_eq!(go(undone, json!({})).unwrap().response.unwrap().0, 500);
        assert_eq!(go(undone, json!({"to": "vx.a"})).unwrap().response.unwrap().0, 200);
    }

    #[test]
    fn a_respond_in_a_service_answers_no_one() {
        let root = std::env::temp_dir().join(format!("vejas-respond-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("auth.vjs"), "ok = false\nrespond 401, {error: \"no\"}\n").unwrap();
        let prog = parse("invoke auth(token: t)\nrespond 201, {ok: ok}\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        engine.record_steps(true);
        let ctx = run(&prog, &json!({"t": "x"}), &mut engine).unwrap();
        assert_eq!(ctx.response.map(|(status, _, _)| status), Some(201));
        // run_service drops the service's response: its line is a line, no more
        assert_eq!(
            steps_of(&mut engine),
            ["1", "enter default:auth", "default:auth:1", "default:auth:2", "2<201"]
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_byte_order_mark_is_not_code_and_a_wide_character_is_an_error() {
        let src = format!("{}x = 1\nemit \"vx.a\", {{x: x}}\n", '\u{feff}');
        let prog = parse(&src).unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(ctx.emits, vec![("vx.a".to_string(), json!({"x": 1}))]);
        assert_eq!(steps_of(&mut engine), ["1", "2>vx.a"]);
        // a character of three bytes outside a string once panicked the lexer
        for (src, found) in [("x = 1 \u{2014} 2\n", '\u{2014}'), ("y = 2\n\u{feff}z = 3\n", '\u{feff}')] {
            let err = parse(src).err().expect("not code");
            assert!(err.contains(&format!("unexpected character {found:?}")), "{err}");
        }
    }

    #[test]
    fn a_buffer_handed_back_comes_back_empty() {
        let mut steps = Steps::new();
        for i in 0..40 {
            steps.push(Step { service: None, what: What::Emit(i, format!("vx.{i}")) });
        }
        drop(steps);
        let again = Steps::new();
        assert!(again.is_empty() && again.head().is_empty() && again.services().is_empty());
    }

    #[test]
    fn a_step_is_found_again_while_it_is_kept() {
        let mut steps = Steps::new();
        let n = STEPS_HEAD + 2 * STEPS_TAIL;
        for i in 0..n {
            steps.push(Step { service: None, what: What::Line(i as u32) });
        }
        let line = |steps: &mut Steps, k: usize| {
            steps.get_mut(k as u64).map(|st| match st.what {
                What::Line(l) => l as usize,
                _ => unreachable!(),
            })
        };
        assert_eq!(line(&mut steps, 0), Some(0));
        assert_eq!(line(&mut steps, STEPS_HEAD - 1), Some(STEPS_HEAD - 1));
        assert_eq!(line(&mut steps, STEPS_HEAD), None);
        assert_eq!(line(&mut steps, n - STEPS_TAIL - 1), None);
        assert_eq!(line(&mut steps, n - STEPS_TAIL), Some(n - STEPS_TAIL));
        assert_eq!(line(&mut steps, n - 1), Some(n - 1));
        assert_eq!(line(&mut steps, n), None);
        assert_eq!((steps.len(), steps.skipped()), (STEPS_HEAD + STEPS_TAIL, STEPS_TAIL as u64));
    }

    #[test]
    fn try_catch_and_remember_parse_and_leave_their_names_free() {
        let prog = parse("try:\n    o = invoke get_order(id: 1)\ncatch e:\n    emit \"vx.r\", {why: e.error}\nend\n").unwrap();
        assert!(matches!(&prog.stmts[0], Stmt::Try(body, Some(name), handler) if body.len() == 1 && name == "e" && handler.len() == 1));
        assert!(matches!(&parse("try:\n    x = 1\ncatch:\n    x = 2\nend\n").unwrap().stmts[0], Stmt::Try(_, None, _)));
        parse("WINDOW = \"7d\"\nremember event.id for WINDOW\nremember event.id for \"36h\"\n").unwrap();
        // a constant may be written after the statement that names it
        parse("remember event.id for WINDOW\nWINDOW = \"90s\"\n").unwrap();
        let error = |src: &str| parse(src).err().unwrap_or_else(|| panic!("{src:?} parsed"));
        let e = error("try:\n    x = 1\nend\n");
        assert!(e.contains("expected `catch:` or `catch e:`"), "{e}");
        let e = error("x = 1\ncatch e:\n    y = 2\nend\n");
        assert!(e.contains("`catch` without `try`"), "{e}");
        let e = error("try:\n    if x:\n        y = 1\n    catch e:\n        y = 2\nend\n");
        assert!(e.contains("expected elif/else/end"), "{e}");
        let e = error("remember event.id\n");
        assert!(e.contains("expected for and a window"), "{e}");
        let e = error("remember event.id for \"7 days\"\n");
        assert!(e.contains("\"7 days\" is no window"), "{e}");
        let e = error("remember event.id for window\n");
        assert!(e.contains("a duration the flow writes"), "{e}");
        let e = error("remember event.id for WINDOW\n");
        assert!(e.contains("WINDOW is no constant of the flow"), "{e}");
        let e = error("WINDOW = 7\nremember event.id for WINDOW\n");
        assert!(e.contains("WINDOW is no constant of the flow"), "{e}");
        let e = error("WINDOW = \"0d\"\nremember event.id for WINDOW\n");
        assert!(e.contains("WINDOW: \"0d\" is no window"), "{e}");
        let e = error("remember event.id for \"3651d\"\n");
        assert!(e.contains("longer than the longest window"), "{e}");
        assert_eq!(window_of("90s"), Ok(std::time::Duration::from_secs(90)));
        assert_eq!(window_of(" 24h "), Ok(std::time::Duration::from_secs(86_400)));
        assert!(window_of("7").is_err() && window_of("d").is_err() && window_of("-1d").is_err() && window_of("1.5h").is_err());
        // a variable, a field or a key keeps such a name
        let prog = parse("try = event.try\nremember = catch + 1\nemit \"vx.t\", {try: try, catch: remember}\n").unwrap();
        let ctx = run(&prog, &json!({"try": 1, "catch": 2}), &mut Engine::live(std::env::temp_dir(), "default".into())).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"try": 1, "catch": 3}));
    }

    #[test]
    fn a_catch_takes_a_failure_and_drops_what_its_try_did() {
        let prog = parse(
            r#"emit "vx.before", {n: 1}
try:
    emit "vx.inside", {n: 2}
    remember "k1" for "1d"
    respond 201, {ok: true}
    x = event.n.deep
catch e:
    emit "vx.caught", {error: e.error, service: e.service, status: e.status, attempts: e.attempts}
end
emit "vx.after", {x: x}
"#,
        )
        .unwrap();
        let subjects = |ctx: &Ctx| ctx.emits.iter().map(|(s, _)| s.clone()).collect::<Vec<_>>();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let ctx = run(&prog, &json!({"n": 5}), &mut engine).unwrap();
        assert_eq!(subjects(&ctx), ["vx.before", "vx.caught", "vx.after"]);
        assert_eq!(
            ctx.emits[1].1,
            json!({"error": "cannot read field \"deep\" of 5", "service": null, "status": null, "attempts": 1})
        );
        assert!(ctx.marks.is_empty() && ctx.response.is_none(), "what the try did before its failure is dropped");
        // a try that succeeds keeps what it did, and its catch does not run
        let ctx = run(&prog, &json!({"n": {"deep": 7}}), &mut engine).unwrap();
        assert_eq!(subjects(&ctx), ["vx.before", "vx.inside", "vx.after"]);
        assert_eq!(ctx.marks, [("k1".to_string(), std::time::Duration::from_secs(86_400))]);
        assert_eq!(ctx.response.as_ref().map(|(status, _, _)| *status), Some(201));
        assert_eq!(ctx.emits[2].1, json!({"x": 7}));
        // a failure in a catch goes to the try around it, with what the inner catch sent
        let nested = parse(
            r#"try:
    try:
        a = event.n.deep
    catch inner:
        emit "vx.inner", {e: inner.error}
        b = event.n.deeper
    end
catch outer:
    emit "vx.outer", {e: outer.error}
end
"#,
        )
        .unwrap();
        let ctx = run(&nested, &json!({"n": 5}), &mut engine).unwrap();
        assert_eq!(subjects(&ctx), ["vx.outer"]);
        assert_eq!(ctx.emits[0].1["e"], "cannot read field \"deeper\" of 5");
        // and one in a catch no try holds fails the run
        let bare = parse("try:\n    a = event.n.deep\ncatch e:\n    b = e.error.x\nend\n").unwrap();
        let e = failed(run(&bare, &json!({"n": 5}), &mut engine));
        assert!(e.starts_with("cannot read field \"x\""), "{e}");
        // the name of the failure is the flow's, not a field it reads from its event
        let reads = event_reads(&parse("try:\n    o = invoke get_order(id: id)\ncatch e:\n    emit \"vx.r\", {why: e.error}\nend\n").unwrap());
        assert_eq!(reads, ["id"]);
    }

    #[test]
    fn a_catch_waits_for_the_delivery_that_spends_a_calls_attempts() {
        let (url, calls) = system(|path| match path {
            p if p.ends_with("/down") => (503, r#"{"error":"down"}"#, 0),
            p if p.ends_with("/gone") => (404, "", 0),
            _ => (200, "{}", 0),
        });
        let prog = parse(
            r#"try:
    o = invoke get_order(id: event.id)
    emit "vx.ok", {s: o.status}
catch e:
    code = e.status ?? "NETWORK"
    emit "vx.rejected", {code: f"API_HTTP_{code}", service: e.service, attempts: e.attempts}
end
"#,
        )
        .unwrap();
        let root = declared("catch", &url, "ATTEMPTS = 3\nWHEN_DOWN = \"dead-letter\"\n");
        let mut engine = live(root.clone());
        // a call a later delivery may answer fails the run: the message comes back
        for delivery in [1, 2] {
            engine.delivered(Some(delivery));
            let e = failed(run(&prog, &json!({"id": "down"}), &mut engine));
            assert!(e.starts_with("get_order: HTTP 503"), "{e}");
            assert!(engine.take_failure().is_some_and(|f| f.retry && f.status == Some(503)));
        }
        // on the delivery that spends its attempts, the catch takes it
        engine.delivered(Some(3));
        let ctx = run(&prog, &json!({"id": "down"}), &mut engine).unwrap();
        assert_eq!(
            ctx.emits,
            [("vx.rejected".to_string(), json!({"code": "API_HTTP_503", "service": "get_order", "attempts": 3}))]
        );
        assert!(engine.take_failure().is_none(), "a failure a catch took fails no run");
        // one the service does not try again, at once
        engine.delivered(Some(1));
        let ctx = run(&prog, &json!({"id": "gone"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1["code"], "API_HTTP_404");
        // a request has no later delivery: at once
        engine.delivered(None);
        let ctx = run(&prog, &json!({"id": "down"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"code": "API_HTTP_503", "service": "get_order", "attempts": 1}));
        // on the last delivery the runtime makes, whatever ATTEMPTS says
        let mut many = live(declared("catch-many", &url, "ATTEMPTS = 50\nWHEN_DOWN = \"dead-letter\"\n"));
        many.delivered(Some(vejas_connector::MAX_DELIVERIES - 1));
        assert!(failed(run(&prog, &json!({"id": "down"}), &mut many)).starts_with("get_order: HTTP 503"));
        many.delivered(Some(vejas_connector::MAX_DELIVERIES));
        assert_eq!(run(&prog, &json!({"id": "down"}), &mut many).unwrap().emits[0].0, "vx.rejected");
        // a network error has no status
        let mut nowhere = live(declared("catch-network", "http://127.0.0.1:9", "ATTEMPTS = 1\nWHEN_DOWN = \"dead-letter\"\n"));
        nowhere.delivered(Some(1));
        let ctx = run(&prog, &json!({"id": "x"}), &mut nowhere).unwrap();
        assert_eq!(ctx.emits[0].1["code"], "API_HTTP_NETWORK");
        // a run that is shown makes no call, and its catch takes none it could not make
        let made = calls.lock().unwrap().len();
        let mut shown = Engine::shadow(root, "default".into());
        let e = failed(run(&prog, &json!({"id": "down"}), &mut shown));
        assert!(e.contains("calls none"), "{e}");
        assert!(shown.take_unrecorded().is_some());
        assert_eq!(calls.lock().unwrap().len(), made, "a shown run called the system");
    }

    #[test]
    fn a_catch_waits_while_its_flow_holds_the_message_until_a_release() {
        let (url, calls) = system(|path| match path {
            p if p.ends_with("/down") => (503, r#"{"error":"down"}"#, 0),
            p if p.ends_with("/gone") => (404, "", 0),
            _ => (200, "{}", 0),
        });
        let prog = parse(
            r#"try:
    o = invoke get_order(id: event.id)
    emit "vx.ok", {s: o.status}
catch e:
    emit "vx.rejected", {status: e.status}
end
"#,
        )
        .unwrap();
        // a declared service holds by default (ADR-0040)
        let root = declared("hold", &url, "ATTEMPTS = 2\n");
        let mut engine = live(root);
        assert!(engine.holds_its_source(&prog));
        for delivery in [1, 2, 9] {
            engine.delivered(Some(delivery));
            let e = failed(run(&prog, &json!({"id": "down"}), &mut engine));
            assert!(e.starts_with("get_order: HTTP 503"), "{e}");
            let f = engine.take_failure().expect("the failure the hold reads");
            assert!(f.holds(), "{f:?}");
        }
        // released, its catch takes it now, and the system is not called again
        let made = calls.lock().unwrap().len();
        engine.delivered(Some(1));
        failed(run(&prog, &json!({"id": "down"}), &mut engine));
        let held = engine.take_failure().unwrap();
        engine.releasing(Some(held));
        let ctx = run(&prog, &json!({"id": "down"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0], ("vx.rejected".to_string(), json!({"status": 503})));
        assert_eq!(calls.lock().unwrap().len(), made + 1, "the release made no call");
        engine.releasing(None);
        // a failure no later try changes is caught at once
        engine.delivered(Some(1));
        let ctx = run(&prog, &json!({"id": "gone"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"status": 404}));
        // a request is never held: its catch takes it at once
        engine.delivered(None);
        assert_eq!(run(&prog, &json!({"id": "down"}), &mut engine).unwrap().emits[0].0, "vx.rejected");
        // a service that says dead-letter keeps today's path
        let mut dl = live(declared("hold-dl", &url, "WHEN_DOWN = \"dead-letter\"\n"));
        assert!(dl.reaches_system(&prog) && !dl.holds_its_source(&prog));
        dl.delivered(Some(1));
        failed(run(&prog, &json!({"id": "down"}), &mut dl));
        assert!(dl.take_failure().is_some_and(|f| f.retry && !f.holds()));
        // a WHEN_DOWN it does not know is told by the check
        let mut odd = live(declared("hold-odd", &url, "WHEN_DOWN = \"pause\"\n"));
        let problems = odd.check_invokes(&prog);
        assert!(problems.iter().any(|p| p.contains("WHEN_DOWN")), "{problems:?}");
    }

    #[test]
    fn a_caught_failure_is_a_step_and_the_run_goes_on() {
        let prog = parse("try:\n    x = event.n.deep\ncatch e:\n    emit \"vx.r\", {}\nend\nemit \"vx.after\", {}\n").unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        run(&prog, &json!({"n": 5}), &mut engine).unwrap();
        assert_eq!(steps_of(&mut engine), ["1", "2 caught", "4>vx.r", "6>vx.after"]);
        // a catch that fails ends the run on its own statement
        let prog = parse("try:\n    x = event.n.deep\ncatch e:\n    y = e.error.x\nend\n").unwrap();
        engine.record_steps(true);
        failed(run(&prog, &json!({"n": 5}), &mut engine));
        assert_eq!(steps_of(&mut engine), ["1", "2 caught", "4!"]);
    }

    /// A memory that remembers what the test gives it.
    struct Remembered(std::sync::Mutex<Vec<String>>);

    impl Memory for Remembered {
        fn seen(&self, key: &str) -> Result<bool, String> {
            if key == "broken" {
                return Err("down".into());
            }
            Ok(self.0.lock().unwrap().iter().any(|k| k == key))
        }
    }

    #[test]
    fn seen_reads_the_memory_and_remember_leaves_its_marks_to_the_runtime() {
        let prog = parse(
            r#"KEEP = "7d"
if seen(event.key):
    emit "vx.dup", {key: event.key}
else:
    o = invoke mark_it(key: event.key)
    emit "vx.new", {key: event.key}
    remember event.key for KEEP
end
"#,
        )
        .unwrap();
        let root = std::env::temp_dir().join(format!("vejas-memory-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("mark_it.vjs"), "remember f\"svc:{key}\" for \"1h\"\n").unwrap();
        let memory = Arc::new(Remembered(std::sync::Mutex::new(vec!["A".into()])));
        let mut engine = Engine::live(root.clone(), "default".into());
        engine.remember_in(Some(memory.clone()));
        let ctx = run(&prog, &json!({"key": "A"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].0, "vx.dup");
        assert!(ctx.marks.is_empty());
        let ctx = run(&prog, &json!({"key": "B"}), &mut engine).unwrap();
        assert_eq!(ctx.emits[0].0, "vx.new");
        let hour = std::time::Duration::from_secs(3600);
        assert_eq!(ctx.marks, [("svc:B".to_string(), hour), ("B".to_string(), 168 * hour)]);
        // a key is any value but null: a number reads as its text
        assert_eq!(failed(run(&prog, &json!({}), &mut engine)), "seen() takes a key, and this one is null");
        assert_eq!(run(&prog, &json!({"key": 42}), &mut engine).unwrap().marks[1].0, "42");
        let e = failed(run(&parse("remember event.k for \"1d\"\n").unwrap(), &json!({}), &mut engine));
        assert_eq!(e, "remember takes a key, and this one is null");
        // a memory that does not answer fails the run, and a later delivery may read it
        assert_eq!(failed(run(&prog, &json!({"key": "broken"}), &mut engine)), "seen(): down");
        assert!(engine.take_failure().is_some_and(|f| f.retry && f.attempts == vejas_connector::MAX_DELIVERIES));
        // a run with no memory says so
        let e = failed(run(&prog, &json!({"key": "B"}), &mut Engine::live(root.clone(), "default".into())));
        assert!(e.contains("this run has no memory"), "{e}");
        // a run that is shown reads no state: every key is new to it
        let mut shown = Engine::shadow(root, "default".into());
        shown.remember_in(Some(memory));
        assert_eq!(run(&prog, &json!({"key": "A"}), &mut shown).unwrap().emits[0].0, "vx.new");
        // remember is a write for the write gate, seen a read
        assert!(parse("remember event.k for \"1d\"\n").unwrap().writes_bus());
        assert!(!parse("x = seen(event.k)\nrespond 200, {seen: x}\n").unwrap().writes_bus());
        assert!(parse("try:\n    x = 1\ncatch e:\n    remember event.k for \"1d\"\nend\n").unwrap().writes_bus());
    }

    #[test]
    fn what_the_runtime_did_not_give_waits_for_the_last_delivery() {
        // a secret store that does not answer may answer a later delivery
        let prog = parse(
            r#"try:
    k = secret("absent/key")
    emit "vx.ok", {}
catch e:
    emit "vx.r", {service: e.service, status: e.status, attempts: e.attempts}
end
"#,
        )
        .unwrap();
        let mut engine = Engine::with_secrets(std::env::temp_dir(), "default".into(), Arc::new(Unreachable));
        engine.delivered(Some(1));
        failed(run(&prog, &json!({}), &mut engine));
        let failure = engine.take_failure().expect("a failure a later delivery may change");
        assert!(failure.retry && failure.attempts == vejas_connector::MAX_DELIVERIES);
        assert!(!failure.delay.is_zero(), "a nak with no delay spends the deliveries at once");
        engine.delivered(Some(vejas_connector::MAX_DELIVERIES));
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        assert_eq!(
            ctx.emits,
            [("vx.r".to_string(), json!({"service": null, "status": null, "attempts": vejas_connector::MAX_DELIVERIES}))]
        );
        // a store that answers there is no such secret: no delivery changes it
        let mut none = Engine::with_secrets(std::env::temp_dir(), "default".into(), Arc::new(MapStore(Default::default())));
        none.delivered(Some(1));
        assert_eq!(run(&prog, &json!({}), &mut none).unwrap().emits[0].0, "vx.r");
        // a declaration whose secret does not resolve names the service as
        // the flow does, as a call's failure does
        let (url, _) = system(|_| (200, "{}", 0));
        let call = parse(
            r#"try:
    o = invoke get_order(id: event.id)
catch e:
    emit "vx.r", {service: e.service, attempts: e.attempts}
end
"#,
        )
        .unwrap();
        let root = declared("unresolved", &url, "");
        // a secret the store says it does not have: no delivery changes it
        let mut bare = Engine::with_secrets(root.clone(), "default".into(), Arc::new(MapStore(Default::default())));
        bare.delivered(Some(1));
        let ctx = run(&call, &json!({"id": "x"}), &mut bare).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"service": "get_order", "attempts": 1}));
        // a store that does not answer: the catch waits for the last delivery
        let mut down = Engine::with_secrets(root, "default".into(), Arc::new(Unreachable));
        down.delivered(Some(1));
        failed(run(&call, &json!({"id": "x"}), &mut down));
        let failure = down.take_failure().expect("a failure a later delivery may change");
        assert_eq!((failure.service.as_str(), failure.attempts), ("get_order", vejas_connector::MAX_DELIVERIES));
        assert!(!failure.delay.is_zero());
        down.delivered(Some(vejas_connector::MAX_DELIVERIES));
        let ctx = run(&call, &json!({"id": "x"}), &mut down).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"service": "get_order", "attempts": vejas_connector::MAX_DELIVERIES}));
    }

    /// A secret store that does not answer.
    struct Unreachable;
    impl crate::secrets::SecretStore for Unreachable {
        fn kind(&self) -> &'static str {
            "unreachable"
        }
        fn get(&self, _reference: &str) -> Result<String, String> {
            Err("vault: connection refused".into())
        }
        fn read(&self, reference: &str) -> Result<String, crate::secrets::Missing> {
            self.get(reference).map_err(|error| crate::secrets::Missing { error, later: true, refused: false })
        }
    }

    #[test]
    fn a_filter_whose_condition_fails_gives_the_flow_its_variables_back() {
        let p = one_emit(
            r#"id = event.id
try:
    open = event.lines[qty.n > 0]
catch e:
    emit "vx.rejected", {order: id}
end"#,
            json!({"id": "O-1", "lines": [{"id": "L-9", "qty": 3}]}),
        );
        assert_eq!(p["order"], "O-1");
    }

    #[test]
    fn what_a_try_sent_before_its_failure_is_no_step_that_sent() {
        let prog = parse(
            r#"try:
    emit "vx.inside", {}
    respond 201, {}
    x = event.n.deep
catch e:
    emit "vx.r", {}
end
"#,
        )
        .unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        engine.record_steps(true);
        run(&prog, &json!({"n": 5}), &mut engine).unwrap();
        assert_eq!(steps_of(&mut engine), ["1", "2", "3", "4 caught", "6>vx.r"]);
    }

    #[test]
    fn a_window_a_constant_holds_is_its_literal_whatever_the_event_says() {
        // the constant is assigned where it is written, after the remember:
        // its literal holds all the same, and an event's field of its name
        // does not
        let prog = parse("remember event.id for KEEP\nKEEP = \"1h\"\n").unwrap();
        let ctx = run(&prog, &json!({"id": "a", "KEEP": "3650d"}), &mut Engine::live(std::env::temp_dir(), "default".into())).unwrap();
        assert_eq!(ctx.marks, [("a".to_string(), std::time::Duration::from_secs(3600))]);
        // a constant the flow sets elsewhere too would not be the window
        for src in [
            "KEEP = \"1h\"\nif event.vip:\n    KEEP = \"30d\"\nend\nremember event.id for KEEP\n",
            "KEEP = \"1h\"\nfor KEEP in event.all:\n    x = 1\nend\nremember event.id for KEEP\n",
            "KEEP = \"1h\"\ntry:\n    x = 1\ncatch KEEP:\n    x = 2\nend\nremember event.id for KEEP\n",
        ] {
            let e = parse(src).err().unwrap_or_else(|| panic!("{src:?} parsed"));
            assert!(e.contains("sets KEEP elsewhere too"), "{e}");
        }
    }

    fn run_options(src: &str, event: Value) -> Result<Ctx, String> {
        let prog = parse(src)?;
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, &event, &mut engine)
    }

    #[test]
    fn an_emit_takes_a_key_headers_and_a_time() {
        let ctx = run_options(
            "source \"vx.a\"\nemit \"vx.o\", {id: id}, {key: customer, headers: {eventType: \"order.accepted\", n: 3, ok: true, none: null}, time: at}\nemit \"vx.p\", {}\n",
            json!({"id": 1, "customer": 42, "at": "2026-11-27T10:15:00.123Z"}),
        )
        .unwrap();
        assert_eq!(ctx.emits.len(), 2);
        let o = ctx.options_of(0).expect("the first emit has options");
        assert_eq!(o.key.as_deref(), Some("42"));
        assert_eq!(
            o.headers,
            vec![("eventType".to_string(), "order.accepted".to_string()), ("n".into(), "3".into()), ("ok".into(), "true".into())]
        );
        assert_eq!(o.time, Some(1_795_774_500_123));
        // a flow's time is the flow's: never one read from a payload field
        assert!(!o.time_from_field);
        assert!(ctx.options_of(1).is_none());
        // built first, given after; null and an empty doc set nothing
        let ctx = run_options("meta = {key: \"k\", time: 5}\nemit \"vx.o\", {}, meta\nemit \"vx.o\", {}, null\nemit \"vx.o\", {}, {}\n", json!({})).unwrap();
        assert_eq!(ctx.options_of(0).map(|o| (o.key.clone(), o.time)), Some((Some("k".into()), Some(5))));
        assert!(ctx.options_of(1).is_none() && ctx.options_of(2).is_none());
        assert_eq!(ctx.shown_emits()[0]["options"], json!({"key": "k", "time": 5}));
    }

    #[test]
    fn a_literal_options_doc_is_checked_before_the_run() {
        for (src, says) in [
            ("emit \"vx.o\", {}, {kye: 1}\n", "not \"kye\""),
            ("emit \"vx.o\", {}, {headers: {\"Nats-Msg-Id\": \"x\"}}\n", "the bus's or the runtime's"),
            ("emit \"vx.o\", {}, {headers: {traceparent: \"x\"}}\n", "the bus's or the runtime's"),
            // a time read from the payload is a source's to say (ADR-0044, point 4)
            ("emit \"vx.o\", {}, {headers: {\"Vejas-Time-Source\": \"field\"}}\n", "the bus's or the runtime's"),
            ("emit \"vx.o\", {}, {time: 5, time_source: \"field\"}\n", "not \"time_source\""),
            ("emit \"vx.o\", {}, {headers: {\"a b\": \"x\"}}\n", "not a header name"),
            ("emit \"vx.o\", {}, {time: \"yesterday\"}\n", "RFC 3339"),
            ("emit \"vx.o\", {}, {key: [1]}\n", "key is a text"),
            ("emit \"vx.o\", {}, \"k\"\n", "options are a doc"),
            ("emit \"vx.o\", {}, {headers: {h: \"two\\nlines\"}}\n", "line break"),
            // HTTP carries ASCII alone: an http-out sink would dead-letter it
            ("emit \"vx.o\", {}, {headers: {h: \"caf\u{e9}\"}}\n", "not ASCII"),
        ] {
            let e = parse(src).err().unwrap_or_else(|| panic!("{src:?} parsed"));
            assert!(e.contains(says), "{src:?}: {e}");
        }
        // past the bound once written out, at load
        let big = format!("emit \"vx.o\", {{}}, {{key: \"{}\", headers: {{h: \"{}\"}}}}\n", "k".repeat(9000), "v".repeat(9000));
        assert!(parse(&big).err().unwrap_or_default().contains("at most 16384"));
        assert!(parse("emit \"vx.o\", {}, {key: k, headers: h, time: 12}\n").is_ok());
    }

    #[test]
    fn the_emits_moved_out_of_a_run_are_those_it_shows() {
        let ctx = run_options("emit \"vx.a\", {n: 1}\nemit \"vx.b\", {n: 2}, {key: \"k\"}\nemit \"vx.c\", {n: 3}\n", json!({})).unwrap();
        let shown = ctx.shown_emits();
        assert_eq!(shown[1]["options"], json!({"key": "k"}));
        assert!(shown[0].get("options").is_none() && shown[2].get("options").is_none());
        assert_eq!(ctx.into_shown_emits(), shown);
    }

    #[test]
    fn computed_options_that_cannot_be_used_fail_the_run() {
        for (event, says) in [
            (json!({"o": {"key": {"a": 1}}}), "key is a text"),
            (json!({"o": {"headers": {"Vejas-Key": "x"}}}), "the bus's or the runtime's"),
            (json!({"o": {"headers": {"vejas-time-source": "field"}}}), "the bus's or the runtime's"),
            (json!({"o": {"time": 5, "time_source": "field"}}), "not \"time_source\""),
            (json!({"o": {"headers": {"h": "two\nlines"}}}), "line break"),
            (json!({"o": {"headers": {"h": [1]}}}), "is a text"),
            (json!({"o": {"time": 1.5}}), "whole milliseconds"),
            (json!({"o": {"time": "2026-11-27"}}), "RFC 3339"),
            (json!({"o": {"other": 1}}), "not \"other\""),
            (json!({"o": 7}), "options are a doc"),
            (json!({"o": {"key": "k".repeat(16 * 1024 + 1)}}), "at most 16384"),
        ] {
            let e = run_options("emit \"vx.o\", {}, o\n", event.clone()).err().unwrap_or_else(|| panic!("{event} ran"));
            assert!(e.contains(says), "{event}: {e}");
        }
        let many: serde_json::Map<String, Value> = (0..65).map(|i| (format!("h{i}"), json!("v"))).collect();
        let e = run_options("emit \"vx.o\", {}, {headers: h}\n", json!({"h": many})).err().unwrap();
        assert!(e.contains("65 headers"), "{e}");
    }

    #[test]
    fn options_keep_their_emit_through_a_catch_and_a_service() {
        // a try that fails drops its emits' options with them
        let ctx = run_options(
            "emit \"vx.a\", {}, {key: \"a\"}\ntry:\n  emit \"vx.b\", {}, {key: \"b\"}\n  x = 1 / nothing.deeper\ncatch e:\n  emit \"vx.c\", {}, {key: \"c\"}\nend\n",
            json!({"nothing": 5}),
        )
        .unwrap();
        let keys: Vec<_> = (0..ctx.emits.len()).map(|n| ctx.options_of(n).and_then(|o| o.key.clone())).collect();
        assert_eq!(keys, vec![Some("a".to_string()), Some("c".to_string())]);
        // a service's emits keep their options where the flow's emits are
        let root = std::env::temp_dir().join(format!("vejas-test-options-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("tag.vjs"), "emit \"vx.s\", {}\nemit \"vx.t\", {}, {key: k}\n").unwrap();
        let mut engine = Engine::live(root.clone(), "default".into());
        let prog = parse("emit \"vx.f\", {}, {key: \"f\"}\ninvoke tag(k: \"s\")\nemit \"vx.g\", {}\n").unwrap();
        let ctx = run(&prog, &json!({}), &mut engine).unwrap();
        let keys: Vec<_> = (0..ctx.emits.len()).map(|n| ctx.options_of(n).and_then(|o| o.key.clone())).collect();
        assert_eq!(keys, vec![Some("f".to_string()), None, Some("s".to_string()), None]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_flow_reads_envelope_in_its_options_too() {
        let reads = |src: &str| parse(src).unwrap().reads_var("envelope");
        assert!(reads("source \"vx.a\"\nemit \"vx.o\", {}, {key: envelope.key}\n"));
        assert!(reads("source \"vx.a\"\nemit \"vx.o\", {h: envelope.headers}\n"));
        assert!(!reads("source \"vx.a\"\nemit \"vx.o\", {e: event.envelope}\n"));
        // given by the runtime, over an event field of that name
        let prog = parse("emit \"vx.o\", {k: envelope.key, e: event.envelope}, {headers: envelope.headers}\n").unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let mut given = Map::new();
        given.insert("envelope".into(), json!({"subject": "vx.a", "key": "k1", "headers": {"x-correlation-id": "c"}, "time": null, "id": null}));
        let ctx = run_with(&prog, &json!({"envelope": "mine"}), given, &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1, json!({"k": "k1", "e": "mine"}));
        assert_eq!(ctx.options_of(0).unwrap().headers, vec![("x-correlation-id".to_string(), "c".to_string())]);
    }

    #[test]
    fn the_emits_that_set_options_are_found_before_the_run() {
        let prog = parse(
            "source \"vx.a\"\nOUT = \"vx.out\"\nemit OUT, {}, {key: k}\nif x:\n  emit \"vx.b\", {}, {headers: {h: 1}, key: null}\nend\nemit f\"vx.{x}\", {}, meta\nemit \"vx.c\", {}\nemit \"vx.d\", {}, null\nemit \"vx.e\", {}, {headers: {}}\n",
        )
        .unwrap();
        let found = prog.option_emits();
        use vejas_connector::Carries;
        assert_eq!(
            found,
            vec![
                OptionEmit { line: 3, subject: Some("vx.out".into()), sets: Carries { key: true, ..Carries::NOTHING }, header_names: vec![] },
                OptionEmit {
                    line: 5,
                    subject: Some("vx.b".into()),
                    sets: Carries { headers: true, ..Carries::NOTHING },
                    header_names: vec!["h".into()],
                },
                // computed: any part, but never the id
                OptionEmit { line: 7, subject: None, sets: Carries { id: false, ..Carries::ALL }, header_names: vec![] },
                // an empty headers doc sets no header: vx.e is not listed
            ]
        );
        // a manifest's doc names, its values computed or not
        let manifest = parse("driver \"http-out\"\nHEADERS = {\"Authorization\": secret(\"api/token\"), \"X-Tenant\": \"t\"}\n").unwrap();
        assert_eq!(manifest.doc_names("HEADERS"), Some(vec!["Authorization".to_string(), "X-Tenant".to_string()]));
        let literal = parse("driver \"http-out\"\nHEADERS = {\"X-Tenant\": \"t\"}\n").unwrap();
        assert_eq!(literal.doc_names("HEADERS"), Some(vec!["X-Tenant".to_string()]));
        assert_eq!(literal.doc_names("ENV"), None);
    }
}
#[cfg(test)]
mod nesting_tests {
    //! How deep code may nest: the parser refuses deeper code with an error
    //! that names the limit, before its own stack is taken.
    use super::*;

    /// The code of each form that nests, `n` levels around a leaf.
    fn nested(n: usize) -> Vec<(&'static str, String)> {
        let mut fstring = "1".to_string();
        for _ in 0..n {
            fstring = format!("f\"{{{fstring}}}\"");
        }
        vec![
            ("brackets", format!("x = {}1{}\n", "(".repeat(n), ")".repeat(n))),
            ("signs", format!("x = {}1\n", "-".repeat(n))),
            ("nots", format!("x = {}true\n", "not ".repeat(n))),
            ("lists", format!("x = {}1{}\n", "[".repeat(n), "]".repeat(n))),
            ("docs", format!("x = {}1{}\n", "{a: ".repeat(n), "}".repeat(n))),
            ("calls", format!("x = {}1{}\n", "abs(".repeat(n), ")".repeat(n))),
            ("operators", format!("x = 1{}\n", " + 1".repeat(n))),
            ("fields", format!("x = y{}\n", ".f".repeat(n))),
            ("indexes", format!("x = y{}\n", "[0]".repeat(n))),
            ("a path", format!("x{} = 1\n", ".f".repeat(n))),
            ("constants", format!("X = {}1{}\n", "[".repeat(n), "]".repeat(n))),
            ("blocks", format!("{}x = 1\n{}", "if true:\n".repeat(n), "end\n".repeat(n))),
            ("f-strings", format!("x = {fstring}\n")),
        ]
    }

    #[test]
    fn code_nests_at_most_its_limit_in_every_form() {
        // a leaf and the levels around it
        for (form, src) in nested(CODE_DEPTH - 1) {
            parse(&src).unwrap_or_else(|e| panic!("{form}, {CODE_DEPTH} levels: {e}"));
        }
        // one level more, and the 20,000 brackets that overflowed the stack
        for n in [CODE_DEPTH, 20_000] {
            for (form, src) in nested(n) {
                let e = parse(&src).err().unwrap_or_else(|| panic!("{form}, {n} levels: parsed"));
                assert!(e.contains(&too_deep()), "{form}, {n} levels: {e}");
            }
        }
        assert!(too_deep().contains("64 levels"), "the refusal names the limit: {}", too_deep());
    }
}

#[cfg(test)]
mod read_tests {
    //! A read copies what it keeps, and nothing around it (F3): a batch flow
    //! that reads the event's fields in its loop, or that builds a list or a
    //! text line by line, takes steps in proportion to its lines.
    use super::*;
    use serde_json::json;

    /// What a run of `src` on `event` emitted, the steps it took, and the
    /// values the budget walked to measure what it built.
    fn ran(src: &str, event: &Value) -> (Vec<(String, Value)>, u64, u64) {
        ran_in(&std::env::temp_dir(), src, event)
    }

    fn ran_in(root: &std::path::Path, src: &str, event: &Value) -> (Vec<(String, Value)>, u64, u64) {
        let prog = parse(src).unwrap();
        let mut engine = Engine::live(root.to_path_buf(), "default".into());
        let walked = crate::budget::walked();
        let ctx = run(&prog, event, &mut engine).unwrap_or_else(|e| panic!("{e}"));
        (ctx.emits, engine.spent(), crate::budget::walked() - walked)
    }

    /// An order of `n` lines.
    fn order(n: usize) -> Value {
        let lines: Vec<Value> =
            (0..n).map(|i| json!({"sku": format!("SKU-{i:06}"), "qty": i % 7 + 1, "note": "n".repeat(40)})).collect();
        json!({"id": "o-1", "currency": "EUR", "lines": lines})
    }

    /// The review's three batch flows, and one that builds a text.
    const BATCHES: [(&str, &str); 4] = [
        (
            "a field of the event in the loop",
            "source \"vx.in\"\ntotal = 0\nfor line in event.lines:\n  total = total + line.qty\n  c = event.currency\nend\nemit \"vx.out\", {total: total, currency: c}\n",
        ),
        (
            "a variable in the loop",
            "source \"vx.in\"\ntotal = 0\ncurrency = event.currency\nfor line in event.lines:\n  total = total + line.qty\n  c = currency\nend\nemit \"vx.out\", {total: total, currency: c}\n",
        ),
        (
            "a list built line by line",
            "source \"vx.in\"\nout = []\nfor line in event.lines:\n  out = out + [{sku: line.sku, qty: line.qty}]\nend\nemit \"vx.out\", {n: len(out), last: out[len(out) - 1]}\n",
        ),
        (
            "a text built line by line",
            "source \"vx.in\"\ncsv = \"\"\nfor line in event.lines:\n  csv = csv + f\"{line.sku};{line.qty}\\n\"\nend\nemit \"vx.out\", {size: len(csv)}\n",
        ),
    ];

    #[test]
    fn a_batch_flow_takes_steps_in_proportion_to_its_lines() {
        for (how, src) in BATCHES {
            let (_, half, half_walked) = ran(src, &order(5_000));
            let (emits, whole, walked) = ran(src, &order(10_000));
            assert_eq!(emits.len(), 1, "{how}");
            assert!(whole < crate::budget::STEPS / 20, "{how}: 10,000 lines took {whole} steps");
            assert!(whole * 10 < half * 25, "{how}: 5,000 lines took {half} steps, and 10,000 took {whole}");
            // a list that grows is measured by what it takes on
            assert!(walked * 10 <= half_walked * 25, "{how}: measures walked {half_walked} values, then {walked}");
        }
        let (emits, _, _) = ran(BATCHES[0].1, &order(10_000));
        assert_eq!(emits[0].1, json!({"total": 39_994, "currency": "EUR"}));
        let (emits, _, _) = ran(BATCHES[2].1, &order(10_000));
        assert_eq!(emits[0].1, json!({"n": 10_000, "last": {"sku": "SKU-009999", "qty": 4}}));
        let (emits, _, _) = ran(BATCHES[3].1, &order(10_000));
        assert_eq!(emits[0].1, json!({"size": 10_000 * 13}));
    }

    #[test]
    fn a_value_two_variables_hold_never_changes_through_the_other() {
        let src = "source \"vx.in\"\n\
                   a = [1]\nb = a\na = a + [2]\nb = b + [3]\n\
                   d = {l: [1]}\nl = d.l\nl = l + [2]\nd.l = d.l + [3]\n\
                   e = [0]\ne = b + [7]\nd2 = {x: [1], y: [2]}\nd2.y = d2.x + [3]\n\
                   s = \"x\"\nt = s\ns = s + \"y\"\nt = t + \"z\"\n\
                   kept = lines\nlines = lines + [9]\nevent.lines = event.lines + [8]\n\
                   for x in a:\n  a = a + [x]\nend\n\
                   c = a\na = a + [5]\n\
                   items = [{z: 0}, {z: 1}]\nones = items[z == 1]\na = a + [6]\n\
                   emit \"vx.out\", {a: a, b: b, c: c, d: d, e: e, d2: d2, l: l, s: s, t: t, kept: kept, lines: lines, event_lines: event.lines, ones: ones}\n";
        let (emits, _, _) = ran(src, &json!({"lines": [7]}));
        assert_eq!(
            emits[0].1,
            json!({
                "a": [1, 2, 1, 2, 5, 6], "b": [1, 3], "c": [1, 2, 1, 2], "d": {"l": [1, 3]}, "l": [1, 2],
                // a list made of another goes in its own place
                "e": [1, 3, 7], "d2": {"x": [1], "y": [1, 3]},
                "s": "xy", "t": "xz", "kept": [7], "lines": [7, 9], "event_lines": [7, 8], "ones": [{"z": 1}],
            })
        );
        // a service is given a copy: what it grows is its own
        let root = std::env::temp_dir().join(format!("vejas-reads-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("push.vjs"), "l = l + [9]\n").unwrap();
        let src = "source \"vx.in\"\na = [1]\nr = invoke push(l: a)\nemit \"vx.out\", {a: a, r: r.l}\n";
        let (emits, _, _) = ran_in(&root, src, &json!({}));
        std::fs::remove_dir_all(&root).ok();
        assert_eq!(emits[0].1, json!({"a": [1], "r": [1, 9]}));
    }

    #[test]
    fn a_read_gives_what_the_copy_gave() {
        // each form of read, on a variable and on a value an expression gave
        let src = "source \"vx.in\"\n\
                   d = {a: {b: [10, {c: \"x\"}]}, l: [{k: 1}, {k: 2}, {j: 3}], n: null, s: \"t\"}\n\
                   emit \"vx.out\", {\n\
                     field: d.a.b, item: d.a.b[1].c, key: d[\"s\"], each: d.l.k, missing: d.x.y, null_field: d.n.f,\n\
                     safe: d.s?.f, past: d.a.b[5], negative: d.a.b[-1], not_a_key: d.a[0],\n\
                     given: {a: {b: 2}}.a.b, given_item: [1, [2, 3]][1][0], given_each: [{k: 1}, 7].k,\n\
                     length: len(d.l), text: upper(d.s), has: \"t\" in d.s, same: d.a == {b: [10, {c: \"x\"}]},\n\
                     either: d.n ?? d.s, both: d.s and d.a.b[0], not: not d.n, f: f\"{d.s}-{d.a.b[0]}-{d.l[2]}\"\n\
                   }\n";
        let (emits, _, _) = ran(src, &json!({}));
        assert_eq!(
            emits[0].1,
            json!({
                "field": [10, {"c": "x"}], "item": "x", "key": "t", "each": [1, 2, null], "missing": null,
                "null_field": null, "safe": null, "past": null, "negative": null, "not_a_key": null, "given": 2, "given_item": 2, "given_each": [1, null],
                "length": 3, "text": "T", "has": true, "same": true,
                "either": "t", "both": 10, "not": true, "f": "t-10-{\"j\":3}",
            })
        );
        // a field of a text is an error, as it was
        let prog = parse("source \"vx.in\"\ns = \"t\"\nx = s.f\n").unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        let e = run(&prog, &json!({}), &mut engine).err().unwrap();
        assert!(e.contains("cannot read field \"f\" of a text of 1 character"), "{e}");
    }
}

#[cfg(test)]
mod budget_tests {
    //! What one run may spend (`crate::budget`): each guard refuses with an
    //! error that names its budget, before the stack or the memory it guards
    //! is taken.
    use super::*;
    use crate::budget::{held_while, memory_error, stack_error, steps_error, value_depth_error, value_error, STEPS, VALUE};
    use serde_json::json;

    /// The error of a run of `src` on `event`, in a project at `root`.
    fn refused_in(root: &std::path::Path, src: &str, event: Value) -> String {
        let prog = parse(src).unwrap();
        let mut engine = Engine::live(root.to_path_buf(), "default".into());
        match run(&prog, &event, &mut engine) {
            Err(e) => e,
            Ok(ctx) => {
                let tail = src.lines().rev().take(2).collect::<Vec<_>>();
                panic!("the run did not fail, {} emits: {tail:?}", ctx.emits.len())
            }
        }
    }

    fn refused(src: &str) -> String {
        refused_in(&std::env::temp_dir(), src, json!({}))
    }

    /// A text of `2^n` copies of `unit`, built by doubling it.
    fn doubled(name: &str, unit: &str, n: usize) -> String {
        format!("{name} = \"{unit}\"\nfor i in [{}]:\n  {name} = {name} + {name}\nend\n", vec!["1"; n].join(","))
    }

    #[test]
    fn a_run_past_its_steps_fails_and_names_the_budget() {
        let l = (0..1000).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
        let src = format!("L = [{l}]\nn = 0\nfor a in L:\n  for b in L:\n    for c in L:\n      n = 1\n    end\n  end\nend\n");
        assert!(refused(&src).ends_with(&steps_error(STEPS)), "loops: {}", refused(&src));
        // one statement: a list filtered once for each of its items, each
        // expression a step
        let docs = vec!["{v: 1}"; 2000].join(",");
        let src = format!("L = [{docs}]\nx = len(L[len(L[v > 0]) > 0])\n");
        assert!(refused(&src).ends_with(&steps_error(STEPS)), "a filter: {}", refused(&src));
    }

    /// The steps a run of `src` on `event` took.
    fn spent_on(src: &str, event: Value) -> u64 {
        let prog = parse(src).unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, &event, &mut engine).unwrap();
        engine.meter.spent()
    }

    /// A list of `2^n` copies of `item`, built by doubling it.
    fn listed(name: &str, item: &str, n: usize) -> String {
        format!("{name} = [{item}]\nfor i in [{}]:\n  {name} = {name} + {name}\nend\n", vec!["1"; n].join(","))
    }

    #[test]
    fn an_operation_takes_a_step_for_each_kib_it_walks_where_it_is() {
        // each operation walks 1 MiB or more where it is, 64 times, and
        // copies nothing: a text of 1 MiB, a list of 32,768 items. `upper`
        // and `lower` copy their text as well.
        const TIMES: u64 = 64;
        let times = |body: &str| format!("for i in [{}]:\n  {body}\nend\n", vec!["1"; TIMES as usize].join(","));
        let text = doubled("t", "x", 20);
        let blank = doubled("t", " ", 20);
        let list = listed("l", "0", 15);
        let fields: Map<String, Value> = (0..1 << 15).map(|i| (format!("k{i}"), json!(i))).collect();
        let key = "x".repeat(1 << 20);
        // 16 keys of 64 KiB: what equal walks is the keys, not the fields
        let long_keys: Map<String, Value> =
            (0..16).map(|i| (format!("{i:02}{}", "k".repeat((1 << 16) - 2)), json!(i))).collect();
        let mut nested = json!(1);
        for _ in 0..16 {
            nested = json!({"a": nested});
        }
        let cases = [
            ("len of a text", format!("{text}{}", times("n = len(t)")), json!({}), 1),
            // each space taken off walks four times more (`trimmed`)
            ("num of a text", format!("{blank}{}", times("n = num(t)")), json!({}), 5),
            ("trim of a text", format!("{blank}{}", times("n = trim(t)")), json!({}), 5),
            // 65,536 pieces of JSON, a number or a comma each, written twice
            ("a list as a text", format!("{list}{}", times("n = str(l)")), json!({}), 4),
            // and once for a response, which the failed `try` undoes, as a
            // run answers once
            ("a list in a response", format!("{list}{}", times("try:\n    respond 200, l\n    emit 1, 1\n  catch:\n  end")), json!({}), 2),
            // a search walks the text four times over, and what it looks
            // for eight times (`search_walk`)
            ("a text in a text", format!("{text}{}", times("n = \"zz\" in t")), json!({}), 4),
            ("a text in itself", format!("{text}{}", times("n = t in t")), json!({}), 12),
            ("texts in order", format!("{text}u = t + \"\"\n{}", times("n = t < u")), json!({}), 1),
            ("texts equal", format!("{text}u = t + \"\"\n{}", times("n = t == u")), json!({}), 1),
            ("lists equal", format!("{list}m = l + []\n{}", times("n = l != m")), json!({}), 1),
            ("docs equal", format!("e = d\n{}", times("n = d == e")), json!({"d": fields}), 1),
            ("docs equal on long keys", format!("e = d\n{}", times("n = d == e")), json!({"d": long_keys}), 1),
            ("an item in a list", format!("{list}{}", times("n = 1 in l")), json!({}), 1),
            ("a key in a doc", format!("{}d = {{a: 1}}\n{}", doubled("k", "x", 20), times("n = k in d")), json!({}), 1),
            // counted, then replaced: the text is searched twice
            ("a text replaced by nothing", format!("{text}{}", times("n = replace(t, t, \"\")")), json!({}), 24),
            // 32,768 places in a text of 32 KiB
            (
                "each place a replace takes",
                format!("{}{}", doubled("t", "x", 15), times("n = replace(t, \"x\", \"\")")),
                json!({}),
                1,
            ),
            ("a text split where it holds nothing", format!("{text}{}", times("n = split(t, t)")), json!({}), 24),
            ("upper of a text", format!("{text}{}", times("n = upper(t)")), json!({}), 2),
            // read, and written a third longer
            ("base64 of a text", format!("{text}{}", times("n = base64(t)")), json!({}), 2),
            // 524,288 characters past ASCII, each `CASED` bytes
            ("lower of a text past ASCII", format!("{}{}", doubled("t", "\u{c9}", 19), times("n = lower(t)")), json!({}), 128),
            (
                "a list of empty texts joined",
                format!("{}{}", listed("l", "\"\"", 15), times("n = join(l, \"\")")),
                json!({}),
                1,
            ),
            // each field of the read walks the key again, from the doc on
            ("a path read", times(&format!("n = o[k]{}", ".a".repeat(16))), json!({"o": {&key: nested}, "k": key}), 16),
            // the filter writes `l`: nothing is known of the list it grows
            (
                "a list grown after a write",
                format!("{}items = [{{L: 0}}]\n{}", listed("L", "0", 15), times("z = items[L == 0]\n  L = L + []")),
                json!({}),
                1,
            ),
        ];
        for (what, src, event, mib) in cases {
            let spent = spent_on(&src, event);
            assert!(spent >= TIMES * mib * 1024, "{what}: {spent} steps");
        }
    }

    #[test]
    fn a_text_of_ascii_changes_case_as_any_other_does() {
        for each in (0..128u8).map(char::from) {
            // at each place of eight bytes, and after them
            for before in 0..17 {
                let text = format!("{}{each}[`z{{A@", "m".repeat(before));
                assert_eq!(in_the_other_case(&text, b'a'), text.to_uppercase(), "{text:?}");
                assert_eq!(in_the_other_case(&text, b'A'), text.to_lowercase(), "{text:?}");
            }
        }
        assert_eq!(in_the_other_case("", b'a'), "");
    }

    #[test]
    fn a_change_of_case_that_may_pass_a_value_is_sized_first() {
        // 4,194,304 characters past ASCII, 8 MiB: changed, a text may take
        // three times its bytes, so it is sized before it is made
        let src = format!("{}n = lower(t)\n", doubled("t", "\u{c9}", 22));
        let spent = spent_on(&src, json!({}));
        let walk = (8 << 20) + (4 << 20) * CASED;
        assert!(spent >= 2 * walk as u64 / 1024, "{spent} steps");
    }

    #[test]
    fn base64_pays_for_each_value_it_looks_for_in_its_text() {
        for i in 0..64 {
            crate::secrets::hand_out(&format!("Bw7-looked-for-{i:04}-value"));
        }
        let text = "y".repeat(200);
        let src = format!("for i in [{}]:\n  n = base64(\"{text}\")\nend\n", vec!["1"; 64].join(","));
        let spent = spent_on(&src, json!({}));
        // 64 values at least, searched for 64 times in 200 bytes
        assert!(spent >= 64 * 64 * search_walk(&text, "Bw7-looked-for-0000-value") as u64 / 1024, "{spent} steps");
    }

    #[test]
    fn a_value_is_refused_before_it_is_built() {
        // the reviewer's text doubled 32 times reached 1.5 GiB: it stops at
        // the size of one value, and the run never holds much more
        let src = doubled("s", "x", 32);
        let (e, _, peak) = held_while(|| refused(&src));
        assert!(e.ends_with(&value_error()), "{e}");
        assert!(peak < 4 * VALUE, "the run held {} MiB", peak >> 20);
        // each way of making a text larger than what it is made of
        let mib = doubled("m", "x", 20); // 1 MiB
        let cases = [
            ("an f-string", format!("{}x = f\"{{s}}{{s}}{{s}}\"\n", doubled("s", "x", 23))),
            ("replace()", format!("{mib}x = replace(\"{}\", \"\", m)\n", "y".repeat(1024))),
            ("split()", format!("{}x = split(s, \"\")\n", doubled("s", "x", 23))),
            ("join()", format!("{mib}x = join([{}], m)\n", vec!["1"; 100].join(","))),
            // a character whose upper case is longer than it: 2 bytes to 3,
            // and 16 MiB to 24
            ("upper()", format!("{}x = upper(s)\n", doubled("s", "\u{149}", 23))),
            // 16 MiB, and a third more in base64
            ("base64()", format!("{}{}x = base64(s + m + m)\n", doubled("s", "x", 23), doubled("m", "x", 22))),
            // a quote takes two bytes in JSON: the text of the list is 16 MiB and more
            ("str()", format!("{}x = str([s])\n", doubled("s", "\\\"", 23))),
            // a list of texts of 1 MiB, doubled: its texts and its items
            ("a list", format!("{mib}l = [m]\nfor i in [1,1,1,1,1,1]:\n  l = l + l\nend\n")),
        ];
        for (how, src) in cases {
            let (e, _, peak) = held_while(|| refused(&src));
            assert!(e.ends_with(&value_error()), "{how}: {e}");
            assert!(peak < 4 * VALUE, "{how}: the run held {} MiB", peak >> 20);
        }
    }

    #[test]
    fn a_run_holds_at_most_its_memory() {
        // each value is within its budget, and together they are not
        let fields = (0..40).map(|i| format!("d.k{i} = s\n")).collect::<String>();
        let src = format!("{}d = {{}}\n{fields}", doubled("s", "x", 23));
        let (e, _, peak) = held_while(|| refused(&src));
        assert!(e.ends_with(&memory_error()), "{e}");
        assert!(peak < crate::budget::MEMORY + 4 * VALUE, "the run held {} MiB", peak >> 20);
    }

    #[test]
    fn a_value_nests_at_most_its_depth() {
        let l = vec!["1"; 200].join(",");
        let lists = format!("v = 1\nfor i in [{l}]:\n  v = [v]\nend\n");
        let docs = format!("v = 1\nfor i in [{l}]:\n  v = {{a: v}}\nend\n");
        let path = format!("v = 1\nfor i in [{}]:\n  v = [v]\nend\nx.a.b = v\n", vec!["1"; 127].join(","));
        // a list that grows where it is, one level into its variable
        let grown = format!("v = 1\nfor i in [{}]:\n  v = [v]\nend\nx = {{a: []}}\nx.a = x.a + [v]\n", vec!["1"; 127].join(","));
        for (how, src) in [("lists", lists), ("docs", docs), ("a path", path), ("a list grown at a path", grown)] {
            let e = refused(&src);
            assert!(e.ends_with(&value_depth_error()), "{how}: {e}");
        }
        // a service gives back its variables, its arguments among them:
        // invoked on what it gave, it nests one level a call
        let root = std::env::temp_dir().join(format!("vejas-budget-wrap-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        std::fs::write(root.join("services").join("wrap.vjs"), "n = 1\n").unwrap();
        let src = format!("v = 1\nfor i in [{l}]:\n  v = invoke wrap(x: v)\nend\n");
        let e = refused_in(&root, &src, json!({}));
        assert!(e.ends_with(&value_depth_error()), "invoked: {e}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_run_takes_at_most_its_stack() {
        // services that each nest 50 levels and invoke the next: each level is
        // a frame, and their sum is past the stack a run may take
        let root = std::env::temp_dir().join(format!("vejas-budget-stack-{}", std::process::id()));
        std::fs::create_dir_all(root.join("services")).unwrap();
        for i in 0..30 {
            let body = format!("r = {}invoke s{}(){}\n", "abs(".repeat(50), i + 1, ")".repeat(50));
            std::fs::write(root.join("services").join(format!("s{i}.vjs")), body).unwrap();
        }
        std::fs::write(root.join("services").join("s30.vjs"), "r = 1\n").unwrap();
        let e = refused_in(&root, "x = invoke s0()\n", json!({}));
        assert!(e.ends_with(&stack_error()), "{e}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_write_forgets_what_is_known_of_a_list_grown_in_place() {
        // a list grows small, then a write puts 15 MiB of texts where it is:
        // the next growth measures it whole, and is refused past one value
        let start = format!(
            "{}big = [{}]\nl = []\nl = l + [1]\nd = {{l: []}}\nd.l = d.l + [1]\n",
            doubled("m", "x", 20),
            vec!["m"; 15].join(", ")
        );
        let writes = [
            ("the variable set", "l = big\nl = l + [m]\n"),
            ("the place set", "d.l = big\nd.l = d.l + [m]\n"),
            ("the doc around it set", "d = {l: big}\nd.l = d.l + [m]\n"),
            ("the loop's variable", "for l in [big]:\n  l = l + [m]\nend\n"),
        ];
        for (how, write) in writes {
            let e = refused(&format!("{start}{write}"));
            assert!(e.ends_with(&value_error()), "{how}: {e}");
        }
    }

    #[test]
    fn a_catch_does_not_take_a_budget_error() {
        let src = format!(
            "try:\n  {}catch e:\n  emit \"vx.caught\", {{why: e.error}}\nend\n",
            doubled("s", "x", 32).replace('\n', "\n  ")
        );
        let e = refused(&src);
        assert!(e.ends_with(&value_error()), "{e}");
    }

    #[test]
    fn what_a_run_sends_takes_at_most_one_value_as_json() {
        // eight million quotes: 8 MiB held, 16 MiB and more as JSON
        let quotes = doubled("s", "\\\"", 23);
        let emit = format!("{quotes}emit \"vx.out\", {{s: s}}\n");
        assert!(refused(&emit).ends_with(&value_error()), "an emit: {}", refused(&emit));
        let respond = format!("api \"POST /x\"\n{quotes}respond 200, {{s: s}}\n");
        assert!(refused(&respond).ends_with(&value_error()), "a response: {}", refused(&respond));
        let remember = format!("{quotes}remember {{s: s}} for \"1d\"\n");
        assert!(refused(&remember).ends_with(&value_error()), "a key: {}", refused(&remember));
        // the JSON of the emits a run holds counts in its memory: forty emits
        // of 4 MiB hold 160 MiB, and their JSON 320 MiB more
        let many = format!("{}for i in [{}]:\n  emit \"vx.out\", {{s: s}}\nend\n", doubled("s", "\\\"", 22), vec!["1"; 40].join(","));
        assert!(refused(&many).ends_with(&memory_error()), "emits: {}", refused(&many));
    }

    #[test]
    fn a_call_is_listed_wherever_it_is_written() {
        let src = "emit \"vx.a\", {r: invoke a(x: 1)}\nif invoke b() == 1:\n  y = 1\nend\n\
                   for i in invoke c():\n  y = f\"{invoke d(v: invoke e())}\"\nend\n\
                   try:\n  z = [invoke g()]\ncatch err:\n  respond 200, invoke h()\nend\n\
                   remember str(invoke i()) for \"1d\"\ninvoke j()\nk = invoke a()\n";
        let prog = parse(src).unwrap();
        assert_eq!(prog.invokes, ["a", "b", "c", "d", "e", "g", "h", "i", "j"]);
        assert_eq!(prog.statement_invokes(), ["j", "a"]);
    }
}
