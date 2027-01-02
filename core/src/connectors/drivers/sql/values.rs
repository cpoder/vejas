//! Values to and from the server, in the text form Postgres reads and writes:
//! how a flow's value is written for a parameter of a type, and what a column
//! of a row is in a document.
//!
//! Nothing is rounded or dropped in silence: what a flow's value cannot hold
//! exactly stays the text that Postgres writes.

use std::collections::HashSet;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde_json::value::RawValue;
use serde_json::{Number, Value};

use crate::vjs::numbers::{integer, num};

const BOOL: u32 = 16;
const BYTEA: u32 = 17;
const INT8: u32 = 20;
const INT2: u32 = 21;
const INT4: u32 = 23;
const TEXT: u32 = 25;
const OID: u32 = 26;
const JSON: u32 = 114;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const BPCHAR: u32 = 1042;
const VARCHAR: u32 = 1043;
const DATE: u32 = 1082;
const TIME: u32 = 1083;
const TIMESTAMP: u32 = 1114;
const TIMESTAMPTZ: u32 = 1184;
const NUMERIC: u32 = 1700;
const JSONB: u32 = 3802;

/// The types known by name: their number, their name, and the number of
/// their arrays.
const TYPES: [(u32, &str, u32); 22] = [
    (BOOL, "bool", 1000),
    (BYTEA, "bytea", 1001),
    (18, "char", 1002),
    (19, "name", 1003),
    (INT8, "int8", 1016),
    (INT2, "int2", 1005),
    (INT4, "int4", 1007),
    (TEXT, "text", 1009),
    (OID, "oid", 1028),
    (JSON, "json", 199),
    (FLOAT4, "float4", 1021),
    (FLOAT8, "float8", 1022),
    (BPCHAR, "bpchar", 1014),
    (VARCHAR, "varchar", 1015),
    (DATE, "date", 1182),
    (TIME, "time", 1183),
    (TIMESTAMP, "timestamp", 1115),
    (TIMESTAMPTZ, "timestamptz", 1185),
    (1186, "interval", 1187),
    (NUMERIC, "numeric", 1231),
    (2950, "uuid", 2951),
    (JSONB, "jsonb", 3807),
];

/// The dimensions of an array, at most: Postgres has 6.
const DEPTH: usize = 6;

/// The type of the elements of an array type.
fn element(oid: u32) -> Option<u32> {
    TYPES.iter().find(|(_, _, array)| *array == oid).map(|(of, ..)| *of)
}

/// Whether a type, or the one of the elements of an array, is known by name.
pub fn knows(oid: u32) -> bool {
    TYPES.iter().any(|(of, _, array)| *of == oid || *array == oid)
}

/// The array of a type, or the one of texts when its name is not known.
pub fn array_of(oid: u32) -> u32 {
    let array = |oid| TYPES.iter().find(|(of, ..)| *of == oid).map(|(.., array)| *array);
    array(oid).or_else(|| array(TEXT)).unwrap_or(oid)
}

/// `int8`, `text[]`, else `type 12345`.
pub fn type_name(oid: u32) -> String {
    let named = |oid| TYPES.iter().find(|(of, ..)| *of == oid).map(|(_, name, _)| *name);
    match (named(oid), element(oid).and_then(named)) {
        (Some(name), _) => name.into(),
        (_, Some(name)) => format!("{name}[]"),
        _ => format!("type {oid}"),
    }
}

/// Two columns of one name would be one field of the row's document.
pub fn columns<S: AsRef<str>>(names: &[S]) -> Result<(), String> {
    let mut seen = HashSet::new();
    match names.iter().map(AsRef::as_ref).find(|name| !seen.insert(*name)) {
        Some(name) => Err(format!("two columns are named {name:?}: name one with `as`")),
        None => Ok(()),
    }
}

// ─────────────────────────────── parameters ───────────────────────────────

/// The text that a parameter of type `oid` is given for `value`, None for
/// NULL. A refusal calls the value `{value}`, and never shows it.
#[cfg(test)]
pub fn bound(oid: u32, value: &Value) -> Result<Option<String>, String> {
    bound_as(oid, value, "value")
}

/// [`bound`], for the value the statement writes `{name}`.
pub fn bound_as(oid: u32, value: &Value, name: &str) -> Result<Option<String>, String> {
    if value.is_null() {
        return Ok(None);
    }
    if matches!(oid, JSON | JSONB) {
        return Ok(Some(value.to_string()));
    }
    let text = match (element(oid), value) {
        (Some(of), Value::Array(items)) => array(of, items, None, name, 1)?,
        (_, Value::Array(_)) => return Err(structured(oid, "a list", name)),
        (_, Value::Object(_)) => return Err(structured(oid, "a document", name)),
        // the flow holds bytes as their base64, as a row gives them
        (_, value) if oid == BYTEA => {
            let bytes = value.as_str().and_then(|text| STANDARD.decode(text).ok());
            let bytes = bytes.ok_or_else(|| format!("{{{name}}} is no base64: a bytea takes the base64 of its bytes"))?;
            hex(&bytes)
        }
        (_, value) if matches!(oid, DATE | TIME | TIMESTAMP | TIMESTAMPTZ) && counted(value) => {
            let wants = type_name(oid);
            return Err(format!(
                "{{{name}}} is a number, and a {wants} takes a text: write to_timestamp({{{name}}}) for seconds since 1970"
            ));
        }
        (_, Value::String(text)) if matches!(oid, DATE | TIME | TIMESTAMP | TIMESTAMPTZ) => dated(oid, text, name)?,
        (_, Value::String(text)) => text.clone(),
        (_, Value::Number(n)) => written(oid, n),
        (_, other) => other.to_string(),
    };
    Ok(Some(text))
}

/// [`bound_as`], for a value of a message. `own` is the text that the message
/// has for it: what a number that is no integer and a document are given as,
/// since a double may round the one, and the other may differ when it is
/// written again. So it is for each element of a list that goes to an array.
pub fn bound_of(oid: u32, value: &Value, name: &str, own: impl FnOnce() -> Option<String>) -> Result<Option<String>, String> {
    if let (Some(of), Value::Array(items)) = (element(oid), value) {
        return array(of, items, own().as_deref(), name, 1).map(Some);
    }
    let bound = bound_as(oid, value, name)?;
    let whole = match value {
        Value::Null => return Ok(bound),
        _ if matches!(oid, JSON | JSONB) => false,
        Value::Number(n) if n.is_f64() => matches!(oid, INT2 | INT4 | INT8 | OID),
        _ => return Ok(bound),
    };
    // An integer type reads no fraction and no exponent: it is given the whole
    // number, unless a double may be another one. 15 digits are always exact.
    let digits = |text: &String| text.bytes().filter(u8::is_ascii_digit).count();
    // The zeros of a fraction that says nothing are left out.
    let exact = |own: String| match own.split_once('.') {
        Some((number, zeros)) if whole && zeros.bytes().all(|c| c == b'0') => number.to_string(),
        _ => own,
    };
    Ok(own().filter(|own| !whole || digits(own) > 15).map(exact).or(bound))
}

/// [`bound_as`], for the message itself, `{@body}`: as it came, whatever it
/// holds.
pub fn bound_body(oid: u32, body: &[u8]) -> Result<String, String> {
    match oid {
        BYTEA => Ok(hex(body)),
        JSON | JSONB | TEXT | VARCHAR => String::from_utf8(body.to_vec())
            .map_err(|_| format!("the message is not UTF-8: a {} cannot hold it, and a bytea can", type_name(oid))),
        _ => Err(format!(
            "{{@body}} is the message as it came, for a json, a text or a bytea: the statement takes {} there: write \
             {{@body}}::text, and cast it",
            type_name(oid)
        )),
    }
}

/// `bytes` as a bytea is written: `\x` and two digits for each byte.
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(2 + 2 * bytes.len());
    out.push_str("\\x");
    for &byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 15)] as char);
    }
    out
}

fn structured(oid: u32, what: &str, name: &str) -> String {
    match oid {
        TEXT | VARCHAR | BPCHAR => format!("{{{name}}} is {what}: the statement takes text there: write {{{name}}}::jsonb"),
        oid if knows(oid) => format!("{{{name}}} is {what}: the statement takes {} there", type_name(oid)),
        _ => format!("{{{name}}} is {what}: the statement takes one value there, as its text"),
    }
}

/// A number as a parameter of type `oid` reads it: an integer type takes no
/// `.0` and no exponent.
fn written(oid: u32, n: &Number) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() && f.fract() == 0.0 && matches!(oid, INT2 | INT4 | INT8 | OID) => f.to_string(),
        _ => n.to_string(),
    }
}

/// A number, or the text of one that counts seconds or milliseconds: Postgres
/// would read its last four digits as a month and a day.
fn counted(value: &Value) -> bool {
    match value {
        Value::Number(_) => true,
        Value::String(text) => (9..=13).contains(&text.len()) && text.bytes().all(|c| c.is_ascii_digit()),
        _ => false,
    }
}

/// What a text says, in the forms of ISO 8601 and in those that Postgres
/// writes: `2026-12-28`, `10:15`, `2026-12-28T10:15:00.5+02:00`,
/// `20261228T101500Z`, `0044-03-15 10:15:00+00 BC`.
struct Moment {
    day: bool,
    /// The time of the day, and whether it is another than midnight.
    time: Option<bool>,
    /// The zone, and whether it is another than UTC.
    zone: Option<bool>,
    /// The text as Postgres reads it: after digits, it takes the `-` of an
    /// offset for one of a date.
    given: String,
}

/// None for a text in another form. Postgres reads many others, some by a
/// guess (`01/02/03`), some with a part left out (`CET 2026-12-28 10:15`).
fn moment(text: &str) -> Option<Moment> {
    let given = text;
    let text = given.trim();
    let (text, era) = text.strip_suffix(" BC").map_or((text, ""), |text| (text, " BC"));
    let day = match text.bytes().take_while(u8::is_ascii_digit).count() {
        // Postgres writes the years past 9999 with all their digits
        year @ 4..=6 => after(&text[year..], "-00-00"),
        8 => Some(&text[8..]),
        _ => None,
    };
    let rest = day.unwrap_or(text);
    let timed = match day {
        Some(rest) => rest.strip_prefix(['T', 't', ' ']).and_then(clock),
        None => Some(clock(rest.strip_prefix(['T', 't']).unwrap_or(rest))?),
    };
    let (time, rest) = timed.map_or((None, rest), |(time, rest)| (Some(time), rest));
    let offset = rest.trim_start();
    let given = if offset.starts_with('-') {
        format!("{} {offset}{era}", text[..text.len() - offset.len()].trim_end())
    } else {
        given.to_owned()
    };
    Some(Moment { day: day.is_some(), time, zone: zone(offset)?, given })
}

/// Whether the time that `text` starts with is another than midnight, and what
/// follows it. None too for an hour that no day has, written without its
/// colons: Postgres takes `250000` for an hour of the next day.
fn clock(text: &str) -> Option<(bool, &str)> {
    let shapes = ["00:00:00", "00:00", "000000", "0000"];
    let (shape, mut rest) = shapes.iter().find_map(|shape| Some((*shape, after(text, shape)?)))?;
    if matches!(shape, "00:00:00" | "000000") {
        if let Some(fraction) = rest.strip_prefix('.').filter(|f| f.starts_with(|c: char| c.is_ascii_digit())) {
            rest = fraction.trim_start_matches(|c: char| c.is_ascii_digit());
        }
    }
    let time = &text[..text.len() - rest.len()];
    let other = time.bytes().any(|c| matches!(c, b'1'..=b'9'));
    let two = |at: usize| time.get(at..at + 2).and_then(|digits| digits.parse::<u8>().ok()).unwrap_or(0);
    let (hour, minute, second) = (two(0), two(2), two(4));
    let in_a_day = if hour == 24 { !time[2..].bytes().any(|c| matches!(c, b'1'..=b'9')) } else { hour < 24 };
    (shape.contains(':') || in_a_day && minute < 60 && second <= 60).then_some((other, rest))
}

/// What `text` says of a zone when it says nothing else: no zone, or whether
/// it is another than UTC. None for another text, the name of a zone too.
fn zone(text: &str) -> Option<Option<bool>> {
    if text.is_empty() {
        return Some(None);
    }
    if ["Z", "UTC", "GMT"].iter().any(|utc| text.eq_ignore_ascii_case(utc)) {
        return Some(Some(false));
    }
    let offset = text.strip_prefix(['+', '-'])?;
    let written = ["00", "00:00", "0000", "00:00:00"].iter().any(|shape| shaped(offset, shape));
    written.then(|| Some(offset.bytes().any(|c| matches!(c, b'1'..=b'9'))))
}

/// What follows a start of this shape, if `text` has it.
fn after<'a>(text: &'a str, shape: &str) -> Option<&'a str> {
    let (start, rest) = text.split_at_checked(shape.len())?;
    shaped(start, shape).then_some(rest)
}

/// A text as a type of days or times takes it, or why it is not given to it:
/// Postgres would drop a part of it, or take as said what it does not say,
/// without a word.
fn dated(oid: u32, text: &str, name: &str) -> Result<String, String> {
    let wants = type_name(oid);
    let example = match oid {
        DATE => "2026-12-28",
        TIME => "10:15:00",
        TIMESTAMP => "2026-12-28T10:15:00",
        _ => "2026-12-28T10:15:00Z",
    };
    if oid != TIME && matches!(text, "infinity" | "-infinity") {
        return Ok(text.to_owned());
    }
    let Some(Moment { day, time, zone, given }) = moment(text).filter(|said| said.day || oid == TIME) else {
        return Err(format!(
            "{{{name}}} is no {wants} as {example} is one: write {{{name}}}::text::{wants} to have PostgreSQL read it its \
             own way"
        ));
    };
    let has = |what: &str| format!("{{{name}}} has {what}, which a {wants} would drop");
    match oid {
        DATE if time == Some(true) => Err(format!(
            "{}: write ({{{name}}}::timestamptz at time zone 'UTC')::date, with the zone whose day it is, or give the \
             day alone",
            has("a time")
        )),
        TIME if day => Err(format!("{}: write {{{name}}}::timestamptz::time, or give the time alone", has("a date"))),
        TIME if zone == Some(true) => Err(format!("{}: give the time without it", has("an offset"))),
        TIMESTAMP if zone == Some(true) => {
            Err(format!("{}: write {{{name}}}::timestamptz, or give the time without it", has("an offset")))
        }
        TIMESTAMPTZ if zone.is_none() => Err(format!(
            "{{{name}}} has no offset, and a {wants} is an instant: write {{{name}}}::timestamp at time zone 'UTC', with \
             the zone that it is in, or give it with its offset"
        )),
        _ => Ok(given),
    }
}

/// A list as an array's text, each element quoted. `own` is the text that the
/// message has for the list, if there is one: it is read beside the values,
/// one level after the other.
fn array(of: u32, items: &[Value], own: Option<&str>, name: &str, depth: usize) -> Result<String, String> {
    // where the two readings have not the same shape, the value's is taken
    let written = own.and_then(|own| serde_json::from_str::<Vec<&RawValue>>(own).ok());
    let written = written.filter(|written| written.len() == items.len());
    let mut out = String::from("{");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let own = written.as_ref().map(|written| written[i].get());
        match item {
            Value::Null => out.push_str("NULL"),
            // in an array of json, a list is an element and no dimension
            Value::Array(inner) if !matches!(of, JSON | JSONB) => {
                // Postgres 17 reads `{{},{}}` as the empty array
                if inner.is_empty() {
                    return Err(format!("{{{name}}} has an empty list in a list, which an array cannot keep"));
                }
                if depth == DEPTH {
                    return Err(format!("{{{name}}} has lists deeper than the {DEPTH} dimensions of an array"));
                }
                out.push_str(&array(of, inner, own, name, depth + 1)?);
            }
            item => {
                // not null, checked above: there is a text
                let text = bound_of(of, item, name, || own.map(str::to_owned))?.unwrap_or_default();
                out.push('"');
                for c in text.chars() {
                    if matches!(c, '"' | '\\') {
                        out.push('\\');
                    }
                    out.push(c);
                }
                out.push('"');
            }
        }
    }
    out.push('}');
    Ok(out)
}

// ────────────────────────────────── rows ──────────────────────────────────

/// What a column of type `oid` is in a row's document, from the text the
/// server writes, None for NULL.
pub fn read(oid: u32, text: Option<&str>) -> Value {
    let Some(text) = text else { return Value::Null };
    let as_text = || Value::String(text.into());
    match oid {
        BOOL => match text {
            "t" => Value::Bool(true),
            "f" => Value::Bool(false),
            _ => as_text(),
        },
        INT2 | INT4 | INT8 | NUMERIC => number(text),
        FLOAT4 | FLOAT8 => float(text),
        JSON | JSONB => document(text),
        TIMESTAMPTZ => instant(text, true).map_or_else(as_text, Value::String),
        TIMESTAMP => instant(text, false).map_or_else(as_text, Value::String),
        BYTEA => bytes(text).map_or_else(as_text, |bytes| {
            let encoded = STANDARD.encode(&bytes);
            // the base64 of a credential is masked as the credential is
            if let Ok(text) = std::str::from_utf8(&bytes) {
                crate::secrets::derived(text, &encoded);
            }
            Value::String(encoded)
        }),
        _ => element(oid).and_then(|of| list(of, text)).unwrap_or_else(as_text),
    }
}

/// The sign, the digits without the zeros at both ends, and the power of ten
/// of the last one: what two texts of one decimal value share. None for what
/// writes no decimal number.
fn decimal(text: &str) -> Option<(bool, String, i64)> {
    let (negative, text) = text.strip_prefix('-').map_or((false, text), |rest| (true, rest));
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if whole.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let kept = digits.trim_end_matches('0');
    let power = i64::from(exponent) - fraction.len() as i64 + (digits.len() - kept.len()) as i64;
    let kept = kept.trim_start_matches('0');
    Some(if kept.is_empty() { (false, String::new(), 0) } else { (negative, kept.into(), power) })
}

/// The number that a flow holds for `text`, when written back it is the same
/// value.
fn exact(text: &str) -> Option<Number> {
    let value = decimal(text)?;
    // `12.00` is the integer 12, whatever its size
    let short = match text.split_once('.') {
        Some((whole, fraction)) if fraction.bytes().all(|c| c == b'0') => whole,
        _ => text,
    };
    let number = integer(short).or_else(|| {
        let f = short.parse::<f64>().ok().filter(|f| f.is_finite())?;
        match num(f) {
            Value::Number(n) => Some(n),
            _ => None,
        }
    })?;
    (decimal(&number.to_string())? == value).then_some(number)
}

fn number(text: &str) -> Value {
    exact(text).map_or_else(|| Value::String(text.into()), Value::Number)
}

/// A float column holds a float, and so does a flow: any text of a finite one
/// is a number. Postgres writes 1e23 as `9.999999999999999e+22`, the same
/// float.
fn float(text: &str) -> Value {
    match text.parse::<f64>() {
        Ok(f) if f.is_finite() => num(f),
        _ => Value::String(text.into()),
    }
}

/// The value a JSON text writes, each of its numbers by the rule of numbers.
/// The text itself where a value would lose something: a key written twice in
/// one object, or what is not read (a lone surrogate, past 128 levels).
fn document(text: &str) -> Value {
    checked(text)
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_else(|| Value::String(text.into()))
}

/// `text` with each number that no number holds exactly written as a text.
/// None if an object writes a key twice.
fn checked(text: &str) -> Option<String> {
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    // the keys of each object that is open
    let mut objects: Vec<HashSet<String>> = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let end = match b[i] {
            b'"' => {
                let mut j = i + 1;
                while j < b.len() && b[j] != b'"' {
                    j += if b[j] == b'\\' { 2 } else { 1 };
                }
                let end = (j + 1).min(b.len());
                // a text before a `:` is a key
                if text[end..].trim_start().starts_with(':') {
                    let key = serde_json::from_str::<String>(&text[i..end]).ok()?;
                    if !objects.last_mut()?.insert(key) {
                        return None;
                    }
                }
                out.push_str(&text[i..end]);
                end
            }
            b'-' | b'0'..=b'9' => {
                let mut end = i + 1;
                while b.get(end).is_some_and(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E' | b'+' | b'-')) {
                    end += 1;
                }
                out.push_str(&number(&text[i..end]).to_string());
                end
            }
            c => {
                match c {
                    b'{' => objects.push(HashSet::new()),
                    b'}' => {
                        objects.pop();
                    }
                    _ => {}
                }
                // a character past ASCII is only found in a text
                let end = i + text[i..].chars().next().map_or(1, char::len_utf8);
                out.push_str(&text[i..end]);
                end
            }
        };
        i = end;
    }
    Some(out)
}

/// Whether `text` has the characters of `shape`, a digit for each `0`.
fn shaped(text: &str, shape: &str) -> bool {
    text.len() == shape.len()
        && text.bytes().zip(shape.bytes()).all(|(c, s)| if s == b'0' { c.is_ascii_digit() } else { c == s })
}

/// `2026-11-27 09:15:00.5+00` as `2026-11-27T09:15:00.500Z`: three digits
/// after the second, six when there are more than three. With `zoned`, the
/// text ends with its offset. None for what is no such time: `infinity`, a
/// year before Christ or past 9999.
fn instant(text: &str, zoned: bool) -> Option<String> {
    let date = text.get(..10).filter(|date| shaped(date, "0000-00-00"))?;
    let time = text.get(11..19).filter(|time| shaped(time, "00:00:00"))?;
    if text.as_bytes()[10] != b' ' {
        return None;
    }
    let mut rest = &text[19..];
    let mut fraction = "";
    if let Some(after) = rest.strip_prefix('.') {
        let end = after.find(|c: char| !c.is_ascii_digit()).unwrap_or(after.len());
        (fraction, rest) = after.split_at(end);
        if !(1..=6).contains(&fraction.len()) {
            return None;
        }
    }
    let offset = match rest {
        "" if !zoned => String::new(),
        "+00" if zoned => "Z".into(),
        // a session of another zone: the same instant, its offset kept
        _ if zoned => {
            let sign = rest.get(..1).filter(|sign| matches!(*sign, "+" | "-"))?;
            let hours = &rest[1..];
            if shaped(hours, "00") {
                format!("{sign}{hours}:00")
            } else if shaped(hours, "00:00") {
                format!("{sign}{hours}")
            } else {
                return None;
            }
        }
        _ => return None,
    };
    let width = if fraction.len() > 3 { 6 } else { 3 };
    Some(format!("{date}T{time}.{fraction:0<width$}{offset}"))
}

/// The bytes of a bytea as the server writes it, in `hex` or in `escape`
/// (its setting `bytea_output`).
fn bytes(text: &str) -> Option<Vec<u8>> {
    if let Some(hex) = text.strip_prefix("\\x") {
        let digit = |c: &u8| (*c as char).to_digit(16);
        let pairs = hex.as_bytes().chunks(2);
        return pairs.map(|p| Some((digit(&p[0])? * 16 + digit(p.get(1)?)?) as u8)).collect();
    }
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&c, after)) = rest.split_first() {
        rest = after;
        if c != b'\\' {
            out.push(c);
        } else if let Some(after) = rest.strip_prefix(b"\\") {
            out.push(b'\\');
            rest = after;
        } else {
            let octal = std::str::from_utf8(rest.get(..3)?).ok()?;
            out.push(u8::from_str_radix(octal, 8).ok()?);
            rest = &rest[3..];
        }
    }
    Some(out)
}

/// An array's text as a list, its elements of type `of`. None for what is no
/// such text, and for an array whose bounds do not start at 1
/// (`[0:1]={1,2}`), which a list would lose.
fn list(of: u32, text: &str) -> Option<Value> {
    let (value, rest) = nested(of, text, 1)?;
    rest.is_empty().then_some(value)
}

/// The list at the start of `text`, and what follows it.
fn nested(of: u32, text: &str, depth: usize) -> Option<(Value, &str)> {
    let mut rest = text.strip_prefix('{')?;
    let mut items = Vec::new();
    if let Some(after) = rest.strip_prefix('}') {
        return Some((Value::Array(items), after));
    }
    loop {
        if rest.starts_with('{') {
            // a list in an array of json is an element: what has more
            // dimensions stays its text
            if depth == DEPTH || matches!(of, JSON | JSONB) {
                return None;
            }
            let (item, after) = nested(of, rest, depth + 1)?;
            items.push(item);
            rest = after;
        } else if let Some(quoted) = rest.strip_prefix('"') {
            let mut item = String::new();
            let mut chars = quoted.char_indices();
            rest = loop {
                match chars.next()? {
                    (at, '"') => break &quoted[at + 1..],
                    (_, '\\') => item.push(chars.next()?.1),
                    (_, c) => item.push(c),
                }
            };
            items.push(read(of, Some(&item)));
        } else {
            let end = rest.find([',', '}'])?;
            let (item, after) = rest.split_at(end);
            items.push(read(of, (item != "NULL").then_some(item)));
            rest = after;
        }
        if let Some(after) = rest.strip_prefix('}') {
            return Some((Value::Array(items), after));
        }
        rest = rest.strip_prefix(',')?;
    }
}
