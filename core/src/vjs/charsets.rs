//! The encodings that `decode` and `encode` know, and that the `charset` of a
//! service's answer may name (ADR-0054). Nothing is guessed nor replaced: a
//! byte that the encoding does not have, and a character that it cannot write,
//! fail and are named.

use std::collections::HashMap;

use base64::Engine as _;
use serde_json::Value;

use super::{hides, told, walk, At, Expr, Node, Stmt};
use crate::budget::Meter;

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 2] = ["decode", "encode"];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Charset {
    Utf8,
    Ascii,
    Latin1,
    Latin9,
    Windows1252,
    Utf16Le,
    Utf16Be,
    /// Read by its byte order mark, written little-endian with it.
    Utf16,
}

const KNOWN: [(&str, Charset); 8] = [
    ("utf-8", Charset::Utf8),
    ("us-ascii", Charset::Ascii),
    ("iso-8859-1", Charset::Latin1),
    ("iso-8859-15", Charset::Latin9),
    ("windows-1252", Charset::Windows1252),
    ("utf-16le", Charset::Utf16Le),
    ("utf-16be", Charset::Utf16Be),
    ("utf-16", Charset::Utf16),
];

/// The code points of windows-1252 from 0x80 to 0x9F, 0 where it has none. Its
/// other bytes are the code points of the same number.
const WINDOWS_1252: [u16; 32] = [
    0x20AC, 0, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0, 0x017D, 0,
    0, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0, 0x017E,
    0x0178,
];

/// The bytes of iso-8859-15 that are not the code point of the same number.
const LATIN_9: [(u8, u16); 8] = [
    (0xA4, 0x20AC),
    (0xA6, 0x0160),
    (0xA8, 0x0161),
    (0xB4, 0x017D),
    (0xB8, 0x017E),
    (0xBC, 0x0152),
    (0xBD, 0x0153),
    (0xBE, 0x0178),
];

impl Charset {
    /// The encoding of that name, whatever the case.
    pub(crate) fn named(name: &str) -> Option<Charset> {
        KNOWN.iter().find(|(known, _)| known.eq_ignore_ascii_case(name)).map(|(_, charset)| *charset)
    }

    pub(crate) fn name(self) -> &'static str {
        KNOWN.iter().find(|(_, charset)| *charset == self).map_or("", |(name, _)| name)
    }

    /// The character of one byte, in the encodings of one byte a character.
    fn of_byte(self, byte: u8) -> Option<char> {
        let code = match self {
            Charset::Ascii if byte > 0x7F => return None,
            Charset::Windows1252 if (0x80..0xA0).contains(&byte) => match WINDOWS_1252[usize::from(byte - 0x80)] {
                0 => return None,
                code => code,
            },
            Charset::Latin9 => LATIN_9.iter().find(|(b, _)| *b == byte).map_or(u16::from(byte), |(_, code)| *code),
            _ => u16::from(byte),
        };
        char::from_u32(u32::from(code))
    }

    /// The byte of one character, in the encodings of one byte a character.
    fn byte_of(self, c: char) -> Option<u8> {
        if let Ok(byte) = u8::try_from(u32::from(c)) {
            // the byte of the same number, unless it is another character's
            if self.of_byte(byte) == Some(c) {
                return Some(byte);
            }
            return None;
        }
        match self {
            Charset::Windows1252 => {
                let at = WINDOWS_1252.iter().position(|code| u32::from(*code) == u32::from(c))?;
                u8::try_from(0x80 + at).ok()
            }
            Charset::Latin9 => LATIN_9.iter().find(|(_, code)| u32::from(*code) == u32::from(c)).map(|(b, _)| *b),
            _ => None,
        }
    }
}

/// Why bytes are no text of an encoding.
pub(crate) enum NotText {
    /// A byte that the encoding does not have, and its place from 1.
    Byte(u8, usize),
    Other(String),
}

impl NotText {
    /// In words. `hidden`: the bytes are a secret's, and none of them is told.
    pub(crate) fn told(&self, charset: Charset, hidden: bool) -> String {
        let name = charset.name();
        match self {
            NotText::Byte(_, at) if hidden => format!("{name} does not have byte {at} of those that the base64 holds"),
            NotText::Byte(byte, at) => {
                format!("{name} has no byte 0x{byte:02X}, here byte {at} of those that the base64 holds")
            }
            NotText::Other(why) => why.clone(),
        }
    }
}

/// The characters that `bytes` are, a byte order mark at their start left out.
/// `sized`: asked before the text is made, with the bytes it will take.
pub(crate) fn decode(
    bytes: &[u8],
    charset: Charset,
    sized: &mut dyn FnMut(usize) -> Result<(), String>,
) -> Result<Result<String, NotText>, String> {
    let utf16 = |bytes: &[u8], little: bool, sized: &mut dyn FnMut(usize) -> Result<(), String>| {
        let name = if little { "utf-16le" } else { "utf-16be" };
        if bytes.len() % 2 != 0 {
            let why = format!("{name} takes an even number of bytes, and there are {}", bytes.len());
            return Ok(Err(NotText::Other(why)));
        }
        let mark: &[u8] = if little { &[0xFF, 0xFE] } else { &[0xFE, 0xFF] };
        let skipped = if bytes.starts_with(mark) { 2 } else { 0 };
        let units = || {
            bytes[skipped..].chunks_exact(2).map(move |pair| {
                let pair = [pair[0], pair[1]];
                if little {
                    u16::from_le_bytes(pair)
                } else {
                    u16::from_be_bytes(pair)
                }
            })
        };
        let (mut size, mut at) = (0usize, skipped + 1);
        for c in char::decode_utf16(units()) {
            let Ok(c) = c else {
                let why = format!("byte {at} of these {name} is half of a pair, alone");
                return Ok(Err(NotText::Other(why)));
            };
            size += c.len_utf8();
            at += c.len_utf16() * 2;
        }
        sized(size)?;
        let mut text = String::with_capacity(size);
        text.extend(char::decode_utf16(units()).filter_map(Result::ok));
        Ok(Ok(text))
    };
    match charset {
        Charset::Utf8 => {
            let bytes = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
            match std::str::from_utf8(bytes) {
                Ok(text) => {
                    sized(text.len())?;
                    Ok(Ok(text.to_string()))
                }
                Err(e) => {
                    let why = format!("these bytes are no utf-8 from byte {}", e.valid_up_to() + 1);
                    Ok(Err(NotText::Other(why)))
                }
            }
        }
        Charset::Utf16Le => utf16(bytes, true, sized),
        Charset::Utf16Be => utf16(bytes, false, sized),
        Charset::Utf16 => match bytes {
            [0xFF, 0xFE, ..] => utf16(bytes, true, sized),
            [0xFE, 0xFF, ..] => utf16(bytes, false, sized),
            [] => Ok(Ok(String::new())),
            _ => Ok(Err(NotText::Other(
                "utf-16 is read by its mark, FF FE or FE FF, and these bytes begin with none: say utf-16le or utf-16be"
                    .into(),
            ))),
        },
        _ => {
            let mut size = 0usize;
            for (at, byte) in bytes.iter().enumerate() {
                match charset.of_byte(*byte) {
                    Some(c) => size += c.len_utf8(),
                    None => return Ok(Err(NotText::Byte(*byte, at + 1))),
                }
            }
            sized(size)?;
            let mut text = String::with_capacity(size);
            text.extend(bytes.iter().filter_map(|byte| charset.of_byte(*byte)));
            Ok(Ok(text))
        }
    }
}

/// The bytes of `text`, or the first character that the encoding lacks, with
/// its place from 1. `sized`: asked before they are made, with how many.
pub(crate) fn encode(
    text: &str,
    charset: Charset,
    sized: &mut dyn FnMut(usize) -> Result<(), String>,
) -> Result<Result<Vec<u8>, (char, usize)>, String> {
    Ok(Ok(match charset {
        Charset::Utf8 => {
            sized(text.len())?;
            text.as_bytes().to_vec()
        }
        Charset::Utf16Le | Charset::Utf16Be | Charset::Utf16 => {
            let mark = (charset == Charset::Utf16).then_some(0xFEFF_u16);
            let size = 2 * (text.encode_utf16().count() + usize::from(mark.is_some()));
            sized(size)?;
            let mut bytes = Vec::with_capacity(size);
            for unit in mark.into_iter().chain(text.encode_utf16()) {
                bytes.extend(if charset == Charset::Utf16Be { unit.to_be_bytes() } else { unit.to_le_bytes() });
            }
            bytes
        }
        _ => {
            let mut size = 0usize;
            for (at, c) in text.chars().enumerate() {
                if charset.byte_of(c).is_none() {
                    return Ok(Err((c, at + 1)));
                }
                size += 1;
            }
            sized(size)?;
            let mut bytes = Vec::with_capacity(size);
            bytes.extend(text.chars().filter_map(|c| charset.byte_of(c)));
            bytes
        }
    }))
}

/// Why a text is no base64: a place in it, from 1, and never what is there,
/// which may be a credential's.
pub(crate) fn no_base64(why: base64::DecodeError) -> String {
    use base64::DecodeError;
    match why {
        DecodeError::InvalidByte(at, _) => format!("its character {} has no place there", at + 1),
        DecodeError::InvalidLastSymbol(at, _) => format!("its character {} is cut short", at + 1),
        DecodeError::InvalidLength(_) => "its length is that of no base64".into(),
        DecodeError::InvalidPadding => "its padding is not the one of its length".into(),
    }
}

fn none_known(told: &str) -> String {
    let names: Vec<&str> = KNOWN.iter().map(|(name, _)| *name).collect();
    format!("{told} is no encoding that it knows: {}", names.join(", "))
}

/// Refuses an encoding that the source writes, a literal or a constant that
/// the flow sets once, and that is none.
pub(super) fn check(stmts: &[Stmt], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_some() || !NAMES.contains(&name.as_str()) {
            return;
        }
        let written = match args.get(1) {
            Some(Expr::Lit(value)) => Some(value),
            Some(Expr::Var(constant)) => constants.get(constant.as_str()).copied(),
            _ => None,
        };
        let why = match written {
            Some(Value::String(text)) if Charset::named(text).is_some() => return,
            Some(value @ Value::String(_)) => none_known(&value.to_string()),
            Some(value) => format!("the encoding is {}, not a text", told(args.get(1), value)),
            None => return,
        };
        refused = Some(at.say(format!("{name}: {why}")));
    });
    refused.map_or(Ok(()), Err)
}

/// `decode(base64, encoding)` and `encode(text, encoding)`, on their values.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    let value = values.first().copied().unwrap_or(&super::NULL);
    let says = |why: String| at.say(format!("{name}: {why}"));
    let charset = match values.get(1).copied().unwrap_or(&super::NULL) {
        Value::String(text) => {
            Charset::named(text).ok_or_else(|| says(none_known(&told(args.get(1), &Value::String(text.clone())))))?
        }
        other => return Err(says(format!("the encoding is {}, not a text", told(args.get(1), other)))),
    };
    if value.is_null() {
        return Ok(Value::Null);
    }
    let hidden = args.first().is_some_and(hides);
    if name == "encode" {
        let text = super::text_ref(value, meter)?;
        meter.walk(text.len())?;
        let mut sized = |bytes: usize| meter.room(bytes.div_ceil(3).saturating_mul(4));
        let bytes = encode(&text, charset, &mut sized)?.map_err(|(c, place)| {
            let which = match hidden {
                true => format!("character {place} of the text"),
                false => format!("\"{c}\" (U+{:04X}), character {place} of the text", u32::from(c)),
            };
            says(format!("{} cannot write {which}", charset.name()))
        })?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        // a credential in the text is masked in what is made of it, as in the
        // clear (`base64` does the same)
        meter.walk(crate::secrets::derived(&text, &encoded))?;
        return Ok(Value::String(encoded));
    }
    let Value::String(base64) = value else {
        return Err(says(format!("it takes the base64 of bytes, a text: {} is none", told(args.first(), value))));
    };
    meter.walk(base64.len())?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64)
        .map_err(|why| says(format!("that is no base64: {}", no_base64(why))))?;
    let text = decode(&bytes, charset, &mut |size| meter.room(size))?.map_err(|why| says(why.told(charset, hidden)))?;
    // what the base64 of a credential holds is masked as it is
    meter.walk(crate::secrets::derived(base64, &text))?;
    Ok(Value::String(text))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::super::{parse, run, Engine};

    /// What `x = src` gives of `event`, or the run's error.
    fn x(src: &str, event: Value) -> Result<Value, String> {
        let prog = parse(&format!("emit \"vx.t\", {{x: {src}}}\n"))?;
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, &event, &mut engine).map(|ctx| ctx.emits[0].1["x"].clone())
    }

    #[test]
    fn a_text_goes_to_the_bytes_of_an_encoding_and_back() {
        // the text, the encoding, the base64 of its bytes
        for (text, name, bytes) in [
            ("é€", "utf-8", "w6nigqw="),
            ("a;b", "US-ASCII", "YTti"),
            ("é¤", "iso-8859-1", "6aQ="),
            ("é€Šœ", "ISO-8859-15", "6aSmvQ=="),
            ("é€œŸ", "Windows-1252", "6YCcnw=="),
            ("é𝄞", "utf-16le", "6QA02B7d"),
            ("é𝄞", "utf-16be", "AOnYNN0e"),
            ("é", "utf-16", "//7pAA=="),
            ("", "windows-1252", ""),
        ] {
            assert_eq!(x(&format!("encode(event.t, \"{name}\")"), json!({"t": text})).unwrap(), bytes, "{name}");
            assert_eq!(x(&format!("decode(event.b, \"{name}\")"), json!({"b": bytes})).unwrap(), text, "{name}");
        }
        // null stays null; a value that is no text is read as `base64` reads it
        assert_eq!(x("decode(event.none, \"utf-8\")", json!({})).unwrap(), Value::Null);
        assert_eq!(x("encode(event.none, \"utf-8\")", json!({})).unwrap(), Value::Null);
        assert_eq!(x("encode(12, \"utf-8\")", json!({})).unwrap(), "MTI=");
        assert_eq!(x("decode(base64(event.t), \"utf-8\")", json!({"t": "né"})).unwrap(), "né");
    }

    #[test]
    fn a_mark_at_the_start_is_left_out() {
        for (bytes, name) in [("77u/YQ==", "utf-8"), ("//5hAA==", "utf-16le"), ("/v8AYQ==", "utf-16be"), ("/v8AYQ==", "utf-16")] {
            assert_eq!(x(&format!("decode(\"{bytes}\", \"{name}\")"), json!({})).unwrap(), "a", "{name}");
        }
    }

    #[test]
    fn what_an_encoding_does_not_have_is_named_and_never_replaced() {
        for (src, why) in [
            ("decode(\"YYE=\", \"windows-1252\")", "decode: windows-1252 has no byte 0x81, here byte 2 of those that the base64 holds"),
            ("decode(\"6Q==\", \"us-ascii\")", "decode: us-ascii has no byte 0xE9, here byte 1 of those that the base64 holds"),
            ("decode(\"Yek=\", \"utf-8\")", "decode: these bytes are no utf-8 from byte 2"),
            ("decode(\"YQBi\", \"utf-16le\")", "decode: utf-16le takes an even number of bytes, and there are 3"),
            ("decode(\"YQAA2A==\", \"utf-16le\")", "decode: byte 3 of these utf-16le is half of a pair, alone"),
            ("decode(\"YQA=\", \"utf-16\")", "decode: utf-16 is read by its mark, FF FE or FE FF, and these bytes begin with none: say utf-16le or utf-16be"),
            ("decode(\"YQ\", \"utf-8\")", "decode: that is no base64: its padding is not the one of its length"),
            ("decode(\"YWJjZ\", \"utf-8\")", "decode: that is no base64: its length is that of no base64"),
            ("decode(\"YQ==\\n\", \"utf-8\")", "decode: that is no base64: its character 5 has no place there"),
            ("decode(\"YR==\", \"utf-8\")", "decode: that is no base64: its character 2 is cut short"),
            ("decode(12, \"utf-8\")", "decode: it takes the base64 of bytes, a text: 12 is none"),
            ("encode(\"a€\", \"iso-8859-1\")", "encode: iso-8859-1 cannot write \"€\" (U+20AC), character 2 of the text"),
            ("encode(\"¤\", \"iso-8859-15\")", "encode: iso-8859-15 cannot write \"¤\" (U+00A4), character 1 of the text"),
            ("encode(\"é\", \"us-ascii\")", "encode: us-ascii cannot write \"é\" (U+00E9), character 1 of the text"),
            ("encode(\"a\", event.e)", "encode: a text of 6 characters is no encoding that it knows: utf-8, us-ascii,"),
        ] {
            let said = x(src, json!({"e": "latin1"})).unwrap_err();
            assert!(said.starts_with(&format!("line 1: {why}")), "{src}: {said}");
        }
    }

    #[test]
    fn an_encoding_that_is_none_does_not_load() {
        for (src, why) in [
            ("x = decode(event.b, \"utf8\")", "decode: \"utf8\" is no encoding that it knows"),
            ("E = \"cp1252\"\nif event.a:\n  x = encode(event.t, E)\nend", "encode: \"cp1252\" is no encoding that it knows"),
            ("x = encode(event.t, 1252)", "encode: the encoding is 1252, not a text"),
        ] {
            let said = parse(src).err().unwrap_or_default();
            assert!(said.contains(why), "{src}: {said}");
        }
    }

    /// `doubled("t", "x", 3)`: the lines that make a text of 2^3 times "x".
    fn doubled(name: &str, unit: &str, n: usize) -> String {
        format!("{name} = \"{unit}\"\nfor i in [{}]:\n  {name} = {name} + {name}\nend\n", vec!["1"; n].join(","))
    }

    #[test]
    fn what_decode_and_encode_walk_takes_steps() {
        // a character that the encoding lacks, at the end of 1 MiB: nothing
        // is made, and the text was walked, 64 times
        let src = format!(
            "{}t = t + \"€\"\nfor i in [{}]:\n  try:\n    n = encode(t, \"us-ascii\")\n  catch:\n  end\nend\n",
            doubled("t", "x", 20),
            vec!["1"; 64].join(",")
        );
        let prog = parse(&src).unwrap();
        let mut engine = Engine::live(std::env::temp_dir(), "default".into());
        run(&prog, &json!({}), &mut engine).unwrap();
        assert!(engine.spent() >= 64 * 1024, "{} steps", engine.spent());
    }

    #[test]
    fn what_would_pass_a_value_is_refused_before_it_is_made() {
        for (how, src) in [
            // 8 MiB, twice that in utf-16, and a third more in base64
            ("encode", format!("{}x = encode(s, \"utf-16le\")\n", doubled("s", "x", 23))),
            // 6 MiB of the byte that iso-8859-15 reads as "€", three bytes
            ("decode", format!("{}x = decode(b, \"iso-8859-15\")\n", doubled("b", "pKSk", 21))),
        ] {
            let prog = parse(&src).unwrap();
            let mut engine = Engine::live(std::env::temp_dir(), "default".into());
            let (ran, _, peak) = crate::budget::held_while(|| run(&prog, &json!({}), &mut engine).map(|_| ()));
            let why = ran.unwrap_err();
            assert!(why.ends_with(&crate::budget::value_error()), "{how}: {why}");
            assert!(peak < 2 * crate::budget::VALUE, "{how}: the run held {} MiB", peak >> 20);
        }
    }

    #[test]
    fn what_encode_makes_of_a_secret_is_masked() {
        crate::secrets::hold("charsets/test", "pa55-of-the-charsets");
        let made = x("encode(event.t, \"utf-16le\")", json!({"t": "pa55-of-the-charsets"})).unwrap();
        assert!(crate::secrets::handed_out().iter().any(|held| made == held.as_str()));
        // and what the base64 of a held value holds
        crate::secrets::hold("charsets/encoded", "aGlkZGVuLWluLWJhc2U2NA==");
        x("decode(event.b, \"utf-8\")", json!({"b": "aGlkZGVuLWluLWJhc2U2NA=="})).unwrap();
        assert!(crate::secrets::handed_out().iter().any(|held| held == "hidden-in-base64"));
    }
}
