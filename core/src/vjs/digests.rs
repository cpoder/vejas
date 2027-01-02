//! `hash`, `hmac` and `uuid`: what a partner checks a request by, and an id
//! that the same text gives again.
//!
//! A digest is made of bytes: the UTF-8 of a text, or those that its base64
//! holds where the call says so. Nothing is cut and no case is folded.
//! There is no random UUID: a message that comes back would have another.

use std::borrow::Cow;
use std::collections::HashMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use ring::{digest, hmac};
use serde_json::Value;

use super::texts::quoted;
use super::{unfit, walk, At, Expr, Node, Stmt};
use crate::budget::Meter;

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 3] = ["hash", "hmac", "uuid"];

/// The namespace of URLs (RFC 9562), in which `uuid` names a text.
const URLS: [u8; 16] = [0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8];

#[derive(Clone, Copy)]
enum Algorithm {
    Md5,
    Sha1,
    Sha256,
    Sha512,
}

/// The algorithm that `name` is, for `call`.
fn algorithm(call: &str, name: &str) -> Result<Algorithm, String> {
    Ok(match name {
        "sha256" => Algorithm::Sha256,
        "sha512" => Algorithm::Sha512,
        "sha1" => Algorithm::Sha1,
        "md5" if call == "hash" => Algorithm::Md5,
        _ => {
            let md5 = if call == "hash" { " or \"md5\", which protects nothing" } else { "" };
            return Err(format!("the algorithm is \"sha256\", \"sha512\", \"sha1\"{md5}, not {}", quoted(name)));
        }
    })
}

/// What the last document of a call says.
#[derive(Default)]
struct Options {
    /// The value is the base64 of bytes.
    from: bool,
    /// The key is the base64 of bytes.
    key: bool,
    /// The digest is written in base64.
    to: bool,
}

/// An option of `call` by its name, set when its value is "base64".
fn option(options: &mut Options, call: &str, name: &str, value: Option<&str>) -> Result<(), String> {
    let set = match name {
        "from" => &mut options.from,
        "key" if call == "hmac" => &mut options.key,
        "to" => &mut options.to,
        _ => {
            let key = if call == "hmac" { ", key" } else { "" };
            return Err(format!("the options are from{key} and to, and {} is none of them", quoted(name)));
        }
    };
    if value != Some("base64") {
        return Err(format!("the option `{name}` is \"base64\""));
    }
    *set = true;
    Ok(())
}

/// The place of the algorithm among the arguments of `call`.
fn algorithm_at(call: &str) -> usize {
    if call == "hmac" {
        2
    } else {
        1
    }
}

/// Refuses, as the file loads, an algorithm or an option that is wrong as the
/// file writes it: a literal, or a constant that the flow sets once.
pub(super) fn check(stmts: &[Stmt], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_none() && (name == "hash" || name == "hmac") {
            refused = look(name, args, constants).err().map(|why| at.say(format!("{name}: {why}")));
        }
    });
    refused.map_or(Ok(()), Err)
}

fn look(name: &str, args: &[Expr], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let written = |expr: &Expr| match expr {
        Expr::Lit(value) => Some(value.clone()),
        Expr::Var(constant) => constants.get(constant.as_str()).map(|value| (*value).clone()),
        _ => None,
    };
    let at = algorithm_at(name);
    if let Some(value) = args.get(at).and_then(written) {
        algorithm(name, value.as_str().ok_or("the algorithm is a text")?)?;
    }
    let mut options = Options::default();
    match args.get(at + 1) {
        Some(Expr::Doc(fields)) => {
            for (field, value) in fields {
                match written(value) {
                    Some(value) => option(&mut options, name, field, value.as_str())?,
                    // its name is looked at now, its value when the run has it
                    None => option(&mut options, name, field, Some("base64"))?,
                }
            }
        }
        Some(expr) => {
            if let Some(value) = written(expr) {
                options_of(name, &value)?;
            }
        }
        None => {}
    }
    Ok(())
}

fn options_of(call: &str, value: &Value) -> Result<Options, String> {
    let mut options = Options::default();
    let fields = value.as_object().ok_or("the last argument is a document of options, as {to: \"base64\"}")?;
    for (name, value) in fields {
        option(&mut options, call, name, value.as_str())?;
    }
    Ok(options)
}

/// The bytes that a text is, or that its base64 holds.
fn bytes<'t>(what: &str, text: &'t str, base64: bool, meter: &mut Meter) -> Result<Cow<'t, [u8]>, String> {
    meter.walk(text.len())?;
    if !base64 {
        return Ok(Cow::Borrowed(text.as_bytes()));
    }
    meter.room(text.len() / 4 * 3 + 3)?;
    // the reason of the decoder would quote a character of what may be a key
    STANDARD.decode(text).map(Cow::Owned).map_err(|_| format!("{what} is not base64"))
}

/// A call of one of `NAMES` on its values.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    if let Some(why) = unfit(name, args, values) {
        return Err(at.say(why));
    }
    let Some(Value::String(text)) = values.first() else { return Ok(Value::Null) };
    let say = |why: String| at.say(format!("{name}: {why}"));
    let made = match name {
        "uuid" => {
            meter.walk(text.len())?;
            uuid(text)
        }
        _ => {
            let place = algorithm_at(name);
            let named = |i: usize, what: &str| {
                values.get(i).and_then(|v| v.as_str()).ok_or_else(|| say(format!("the {what} is a text, and this one is null")))
            };
            let algorithm = algorithm(name, named(place, "algorithm")?).map_err(say)?;
            let options = match values.get(place + 1) {
                Some(value) => options_of(name, value).map_err(say)?,
                None => Options::default(),
            };
            let data = bytes("the value", text, options.from, meter).map_err(say)?;
            let made = if name == "hmac" {
                let key = named(1, "key")?;
                let key = bytes("the key", key, options.key, meter).map_err(say)?;
                mac(algorithm, &key, &data)
            } else {
                digest_of(algorithm, &data)
            };
            let made = if options.to { STANDARD.encode(made) } else { hex(&made) };
            // the digest of a credential lets a guess at it be checked: masked
            // as the credential is. A signature is sent to who checks it.
            if name == "hash" && options.from {
                if let Ok(held) = std::str::from_utf8(&data) {
                    meter.walk(crate::secrets::derived(held, &made))?;
                }
            }
            made
        }
    };
    if name != "hmac" {
        meter.walk(crate::secrets::derived(text, &made))?;
    }
    Ok(Value::String(made))
}

fn digest_of(algorithm: Algorithm, data: &[u8]) -> Vec<u8> {
    let algorithm = match algorithm {
        Algorithm::Md5 => return md5(data).to_vec(),
        Algorithm::Sha1 => &digest::SHA1_FOR_LEGACY_USE_ONLY,
        Algorithm::Sha256 => &digest::SHA256,
        Algorithm::Sha512 => &digest::SHA512,
    };
    digest::digest(algorithm, data).as_ref().to_vec()
}

fn mac(algorithm: Algorithm, key: &[u8], data: &[u8]) -> Vec<u8> {
    let algorithm = match algorithm {
        Algorithm::Sha1 => hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
        Algorithm::Sha512 => hmac::HMAC_SHA512,
        // `algorithm` gives no md5 to `hmac`
        Algorithm::Sha256 | Algorithm::Md5 => hmac::HMAC_SHA256,
    };
    hmac::sign(&hmac::Key::new(algorithm, key), data).as_ref().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes.iter().flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]]).map(char::from).collect()
}

/// The UUID of version 5 that `name` has in the namespace of URLs.
fn uuid(name: &str) -> String {
    let mut sha1 = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    sha1.update(&URLS);
    sha1.update(name.as_bytes());
    let mut id = [0u8; 16];
    id.copy_from_slice(&sha1.finish().as_ref()[..16]);
    id[6] = (id[6] & 0x0f) | 0x50;
    id[8] = (id[8] & 0x3f) | 0x80;
    let id = hex(&id);
    format!("{}-{}-{}-{}-{}", &id[..8], &id[8..12], &id[12..16], &id[16..20], &id[20..])
}

/// MD5 (RFC 1321), which `ring` does not have. It protects nothing: it is
/// here for the systems that ask for it.
fn md5(data: &[u8]) -> [u8; 16] {
    const ROTATIONS: [[u32; 4]; 4] = [[7, 12, 17, 22], [5, 9, 14, 20], [4, 11, 16, 23], [6, 10, 15, 21]];
    // the integer part of 2^32 times the sine of 1 to 64, as the RFC lists it
    const SINES: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    ];
    let mut state: [u32; 4] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    let mut block = |bytes: &[u8]| {
        let mut words = [0u32; 16];
        for (word, four) in words.iter_mut().zip(bytes.chunks_exact(4)) {
            *word = u32::from_le_bytes([four[0], four[1], four[2], four[3]]);
        }
        let [mut a, mut b, mut c, mut d] = state;
        for i in 0..64 {
            let (mixed, word) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let turned = a
                .wrapping_add(mixed)
                .wrapping_add(SINES[i])
                .wrapping_add(words[word])
                .rotate_left(ROTATIONS[i / 16][i % 4]);
            (a, d, c, b) = (d, c, b, b.wrapping_add(turned));
        }
        for (held, made) in state.iter_mut().zip([a, b, c, d]) {
            *held = held.wrapping_add(made);
        }
    };
    let whole = data.chunks_exact(64);
    let rest = whole.remainder();
    whole.for_each(&mut block);
    // the last bytes, a one bit, zeros, and the length in bits in the last
    // eight bytes of a block
    let mut end = [0u8; 128];
    end[..rest.len()].copy_from_slice(rest);
    end[rest.len()] = 0x80;
    let size = if rest.len() < 56 { 64 } else { 128 };
    end[size - 8..size].copy_from_slice(&(data.len() as u64).wrapping_mul(8).to_le_bytes());
    end[..size].chunks_exact(64).for_each(block);
    let mut made = [0u8; 16];
    for (four, word) in made.chunks_exact_mut(4).zip(state) {
        four.copy_from_slice(&word.to_le_bytes());
    }
    made
}
