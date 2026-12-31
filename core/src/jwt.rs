//! The signed tokens of an identity provider (RFC 7519, 8725, 9068): its keys
//! from a JWK Set, and whether a token is one it signed for this API.
//!
//! Pure: no clock, no network, no file. The time is an argument, and reading the
//! keys is the caller's. RS256 and ES256 alone, so that no text of a key is ever
//! taken as a shared secret.

use std::collections::BTreeMap;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use ring::signature::{RsaPublicKeyComponents, UnparsedPublicKey, ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256};
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use crate::members::Members;

/// A longer token is refused before anything of it is read.
const MAX_TOKEN: usize = 8 * 1024;

/// How far the provider's clock and this one may differ, in seconds.
const LEEWAY: f64 = 60.0;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Alg {
    Rs256,
    Es256,
}

#[derive(PartialEq)]
enum Public {
    Rsa { n: Vec<u8>, e: Vec<u8> },
    /// The uncompressed point: 4, x, y.
    P256([u8; 65]),
}

impl Public {
    fn alg(&self) -> Alg {
        match self {
            Public::Rsa { .. } => Alg::Rs256,
            Public::P256(_) => Alg::Es256,
        }
    }

    fn signed(&self, message: &[u8], signature: &[u8]) -> bool {
        match self {
            Public::Rsa { n, e } => {
                RsaPublicKeyComponents { n, e }.verify(&RSA_PKCS1_2048_8192_SHA256, message, signature).is_ok()
            }
            Public::P256(point) => {
                UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point).verify(message, signature).is_ok()
            }
        }
    }
}

#[derive(PartialEq)]
struct Key {
    kid: Option<String>,
    public: Public,
}

/// The keys of a provider that can serve here: one at least.
#[derive(PartialEq)]
pub(crate) struct Keys(Vec<Key>);

impl Keys {
    /// The keys of the JWK Set `text`, and a sentence for the log for each key
    /// left aside. No sentence has anything of the set but a `kid`.
    pub(crate) fn parse(text: &str) -> Result<(Keys, Vec<String>), String> {
        let Members::<Box<RawValue>>(set) = serde_json::from_str(text)
            .map_err(|e| format!("it is not a JWK Set (line {}, column {})", e.line(), e.column()))?;
        let mut lists = set.iter().filter(|(name, _)| name == "keys");
        let (Some((_, list)), None) = (lists.next(), lists.next()) else {
            return Err("it is not a JWK Set: it has not one \"keys\"".into());
        };
        let list: Vec<Box<RawValue>> =
            serde_json::from_str(list.get()).map_err(|_| "it is not a JWK Set: \"keys\" is not a list")?;
        let mut keys: Vec<Key> = Vec::new();
        let mut aside = Vec::new();
        for entry in list {
            let kid = serde_json::from_str::<Value>(entry.get()).ok().and_then(|v| v.get("kid")?.as_str().map(shown));
            let why = match key(entry.get()) {
                Ok(new) => {
                    let again = new.kid.is_some()
                        && keys.iter().any(|k| k.kid == new.kid && k.public.alg() == new.public.alg());
                    if !again {
                        keys.push(new);
                        continue;
                    }
                    "a key before it has this kid and its type"
                }
                Err(why) => why,
            };
            let which = kid.map_or("a key without kid".into(), |kid| format!("key \"{kid}\""));
            aside.push(format!("{which} is left aside, {why}"));
        }
        if keys.is_empty() {
            // the first reasons, as the sentences are not returned with an error
            let first: String = aside.iter().take(3).map(|why| format!("; {why}")).collect();
            return Err(format!("no key of the set can serve here{first}"));
        }
        Ok((Keys(keys), aside))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// The key a token names, of its algorithm's type; without a name, the only
    /// key of that type.
    fn find(&self, kid: Option<&str>, alg: Alg) -> Option<&Public> {
        let mut found = self
            .0
            .iter()
            .filter(|k| k.public.alg() == alg && kid.map_or(true, |kid| k.kid.as_deref() == Some(kid)));
        match (found.next(), found.next()) {
            (Some(key), None) => Some(&key.public),
            _ => None,
        }
    }
}

/// A `kid` as a sentence may show it: short, and on its line.
fn shown(kid: &str) -> String {
    kid.chars().filter(|c| !c.is_control()).take(64).collect()
}

/// One key of a set, or why it cannot serve here.
fn key(text: &str) -> Result<Key, &'static str> {
    let jwk = object(text.as_bytes()).ok_or("it is not an object, or writes a member twice")?;
    let member = |name: &str| jwk.get(name).map(|v| v.as_str().ok_or("a member of it is not a text")).transpose();
    let bytes = |name: &str| decode(member(name)?.ok_or("it lacks a member of its type")?).ok_or("a member of it is not base64url");
    let kid = member("kid")?.map(str::to_owned);
    if member("use")?.is_some_and(|u| u != "sig") {
        return Err("its use is not signing");
    }
    let (public, own) = match (member("kty")?, member("crv")?) {
        (Some("RSA"), _) => {
            let (n, e) = (unpadded(bytes("n")?), unpadded(bytes("e")?));
            let bits = n.first().map_or(0, |top| n.len() * 8 - top.leading_zeros() as usize);
            if !(2048..=8192).contains(&bits) {
                return Err("an RSA key has 2048 to 8192 bits");
            }
            // what ring takes: odd, from 3 to 33 bits
            let exponent = e.iter().try_fold(0u64, |sum, b| sum.checked_mul(256)?.checked_add(u64::from(*b)));
            if !exponent.is_some_and(|e| e % 2 == 1 && (3..1 << 33).contains(&e)) || n[n.len() - 1] % 2 == 0 {
                return Err("it is not an RSA key that can be used");
            }
            (Public::Rsa { n, e }, "RS256")
        }
        (Some("EC"), Some("P-256")) => {
            let (x, y) = (bytes("x")?, bytes("y")?);
            if x.len() != 32 || y.len() != 32 {
                return Err("x and y of a P-256 key are 32 bytes each");
            }
            let mut point = [4; 65];
            point[1..33].copy_from_slice(&x);
            point[33..].copy_from_slice(&y);
            (Public::P256(point), "ES256")
        }
        _ => return Err("it is neither an RSA key nor a P-256 key"),
    };
    if member("alg")?.is_some_and(|alg| alg != own) {
        return Err("its alg is not the one of its type");
    }
    Ok(Key { kid, public })
}

/// A number without the zero bytes that some providers write before it.
fn unpadded(mut number: Vec<u8>) -> Vec<u8> {
    let zeros = number.iter().take_while(|b| **b == 0).count();
    number.drain(..zeros);
    number
}

/// Base64url as RFC 7515 has it: no padding, no other character, no bits left
/// over.
fn decode(text: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(text).ok()
}

/// A JSON object, none of whose members is written twice.
fn object(text: &[u8]) -> Option<Map<String, Value>> {
    let Members::<Value>(members) = serde_json::from_slice(text).ok()?;
    let mut object = Map::new();
    for (name, value) in members {
        if object.insert(name, value).is_some() {
            return None;
        }
    }
    Some(object)
}

/// Whose tokens are taken, and for which API.
pub(crate) struct Wanted<'a> {
    pub(crate) issuer: &'a str,
    pub(crate) audience: &'a str,
}

/// Why a token is refused, in the order the rules are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Why {
    TooLong,
    Parts,
    Header,
    /// With the algorithm asked for, when it is a known one that is not taken.
    Algorithm(Option<&'static str>),
    Critical,
    /// The one reason to read the provider's keys again.
    UnknownKey,
    Signature,
    Payload,
    Issuer,
    Audience,
    NoExpiry,
    Expired,
    NotBeforeUnread,
    NotYet,
}

impl Why {
    /// Whether the signature had held: only then may the sentence be told to who
    /// sent the token.
    #[allow(dead_code)] // the door of `/api/...` asks it
    pub(crate) fn signed(&self) -> bool {
        use Why::*;
        match self {
            TooLong | Parts | Header | Algorithm(_) | Critical | UnknownKey | Signature => false,
            Payload | Issuer | Audience | NoExpiry | Expired | NotBeforeUnread | NotYet => true,
        }
    }
}

/// No sentence has a quote or a backslash, so each can stand in a header.
impl std::fmt::Display for Why {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Why::TooLong => "the token is longer than 8 KB",
            Why::Parts => "the token has not three parts",
            Why::Header => "the token's header cannot be read",
            Why::Algorithm(None) => "its algorithm is neither RS256 nor ES256",
            Why::Algorithm(Some(asked)) => return write!(f, "its algorithm, {asked}, is not taken (RS256 or ES256)"),
            Why::Critical => "its header asks for an extension (crit)",
            Why::UnknownKey => "no key of the identity provider is the one it names",
            Why::Signature => "its signature does not hold",
            Why::Payload => "the token's payload cannot be read",
            Why::Issuer => "its issuer is not the one of this API",
            Why::Audience => "its audience is not this API's",
            Why::NoExpiry => "the token does not say when it expires",
            Why::Expired => "the token has expired",
            Why::NotBeforeUnread => "its nbf is not a time",
            Why::NotYet => "the token is not valid yet",
        })
    }
}

/// The claims of a token that holds. No `Debug`: a claim is never printed.
pub(crate) struct Claims(Map<String, Value>);

impl Claims {
    /// Whether each claim of `wanted` is its text, or a list that holds it.
    /// Nothing wanted is nothing held: no token is a client's by default.
    pub(crate) fn hold(&self, wanted: &BTreeMap<String, String>) -> bool {
        !wanted.is_empty() && wanted.iter().all(|(name, text)| self.0.get(name).is_some_and(|claim| is(claim, text)))
    }
}

fn is(claim: &Value, text: &str) -> bool {
    match claim {
        Value::String(one) => one == text,
        Value::Array(list) => list.iter().any(|item| item.as_str() == Some(text)),
        _ => false,
    }
}

/// The claims of `token`, when `keys` signed it, it is `wanted`'s and it holds
/// at `now`, in seconds since 1970. The first rule that fails is the reason.
pub(crate) fn verify(token: &str, keys: &Keys, wanted: &Wanted, now: u64) -> Result<Claims, Why> {
    if token.len() > MAX_TOKEN {
        return Err(Why::TooLong);
    }
    let parts: Vec<&str> = token.split('.').collect();
    let [header, payload, signature] = parts[..] else {
        return Err(Why::Parts);
    };

    let fields = decode(header).and_then(|h| object(&h)).ok_or(Why::Header)?;
    let alg = match fields.get("alg").and_then(Value::as_str) {
        Some("RS256") => Alg::Rs256,
        Some("ES256") => Alg::Es256,
        Some("HS256") => return Err(Why::Algorithm(Some("HS256"))),
        Some("PS256") => return Err(Why::Algorithm(Some("PS256"))),
        Some("EdDSA") => return Err(Why::Algorithm(Some("EdDSA"))),
        _ => return Err(Why::Algorithm(None)),
    };
    if fields.contains_key("crit") {
        return Err(Why::Critical);
    }
    let kid = match fields.get("kid") {
        None => None,
        Some(kid) => Some(kid.as_str().ok_or(Why::Header)?),
    };
    let key = keys.find(kid, alg).ok_or(Why::UnknownKey)?;
    let message = &token[..header.len() + 1 + payload.len()];
    if !decode(signature).is_some_and(|signature| key.signed(message.as_bytes(), &signature)) {
        return Err(Why::Signature);
    }

    // Nothing of the payload is read before this line.
    let claims = Claims(decode(payload).and_then(|p| object(&p)).ok_or(Why::Payload)?);
    if claims.0.get("iss").and_then(Value::as_str) != Some(wanted.issuer) {
        return Err(Why::Issuer);
    }
    if !claims.0.get("aud").is_some_and(|aud| is(aud, wanted.audience)) {
        return Err(Why::Audience);
    }
    let now = now as f64;
    let expires = claims.0.get("exp").and_then(Value::as_f64).ok_or(Why::NoExpiry)?;
    if now >= expires + LEEWAY {
        return Err(Why::Expired);
    }
    if let Some(from) = claims.0.get("nbf") {
        if now + LEEWAY < from.as_f64().ok_or(Why::NotBeforeUnread)? {
            return Err(Why::NotYet);
        }
    }
    Ok(claims)
}

#[cfg(test)]
#[path = "tests/jwt/tests.rs"]
mod tests;
