//! SCRAM-SHA-256 as Postgres speaks it (RFC 5802 and 7677), on `ring`, with no
//! channel binding.

use std::num::NonZeroU32;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use icu_normalizer::ComposingNormalizerBorrowed;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};

/// The fewest iterations a server may ask for (RFC 7677): fewer would make the
/// proof cheaper to attack.
const FEWEST: u32 = 4096;
/// The most: what a server asks for is work done here.
const MOST: u32 = 1_000_000;

pub(super) struct Scram {
    password: Vec<u8>,
    nonce: String,
    first_bare: String,
    /// The server key and the auth message, to check the server's signature.
    expect: Option<(hmac::Key, Vec<u8>)>,
}

impl Scram {
    pub(super) fn new(password: &str) -> Result<Scram, String> {
        let mut raw = [0u8; 18];
        SystemRandom::new().fill(&mut raw).map_err(|_| "no randomness for the SCRAM nonce".to_string())?;
        // Postgres takes the user of the startup message, not one of SCRAM's
        Ok(Scram::with_nonce("", password, B64.encode(raw)))
    }

    fn with_nonce(user: &str, password: &str, nonce: String) -> Scram {
        Scram { password: prepared(password), first_bare: format!("n={user},r={nonce}"), nonce, expect: None }
    }

    /// The client-first message: no channel binding (`n`), no authzid.
    pub(super) fn client_first(&self) -> Vec<u8> {
        format!("n,,{}", self.first_bare).into_bytes()
    }

    /// The client-final message, with the proof, from the server-first one.
    pub(super) fn client_final(&mut self, server_first: &[u8]) -> Result<Vec<u8>, String> {
        let server_first = std::str::from_utf8(server_first).map_err(|_| "the server's first SCRAM message is no text")?;
        let (mut r, mut s, mut i) = (None, None, None);
        for attribute in server_first.split(',') {
            match attribute.split_once('=') {
                Some(("r", v)) => r = Some(v),
                Some(("s", v)) => s = Some(v),
                Some(("i", v)) => i = Some(v),
                Some(("m", _)) => return Err("the server asks for a SCRAM extension that is not known".into()),
                _ => {}
            }
        }
        let r = r.ok_or("the server's first SCRAM message has no nonce")?;
        // the server's nonce extends ours, and adds to it
        if !r.starts_with(&self.nonce) || r.len() == self.nonce.len() {
            return Err("the server's SCRAM nonce does not extend the client's".into());
        }
        let salt = s.and_then(|s| B64.decode(s).ok()).ok_or("the server's first SCRAM message has no salt")?;
        let iterations: u32 = i.and_then(|i| i.parse().ok()).ok_or("the server's first SCRAM message has no iteration count")?;
        let iterations = NonZeroU32::new(iterations).filter(|i| (FEWEST..=MOST).contains(&i.get())).ok_or_else(|| {
            format!("the server asks for {iterations} SCRAM iterations, outside {FEWEST} to {MOST}: set scram_iterations and give the role its password again")
        })?;

        let mut salted = [0u8; digest::SHA256_OUTPUT_LEN];
        pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, iterations, &salt, &self.password, &mut salted);
        let salted = hmac::Key::new(hmac::HMAC_SHA256, &salted);
        let client_key = hmac::sign(&salted, b"Client Key");
        let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
        // c=biws is base64 of the header "n,,"
        let without_proof = format!("c=biws,r={r}");
        let auth_message = format!("{},{server_first},{without_proof}", self.first_bare);
        let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref()), auth_message.as_bytes());
        let proof: Vec<u8> = client_key.as_ref().iter().zip(signature.as_ref()).map(|(a, b)| a ^ b).collect();
        let server_key = hmac::sign(&salted, b"Server Key");
        self.expect = Some((hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref()), auth_message.into_bytes()));
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    /// The server's signature, which proves that it knows the password's keys.
    pub(super) fn check_server_final(&self, server_final: &[u8]) -> Result<(), String> {
        let (key, auth_message) = self.expect.as_ref().ok_or("the server ends SCRAM before it has begun")?;
        let signature = std::str::from_utf8(server_final)
            .ok()
            .and_then(|text| text.split(',').find_map(|a| a.strip_prefix("v=")))
            .and_then(|v| B64.decode(v).ok())
            .ok_or("the server's last SCRAM message has no signature")?;
        hmac::verify(key, auth_message, &signature)
            .map_err(|_| "the server's signature does not match: it does not know the password".to_string())
    }
}

/// A password as Postgres hashes it: prepared by SASLprep (RFC 4013), which
/// writes `²` as `2`, or as it is written when it holds what that refuses.
///
/// Two of the refusals take long tables and are left out: a character that
/// Unicode 3.2 did not have, and letters read from the right among others. They
/// would matter in a password that also holds a character to rewrite.
fn prepared(password: &str) -> Vec<u8> {
    if password.is_ascii() {
        return password.into();
    }
    let mapped: String = password
        .chars()
        .filter_map(|c| match u32::from(c) {
            // the spaces
            0xa0 | 0x1680 | 0x2000..=0x200b | 0x202f | 0x205f | 0x3000 => Some(' '),
            // what shows nothing
            0xad | 0x34f | 0x1806 | 0x180b..=0x180d | 0x200c | 0x200d | 0x2060 | 0xfe00..=0xfe0f | 0xfeff => None,
            _ => Some(c),
        })
        .collect();
    if mapped.is_empty() || mapped.chars().any(prohibited) {
        return password.into();
    }
    ComposingNormalizerBorrowed::new_nfkc().normalize(&mapped).into_owned().into_bytes()
}

/// The tables C.2 to C.9 of RFC 3454: controls, private use, no characters,
/// and what changes how a text is shown.
fn prohibited(c: char) -> bool {
    let c = u32::from(c);
    c & 0xfffe == 0xfffe
        || matches!(
            c,
            0..=0x1f | 0x7f..=0x9f | 0x340 | 0x341 | 0x6dd | 0x70f | 0x180e | 0x200e | 0x200f | 0x2028..=0x202e
                | 0x2061..=0x2063 | 0x206a..=0x206f | 0x2ff0..=0x2ffb | 0xe000..=0xf8ff | 0xfdd0..=0xfdef
                | 0xfff9..=0xffff | 0x1d173..=0x1d17a | 0xe0001 | 0xe0020..=0xe007f | 0xf0000..
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_password_is_prepared_as_postgres_does() {
        let text = |c: u32| char::from_u32(c).unwrap();
        for (password, as_hashed) in [
            ("plain \t~".to_string(), "plain \t~".to_string()),
            ("pass².µ".into(), format!("pass2.{}", text(0x3bc))),
            // one character, or a letter and its accent
            ("é".into(), "é".into()),
            (format!("e{}", text(0x301)), "é".into()),
            (format!("a{}b{}c", text(0xa0), text(0x200b)), "a b c".into()),
            (format!("a{}b{}c", text(0xad), text(0xfeff)), "abc".into()),
            ("漢字 🙂".into(), "漢字 🙂".into()),
            // as it is written: nothing would be left, or a control
            (text(0xad).into(), text(0xad).into()),
            ("²\u{7}".into(), "²\u{7}".into()),
            (format!("²{}", text(0xe000)), format!("²{}", text(0xe000))),
            (format!("²{}", text(0x1fffe)), format!("²{}", text(0x1fffe))),
        ] {
            assert_eq!(String::from_utf8(prepared(&password)).unwrap(), as_hashed, "{password:?}");
        }
    }

    const NONCE: &str = "rOprNGfwEbeRWgbNEkqO";
    const FIRST: &str =
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
    const FINAL: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    #[test]
    fn the_exchange_of_rfc_7677_is_said_and_checked() {
        let mut scram = Scram::with_nonce("user", "pencil", NONCE.into());
        assert_eq!(scram.client_first(), format!("n,,n=user,r={NONCE}").into_bytes());
        assert!(scram.check_server_final(FINAL.as_bytes()).unwrap_err().contains("before"));
        let proof = scram.client_final(FIRST.as_bytes()).unwrap();
        assert_eq!(
            String::from_utf8(proof).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        scram.check_server_final(FINAL.as_bytes()).unwrap();
        let wrong = scram.check_server_final(b"v=7rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=").unwrap_err();
        assert!(wrong.contains("does not match"), "{wrong}");
        for bad in ["", "v=", "v=not base64", "e=invalid-proof"] {
            assert!(scram.check_server_final(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_server_first_that_would_weaken_the_proof_is_refused() {
        let refused = |server_first: &str| {
            Scram::with_nonce("", "pencil", NONCE.into()).client_final(server_first.as_bytes()).unwrap_err()
        };
        let salt = "s=W22ZaJ0SNY7soEsUEjb6gQ==";
        assert!(refused(&format!("r={NONCE},{salt},i=4096")).contains("nonce"));
        assert!(refused(&format!("r=another,{salt},i=4096")).contains("nonce"));
        assert!(refused(&format!("r={NONCE}x,{salt},i=4095")).contains("4095 SCRAM iterations"));
        assert!(refused(&format!("r={NONCE}x,{salt},i=1000001")).contains("1000001 SCRAM iterations"));
        assert!(refused(&format!("r={NONCE}x,{salt},i=0")).contains("0 SCRAM iterations"));
        assert!(refused(&format!("r={NONCE}x,{salt},i=99999999999")).contains("no iteration count"));
        assert!(refused(&format!("r={NONCE}x,i=4096")).contains("no salt"));
        assert!(refused(&format!("m=1,r={NONCE}x,{salt},i=4096")).contains("extension"));
        assert!(refused("r").contains("no nonce"));
        assert!(Scram::with_nonce("", "p", NONCE.into()).client_final(&[0xff]).unwrap_err().contains("no text"));
    }
}
