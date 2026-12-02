//! SASL for Kafka: PLAIN (RFC 4616), SCRAM-SHA-256 and SCRAM-SHA-512 (RFC 5802,
//! RFC 7677) and OAUTHBEARER (RFC 7628).
//!
//! Vejas patch (ADR-0044): this module replaces rsasl. SCRAM runs on `ring`
//! (PBKDF2, HMAC and the digests), which rustls links already, and the rest
//! needs nothing. Like the broker and its Java client, names and passwords go
//! as UTF-8, without SASLprep: rsasl's SASLprep brought Unicode tables that
//! Kafka never uses. The public types keep their upstream shape, except that
//! `Credentials` no longer prints its password.
use std::{fmt::Debug, num::NonZeroU32, sync::Arc};

use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures::future::BoxFuture;
use ring::{
    digest, hmac, pbkdf2,
    rand::{SecureRandom, SystemRandom},
};

use crate::messenger::SaslError;

/// The fewest iterations a server may ask SCRAM for. RFC 7677 asks for at
/// least 4096, and the broker refuses to store a credential with fewer. A
/// server that asks for fewer would make the proof sent on the wire cheaper to
/// attack, so the exchange stops there.
pub(crate) const MIN_ITERATIONS: u32 = 4096;

/// The most: the broker's own ceiling, 16384, which it refuses to store a
/// credential above (KIP-554). The key is derived on the task that connects:
/// 16384 rounds of SHA-512 take about 10 ms in a release build, where the
/// 1,000,000 this patch allowed first, 61 times more, held the unit's
/// current-thread runtime for over half a second (Vejas patch, ADR-0044).
pub(crate) const MAX_ITERATIONS: u32 = 16384;

#[derive(Debug, Clone)]
pub enum SaslConfig {
    /// SASL - PLAIN
    ///
    /// # References
    /// - <https://datatracker.ietf.org/doc/html/rfc4616>
    Plain(Credentials),
    /// SASL - SCRAM-SHA-256
    ///
    /// # References
    /// - <https://datatracker.ietf.org/doc/html/rfc7677>
    ScramSha256(Credentials),
    /// SASL - SCRAM-SHA-512
    ///
    /// # References
    /// - <https://datatracker.ietf.org/doc/html/draft-melnikov-scram-sha-512-04>
    ScramSha512(Credentials),
    /// SASL - OAUTHBEARER
    ///
    /// # References
    /// - <https://datatracker.ietf.org/doc/html/rfc7628>
    Oauthbearer(OauthBearerCredentials),
}

#[derive(Clone)]
pub struct Credentials {
    pub username: String,
    pub password: String,
}

impl Credentials {
    pub fn new(username: String, password: String) -> Self {
        Self { username, password }
    }
}

/// Vejas patch (ADR-0044): the password never reaches a log line. Upstream
/// derived `Debug`, and `SaslConfig`'s own `Debug` printed it.
impl Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .field("password", &"<masked>")
            .finish()
    }
}

impl SaslConfig {
    pub(crate) fn mechanism(&self) -> &str {
        match self {
            Self::Plain { .. } => "PLAIN",
            Self::ScramSha256 { .. } => "SCRAM-SHA-256",
            Self::ScramSha512 { .. } => "SCRAM-SHA-512",
            Self::Oauthbearer { .. } => "OAUTHBEARER",
        }
    }
}

/// PLAIN's one message: `authzid NUL authcid NUL passwd`, with no authzid.
pub(crate) fn plain_message(c: &Credentials) -> Vec<u8> {
    let mut msg = Vec::with_capacity(c.username.len() + c.password.len() + 2);
    msg.push(0);
    msg.extend_from_slice(c.username.as_bytes());
    msg.push(0);
    msg.extend_from_slice(c.password.as_bytes());
    msg
}

/// OAUTHBEARER's initial response (RFC 7628 3.1):
/// `n,[a=authzid],^Aauth=Bearer <token>^A[key=value^A]*^A`.
pub(crate) fn oauthbearer_message(
    c: &OauthBearerCredentials,
    token: &str,
) -> Result<Vec<u8>, SaslError> {
    // ^A separates the parts: a part that holds one would split the message
    let holds_separator = std::iter::once(token)
        .chain(c.authz_id.as_deref())
        .any(|p| p.contains('\x01'));
    if holds_separator {
        return Err(fail("an OAUTHBEARER token or authzid holds a ^A"));
    }
    // Vejas patch (ADR-0044): a key is letters only (RFC 7628, `1*ALPHA`), a
    // value printable ASCII, space, tab, CR or LF, and `auth` is the token's
    // own key, as the broker's Java client checks them
    // (OAuthBearerClientInitialResponse). Neither is printed: a value may be
    // a secret.
    for (k, v) in &c.bearer_kvs {
        if k.is_empty() || !k.bytes().all(|b| b.is_ascii_alphabetic()) {
            return Err(fail("an OAUTHBEARER key is not letters only"));
        }
        if k == "auth" {
            return Err(fail("auth is the token's own OAUTHBEARER key"));
        }
        if v.is_empty()
            || !v
                .bytes()
                .all(|b| matches!(b, 0x21..=0x7e | b' ' | b'\t' | b'\r' | b'\n'))
        {
            return Err(fail(&format!(
                "the value of OAUTHBEARER key {k} is empty, or holds a byte \
                 other than printable ASCII, space, tab, CR or LF"
            )));
        }
    }
    let authz = c
        .authz_id
        .as_deref()
        .map(|a| format!("a={}", saslname(a)))
        .unwrap_or_default();
    let mut msg = format!("n,{authz},\x01auth=Bearer {token}\x01");
    for (k, v) in &c.bearer_kvs {
        msg.push_str(&format!("{k}={v}\x01"));
    }
    msg.push('\x01');
    Ok(msg.into_bytes())
}

/// RFC 5802's saslname: `=` and `,` escaped.
fn saslname(s: &str) -> String {
    s.replace('=', "=3D").replace(',', "=2C")
}

fn fail(what: &str) -> SaslError {
    SaslError::Mechanism(what.to_string())
}

/// The hash a SCRAM mechanism is named after.
#[derive(Debug, Clone, Copy)]
enum Hash {
    Sha256,
    Sha512,
    /// For RFC 5802's own test vector only: Kafka has no SCRAM-SHA-1.
    #[cfg(test)]
    Sha1,
}

impl Hash {
    fn kdf(self) -> pbkdf2::Algorithm {
        match self {
            Self::Sha256 => pbkdf2::PBKDF2_HMAC_SHA256,
            Self::Sha512 => pbkdf2::PBKDF2_HMAC_SHA512,
            #[cfg(test)]
            Self::Sha1 => pbkdf2::PBKDF2_HMAC_SHA1,
        }
    }

    fn mac(self) -> hmac::Algorithm {
        match self {
            Self::Sha256 => hmac::HMAC_SHA256,
            Self::Sha512 => hmac::HMAC_SHA512,
            #[cfg(test)]
            Self::Sha1 => hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
        }
    }

    fn digest(self) -> &'static digest::Algorithm {
        match self {
            Self::Sha256 => &digest::SHA256,
            Self::Sha512 => &digest::SHA512,
            #[cfg(test)]
            Self::Sha1 => &digest::SHA1_FOR_LEGACY_USE_ONLY,
        }
    }
}

/// One SCRAM client exchange (RFC 5802 3): client-first, client-final from
/// the server-first, then the server-final, whose signature proves the server
/// knew the password's keys. Without channel binding: the TLS of the
/// connection is rustls's.
pub(crate) struct Scram {
    hash: Hash,
    password: Vec<u8>,
    nonce: String,
    first_bare: String,
    /// The server key and the auth message, set by `client_final`, to check
    /// the server's signature with.
    expect: Option<(hmac::Key, Vec<u8>)>,
}

impl Scram {
    pub(crate) fn new(sha512: bool, c: &Credentials) -> Result<Self, SaslError> {
        let mut raw = [0u8; 24];
        SystemRandom::new()
            .fill(&mut raw)
            .map_err(|_| fail("no randomness for the SCRAM nonce"))?;
        let hash = if sha512 { Hash::Sha512 } else { Hash::Sha256 };
        Ok(Self::with_nonce(hash, c, B64.encode(raw)))
    }

    fn with_nonce(hash: Hash, c: &Credentials, nonce: String) -> Self {
        let first_bare = format!("n={},r={nonce}", saslname(&c.username));
        Self {
            hash,
            password: c.password.as_bytes().to_vec(),
            nonce,
            first_bare,
            expect: None,
        }
    }

    /// The client-first message: no channel binding (`n`), no authzid.
    pub(crate) fn client_first(&self) -> Vec<u8> {
        format!("n,,{}", self.first_bare).into_bytes()
    }

    /// The client-final message, with the proof, from the server-first one.
    pub(crate) fn client_final(&mut self, server_first: &[u8]) -> Result<Vec<u8>, SaslError> {
        let server_first =
            std::str::from_utf8(server_first).map_err(|_| fail("server-first is not UTF-8"))?;
        let (mut r, mut s, mut i) = (None, None, None);
        for attr in server_first.split(',') {
            match attr.split_once('=') {
                Some(("r", v)) => r = Some(v),
                Some(("s", v)) => s = Some(v),
                Some(("i", v)) => i = Some(v),
                Some(("e", v)) => return Err(fail(&format!("server error: {v}"))),
                Some(("m", _)) => return Err(fail("a mandatory extension it does not know")),
                _ => {}
            }
        }
        // the server's nonce extends ours, and adds to it
        let r = r.ok_or_else(|| fail("server-first without a nonce"))?;
        if !r.starts_with(&self.nonce) || r.len() == self.nonce.len() {
            return Err(fail("the server's nonce does not extend the client's"));
        }
        let salt = B64
            .decode(s.ok_or_else(|| fail("server-first without a salt"))?)
            .map_err(|_| fail("the salt is not base64"))?;
        let iterations = i
            .ok_or_else(|| fail("server-first without an iteration count"))?
            .parse::<u32>()
            .map_err(|_| fail("the iteration count is not a number"))?;
        if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations) {
            return Err(fail(&format!(
                "an iteration count of {iterations}, outside {MIN_ITERATIONS} to {MAX_ITERATIONS}"
            )));
        }
        let iterations = NonZeroU32::new(iterations).expect("at least MIN_ITERATIONS");

        let hash = self.hash;
        let mut salted = vec![0u8; hash.digest().output_len()];
        pbkdf2::derive(hash.kdf(), iterations, &salt, &self.password, &mut salted);
        let salted = hmac::Key::new(hash.mac(), &salted);
        let client_key = hmac::sign(&salted, b"Client Key");
        let stored_key = digest::digest(hash.digest(), client_key.as_ref());
        // c=biws is base64 of the gs2 header "n,,"
        let without_proof = format!("c=biws,r={r}");
        let auth_message = format!("{},{server_first},{without_proof}", self.first_bare);
        let signature = hmac::sign(
            &hmac::Key::new(hash.mac(), stored_key.as_ref()),
            auth_message.as_bytes(),
        );
        let proof: Vec<u8> = client_key
            .as_ref()
            .iter()
            .zip(signature.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = hmac::sign(&salted, b"Server Key");
        self.expect = Some((
            hmac::Key::new(hash.mac(), server_key.as_ref()),
            auth_message.into_bytes(),
        ));
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    /// Checks the server-final message: the server's signature, compared in
    /// constant time, or the error it sent.
    pub(crate) fn check_server_final(&self, server_final: &[u8]) -> Result<(), SaslError> {
        let (key, auth_message) = self
            .expect
            .as_ref()
            .ok_or_else(|| fail("server-final before client-final"))?;
        let text =
            std::str::from_utf8(server_final).map_err(|_| fail("server-final is not UTF-8"))?;
        if let Some(e) = text.strip_prefix("e=") {
            return Err(fail(&format!("server error: {e}")));
        }
        let v = text
            .split(',')
            .find_map(|a| a.strip_prefix("v="))
            .ok_or_else(|| fail("server-final without a signature"))?;
        let signature = B64
            .decode(v)
            .map_err(|_| fail("the server's signature is not base64"))?;
        hmac::verify(key, auth_message, &signature)
            .map_err(|_| fail("the server's signature does not match"))
    }
}

type DynError = Box<dyn std::error::Error + Send + Sync>;

/// Callback for fetching an OAUTH token. This should cache tokens and only request a new token
/// when the old is close to expiring.
pub type OauthCallback =
    Arc<dyn Fn() -> BoxFuture<'static, Result<String, DynError>> + Send + Sync>;

#[derive(Clone)]
pub struct OauthBearerCredentials {
    /// Callback that should return a token that is valid and will remain valid for
    /// long enough to complete authentication. This should cache the token and only request
    /// a new one when the old is close to expiring.
    /// The token must be on [RFC 6750](https://www.rfc-editor.org/rfc/rfc6750) format.
    pub callback: OauthCallback,
    /// ID of a user to impersonate. Can be left as `None` to authenticate using
    /// the user for the token returned by `callback`.
    pub authz_id: Option<String>,
    /// Custom key-value pairs sent as part of the SASL request. Most normal usage
    /// can let this be an empty list.
    pub bearer_kvs: Vec<(String, String)>,
}

impl Debug for OauthBearerCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Vejas patch (ADR-0044): the keys of `bearer_kvs` only, as the
        // errors of `oauthbearer_message` print none of the values: a value
        // may be a secret
        let keys: Vec<&str> = self.bearer_kvs.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("OauthBearerCredentials")
            .field("authz_id", &self.authz_id)
            .field("bearer_kvs", &keys)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user_pencil() -> Credentials {
        Credentials::new("user".to_string(), "pencil".to_string())
    }

    /// Runs one exchange from a fixed client nonce: the client-final it
    /// answers to `server_first`, and its verdict on `server_final`.
    fn exchange(
        hash: Hash,
        nonce: &str,
        server_first: &str,
        server_final: &str,
    ) -> (String, Result<(), SaslError>) {
        let mut scram = Scram::with_nonce(hash, &user_pencil(), nonce.to_string());
        assert_eq!(
            String::from_utf8(scram.client_first()).unwrap(),
            format!("n,,n=user,r={nonce}")
        );
        let client_final = scram.client_final(server_first.as_bytes()).unwrap();
        let verdict = scram.check_server_final(server_final.as_bytes());
        (String::from_utf8(client_final).unwrap(), verdict)
    }

    const NONCE_7677: &str = "rOprNGfwEbeRWgbNEkqO";
    const FIRST_7677: &str =
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
    const FINAL_7677: &str = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
    const SIGNATURE_7677: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    fn mechanism_error(r: Result<(), SaslError>) -> String {
        match r {
            Err(SaslError::Mechanism(m)) => m,
            other => panic!("expected a mechanism error, got {other:?}"),
        }
    }

    fn final_error(hash: Hash, server_first: &str) -> String {
        let mut scram = Scram::with_nonce(hash, &user_pencil(), NONCE_7677.to_string());
        match scram.client_final(server_first.as_bytes()) {
            Err(SaslError::Mechanism(m)) => m,
            other => panic!("expected a mechanism error, got {other:?}"),
        }
    }

    #[test]
    fn rfc5802_sha1_vector() {
        // RFC 5802 section 5, the same code path with SHA-1
        let (client_final, verdict) = exchange(
            Hash::Sha1,
            "fyko+d2lbbFgONRv9qkxdawL",
            "r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096",
            "v=rmF9pqV8S7suAoZWja4dJRkFsKQ=",
        );
        assert_eq!(
            client_final,
            "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts="
        );
        verdict.unwrap();
    }

    #[test]
    fn rfc7677_sha256_vector() {
        let (client_final, verdict) =
            exchange(Hash::Sha256, NONCE_7677, FIRST_7677, SIGNATURE_7677);
        assert_eq!(client_final, FINAL_7677);
        verdict.unwrap();
    }

    #[test]
    fn sha512_vector() {
        // RFC 7677's inputs through SHA-512, the expected values computed apart
        // with Python's hashlib and hmac
        let (client_final, verdict) = exchange(
            Hash::Sha512,
            NONCE_7677,
            FIRST_7677,
            "v=ZQnYEgWQMFmmsM8aQMF0nDDCy/AgCzkwk8CmMZYcMg0vSVlKDanekLtifDSeVGT4+5ZxXnJq199RVG2rR7N7Zw==",
        );
        assert_eq!(
            client_final,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=gMGXRcevScNtxZ6/8lQYpGtnsNAc3mGcmNomv+xnoOMw+3R2xNJdMNnzMlTN8PPC6wdp6dybEmDYXYTxwnYPJQ=="
        );
        verdict.unwrap();
    }

    #[test]
    fn a_wrong_server_signature_is_refused() {
        // the first byte off
        let (_, verdict) = exchange(
            Hash::Sha256,
            NONCE_7677,
            FIRST_7677,
            "v=7rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
        );
        assert!(mechanism_error(verdict).contains("does not match"));
        // the right signature of another mechanism
        let (_, verdict) = exchange(Hash::Sha512, NONCE_7677, FIRST_7677, SIGNATURE_7677);
        assert!(mechanism_error(verdict).contains("does not match"));
        // a signature of the right length for another exchange
        let (_, verdict) = exchange(
            Hash::Sha256,
            NONCE_7677,
            "r=rOprNGfwEbeRWgbNEkqOother,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            SIGNATURE_7677,
        );
        assert!(mechanism_error(verdict).contains("does not match"));
    }

    #[test]
    fn a_server_final_without_a_good_signature_is_refused() {
        for server_final in ["", "v=", "x=1", "v=not base64!", "e=invalid-proof"] {
            let (_, verdict) = exchange(Hash::Sha256, NONCE_7677, FIRST_7677, server_final);
            let error = mechanism_error(verdict);
            if server_final == "e=invalid-proof" {
                assert!(error.contains("invalid-proof"), "{error}");
            }
        }
        let mut scram = Scram::with_nonce(Hash::Sha256, &user_pencil(), NONCE_7677.into());
        scram.client_final(FIRST_7677.as_bytes()).unwrap();
        let error = mechanism_error(scram.check_server_final(&[0xff, 0xfe]));
        assert!(error.contains("not UTF-8"), "{error}");
        // and the good signature still passes after a bad one
        scram.check_server_final(SIGNATURE_7677.as_bytes()).unwrap();
    }

    #[test]
    fn a_server_final_before_the_client_final_is_refused() {
        let scram = Scram::with_nonce(Hash::Sha256, &user_pencil(), NONCE_7677.into());
        let error = mechanism_error(scram.check_server_final(SIGNATURE_7677.as_bytes()));
        assert!(error.contains("before client-final"), "{error}");
    }

    #[test]
    fn a_nonce_that_does_not_extend_the_clients_is_refused() {
        // another client nonce
        let error = final_error(
            Hash::Sha256,
            "r=XOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
        );
        assert!(error.contains("nonce"), "{error}");
        // the client's nonce alone, nothing of the server's
        let error = final_error(
            Hash::Sha256,
            "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
        );
        assert!(error.contains("nonce"), "{error}");
        // a prefix of the client's nonce
        let error = final_error(
            Hash::Sha256,
            "r=rOprNGfwEbeR,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
        );
        assert!(error.contains("nonce"), "{error}");
        // no nonce
        let error = final_error(Hash::Sha256, "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");
        assert!(error.contains("nonce"), "{error}");
    }

    #[test]
    fn an_iteration_count_below_the_minimum_is_refused() {
        for i in ["4095", "1", "0"] {
            let error = final_error(
                Hash::Sha256,
                &format!("r={NONCE_7677}x,s=W22ZaJ0SNY7soEsUEjb6gQ==,i={i}"),
            );
            assert!(error.contains("iteration count"), "{i}: {error}");
        }
        // the minimum itself is taken
        let mut scram = Scram::with_nonce(Hash::Sha256, &user_pencil(), NONCE_7677.into());
        scram
            .client_final(format!("r={NONCE_7677}x,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096").as_bytes())
            .unwrap();
    }

    #[test]
    fn an_iteration_count_above_the_maximum_or_not_a_number_is_refused() {
        for i in [
            "16385",
            "1000000",
            "4294967295",
            "4294967296",
            "-4096",
            "4096.0",
            "abc",
            "",
        ] {
            let error = final_error(
                Hash::Sha256,
                &format!("r={NONCE_7677}x,s=W22ZaJ0SNY7soEsUEjb6gQ==,i={i}"),
            );
            assert!(error.contains("iteration count"), "{i}: {error}");
        }
        let error = final_error(
            Hash::Sha256,
            &format!("r={NONCE_7677}x,s=W22ZaJ0SNY7soEsUEjb6gQ=="),
        );
        assert!(error.contains("iteration count"), "{error}");
    }

    #[test]
    fn a_server_first_without_a_good_salt_is_refused() {
        let error = final_error(Hash::Sha256, &format!("r={NONCE_7677}x,i=4096"));
        assert!(error.contains("salt"), "{error}");
        let error = final_error(
            Hash::Sha256,
            &format!("r={NONCE_7677}x,s=not base64!,i=4096"),
        );
        assert!(error.contains("salt"), "{error}");
    }

    #[test]
    fn a_server_first_with_an_error_or_a_mandatory_extension_is_refused() {
        let error = final_error(Hash::Sha256, "e=unknown-user");
        assert!(error.contains("unknown-user"), "{error}");
        let error = final_error(Hash::Sha256, &format!("m=ext,{FIRST_7677}"));
        assert!(error.contains("mandatory extension"), "{error}");
        let mut scram = Scram::with_nonce(Hash::Sha256, &user_pencil(), NONCE_7677.into());
        assert!(scram.client_final(&[0xff, 0xfe]).is_err());
    }

    #[test]
    fn a_refused_exchange_cannot_be_checked_as_done() {
        let mut scram = Scram::with_nonce(Hash::Sha256, &user_pencil(), NONCE_7677.into());
        let _ = scram.client_final(b"r=other,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");
        assert!(scram.check_server_final(SIGNATURE_7677.as_bytes()).is_err());
    }

    #[test]
    fn a_username_is_escaped_as_a_saslname() {
        let c = Credentials::new("a=b,c".to_string(), "p".to_string());
        let scram = Scram::with_nonce(Hash::Sha256, &c, "n0nce".to_string());
        assert_eq!(scram.client_first(), b"n,,n=a=3Db=2Cc,r=n0nce");
    }

    #[test]
    fn each_exchange_has_its_own_nonce() {
        let a = Scram::new(false, &user_pencil()).unwrap();
        let b = Scram::new(true, &user_pencil()).unwrap();
        assert_ne!(a.nonce, b.nonce);
        assert_eq!(a.nonce.len(), 32);
        assert!(!a.nonce.contains(','));
        assert!(matches!(b.hash, Hash::Sha512));
    }

    #[test]
    fn plain_sends_name_and_password() {
        let c = Credentials::new("alice".to_string(), "s3cret".to_string());
        assert_eq!(plain_message(&c), b"\0alice\0s3cret");
    }

    fn bearer(authz_id: Option<&str>, kvs: &[(&str, &str)]) -> OauthBearerCredentials {
        let callback: OauthCallback =
            Arc::new(|| -> BoxFuture<'static, Result<String, DynError>> {
                Box::pin(async { Ok(String::new()) })
            });
        OauthBearerCredentials {
            callback,
            authz_id: authz_id.map(str::to_string),
            bearer_kvs: kvs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn oauthbearer_sends_the_token() {
        assert_eq!(
            oauthbearer_message(&bearer(None, &[]), "t0ken").unwrap(),
            b"n,,\x01auth=Bearer t0ken\x01\x01"
        );
        assert_eq!(
            oauthbearer_message(&bearer(Some("bob,x"), &[("host", "h")]), "t0ken").unwrap(),
            b"n,a=bob=2Cx,\x01auth=Bearer t0ken\x01host=h\x01\x01"
        );
        assert!(oauthbearer_message(&bearer(None, &[]), "t0\x01ken").is_err());
        assert!(oauthbearer_message(&bearer(None, &[("k", "v\x01")]), "t0ken").is_err());
    }

    /// Vejas patch (ADR-0044): a key of letters only, never `auth`, and a
    /// value of printable ASCII, space, tab, CR or LF, as RFC 7628 and the
    /// broker's Java client want them.
    #[test]
    fn oauthbearer_keys_and_values_are_checked() {
        let message = |k: &str, v: &str| oauthbearer_message(&bearer(None, &[(k, v)]), "t0ken");
        assert_eq!(
            message("logicalCluster", "lkc-1 \t\r\n~").unwrap(),
            b"n,,\x01auth=Bearer t0ken\x01logicalCluster=lkc-1 \t\r\n~\x01\x01"
        );
        for key in ["", "k1", "a-b", "a b", "a=b", "cl\u{e9}", "auth"] {
            let error = message(key, "v").unwrap_err().to_string();
            assert!(error.contains("OAUTHBEARER key"), "{key:?}: {error}");
        }
        for value in ["", "v\x01", "v\x00", "v\x7f", "caf\u{e9}"] {
            let error = message("k", value).unwrap_err().to_string();
            assert!(
                error.contains("the value of OAUTHBEARER key k"),
                "{value:?}: {error}"
            );
            assert!(!error.contains(value) || value.is_empty(), "{error}");
        }
    }

    #[test]
    fn credentials_never_print_their_password() {
        let c = Credentials::new("alice".to_string(), "s3cret-pass".to_string());
        for printed in [
            format!("{c:?}"),
            format!("{:?}", SaslConfig::ScramSha512(c.clone())),
            format!("{:#?}", SaslConfig::Plain(c)),
        ] {
            assert!(printed.contains("alice"), "{printed}");
            assert!(!printed.contains("s3cret"), "{printed}");
        }
    }

    /// Vejas patch (ADR-0044): the Debug of OAUTHBEARER's credentials prints
    /// the keys of the extensions it sends, not their values.
    #[test]
    fn oauthbearer_credentials_print_no_extension_value() {
        let credentials = OauthBearerCredentials {
            callback: Arc::new(|| Box::pin(async { Ok("token".to_string()) })),
            authz_id: Some("admin".to_string()),
            bearer_kvs: vec![("traceId".to_string(), "kept-out-of-logs".to_string())],
        };
        for printed in [
            format!("{credentials:?}"),
            format!("{:?}", SaslConfig::Oauthbearer(credentials.clone())),
        ] {
            assert!(printed.contains("traceId"), "{printed}");
            assert!(printed.contains("admin"), "{printed}");
            assert!(!printed.contains("kept-out-of-logs"), "{printed}");
        }
    }
}
