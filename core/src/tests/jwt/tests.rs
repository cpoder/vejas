use super::*;
use base64::engine::general_purpose::STANDARD;
use ring::hmac;
use ring::rand::SystemRandom;
use ring::signature::{
    EcdsaKeyPair, KeyPair, RsaKeyPair, ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING, RSA_PKCS1_SHA256,
};
use serde_json::json;

const NOW: u64 = 1_800_000_000;
const WANTED: Wanted = Wanted { issuer: "https://login.test/realms/acme", audience: "vejas" };

fn b64(bytes: impl AsRef<[u8]>) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The PKCS#8 of a test key of this folder.
fn der(pem: &str) -> Vec<u8> {
    let body: String = pem
        .lines()
        .skip_while(|l| !l.starts_with("-----BEGIN"))
        .skip(1)
        .take_while(|l| !l.starts_with("-----END"))
        .collect();
    STANDARD.decode(body).unwrap()
}

fn rsa() -> RsaKeyPair {
    RsaKeyPair::from_pkcs8(&der(include_str!("rsa.pem"))).unwrap()
}

fn ec_from(pkcs8: &[u8]) -> EcdsaKeyPair {
    EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8, &SystemRandom::new()).unwrap()
}

fn ec() -> EcdsaKeyPair {
    ec_from(&der(include_str!("ec.pem")))
}

fn rsa_jwk(kid: &str) -> Value {
    let public = RsaPublicKeyComponents::<Vec<u8>>::from(rsa().public());
    json!({"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": b64(public.n), "e": b64(public.e)})
}

fn ec_jwk_of(pair: &EcdsaKeyPair, kid: &str) -> Value {
    let point = pair.public_key().as_ref();
    json!({"kty": "EC", "crv": "P-256", "kid": kid, "x": b64(&point[1..33]), "y": b64(&point[33..])})
}

fn ec_jwk(kid: &str) -> Value {
    ec_jwk_of(&ec(), kid)
}

fn set(keys: &[Value]) -> String {
    json!({ "keys": keys }).to_string()
}

fn keys_of(keys: &[Value]) -> Keys {
    Keys::parse(&set(keys)).unwrap().0
}

fn keys() -> Keys {
    keys_of(&[rsa_jwk("r1"), ec_jwk("e1")])
}

fn rs256(message: &str) -> Vec<u8> {
    let pair = rsa();
    let mut signature = vec![0; pair.public().modulus_len()];
    pair.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), message.as_bytes(), &mut signature).unwrap();
    signature
}

fn es256(message: &str) -> Vec<u8> {
    ec().sign(&SystemRandom::new(), message.as_bytes()).unwrap().as_ref().to_vec()
}

/// A token of these two texts, signed as `sign` does.
fn token_of(header: &str, payload: &str, sign: fn(&str) -> Vec<u8>) -> String {
    let message = format!("{}.{}", b64(header), b64(payload));
    let signature = sign(&message);
    format!("{message}.{}", b64(signature))
}

const RS: &str = r#"{"alg":"RS256","kid":"r1"}"#;
const ES: &str = r#"{"alg":"ES256","kid":"e1"}"#;

fn claims() -> Value {
    json!({"iss": WANTED.issuer, "aud": "vejas", "exp": NOW + 300, "azp": "crm-backend"})
}

/// The claims with `name` set to `value`, or taken out.
fn with(name: &str, value: Option<Value>) -> String {
    let mut claims = claims();
    match value {
        Some(value) => claims[name] = value,
        None => drop(claims.as_object_mut().unwrap().remove(name)),
    }
    claims.to_string()
}

fn refused_by(keys: &Keys, token: &str) -> Option<Why> {
    verify(token, keys, &WANTED, NOW).err()
}

fn refused(token: &str) -> Option<Why> {
    refused_by(&keys(), token)
}

/// What the RS256 token of this payload is refused for.
fn payload(payload: &str) -> Option<Why> {
    refused(&token_of(RS, payload, rs256))
}

fn header(header: &str) -> Option<Why> {
    refused(&token_of(header, &claims().to_string(), rs256))
}

fn good() -> String {
    token_of(RS, &claims().to_string(), rs256)
}

/// The token with another signature.
fn signed_as(token: &str, signature: &str) -> String {
    format!("{}.{signature}", token.rsplit_once('.').unwrap().0)
}

// RFC 7515, appendices A.2 and A.3: the examples' keys and tokens.

const RFC_PAYLOAD: &str =
    "eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ";

fn known_answer(jwk: Value, header: &str, signature: &str) {
    let keys = keys_of(&[jwk]);
    let wanted = Wanted { issuer: "joe", audience: "vejas" };
    let token = format!("{header}.{RFC_PAYLOAD}.{signature}");
    // the example names no audience: that it gets this far says the signature held
    assert_eq!(verify(&token, &keys, &wanted, 1_300_819_000).err(), Some(Why::Audience));
    // one letter of the payload changed
    let other = token.replacen("Jqb2Ui", "Jqb2Uj", 1);
    assert_ne!(other, token);
    assert_eq!(verify(&other, &keys, &wanted, 1_300_819_000).err(), Some(Why::Signature));
}

#[test]
fn the_rs256_example_of_rfc_7515_holds() {
    let n = "ofgWCuLjybRlzo0tZWJjNiuSfb4p4fAkd_wWJcyQoTbji9k0l8W26mPddxHmfHQp-Vaw-4qPCJrcS2mJPMEzP1Pt0Bm4d4QlL-yRT-SFd2lZS-pCgNMsD1W_YpRPEwOWvG6b32690r2jZ47soMZo9wGzjb_7OMg0LOL-bSf63kpaSHSXndS5z5rexMdbBYUsLA9e-KXBdQOS-UTo7WTBEMa2R2CapHg665xsmtdVMTBQY4uDZlxvb3qCo5ZwKh9kG4LT6_I5IhlJH7aGhyxXFvUK-DWNmoudF8NAco9_h9iaGNj8q2ethFkMLs91kzk2PAcDTW9gb54h4FRWyuXpoQ";
    known_answer(
        json!({"kty": "RSA", "n": n, "e": "AQAB"}),
        "eyJhbGciOiJSUzI1NiJ9",
        "cC4hiUPoj9Eetdgtv3hF80EGrhuB__dzERat0XF9g2VtQgr9PJbu3XOiZj5RZmh7AAuHIm4Bh-0Qc_lF5YKt_O8W2Fp5jujGbds9uJdbF9CUAr7t1dnZcAcQjbKBYNX4BAynRFdiuB--f_nZLgrnbyTyWzO75vRK5h6xBArLIARNPvkSjtQBMHlb1L07Qe7K0GarZRmB_eSN9383LcOLn6_dO--xi12jzDwusC-eOkHWEsqtFZESc6BfI7noOPqvhJ1phCnvWh6IeYI2w9QOYEUipUTI8np6LbgGY9Fs98rqVt5AXLIhWkWywlVmtVrBp0igcN_IoypGlUPQGe77Rw",
    );
}

#[test]
fn the_es256_example_of_rfc_7515_holds() {
    known_answer(
        json!({"kty": "EC", "crv": "P-256",
               "x": "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU",
               "y": "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"}),
        "eyJhbGciOiJFUzI1NiJ9",
        "DtEhU3ljbEg8L38VWAfUAqOyKAM6-Xx-F4GawxaepmXFCgfTjDxw5djxLa8ISlSApmWQxfKTUJqPP3-Kg6NU1Q",
    );
}

#[test]
fn a_token_of_each_type_holds_and_gives_its_claims() {
    let wanted = BTreeMap::from([("azp".to_string(), "crm-backend".to_string())]);
    for (header, sign) in [(RS, rs256 as fn(&str) -> Vec<u8>), (ES, es256)] {
        let token = token_of(header, &claims().to_string(), sign);
        let held = verify(&token, &keys(), &WANTED, NOW).map(|c| c.hold(&wanted));
        assert_eq!(held.ok(), Some(true), "{header}");
    }
}

#[test]
fn a_token_is_8_kb_at_most() {
    let filled = |len: usize| token_of(RS, &with("fill", Some(json!("a".repeat(len)))), rs256);
    let mut len = 5000;
    while filled(len + 1).len() <= MAX_TOKEN {
        len += 1;
    }
    assert_eq!(refused(&filled(len)), None);
    assert_eq!(refused(&filled(len + 1)), Some(Why::TooLong));
    // to the byte
    assert_eq!(refused(&"a".repeat(8192)), Some(Why::Parts));
    assert_eq!(refused(&"a".repeat(8193)), Some(Why::TooLong));
}

#[test]
fn a_token_has_three_parts() {
    let good = good();
    for token in ["", "a", "a.b", &format!("{good}."), &format!("{good}.a.b")] {
        assert_eq!(refused(token), Some(Why::Parts), "{token:.20}");
    }
}

#[test]
fn a_header_is_one_json_object_in_base64url() {
    for text in ["", "no", "[]", "\"RS256\"", r#"{"alg":"RS256","alg":"RS256","kid":"r1"}"#, r#"{"alg":"RS256","kid":"r1","x":1,"x":1}"#] {
        assert_eq!(header(text), Some(Why::Header), "{text}");
    }
    assert_eq!(header(r#"{"alg":"RS256","kid":1}"#), Some(Why::Header));
    let good = good();
    assert_eq!(refused(&format!("!{good}")), Some(Why::Header));
    let (head, rest) = good.split_once('.').unwrap();
    assert_eq!(refused(&format!("{head}=.{rest}")), Some(Why::Header));
}

#[test]
fn rs256_and_es256_alone_are_taken() {
    for alg in ["none", "None", "rs256", "RS384", "ES384", ""] {
        let text = json!({"alg": alg, "kid": "r1"}).to_string();
        assert_eq!(header(&text), Some(Why::Algorithm(None)), "{alg}");
        let unsigned = signed_as(&token_of(&text, &claims().to_string(), rs256), "");
        assert_eq!(refused(&unsigned), Some(Why::Algorithm(None)), "{alg}");
    }
    assert_eq!(header(r#"{"kid":"r1"}"#), Some(Why::Algorithm(None)));
    assert_eq!(header(r#"{"alg":["RS256"],"kid":"r1"}"#), Some(Why::Algorithm(None)));
    for alg in ["PS256", "EdDSA"] {
        assert_eq!(header(&json!({"alg": alg}).to_string()), Some(Why::Algorithm(Some(alg))));
    }
    // HS256 with what the provider publishes as its secret
    let public = RsaPublicKeyComponents::<Vec<u8>>::from(rsa().public());
    for secret in [public.n.clone(), set(&[rsa_jwk("r1")]).into_bytes()] {
        let message = format!("{}.{}", b64(r#"{"alg":"HS256","kid":"r1"}"#), b64(claims().to_string()));
        let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &secret), message.as_bytes());
        assert_eq!(refused(&format!("{message}.{}", b64(tag))), Some(Why::Algorithm(Some("HS256"))));
    }
}

#[test]
fn a_header_that_asks_for_an_extension_is_refused() {
    assert_eq!(header(r#"{"alg":"RS256","kid":"r1","crit":["exp"],"exp":1}"#), Some(Why::Critical));
    assert_eq!(header(r#"{"alg":"RS256","kid":"r1","crit":null}"#), Some(Why::Critical));
}

#[test]
fn the_key_is_the_one_kid_names_of_the_type_of_alg() {
    assert_eq!(header(r#"{"alg":"RS256","kid":"r2"}"#), Some(Why::UnknownKey));
    assert_eq!(header(r#"{"alg":"RS256","kid":"e1"}"#), Some(Why::UnknownKey));
    assert_eq!(refused(&token_of(r#"{"alg":"ES256","kid":"r1"}"#, &claims().to_string(), es256)), Some(Why::UnknownKey));
    // one kid for a key of each type: each token takes its own
    let both = keys_of(&[rsa_jwk("k"), ec_jwk("k")]);
    let token = token_of(r#"{"alg":"ES256","kid":"k"}"#, &claims().to_string(), es256);
    assert_eq!(refused_by(&both, &token), None);
    let token = token_of(r#"{"alg":"RS256","kid":"k"}"#, &claims().to_string(), rs256);
    assert_eq!(refused_by(&both, &token), None);
}

#[test]
fn without_kid_the_only_key_of_the_type_is_taken() {
    let rs = token_of(r#"{"alg":"RS256"}"#, &claims().to_string(), rs256);
    let es = token_of(r#"{"alg":"ES256"}"#, &claims().to_string(), es256);
    assert_eq!(refused(&rs), None);
    assert_eq!(refused(&es), None);
    assert_eq!(refused_by(&keys_of(&[ec_jwk("e1")]), &rs), Some(Why::UnknownKey));
    assert_eq!(refused_by(&keys_of(&[ec_jwk("e1"), ec_jwk("e2")]), &es), Some(Why::UnknownKey));
    // a key without kid serves a token without one, not a token that names one
    let mut jwk = rsa_jwk("");
    jwk.as_object_mut().unwrap().remove("kid");
    let unnamed = keys_of(&[jwk]);
    assert_eq!(refused_by(&unnamed, &rs), None);
    assert_eq!(refused_by(&unnamed, &good()), Some(Why::UnknownKey));
}

#[test]
fn a_signature_is_the_key_s_over_these_two_parts() {
    for (head, sign) in [(RS, rs256 as fn(&str) -> Vec<u8>), (ES, es256)] {
        let token = token_of(head, &claims().to_string(), sign);
        let (message, signature) = token.rsplit_once('.').unwrap();
        let bytes = decode(signature).unwrap();
        let mut off = bytes.clone();
        off[10] ^= 1;
        let longer = [&bytes[..], &[0]].concat();
        for wrong in [b64(&off), b64(&bytes[..bytes.len() - 1]), b64(&longer), String::new(), format!("{signature}="), format!("{signature}!"), format!("{signature} ")] {
            assert_eq!(refused(&signed_as(&token, &wrong)), Some(Why::Signature), "{head} {wrong:.20}");
        }
        // another payload under the same signature
        let (head_part, _) = message.split_once('.').unwrap();
        let other = format!("{head_part}.{}.{signature}", b64(with("azp", Some(json!("admin")))));
        assert_eq!(refused(&other), Some(Why::Signature), "{head}");
    }
    // ES256 in DER, as other tools write ECDSA
    let message = format!("{}.{}", b64(ES), b64(claims().to_string()));
    let random = SystemRandom::new();
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &der(include_str!("ec.pem")), &random).unwrap();
    let signature = pair.sign(&random, message.as_bytes()).unwrap();
    assert_eq!(refused(&format!("{message}.{}", b64(signature))), Some(Why::Signature));
    // a key that the provider does not have, under the name of one that it has
    let random = SystemRandom::new();
    let other = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &random).unwrap();
    let signature = ec_from(other.as_ref()).sign(&random, message.as_bytes()).unwrap();
    assert_eq!(refused(&format!("{message}.{}", b64(signature))), Some(Why::Signature));
}

#[test]
fn base64url_leaves_no_bits_over() {
    // 64 bytes end on a character of which two bits are used: one of the others
    // set gives the same bytes to a lenient reader
    let token = token_of(ES, &claims().to_string(), es256);
    let mut bytes = token.into_bytes();
    let last = bytes.last_mut().unwrap();
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let at = alphabet.iter().position(|c| c == last).unwrap();
    *last = alphabet[at + 1];
    assert_eq!(refused(&String::from_utf8(bytes).unwrap()), Some(Why::Signature));
}

#[test]
fn nothing_of_the_payload_is_said_before_the_signature_holds() {
    let message = format!("{}.{}", b64(RS), b64("not json"));
    assert_eq!(refused(&format!("{message}.AAAA")), Some(Why::Signature));
    let token = token_of(RS, &with("exp", Some(json!(0))), rs256);
    assert_eq!(refused(&signed_as(&token, "AAAA")), Some(Why::Signature));
}

#[test]
fn a_payload_is_one_json_object_in_base64url() {
    let good = claims().to_string();
    let twice = format!(r#"{{"aud":"other",{}"#, &good[1..]);
    let other_twice = format!(r#"{{"x":1,"x":1,{}"#, &good[1..]);
    let too_large = good.replace(&(NOW + 300).to_string(), "1e400");
    for text in ["", "no", "[]", &twice, &other_twice, &too_large] {
        assert_eq!(payload(text), Some(Why::Payload), "{text}");
    }
    // signed over a padded payload
    let message = format!("{}.{}=", b64(RS), b64(&good));
    assert_eq!(refused(&format!("{message}.{}", b64(rs256(&message)))), Some(Why::Payload));
}

#[test]
fn the_issuer_is_the_one_wanted() {
    for iss in [None, Some(json!("https://login.test/realms/other")), Some(json!(format!("{}/", WANTED.issuer))), Some(json!([WANTED.issuer]))] {
        assert_eq!(payload(&with("iss", iss.clone())), Some(Why::Issuer), "{iss:?}");
    }
}

#[test]
fn the_audience_is_the_one_wanted_or_a_list_that_holds_it() {
    for aud in [None, Some(json!("other")), Some(json!("vejas2")), Some(json!([])), Some(json!(["other", "vej"])), Some(json!({"vejas": "vejas"})), Some(json!(1))] {
        assert_eq!(payload(&with("aud", aud.clone())), Some(Why::Audience), "{aud:?}");
    }
    assert_eq!(payload(&with("aud", Some(json!(["other", 1, "vejas"])))), None);
}

#[test]
fn exp_is_asked_and_is_a_number() {
    for exp in [None, Some(json!((NOW + 300).to_string())), Some(json!(null)), Some(json!([NOW + 300])), Some(json!(true))] {
        assert_eq!(payload(&with("exp", exp.clone())), Some(Why::NoExpiry), "{exp:?}");
    }
    assert_eq!(payload(&with("exp", Some(json!(-1)))), Some(Why::Expired));
    assert_eq!(payload(&with("exp", Some(json!(NOW as f64 + 0.5)))), None);
    assert_eq!(payload(&with("exp", Some(json!(1e30)))), None);
    let past_u64 = claims().to_string().replace(&(NOW + 300).to_string(), "18446744073709551617");
    assert_eq!(payload(&past_u64), None);
}

#[test]
fn the_clocks_may_differ_by_a_minute() {
    let exp = |at: Value| payload(&with("exp", Some(at)));
    assert_eq!(exp(json!(NOW - 59)), None);
    assert_eq!(exp(json!(NOW - 60)), Some(Why::Expired));
    assert_eq!(exp(json!(NOW as f64 - 59.5)), None);
    let nbf = |at: Value| payload(&with("nbf", Some(at)));
    assert_eq!(nbf(json!(NOW + 60)), None);
    assert_eq!(nbf(json!(NOW + 61)), Some(Why::NotYet));
    assert_eq!(nbf(json!(NOW as f64 + 60.5)), Some(Why::NotYet));
    assert_eq!(nbf(json!(NOW.to_string())), Some(Why::NotBeforeUnread));
    assert_eq!(nbf(json!(null)), Some(Why::NotBeforeUnread));
}

#[test]
fn the_first_rule_that_fails_is_the_reason() {
    let all = json!({"iss": "x", "aud": "x", "exp": 0, "nbf": NOW + 999});
    let mut claims = all.clone();
    assert_eq!(payload(&claims.to_string()), Some(Why::Issuer));
    claims["iss"] = json!(WANTED.issuer);
    assert_eq!(payload(&claims.to_string()), Some(Why::Audience));
    claims["aud"] = json!(WANTED.audience);
    assert_eq!(payload(&claims.to_string()), Some(Why::Expired));
    claims["exp"] = json!(NOW + 300);
    assert_eq!(payload(&claims.to_string()), Some(Why::NotYet));
}

#[test]
fn a_claim_is_the_text_or_a_list_with_it() {
    let claims = json!({"azp": "crm", "groups": ["a", "b", 3], "n": 1, "b": true, "o": {"a": "a"}});
    let claims = Claims(claims.as_object().unwrap().clone());
    let hold = |wanted: &[(&str, &str)]| claims.hold(&wanted.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect());
    assert!(hold(&[("azp", "crm")]));
    assert!(hold(&[("azp", "crm"), ("groups", "b")]));
    assert!(!hold(&[]));
    for wrong in [("azp", "cr"), ("azp", "crm2"), ("groups", "c"), ("groups", "3"), ("n", "1"), ("b", "true"), ("o", "a"), ("none", "")] {
        assert!(!hold(&[wrong]), "{wrong:?}");
        assert!(!hold(&[("azp", "crm"), wrong]), "{wrong:?}");
    }
}

#[test]
fn only_what_is_found_after_the_signature_may_be_told() {
    use Why::*;
    let before = [TooLong, Parts, Header, Algorithm(None), Algorithm(Some("HS256")), Critical, UnknownKey, Signature];
    let after = [Payload, Issuer, Audience, NoExpiry, Expired, NotBeforeUnread, NotYet];
    assert!(before.iter().all(|why| !why.signed()));
    assert!(after.iter().all(|why| why.signed()));
    for why in before.iter().chain(&after) {
        let said = why.to_string();
        assert!(said.chars().all(|c| (' '..='~').contains(&c) && c != '"' && c != '\\'), "{said}");
    }
    assert_eq!(Expired.to_string(), "the token has expired");
    assert_eq!(Audience.to_string(), "its audience is not this API's");
}

fn changed(mut jwk: Value, name: &str, value: Value) -> Value {
    jwk[name] = value;
    jwk
}

/// An RSA key whose modulus has `bits` bits: no private half.
fn modulus_of(bits: usize, kid: &str) -> Value {
    let mut n = vec![0xff; bits.div_ceil(8)];
    n[0] = 0xff >> (n.len() * 8 - bits);
    changed(rsa_jwk(kid), "n", json!(b64(n)))
}

#[test]
fn a_key_that_cannot_serve_is_left_aside() {
    let bad = [
        changed(rsa_jwk("enc"), "use", json!("enc")),
        changed(rsa_jwk("ps"), "alg", json!("PS256")),
        changed(rsa_jwk("es-on-rsa"), "alg", json!("ES256")),
        changed(ec_jwk("rs-on-ec"), "alg", json!("RS256")),
        changed(rsa_jwk("oct"), "kty", json!("oct")),
        changed(ec_jwk("p384"), "crv", json!("P-384")),
        changed(ec_jwk("short-x"), "x", json!("AAAA")),
        changed(ec_jwk("padded"), "x", json!(format!("{}=", ec_jwk("")["x"].as_str().unwrap()))),
        changed(rsa_jwk("standard"), "n", json!("ab+/")),
        changed(rsa_jwk("no-e"), "e", Value::Null),
        changed(rsa_jwk("e-1"), "e", json!("AQ")),
        changed(rsa_jwk("e-even"), "e", json!("AQAA")),
        changed(rsa_jwk("e-long"), "e", json!(b64([1; 9]))),
        modulus_of(1024, "1024"),
        modulus_of(2047, "2047"),
        modulus_of(8193, "8193"),
    ];
    for jwk in &bad {
        let kid = jwk["kid"].as_str().unwrap();
        let (keys, aside) = Keys::parse(&set(&[ec_jwk("good"), jwk.clone()])).unwrap();
        assert_eq!(keys.0.len(), 1, "{kid}");
        assert_eq!(aside.len(), 1, "{kid}");
        assert!(aside[0].starts_with(&format!("key \"{kid}\" is left aside, ")), "{}", aside[0]);
        assert!(Keys::parse(&set(&[jwk.clone()])).is_err(), "{kid}");
    }
    for bits in [2048, 8192] {
        assert!(Keys::parse(&set(&[modulus_of(bits, "k")])).is_ok(), "{bits}");
    }
    let twice = set(&[ec_jwk("good")]).replacen(r#"{"crv""#, r#"{"use":"enc","use":"sig","crv""#, 1);
    let both = twice.replacen("]}", &format!(",{}]}}", ec_jwk("other")), 1);
    let (keys, aside) = Keys::parse(&both).unwrap();
    assert_eq!((keys.0.len(), aside.len()), (1, 1));
    assert!(aside[0].starts_with("key \"good\" "), "{}", aside[0]);
    let (keys, aside) = Keys::parse(&set(&[json!(1), json!({"kty": "oct", "k": "c2VjcmV0"}), ec_jwk("good")])).unwrap();
    assert_eq!((keys.0.len(), aside.len()), (1, 2));
    assert!(aside.iter().all(|a| a.starts_with("a key without kid ") && !a.contains("c2VjcmV0")), "{aside:?}");
}

#[test]
fn a_leading_zero_of_a_modulus_is_not_a_bit_of_it() {
    let n = decode(rsa_jwk("")["n"].as_str().unwrap()).unwrap();
    let jwk = changed(rsa_jwk("r1"), "n", json!(b64([&[0], &n[..]].concat())));
    assert_eq!(refused_by(&keys_of(&[jwk]), &good()), None);
    let mut short = modulus_of(1024, "k");
    short["n"] = json!(b64([vec![0; 128], vec![0xff; 128]].concat()));
    assert!(Keys::parse(&set(&[short])).is_err());
}

#[test]
fn of_two_keys_of_one_kid_and_type_the_first_stays() {
    let random = SystemRandom::new();
    let other = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &random).unwrap();
    let (keys, aside) = Keys::parse(&set(&[ec_jwk("e1"), ec_jwk_of(&ec_from(other.as_ref()), "e1")])).unwrap();
    assert_eq!(aside.len(), 1);
    assert_eq!(refused_by(&keys, &token_of(ES, &claims().to_string(), es256)), None);
}

#[test]
fn a_sentence_shows_a_kid_cut_and_on_its_line() {
    let kid = format!("a\r\n\u{1b}{}", "k".repeat(100));
    let jwk = changed(ec_jwk(&kid), "use", json!("enc"));
    let (_, aside) = Keys::parse(&set(&[ec_jwk("good"), jwk])).unwrap();
    assert_eq!(aside, [format!("key \"a{}\" is left aside, its use is not signing", "k".repeat(63))]);
}

#[test]
fn a_thousand_keys_are_read() {
    let many: Vec<Value> = (0..1000).map(|i| ec_jwk(&format!("e{i}"))).collect();
    let (keys, aside) = Keys::parse(&set(&many)).unwrap();
    assert_eq!((keys.0.len(), aside.len()), (1000, 0));
    assert_eq!(refused_by(&keys, &token_of(r#"{"alg":"ES256","kid":"e999"}"#, &claims().to_string(), es256)), None);
}

#[test]
fn what_is_not_a_jwk_set_with_a_key_is_an_error_that_quotes_nothing() {
    let key = ec_jwk("e1");
    let twice = format!(r#"{{"keys":[{key}],"keys":[{key}]}}"#);
    for text in ["", "<html>secretpage</html>", "[]", "{}", r#"{"keys":"secretpage"}"#, r#"{"keys":[]}"#, &twice] {
        let why = Keys::parse(text).err().unwrap_or_default();
        assert!(why.contains("JWK Set") || why.contains("no key"), "{text}: {why}");
        assert!(!why.contains("secretpage"), "{why}");
    }
    let why = Keys::parse(&set(&[changed(ec_jwk("old"), "use", json!("enc"))])).err().unwrap();
    assert!(why.ends_with("; key \"old\" is left aside, its use is not signing"), "{why}");
}
