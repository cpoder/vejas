use super::*;
use crate::connectors::trust::testing::{serve as serve_tls, HTTP_OK, SERVER};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use ring::rand::SystemRandom;
use ring::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_FIXED_SIGNING};
use serde_json::{json, Value};
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) const ISSUER: &str = "https://login.test/realms/acme";
const HOUR: Duration = Duration::from_secs(3600);

/// The test key of `jwt.rs`'s tests (`core/src/tests/jwt/`).
fn pair() -> EcdsaKeyPair {
    let body: String = include_str!("../jwt/ec.pem")
        .lines()
        .skip_while(|l| !l.starts_with("-----BEGIN"))
        .skip(1)
        .take_while(|l| !l.starts_with("-----END"))
        .collect();
    let der = STANDARD.decode(body).unwrap();
    EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &der, &SystemRandom::new()).unwrap()
}

fn jwk(kid: &str) -> Value {
    let pair = pair();
    let point = pair.public_key().as_ref();
    let b64 = |b: &[u8]| URL_SAFE_NO_PAD.encode(b);
    json!({"kty": "EC", "crv": "P-256", "kid": kid, "x": b64(&point[1..33]), "y": b64(&point[33..])})
}

pub(crate) fn set(kids: &[&str]) -> String {
    json!({"keys": kids.iter().map(|kid| jwk(kid)).collect::<Vec<_>>()}).to_string()
}

fn keys(kids: &[&str]) -> (Keys, Vec<String>) {
    Keys::parse(&set(kids)).unwrap()
}

/// A token signed under the name `kid`, ending `left` seconds from now.
fn token_ending(kid: &str, left: i64) -> String {
    token_with(kid, left, json!({}))
}

pub(crate) fn token_with(kid: &str, left: i64, mut claims: Value) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let header = json!({"alg": "ES256", "kid": kid}).to_string();
    claims["iss"] = json!(ISSUER);
    claims["aud"] = json!("vejas");
    claims["exp"] = json!(now + left);
    let payload = claims.to_string();
    let message = format!("{}.{}", URL_SAFE_NO_PAD.encode(header), URL_SAFE_NO_PAD.encode(payload));
    let signature = pair().sign(&SystemRandom::new(), message.as_bytes()).unwrap();
    format!("{message}.{}", URL_SAFE_NO_PAD.encode(signature.as_ref()))
}

fn token(kid: &str) -> String {
    token_ending(kid, 600)
}

/// Waits for what another thread does.
fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// What the provider of a test answers at `/keys`.
#[derive(Clone)]
enum Answer {
    Keys(String),
    With(u16, String),
    /// To `/elsewhere`, which serves a good set.
    Redirect,
    Close,
}

#[derive(Default)]
struct Served {
    answer: Mutex<Option<Answer>>,
    /// While true, a request is read and waits for its answer.
    held: Mutex<bool>,
    released: Condvar,
    readings: AtomicUsize,
    elsewhere: AtomicUsize,
}

#[derive(Clone)]
struct Provider {
    served: Arc<Served>,
    port: u16,
}

impl Provider {
    fn start(answer: Answer) -> Provider {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let served = Arc::new(Served::default());
        *served.answer.lock().unwrap() = Some(answer);
        let at = served.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let at = at.clone();
                std::thread::spawn(move || serve(&at, stream));
            }
        });
        Provider { served, port }
    }

    fn of(kids: &[&str]) -> Provider {
        Provider::start(Answer::Keys(set(kids)))
    }

    fn answers(&self, answer: Answer) {
        *self.served.answer.lock().unwrap() = Some(answer);
    }

    fn hold(&self, held: bool) {
        *self.served.held.lock().unwrap() = held;
        self.served.released.notify_all();
    }

    fn readings(&self) -> usize {
        self.served.readings.load(Ordering::SeqCst)
    }

    fn source(&self) -> Source {
        Source::of(&format!("http://127.0.0.1:{}/keys?tenant=in-the-address", self.port)).unwrap()
    }
}

fn serve(served: &Served, mut stream: TcpStream) {
    let mut request = Vec::new();
    let mut part = [0; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut part) {
            Ok(n) if n > 0 => request.extend_from_slice(&part[..n]),
            _ => return,
        }
    }
    let reply = |stream: &mut TcpStream, status: u16, more: &str, body: &str| {
        let head = format!("HTTP/1.1 {status} Said\r\n{more}Content-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        let _ = stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(body.as_bytes()));
    };
    if request.starts_with(b"GET /elsewhere") {
        served.elsewhere.fetch_add(1, Ordering::SeqCst);
        return reply(&mut stream, 200, "", &set(&["k1", "moved"]));
    }
    served.readings.fetch_add(1, Ordering::SeqCst);
    let held = served.held.lock().unwrap();
    drop(served.released.wait_timeout_while(held, Duration::from_secs(120), |held| *held).unwrap());
    let answer = served.answer.lock().unwrap().clone().unwrap();
    match answer {
        Answer::Keys(body) => reply(&mut stream, 200, "", &body),
        Answer::With(status, body) => reply(&mut stream, status, "", &body),
        Answer::Redirect => reply(&mut stream, 302, "Location: /elsewhere\r\n", &set(&["k1", "moved"])),
        Answer::Close => {}
    }
}

/// Tokens of `from`, with durations that no test outlives unless it says so.
fn tokens(from: Source, change: impl FnOnce(&mut Tokens)) -> Arc<Tokens> {
    let mut tokens = Tokens::new(ISSUER.into(), "vejas".into(), from);
    tokens.pace = Pace {
        read: Duration::from_secs(10),
        again: HOUR,
        without_keys: HOUR,
        failed: HOUR,
        unknown: Duration::ZERO,
        hold: HOUR,
        wait: Duration::from_secs(60),
        say: HOUR,
    };
    tokens.most_waiting = 100;
    change(&mut tokens);
    Arc::new(tokens)
}

fn ended(tokens: &Tokens, readings: u64) {
    until("the reading ends", || tokens.state().ended >= readings);
}

/// Tokens of `provider`, its first reading done.
fn read_from(provider: &Provider, change: impl FnOnce(&mut Tokens)) -> Arc<Tokens> {
    let tokens = tokens(provider.source(), change);
    tokens.read_now();
    ended(&tokens, 1);
    tokens
}

fn taken(judged: Judged) -> bool {
    matches!(judged, Judged::Claims(_))
}

fn unknown(judged: Judged) -> bool {
    matches!(judged, Judged::Refused(Why::UnknownKey))
}

fn no_keys(judged: Judged) -> bool {
    matches!(judged, Judged::NoKeys)
}

#[test]
fn an_address_is_https_or_loopback_and_a_file_is_absolute() {
    for text in [
        "https://login.example.com/keys",
        "https://10.0.0.1:8443/keys",
        "http://localhost:8080/keys",
        "http://127.0.0.1/keys",
        "http://127.9.0.1/keys",
        "http://[::1]:8080/keys",
    ] {
        assert!(matches!(Source::of(text), Some(Source::Address(_))), "{text}");
    }
    assert!(matches!(Source::of("/etc/vejas/keys.json"), Some(Source::File(_))));
    for text in [
        "",
        "keys.json",
        "./keys.json",
        "http://login.example.com/keys",
        "http://10.0.0.1/keys",
        "http://[2001:db8::1]/keys",
        "http://api.localhost/keys",
        "http://localhost.example.com/keys",
        "http://localhost@login.example.com/keys",
        "https://user@login.example.com/keys",
        "https://:secret@login.example.com/keys",
        "http://user:secret@127.0.0.1/keys",
        "ftp://127.0.0.1/keys",
        "file:///etc/vejas/keys.json",
        "https:login.example.com",
        "https://",
    ] {
        assert!(Source::of(text).is_none(), "{text}");
    }
    let named = Source::of("https://login.example.com:8443/tenant/keys?p=q").unwrap().named();
    assert_eq!(named, "login.example.com");
}

#[test]
fn the_keys_are_the_same_provider_s_with_the_three_settings() {
    let of = |issuer: &str, audience: &str, from: &str| {
        Tokens::new(issuer.into(), audience.into(), Source::of(from).unwrap())
    };
    let one = of("i", "a", "/k");
    assert!(one.same(&of("i", "a", "/k")));
    for other in [of("j", "a", "/k"), of("i", "b", "/k"), of("i", "a", "/l"), of("i", "a", "https://k")] {
        assert!(!one.same(&other));
    }
}

#[test]
fn half_of_the_request_slots_may_wait_one_at_least() {
    assert_eq!([0, 1, 2, 3, 512].map(most_waiting), [1, 1, 1, 1, 256]);
}

/// A file of clients that names one client by `azp`, with the keys of `source`.
fn clients(provider: &Provider, audience: &str) -> crate::access::Clients {
    let text = json!({
        "@tokens": {"issuer": ISSUER, "audience": audience, "keys": format!("http://127.0.0.1:{}/keys", provider.port)},
        "crm": {"token": {"azp": "crm-backend"}, "routes": ["GET /orders"]},
        "shop": {"token": {"azp": "shop", "role": "buyer"}, "routes": ["GET /stock"]},
    });
    crate::access::Clients::parse(text.to_string().as_bytes(), &[]).unwrap_or_else(|e| panic!("{e}"))
}

/// The one test that holds a file of clients for the whole process.
#[test]
fn a_file_held_reads_its_keys_and_keeps_them_for_the_same_provider() {
    let provider = Provider::of(&["k1"]);
    provider.hold(true);
    // the start does not wait for the reading
    crate::access::hold_api_clients(clients(&provider, "vejas"));
    let tokens = || crate::access::api_clients().unwrap().tokens().unwrap().clone();
    let first = tokens();
    assert!(crate::access::api_token_keys_read().is_none());
    assert!(!crate::metrics::render(&[]).contains("vejas_api_token_keys_read_timestamp_seconds"));
    provider.hold(false);
    ended(&first, 1);
    let read = crate::access::api_token_keys_read().unwrap();
    assert!(crate::metrics::render(&[]).contains(&format!("\nvejas_api_token_keys_read_timestamp_seconds {read}\n")));
    // the same three settings: the same keys, and a reading at each reload
    provider.hold(true);
    crate::access::hold_api_clients(clients(&provider, "vejas"));
    assert!(Arc::ptr_eq(&first, &tokens()));
    assert!(taken(tokens().judge(&token("k1"))));
    provider.hold(false);
    ended(&first, 2);
    // others: no key until its own first reading ends
    provider.hold(true);
    crate::access::hold_api_clients(clients(&provider, "another"));
    assert!(!Arc::ptr_eq(&first, &tokens()));
    assert!(no_keys(tokens().judge(&token("k1"))));
    provider.hold(false);
    ended(&tokens(), 1);
    assert!(matches!(tokens().judge(&token("k1")), Judged::Refused(Why::Audience)));
    // the loop of `main` looks at what is due
    crate::access::api_token_keys_look_if_due();
    assert!(!tokens().state().reading);
    tokens().state().next = Some(Instant::now());
    crate::access::api_token_keys_look_if_due();
    ended(&tokens(), 2);
}

#[test]
fn a_client_is_named_by_the_claims_of_a_token() {
    let provider = Provider::of(&["k1"]);
    let clients = clients(&provider, "vejas");
    let tokens = clients.tokens().unwrap();
    tokens.read_now();
    ended(tokens, 1);
    let named = |claims: Value| {
        let Judged::Claims(claims) = tokens.judge(&token_with("k1", 600, claims)) else { panic!("refused") };
        clients.client_of_claims(&claims).map(|c| c.allows("GET /orders"))
    };
    assert_eq!(named(json!({"azp": "crm-backend", "role": "buyer"})), Some(true));
    assert_eq!(named(json!({"azp": "shop", "role": ["viewer", "buyer"]})), Some(false));
    // claims that two clients hold name the first of the file
    assert_eq!(named(json!({"azp": ["shop", "crm-backend"], "role": "buyer"})), Some(true));
    assert_eq!(named(json!({"azp": "shop"})), None);
    assert_eq!(named(json!({})), None);
}

#[test]
fn no_token_is_taken_before_the_first_reading_ends() {
    let provider = Provider::of(&["k1"]);
    provider.hold(true);
    let tokens = tokens(provider.source(), |_| {});
    assert!(tokens.keys_read().is_none());
    tokens.read_now();
    // the start does not wait, and a request does not either
    assert!(no_keys(tokens.judge(&token("k1"))));
    assert_eq!(tokens.state().ended, 0);
    provider.hold(false);
    ended(&tokens, 1);
    assert!(taken(tokens.judge(&token("k1"))));
    assert!(tokens.keys_read().is_some());
    assert!(matches!(tokens.judge(&token_ending("k1", -600)), Judged::Refused(Why::Expired)));
    assert_eq!(provider.readings(), 1);
}

#[test]
fn one_reading_serves_fifty_requests_that_name_a_new_key() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |_| {});
    provider.answers(Answer::Keys(set(&["k2"])));
    provider.hold(true);
    let new = token("k2");
    std::thread::scope(|scope| {
        let asked: Vec<_> = (0..50).map(|_| scope.spawn(|| tokens.judge(&new))).collect();
        until("all wait", || tokens.state().waiting == 50);
        provider.hold(false);
        for one in asked {
            assert!(taken(one.join().unwrap()));
        }
    });
    assert_eq!(provider.readings(), 2);
    assert_eq!(tokens.state().waiting, 0);
}

#[test]
fn a_slow_reading_holds_back_no_token_of_a_key_that_is_there() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |_| {});
    provider.hold(true);
    tokens.read_now();
    until("the provider is asked", || provider.readings() == 2);
    assert!(taken(tokens.judge(&token("k1"))));
    assert!(matches!(tokens.judge(&token_ending("k1", -600)), Judged::Refused(Why::Expired)));
    assert_eq!(tokens.state().ended, 1);
    provider.hold(false);
}

#[test]
fn a_token_asks_for_no_reading_soon_after_one_began() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |t| t.pace.unknown = HOUR);
    provider.answers(Answer::Keys(set(&["k2"])));
    assert!(unknown(tokens.judge(&token("k2"))));
    assert!(!tokens.state().reading);
    assert_eq!(provider.readings(), 1);
    // one under way is waited for, whenever it began
    provider.hold(true);
    tokens.read_now();
    until("the provider is asked", || provider.readings() == 2);
    std::thread::scope(|scope| {
        let asked = scope.spawn(|| tokens.judge(&token("k2")));
        until("it waits", || tokens.state().waiting == 1);
        provider.hold(false);
        assert!(taken(asked.join().unwrap()));
    });
}

#[test]
fn a_key_that_the_reading_does_not_bring_is_unknown() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |_| {});
    assert!(unknown(tokens.judge(&token("k2"))));
    assert_eq!(provider.readings(), 2);
}

#[test]
fn a_request_waits_so_long_and_no_longer() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |t| t.pace.wait = Duration::from_millis(50));
    provider.hold(true);
    assert!(no_keys(tokens.judge(&token("k2"))));
    let left = {
        let state = tokens.state();
        (state.ended, state.waiting)
    };
    assert_eq!(left, (1, 0));
    provider.hold(false);
}

#[test]
fn so_many_requests_wait_and_no_more() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |t| t.most_waiting = 2);
    provider.answers(Answer::Keys(set(&["k2"])));
    provider.hold(true);
    let new = token("k2");
    std::thread::scope(|scope| {
        let asked: Vec<_> = (0..2).map(|_| scope.spawn(|| tokens.judge(&new))).collect();
        until("two wait", || tokens.state().waiting == 2);
        assert!(no_keys(tokens.judge(&new)));
        assert_eq!(tokens.state().waiting, 2);
        provider.hold(false);
        for one in asked {
            assert!(taken(one.join().unwrap()));
        }
    });
}

#[test]
fn a_provider_that_is_down_at_the_start_is_asked_again() {
    let provider = Provider::start(Answer::Close);
    let tokens = read_from(&provider, |t| t.pace.without_keys = Duration::from_millis(1));
    assert!(no_keys(tokens.judge(&token("k1"))));
    assert!(tokens.keys_read().is_none());
    provider.answers(Answer::Keys(set(&["k1"])));
    until("the keys are read", || {
        tokens.look_if_due();
        tokens.state().keys.is_some()
    });
    assert!(taken(tokens.judge(&token("k1"))));
}

#[test]
fn the_next_reading_is_due_by_what_the_last_one_gave() {
    let pace = |t: &mut Tokens| {
        t.pace.again = 3 * HOUR;
        t.pace.without_keys = HOUR;
        t.pace.failed = 2 * HOUR;
    };
    let tokens = tokens(Source::of("/nowhere").unwrap(), pace);
    let due = |read: Result<(Keys, Vec<String>), String>| {
        let mut state = tokens.state();
        let before = Instant::now();
        tokens.ended(&mut state, read);
        (state.next.unwrap() - before).as_secs() / 3600
    };
    assert_eq!(due(Err("down".into())), 1);
    assert_eq!(due(Ok(keys(&["k1"]))), 3);
    assert_eq!(due(Err("down".into())), 2);
}

#[test]
fn a_reading_that_is_due_is_started() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |_| {});
    tokens.look_if_due();
    assert!(!tokens.state().reading);
    let tokens = read_from(&provider, |t| t.pace.again = Duration::ZERO);
    tokens.look_if_due();
    ended(&tokens, 2);
    assert_eq!(provider.readings(), 3);
    // one that no reading was asked for is due at once
    let tokens = self::tokens(provider.source(), |_| {});
    tokens.look_if_due();
    ended(&tokens, 1);
}

#[test]
fn a_reload_during_a_reading_has_its_own_after_it() {
    let provider = Provider::of(&["k1"]);
    provider.hold(true);
    let tokens = tokens(provider.source(), |_| {});
    tokens.read_now();
    until("the provider is asked", || provider.readings() == 1);
    tokens.read_now();
    tokens.read_now();
    assert_eq!(provider.readings(), 1);
    provider.hold(false);
    ended(&tokens, 2);
    assert!(!tokens.state().reading);
    assert_eq!(provider.readings(), 2);
}

#[test]
fn an_answer_that_is_not_the_keys_leaves_those_read_before() {
    let big = format!("{}{}", set(&["k1", "big"]), " ".repeat(2 * 1024 * 1024));
    for (answer, why) in [
        (Answer::Redirect, "it answers 302, and 200 alone is taken"),
        (Answer::With(203, set(&["k1", "203"])), "it answers 203"),
        (Answer::With(500, set(&["k1", "500"])), "it answers 500"),
        (Answer::With(200, "<html>sign in</html>".into()), "it is not a JWK Set"),
        (Answer::With(200, big), "it is over 1 MiB"),
        (Answer::Close, "it cannot "),
    ] {
        let provider = Provider::of(&["k1"]);
        let tokens = read_from(&provider, |_| {});
        let read = tokens.keys_read();
        provider.answers(answer.clone());
        let said = tokens.fetch().and_then(|text| Keys::parse(&text)).err().unwrap();
        assert!(said.contains(why), "{why}: {said}");
        assert!(!said.contains("in-the-address") && !said.contains("127.0.0.1"), "{said}");
        tokens.read_now();
        ended(&tokens, 2);
        assert!(taken(tokens.judge(&token("k1"))), "{why}");
        assert_eq!(tokens.keys_read(), read, "{why}");
        assert_eq!(tokens.state().keys.as_deref().map(Keys::len), Some(1), "{why}");
        assert_eq!(provider.served.elsewhere.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn a_provider_that_does_not_answer_is_given_up() {
    let provider = Provider::of(&["k1"]);
    provider.hold(true);
    let tokens = read_from(&provider, |t| t.pace.read = Duration::from_millis(100));
    assert!(tokens.state().keys.is_none());
    assert!(!tokens.state().reading);
    provider.hold(false);
}

#[test]
fn keys_hold_so_long_after_the_last_reading_that_gave_them() {
    let provider = Provider::of(&["k1"]);
    let tokens = read_from(&provider, |t| t.pace.hold = Duration::ZERO);
    assert!(no_keys(tokens.judge(&token("k1"))));
    assert_eq!(provider.readings(), 1);
    // the reading that gave them is still told
    assert!(tokens.keys_read().is_some());
}

#[test]
fn a_file_is_read_with_the_same_bound() {
    let dir = std::env::temp_dir().join(format!("vejas-tokens-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("keys.json");
    std::fs::write(&path, set(&["k1"])).unwrap();
    let tokens = tokens(Source::of(path.to_str().unwrap()).unwrap(), |_| {});
    tokens.read_now();
    ended(&tokens, 1);
    assert!(taken(tokens.judge(&token("k1"))));
    std::fs::write(&path, set(&["k2"])).unwrap();
    assert!(taken(tokens.judge(&token("k2"))));
    std::fs::write(&path, format!("{}{}", set(&["k3"]), " ".repeat(1024 * 1024))).unwrap();
    assert_eq!(tokens.fetch(), Err("it is over 1 MiB".into()));
    std::fs::remove_file(&path).unwrap();
    assert!(tokens.fetch().unwrap_err().starts_with("the file cannot be read: "));
    std::fs::create_dir(&path).unwrap();
    assert_eq!(tokens.fetch(), Err("it is not a file".into()));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn what_the_log_says_of_the_readings() {
    let from = Source::of("https://login.example.com/tenant/keys?p=in-the-address").unwrap();
    let tokens = tokens(from, |_| {});
    let said = |tokens: &Tokens, read| {
        let lines = tokens.ended(&mut tokens.state(), read);
        for line in &lines {
            assert_eq!(&crate::log_line(line), line);
            assert!(!line.contains("in-the-address") && !line.contains("https"), "{line}");
        }
        lines
    };
    let down = || Err("it answers 500".to_string());
    let cannot = "[vejas] api tokens: the keys of login.example.com cannot be read, it answers 500; ";
    assert_eq!(said(&tokens, down()), [format!("{cannot}no token is taken until then")]);
    assert!(said(&tokens, down()).is_empty());
    // another reason is said at once, and the same one again after a reload
    let other = || Err("it answers 404".to_string());
    assert_eq!(said(&tokens, other()).len(), 1);
    assert!(said(&tokens, other()).is_empty());
    tokens.state().asked = true;
    assert_eq!(said(&tokens, other()).len(), 1);
    assert!(said(&tokens, other()).is_empty());
    assert_eq!(
        said(&tokens, Ok(keys(&["k1", "k2"]))),
        [
            "[vejas] api tokens: the keys of login.example.com are read again",
            "[vejas] api tokens: 2 keys of login.example.com"
        ]
    );
    assert!(said(&tokens, Ok(keys(&["k1", "k2"]))).is_empty());
    assert_eq!(said(&tokens, down()), [format!("{cannot}the 2 keys read before hold")]);
    assert!(said(&tokens, down()).is_empty());
    assert_eq!(
        said(&tokens, Ok(keys(&["k3"]))),
        [
            "[vejas] api tokens: the keys of login.example.com are read again",
            "[vejas] api tokens: 1 key of login.example.com"
        ]
    );
    assert_eq!(said(&tokens, down()), [format!("{cannot}the key read before holds")]);
    // twelve keys left aside: ten lines, then the count
    let mut twelve: Vec<Value> = (0..12).map(|n| json!({"kty": "oct", "kid": format!("s{n}")})).collect();
    twelve.push(jwk("k3"));
    let lines = said(&tokens, Keys::parse(&json!({ "keys": twelve }).to_string()));
    assert_eq!(lines.len(), 13, "{lines:?}");
    assert!(lines[2].starts_with("[vejas] api tokens: login.example.com: key \"s0\" is left aside"), "{}", lines[2]);
    assert_eq!(lines[12], "[vejas] api tokens: login.example.com: 2 more left aside");
}

#[test]
fn a_failure_is_said_again_as_it_lasts_and_when_the_keys_end() {
    let often = tokens(Source::of("/k").unwrap(), |t| t.pace.say = Duration::ZERO);
    let down = |tokens: &Tokens| tokens.ended(&mut tokens.state(), Err("down".into()));
    assert_eq!((down(&often).len(), down(&often).len()), (1, 1));
    let rarely = tokens(Source::of("/k").unwrap(), |t| t.pace.hold = Duration::ZERO);
    rarely.ended(&mut rarely.state(), Ok(keys(&["k1"])));
    // said when it begins, and again when what holds is no longer what was said
    assert!(down(&rarely)[0].ends_with("no token is taken until then"));
    rarely.state().failing = Some((Instant::now(), "the line that said that keys hold".into()));
    assert!(down(&rarely)[0].ends_with("no token is taken until then"));
    assert!(down(&rarely).is_empty());
}

#[test]
fn a_certificate_of_an_unknown_authority_is_said() {
    let port = serve_tls("127.0.0.1", SERVER, None, HTTP_OK);
    let tokens = tokens(Source::of(&format!("https://localhost:{port}/keys")).unwrap(), |_| {});
    let said = tokens.fetch().unwrap_err();
    assert!(said.starts_with("its certificate is signed by no authority this runtime knows: name it with SSL_CERT_FILE;"), "{said}");
}

#[test]
fn a_reading_that_is_asked_for_says_its_failure_again() {
    let tokens = tokens(Source::of("/no/such/keys.json").unwrap(), |_| {});
    let said_at = |readings| {
        ended(&tokens, readings);
        tokens.state().failing.as_ref().unwrap().0
    };
    tokens.read_now();
    let first = said_at(1);
    tokens.state().next = None;
    tokens.look_if_due();
    assert_eq!(said_at(2), first);
    tokens.read_now();
    let second = said_at(3);
    assert!(second > first);
    // asked while another reading is under way: the one that follows it says it
    tokens.state().reading = true;
    tokens.read_now();
    tokens.end(Err("another reading".into()));
    assert!(said_at(5) > second);
    assert!(tokens.state().failing.as_ref().unwrap().1.contains("the file cannot be read"));
}

#[test]
fn a_set_of_keys_that_comes_in_gzip_is_read() {
    use std::io::Write as _;
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(set(&["k1"]).as_bytes()).unwrap();
    let body = gzip.finish().unwrap();
    let head = format!("HTTP/1.1 200 OK\r\nContent-Encoding: GZIP\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    let (url, heads) = crate::connectors::served([head.into_bytes(), body].concat());
    let tokens = tokens(Source::of(&format!("{url}keys")).unwrap(), |_| {});
    tokens.read_now();
    ended(&tokens, 1);
    assert!(taken(tokens.judge(&token("k1"))));
    assert!(heads.lock().unwrap()[0].to_ascii_lowercase().contains("accept-encoding: gzip"));
}
