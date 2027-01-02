//! The client against a server of the tests' own, which answers with the bytes
//! that a Postgres 17 gave, cut and changed as a test needs.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use ring::{digest, hmac, pbkdf2};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::PrivateKeyDer;
use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned};

use super::wire::{Wire, LONGEST};
use super::*;
use crate::connectors::trust::testing::{certificates, ROOT, SERVER};

// what a Postgres 17 answered
const DESCRIBED: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x04t\x00\x00\x00\x0a\x00\x01\x00\x00\x00\x17T\x00\x00\x00/\x00\x02id\x00\x00\x00^\xd6\x00\x01\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x00v\x00\x00\x00^\xd6\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x00Z\x00\x00\x00\x05T";
const WRITTEN: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x04t\x00\x00\x00\x06\x00\x00n\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0fINSERT 0 1\x00Z\x00\x00\x00\x05T";
const RETURNED: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x04t\x00\x00\x00\x06\x00\x00T\x00\x00\x00/\x00\x02id\x00\x00\x00^\xd6\x00\x01\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x00v\x00\x00\x00^\xd6\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x002\x00\x00\x00\x04D\x00\x00\x00\x0f\x00\x02\x00\x00\x00\x012\xff\xff\xff\xffC\x00\x00\x00\x0fINSERT 0 1\x00Z\x00\x00\x00\x05T";
const COMMITTED: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0bCOMMIT\x00Z\x00\x00\x00\x05I";
const TWICE: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x04t\x00\x00\x00\x06\x00\x00n\x00\x00\x00\x042\x00\x00\x00\x04E\x00\x00\x00\xabSERROR\x00VERROR\x00C23505\x00Mduplicate key value violates unique constraint \x22t_pkey\x22\x00DKey (id)=(1) already exists.\x00srec_sqlcl\x00tt\x00nt_pkey\x00Fnbtinsert.c\x00L666\x00R_bt_check_unique\x00\x00Z\x00\x00\x00\x05E";
const ROLLED_BACK: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0dROLLBACK\x00Z\x00\x00\x00\x05I";
const READ: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x08SET\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0dSELECT 0\x001\x00\x00\x00\x04t\x00\x00\x00\x06\x00\x00T\x00\x00\x00\x1a\x00\x01g\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x002\x00\x00\x00\x04D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x011D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x012D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x013s\x00\x00\x00\x041\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0bCOMMIT\x00Z\x00\x00\x00\x05I";

const READY: &[u8] = b"Z\x00\x00\x00\x05I";
/// The messages that answer `begin` and the settings, and those that ask for
/// them: three for each.
const BEGUN: usize = 12;
const PASSWORD: &str = "play-only";

fn msg(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    put(&mut out, kind, |out| out.extend_from_slice(body));
    out
}

fn asks(code: u32, rest: &[u8]) -> Vec<u8> {
    msg(b'R', &[&code.to_be_bytes()[..], rest].concat())
}

fn error_of(severity: &str, code: &str, message: &str) -> Vec<u8> {
    msg(b'E', format!("S{severity}\0V{severity}\0C{code}\0M{message}\0DKey (id)=(a secret value).\0\0").as_bytes())
}

/// The end of a login: what the server says of itself.
fn welcome() -> Vec<u8> {
    [asks(0, b""), msg(b'S', b"server_version\x0017.11\0"), msg(b'K', &[0; 8]), msg(b'N', b"Mhello\0\0"), READY.to_vec()].concat()
}

/// The messages of an answer, one by one.
fn messages(mut bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut all = Vec::new();
    while !bytes.is_empty() {
        let length = 1 + u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        all.push(bytes[..length].to_vec());
        bytes = &bytes[length..];
    }
    all
}

trait Both: Read + Write + Send {}
impl<T: Read + Write + Send> Both for T {}

/// The server's end of a connection.
struct Peer(Box<dyn Both>);

impl Peer {
    fn exact(&mut self, n: usize) -> Vec<u8> {
        let mut out = vec![0; n];
        self.0.read_exact(&mut out).expect("the client's bytes");
        out
    }

    fn startup(&mut self) -> Vec<u8> {
        let length = u32::from_be_bytes(self.exact(4).try_into().unwrap()) as usize;
        self.exact(length - 4)
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let head = self.exact(5);
        let length = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        (head[0], self.exact(length - 4))
    }

    /// What one round trip sends: the types of its messages, and the texts of
    /// its statements.
    fn batch(&mut self) -> (String, Vec<String>) {
        let (mut kinds, mut texts) = (String::new(), Vec::new());
        loop {
            let (kind, body) = self.read();
            kinds.push(kind as char);
            if kind == b'P' {
                texts.push(String::from_utf8_lossy(body[1..].split(|&b| b == 0).next().unwrap()).into_owned());
            }
            if kind == b'S' {
                return (kinds, texts);
            }
        }
    }

    fn say(&mut self, bytes: &[u8]) {
        // the client may have left
        let _ = self.0.write_all(bytes).and_then(|()| self.0.flush());
    }

    /// Waits until the client has left.
    fn until_gone(&mut self) {
        while self.0.read(&mut [0; 1024]).is_ok_and(|n| n > 0) {}
    }

    fn trusts(&mut self) {
        self.startup();
        self.say(&welcome());
    }

    /// Answers a write, then its commit.
    fn writes(&mut self) {
        self.batch();
        self.say(WRITTEN);
        self.batch();
        self.say(COMMITTED);
    }
}

/// The port of a server that gives its one connection to `script`, and what the
/// script returns.
fn serve<T: Send + 'static>(script: impl FnOnce(Peer) -> T + Send + 'static) -> (u16, mpsc::Receiver<T>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (said, heard) = mpsc::channel();
    std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let _ = said.send(script(Peer(Box::new(socket))));
    });
    (port, heard)
}

fn place(port: u16) -> Place {
    Place {
        host: "127.0.0.1".into(),
        port,
        database: "play".into(),
        user: "play".into(),
        password: PASSWORD.into(),
        tls: None,
        name: "vejas:orders".into(),
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn within(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn refused_to_open(place: &Place) -> Error {
    match Connection::open(place, soon()) {
        Ok(_) => panic!("it connected"),
        Err(e) => e,
    }
}

/// A statement with no parameter, described as what it gives.
fn work(text: &str, gives: &[(&str, u32)], rows_max: u32) -> Work {
    let columns = gives.iter().map(|(name, oid)| Column { name: name.to_string(), oid: *oid, of: (0, 0) }).collect();
    Work { text: text.into(), isolates: false, described: Described { parameters: vec![], columns }, values: vec![], rows_max: Some(rows_max), least: 0 }
}

fn insert() -> [Work; 1] {
    [work("insert into rec_sqlcl.t values (1, 'a')", &[], 10)]
}

fn returning(rows_max: u32) -> [Work; 1] {
    [work("insert into rec_sqlcl.t values (2, null) returning id, v", &[("id", 23), ("v", 25)], rows_max)]
}

fn numbers(rows_max: u32) -> [Work; 1] {
    [work("select g from generate_series(1, 5) g", &[("g", 23)], rows_max)]
}

/// A transaction whose statements are still what was described.
fn run(connection: &mut Connection, reads: bool, work: &[Work], until: Instant) -> Result<Vec<Done>, Error> {
    connection.transaction(reads, 5000, work, until).map(|done| done.expect("what was described"))
}

/// The server's side of SCRAM-SHA-256, with its signature made wrong by `wrong`.
fn scram(peer: &mut Peer, wrong: bool) {
    peer.say(&asks(10, b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0"));
    let (kind, body) = peer.read();
    assert_eq!(kind, b'p');
    let at = body.iter().position(|&b| b == 0).unwrap();
    assert_eq!(&body[..at], b"SCRAM-SHA-256");
    let first = String::from_utf8(body[at + 5..].to_vec()).unwrap();
    let bare = first.strip_prefix("n,,").unwrap();
    let nonce = bare.split_once("r=").unwrap().1;
    let salt = b"a salt of the test";
    let server_first = format!("r={nonce}server,s={},i=4096", B64.encode(salt));
    peer.say(&asks(11, server_first.as_bytes()));
    let (_, body) = peer.read();
    let last = String::from_utf8(body).unwrap();
    let (without_proof, proof) = last.split_once(",p=").unwrap();
    let mut salted = [0; 32];
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, 4096.try_into().unwrap(), salt, PASSWORD.as_bytes(), &mut salted);
    let salted = hmac::Key::new(hmac::HMAC_SHA256, &salted);
    let client_key = hmac::sign(&salted, b"Client Key");
    let stored = digest::digest(&digest::SHA256, client_key.as_ref());
    let auth = format!("{bare},{server_first},{without_proof}");
    let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, stored.as_ref()), auth.as_bytes());
    let proof = B64.decode(proof).unwrap();
    let good = proof.iter().zip(signature.as_ref()).map(|(a, b)| a ^ b).eq(client_key.as_ref().iter().copied());
    assert!(good, "the client's proof");
    let server_key = hmac::sign(&salted, b"Server Key");
    let mut signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref()), auth.as_bytes()).as_ref().to_vec();
    if wrong {
        signature[0] ^= 1;
    }
    peer.say(&asks(12, format!("v={}", B64.encode(signature)).as_bytes()));
}

#[test]
fn it_logs_in_with_scram_and_says_who_it_is() {
    let (port, heard) = serve(|mut peer| {
        let startup = peer.startup();
        scram(&mut peer, false);
        peer.say(&welcome());
        let goodbye = peer.read().0;
        (startup, goodbye)
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    assert_eq!(connection.server(), "17.11");
    assert!(connection.at_rest());
    drop(connection);
    let (startup, goodbye) = heard.recv().unwrap();
    let expected = b"\x00\x03\x00\x00user\0play\0database\0play\0client_encoding\0UTF8\0DateStyle\0ISO\0TimeZone\0UTC\0standard_conforming_strings\0on\0application_name\0vejas:orders\0\0";
    assert_eq!(startup, expected);
    assert_eq!(goodbye, b'X');
}

/// The error of a login where the server says `answer` to the startup.
fn login_refused(answer: Vec<u8>) -> Error {
    let (port, _) = serve(move |mut peer| {
        peer.startup();
        peer.say(&answer);
        peer.until_gone();
    });
    refused_to_open(&place(port))
}

#[test]
fn a_way_to_log_in_that_is_not_taken_says_what_to_do() {
    for (asked, says) in [
        (asks(3, b""), "goes over TLS only"),
        (asks(5, b"salt"), "password_encryption = 'scram-sha-256'"),
        (asks(7, b""), "GSSAPI or SSPI"),
        (asks(9, b""), "GSSAPI or SSPI"),
        (asks(2, b""), "number 2"),
        (asks(10, b"SCRAM-SHA-256-PLUS\0\0"), "no SCRAM-SHA-256"),
    ] {
        let error = login_refused(asked);
        assert!(error.why.contains(says) && error.why.starts_with("Postgres at 127.0.0.1:"), "{error}");
        assert_eq!((error.kind, error.code, error.left), (Kind::Down, None, false));
        assert!(!error.why.contains(PASSWORD), "{}", error.why);
    }
    // an end of SCRAM that was never begun, and a login that is not asked for
    assert!(login_refused(asks(11, b"r=x")).why.contains("before it has begun"));
    assert!(login_refused(asks(12, b"v=x")).why.contains("before it has begun"));
    assert!(login_refused(READY.to_vec()).why.contains("where the protocol allows none"));
}

#[test]
fn the_server_must_prove_that_it_knows_the_password() {
    for wrong in [true, false] {
        let (port, _) = serve(move |mut peer| {
            peer.startup();
            if wrong {
                scram(&mut peer, true);
                peer.say(&welcome());
            } else {
                // it lets in without its last message
                peer.say(&asks(10, b"SCRAM-SHA-256\0\0"));
                peer.read();
                peer.say(&welcome());
            }
            peer.until_gone();
        });
        let error = refused_to_open(&place(port));
        let says = if wrong { "signature does not match" } else { "before it has proved" };
        assert!(error.why.contains(says), "{error}");
    }
}

#[test]
fn the_servers_refusal_of_a_login_is_said_without_the_password() {
    let error = login_refused(error_of("FATAL", "28P01", &format!("password authentication failed ({PASSWORD})")));
    assert_eq!(error.why, "Postgres 28P01: password authentication failed (***)");
    assert_eq!((error.kind, error.code.as_deref()), (Kind::Down, Some("28P01")));
    let error = login_refused(error_of("FATAL", "3D000", "database \"nope\" does not exist"));
    assert_eq!(error.kind, Kind::Down);
}

#[test]
fn a_server_that_is_not_there_is_said_with_where() {
    // Nobody listens on port 1.
    let port = 1;
    let error = refused_to_open(&place(port));
    assert!(error.why.starts_with(&format!("Postgres at 127.0.0.1:{port}: ")) && error.why.contains("refused"), "{error}");
    assert_eq!((error.kind, error.left), (Kind::Down, false));
    let mut nowhere = place(port);
    nowhere.host = "no-such-host.invalid".into();
    let error = refused_to_open(&nowhere);
    assert!(error.why.starts_with(&format!("Postgres at no-such-host.invalid:{port}: ")), "{error}");
    assert!(!error.why.contains(PASSWORD));
}

#[test]
fn a_write_commits_by_itself_once_its_answer_is_read() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let first = peer.batch();
        peer.say(WRITTEN);
        let second = peer.batch();
        peer.say(COMMITTED);
        (first, second)
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let done = run(&mut connection, false, &insert(), soon()).unwrap();
    assert_eq!(done, [Done { columns: vec![], rows: vec![], count: Some(1), more: false }]);
    let (first, second) = heard.recv().unwrap();
    assert_eq!(first.0, "PBEPBEPBEPBEPDBES");
    let settings = ["statement_timeout = 5000", "idle_in_transaction_session_timeout = 5000", "extra_float_digits = 1"];
    assert_eq!(first.1[0], "begin");
    assert_eq!(first.1[1..4], settings.map(|setting| format!("set local {setting}")));
    assert_eq!(first.1[4..], ["insert into rec_sqlcl.t values (1, 'a')"]);
    assert_eq!(second, ("PBES".to_string(), vec!["commit".to_string()]));
}

/// The answers to the statements of a transaction that stays open: a write,
/// then the question of its number and its time.
fn opened(number: Option<&str>) -> Vec<u8> {
    let end = WRITTEN.len() - 6;
    let mut answer = WRITTEN[..end].to_vec();
    answer.extend(row_of(&[number, Some("10:00+01"), Some("10:00")]));
    answer.extend(&WRITTEN[end..]);
    answer
}

/// The answers to a question whose only row is `value`.
fn row_of_answer(value: Option<&str>) -> Vec<u8> {
    row_of(&[value])
}

fn row_of(values: &[Option<&str>]) -> Vec<u8> {
    let mut row = (values.len() as u16).to_be_bytes().to_vec();
    for value in values {
        row.extend(value.map_or(-1, |value| value.len() as i32).to_be_bytes());
        row.extend(value.unwrap_or_default().as_bytes());
    }
    [msg(b'1', b""), msg(b'2', b""), msg(b'D', &row), msg(b's', b"")].concat()
}

/// A connection whose server answers each of its round trips with the next of
/// these, and what each of them asked, once the connection is gone.
fn answering(answers: Vec<Vec<u8>>) -> (Connection, mpsc::Receiver<Vec<(String, Vec<String>)>>) {
    let (port, heard) = serve(move |mut peer| {
        peer.trusts();
        let asked = answers.iter().map(|answer| {
            let asked = peer.batch();
            peer.say(answer);
            asked
        });
        let asked = asked.collect();
        peer.until_gone();
        asked
    });
    (Connection::open(&place(port), soon()).unwrap(), heard)
}

/// It is its caller's to end, and the connection serves for nothing else.
#[test]
fn a_transaction_stays_open_until_its_caller_ends_it() {
    let asked = [row_of_answer(Some("3")), msg(b'Z', b"T")].concat();
    let (mut connection, heard) =
        answering(vec![opened(Some("4242")), asked, COMMITTED.to_vec(), opened(None), ROLLED_BACK.to_vec(), opened(Some("7"))]);
    let begin = |connection: &mut Connection| connection.begin(5000, &insert(), soon()).unwrap().unwrap();
    let opened = begin(&mut connection);
    assert_eq!(opened.done, [Done { columns: vec![], rows: vec![], count: Some(1), more: false }]);
    assert_eq!((opened.number, opened.times), (Some(4242), vec!["10:00+01".to_string(), "10:00".to_string()]));
    assert!(!connection.at_rest());
    let busy = run(&mut connection, false, &insert(), soon()).unwrap_err();
    assert!(busy.why.ends_with("a transaction is open on this connection") && !busy.left, "{busy}");
    assert!(connection.describe("select 1", soon()).is_err());
    assert_eq!(connection.ask("select 3", soon()).unwrap(), [Some("3".to_string())]);
    connection.commit(soon()).unwrap();
    assert!(connection.at_rest());
    // nothing is open: no commit is sent, which the server would say was done
    let none = connection.commit(soon()).unwrap_err();
    assert!(none.why.ends_with("no transaction is open on this connection") && !none.left, "{none}");
    assert!(!connection.undo(soon()));

    assert_eq!(begin(&mut connection).number, None, "one that has written nothing");
    assert!(connection.undo(soon()));
    assert!(connection.at_rest());
    assert_eq!(begin(&mut connection).number, Some(7));
    // given up as it is: the session ends, and the server undoes it
    drop(connection);
    let asked = heard.recv().unwrap();
    assert_eq!(asked[0].1[4..], ["insert into rec_sqlcl.t values (1, 'a')", NUMBER]);
    let sent: Vec<&str> = asked.iter().skip(1).map(|(_, texts)| texts.last().unwrap().as_str()).collect();
    assert_eq!(sent, ["select 3", "commit", NUMBER, "rollback", NUMBER]);
}

/// The commit of a transaction that was left open says what it said before.
#[test]
fn an_open_transaction_whose_commit_is_refused_or_lost_says_which() {
    let refused = [error_of("ERROR", "23505", "taken"), msg(b'Z', b"I")].concat();
    for (answer, left, rest) in [(ROLLED_BACK.to_vec(), false, false), (refused, false, true), (vec![], true, false)] {
        let (port, _) = serve(move |mut peer| {
            peer.trusts();
            peer.batch();
            peer.say(&opened(Some("9")));
            peer.batch();
            peer.say(&answer);
            if !answer.is_empty() {
                peer.until_gone();
            }
        });
        let mut connection = Connection::open(&place(port), soon()).unwrap();
        connection.begin(5000, &insert(), soon()).unwrap().unwrap();
        let error = connection.commit(soon()).unwrap_err();
        assert_eq!((error.left, connection.at_rest()), (left, rest), "{error}");
        assert!(!connection.undo(soon()), "there is nothing left to undo");
    }
}

/// What the server has said since its last answer is read before the commit
/// leaves. A session that it has ended commits nothing, and nobody has to ask
/// what became of it. This side closes it too.
#[test]
fn no_commit_leaves_once_the_session_has_ended() {
    let ends = error_of("FATAL", "57P01", "terminating connection due to administrator command");
    let told = [&msg(b'N', b"Mgoing down\0\0")[..], &ends].concat();
    for tls in [false, true] {
        // the server closes its side, or waits for the other one
        for (says, closes, why) in [
            (ends.clone(), true, "Postgres 57P01: terminating connection"),
            (told.clone(), false, "Postgres 57P01: terminating connection"),
            (ends[..20].to_vec(), true, "the server closed the connection"),
            (vec![], true, "the server closed the connection"),
            (msg(b'C', b"COMMIT\0"), false, "a message 'C' where the protocol allows none"),
        ] {
            let (port, gone) = serve(move |peer| {
                let mut peer = if tls { secured(peer.0, SERVER) } else { peer };
                peer.trusts();
                peer.batch();
                peer.say(&opened(Some("9")));
                peer.say(&says);
                if !closes {
                    peer.until_gone();
                }
            });
            let mut place = place(port);
            place.tls = if tls { trusting(ROOT) } else { None };
            let mut connection = Connection::open(&place, soon()).unwrap();
            connection.begin(5000, &insert(), soon()).unwrap().unwrap();
            while connection.wire.quiet() {
                std::thread::sleep(Duration::from_millis(1));
            }
            let error = connection.commit(soon()).unwrap_err();
            assert!(error.why.contains(why) && error.kind == Kind::Down, "{error}");
            assert_eq!((error.left, error.unclear, connection.at_rest()), (false, true, false), "{error}");
            assert!(gone.recv_timeout(Duration::from_secs(5)).is_ok(), "the session is left open: {error}");
        }
    }
}

/// A notice that comes before the commit holds nothing back, nor does one that
/// has only begun to come.
#[test]
fn a_notice_before_the_commit_is_passed_over() {
    for tls in [false, true] {
        let (port, heard) = serve(move |peer| {
            let mut peer = if tls { secured(peer.0, SERVER) } else { peer };
            peer.trusts();
            peer.batch();
            let (notice, setting) = (msg(b'N', b"Mgoing down soon\0\0"), msg(b'S', b"TimeZone\0UTC\0"));
            peer.say(&[&opened(Some("9"))[..], &notice, &setting, &notice[..9]].concat());
            std::thread::sleep(Duration::from_millis(200));
            peer.say(&notice[9..]);
            let (_, texts) = peer.batch();
            peer.say(COMMITTED);
            peer.until_gone();
            texts
        });
        let mut place = place(port);
        place.tls = if tls { trusting(ROOT) } else { None };
        let mut connection = Connection::open(&place, soon()).unwrap();
        connection.begin(5000, &insert(), soon()).unwrap().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        connection.commit(soon()).unwrap();
        assert!(connection.at_rest());
        drop(connection);
        assert_eq!(heard.recv().unwrap(), ["commit"]);
    }
}

/// Too many rows: nothing is open, and nothing can be committed.
#[test]
fn a_transaction_that_gives_too_many_rows_does_not_stay_open() {
    let end = RETURNED.len() - 6;
    let answer = [&RETURNED[..end], &row_of_answer(Some("9")), &RETURNED[end..]].concat();
    let (mut connection, heard) = answering(vec![answer, ROLLED_BACK.to_vec()]);
    let opened = connection.begin(5000, &returning(0), soon()).unwrap().unwrap();
    assert!(opened.done[0].more);
    assert!(!connection.commit(soon()).unwrap_err().left);
    assert!(connection.at_rest());
    drop(connection);
    assert_eq!(heard.recv().unwrap()[1].1, ["rollback"]);
}

#[test]
fn a_server_says_how_a_transaction_ended() {
    let said = |value: Option<&str>| [row_of_answer(value), msg(b'Z', b"I")].concat();
    let denied = [error_of("ERROR", "42501", "permission denied"), msg(b'Z', b"I")].concat();
    let answers = [said(Some("committed")), said(Some("aborted")), said(Some("in progress")), said(None), denied];
    let (mut connection, heard) = answering(answers.to_vec());
    let mut ended = || connection.how_ended(12, soon());
    assert_eq!(ended().unwrap(), Ended::Done);
    assert_eq!(ended().unwrap(), Ended::Undone);
    assert_eq!(ended().unwrap(), Ended::Undone);
    assert_eq!(ended().unwrap(), Ended::Unknown);
    assert_eq!(ended().unwrap_err().code.as_deref(), Some("42501"));
    assert!(connection.at_rest());
    drop(connection);
    assert!(heard.recv().unwrap().iter().all(|(_, texts)| texts.len() == 1 && texts[0].contains("pg_xact_status('12'::xid8)")));
}

/// A write that gives rows, against a server that answers its first round trip
/// with `first` and its second with `second`.
fn held(rows_max: u32, first: Vec<u8>, second: Vec<u8>) -> (Result<Option<Vec<Done>>, Error>, Vec<String>, bool) {
    let (port, heard) = serve(move |mut peer| {
        peer.trusts();
        let mut texts = peer.batch().1;
        peer.say(&first);
        // the commit, or the rollback, comes after the rows
        let second_batch = peer.batch();
        texts.push("|".into());
        texts.extend(second_batch.1);
        peer.say(&second);
        peer.until_gone();
        texts
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let done = connection.transaction(false, 5000, &returning(rows_max), soon());
    let rest = connection.at_rest();
    drop(connection);
    (done, heard.recv().unwrap(), rest)
}

#[test]
fn a_write_that_gives_rows_commits_once_they_are_read() {
    let (done, texts, _) = held(10, RETURNED.to_vec(), COMMITTED.to_vec());
    let done = done.unwrap().unwrap();
    assert_eq!(done[0].columns, [Column { name: "id".into(), oid: 23, of: (24278, 1) }, Column { name: "v".into(), oid: 25, of: (24278, 2) }]);
    assert_eq!(done[0].rows, [vec![Some("2".into()), None]]);
    assert_eq!((done[0].count, done[0].more), (Some(1), false));
    assert_eq!(texts[texts.len() - 2..], ["|", "commit"]);
    assert_eq!(texts.iter().filter(|t| *t == "commit").count(), 1);
}

#[test]
fn a_command_that_says_no_count_has_none() {
    let mut first = messages(RETURNED);
    let tag = first.iter().rposition(|message| message[0] == b'C').unwrap();
    first[tag] = msg(b'C', b"CALL\0");
    let (done, ..) = held(10, first.concat(), COMMITTED.to_vec());
    let done = done.unwrap().unwrap();
    assert_eq!((done[0].rows.len(), done[0].count), (1, None));
}

/// What the server refuses is of a value once it has the values, and as long as
/// its session goes on. The code of a statement's text is then that of a value
/// too: a text search, a path in a document.
#[test]
fn nothing_is_of_a_value_before_the_server_has_it_nor_when_the_session_ends() {
    let all = messages(RETURNED);
    let described = all.iter().rposition(|message| message[0] == b'T').unwrap();
    let ended = |code| if kind_of(code, true) == Kind::Again { Kind::Again } else { Kind::Down };
    for code in ["42601", "22P02", "P0001", "XX000", "57014"] {
        for (answered, severity, goes_on, kind) in [
            // as it reads the statement, then once it has described it
            (described - 2, "ERROR", true, Kind::Down),
            (described + 1, "ERROR", true, kind_of(code, true)),
            (described + 1, "ERROR", false, ended(code)),
            (described + 1, "FATAL", false, ended(code)),
            (described + 1, "PANIC", false, ended(code)),
            // a statement of the runtime's own: the first one
            (0, "ERROR", true, Kind::Down),
        ] {
            let before = [all[..answered].concat(), error_of(severity, code, "refused")].concat();
            let (port, _heard) = serve(move |mut peer| {
                peer.trusts();
                peer.batch();
                peer.say(&before);
                if goes_on {
                    peer.say(&msg(b'Z', b"E"));
                    peer.batch();
                    peer.say(ROLLED_BACK);
                }
            });
            let mut connection = Connection::open(&place(port), soon()).unwrap();
            let error = connection.transaction(false, 5000, &returning(10), soon()).unwrap_err();
            assert_eq!((error.kind, error.code.as_deref()), (kind, Some(code)), "{severity} {answered} {error}");
            assert_eq!((error.unclear, error.left), (!goes_on, false), "{severity} {answered} {error}");
        }
    }
}

#[test]
fn a_write_that_gives_too_many_rows_is_rolled_back() {
    let (done, texts, _) = held(0, RETURNED.to_vec(), ROLLED_BACK.to_vec());
    let done = done.unwrap().unwrap();
    assert!(done[0].more && done[0].rows.is_empty());
    assert_eq!(texts[texts.len() - 2..], ["|", "rollback"]);
    assert!(!texts.contains(&"commit".to_string()));
}

#[test]
fn a_value_that_is_no_text_writes_nothing() {
    let mut first = RETURNED.to_vec();
    let at = first.windows(5).position(|w| w == b"\x00\x00\x00\x012").unwrap();
    first[at + 4] = 0xff;
    let (done, texts, _) = held(10, first, ROLLED_BACK.to_vec());
    let error = done.unwrap_err();
    assert!(error.why.contains("not UTF-8"), "{error}");
    assert_eq!((error.kind, error.left), (Kind::Fixed, false));
    assert_eq!(texts[texts.len() - 1], "rollback");
}

#[test]
fn a_statement_that_ends_the_transaction_is_not_passed_off_as_done() {
    let mut first = RETURNED.to_vec();
    *first.last_mut().unwrap() = b'I';
    let (port, _) = serve(move |mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(&first);
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = run(&mut connection, false, &returning(10), soon()).unwrap_err();
    assert!(error.why.contains("ended the transaction"), "{error}");
    assert!(error.left && !connection.at_rest());
}

#[test]
fn a_commit_that_rolls_back_is_an_error() {
    let (port, _) = serve(move |mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(WRITTEN);
        peer.batch();
        peer.say(ROLLED_BACK);
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = run(&mut connection, false, &insert(), soon()).unwrap_err();
    assert_eq!((error.kind, error.left), (Kind::Fixed, false), "{error}");
}

#[test]
fn a_read_gives_the_rows_it_may_and_says_that_there_are_more() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let batch = peer.batch();
        peer.say(READ);
        peer.until_gone();
        batch
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let done = run(&mut connection, true, &numbers(2), soon()).unwrap();
    assert_eq!(done[0].rows, [vec![Some("1".into())], vec![Some("2".into())]]);
    assert!(done[0].more && connection.at_rest());
    drop(connection);
    let (kinds, texts) = heard.recv().unwrap();
    assert_eq!((kinds.as_str(), texts[0].as_str()), ("PBEPBEPBEPBEPBEPDBEPBES", "begin read only"));
    // the query after which nothing makes it write
    assert_eq!(texts[4..], ["select where false", "select g from generate_series(1, 5) g", "commit"]);
}

#[test]
fn an_answer_of_more_bytes_than_allowed_is_refused_and_nothing_is_written() {
    // three rows of 7 bytes each
    let read = |bytes_max| {
        let (port, _heard) = serve(|mut peer| {
            peer.trusts();
            peer.batch();
            peer.say(READ);
            peer.until_gone();
        });
        let mut connection = Connection::open(&place(port), soon()).unwrap();
        connection.bytes_max = bytes_max;
        let done = run(&mut connection, true, &numbers(2), soon());
        (done, connection.at_rest())
    };
    let (done, rest) = read(21);
    assert!(done.is_ok() && rest);
    let (done, rest) = read(20);
    let error = done.unwrap_err();
    assert_eq!((error.kind, error.left, rest), (Kind::Fixed, false, false));
    assert_eq!(error.why, "the answer is more than 20 bytes: select fewer rows or columns; nothing is written");

    // a write that gives rows is never committed: the connection is closed
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(RETURNED);
        let mut after = Vec::new();
        let _ = peer.0.read_to_end(&mut after);
        after
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    connection.bytes_max = 3;
    let error = run(&mut connection, false, &returning(10), soon()).unwrap_err();
    assert_eq!((error.kind, error.left), (Kind::Fixed, false));
    let after = heard.recv().unwrap();
    assert!(!after.windows(6).any(|w| w == b"commit"), "{after:?}");
}

/// A row is refused for the length that it says, before it has come: one that
/// no message may have, too.
#[test]
fn a_row_that_is_too_long_is_not_waited_for() {
    let before = [&messages(RETURNED)[..13].concat()[..], b"D"].concat();
    for length in [1 << 20, LONGEST as u32, LONGEST as u32 + 1, u32::MAX] {
        let answer = [&before[..], &length.to_be_bytes(), b"some"].concat();
        let (port, _heard) = serve(move |mut peer| {
            peer.trusts();
            peer.batch();
            peer.say(&answer);
            peer.until_gone();
        });
        let mut connection = Connection::open(&place(port), soon()).unwrap();
        connection.bytes_max = 1000;
        let from = Instant::now();
        let error = run(&mut connection, false, &returning(10), soon()).unwrap_err();
        assert!(error.why.starts_with("the answer is more than 1000 bytes"), "{length}: {error}");
        assert_eq!((error.kind, error.left), (Kind::Fixed, false));
        assert!(from.elapsed() < Duration::from_secs(5) && !connection.at_rest());
    }
}

/// The table has changed since a statement was described: its values are those
/// of the former types, and nothing is written of them.
#[test]
fn a_statement_that_is_not_what_was_described_writes_nothing() {
    let answer = messages(RETURNED);
    let another = |at: usize, kind: u8, body: &[u8]| {
        let mut answer = answer.clone();
        answer[at] = msg(kind, body);
        answer
    };
    // the parameters, the columns, and that it gives rows
    let took = another(BEGUN + 1, b't', &[0, 1, 0, 0, 0, 25]);
    let mut gives = answer.clone();
    let columns = &mut gives[BEGUN + 2];
    let at = columns.windows(4).position(|w| w == [0, 0, 0, 23]).unwrap();
    columns[at + 3] = 20;
    let mut nothing = another(BEGUN + 2, b'n', b"");
    nothing.remove(BEGUN + 4);
    for (what, answer) in [("a parameter", took), ("a column", gives), ("no row", nothing)] {
        // it runs to its end, or the server refuses the value
        let refused = [answer[..BEGUN + 3].concat(), error_of("ERROR", "22P02", "no"), msg(b'Z', b"E")].concat();
        for (ends, answer) in [(true, answer.concat()), (false, refused)] {
            let (done, texts, rest) = held(10, answer, ROLLED_BACK.to_vec());
            assert!(matches!(done, Ok(None)), "{what}, {ends}: {done:?}");
            assert_eq!(texts[texts.len() - 2..], ["|", "rollback"], "{what}, {ends}");
            assert!(rest, "{what}, {ends}");
        }
        // as does what it was before the server says what it is
        let early = [answer_to(BEGUN), error_of("ERROR", "42P01", "no"), msg(b'Z', b"E")].concat();
        let (done, ..) = held(10, early, ROLLED_BACK.to_vec());
        assert_eq!(done.unwrap_err().code.as_deref(), Some("42P01"), "{what}");
    }
}

/// The first messages of the answer to a write that gives rows.
fn answer_to(n: usize) -> Vec<u8> {
    messages(RETURNED)[..n].concat()
}

#[test]
fn a_statement_is_described() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let batch = peer.batch();
        peer.say(DESCRIBED);
        let undone = peer.batch();
        peer.say(ROLLED_BACK);
        peer.until_gone();
        (batch, undone)
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let described = connection.describe("select id, v from rec_sqlcl.t where id = $1", soon()).unwrap();
    assert_eq!(described.parameters, [23]);
    assert_eq!(described.columns, [Column { name: "id".into(), oid: 23, of: (24278, 1) }, Column { name: "v".into(), oid: 25, of: (24278, 2) }]);
    assert!(connection.at_rest());
    drop(connection);
    let ((kinds, texts), (_, undone)) = heard.recv().unwrap();
    assert_eq!((kinds.as_str(), texts[0].as_str(), undone), ("PBEPBEPDS", "begin read only", vec!["rollback".to_string()]));
    // the server ends its wait before the time is over
    let limit: u64 = texts[1].strip_prefix("set local statement_timeout = ").unwrap().parse().unwrap();
    assert!((1..60_000).contains(&limit), "{limit}");
}

#[test]
fn a_refused_description_leaves_the_connection_in_use() {
    // what the server says of the statement, and its word at its limit
    for (code, kind) in [("42703", Kind::Down), ("57014", Kind::Down), ("55P03", Kind::Down)] {
        let (port, _) = serve(move |mut peer| {
            peer.trusts();
            peer.batch();
            // the two statements that open the transaction are done
            let opened = messages(DESCRIBED)[..6].concat();
            peer.say(&[opened, error_of("ERROR", code, "no"), msg(b'Z', b"E")].concat());
            peer.batch();
            peer.say(ROLLED_BACK);
            peer.batch();
            peer.say(DESCRIBED);
            peer.batch();
            peer.say(ROLLED_BACK);
            peer.until_gone();
        });
        let mut connection = Connection::open(&place(port), soon()).unwrap();
        let error = connection.describe("select nope", soon()).unwrap_err();
        assert_eq!(error.why, format!("Postgres {code}: no"));
        assert_eq!((error.kind, error.left), (kind, false));
        assert!(connection.describe("select 1", soon()).is_ok());
    }
}

/// An error in place of each message of the answers to a write: where it
/// comes, what is said of it, and whether the connection serves again.
#[test]
fn an_error_at_each_place_of_the_pipeline() {
    let (first, second) = (messages(WRITTEN), messages(COMMITTED));
    // before the last of each, which says that the server is ready
    let places = (0..first.len() - 1).map(|at| (false, at)).chain((0..second.len() - 1).map(|at| (true, at)));
    for (commits, at) in places {
        for (severity, code) in [("ERROR", "23505"), ("FATAL", "57P01"), ("ERROR", "08P01")] {
            let mut said: Vec<u8> = if commits { second[..at].concat() } else { first[..at].concat() };
            said.extend(error_of(severity, code, "no"));
            // inside the transaction, after `begin`
            let state = if !commits && at >= 3 { b'E' } else { b'I' };
            if severity == "ERROR" {
                said.extend(msg(b'Z', &[state]));
            }
            let rolls_back = severity == "ERROR" && state == b'E';
            let (port, heard) = serve(move |mut peer| {
                peer.trusts();
                peer.batch();
                if commits {
                    peer.say(WRITTEN);
                    peer.batch();
                }
                peer.say(&said);
                if severity == "FATAL" {
                    return Vec::new();
                }
                if !rolls_back {
                    peer.until_gone();
                    return Vec::new();
                }
                let texts = peer.batch().1;
                peer.say(ROLLED_BACK);
                peer.until_gone();
                texts
            });
            let mut connection = Connection::open(&place(port), soon()).unwrap();
            let error = run(&mut connection, false, &insert(), soon()).unwrap_err();
            assert_eq!(error.code.as_deref(), Some(code), "{commits} {at}: {error}");
            // nothing of the detail, which holds values
            assert_eq!(error.why, format!("Postgres {code}: no"));
            // once the commit has left, two of these do not say what became of it
            assert_eq!(error.left, commits && code != "23505", "{commits} {at} {code}");
            assert_eq!(connection.at_rest(), severity == "ERROR", "{commits} {at} {code}");
            drop(connection);
            let texts = heard.recv().unwrap();
            assert_eq!(texts, if rolls_back { vec!["rollback".to_string()] } else { vec![] }, "{commits} {at} {code}");
        }
    }
}

#[test]
fn an_error_of_a_read_has_left_nothing() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(&messages(READ)[..11].concat());
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = run(&mut connection, true, &numbers(5), soon()).unwrap_err();
    assert!(!error.left && error.why.contains("closed the connection"), "{error}");
}

/// The answers to a transaction cut at each of their bytes, then the server
/// gone.
#[test]
fn a_server_that_closes_at_each_byte_of_its_answer() {
    // (the statements, reads, the answer, that of the commit)
    for (works, reads, first, second) in [
        (insert(), false, WRITTEN, Some(COMMITTED)),
        (returning(10), false, RETURNED, Some(COMMITTED)),
        (numbers(2), true, READ, None),
    ] {
        // where the answer of the commit ends
        let done_from = second.map_or(0, |second| second.len() - READY.len());
        let firsts = (0..first.len()).map(|n| (n, None));
        let seconds = (0..second.map_or(0, <[u8]>::len)).map(|m| (first.len(), Some(m)));
        for (n, m) in firsts.chain(seconds) {
            let (port, _) = serve(move |mut peer| {
                peer.trusts();
                peer.batch();
                peer.say(&first[..n]);
                if let (Some(m), Some(second)) = (m, second) {
                    peer.batch();
                    peer.say(&second[..m]);
                }
            });
            let mut connection = Connection::open(&place(port), soon()).unwrap();
            let result = run(&mut connection, reads, &works, soon());
            // a read whose end is cut is made again
            let answered = m.is_some_and(|m| m >= done_from);
            match result {
                Ok(_) => assert!(answered, "{n} {m:?}"),
                Err(e) => {
                    assert!(!answered, "{n} {m:?}: {e}");
                    // nothing is written before the commit has left
                    assert_eq!((e.left, e.kind), (m.is_some(), Kind::Down), "{n} {m:?}: {e}");
                }
            }
            assert!(!connection.at_rest(), "{n} {m:?}");
        }
    }
}

/// Says `bytes` one at a time, slowly, until the client leaves.
fn drip(peer: &mut Peer, bytes: &[u8]) {
    for byte in bytes.iter().cycle() {
        if peer.0.write_all(&[*byte]).is_err() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_silent_or_slow_server_is_left_at_the_time_limit() {
    // in the login, in an answer, and in a long message of an answer
    for (logs_in, slow) in [(false, false), (false, true), (true, false), (true, true)] {
        let (port, _) = serve(move |mut peer| {
            peer.startup();
            if logs_in {
                peer.say(&welcome());
                peer.batch();
            }
            if slow {
                // a notice of a thousand bytes, which is allowed at any time
                let notice = msg(b'N', &[b'x'; 1000]);
                drip(&mut peer, &notice);
            }
            peer.until_gone();
        });
        let from = Instant::now();
        let error = match Connection::open(&place(port), within(700)) {
            Ok(mut connection) => {
                let error = run(&mut connection, false, &insert(), within(700)).unwrap_err();
                assert!(!error.left && !connection.at_rest());
                error
            }
            Err(error) => error,
        };
        assert!(error.why.ends_with("no answer in time"), "{error}");
        assert!(from.elapsed() < Duration::from_millis(1500), "{:?}", from.elapsed());
    }
}

#[test]
fn a_request_with_no_time_left_is_not_sent() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        peer.writes();
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = run(&mut connection, false, &insert(), Instant::now()).unwrap_err();
    assert!(!error.left && error.why.contains("no time left"), "{error}");
    assert!(connection.at_rest());
    assert!(run(&mut connection, false, &insert(), soon()).is_ok());
}

/// A statement of the runtime's own is run to its end: after an Execute that
/// stops at a count, Postgres would keep the timer of the session's limit.
#[test]
fn a_statement_is_asked_for_one_row_more_than_it_may_give() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let mut most = Vec::new();
        for answer in [WRITTEN, COMMITTED] {
            loop {
                let (kind, body) = peer.read();
                match kind {
                    b'E' => most.push(u32::from_be_bytes(body[body.len() - 4..].try_into().unwrap())),
                    b'S' => break,
                    _ => {}
                }
            }
            peer.say(answer);
        }
        peer.until_gone();
        most
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    run(&mut connection, false, &insert(), soon()).unwrap();
    drop(connection);
    // begin, the three settings, the statement, commit: 0 is no count
    assert_eq!(heard.recv().unwrap(), [0, 0, 0, 0, 11, 0]);
}

/// Dropped or not, a connection that is not used again is closed.
#[test]
fn a_connection_that_failed_is_closed_at_once() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    run(&mut connection, false, &insert(), within(200)).unwrap_err();
    assert!(heard.recv_timeout(Duration::from_secs(5)).is_ok(), "the server still waits");
    assert!(!connection.at_rest());
}

#[test]
fn a_connection_with_something_to_read_is_not_at_rest() {
    for ends in [false, true] {
        let (port, heard) = serve(move |mut peer| {
            peer.trusts();
            if !ends {
                peer.say(&error_of("FATAL", "57P01", "terminating connection"));
                return Some(peer);
            }
            None
        });
        let mut connection = Connection::open(&place(port), soon()).unwrap();
        let _peer = heard.recv().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert!(!connection.at_rest(), "{ends}");
    }
}

/// A server that answers the first statements while the last is still being
/// written stops reading until its answers are read.
fn answers_while_written_to(mut peer: Peer) {
    // `begin` and the settings, then the head of the long statement
    for _ in 0..BEGUN {
        peer.read();
    }
    let mut answer = messages(WRITTEN);
    // it takes one text
    answer[BEGUN + 1] = msg(b't', &[0, 1, 0, 0, 0, 25]);
    peer.say(&answer[..BEGUN].concat());
    peer.say(&msg(b'N', &vec![b'x'; 1 << 20]).repeat(24));
    peer.batch();
    peer.say(&answer[BEGUN..].concat());
    peer.batch();
    peer.say(COMMITTED);
    peer.until_gone();
}

fn big() -> [Work; 1] {
    let described = Described { parameters: vec![25], columns: vec![] };
    [Work { text: "insert into t values ($1)".into(), isolates: false, described, values: vec![Some("v".repeat(24 << 20))], rows_max: Some(1), least: 0 }]
}

#[test]
fn answers_are_read_while_a_long_request_is_written() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        answers_while_written_to(peer);
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    run(&mut connection, false, &big(), soon()).unwrap();
}

// TLS

/// The server's end of TLS with `pair`, after the request of it.
fn secured(socket: Box<dyn Both>, pair: (&str, &str)) -> Peer {
    let mut plain = Peer(socket);
    assert_eq!(plain.exact(8), [0, 0, 0, 8, 4, 210, 22, 47]);
    plain.say(b"S");
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certificates(pair.0), PrivateKeyDer::from_pem_slice(pair.1.as_bytes()).unwrap())
        .unwrap();
    Peer(Box::new(StreamOwned::new(ServerConnection::new(Arc::new(config)).unwrap(), plain.0)))
}

fn trusting(authority: &str) -> Option<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(certificates(authority));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap();
    Some(Arc::new(builder.with_root_certificates(roots).with_no_client_auth()))
}

#[test]
fn over_tls_a_password_in_clear_is_taken_and_a_transaction_goes_through() {
    let (port, heard) = serve(|peer| {
        let mut peer = secured(peer.0, SERVER);
        peer.startup();
        peer.say(&asks(3, b""));
        let password = peer.read();
        peer.say(&welcome());
        peer.writes();
        peer.until_gone();
        password
    });
    let mut place = place(port);
    place.tls = trusting(ROOT);
    let mut connection = Connection::open(&place, soon()).unwrap();
    assert!(run(&mut connection, false, &insert(), soon()).is_ok());
    assert!(connection.at_rest());
    drop(connection);
    assert_eq!(heard.recv().unwrap(), (b'p', format!("{PASSWORD}\0").into_bytes()));
}

#[test]
fn over_tls_answers_are_read_while_a_long_request_is_written() {
    let (port, _) = serve(|peer| {
        let mut peer = secured(peer.0, SERVER);
        peer.trusts();
        answers_while_written_to(peer);
    });
    let mut place = place(port);
    place.tls = trusting(ROOT);
    let mut connection = Connection::open(&place, soon()).unwrap();
    run(&mut connection, false, &big(), soon()).unwrap();
}

#[test]
fn a_certificate_that_does_not_hold_is_refused() {
    const ENDED: (&str, &str) = (include_str!("../../../../tests/tls/ended.pem"), include_str!("../../../../tests/tls/ended-key.pem"));
    for (address, pair, trusted, says) in [
        ("127.0.0.2", SERVER, ROOT, "for another name than the one called"),
        ("127.0.0.1", SERVER, ENDED.0, "signed by no authority"),
        ("127.0.0.1", ENDED, ENDED.0, "has ended"),
    ] {
        let listener = TcpListener::bind((address, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            let mut peer = secured(Box::new(socket), pair);
            peer.until_gone();
        });
        let mut place = place(port);
        place.host = address.into();
        place.tls = trusting(trusted);
        let error = refused_to_open(&place);
        assert!(error.why.starts_with(&format!("Postgres at {address}:{port}: its certificate ")), "{error}");
        assert!(error.why.contains(says), "{error}");
        assert_eq!(error.kind, Kind::Down);
    }
}

#[test]
fn a_server_without_tls_is_not_spoken_to_in_clear() {
    for (answer, says) in [(b'N', "speaks no TLS: give it a certificate, or write TLS = false"), (b'E', "where the protocol allows none")] {
        let (port, heard) = serve(move |mut peer| {
            peer.exact(8);
            peer.say(&[answer]);
            let mut after = Vec::new();
            let _ = peer.0.read_to_end(&mut after);
            after
        });
        let mut place = place(port);
        place.tls = trusting(ROOT);
        let error = refused_to_open(&place);
        assert!(error.why.contains(says), "{error}");
        assert_eq!(heard.recv().unwrap(), Vec::<u8>::new(), "nothing goes in clear");
    }
}

#[test]
fn a_silent_or_slow_handshake_is_left_at_the_time_limit() {
    for slow in [false, true] {
        let (port, _) = serve(move |mut peer| {
            peer.exact(8);
            peer.say(b"S");
            if slow {
                // the head of a long record of the handshake, then its bytes
                peer.say(&[22, 3, 3, 0x40, 0]);
                drip(&mut peer, &[0]);
            }
            peer.until_gone();
        });
        let mut place = place(port);
        place.tls = trusting(ROOT);
        let from = Instant::now();
        let error = match Connection::open(&place, within(700)) {
            Ok(_) => panic!("it connected"),
            Err(error) => error,
        };
        assert!(error.why.ends_with("no answer in time"), "{error}");
        assert!(from.elapsed() < Duration::from_millis(1500), "{:?}", from.elapsed());
    }
}

// what a server says that it should not

/// A connection on which `answer` is what the server says, all that it will,
/// and what it is sent, once the connection is gone.
fn heard(answer: &[u8]) -> (Connection, std::thread::JoinHandle<Vec<u8>>) {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let sent = std::thread::spawn(move || {
        let mut sent = Vec::new();
        let _ = peer.read_to_end(&mut sent);
        sent
    });
    let wire = Wire::given(TcpStream::from(OwnedFd::from(socket)), answer.to_vec(), soon());
    (Connection { wire, at: "test:5432".into(), server: String::new(), broken: false, open: false, bytes_max: 1 << 20 }, sent)
}

fn hearing(answer: &[u8]) -> Connection {
    heard(answer).0
}

#[test]
fn a_length_is_not_taken_at_its_word() {
    for (length, says) in [
        (LONGEST as u32, "closed the connection"),
        (LONGEST as u32 + 1, "none of the protocol's"),
        (u32::MAX, "none of the protocol's"),
        (3, "none of the protocol's"),
        (0, "none of the protocol's"),
    ] {
        let answer = [&b"1"[..], &4u32.to_be_bytes(), b"D", &length.to_be_bytes(), b"some"].concat();
        let mut connection = hearing(&answer);
        let error = connection.describe("select 1", soon()).unwrap_err();
        assert!(error.why.contains(says) || error.why.contains("allows none"), "{length}: {error}");
        let mut connection = hearing(&[&b"D"[..], &length.to_be_bytes(), b"some"].concat());
        let error = connection.transaction(true, 0, &[], soon()).unwrap_err();
        assert!(error.why.contains(says), "{length}: {error}");
        assert!(connection.wire.held() < 1 << 16, "{length}: {}", connection.wire.held());
    }
}

#[test]
fn more_rows_than_asked_for_end_the_connection() {
    let mut answer = messages(READ);
    let row = answer.iter().position(|m| m[0] == b'D' && m.ends_with(b"1")).unwrap();
    let another = answer[row].clone();
    answer.insert(row, another.clone());
    answer.insert(row, another);
    let mut connection = hearing(&answer.concat());
    let error = run(&mut connection, true, &numbers(2), soon()).unwrap_err();
    assert!(error.why.contains("allows none"), "{error}");
    assert!(connection.broken);
}

/// Rows that nobody reads are passed over, whatever they hold.
#[test]
fn rows_that_are_not_asked_for_are_not_kept() {
    let mut answer = messages(READ);
    let row = answer.iter().position(|m| m[0] == b'D').unwrap();
    // longer than a message that is read may be, and no text
    answer.insert(row, msg(b'D', &vec![0xff; LONGEST]));
    let last = answer.iter().position(|m| m[0] == b's').unwrap();
    answer[last] = msg(b'C', b"SELECT 4\0");
    let [one] = numbers(0);
    let unread = [Work { rows_max: None, ..one }];
    let mut connection = hearing(&answer.concat());
    let done = run(&mut connection, true, &unread, soon()).unwrap();
    assert_eq!((done[0].rows.len(), done[0].count, done[0].more), (0, Some(4), false));
    assert!(!connection.broken && connection.wire.held() <= 1 << 16, "{}", connection.wire.held());
    // one that says less than its own length is no message
    answer[row] = [&b"D"[..], &3u32.to_be_bytes()].concat();
    let mut connection = hearing(&answer.concat());
    let error = run(&mut connection, true, &unread, soon()).unwrap_err();
    assert!(error.why.contains("none of the protocol's") && connection.broken, "{error}");
}

#[test]
fn a_copy_is_refused() {
    for kind in [b'G', b'H'] {
        let answer = [messages(WRITTEN)[..13].concat(), msg(kind, &[0, 0, 0])].concat();
        let error = run(&mut hearing(&answer), false, &insert(), soon()).unwrap_err();
        assert!(error.why.contains("cannot COPY"), "{error}");
        assert_eq!((error.kind, error.left), (Kind::Fixed, false));
    }
}

/// A small generator of the same numbers each run.
struct Drawn(u64);

impl Drawn {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n.max(1) as u64) as usize
    }

    fn change(&mut self, answer: &[u8]) -> Vec<u8> {
        let mut bytes = answer.to_vec();
        for _ in 0..1 + self.below(3) {
            let mut all: Vec<Vec<u8>> = Vec::new();
            let mut rest = &bytes[..];
            while rest.len() >= 5 {
                let length = (u32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize).saturating_add(1).clamp(5, rest.len());
                all.push(rest[..length].to_vec());
                rest = &rest[length..];
            }
            let (one, other) = (self.below(all.len()), self.below(all.len()));
            let at = self.below(bytes.len());
            match self.below(8) {
                0 => bytes.truncate(at),
                1 if !bytes.is_empty() => bytes[at] ^= 1 << self.below(8),
                2 if !bytes.is_empty() => bytes[at] = self.below(256) as u8,
                3 => {
                    let word = [0, 1, 3, 4, 5, 255, 0xffff, LONGEST as u32, u32::MAX][self.below(9)];
                    let end = (at + 4).min(bytes.len());
                    bytes.splice(at..end, word.to_be_bytes());
                }
                4 if !all.is_empty() => {
                    all.remove(one);
                    bytes = all.concat();
                }
                5 if !all.is_empty() => {
                    let message = all[one].clone();
                    all.insert(other, message);
                    bytes = all.concat();
                }
                6 if !all.is_empty() => {
                    // another body, its length said as it is
                    let kind = all[one][0];
                    let body: Vec<u8> = (0..self.below(40)).map(|_| [0, 1, 255, b'C', b'S'][self.below(5)]).collect();
                    all[one] = msg(kind, &body);
                    bytes = all.concat();
                }
                _ => {
                    let noise: Vec<u8> = (0..self.below(9)).map(|_| self.below(256) as u8).collect();
                    bytes.splice(at..at, noise);
                }
            }
        }
        bytes
    }
}

#[test]
fn drawn_cuts_and_changes_of_recorded_answers() {
    let mut drawn = Drawn(0x5eed_5eed_5eed_5eed);
    let login = [asks(10, b"SCRAM-SHA-256\0\0"), asks(11, b"r=x,s=eA==,i=4096"), welcome()].concat();
    let trust = welcome();
    let refused = [TWICE, ROLLED_BACK].concat();
    let described = [DESCRIBED, ROLLED_BACK].concat();
    let (written, returned) = ([WRITTEN, COMMITTED].concat(), [RETURNED, COMMITTED].concat());
    let (mut through, mut failed) = (0, 0);
    for turn in 0..20_000 {
        let which = turn % 7;
        let answer: &[u8] = match which {
            0 => &written,
            1 => &returned,
            2 => READ,
            3 => &refused,
            4 => &described,
            5 => &login,
            _ => &trust,
        };
        let answer = drawn.change(answer);
        let (mut connection, sent) = heard(&answer);
        let result = match which {
            0 | 1 | 3 => {
                let work = if which == 1 { returning(3) } else { insert() };
                let result = connection.transaction(false, 0, &work, soon());
                assert!(connection.wire.held() < 1 << 20, "{turn}");
                drop(connection);
                // nothing of a write is said to be done without its commit, nor
                // not done once it has left, but on the server's word
                let asked = sent.join().unwrap().windows(7).any(|w| w == b"commit\0");
                match &result {
                    Ok(Some(done)) => assert!(done[0].more || asked && answer.windows(7).any(|w| w == b"COMMIT\0"), "{turn}"),
                    Ok(None) => assert!(!asked, "{turn}"),
                    Err(e) => assert!(e.left || !asked || e.code.is_some() || e.kind == Kind::Fixed, "{turn}: {e}"),
                }
                through += usize::from(result.is_ok());
                failed += usize::from(result.is_err());
                if let Err(error) = result {
                    assert!(error.why.chars().count() <= 300 && !error.why.chars().any(char::is_control), "{turn}: {error:?}");
                }
                continue;
            }
            2 => connection.transaction(true, 0, &numbers(2), soon()).map(drop),
            4 => connection.describe("select 1", soon()).map(drop),
            _ => connection.log_in(&place(1)),
        };
        match result {
            Ok(()) => through += 1,
            Err(error) => {
                failed += 1;
                assert!(error.why.chars().count() <= 300 && !error.why.chars().any(char::is_control), "{turn}: {error:?}");
            }
        }
        assert!(connection.wire.held() < 1 << 20, "{turn}");
    }
    assert!(through > 500 && failed > 10_000, "{through} {failed}");
}

#[test]
fn every_code_has_its_meaning() {
    for (codes, kind) in [
        (&["40001", "40P01", "55P03", "57014", "57P05", "25P03", "25P04"][..], Kind::Again),
        (
            &["08000", "08006", "08P01", "53100", "53300", "57P01", "57P02", "57P03", "57P04", "58000", "58030", "28000", "28P01", "3D000", "25006", "42501", "42P01", "42703", "0A000", "55000", "XX001", "XX002", "3F000", "HV00N", "25001", "2D000", "2200H"],
            Kind::Down,
        ),
        (&["22001", "22P02", "22021", "23502", "23505", "23503", "P0001", "P0002", "XX000", "57000", "25P02", "40000", "42601", "54000", ""], Kind::Fixed),
    ] {
        for code in codes {
            assert_eq!(kind_of(code, true), kind, "{code}");
            assert_eq!(kind_of(code, false), Kind::Down, "{code}, before the server has a value");
        }
    }
    // one code, and two things that it says
    for (code, raised_by, kind, unclear) in [
        ("54000", "index_form_tuple_context", Kind::Fixed, false),
        ("54000", "GetNewTransactionId", Kind::Down, false),
        ("54000", "GetNewMultiXactId", Kind::Down, false),
        ("55000", "ExecOpenScanRelation", Kind::Down, false),
        ("55000", "exec_stmt_raise", Kind::Fixed, false),
        ("23514", "ExecConstraints", Kind::Fixed, false),
        ("23514", "ExecFindPartition", Kind::Fixed, true),
    ] {
        let fields = format!("SERROR\0VERROR\0C{code}\0Mno\0Fa.c\0L154\0R{raised_by}\0\0");
        let error = Said { read: true, ..Said::of(fields.as_bytes()) }.error(false);
        assert_eq!((error.kind, error.unclear), (kind, unclear), "{code} by {raised_by}");
    }
}

#[test]
fn an_error_is_short_and_has_no_control_characters() {
    let long = format!("a\nb\x1b[31m{}", "é".repeat(400));
    let error = login_refused(error_of("FATAL", "P0001", &long));
    assert!(error.why.starts_with("Postgres P0001: a b [31méé"), "{error}");
    assert_eq!(error.why.chars().count(), 300);
    assert_eq!(error.to_string(), error.why);
}
