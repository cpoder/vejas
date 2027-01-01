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
const DESCRIBED: &[u8] = b"1\x00\x00\x00\x04t\x00\x00\x00\x0a\x00\x01\x00\x00\x00\x17T\x00\x00\x00/\x00\x02id\x00\x00\x00@7\x00\x01\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x00v\x00\x00\x00@7\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x00Z\x00\x00\x00\x05I";
const WRITTEN: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04D\x00\x00\x00\x0c\x00\x01\x00\x00\x00\x025sC\x00\x00\x00\x0dSELECT 1\x001\x00\x00\x00\x042\x00\x00\x00\x04n\x00\x00\x00\x04C\x00\x00\x00\x0fINSERT 0 1\x001\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0bCOMMIT\x00Z\x00\x00\x00\x05I";
const RETURNED: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04D\x00\x00\x00\x0c\x00\x01\x00\x00\x00\x025sC\x00\x00\x00\x0dSELECT 1\x001\x00\x00\x00\x042\x00\x00\x00\x04T\x00\x00\x00/\x00\x02id\x00\x00\x00@7\x00\x01\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x00v\x00\x00\x00@7\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x00D\x00\x00\x00\x0f\x00\x02\x00\x00\x00\x012\xff\xff\xff\xffC\x00\x00\x00\x0fINSERT 0 1\x00Z\x00\x00\x00\x05T";
const COMMITTED: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0bCOMMIT\x00Z\x00\x00\x00\x05I";
const TWICE: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04D\x00\x00\x00\x0c\x00\x01\x00\x00\x00\x025sC\x00\x00\x00\x0dSELECT 1\x001\x00\x00\x00\x042\x00\x00\x00\x04n\x00\x00\x00\x04E\x00\x00\x00\xabSERROR\x00VERROR\x00C23505\x00Mduplicate key value violates unique constraint \x22t_pkey\x22\x00DKey (id)=(1) already exists.\x00srec_sqlcl\x00tt\x00nt_pkey\x00Fnbtinsert.c\x00L666\x00R_bt_check_unique\x00\x00Z\x00\x00\x00\x05E";
const ROLLED_BACK: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0dROLLBACK\x00Z\x00\x00\x00\x05I";
const READ: &[u8] = b"1\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0aBEGIN\x001\x00\x00\x00\x042\x00\x00\x00\x04D\x00\x00\x00\x0c\x00\x01\x00\x00\x00\x025sC\x00\x00\x00\x0dSELECT 1\x001\x00\x00\x00\x042\x00\x00\x00\x04T\x00\x00\x00\x1a\x00\x01g\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x17\x00\x04\xff\xff\xff\xff\x00\x00D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x011D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x012D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x013s\x00\x00\x00\x041\x00\x00\x00\x042\x00\x00\x00\x04C\x00\x00\x00\x0bCOMMIT\x00Z\x00\x00\x00\x05I";

const READY: &[u8] = b"Z\x00\x00\x00\x05I";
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

fn work(text: &str, gives_rows: bool, rows_max: u32) -> Work {
    Work { text: text.into(), parameters: vec![], values: vec![], gives_rows, rows_max }
}

fn insert() -> [Work; 1] {
    [work("insert into rec_sqlcl.t values (1, 'a')", false, 10)]
}

fn returning(rows_max: u32) -> [Work; 1] {
    [work("insert into rec_sqlcl.t values (2, null) returning id, v", true, rows_max)]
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
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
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
fn a_write_takes_one_round_trip() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let batch = peer.batch();
        peer.say(WRITTEN);
        batch
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let done = connection.transaction(false, 5000, &insert(), soon()).unwrap();
    assert_eq!(done, [Done { columns: vec![], rows: vec![], count: 1, more: false }]);
    let (kinds, texts) = heard.recv().unwrap();
    assert_eq!(kinds, "PBEPBEPBDEPBES");
    assert_eq!(texts[0], "begin");
    assert_eq!(texts[1], "select set_config('statement_timeout', $1, true), set_config('extra_float_digits', '1', true)");
    assert_eq!(texts[3], "commit");
}

/// A write that gives rows, against a server that answers its first round trip
/// with `first` and its second with `second`.
fn held(rows_max: u32, first: Vec<u8>, second: Vec<u8>) -> (Result<Vec<Done>, Error>, Vec<String>, bool) {
    let (port, heard) = serve(move |mut peer| {
        peer.trusts();
        let mut texts = peer.batch().1;
        peer.say(&first);
        // the commit, or the rollback, comes after the rows
        let second_batch = peer.batch();
        texts.push("|".into());
        texts.extend(second_batch.1);
        peer.say(&second);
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
    let done = done.unwrap();
    assert_eq!(done[0].columns, [Column { name: "id".into(), oid: 23 }, Column { name: "v".into(), oid: 25 }]);
    assert_eq!(done[0].rows, [vec![Some("2".into()), None]]);
    assert_eq!((done[0].count, done[0].more), (1, false));
    assert_eq!(texts[texts.len() - 2..], ["|", "commit"]);
    assert_eq!(texts.iter().filter(|t| *t == "commit").count(), 1);
}

#[test]
fn a_write_that_gives_too_many_rows_is_rolled_back() {
    let (done, texts, _) = held(0, RETURNED.to_vec(), ROLLED_BACK.to_vec());
    let done = done.unwrap();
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
    let error = connection.transaction(false, 5000, &returning(10), soon()).unwrap_err();
    assert!(error.why.contains("ended the transaction"), "{error}");
    assert!(error.left && !connection.at_rest());
}

#[test]
fn a_commit_that_rolls_back_is_an_error() {
    let mut answer = messages(WRITTEN);
    let at = answer.len() - 2;
    answer[at] = msg(b'C', b"ROLLBACK\0");
    let (port, _) = serve(move |mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(&answer.concat());
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = connection.transaction(false, 5000, &insert(), soon()).unwrap_err();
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
    let work = [work("select g from generate_series(1, 5) g", true, 2)];
    let done = connection.transaction(true, 5000, &work, soon()).unwrap();
    assert_eq!(done[0].rows, [vec![Some("1".into())], vec![Some("2".into())]]);
    assert!(done[0].more && connection.at_rest());
    drop(connection);
    let (kinds, texts) = heard.recv().unwrap();
    assert_eq!((kinds.as_str(), texts[0].as_str()), ("PBEPBEPBDEPBES", "begin read only"));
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
        let work = [work("select g from generate_series(1, 5) g", true, 2)];
        let done = connection.transaction(true, 5000, &work, soon());
        (done, connection.at_rest())
    };
    let (done, rest) = read(21);
    assert!(done.is_ok() && rest);
    let (done, rest) = read(20);
    let error = done.unwrap_err();
    assert_eq!((error.kind, error.left, rest), (Kind::Fixed, false, true));
    assert_eq!(error.why, "the answer is more than 20 bytes: select fewer rows or columns; nothing is written");

    // a write that gives rows is rolled back
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(RETURNED);
        let second = peer.batch().1;
        peer.say(ROLLED_BACK);
        second
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    connection.bytes_max = 3;
    let error = connection.transaction(false, 5000, &returning(10), soon()).unwrap_err();
    assert_eq!((error.kind, error.left), (Kind::Fixed, false));
    assert_eq!(heard.recv().unwrap(), ["rollback"]);
}

#[test]
fn a_statement_is_described() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let batch = peer.batch();
        peer.say(DESCRIBED);
        peer.until_gone();
        batch
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let described = connection.describe("select id, v from rec_sqlcl.t where id = $1", soon()).unwrap();
    assert_eq!(described.parameters, [23]);
    assert_eq!(described.columns, [Column { name: "id".into(), oid: 23 }, Column { name: "v".into(), oid: 25 }]);
    assert!(connection.at_rest());
    drop(connection);
    assert_eq!(heard.recv().unwrap().0, "PDS");
}

#[test]
fn a_refused_description_leaves_the_connection_in_use() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(&[error_of("ERROR", "42703", "column \"nope\" does not exist"), READY.to_vec()].concat());
        peer.batch();
        peer.say(DESCRIBED);
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = connection.describe("select nope", soon()).unwrap_err();
    assert_eq!(error.why, "Postgres 42703: column \"nope\" does not exist");
    assert_eq!((error.kind, error.left), (Kind::Down, false));
    assert!(connection.describe("select 1", soon()).is_ok());
}

/// An error in place of each message of the answer to a write: where it comes,
/// what is said of it, and whether the connection serves again.
#[test]
fn an_error_at_each_place_of_the_pipeline() {
    let answer = messages(WRITTEN);
    let commit = answer.len() - 2;
    // its ParseComplete and BindComplete
    let awaits_commit = commit - 2;
    for at in 0..=commit {
        for (severity, code) in [("ERROR", "23505"), ("FATAL", "57P01"), ("ERROR", "08P01")] {
            let mut said: Vec<u8> = answer[..at].concat();
            said.extend(error_of(severity, code, "no"));
            // inside the transaction, after `begin`
            let state = if at >= 3 && at < awaits_commit { b'E' } else { b'I' };
            if severity == "ERROR" {
                said.extend(msg(b'Z', &[state]));
            }
            let rolls_back = severity == "ERROR" && state == b'E';
            let (port, heard) = serve(move |mut peer| {
                peer.trusts();
                peer.batch();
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
            let error = connection.transaction(false, 5000, &insert(), soon()).unwrap_err();
            assert_eq!(error.code.as_deref(), Some(code), "{at}: {error}");
            // nothing of the detail, which holds values
            assert_eq!(error.why, format!("Postgres {code}: no"));
            let unsure = code == "08P01" || (code == "57P01" && at >= awaits_commit);
            assert_eq!(error.left, unsure, "{at} {code}");
            assert_eq!(connection.at_rest(), severity == "ERROR", "{at} {code}");
            drop(connection);
            let texts = heard.recv().unwrap();
            assert_eq!(texts, if rolls_back { vec!["rollback".to_string()] } else { vec![] }, "{at} {code}");
        }
    }
}

#[test]
fn an_error_of_a_read_has_left_nothing() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        peer.batch();
        peer.say(&messages(READ)[..8].concat());
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = connection.transaction(true, 5000, &[work("select 1", true, 5)], soon()).unwrap_err();
    assert!(!error.left && error.why.contains("closed the connection"), "{error}");
}

/// The answer to a transaction cut at each of its bytes, then the server gone.
#[test]
fn a_server_that_closes_at_each_byte_of_its_answer() {
    // (the rows it may give, reads, its first answer, its second)
    for (works, reads, first, second) in [
        (insert(), false, WRITTEN, None),
        (returning(10), false, RETURNED, Some(COMMITTED)),
        ([work("select 1", true, 2)], true, READ, None),
    ] {
        let last = second.unwrap_or(first);
        // where the answer of the commit ends, or of the last statement
        let done_from = last.len() - READY.len();
        let cuts = match second {
            Some(second) => (0..first.len()).map(|n| (n, None)).chain((0..second.len()).map(|n| (first.len(), Some(n)))).collect::<Vec<_>>(),
            None => (0..first.len()).map(|n| (n, None)).collect(),
        };
        for (n, m) in cuts {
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
            let work = Work { text: works[0].text.clone(), parameters: vec![], values: vec![], ..works[0] };
            let result = connection.transaction(reads, 5000, &[work], soon());
            let answered = if second.is_some() { m.is_some_and(|m| m >= done_from) } else { n >= done_from };
            match result {
                Ok(_) => assert!(answered, "{n} {m:?}"),
                Err(e) => {
                    assert!(!answered, "{n} {m:?}: {e}");
                    // what would commit has left: with the statements of a
                    // write that gives no rows, else with the second trip
                    let left = !reads && (second.is_none() || m.is_some());
                    assert_eq!((e.left, e.kind), (left, Kind::Down), "{n} {m:?}: {e}");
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
                let error = connection.transaction(false, 5000, &insert(), within(700)).unwrap_err();
                assert!(error.left && !connection.at_rest());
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
        peer.batch();
        peer.say(WRITTEN);
        peer.until_gone();
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    let error = connection.transaction(false, 5000, &insert(), Instant::now()).unwrap_err();
    assert!(!error.left && error.why.contains("no time left"), "{error}");
    assert!(connection.at_rest());
    assert!(connection.transaction(false, 5000, &insert(), soon()).is_ok());
}

/// A statement of the runtime's own is run to its end, which an Execute that
/// asks for just its one row would not do: Postgres would keep its timer.
#[test]
fn the_runtimes_own_statements_are_asked_for_more_rows_than_they_give() {
    let (port, heard) = serve(|mut peer| {
        peer.trusts();
        let mut most = Vec::new();
        loop {
            let (kind, body) = peer.read();
            match kind {
                b'E' => most.push(u32::from_be_bytes(body[body.len() - 4..].try_into().unwrap())),
                b'S' => break,
                _ => {}
            }
        }
        peer.say(WRITTEN);
        peer.until_gone();
        most
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    connection.transaction(false, 5000, &insert(), soon()).unwrap();
    drop(connection);
    // begin, the time limit, the statement, commit
    assert_eq!(heard.recv().unwrap(), [2, 2, 11, 2]);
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
    connection.transaction(false, 5000, &insert(), within(200)).unwrap_err();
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
    for _ in 0..6 {
        peer.read();
    }
    let answer = messages(WRITTEN);
    peer.say(&answer[..6].concat());
    peer.say(&msg(b'N', &vec![b'x'; 1 << 20]).repeat(24));
    peer.batch();
    peer.say(&answer[6..].concat());
    peer.until_gone();
}

fn big() -> [Work; 1] {
    let value = Some("v".repeat(24 << 20));
    [Work { text: "insert into t values ($1)".into(), parameters: vec![25], values: vec![value], gives_rows: false, rows_max: 1 }]
}

#[test]
fn answers_are_read_while_a_long_request_is_written() {
    let (port, _) = serve(|mut peer| {
        peer.trusts();
        answers_while_written_to(peer);
    });
    let mut connection = Connection::open(&place(port), soon()).unwrap();
    connection.transaction(false, 5000, &big(), soon()).unwrap();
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
        peer.batch();
        peer.say(WRITTEN);
        peer.until_gone();
        password
    });
    let mut place = place(port);
    place.tls = trusting(ROOT);
    let mut connection = Connection::open(&place, soon()).unwrap();
    assert!(connection.transaction(false, 5000, &insert(), soon()).is_ok());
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
    connection.transaction(false, 5000, &big(), soon()).unwrap();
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

/// A socket whose other end has said all that it will, and takes what comes.
/// A socket whose other end has said all it will, and takes what comes. A
/// pair of its own for each use, as a connection that fails closes it.
fn ended() -> TcpStream {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    std::thread::spawn(move || while peer.read(&mut [0; 4096]).is_ok_and(|n| n > 0) {});
    TcpStream::from(OwnedFd::from(socket))
}

/// A connection on which `answer` is what the server says.
fn hearing(answer: &[u8]) -> Connection {
    let wire = Wire::given(ended(), answer.to_vec(), soon());
    Connection { wire, at: "test:5432".into(), server: String::new(), broken: false, bytes_max: 1 << 20 }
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
    let error = connection.transaction(true, 0, &[work("select 1", true, 2)], soon()).unwrap_err();
    assert!(error.why.contains("allows none"), "{error}");
    assert!(connection.broken);
}

#[test]
fn a_copy_is_refused() {
    for kind in [b'G', b'H'] {
        let answer = [messages(WRITTEN)[..7].concat(), msg(b'1', b""), msg(b'2', b""), msg(b'n', b""), msg(kind, &[0, 0, 0])].concat();
            let error = hearing(&answer).transaction(false, 0, &insert(), soon()).unwrap_err();
        assert!(error.why.contains("cannot COPY"), "{error}");
        assert_eq!((error.kind, error.left), (Kind::Fixed, true));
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
    let refused = [messages(TWICE).concat(), ROLLED_BACK.to_vec()].concat();
    let held = [RETURNED, COMMITTED].concat();
    let (mut through, mut failed) = (0, 0);
    let from = Instant::now();
    for turn in 0..20_000 {
        let which = turn % 7;
        let answer: &[u8] = match which {
            0 => WRITTEN,
            1 => &held,
            2 => READ,
            3 => &refused,
            4 => DESCRIBED,
            5 => &login,
            _ => &trust,
        };
        let answer = drawn.change(answer);
        let mut connection = hearing(&answer);
        let result = match which {
            0 | 3 => {
                let result = connection.transaction(false, 0, &insert(), soon());
                // nothing of a write is said to be done without its commit,
                // nor not done without the server's word
                match &result {
                    Ok(_) => assert!(answer.windows(7).any(|w| w == b"COMMIT\0"), "{turn}"),
                    Err(e) => assert!(e.left || e.code.is_some() || e.kind == Kind::Fixed, "{turn}: {e}"),
                }
                result.map(drop)
            }
            1 => {
                let result = connection.transaction(false, 0, &returning(3), soon());
                if let Ok(done) = &result {
                    assert!(done[0].more || answer.windows(7).any(|w| w == b"COMMIT\0"), "{turn}");
                }
                result.map(drop)
            }
            2 => connection.transaction(true, 0, &[work("select 1", true, 2)], soon()).map(drop),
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
    assert!(from.elapsed() < Duration::from_secs(120));
}

#[test]
fn every_code_has_its_meaning() {
    for (codes, kind) in [
        (&["40001", "40P01", "55P03", "57014", "57P05", "25P03", "25P04"][..], Kind::Again),
        (
            &["08000", "08006", "08P01", "53100", "53300", "57P01", "57P02", "57P03", "57P04", "28000", "28P01", "3D000", "25006", "42501", "42P01", "42703", "42601", "0A000"],
            Kind::Down,
        ),
        (&["22001", "22P02", "22021", "23502", "23505", "23503", "P0001", "P0002", "XX000", "57000", "25P02", "40000", "54000", ""], Kind::Fixed),
    ] {
        for code in codes {
            assert_eq!(kind_of(code), kind, "{code}");
        }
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
