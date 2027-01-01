//! The sink against a server of this file, which does with each message what
//! the message says: its second value.

use std::collections::HashMap;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::json;

use super::super::rpc::tests::{columns_message, exact, message, row_message, tag_of, until_gone};
use super::*;

const WRITE: &str = "insert into t values ({id}, {does?})";

/// What the database holds, and what was asked of it.
#[derive(Default)]
struct Base {
    /// The first value of each statement that was committed.
    written: Vec<String>,
    /// That of each statement of each transaction, and how it ended.
    tried: Vec<(Vec<String>, &'static str)>,
    /// The statements that were described by themselves.
    described: Vec<String>,
    /// The type of each parameter, for the statements that hold this text:
    /// texts for the others.
    takes: HashMap<&'static str, Vec<u32>>,
    /// The values of the last statement that was run.
    last: Vec<Option<Vec<u8>>>,
    /// The most rows that it was asked for.
    asked: u32,
    /// Every message passes from now on, whatever it says.
    healed: bool,
    opened: usize,
}

#[derive(Clone)]
struct Stand {
    base: Arc<Mutex<Base>>,
    port: u16,
}

/// One message of the client.
struct Said(u8, Vec<u8>);

fn said(socket: &mut TcpStream) -> Option<Said> {
    let head = exact(socket, 5)?;
    let length = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
    Some(Said(head[0], exact(socket, length - 4)?))
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The values of a Bind, after the names of its portal and its statement and
/// no format.
fn values(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    let count = u16::from_be_bytes([body[4], body[5]]);
    let mut at = 6;
    let mut take = |n: usize| {
        at += n;
        &body[at - n..at]
    };
    let mut each = || {
        let length = i32::from_be_bytes(take(4).try_into().unwrap());
        (length >= 0).then(|| take(length as usize).to_vec())
    };
    (0..count).map(|_| each()).collect()
}

fn refusal(out: &mut Vec<u8>, code: &str) {
    message(out, b'E', format!("SERROR\0VERROR\0C{code}\0Mrefused by the test\0\0").as_bytes());
}

impl Base {
    fn describes(&self, out: &mut Vec<u8>, text: &str) {
        let count = (1..20).take_while(|n| text.contains(&format!("${n}"))).count();
        let takes = self.takes.iter().find(|(part, _)| text.contains(**part)).map_or(vec![25; count], |(_, types)| types.clone());
        let mut types = (count as u16).to_be_bytes().to_vec();
        takes.iter().for_each(|oid| types.extend_from_slice(&oid.to_be_bytes()));
        message(out, b't', &types);
        columns_message(out, if text.contains("returning") { &[("n", 23), ("n", 23)] } else { &[] });
    }
}

/// A session: its statements are run as they come, and its answers are sent at
/// each Sync. Its state is that of ReadyForQuery, `i` for an error outside of a
/// transaction.
fn serve(base: &Mutex<Base>, socket: &mut TcpStream) {
    let Some(head) = exact(socket, 4) else { return };
    let _ = exact(socket, u32::from_be_bytes(head.try_into().unwrap()) as usize - 4);
    let mut out = Vec::new();
    message(&mut out, b'R', &[0; 4]);
    message(&mut out, b'S', b"server_version\x0017.11\0");
    message(&mut out, b'Z', b"I");
    let _ = socket.write_all(&out);
    let (mut ids, mut at_commit, mut state) = (Vec::<String>::new(), String::new(), b'I');
    let (mut statement, mut bound, mut stop, mut run) = (String::new(), Vec::new(), u64::MAX, false);
    // after an error, what comes before the next Sync is passed over
    let mut skips = false;
    let mut out = Vec::new();
    let end = |ids: &mut Vec<String>, how| base.lock().unwrap().tried.push((std::mem::take(ids), how));
    while let Some(Said(kind, body)) = said(socket) {
        if skips && kind != b'S' {
            continue;
        }
        match kind {
            b'P' => {
                statement = text(body[1..].split(|&b| b == 0).next().unwrap());
                if statement.contains("nowhere") {
                    refusal(&mut out, "42P01");
                    (skips, run) = (true, true);
                    continue;
                }
                message(&mut out, b'1', &[]);
            }
            b'D' => base.lock().unwrap().describes(&mut out, &statement),
            b'B' => {
                bound = values(&body);
                run = true;
                message(&mut out, b'2', &[]);
            }
            b'E' => {
                let asked = u32::from_be_bytes(body[1..5].try_into().unwrap());
                if let Some(ms) = statement.strip_prefix("set local statement_timeout = ") {
                    stop = ms.parse().unwrap();
                }
                if let Some(tag) = tag_of(&statement) {
                    match statement.as_str() {
                        "begin" => state = b'T',
                        "rollback" => {
                            end(&mut ids, "undone");
                            state = b'I';
                        }
                        "commit" if at_commit == "lost" => {
                            base.lock().unwrap().written.extend(ids.clone());
                            return end(&mut ids, "lost");
                        }
                        "commit" if !at_commit.is_empty() => {
                            refusal(&mut out, &std::mem::take(&mut at_commit));
                            end(&mut ids, "refused at its commit");
                            (state, skips) = (b'I', true);
                            continue;
                        }
                        "commit" => {
                            base.lock().unwrap().written.extend(ids.clone());
                            end(&mut ids, "written");
                            state = b'I';
                        }
                        _ => {}
                    }
                    message(&mut out, b'C', tag);
                    continue;
                }
                let shown = |at: usize| bound.get(at).and_then(Option::as_deref).map(text).unwrap_or_default();
                ids.push(shown(0));
                let healed = {
                    let mut base = base.lock().unwrap();
                    (base.last, base.asked) = (bound.clone(), asked);
                    base.healed
                };
                let does = if healed || !statement.contains("into t ") { String::new() } else { shown(1) };
                match does.split_once(' ').unwrap_or((&does, "")) {
                    ("", _) => {}
                    ("takes", ms) => {
                        let ms: u64 = ms.parse().unwrap();
                        std::thread::sleep(Duration::from_millis(ms.min(stop)));
                        if ms > stop {
                            refusal(&mut out, "57014");
                            (state, skips) = (b'E', true);
                            continue;
                        }
                    }
                    ("gone", _) => return end(&mut ids, "gone"),
                    ("mute", _) => {
                        end(&mut ids, "mute");
                        return until_gone(socket);
                    }
                    ("commit", how) => at_commit = how.to_string(),
                    ("gives", rows) => (0..rows.parse().unwrap()).for_each(|_| row_message(&mut out, &[Some("1"), None])),
                    (code, _) => {
                        refusal(&mut out, code);
                        (state, skips) = (b'E', true);
                        continue;
                    }
                }
                // a command that says no number of rows
                let tag: &[u8] = if statement.starts_with("call ") { b"CALL\0" } else { b"INSERT 0 1\0" };
                message(&mut out, b'C', tag);
            }
            b'S' => {
                if !run {
                    base.lock().unwrap().described.push(statement.clone());
                }
                (run, skips) = (false, false);
                message(&mut out, b'Z', &[state]);
                if socket.write_all(&std::mem::take(&mut out)).is_err() {
                    return;
                }
            }
            b'X' => return,
            _ => {}
        }
    }
}

impl Stand {
    fn new() -> Stand {
        let base = Arc::new(Mutex::new(Base::default()));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let kept = base.clone();
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { return };
                socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                let base = kept.clone();
                base.lock().unwrap().opened += 1;
                std::thread::spawn(move || serve(&base, &mut socket));
            }
        });
        Stand { base, port }
    }

    fn base(&self) -> MutexGuard<'_, Base> {
        self.base.lock().unwrap()
    }

    /// How a unit of this name is run on this server.
    fn ctx(&self, name: &str, sql: Value, more: Value) -> Ctx {
        let mut given = json!({
            "SUBJECT": "orders", "URL": format!("postgres://127.0.0.1:{}/play", self.port),
            "USERNAME": "play", "PASSWORD": "play-only", "TLS": false, "SQL": sql,
        });
        given.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        ctx(name, given)
    }

    /// The transactions since the last look: the messages of each, and how it
    /// ended.
    fn tried(&self) -> Vec<(String, &'static str)> {
        self.base().tried.drain(..).map(|(ids, how)| (ids.join(" "), how)).collect()
    }
}

/// How the unit `name` is run with these settings.
pub(super) fn ctx(name: &str, given: Value) -> Ctx {
    let given = given.as_object().unwrap().clone();
    Ctx {
        place: name.into(),
        name: format!("connector:{name}"),
        nats_url: String::new(),
        stream: String::new(),
        subj_root: "vx".into(),
        config: vejas_connector::settings::read("sql-out", &SQL_OUT, given, &Default::default()).unwrap(),
        running: Arc::new(AtomicBool::new(true)),
        host: crate::connectors::host(),
        acts: Arc::default(),
        health: None,
        durable_as: None,
        load: vejas_connector::durable::Load::now(),
    }
}

/// Gives the sink these messages, as it has them in hand.
pub(super) fn write(sink: &Sink, bodies: &[&str]) -> Result<Passed, Failed> {
    let none = Envelope::default();
    sink.write(bodies.iter().map(|body| sink.read(body.as_bytes(), &none, "vx.orders")))
}

/// The same with the numbers from `first` on, each with what it does.
fn given(sink: &Sink, first: usize, does: &[&str]) -> Result<Passed, Failed> {
    let numbered = does.iter().enumerate();
    let bodies: Vec<String> = numbered.map(|(n, does)| json!({"id": first + n, "does": does}).to_string()).collect();
    write(sink, &bodies.iter().map(String::as_str).collect::<Vec<_>>())
}

/// How many messages passed.
pub(super) fn passed(answer: Result<Passed, Failed>) -> usize {
    1 + answer.unwrap().behind.len()
}

fn at_once(ids: &str) -> (String, &'static str) {
    (ids.into(), "written")
}

#[test]
fn the_messages_in_hand_are_one_transaction_and_their_order_is_kept() {
    let stand = Stand::new();
    let ctx = stand.ctx("together", json!([WRITE, "insert into log values ({id})"]), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let said = Some("1 row, 1 row".to_string());
    assert_eq!(given(&sink, 1, &["", "", ""]), Ok(Passed { first: said.clone(), behind: vec![said.clone(), said.clone()] }));
    assert_eq!(given(&sink, 4, &[""]), Ok(Passed { first: said, behind: vec![] }));
    assert_eq!(stand.tried(), [at_once("1 1 2 2 3 3"), at_once("4 4")]);
    let base = stand.base();
    assert_eq!((base.opened, base.described.len()), (1, 2), "one connection, and each statement described once");
}

#[test]
fn a_command_that_says_no_number_of_rows_is_done() {
    let stand = Stand::new();
    let ctx = stand.ctx("called", json!([WRITE, "call p({id})"]), json!({}));
    let said = Some("1 row, done".to_string());
    assert_eq!(given(&Sink::of(&ctx).unwrap(), 1, &[""]), Ok(Passed { first: said, behind: vec![] }));
}

#[test]
fn those_before_a_message_that_is_refused_are_written_and_it_has_its_own_answer() {
    let stand = Stand::new();
    let ctx = stand.ctx("refused", json!([WRITE, "insert into log values ({id})"]), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", "", "23505", ""])), 2);
    assert_eq!(stand.tried(), [("1 1 2 2 3".into(), "undone"), at_once("1 1 2 2")]);
    let why = "statement 1: Postgres 23505: refused by the test";
    assert_eq!(given(&sink, 3, &["23505", ""]), Err(Failed::Lasting(why.into())));
    assert_eq!(stand.tried(), [("3".into(), "undone")], "its answer is known: it is not asked again");
    assert_eq!(passed(given(&sink, 4, &[""])), 1);
    assert_eq!(stand.base().written, ["1", "1", "2", "2", "4", "4"]);
}

/// Nothing says which message the commit was refused for.
#[test]
fn a_refusal_at_the_commit_is_asked_of_the_first_message_alone() {
    let stand = Stand::new();
    let ctx = stand.ctx("deferred", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let deferred = "commit 23503";
    assert_eq!(passed(given(&sink, 1, &["", deferred, ""])), 1);
    assert_eq!(stand.tried(), [("1 2 3".into(), "refused at its commit"), at_once("1")]);
    assert_eq!(given(&sink, 2, &[deferred, ""]), Err(Failed::Lasting("Postgres 23503: refused by the test".into())));
    assert_eq!(stand.tried(), [("2 3".into(), "refused at its commit"), ("2".into(), "refused at its commit")]);
}

#[test]
fn a_message_that_cannot_be_read_waits_for_those_before_it_and_is_not_sent() {
    let stand = Stand::new();
    let ctx = stand.ctx("unread", json!("insert into u values ({id}, {customer.name})"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let good = r#"{"id": 1, "customer": {"name": "n"}}"#;
    for (bad, why) in [
        ("a text", "the message is no JSON document, and the SQL names {id}"),
        ("[1]", "the message is no JSON document, and the SQL names {id}"),
        (r#"{"id": 2}"#, "{customer.name} is not there: give it, or write {customer.name?} for NULL"),
        (r#"{"id": 2, "customer": "c"}"#, "{customer.name}: customer is not a document"),
    ] {
        assert_eq!(write(&sink, &[bad, good]), Err(Failed::Lasting(why.into())), "{bad}");
        assert!(stand.tried().is_empty());
        assert_eq!(passed(write(&sink, &[good, good, bad, good])), 2, "{bad}");
        assert_eq!(stand.tried(), [at_once("1 1")]);
    }
    // a value that its type refuses, once the statement is described
    stand.base().takes.insert("into u", vec![23, 25]);
    let ctx = stand.ctx("typed", json!("insert into u values ({id}, {customer.name})"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let bad = r#"{"id": [3], "customer": {"name": "n"}}"#;
    assert_eq!(passed(write(&sink, &[good, bad])), 1);
    assert_eq!(write(&sink, &[bad, good]), Err(Failed::Lasting("{id} is a list: the statement takes int4 there".into())));
    assert_eq!(stand.tried(), [at_once("1")]);
}

#[test]
fn what_a_failure_says_of_its_message_goes_by_its_kind() {
    let stand = Stand::new();
    let ctx = stand.ctx("kinds", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let said = |code: &str| format!("Postgres {code}: refused by the test");
    for code in ["22P02", "23505", "23514", "P0001"] {
        assert_eq!(given(&sink, 1, &[code, ""]), Err(Failed::Lasting(said(code))));
    }
    for code in ["40001", "40P01", "57014"] {
        assert_eq!(given(&sink, 1, &[code, ""]), Err(Failed::answered(said(code))));
    }
    for code in ["42P01", "42501", "53100", "25006"] {
        assert_eq!(given(&sink, 1, &[code, ""]), Err(Failed::down(said(code))));
    }
    assert!(stand.tried().iter().all(|(_, how)| *how == "undone"));
}

/// Without the system, no message can be asked alone.
#[test]
fn a_connection_that_is_lost_holds_the_first_message() {
    let stand = Stand::new();
    let ctx = stand.ctx("gone", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let Err(Failed::Down { why, .. }) = given(&sink, 1, &["", "gone", ""]) else { panic!("not down") };
    assert!(why.starts_with("Postgres at 127.0.0.1:"), "{why}");
    assert_eq!(stand.tried(), [("1 2".into(), "gone")]);
    stand.base().healed = true;
    assert_eq!(passed(given(&sink, 1, &["", "gone", ""])), 3);
    assert_eq!(stand.base().opened, 2);
}

/// The server may have done it: nobody knows.
#[test]
fn a_commit_with_no_answer_is_tried_again() {
    let stand = Stand::new();
    let ctx = stand.ctx("doubt", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert!(matches!(given(&sink, 1, &["", "commit lost", ""]), Err(Failed::Answered { .. })));
    assert_eq!(stand.tried(), [("1 2 3".into(), "lost")]);
}

#[test]
fn after_a_transaction_that_its_time_ends_the_next_ones_hold_fewer_messages() {
    let stand = Stand::new();
    let ctx = stand.ctx("slow", json!(WRITE), json!({"TIMEOUT_MS": 2_000}));
    let sink = Sink::of(&ctx).unwrap();
    // each of them is in time, and all of them are not
    let slow = ["takes 600"; 8];
    assert_eq!(passed(given(&sink, 1, &slow)), 1);
    assert_eq!(passed(given(&sink, 2, &slow[1..])), 1);
    assert_eq!(passed(given(&sink, 3, &slow[2..])), 2);
    // and more again, as long as they are quick
    let mut first = 5;
    let taken: Vec<usize> = (0..6)
        .map(|_| {
            let n = passed(given(&sink, first, &[""; 64]));
            first += n;
            n
        })
        .collect();
    assert_eq!(taken, [2, 4, 8, 16, 32, 64]);
}

/// The second message waits for a lock.
#[test]
fn a_statement_that_the_server_ends_in_time_is_the_failure_of_its_message() {
    let stand = Stand::new();
    let ctx = stand.ctx("locked", json!(WRITE), json!({"TIMEOUT_MS": 500}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", "takes 60000", ""])), 1);
    assert_eq!(stand.tried(), [("1 2".into(), "undone"), at_once("1")]);
    let why = "timeout after 500 ms: Postgres 57014: refused by the test";
    assert_eq!(given(&sink, 2, &["takes 60000", ""]), Err(Failed::answered(why)));
}

/// The first message alone says whether it was too much at once.
#[test]
fn a_server_that_answers_nothing_holds_the_first_message() {
    let stand = Stand::new();
    let ctx = stand.ctx("mute", json!(WRITE), json!({"TIMEOUT_MS": 300}));
    let sink = Sink::of(&ctx).unwrap();
    let Err(Failed::Down { why, .. }) = given(&sink, 1, &["mute", ""]) else { panic!("not down") };
    assert!(why.ends_with("no answer in time"), "{why}");
    assert_eq!(stand.tried(), [("1".into(), "mute"), ("1".into(), "mute")]);
}

/// Every row is asked for, and two columns of one name are nobody's.
#[test]
fn the_rows_that_come_back_are_thrown_away() {
    let stand = Stand::new();
    let ctx = stand.ctx("rows", json!("insert into t values ({id}, {does}) returning n, n"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["gives 100000", "gives 3"])), 2);
    assert_eq!(stand.base().asked, 0);
}

#[test]
fn a_statement_takes_what_came_with_the_message_and_the_message_itself() {
    let stand = Stand::new();
    for (part, oid) in [("into j", 3802), ("into b", 17), ("into n", 23)] {
        stand.base().takes.insert(part, vec![oid]);
    }
    let envelope = Envelope { id: Some("i".into()), key: Some("k".into()), time: Some(1_798_761_600_000), ..Envelope::default() };
    let last = |name: &str, sql: &str, body: &[u8]| {
        let ctx = stand.ctx(name, json!(sql), json!({}));
        let sink = Sink::of(&ctx).unwrap();
        sink.write([sink.read(body, &envelope, "vx.orders")].into_iter())?;
        let last = stand.base().last.clone();
        Ok::<_, Failed>(last.iter().map(|one| one.as_deref().map_or("NULL".into(), text)).collect::<Vec<_>>())
    };
    let sql = "insert into e values ({@id}, {@key}, {@time}, {@subject}, {@body})";
    assert_eq!(last("parts", sql, b" no  document").unwrap(), ["i", "k", "2027-01-01T00:00:00.000Z", "vx.orders", " no  document"]);
    // as it came, and not written again
    let body = r#"{"b": 1.10,  "a": 12345678901234567890.123}"#;
    assert_eq!(last("json", "insert into j values ({@body})", body.as_bytes()).unwrap(), [body]);
    assert_eq!(last("part", "insert into j values ({a})", body.as_bytes()).unwrap(), ["12345678901234567890.123"]);
    assert_eq!(last("bytes", "insert into b values ({@body})", b"\x00\xffA").unwrap(), ["\\x00ff41"]);
    let why = "the message is not UTF-8: a jsonb cannot hold it, and a bytea can";
    assert_eq!(last("utf8", "insert into j values ({@body})", b"\xff"), Err(Failed::Lasting(why.into())));
    // the table's fault, and no message's
    assert!(matches!(last("number", "insert into n values ({@body})", b"1"), Err(Failed::Down { .. })));
}

#[test]
fn the_sink_sends_the_parts_that_its_statements_name() {
    let stand = Stand::new();
    let sends = |sql: Value| Sink::of(&stand.ctx("sends", sql, json!({}))).unwrap().sends;
    assert_eq!(sends(json!("insert into e values ({@body}, {@subject})")), Carries::NOTHING);
    let both = json!(["insert into e values ({@key?})", "insert into f values ({@time})"]);
    assert_eq!(sends(both), Carries { key: true, time: true, ..Carries::NOTHING });
    assert_eq!(sends(json!("insert into e values ({@id})")), Carries { id: true, ..Carries::NOTHING });
}

/// Nothing is run, and no message is used up by what is missing.
#[test]
fn the_start_and_the_test_describe_each_statement() {
    let stand = Stand::new();
    stand.base().takes.insert("into n", vec![23]);
    let ctx = stand.ctx("start", json!([WRITE, "insert into log values ({id}, {@body})"]), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let reached = "PostgreSQL 17.11, as play on play, without TLS";
    assert_eq!(sink.start().unwrap(), reached);
    assert_eq!(SqlOut.probe(&ctx).unwrap(), format!("{reached}; takes id (text), does (text), @body (text)"));
    assert!(stand.tried().is_empty());
    assert_eq!(passed(given(&sink, 1, &[""])), 1);
    {
        let base = stand.base();
        assert_eq!((base.opened, base.described.len()), (2, 4), "the first message has the connection of the start");
    }
    for (sql, why) in [
        (json!("insert into nowhere values ({id})"), "Postgres 42P01: refused by the test"),
        (json!([WRITE, "insert into nowhere values ({id})"]), "statement 2: Postgres 42P01: refused by the test"),
        (
            json!("insert into n values ({@body})"),
            "{@body} is the message as it came, for a json, a text or a bytea: the statement takes int4 there: write {@body}::text, and cast it",
        ),
    ] {
        let ctx = stand.ctx("missing", sql, json!({}));
        assert_eq!(SqlOut.probe(&ctx).unwrap_err(), why);
        assert_eq!(Sink::of(&ctx).unwrap().start().unwrap_err(), why);
    }
}

#[test]
fn a_statement_that_isolates_comes_first_and_its_message_is_alone() {
    let stand = Stand::new();
    let isolates = "set transaction isolation level serializable";
    assert_eq!(Sink::of(&stand.ctx("isolates", json!([isolates, WRITE]), json!({}))).unwrap().most(), 1);
    assert_eq!(Sink::of(&stand.ctx("none", json!(WRITE), json!({}))).unwrap().most(), 64);
    let why = "SQL, statement 2: what sets the transaction comes before the other statements";
    assert_eq!(written("SQL", &json!([WRITE, isolates])).unwrap_err(), why);
}

#[test]
fn a_manifest_alone_is_checked() {
    let check = |lines: &str| {
        let file = "driver \"sql-out\"\nSUBJECT = \"orders\"\nURL = \"postgres://db/shop\"\nUSERNAME = \"vejas\"\n";
        crate::connectors::manifest::check_source(&format!("{file}{lines}\n"))
    };
    assert_eq!(check("SQL = \"insert into t values ({id}, {@key?}, {@body})\""), Ok(()));
    for (lines, why) in [
        ("TIMEOUT_MS = 5", "SQL is needed"),
        ("SQL = \"insert into t values ({@headers})\"", "{@headers} names no value"),
        ("SQL = \"commit\"", "SQL: commit: the sink opens the transaction of its messages, and ends it"),
        ("SQL = \"select 1\"\nHEALTH_URL = \"http://db/\"", "HEALTH_URL is no setting of sql-out"),
        ("SQL = \"select 1\"\nROWS_MAX = 5", "ROWS_MAX is no setting of sql-out"),
    ] {
        let said = check(lines).unwrap_err();
        assert!(said.contains(why), "{lines}: {said}");
    }
}
