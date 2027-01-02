//! The sink against a server of this file, which does with each message what
//! the message says: its second value.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::json;

use super::super::rpc::tests::{columns_message, exact, message, row_message, tag_of, until_gone};
use super::*;

const WRITE: &str = "insert into t values ({id}, {does?})";
const TABLE: &str = "create table once (unit text, message text, at timestamptz not null default now(), primary key (unit, message))";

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
    /// How many transactions were begun.
    begun: usize,
    /// The names in the table of `ONCE`.
    once: HashSet<String>,
    /// What that table does in place of keeping a name: `takes none`, `takes
    /// it twice`, or the code that it refuses it with; and the code that it
    /// refuses to be read with.
    once_does: &'static str,
    once_shows: &'static str,
    /// The code that it refuses a login with, and the one that it refuses to
    /// read a statement with.
    lets_in: &'static str,
    reads: &'static str,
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
    refused(out, "ERROR", code);
}

fn refused(out: &mut Vec<u8>, severity: &str, code: &str) {
    message(out, b'E', format!("S{severity}\0V{severity}\0C{code}\0Mrefused by the test\0\0").as_bytes());
}

impl Base {
    /// A transaction is committed. What it wrote is the first value of each
    /// statement that is not the insert of a name.
    fn keeps(&mut self, ids: &[String], names: &mut HashSet<String>) {
        self.written.extend(ids.iter().filter(|id| !id.starts_with('<')).cloned());
        self.once.extend(names.drain());
    }

    fn describes(&self, out: &mut Vec<u8>, text: &str) {
        let count = (1..20).take_while(|n| text.contains(&format!("${n}"))).count();
        // the names that the table of `ONCE` is asked for are a list
        let texts = if text.contains("any($2") { vec![25, 1009] } else { vec![25; count] };
        let takes = self.takes.iter().find(|(part, _)| text.contains(**part)).map_or(texts, |(_, types)| types.clone());
        let mut types = (count as u16).to_be_bytes().to_vec();
        takes.iter().for_each(|oid| types.extend_from_slice(&oid.to_be_bytes()));
        message(out, b't', &types);
        columns_message(
            out,
            match text {
                _ if text.contains("returning") => &[("n", 23), ("n", 23)],
                _ if text.contains("select message") => &[("message", 25)],
                _ => &[],
            },
        );
    }
}

/// A session: its statements are run as they come, and its answers are sent at
/// each Sync. Its state is that of ReadyForQuery, `i` for an error outside of a
/// transaction.
fn serve(base: &Mutex<Base>, socket: &mut TcpStream) {
    let Some(head) = exact(socket, 4) else { return };
    let _ = exact(socket, u32::from_be_bytes(head.try_into().unwrap()) as usize - 4);
    let mut out = Vec::new();
    let lets_in = base.lock().unwrap().lets_in;
    if !lets_in.is_empty() {
        refused(&mut out, "FATAL", lets_in);
        let _ = socket.write_all(&out);
        return;
    }
    message(&mut out, b'R', &[0; 4]);
    message(&mut out, b'S', b"server_version\x0017.11\0");
    message(&mut out, b'Z', b"I");
    let _ = socket.write_all(&out);
    let (mut ids, mut at_commit, mut state) = (Vec::<String>::new(), String::new(), b'I');
    let mut names = HashSet::<String>::new();
    let (mut statement, mut bound, mut stop, mut run) = (String::new(), Vec::new(), u64::MAX, false);
    // after an error, what comes before the next Sync is passed over
    let (mut skips, mut read_only) = (false, false);
    let mut out = Vec::new();
    let end = |ids: &mut Vec<String>, how| base.lock().unwrap().tried.push((std::mem::take(ids), how));
    while let Some(Said(kind, body)) = said(socket) {
        if skips && kind != b'S' {
            continue;
        }
        match kind {
            b'P' => {
                run = false;
                statement = text(body[1..].split(|&b| b == 0).next().unwrap());
                let reads = if statement.contains("nowhere") { "42P01" } else { base.lock().unwrap().reads };
                if !reads.is_empty() && statement.contains("into ") {
                    refusal(&mut out, reads);
                    (skips, run) = (true, true);
                    state = if state == b'I' { b'I' } else { b'E' };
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
                    base.lock().unwrap().begun += usize::from(statement.starts_with("begin"));
                    match statement.as_str() {
                        "begin" => state = b'T',
                        // it is in one pipeline with its commit
                        "begin read only" => (read_only, state) = (true, b'T'),
                        "commit" if std::mem::take(&mut read_only) => state = b'I',
                        // a description, which is no transaction of a message
                        "rollback" if std::mem::take(&mut read_only) => {
                            base.lock().unwrap().begun -= 1;
                            state = b'I';
                        }
                        "rollback" => {
                            (names, at_commit) = Default::default();
                            end(&mut ids, "undone");
                            state = b'I';
                        }
                        "commit" if at_commit.starts_with("lost") => {
                            let mut base = base.lock().unwrap();
                            if at_commit != "lost and not done" {
                                base.keeps(&ids, &mut names);
                            }
                            if at_commit == "lost for good" {
                                base.lets_in = "57P03";
                            }
                            drop(base);
                            return end(&mut ids, "lost");
                        }
                        "commit" if !at_commit.is_empty() => {
                            refusal(&mut out, &std::mem::take(&mut at_commit));
                            names.clear();
                            end(&mut ids, "refused at its commit");
                            (state, skips) = (b'I', true);
                            continue;
                        }
                        "commit" => {
                            base.lock().unwrap().keeps(&ids, &mut names);
                            end(&mut ids, "written");
                            state = b'I';
                        }
                        _ => {}
                    }
                    message(&mut out, b'C', tag);
                    continue;
                }
                let shown = |at: usize| bound.get(at).and_then(Option::as_deref).map(text).unwrap_or_default();
                if statement.contains("on conflict (unit, message) do nothing") {
                    let (name, mut base) = (shown(1), base.lock().unwrap());
                    ids.push(format!("<{name}>"));
                    let new = match base.once_does {
                        "takes none" => false,
                        "takes it twice" => {
                            names.insert(name);
                            true
                        }
                        "" => !base.once.contains(&name) && names.insert(name),
                        // its row is taken away just after
                        "forgets" => !base.once.remove(&name) && names.insert(name),
                        "gone" => return,
                        code => {
                            refusal(&mut out, code);
                            (state, skips) = (b'E', true);
                            continue;
                        }
                    };
                    message(&mut out, b'C', if new { b"INSERT 0 1\0" } else { b"INSERT 0 0\0" });
                    continue;
                }
                if statement.starts_with("select message from once") {
                    let (names_here, names, base) = (names.clone(), shown(1), base.lock().unwrap());
                    if !base.once_shows.is_empty() {
                        refusal(&mut out, base.once_shows);
                        (state, skips) = (b'E', true);
                        continue;
                    }
                    let asked: Vec<&str> = names.trim_matches(['{', '}']).split(',').map(|name| name.trim_matches('"')).collect();
                    let held: Vec<&String> = base.once.iter().chain(&names_here).filter(|name| asked.contains(&name.as_str())).collect();
                    held.iter().for_each(|name| row_message(&mut out, &[Some(name.as_str())]));
                    message(&mut out, b'C', format!("SELECT {}\0", held.len()).as_bytes());
                    continue;
                }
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
                    ("gone", code) => {
                        if !code.is_empty() {
                            base.lock().unwrap().lets_in = "57P03";
                        }
                        return end(&mut ids, "gone");
                    }
                    ("fatal", code) => {
                        refused(&mut out, "FATAL", code);
                        let _ = socket.write_all(&out);
                        return end(&mut ids, "ended");
                    }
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

/// Gives the sink these messages, each after its name, as it has them in hand.
pub(super) fn named(sink: &Sink, messages: &[(Option<&str>, &str)]) -> Result<Passed, Failed> {
    let none = Envelope::default();
    sink.write(messages.iter().map(|(name, body)| sink.read(body.as_bytes(), &none, "vx.orders", || name.map(str::to_string))))
}

/// The same with messages whose name is their `id`.
pub(super) fn write(sink: &Sink, bodies: &[&str]) -> Result<Passed, Failed> {
    let id = |body: &&str| Some(serde_json::from_str::<Value>(body).ok()?["id"].to_string());
    let names: Vec<Option<String>> = bodies.iter().map(id).collect();
    named(sink, &names.iter().map(Option::as_deref).zip(bodies.iter().copied()).collect::<Vec<_>>())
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
    assert_eq!(given(&sink, 1, &["", "", ""]), Ok(Passed { first: said.clone(), behind: vec![said.clone(), said.clone()], already: false }));
    assert_eq!(given(&sink, 4, &[""]), Ok(Passed { first: said, ..Passed::default() }));
    assert_eq!(stand.tried(), [at_once("1 1 2 2 3 3"), at_once("4 4")]);
    let base = stand.base();
    assert_eq!((base.opened, base.described.len()), (1, 2), "one connection, and each statement described once");
}

#[test]
fn a_command_that_says_no_number_of_rows_is_done() {
    let stand = Stand::new();
    let ctx = stand.ctx("called", json!([WRITE, "call p({id})"]), json!({}));
    let said = Some("1 row, done".to_string());
    assert_eq!(given(&Sink::of(&ctx).unwrap(), 1, &[""]), Ok(Passed { first: said, ..Passed::default() }));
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

/// Until the server has read a statement it was given no value: what it says
/// before is said of the system, whatever its code. What ends the session
/// later may be the message's doing, whatever its code too.
#[test]
fn what_is_refused_before_a_value_is_given_makes_no_dead_letter() {
    let stand = Stand::new();
    for (n, code) in ["55000", "XX000", "P0001", "3F000", "22P02", "28P01", "57P03", "57014", "55P03", "40001"].into_iter().enumerate() {
        let why = Err(Failed::down(format!("Postgres {code}: refused by the test")));
        let ctx = stand.ctx(&format!("early_{n}"), json!(WRITE), json!({}));
        let sink = Sink::of(&ctx).unwrap();
        stand.base().lets_in = code;
        assert_eq!(given(&sink, 1, &["", ""]), why, "{code} at the login");
        stand.base().lets_in = "";
        assert_eq!(passed(given(&sink, 1, &["", ""])), 2);
        // a schema that is away, a column that is of another type now: once
        // where the statement is described already, and once where it is not
        stand.base().reads = code;
        assert_eq!(given(&sink, 3, &["", ""]), why, "{code} at the statement");
        assert_eq!(given(&sink, 3, &["", ""]), why, "{code} at the description");
        stand.base().reads = "";
        let why = Err(Failed::answered(format!("Postgres {code}: refused by the test")));
        assert_eq!(given(&sink, 3, &[&format!("fatal {code}"), ""]), why, "{code} at the end of the session");
    }
}

/// A session that ends says nothing of whose fault it is: the first message is
/// asked alone, and the loop asks the one behind it. A server that is gone with
/// its session lets nobody in, which is the fault of none.
#[test]
fn a_session_that_ends_is_answered_and_a_server_that_is_gone_is_down() {
    let stand = Stand::new();
    let ctx = stand.ctx("gone", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", "gone", ""])), 1);
    assert_eq!(stand.tried(), [("1 2".into(), "gone"), at_once("1")]);
    let Err(Failed::Answered { why, .. }) = given(&sink, 2, &["gone", ""]) else { panic!("not answered") };
    assert!(why.starts_with("Postgres at 127.0.0.1:"), "{why}");
    assert_eq!(passed(given(&sink, 3, &["", ""])), 1, "fewer at once, and more as they pass");
    assert_eq!(passed(given(&sink, 4, &["", ""])), 2);
    assert_eq!(given(&sink, 6, &["", "gone for good"]), Err(Failed::down("Postgres 57P03: refused by the test")));
}

/// Nothing says which message it is that ends the session, or that the commit
/// is refused for. Each time the next transactions are smaller: those before it
/// are written, and those behind it once the loop has settled it.
#[test]
fn a_message_that_makes_all_of_them_fail_is_soon_alone() {
    let stand = Stand::new();
    for (n, does) in ["gone", "fatal 57P01", "commit 23503"].into_iter().enumerate() {
        let ctx = stand.ctx(&format!("poison_{n}"), json!(WRITE), json!({}));
        let sink = Sink::of(&ctx).unwrap();
        let (mut first, mut failed) = (1, Vec::new());
        let mut each = [""; 64];
        each[40] = does;
        while first <= 64 {
            match given(&sink, first, &each[first - 1..]) {
                Ok(passed) => first += 1 + passed.behind.len(),
                Err(why) => {
                    let its = if does.starts_with("commit") { matches!(why, Failed::Lasting(_)) } else { matches!(why, Failed::Answered { .. }) };
                    assert!(its, "{does}, {first}: {why:?}");
                    failed.push(first);
                    first += 1;
                }
            }
        }
        assert_eq!(failed, [41], "{does}");
        let others = (1..=64).filter(|n| *n != 41).map(|n| n.to_string());
        let (written, transactions) = {
            let mut base = stand.base();
            (std::mem::take(&mut base.written), std::mem::take(&mut base.tried).len())
        };
        assert_eq!(written, others.collect::<Vec<_>>(), "{does}");
        assert!(transactions <= 20, "{does}: {transactions} transactions");
    }
}

/// Of several messages it says nothing: the first is accused of a commit that
/// failed only once it is alone.
#[test]
fn a_commit_of_several_with_no_answer_is_the_fault_of_none() {
    let stand = Stand::new();
    let ctx = stand.ctx("doubts", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", "commit lost"])), 1);
    assert_eq!(stand.tried(), [("1 2".into(), "lost"), at_once("1")]);
    assert!(matches!(given(&sink, 2, &["commit lost", ""]), Err(Failed::Answered { .. })));
}

/// The server may have done it: nobody knows.
#[test]
fn a_commit_with_no_answer_is_tried_again() {
    let stand = Stand::new();
    let ctx = stand.ctx("doubt", json!(WRITE), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert!(matches!(given(&sink, 1, &["commit lost"]), Err(Failed::Answered { .. })));
    assert_eq!(stand.tried(), [("1".into(), "lost")]);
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
    let ctx = stand.ctx("locked", json!(WRITE), json!({"TIMEOUT_MS": 2_000}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", "takes 60000", ""])), 1);
    assert_eq!(stand.tried(), [("1 2".into(), "undone"), at_once("1")]);
    let why = "timeout after 2000 ms: Postgres 57014: refused by the test";
    assert_eq!(given(&sink, 2, &["takes 60000", ""]), Err(Failed::answered(why)));
}

/// The first message alone says whether it was too much at once, and the one
/// behind it whether the server answers at all.
#[test]
fn a_server_that_answers_nothing_is_asked_for_the_first_message_alone() {
    let stand = Stand::new();
    let ctx = stand.ctx("mute", json!(WRITE), json!({"TIMEOUT_MS": 300}));
    let sink = Sink::of(&ctx).unwrap();
    let Err(Failed::Answered { why, .. }) = given(&sink, 1, &["mute", ""]) else { panic!("not answered") };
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
        sink.write([sink.read(body, &envelope, "vx.orders", || None)].into_iter())?;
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
    let sends = |sql: Value, more: Value| Sink::of(&stand.ctx("sends", sql, more)).unwrap().sends;
    assert_eq!(sends(json!("insert into e values ({@body}, {@subject})"), json!({})), Sends::Parts(Carries::NOTHING));
    let both = json!(["insert into e values ({@key?})", "insert into f values ({@time})"]);
    let parts = Carries { key: true, time: true, ..Carries::NOTHING };
    assert_eq!(sends(both.clone(), json!({})), Sends::Parts(parts));
    assert_eq!(sends(both, json!({"OPTIONS": "body"})), Sends::Only(parts), "what it does not name is left out knowingly");
    assert_eq!(sends(json!("insert into e values ({@id})"), json!({})), Sends::Parts(Carries { id: true, ..Carries::NOTHING }));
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

/// A sink of this name that writes each message once, and what it told of each
/// message of a group that was written before.
fn once(stand: &Stand, name: &str) -> Ctx {
    stand.ctx(name, json!(WRITE), json!({"ONCE": "once"}))
}

fn already(count: usize) -> Result<Passed, Failed> {
    let said = Some("already written (once)".to_string());
    Ok(Passed { first: said.clone(), behind: vec![said; count - 1], already: true })
}

/// The same of messages whose commit was done by this very try: the system
/// takes messages now.
fn just_now(count: usize) -> Result<Passed, Failed> {
    Ok(Passed { already: false, ..already(count)? })
}

/// The names come first. A group that is written already is settled at once, by
/// a transaction that is undone and the question to the table.
#[test]
fn with_once_a_group_that_comes_again_is_not_written_again() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_again");
    let sink = Sink::of(&ctx).unwrap();
    let row = Some("1 row".to_string());
    assert_eq!(given(&sink, 1, &["", "", ""]), Ok(Passed { first: row.clone(), behind: vec![row.clone(), row], already: false }));
    assert_eq!(given(&sink, 1, &["", "", ""]), already(3));
    let asked = ("<1> <2> <3>".into(), "undone");
    assert_eq!(stand.tried(), [at_once("<1> <2> <3> 1 2 3"), ("<1> <2> <3> 1 2 3".into(), "undone"), asked]);
    assert_eq!(stand.base().written, ["1", "2", "3"]);
}

/// Nobody heard that the commit was done, and it was.
#[test]
fn with_once_a_commit_with_no_answer_is_not_done_twice() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_doubt");
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(given(&sink, 1, &["", "commit lost", ""]), just_now(3));
    assert_eq!(given(&sink, 4, &["commit lost"]), just_now(1));
    assert_eq!(stand.base().written, ["1", "2", "3", "4"]);
    // the table is asked in one transaction: what it says is of one moment
    assert_eq!(std::mem::take(&mut stand.base().begun), 4);
    assert_eq!(given(&sink, 4, &[""]), already(1));
    assert_eq!(stand.base().begun, 2);
    // nor is it done: the first of several is alone, and may be its cause
    assert_eq!(passed(given(&sink, 5, &["", "commit lost and not done"])), 1);
    assert!(matches!(given(&sink, 6, &["commit lost and not done", ""]), Err(Failed::Answered { .. })));
    // nobody can say: no message pays for it, and the next try finds out
    let Err(Failed::Down { why, .. }) = given(&sink, 6, &["commit lost for good"]) else { panic!("not down") };
    let (first, then) = why.split_once("; ").unwrap();
    assert!(first.starts_with("Postgres at 127.0.0.1:"), "{why}");
    assert_eq!(then, "whether the message is written is not known: Postgres 57P03: refused by the test");
    stand.base().lets_in = "";
    assert_eq!(given(&sink, 6, &["commit lost for good"]), already(1));
    assert_eq!(stand.base().written, ["1", "2", "3", "4", "5", "6"]);
}

/// A session that ends before the server has said a word of the name, or that
/// says nothing: the message may have been written before, by this sink or by
/// another one. None is accused until the table has said that it was not.
#[test]
fn with_once_the_table_is_asked_before_a_message_is_accused() {
    let stand = Stand::new();
    for (n, ends) in ["gone", "fatal 57P01", "mute"].into_iter().enumerate() {
        let ctx = stand.ctx(&format!("once_accused_{n}"), json!(WRITE), json!({"ONCE": "once", "TIMEOUT_MS": 300}));
        let run = |first: usize, does: &[&str]| given(&Sink::of(&ctx).unwrap(), first, does);
        let (one, two) = (2 * n + 1, 2 * n + 2);
        // nobody heard that it was done, and nobody could ask
        assert!(matches!(run(one, &["commit lost for good"]), Err(Failed::Down { .. })), "{ends}");
        stand.base().lets_in = "";
        // the next try remembers nothing of that, as another run would not
        assert_eq!(run(one, &[ends, ""]), already(1), "{ends}");
        // one that is not written may be why it ends: the one behind it says
        assert!(matches!(run(two, &[ends, ""]), Err(Failed::Answered { .. })), "{ends}");
        // of several nobody is asked: the first is alone first
        stand.tried();
        assert_eq!(passed(run(two, &["", ends])), 1, "{ends}");
        let names = |of: &[usize]| of.iter().map(|n| format!("<{n}>")).chain(of.iter().map(usize::to_string)).collect::<Vec<_>>().join(" ");
        let how = ["gone", "ended", "mute"][n];
        assert_eq!(stand.tried(), [(names(&[two, two + 1]), how), at_once(&names(&[two]))], "{ends}");
    }
    assert_eq!(stand.base().written, ["1", "2", "3", "4", "5", "6"]);
    // nobody can say of it, or the table says nothing of any name
    let ctx = once(&stand, "once_accused_by_none");
    let why = |does: &str| match given(&Sink::of(&ctx).unwrap(), 7, &[does]) {
        Err(Failed::Down { why, .. }) => why.split_once("; whether the message is written is not known: ").unwrap().1.to_string(),
        answer => panic!("{answer:?}"),
    };
    assert_eq!(why("gone for good"), "Postgres 57P03: refused by the test");
    stand.base().lets_in = "";
    stand.base().once_does = "takes none";
    assert_eq!(why("gone"), format!("ONCE: once: {KEPT_OUT}"));
}

/// The sink is given again what is behind those that it settled, as the loop
/// gives it.
#[test]
fn with_once_what_is_new_among_what_is_written_is_written() {
    let stand = Stand::new();
    for (written, group) in [(1..=2, 1..=5), (3..=3, 1..=5), (2..=4, 1..=5), (5..=5, 1..=5), (1..=1, 1..=1)] {
        *stand.base() = Base { once: written.clone().map(|n| n.to_string()).collect(), ..Base::default() };
        let ctx = once(&stand, &format!("once_among_{}_{}", written.start(), written.end()));
        let sink = Sink::of(&ctx).unwrap();
        let (mut next, mut told) = (*group.start(), Vec::new());
        while next <= *group.end() {
            let Passed { first, behind, .. } = given(&sink, next, &vec![""; group.end() + 1 - next]).unwrap();
            next += 1 + behind.len();
            told.extend(std::iter::once(first).chain(behind).map(|said| said.unwrap() != "1 row"));
        }
        assert_eq!(told, group.clone().map(|n| written.contains(&n)).collect::<Vec<_>>(), "{written:?}");
        let new: Vec<String> = group.clone().filter(|n| !written.contains(n)).map(|n| n.to_string()).collect();
        assert_eq!(stand.base().written, new, "{written:?}");
    }
}

/// Its row is there, and its insert finds it: that is no failure of its own.
#[test]
fn with_once_what_the_statements_of_a_written_message_are_refused_is_not_looked_at() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_refused");
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &["", ""])), 2);
    assert_eq!(given(&sink, 1, &["23505", "23505", "", ""]), already(2));
    // a new one that is refused pays for itself, and the one behind it does not
    assert_eq!(given(&sink, 2, &["", "22001"]), already(1));
    let refused = Err(Failed::Lasting("Postgres 22001: refused by the test".into()));
    assert_eq!(given(&sink, 3, &["22001"]), refused);
    stand.base().once.insert("4".into());
    assert_eq!(given(&sink, 3, &["22001", ""]), refused);
    assert_eq!(given(&sink, 4, &["23505"]), already(1));
    assert_eq!(stand.base().written, ["1", "2"]);
}

/// No message pays for the table of `ONCE`, whoever refused it: the sink holds.
#[test]
fn with_once_what_its_table_refuses_holds_the_sink() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_trouble");
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(given(&sink, 1, &[""])), 1);
    for (code, wants) in [
        ("42P01", format!(": {TABLE}")),
        ("42703", format!(": {TABLE}")),
        ("42P10", format!(": {TABLE}")),
        ("42501", ": the role needs select and insert on once".to_string()),
        ("23505", String::new()),
        ("23514", String::new()),
        ("22P05", String::new()),
        ("40P01", String::new()),
    ] {
        stand.base().once_does = code;
        let why = format!("ONCE: Postgres {code}: refused by the test{wants}");
        assert_eq!(given(&sink, 2, &["", ""]), Err(Failed::down(why.clone())));
        assert_eq!(SqlOut.probe(&ctx).unwrap_err(), why);
        assert_eq!(Sink::of(&once(&stand, "once_no_start")).unwrap().start().unwrap_err(), why);
    }
    stand.base().once_does = "";
    // it takes the names, and the role may not read them any more
    stand.base().once_shows = "42501";
    let why = "ONCE: Postgres 42501: refused by the test: the role needs select and insert on once";
    assert_eq!(given(&sink, 1, &["", ""]), Err(Failed::down(why)));
    stand.base().once_shows = "";
    assert_eq!(given(&sink, 1, &["", ""]), already(1));
    stand.base().once_does = "gone";
    let why = SqlOut.probe(&ctx).unwrap_err();
    assert!(why.starts_with("Postgres at 127.0.0.1:"), "{why}");
}

/// A table that keeps no name, or one that has no key, says so before the
/// first message.
#[test]
fn with_once_its_table_is_tried_before_the_first_message_and_nothing_is_kept() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_start");
    let reached = "PostgreSQL 17.11, as play on play, without TLS";
    assert_eq!(SqlOut.probe(&ctx).unwrap(), format!("{reached}; takes id (text), does (text); writes each message once, by once"));
    assert_eq!(Sink::of(&ctx).unwrap().start().unwrap(), reached);
    assert!(stand.tried().iter().all(|tried| *tried == ("<> <>".into(), "undone")));
    for (does, why) in [
        ("takes none", "a rule or a trigger keeps a name out of it, and each message would be taken for one that is written"),
        ("takes it twice", "it takes one name twice, and a message that comes again would be written again"),
    ] {
        stand.base().once_does = does;
        let why = format!("ONCE: once: {why}");
        assert_eq!(SqlOut.probe(&ctx).unwrap_err(), why);
        assert_eq!(Sink::of(&once(&stand, "once_no_key")).unwrap().start().unwrap_err(), why);
    }
}

/// The insert of a name that is kept out of the table writes nothing, as that of
/// one that is there. Only its row says that a message is written.
#[test]
fn with_once_a_name_that_is_kept_out_while_the_sink_runs_holds_its_message() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_kept_out");
    let sink = Sink::of(&ctx).unwrap();
    sink.start().unwrap();
    assert_eq!(passed(given(&sink, 1, &["", ""])), 2);
    stand.base().once_does = "takes none";
    let why = "ONCE: once: a rule or a trigger keeps a name out of it, and each message would be taken for one that is written";
    assert_eq!(given(&sink, 3, &["", ""]), Err(Failed::down(why)));
    assert_eq!(given(&sink, 1, &["", "", ""]), already(2), "up to the first that is not there");
    stand.base().once_does = "";
    assert_eq!(passed(given(&sink, 3, &["", ""])), 2);
    assert_eq!(stand.base().written, ["1", "2", "3", "4"]);
    // one that is taken out of it while the sink asks: the next try finds it new
    stand.base().once_does = "forgets";
    let why = "ONCE: once: the name of the message was there a moment ago, and is not any more";
    assert_eq!(given(&sink, 4, &[""]), Err(Failed::down(why)));
    assert_eq!(given(&sink, 4, &[""]), Ok(Passed { first: Some("1 row".into()), ..Passed::default() }));
}

#[test]
fn with_once_what_isolates_comes_before_the_name() {
    let stand = Stand::new();
    let isolates = "set transaction isolation level serializable";
    let ctx = stand.ctx("once_isolates", json!([isolates, WRITE, "call p({id})"]), json!({"ONCE": "once"}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(given(&sink, 1, &[""]), Ok(Passed { first: Some("1 row, done".into()), ..Passed::default() }));
    assert_eq!(given(&sink, 1, &[""]), already(1));
    assert_eq!(given(&sink, 2, &["22001"]), Err(Failed::Lasting("statement 2: Postgres 22001: refused by the test".into())));
    let asked = ("<1>".into(), "undone");
    assert_eq!(stand.tried(), [at_once(" <1> 1 1"), (" <1> 1 1".into(), "undone"), asked, (" <2> 2".into(), "undone")]);
}

/// Its stream's date is part of a message's name, which the bus says.
#[test]
fn with_once_a_message_whose_name_is_not_known_is_held() {
    let stand = Stand::new();
    let ctx = once(&stand, "once_no_name");
    let sink = Sink::of(&ctx).unwrap();
    let bodies = [1, 2, 3].map(|id| json!({"id": id, "does": ""}).to_string());
    let messages = [(Some("1"), &*bodies[0]), (None, &*bodies[1]), (Some("3"), &*bodies[2])];
    assert_eq!(passed(named(&sink, &messages)), 1, "the one before it is written");
    let Err(Failed::Down { why, .. }) = named(&sink, &messages[1..]) else { panic!("not held") };
    assert!(why.contains("which ONCE writes"), "{why}");
    assert_eq!(stand.base().written, ["1"]);
}

/// Whoever publishes a message may choose its id: none holds the sink.
#[test]
fn a_name_that_the_table_may_refuse_is_kept_as_its_digest() {
    let long = "a".repeat(NAME_BYTES);
    for name in ["orders:12:1798000000000", "Order 7/é", "", "it's {1} \\", &long] {
        let digest = format!("sha256:{}", crate::review::sha256_hex(name));
        let same = name.is_ascii();
        assert_eq!(kept(name.into()), if same { name } else { &digest }, "{name}");
    }
    let nul = format!("a{}b", char::from(0));
    let names = [nul, format!("{long}a"), format!("{long}b"), "a\tb".into(), "a\u{7f}".into(), "a\u{e9}".into()];
    let kept: HashSet<String> = names.iter().map(|name| kept(name.clone())).collect();
    assert_eq!(kept.len(), names.len());
    assert!(kept.iter().all(|name| name.len() == 71 && name.starts_with("sha256:")), "{kept:?}");
}

/// What a statement sets lasts to the end of its transaction, and a message has
/// one of its own then. Those that each of them sets first are set again.
#[test]
fn a_message_sees_nothing_of_what_another_one_sets() {
    let stand = Stand::new();
    for (n, (sql, alone)) in [
        (json!([WRITE, "set local role writer"]), true),
        (json!([WRITE, "set constraints all deferred", "insert into u values ({id})"]), true),
        (json!([WRITE, "select set_config('app.tenant', {does?}, true)"]), true),
        // it may set nothing for one of them
        (json!(["select SET_CONFIG('app.tenant', {does}, true) where {does?} is not null", WRITE]), true),
        (json!(["create temp table if not exists x (id int) on commit drop", "insert into x values ({id})", WRITE]), true),
        (json!(["set local role writer", "set constraints all deferred", WRITE]), false),
        (json!([WRITE, "insert into u values ({id})"]), false),
        // the work of a call is in a function, which cannot be seen here
        (json!(["select load_order({id})"]), true),
        (json!([WRITE, "/* then */ SELECT load_order({id})"]), true),
        (json!(["call load_order({id})"]), true),
        (json!(["do $$ begin perform load_order(); end $$", WRITE]), true),
        (json!(["values (load_order({id}))"]), true),
        (json!(["table orders_of_today"]), true),
        (json!(["with o as (select {id} as id) select load_order(id) from o"]), true),
        // one that writes calls what it calls with the others
        (json!(["insert into u select load_order({id})"]), false),
        (json!(["insert into u values (load_order({id}))"]), false),
        (json!(["update u set n = (select count_of({id}))"]), false),
        (json!(["delete from u where id in (select of_order({id}))"]), false),
        (json!(["with o as (select {id} as id) insert into u select id from o"]), false),
        (json!(["with o as (select {id} as id) Update u set n = 1 from o"]), false),
        (json!(["with o as (select {id} as id) delete from u using o"]), false),
        (json!(["with o as (select {id} as id) merge into u using o on u.id = o.id when matched then delete"]), false),
        // a word of its own, not a part of a name
        (json!(["with o as (select {id} as updated_at) select load_order(updated_at) from o"]), true),
    ]
    .into_iter()
    .enumerate()
    {
        let ctx = stand.ctx(&format!("sets_{n}"), sql.clone(), json!({}));
        let sink = Sink::of(&ctx).unwrap();
        assert_eq!(passed(given(&sink, 1, &["", "", ""])), if alone { 1 } else { 3 }, "{sql}");
        assert_eq!(sink.most(), if alone { 1 } else { MOST }, "{sql}");
    }
}

#[test]
fn a_manifest_alone_is_checked() {
    let check = |lines: &str| {
        let file = "driver \"sql-out\"\nSUBJECT = \"orders\"\nURL = \"postgres://db/shop\"\nUSERNAME = \"vejas\"\n";
        crate::connectors::manifest::check_source(&format!("{file}{lines}\n"))
    };
    assert_eq!(check("SQL = \"insert into t values ({id}, {@key?}, {@body})\""), Ok(()));
    assert_eq!(check("SQL = \"select 1\"\nONCE = \"vejas_done\""), Ok(()));
    assert_eq!(check("SQL = \"insert into t values ({@key})\"\nOPTIONS = \"body\""), Ok(()));
    assert_eq!(check("SQL = \"select 1\"\nONCE = \"Shop_1.vejas_done\""), Ok(()));
    for (lines, why) in [
        ("TIMEOUT_MS = 5", "SQL is needed"),
        ("SQL = \"insert into t values ({@headers})\"", "{@headers} names no value"),
        ("SQL = \"commit\"", "SQL: commit: the sink opens the transaction of its messages, and ends it"),
        ("SQL = \"select 1\"\nHEALTH_URL = \"http://db/\"", "HEALTH_URL is no setting of sql-out"),
        ("SQL = \"select 1\"\nROWS_MAX = 5", "ROWS_MAX is no setting of sql-out"),
        ("SQL = \"select 1\"\nOPTIONS = \"key\"", "OPTIONS"),
        ("SQL = \"select 1\"\nONCE = \"\"", "ONCE is the name of a table"),
        ("SQL = \"select 1\"\nONCE = \"a.b.c\"", "ONCE is the name of a table"),
        ("SQL = \"select 1\"\nONCE = \"a; drop\"", "ONCE is the name of a table"),
        ("SQL = \"select 1\"\nONCE = \"7a\"", "ONCE is the name of a table"),
        ("SQL = \"select 1\"\nONCE = true", "ONCE"),
    ] {
        let said = check(lines).unwrap_err();
        assert!(said.contains(why), "{lines}: {said}");
    }
}
