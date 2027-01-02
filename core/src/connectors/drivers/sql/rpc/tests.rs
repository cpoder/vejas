//! The service against a server of this file: it answers each statement as
//! Postgres does, from what a test says the database holds.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::super::pool;
use super::*;

/// What the server does in place of answering.
enum Fault {
    /// The first statement of the manifest is described, and refused with this
    /// code.
    Refused(&'static str),
    /// It answers, and then closes the connection.
    Leaves,
    Mute,
    /// A part of the answer, and then nothing.
    Half,
}

/// What the database holds, and what was asked of it.
#[derive(Default)]
struct World {
    /// The type of every parameter.
    parameter: u32,
    /// What it becomes, one for each of the next transactions.
    changes: VecDeque<u32>,
    /// What the server says of the types that are asked for by number.
    types: Vec<Vec<Option<&'static str>>>,
    columns: Vec<(&'static str, u32)>,
    /// What each statement gives, when it has columns.
    rows: Vec<Vec<Option<&'static str>>>,
    login_ms: u64,
    describe_ms: u64,
    run_ms: u64,
    /// At the next transactions, and at their commits.
    faults: VecDeque<Fault>,
    at_commit: VecDeque<Fault>,
    /// The connection, and the statements of each round trip.
    said: Vec<(usize, Vec<String>)>,
    /// The time that each transaction gave the server.
    stops: Vec<u64>,
    opened: usize,
    closed: usize,
    /// How many connections it takes at once, when it says so.
    room: Option<usize>,
}

#[derive(Clone)]
struct Stand {
    world: Arc<Mutex<World>>,
    port: u16,
}

pub(in super::super) fn message(out: &mut Vec<u8>, kind: u8, body: &[u8]) {
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
}

pub(in super::super) fn columns_message(out: &mut Vec<u8>, columns: &[(&str, u32)]) {
    if columns.is_empty() {
        return message(out, b'n', &[]);
    }
    let mut body = (columns.len() as u16).to_be_bytes().to_vec();
    for (name, oid) in columns {
        body.extend_from_slice(name.as_bytes());
        body.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&[0; 8]);
    }
    message(out, b'T', &body);
}

pub(in super::super) fn row_message(out: &mut Vec<u8>, row: &[Option<&str>]) {
    let mut body = (row.len() as u16).to_be_bytes().to_vec();
    for value in row {
        match value {
            None => body.extend_from_slice(&u32::MAX.to_be_bytes()),
            Some(value) => {
                body.extend_from_slice(&(value.len() as u32).to_be_bytes());
                body.extend_from_slice(value.as_bytes());
            }
        }
    }
    message(out, b'D', &body);
}

pub(in super::super) fn exact(socket: &mut TcpStream, n: usize) -> Option<Vec<u8>> {
    let mut bytes = vec![0; n];
    socket.read_exact(&mut bytes).ok().map(|()| bytes)
}

/// The kinds of a round trip's messages, and its statements' texts.
fn round_trip(socket: &mut TcpStream) -> Option<(String, Vec<String>)> {
    let (mut kinds, mut texts) = (String::new(), Vec::<String>::new());
    loop {
        let head = exact(socket, 5)?;
        let length = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        let body = exact(socket, length - 4)?;
        kinds.push(head[0] as char);
        match head[0] {
            b'P' => texts.push(String::from_utf8_lossy(body[1..].split(|&b| b == 0).next().unwrap()).into_owned()),
            b'S' => return Some((kinds, texts)),
            b'X' => return None,
            _ => {}
        }
    }
}

/// The tag of a statement of the runtime's own.
pub(in super::super) fn tag_of(text: &str) -> Option<&'static [u8]> {
    match text {
        "begin" | "begin read only" => Some(b"BEGIN\0"),
        "commit" => Some(b"COMMIT\0"),
        "rollback" => Some(b"ROLLBACK\0"),
        "select where false" => Some(b"SELECT 0\0"),
        text if text.starts_with("set local ") => Some(b"SET\0"),
        _ => None,
    }
}

impl World {
    /// The columns and the rows of a statement.
    fn given(&self, text: &str) -> (Vec<(&'static str, u32)>, &[Vec<Option<&'static str>>]) {
        if text.starts_with("with recursive under") {
            return (vec![("asked", 26), ("listed", 16), ("oid", 26), ("comma", 16), ("name", 25)], &self.types);
        }
        if text.starts_with("select") {
            return (self.columns.clone(), &self.rows);
        }
        (Vec::new(), &[])
    }

    /// What a statement takes and gives, as the server describes it.
    fn describes(&self, out: &mut Vec<u8>, text: &str) {
        let count = (1..20).take_while(|n| text.contains(&format!("${n}"))).count() as u16;
        let parameter = if text.starts_with("with recursive under") { 1028 } else { self.parameter };
        let mut types = count.to_be_bytes().to_vec();
        (0..count).for_each(|_| types.extend_from_slice(&parameter.to_be_bytes()));
        message(out, b't', &types);
        columns_message(out, &self.given(text).0);
    }
}

/// Waits until the client has left.
pub(in super::super) fn until_gone(socket: &mut TcpStream) {
    while socket.read(&mut [0; 1024]).is_ok_and(|n| n > 0) {}
}

fn serve(world: &Mutex<World>, socket: &mut TcpStream, at: usize) {
    let Some(head) = exact(socket, 4) else { return };
    let _ = exact(socket, u32::from_be_bytes(head.try_into().unwrap()) as usize - 4);
    let (pause, full) = {
        let world = world.lock().unwrap();
        (Duration::from_millis(world.login_ms), world.room.is_some_and(|room| world.opened - world.closed > room))
    };
    std::thread::sleep(pause);
    let mut out = Vec::new();
    if full {
        message(&mut out, b'E', b"SFATAL\0VFATAL\0C53300\0Msorry, too many clients already\0\0");
        let _ = socket.write_all(&out);
        return;
    }
    message(&mut out, b'R', &[0; 4]);
    message(&mut out, b'S', b"server_version\x0017.11 (a build)\0");
    message(&mut out, b'Z', b"I");
    let _ = socket.write_all(&out);
    // in a transaction that waits for its commit
    let mut held = false;
    let mut described = false;
    while let Some((kinds, texts)) = round_trip(socket) {
        let mut out = Vec::new();
        // a description is kept as its statement, and its rollback is not
        let describes = kinds == "PBEPBEPDS";
        let (pause, fault) = {
            let mut world = world.lock().unwrap();
            if describes {
                world.said.push((at, texts[2..].to_vec()));
            } else if !std::mem::take(&mut described) {
                world.said.push((at, texts.clone()));
                let stop = texts.iter().find_map(|text| text.strip_prefix("set local statement_timeout = "));
                world.stops.extend(stop.and_then(|stop| stop.parse::<u64>().ok()));
            }
            described = describes;
            if describes {
                for own in &texts[..2] {
                    message(&mut out, b'1', &[]);
                    message(&mut out, b'2', &[]);
                    message(&mut out, b'C', tag_of(own).unwrap());
                }
                message(&mut out, b'1', &[]);
                world.describes(&mut out, &texts[2]);
                message(&mut out, b'Z', b"T");
                (world.describe_ms, None)
            } else {
                let ends = texts.iter().any(|t| t == "commit" || t == "rollback");
                let begins = texts.iter().any(|t| t.starts_with("begin"));
                let fault = match (begins, texts[0].as_str()) {
                    (true, _) if !texts.iter().any(|t| t.starts_with("with recursive under")) => {
                        world.parameter = world.changes.pop_front().unwrap_or(world.parameter);
                        world.faults.pop_front()
                    }
                    (false, "commit") => world.at_commit.pop_front(),
                    _ => None,
                };
                for text in &texts {
                    message(&mut out, b'1', &[]);
                    if let Some(tag) = tag_of(text) {
                        message(&mut out, b'2', &[]);
                        message(&mut out, b'C', tag);
                        continue;
                    }
                    world.describes(&mut out, text);
                    if let Some(Fault::Refused(code)) = &fault {
                        let error = format!("SERROR\0VERROR\0C{code}\0Mrefused by the test\0DKey (id)=(a secret value).\0\0");
                        message(&mut out, b'E', error.as_bytes());
                        break;
                    }
                    message(&mut out, b'2', &[]);
                    let (columns, rows) = world.given(text);
                    rows.iter().for_each(|row| row_message(&mut out, row));
                    let tag = if columns.is_empty() { "INSERT 0 1\0".into() } else { format!("SELECT {}\0", rows.len()) };
                    message(&mut out, b'C', tag.as_bytes());
                }
                let failed = matches!(fault, Some(Fault::Refused(_)));
                held = begins && !ends || held && !ends;
                message(&mut out, b'Z', if failed { b"E" } else if held { b"T" } else { b"I" });
                (world.run_ms, fault)
            }
        };
        std::thread::sleep(Duration::from_millis(pause));
        match fault {
            Some(Fault::Leaves) => {
                let _ = socket.write_all(&out);
                return;
            }
            Some(Fault::Mute) => return until_gone(socket),
            Some(Fault::Half) => {
                let _ = socket.write_all(&out[..out.len() / 2]);
                return until_gone(socket);
            }
            _ => {
                if socket.write_all(&out).is_err() {
                    return;
                }
            }
        }
    }
}

impl Stand {
    fn new() -> Stand {
        let world = Arc::new(Mutex::new(World {
            parameter: 25,
            columns: vec![("id", 23), ("name", 25)],
            rows: vec![vec![Some("1"), Some("a")], vec![Some("2"), None]],
            ..World::default()
        }));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let kept = world.clone();
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { return };
                socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let world = kept.clone();
                let at = {
                    let mut world = world.lock().unwrap();
                    world.opened += 1;
                    world.opened - 1
                };
                std::thread::spawn(move || {
                    serve(&world, &mut socket, at);
                    // a connection is counted once the client can see its end
                    drop(socket);
                    world.lock().unwrap().closed += 1;
                });
            }
        });
        Stand { world, port }
    }

    fn world(&self) -> std::sync::MutexGuard<'_, World> {
        self.world.lock().unwrap()
    }

    /// The declaration of a service on this server.
    fn config(&self, sql: Value, more: Value) -> Config {
        let mut given = json!({
            "URL": format!("postgres://127.0.0.1:{}/play", self.port),
            "USERNAME": "play", "PASSWORD": "play-only", "TLS": false, "SQL": sql,
        });
        given.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let given = given.as_object().unwrap().clone();
        vejas_connector::settings::read("sql-rpc", &SQL_RPC, given, &Default::default()).unwrap()
    }

    /// The connections opened and closed.
    fn counts(&self) -> (usize, usize) {
        let world = self.world();
        (world.opened, world.closed)
    }

    /// The connections closed, once there are `n`.
    fn closed(&self, n: usize) -> usize {
        let until = Instant::now() + Duration::from_secs(5);
        while self.world().closed < n && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.world().closed
    }

    /// The transactions that were begun.
    fn runs(&self) -> usize {
        self.world().said.iter().filter(|(_, texts)| texts.iter().any(|t| t.starts_with("begin"))).count()
    }

    /// The last statement of each round trip since the last look.
    fn last_of_each(&self) -> Vec<String> {
        self.world().said.drain(..).map(|(_, mut texts)| texts.pop().unwrap()).collect()
    }
}

const READ: &str = "select id, name from t where name = {name}";
const WRITE: &str = "insert into t values ({name})";

fn args(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap()
}

fn named() -> Map<String, Value> {
    args(json!({"name": "a"}))
}

fn answered(service: &str, config: &Config) -> Result<Value, Unmade> {
    call(service, config, &named(), false).map(Value::Object)
}

fn refused(service: &str, config: &Config) -> Unmade {
    answered(service, config).unwrap_err()
}

/// The limit that the server is given never ends before the time at which the
/// call tells its own limit from a statement that was cancelled.
#[test]
fn what_the_server_is_given_reaches_the_time_to_stop() {
    for micros in (1..40).map(|n| n * 370) {
        let now = Instant::now();
        let stop = now + Duration::from_micros(micros);
        let time = Time { whole: Duration::from_secs(1), stop, end: now + Duration::from_secs(1) };
        if let Some(left) = time.left() {
            assert!(Instant::now() + Duration::from_millis(left) >= stop, "{micros} microseconds: {left}");
        }
    }
    let past = Instant::now();
    assert_eq!(Time { whole: Duration::from_secs(1), stop: past, end: past }.left(), None);
}

#[test]
fn a_url_is_one_database_and_no_secret() {
    let at = |host: &str, port, name: &str| Ok(Database { host: host.into(), port, name: name.into() });
    assert_eq!(database("postgres://db.example:5433/shop"), at("db.example", 5433, "shop"));
    assert_eq!(database("PostgreSQL://10.0.0.1/my%20shop%2f"), at("10.0.0.1", 5432, "my shop/"));
    assert_eq!(database("postgresql://[::1]:6000/play"), at("[::1]", 6000, "play"));
    for (url, says) in [
        ("db.example/shop", "postgres://host:port/database"),
        ("mysql://h/shop", "no other scheme"),
        ("postgres://vejas:hunter2@h/shop", "write them as USERNAME and PASSWORD"),
        ("postgres://vejas@h/shop", "write them as USERNAME and PASSWORD"),
        ("postgres://a:5432,b:5432/shop", "several hosts"),
        ("postgres://h/shop?sslmode=require", "is a setting"),
        ("postgres://h/shop#x", "is a setting"),
        ("postgres:///shop", "names no host"),
        ("postgres://h:99999/shop", "does not parse"),
        ("postgres://h", "names no database"),
        ("postgres://h/", "names no database"),
        ("postgres://h/a/b", "more than one"),
        ("postgres://h/a%00", "names no database"),
    ] {
        let why = database(url).unwrap_err();
        assert!(why.contains(says) && !why.contains("hunter2") && !why.contains("vejas"), "{url}: {why}");
    }
}

#[test]
fn the_arguments_are_the_names_of_the_statements() {
    let sql = json!(["select {a}, {o.x}", "select {b?}"]);
    let settings = ["URL", "SQL", "ROWS_MAX"];
    for args in [&["a", "o"][..], &["o", "b", "a"]] {
        assert_eq!(fits(&sql, args, &settings), Ok(()), "{args:?}");
    }
    for (args, why) in [
        (&["a", "o", "c"][..], "the argument c appears nowhere in its SQL"),
        (&["a", "o", "body"], "the argument body appears nowhere in its SQL"),
        (&["a", "o", "ROWS_MAX"], "the argument ROWS_MAX has the name of a setting of the service"),
        (&["a"], "its SQL names {o}, which is no argument of the call"),
    ] {
        assert_eq!(fits(&sql, args, &settings), Err(why.into()), "{args:?}");
    }
    // no setting fills a name
    assert_eq!(fits(&json!("select {URL}"), &[], &settings), Err("its SQL names {URL}, which is no argument of the call".into()));
    assert_eq!(fits(&json!(["select 1", "commit"]), &[], &[]).unwrap_err(), "SQL, statement 2: commit: one call is one transaction, which the service opens and ends");
    for bad in [json!(5), json!([]), json!([1]), json!({})] {
        assert!(fits(&bad, &[], &[]).unwrap_err().ends_with("SQL is a text, or a list of texts"), "{bad}");
    }
}

#[test]
fn a_call_that_cannot_be_made_opens_nothing() {
    let stand = Stand::new();
    let config = stand.config(json!(READ), json!({}));
    for (given, why) in [
        (json!({}), "its SQL names {name}, which is no argument of the call"),
        (json!({"name": "a", "x": 1}), "the argument x appears nowhere in its SQL"),
    ] {
        let failure = call("unmade", &config, &args(given), false).unwrap_err();
        assert_eq!((failure.error.as_str(), failure.retry, failure.left), (why, false, false));
    }
    let with_ca = stand.config(json!(READ), json!({"CA": "ca.pem"}));
    assert!(refused("unmade", &with_ca).error.starts_with("CA goes with TLS: with TLS = false"));
    assert_eq!(stand.world().opened, 0);
}

#[test]
fn one_round_trip_after_the_first_and_the_answer_is_documents() {
    let stand = Stand::new();
    let config = stand.config(json!(READ), json!({"READS": true}));
    let answer = json!({"rows": [{"id": 1, "name": "a"}, {"id": 2, "name": null}], "count": 2});
    assert_eq!(answered("one_trip", &config).unwrap(), answer);
    assert_eq!(answered("one_trip", &config).unwrap(), answer);
    let world = stand.world();
    assert_eq!(world.opened, 1);
    // the description, then one round trip a call
    assert_eq!(world.said.len(), 3, "{:?}", world.said);
    assert_eq!(world.said[0].1, ["select id, name from t where name = $1"]);
    assert_eq!(world.said[1].1[0], "begin read only");
    assert_eq!(world.said[2].1[0], "begin read only");
}

#[test]
fn a_list_of_statements_is_one_transaction() {
    let stand = Stand::new();
    let config = stand.config(json!([WRITE, "insert into u values (1)"]), json!({}));
    let answer = answered("listed", &config).unwrap();
    assert_eq!(answer, json!({"results": [{"rows": [], "count": 1}, {"rows": [], "count": 1}]}));
    let world = stand.world();
    let trips: Vec<&[String]> = world.said.iter().map(|(_, texts)| &texts[..]).collect();
    assert_eq!(trips.len(), 4, "{trips:?}");
    // the two descriptions, the statements, and the commit once they are answered
    assert_eq!(trips[2][4..], ["insert into t values ($1)", "insert into u values (1)"]);
    assert_eq!(trips[3], ["commit"]);
}

#[test]
fn more_rows_than_rows_max_are_refused_and_nothing_is_written() {
    let stand = Stand::new();
    let config = stand.config(json!(READ), json!({"ROWS_MAX": 1}));
    let why = "more than 1 rows: add a limit to the statement, or raise ROWS_MAX";
    let failure = refused("too_many", &config);
    assert_eq!((failure.error.as_str(), failure.retry, failure.left), (why, false, false));
    // the write waited for the rows, and was undone
    assert_eq!(stand.world().said.last().unwrap().1, ["rollback"]);
}

#[test]
fn two_columns_of_one_name_are_refused_when_described_and_when_they_come() {
    let why = "two columns are named \"id\": name one with `as`";
    let stand = Stand::new();
    stand.world().columns = vec![("id", 23), ("id", 23)];
    let config = stand.config(json!(READ), json!({"READS": true}));
    assert_eq!(refused("twice", &config).error, why);
    assert_eq!(stand.runs(), 0);
    // a table changed since its description
    stand.world().columns = vec![("id", 23), ("name", 25)];
    answered("twice", &config).unwrap();
    stand.world().columns = vec![("id", 23), ("id", 23)];
    assert_eq!(refused("twice", &config).error, why);
    let write = stand.config(json!(READ), json!({}));
    assert_eq!(refused("twice_written", &write).error, why);
}

#[test]
fn an_errors_kind_says_what_the_message_does() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    for (code, retry) in [("23505", false), ("40001", true), ("42501", true)] {
        stand.world().faults.push_back(Fault::Refused(code));
        let failure = refused("kinds", &config);
        assert_eq!(failure.error, format!("Postgres {code}: refused by the test"));
        assert_eq!((failure.code.as_deref(), failure.retry, failure.left, failure.timed_out), (Some(code), retry, false, false));
    }
}

#[test]
fn the_time_ends_each_wait() {
    let short = json!({"TIMEOUT_MS": 300, "CONNECTIONS_MAX": 1});
    let late = |failure: Unmade, left: bool, began: Instant| {
        assert!(failure.error.starts_with("timeout after 300 ms"), "{}", failure.error);
        assert_eq!((failure.timed_out, failure.retry, failure.left), (true, true, left), "{}", failure.error);
        assert!(began.elapsed() < Duration::from_secs(3), "{:?}", began.elapsed());
        failure
    };
    // for a connection
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), short.clone());
    let taken = pool::take(&key(&config, "waits"), 1, false, Instant::now() + Duration::from_secs(5)).unwrap();
    let began = Instant::now();
    let failure = late(refused("waits", &config), false, began);
    assert_eq!(failure.error, "timeout after 300 ms: its 1 connections were taken (CONNECTIONS_MAX)");
    assert!(began.elapsed() >= Duration::from_millis(300));
    drop(taken);
    // to open
    stand.world().login_ms = 2000;
    late(refused("opens", &config), false, Instant::now());
    stand.world().login_ms = 0;
    // to describe
    stand.world().describe_ms = 2000;
    late(refused("describes", &config), false, Instant::now());
    stand.world().describe_ms = 0;
    // for the statement, and for the end of its answer: nothing is written;
    // for the commit, nobody knows whether it was done
    for (service, commits, fault) in
        [("runs", false, Fault::Mute), ("answers", false, Fault::Half), ("commits", true, Fault::Mute), ("committed", true, Fault::Half)]
    {
        let mut world = stand.world();
        let faults = if commits { &mut world.at_commit } else { &mut world.faults };
        faults.push_back(fault);
        drop(world);
        let began = Instant::now();
        late(refused(service, &config), commits, began);
        let took = began.elapsed();
        assert!((300..1200).contains(&took.as_millis()), "{took:?}");
    }
    // a read has left nothing
    let read = stand.config(json!(READ), json!({"TIMEOUT_MS": 300, "READS": true}));
    stand.world().faults.push_back(Fault::Mute);
    late(refused("reads", &read), false, Instant::now());
}

/// A `call` says none.
#[test]
fn where_the_server_says_no_number_the_rows_that_came_are_counted() {
    let columns = vec![client::Column { name: "n".into(), oid: 23, of: (0, 0) }];
    let done = Done { columns, rows: vec![vec![Some("5".into())]], count: None, more: false };
    assert_eq!(documents(done), json!({"rows": [{"n": 5}], "count": 1}));
}

#[test]
fn the_wait_for_a_connection_counts_in_the_calls_time() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({"TIMEOUT_MS": 600, "CONNECTIONS_MAX": 1}));
    let taken = pool::take(&key(&config, "counted"), 1, false, Instant::now() + Duration::from_secs(5)).unwrap();
    let freed = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(400));
        drop(taken);
    });
    stand.world().login_ms = 400;
    let failure = refused("counted", &config);
    assert!(failure.timed_out && !failure.left, "{}", failure.error);
    freed.join().unwrap();
}

#[test]
fn the_server_is_given_what_is_left_of_the_time() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({"TIMEOUT_MS": 500}));
    stand.world().describe_ms = 200;
    answered("left", &config).unwrap();
    // and less than that, so that it says in time that it stopped
    let stop = stand.world().stops[0];
    assert!((1..=200).contains(&stop), "{stop}");
    stand.world().describe_ms = 700;
    let failure = refused("spent", &config);
    assert!(failure.timed_out && !failure.left, "{}", failure.error);
    assert_eq!(stand.runs(), 1);
}

#[test]
fn a_fifth_call_waits_for_one_of_four_connections() {
    let stand = Stand::new();
    stand.world().run_ms = 300;
    let config = stand.config(json!(WRITE), json!({}));
    let began = Instant::now();
    std::thread::scope(|scope| {
        let calls: Vec<_> = (0..5).map(|_| scope.spawn(|| answered("fifth", &config).unwrap())).collect();
        calls.into_iter().for_each(|call| drop(call.join().unwrap()));
    });
    assert!(began.elapsed() >= Duration::from_millis(600), "{:?}", began.elapsed());
    assert_eq!(stand.world().opened, 4);
}

#[test]
fn a_connection_is_kept_and_closed_when_it_is_idle() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    answered("idle", &config).unwrap();
    assert_eq!(pool::aged("idle", pool::IDLE - Duration::from_secs(1)), 1);
    answered("idle", &config).unwrap();
    assert_eq!(stand.world().opened, 1);
    assert_eq!(pool::aged("idle", pool::IDLE), 0);
    assert_eq!(stand.closed(1), 1);
    answered("idle", &config).unwrap();
    assert_eq!(stand.world().opened, 2);
    // a changed password, a changed user: new ones
    for (name, value) in [("PASSWORD", "another"), ("USERNAME", "else"), ("URL", "postgresql://127.0.0.1:1/play")] {
        let mut changed = config.clone();
        changed.0.insert(name.into(), value.into());
        assert_ne!(key(&changed, "idle"), key(&config, "idle"), "{name}");
    }
    let mut changed = config.clone();
    changed.0.insert("PASSWORD".into(), "another".into());
    answered("idle", &changed).unwrap();
    assert_eq!(stand.world().opened, 3);
}

#[test]
fn a_connection_that_the_server_ended_is_not_used() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    stand.world().at_commit.push_back(Fault::Leaves);
    answered("ended", &config).unwrap();
    assert_eq!(stand.closed(1), 1);
    // it is looked at before it is used, and another is opened
    answered("ended", &config).unwrap();
    assert_eq!(stand.world().opened, 2);
}

#[test]
fn a_failure_of_the_system_closes_the_connections_of_the_service() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    let until = Instant::now() + Duration::from_secs(5);
    // two connections, both idle
    let held = pool::take(&key(&config, "down"), 4, false, until).unwrap();
    answered("down", &config).unwrap();
    drop(held);
    std::thread::scope(|scope| {
        stand.world().run_ms = 100;
        let one = scope.spawn(|| answered("down", &config).unwrap());
        answered("down", &config).unwrap();
        one.join().unwrap();
    });
    stand.world().run_ms = 0;
    assert_eq!(stand.counts(), (2, 0));
    // an error of this message keeps them
    stand.world().faults.push_back(Fault::Refused("23505"));
    refused("down", &config);
    assert_eq!(stand.counts(), (2, 0));
    stand.world().faults.push_back(Fault::Refused("57P01"));
    refused("down", &config);
    assert_eq!(stand.closed(2), 2);
    answered("down", &config).unwrap();
    assert_eq!(stand.world().opened, 3);
}

#[test]
fn a_server_without_room_is_given_back_the_idle_connections() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({"TIMEOUT_MS": 3000}));
    stand.world().room = Some(1);
    for service in ["room-1", "room-2", "room-1", "room-3"] {
        answered(service, &config).unwrap_or_else(|e| panic!("{service}: {}", e.error));
    }
    assert_eq!(stand.runs(), 4);
    // one that is in use is nobody's to close: the call says so at once
    let until = Instant::now() + Duration::from_secs(5);
    let held = pool::take(&key(&config, "room-3"), 4, false, until).unwrap();
    let from = Instant::now();
    let error = refused("room-1", &config);
    assert_eq!(error.code.as_deref(), Some("53300"), "{}", error.error);
    assert!(error.retry && from.elapsed() < Duration::from_secs(1), "{:?}", from.elapsed());
    drop(held);
    assert_eq!(stand.runs(), 4);
}

/// What a session remembers can be out of date, as the types that its
/// functions met.
#[test]
fn an_internal_error_of_a_kept_connection_is_asked_of_a_new_one() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    let fails = || stand.world().faults.push_back(Fault::Refused("XX000"));
    answered("internal", &config).unwrap();
    fails();
    answered("internal", &config).unwrap();
    assert_eq!((stand.closed(1), stand.counts(), stand.runs()), (1, (2, 1), 3));
    // a new one says it too: the call has its answer
    fails();
    fails();
    let error = refused("internal", &config);
    assert_eq!((error.code.as_deref(), error.retry, error.left), (Some("XX000"), false, false));
    assert_eq!((stand.counts().0, stand.runs()), (3, 5));
    // on a connection that is new, once, as for an approved action
    fails();
    refused("internal-new", &config);
    assert_eq!((stand.counts().0, stand.runs()), (4, 6));
    fails();
    assert!(call("internal", &config, &named(), true).is_err());
    assert_eq!((stand.counts().0, stand.runs()), (5, 7));
}

#[test]
fn a_service_with_no_connection_is_forgotten() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    // none could be opened
    let mut nowhere = config.clone();
    nowhere.0.insert("URL".into(), "postgres://127.0.0.1:1/play".into());
    assert!(refused("forgotten", &nowhere).retry);
    assert!(!pool::known("forgotten"));
    // one is idle, and the server ends it
    answered("forgotten", &config).unwrap();
    assert!(pool::known("forgotten"));
    stand.world().faults.push_back(Fault::Refused("57P01"));
    refused("forgotten", &config);
    assert!(!pool::known("forgotten"));
    // an approved act has its own, for the time of its call
    call("forgotten", &config, &named(), true).unwrap();
    assert!(!pool::known("forgotten"));
}

#[test]
fn a_description_that_is_out_of_date_is_made_again_and_nothing_is_written_by_it() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    let seven = args(json!({"name": "7"}));
    let insert = "insert into t values ($1)";
    answered("stale", &config).unwrap();
    assert_eq!(stand.last_of_each(), [insert, insert, "commit"]);
    // the column's type has changed: the server takes the value, or refuses it
    for (parameter, fault) in [(23, None), (20, Some(Fault::Refused("22P02")))] {
        stand.world().parameter = parameter;
        stand.world().faults.extend(fault);
        assert_eq!(call("stale", &config, &seven, false).unwrap()["count"], 1);
        assert_eq!(stand.last_of_each(), [insert, "rollback", insert, insert, "commit"], "{parameter}");
    }
    // a description that still holds: the call is not made again
    stand.world().faults.push_back(Fault::Refused("22001"));
    assert_eq!(call("stale", &config, &seven, false).unwrap_err().code.as_deref(), Some("22001"));
    assert_eq!(stand.last_of_each(), [insert, "rollback"]);
    // it changes at each try: the message comes back later
    stand.world().changes.extend([25, 23]);
    let failure = call("stale", &config, &seven, false).unwrap_err();
    assert_eq!(failure.error, "its tables change while it is called: nothing is written");
    assert_eq!((failure.retry, failure.left, failure.code), (true, false, None));
    assert_eq!(stand.last_of_each(), [insert, "rollback", insert, insert, "rollback"]);
}

#[test]
fn what_a_read_gives_is_described_again_too() {
    let stand = Stand::new();
    let config = stand.config(json!(READ), json!({"READS": true}));
    answered("reread", &config).unwrap();
    // a text, and then numbers under the same name
    stand.world().columns = vec![("id", 25), ("name", 23)];
    stand.world().rows = vec![vec![Some("1"), Some("7")]];
    assert_eq!(answered("reread", &config).unwrap(), json!({"rows": [{"id": "1", "name": 7}], "count": 1}));
    assert_eq!(stand.runs(), 3);
}

/// The server is asked once a connection what a type that it made is.
#[test]
fn a_type_of_the_database_is_asked_for_and_read_as_what_is_under_it() {
    let stand = Stand::new();
    stand.world().parameter = 50_001;
    stand.world().columns = vec![("id", 50_002), ("name", 50_003)];
    stand.world().types = vec![
        vec![Some("50001"), Some("f"), Some("1700"), Some("t"), Some("amount")],
        vec![Some("50002"), Some("f"), Some("23"), Some("t"), Some("small")],
        vec![Some("50003"), Some("t"), Some("50004"), Some("t"), Some("status[]")],
    ];
    stand.world().rows = vec![vec![Some("1"), Some("{new,NULL,\"a b\"}")]];
    let config = stand.config(json!(READ), json!({"READS": true}));
    let answer = json!({"rows": [{"id": 1, "name": ["new", null, "a b"]}], "count": 1});
    for _ in 0..2 {
        assert_eq!(call("typed", &config, &args(json!({"name": 12.5})), false).unwrap(), *answer.as_object().unwrap());
    }
    let asked = stand.world().said.iter().filter(|(_, texts)| texts.iter().any(|t| t.starts_with("with recursive under"))).count();
    assert_eq!(asked, 1);
    let why = call("typed", &config, &args(json!({"name": {"a": 1}})), false).unwrap_err().error;
    assert_eq!(why, "{name} is a document: the statement takes numeric there");
    assert!(probe("typed", &config).unwrap().contains("takes name (amount, read as numeric); gives id (small, read as int4), name (status[], read as text[])"));
}

#[test]
fn a_value_that_the_former_type_could_not_take_is_described_again() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    answered("retyped", &config).unwrap();
    // text, then jsonb: a document is refused for the first and not the second
    stand.world().parameter = 3802;
    let document = args(json!({"name": {"a": 1}}));
    call("retyped", &config, &document, false).unwrap();
    assert_eq!(stand.runs(), 2);
    // one that was described in this call is not asked for again
    stand.world().parameter = 25;
    stand.last_of_each();
    let why = call("described_now", &config, &document, false).unwrap_err().error;
    assert!(why.contains("write {name}::jsonb"), "{why}");
    assert_eq!(stand.last_of_each(), ["insert into t values ($1)"]);
}

#[test]
fn the_call_of_an_approved_action_is_described_and_sent_once() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({}));
    answered("acted", &config).unwrap();
    stand.world().parameter = 23;
    stand.world().faults.push_back(Fault::Refused("22P02"));
    let failure = call("acted", &config, &named(), true).unwrap_err();
    assert_eq!(failure.code.as_deref(), Some("22P02"));
    assert_eq!(stand.runs(), 2);
    let world = stand.world();
    assert_eq!(world.opened, 2);
    assert_eq!(world.said.last().unwrap().0, 1, "on a connection of its own");
    drop(world);
    // and that connection is not kept
    assert_eq!(stand.closed(1), 1);
    // a table that changes while it is called: nothing of it was written, and
    // it is committed once
    stand.world().said.clear();
    stand.world().changes.push_back(25);
    call("acted", &config, &args(json!({"name": "7"})), true).unwrap();
    let insert = "insert into t values ($1)";
    assert_eq!(stand.last_of_each(), [insert, insert, "rollback", insert, insert, "commit"]);
}

#[test]
fn an_act_takes_the_place_of_an_idle_connection() {
    let stand = Stand::new();
    let config = stand.config(json!(WRITE), json!({"CONNECTIONS_MAX": 1, "TIMEOUT_MS": 2000}));
    answered("full", &config).unwrap();
    call("full", &config, &named(), true).unwrap();
    assert_eq!(stand.closed(2), 2);
}

#[test]
fn the_test_describes_and_runs_nothing() {
    let stand = Stand::new();
    let config = stand.config(json!([READ, "insert into t values ({o.id})"]), json!({}));
    let said = probe("probed", &config).unwrap();
    assert_eq!(
        said,
        "PostgreSQL 17.11, as play on play, without TLS; takes name (text), o.id (text); \
         statement 1 gives id (int4), name (text); statement 2 gives no rows"
    );
    assert_eq!(stand.runs(), 0);
}

// ── a flow, through the engine ──

/// A project whose service `orders` is on `stand`.
fn project(stand: &Stand, name: &str, lines: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-sql-{name}-{}", std::process::id()));
    std::fs::create_dir_all(root.join("services")).unwrap();
    let file = format!(
        "driver \"sql-rpc\"\nURL = \"postgres://127.0.0.1:{}/play\"\nUSERNAME = \"play\"\nTLS = false\n{lines}",
        stand.port
    );
    std::fs::write(root.join("services").join("orders.vjs"), file).unwrap();
    root
}

#[test]
fn a_flow_reads_rows_and_catches_by_the_code() {
    use crate::vjs::{parse, run, Engine};
    let stand = Stand::new();
    let root = project(&stand, "flow", &format!("SQL = \"{WRITE}\"\nWHEN_DOWN = \"dead-letter\"\n"));
    let mut engine = Engine::live(root, "default".into());
    let prog = parse(
        "try:\n    o = invoke orders(name: event.name)\n    emit \"vx.ok\", {n: o.count}\ncatch e:\n    emit \"vx.no\", {code: e.code, status: e.status}\nend\n",
    )
    .unwrap();
    let ctx = run(&prog, &json!({"name": "a"}), &mut engine).unwrap();
    assert_eq!(ctx.emits, [("vx.ok".to_string(), json!({"n": 1}))]);
    stand.world().faults.push_back(Fault::Refused("23505"));
    let ctx = run(&prog, &json!({"name": "a"}), &mut engine).unwrap();
    assert_eq!(ctx.emits, [("vx.no".to_string(), json!({"code": "23505", "status": null}))]);
}

#[test]
fn a_check_of_a_flow_says_what_the_service_does_not_take() {
    use crate::vjs::{parse, Engine};
    let stand = Stand::new();
    let root = project(&stand, "check", &format!("SQL = \"{READ}\"\n"));
    let mut engine = Engine::shadow(root.clone(), "default".into());
    let problems = |engine: &mut Engine, args: &str| {
        engine.check_invokes(&parse(&format!("o = invoke orders({args})\n")).unwrap())
    };
    assert_eq!(problems(&mut engine, "name: event.n"), Vec::<String>::new());
    assert_eq!(problems(&mut engine, "nom: event.n"), ["invoke orders: the argument nom appears nowhere in its SQL"]);
    assert_eq!(problems(&mut engine, ""), ["invoke orders: its SQL names {name}, which is no argument of the call"]);
    assert_eq!(engine.service_makes("orders").unwrap(), ["rows", "count"]);
    // a run that is shown says so too, and calls nothing
    let prog = parse("o = invoke orders(nom: 1)\n").unwrap();
    let why = crate::vjs::run(&prog, &json!({}), &mut engine).err().unwrap();
    assert!(why.contains("the argument nom appears nowhere in its SQL"), "{why}");
    assert_eq!(stand.world().opened, 0);
    // what the file itself says wrong is said at the check
    std::fs::write(root.join("services").join("orders.vjs"), "driver \"sql-rpc\"\nURL = \"postgres://u@h/db\"\nUSERNAME = \"u\"\nSQL = \"select 1\"\n").unwrap();
    let said = problems(&mut Engine::shadow(root, "default".into()), "");
    assert!(said[0].starts_with("invoke orders: URL holds a user or a password"), "{said:?}");
}

#[test]
fn a_manifest_alone_is_checked_and_reads_is_written_once() {
    use crate::connectors::manifest::check_source;
    use crate::tool_reach::reads_claim;
    let file = |lines: &str| format!("driver \"sql-rpc\"\nURL = \"postgres://h/db\"\nUSERNAME = \"u\"\n{lines}\n");
    assert_eq!(check_source(&file("SQL = \"select {a}\"")), Ok(()));
    assert_eq!(check_source(&file("SQL = [\"select 1\", \"select '{a}'\"]")).unwrap_err(), "SQL, statement 2: between quotes this is a text, and not the value of a: write {a} without the quotes");
    assert!(check_source(&file("SQL = \"set x = 1\"")).unwrap_err().starts_with("SQL: set: it would last"));
    assert!(check_source(&file("")).unwrap_err().starts_with("SQL is needed"));
    assert!(check_source(&file("SQL = \"select 1\"\nROWS_MAX = 0")).is_err());
    assert!(check_source(&file("SQL = \"select 1\"\nHEADERS = {a: \"b\"}")).unwrap_err().contains("no setting of sql-rpc"));
    let claim = |lines: &str| reads_claim(&crate::vjs::parse(&file(lines)).unwrap());
    assert_eq!(claim("SQL = \"delete from t\"\nREADS = true"), Some(Ok(())));
    assert_eq!(claim("SQL = \"select 1\""), None);
    for lines in ["READS = \"true\"", "READS = 1 == 1"] {
        assert!(claim(lines).unwrap().is_err(), "{lines}");
    }
}
