//! The service against a real Postgres, through a flow's runs. The tests are
//! ignored: they need `VEJAS_TEST_POSTGRES`
//! (`postgres://user:password@host:port/database`, a user that may create
//! schemas), and are run with `--ignored`. Each works in a schema of its own.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::super::client::{Connection, Described, Place, Work};
use super::*;
use crate::vjs::{parse, run, Engine};

pub(in super::super) fn server() -> url::Url {
    let given = std::env::var("VEJAS_TEST_POSTGRES").expect("VEJAS_TEST_POSTGRES");
    url::Url::parse(&given).expect("an address postgres://user:password@host:port/database")
}

/// A schema of one test, and a project whose services are on it.
pub(in super::super) struct Db {
    pub(in super::super) schema: String,
    admin: Connection,
    root: PathBuf,
}

impl Db {
    /// With a table `t (id int primary key, v text)`.
    pub(in super::super) fn new(name: &str) -> Db {
        let at = server();
        let place = Place {
            host: at.host_str().unwrap().to_string(),
            port: at.port().unwrap_or(5432),
            database: at.path().trim_start_matches('/').to_string(),
            user: at.username().to_string(),
            password: at.password().unwrap_or_default().to_string(),
            tls: None,
            name: format!("sqlrpc_{name}_admin"),
        };
        let admin = Connection::open(&place, Instant::now() + Duration::from_secs(30)).unwrap_or_else(|e| panic!("{e}"));
        let schema = format!("sqlrpc_{name}_{}", std::process::id());
        let root = std::env::temp_dir().join(format!("vejas-{schema}"));
        std::fs::create_dir_all(root.join("services")).unwrap();
        let mut db = Db { schema, admin, root };
        db.sql(&format!("drop schema if exists {} cascade", db.schema));
        db.sql(&format!("create schema {}", db.schema));
        db.sql("create table $s.t (id int primary key, v text)");
        db
    }

    /// Runs one statement, `$s` being the schema.
    pub(in super::super) fn sql(&mut self, text: &str) -> Vec<Vec<Option<String>>> {
        let text = text.replace("$s", &self.schema);
        let until = Instant::now() + Duration::from_secs(30);
        let described = self.admin.describe(&text, until).unwrap_or_else(|e| panic!("{text}: {e}"));
        let work = [Work { text, isolates: false, described, values: vec![], rows_max: Some(1000), least: 0 }];
        let done = self.admin.transaction(false, 0, &work, until).unwrap_or_else(|e| panic!("{e}"));
        done.expect("what was described").remove(0).rows
    }

    fn count(&mut self) -> String {
        self.sql("select count(*) from $s.t")[0][0].clone().unwrap()
    }

    /// Writes the file of the service `service`, at `address` or else on the
    /// server. `lines`: its `SQL` and more, `$s` being the schema.
    fn declare(&self, service: &str, address: Option<u16>, lines: &str) {
        let at = server();
        let host = match address {
            Some(port) => format!("127.0.0.1:{port}"),
            None => format!("{}:{}", at.host_str().unwrap(), at.port().unwrap_or(5432)),
        };
        let file = format!(
            "driver \"sql-rpc\"\nURL = \"postgres://{host}{}\"\nUSERNAME = \"{}\"\nPASSWORD = \"{}\"\nTLS = false\n{}\n",
            at.path(),
            at.username(),
            at.password().unwrap_or_default(),
            lines.replace("$s", &self.schema)
        );
        std::fs::write(self.root.join("services").join(format!("{service}.vjs")), file).unwrap();
    }

    /// The file of `service`, for another user.
    fn as_user(&self, service: &str, user: &str, password: &str) {
        let (at, file) = (server(), self.root.join("services").join(format!("{service}.vjs")));
        let written = std::fs::read_to_string(&file).unwrap();
        let changed = written
            .replace(&format!("USERNAME = \"{}\"", at.username()), &format!("USERNAME = \"{user}\""))
            .replace(&format!("PASSWORD = \"{}\"", at.password().unwrap_or_default()), &format!("PASSWORD = \"{password}\""));
        assert_ne!(written, changed);
        std::fs::write(file, changed).unwrap();
    }

    fn engine(&self) -> Engine {
        Engine::live(self.root.clone(), "default".into())
    }

    /// The declaration of `service` as a call has it.
    fn config(&self, service: &str) -> Config {
        let src = std::fs::read_to_string(self.root.join("services").join(format!("{service}.vjs"))).unwrap();
        let prog = parse(&src).unwrap();
        let mut engine = self.engine();
        crate::connectors::manifest::read(&prog, "sql-rpc", &SQL_RPC, &mut engine).unwrap().unwrap()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let drop = format!("drop schema if exists {} cascade", self.schema);
        let until = Instant::now() + Duration::from_secs(30);
        let described = Described { parameters: vec![], columns: vec![] };
        let work = [Work { text: drop, isolates: false, described, values: vec![], rows_max: Some(1), least: 0 }];
        let _ = self.admin.transaction(false, 10_000, &work, until);
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn emitted(engine: &mut Engine, flow: &str, event: Value) -> Vec<(String, Value)> {
    run(&parse(flow).unwrap(), &event, engine).unwrap_or_else(|e| panic!("{e}")).emits
}

fn args(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap()
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_flow_reads_writes_a_list_and_catches_a_duplicate_by_its_code() {
    let mut db = Db::new("flow");
    db.declare(
        "add",
        None,
        "SQL = [\"insert into $s.t values ({id}, {v?})\", \"insert into $s.t values ({id} + 100, {v?}) returning id\"]\nWHEN_DOWN = \"dead-letter\"",
    );
    db.declare("look", None, "SQL = \"select id, v from $s.t where id = {order.id}\"\nREADS = true");
    let flow = r#"try:
    w = invoke add(id: event.id, v: event.v)
    r = invoke look(order: event)
    emit "vx.ok", {made: w.results, rows: r.rows, count: r.count}
catch e:
    emit "vx.no", {code: e.code, status: e.status, why: e.error}
end
"#;
    let mut engine = db.engine();
    let emits = emitted(&mut engine, flow, json!({"id": 1, "v": "a"}));
    let made = json!([{"rows": [], "count": 1}, {"rows": [{"id": 101}], "count": 1}]);
    assert_eq!(emits, [("vx.ok".into(), json!({"made": made, "rows": [{"id": 1, "v": "a"}], "count": 1}))]);
    let emits = emitted(&mut engine, flow, json!({"id": 1, "v": "b"}));
    let why = "add: Postgres 23505: duplicate key value violates unique constraint \"t_pkey\"";
    assert_eq!(emits, [("vx.no".into(), json!({"code": "23505", "status": null, "why": why}))]);
    // one transaction: the first statement of a list is undone with the second
    db.sql("insert into $s.t values (102, 'taken')");
    let emits = emitted(&mut engine, flow, json!({"id": 2, "v": "c"}));
    assert_eq!(emits[0].1["code"], "23505");
    assert_eq!(db.count(), "3");
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_server_refuses_what_a_reading_service_writes_and_too_many_rows_write_nothing() {
    let mut db = Db::new("reads");
    db.declare("wrong", None, "SQL = \"insert into $s.t values ({id}, 'x')\"\nREADS = true");
    db.declare("many", None, "SQL = \"insert into $s.t select g, 'x' from generate_series(1, {n}::int) g returning id\"\nROWS_MAX = 3");
    let refused = call("live_wrong", &db.config("wrong"), &args(json!({"id": 1})), false).unwrap_err();
    assert_eq!((refused.code.as_deref(), refused.retry, refused.left), (Some("25006"), true, false));
    let refused = call("live_many", &db.config("many"), &args(json!({"n": 4})), false).unwrap_err();
    assert_eq!(refused.error, "more than 3 rows: add a limit to the statement, or raise ROWS_MAX");
    assert_eq!(db.count(), "0");
    let answer = call("live_many", &db.config("many"), &args(json!({"n": 3})), false).unwrap();
    assert_eq!((answer["count"].clone(), db.count()), (json!(3), "3".into()));
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_column_whose_type_changed_is_described_again() {
    let mut db = Db::new("retyped");
    db.declare("add", None, "SQL = \"insert into $s.t values ({id}, {v}) returning v\"");
    let config = db.config("add");
    let added = |id: u32, v: Value, acts: bool| call("live_retyped", &config, &args(json!({"id": id, "v": v})), acts);
    assert_eq!(added(1, json!("a"), false).unwrap()["rows"], json!([{"v": "a"}]));
    db.sql("alter table $s.t alter column v type jsonb using to_jsonb(v)");
    assert_eq!(added(2, json!({"a": [1]}), false).unwrap()["rows"], json!([{"v": {"a": [1]}}]));
    db.sql("alter table $s.t alter column v type int using 0");
    assert_eq!(added(3, json!(7), false).unwrap()["rows"], json!([{"v": 7}]));
    // an approved action describes on a connection of its own
    db.sql("alter table $s.t alter column v type text");
    assert_eq!(added(4, json!("b"), true).unwrap()["rows"], json!([{"v": "b"}]));
    assert_eq!(db.count(), "4");
}

/// What a call stores and gives back on a connection that described the
/// statement before its column changed is what one on a new connection does.
/// A session that stayed open remembers the types of its functions: the
/// server answers each of their calls by an internal error once a type is made
/// again.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_type_that_was_made_again_is_found_by_the_next_call() {
    let mut db = Db::new("again");
    let make = "create type $s.state as enum ('new')";
    db.sql(make);
    db.sql(
        "create function $s.put(n int) returns text language plpgsql as 'declare s $s.state := ''new''; begin insert into \
         $s.t values (n, s::text); return s::text; end'",
    );
    db.declare("put", None, "SQL = \"select $s.put({n}::int) as s\"");
    let config = db.config("put");
    for n in 1..4 {
        let answer = call("live_again", &config, &args(json!({"n": n})), false).unwrap_or_else(|e| panic!("{n}: {}", e.error));
        assert_eq!(answer["rows"], json!([{"s": "new"}]));
        assert_eq!(db.count(), n.to_string());
        db.sql("drop type $s.state");
        db.sql(make);
    }
}

/// The role takes one connection at once: each service has it in its turn.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_server_without_room_takes_the_call_of_each_service() {
    let mut db = Db::new("room");
    let role = format!("{}_one", db.schema);
    db.sql(&format!("drop role if exists {role}"));
    db.sql(&format!("create role {role} login password 'one-only' connection limit 1"));
    db.sql(&format!("grant usage on schema $s to {role}"));
    db.sql(&format!("grant select, insert on $s.t to {role}"));
    let services = ["a", "b", "c"].map(|service| {
        db.declare(service, None, "SQL = \"insert into $s.t values ({n}, 'a')\"\nTIMEOUT_MS = 3000");
        db.as_user(service, &role, "one-only");
        (format!("live_room_{service}"), db.config(service))
    });
    for n in 0..9 {
        let (service, config) = &services[n % 3];
        call(service, config, &args(json!({"n": n})), false).unwrap_or_else(|e| panic!("{n}: {}", e.error));
    }
    assert_eq!(db.count(), "9");
    for (service, _) in &services {
        pool::aged(service, pool::IDLE);
    }
    db.sql(&format!("drop owned by {role}"));
    db.sql(&format!("drop role {role}"));
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_value_that_is_a_small_language_is_refused_for_good() {
    let db = Db::new("words");
    db.declare("find", None, "SQL = \"select count(*) as n from $s.t where to_tsvector('simple', v) @@ {q}::tsquery\"");
    let config = db.config("find");
    let found = |q: &str| call("live_words", &config, &args(json!({"q": q})), false);
    assert_eq!(found("a & b").unwrap_or_else(|e| panic!("{}", e.error))["rows"], json!([{"n": 0}]));
    let error = found("a b").unwrap_err();
    assert_eq!((error.code.as_deref(), error.retry), (Some("42601"), false), "{}", error.error);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_value_is_written_as_the_type_that_its_column_has() {
    let mut db = Db::new("types");
    db.declare("keep", None, "SQL = \"insert into $s.m (id, v) values ({id}, {v}) returning v\"");
    let config = db.config("keep");
    for (n, (before, after, value)) in [
        ("int", "text", json!("01230")),
        ("bigint", "varchar(20)", json!("0033612345678")),
        ("date", "timestamptz", json!("2026-12-28T10:15:00.000Z")),
        ("date", "timestamp", json!("2026-12-28T10:15:00.000")),
        ("real", "double precision", json!(1234567.891)),
        ("real", "numeric(14,3)", json!(1234567.891)),
        ("timestamptz", "text", json!("2026-12-28T10:15:00+02:00")),
        ("numeric(10,2)", "text", json!(12.5)),
        ("numeric(10,2)", "int", json!(12.5)),
        ("double precision", "int", json!(12.5)),
        ("jsonb", "text", json!("abc")),
        ("boolean", "text", json!("yes")),
        ("char(8)", "text", json!("ab  ")),
        ("timestamp(0)", "timestamp", json!("2026-12-28T10:15:00.789")),
        ("int", "bigint", json!(3_000_000_000u64)),
        ("varchar(5)", "text", json!("abcdefgh")),
        ("text", "bytea", json!("AP8=")),
        ("text[]", "text", json!(["a"])),
        ("text", "int[]", json!([1, 2])),
    ]
    .into_iter()
    .enumerate()
    {
        db.sql(&format!("create table $s.m (id int, v {before})"));
        let (kept, new) = (format!("live_kept_{n}"), format!("live_new_{n}"));
        call(&kept, &config, &args(json!({"id": 0, "v": null})), false).unwrap_or_else(|e| panic!("{}", e.error));
        db.sql(&format!("alter table $s.m alter column v type {after} using null"));
        let given = |service: &str| {
            let answer = call(service, &config, &args(json!({"id": 1, "v": value})), false);
            answer.map(|answer| answer["rows"].clone()).map_err(|failure| failure.error)
        };
        let case = format!("{before} to {after}, {value}");
        let (now, then) = (given(&kept), given(&new));
        assert_eq!(now, then, "{case}");
        let stored = db.sql("select distinct v::text from $s.m where id > 0");
        assert_eq!(stored.len(), usize::from(now.is_ok()), "{case}: {stored:?}");
        db.sql("drop table $s.m");
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_domain_is_what_it_is_over_and_an_array_is_a_list() {
    let mut db = Db::new("domains");
    for made in [
        "create domain $s.amount as numeric check (value >= 0)",
        "create domain $s.price as $s.amount",
        "create domain $s.raw as bytea",
        "create domain $s.doc as jsonb",
        "create domain $s.small as int",
        "create domain $s.words as text[]",
        "create type $s.status as enum ('new', 'in hand')",
        "create type $s.pair as (a int, b text)",
        "create table $s.d (a $s.amount, p $s.price, r $s.raw, d $s.doc, i $s.small, w $s.words, \
         s $s.status, l $s.status[], m $s.amount[], c $s.pair, b box[])",
    ] {
        db.sql(made);
    }
    db.declare("all", None, "SQL = \"insert into $s.d values ({a}, {p}, {r}, {d}, {i}, {w}, {s}, {l}, {m}, {c}, {b}) returning *\"");
    let config = db.config("all");
    let mut given = args(json!({
        "a": 12.5, "p": 3, "r": "AP8=", "d": {"a": [1, null]}, "i": 5.0, "w": ["a", null, "b c"], "s": "in hand",
        "l": ["new", "in hand", null], "m": [1.5, 2], "c": "(1,x)", "b": "{(1,1),(0,0)}",
    }));
    let mut row = Value::Object(given.clone());
    row["i"] = json!(5);
    for service in ["live_all", "live_all", "live_again"] {
        let answer = call(service, &config, &given, false).unwrap_or_else(|e| panic!("{}", e.error));
        assert_eq!(answer["rows"], json!([row]));
    }
    let said = probe("all", &config).unwrap();
    for part in [".amount, read as numeric), p (", ".words, read as text[]), s (", ".status[], read as text[]), m ("] {
        assert!(said.contains(part), "{part}: {said}");
    }
    let mut refused = |name: &str, value: Value| {
        let before = given.insert(name.into(), value);
        let failure = call("live_all", &config, &given, false).unwrap_err();
        given.insert(name.into(), before.unwrap());
        (failure.code, failure.error)
    };
    assert_eq!(refused("a", json!(-1)).0.as_deref(), Some("23514"));
    assert_eq!(refused("r", json!("?")).1, "{r} is no base64: a bytea takes the base64 of its bytes");
    assert_eq!(refused("b", json!(["(1,1),(0,0)"])).1, "{b} is a list: the statement takes one value there, as its text");
    assert_eq!(db.sql("select count(*) from $s.d")[0][0].as_deref(), Some("3"));
}

/// What a date, a time or a timestamp would drop is refused, and what the
/// refusal says to write keeps it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn an_instant_is_cut_only_where_the_statement_says_so() {
    let mut db = Db::new("dates");
    db.sql("create table $s.w (d date, t time, l timestamp, u timestamptz)");
    db.declare("plain", None, "SQL = \"insert into $s.w values ({d?}, {t?}, {l?}, {u?})\"");
    let config = db.config("plain");
    let instant = json!("2026-12-29T00:30:00+01:00");
    for (given, says) in [
        (json!({"d": instant}), "write ({d}::timestamptz at time zone 'UTC')::date"),
        (json!({"t": instant}), "write {t}::timestamptz::time"),
        (json!({"l": instant}), "write {l}::timestamptz"),
        (json!({"u": 1_798_500_600}), "write to_timestamp({u})"),
    ] {
        let failure = call("live_plain", &config, &args(given), false).unwrap_err();
        assert!(failure.error.contains(says) && !failure.retry && !failure.left, "{}", failure.error);
    }
    assert_eq!(db.sql("select count(*) from $s.w")[0][0].as_deref(), Some("0"));
    db.declare(
        "told",
        None,
        "SQL = \"insert into $s.w values (({d}::timestamptz at time zone 'Europe/Paris')::date, {t}::timestamptz::time, \
         {l}::timestamptz, to_timestamp({u})) returning *\"",
    );
    let given = args(json!({"d": instant, "t": instant, "l": instant, "u": 1_798_500_600}));
    let answer = call("live_told", &db.config("told"), &given, false).unwrap_or_else(|e| panic!("{}", e.error));
    let row = json!({
        "d": "2026-12-29", "t": "23:30:00", "l": "2026-12-28T23:30:00.000", "u": "2026-12-28T23:30:00.000Z",
    });
    assert_eq!(answer["rows"], json!([row]));
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn an_answer_that_is_too_long_is_refused_and_the_service_serves_on() {
    let db = Db::new("long");
    db.declare(
        "long",
        None,
        "SQL = \"select repeat('x', {n}::int) as x from generate_series(1, {rows}::int)\"\nREADS = true",
    );
    let config = db.config("long");
    let asked = |n: u32, rows: u32| call("live_long", &config, &args(json!({"n": n, "rows": rows})), false);
    // a row longer than any message may be, and nine that are too many
    for (n, rows) in [(70_000_000, 1), (1 << 20, 9)] {
        let failure = asked(n, rows).unwrap_err();
        assert_eq!(failure.error, "the answer is more than 8388608 bytes: select fewer rows or columns; nothing is written");
        assert!(!failure.retry && !failure.left && !failure.timed_out);
        assert_eq!(asked(2, 1).unwrap()["rows"], json!([{"x": "xx"}]));
    }
}

/// The statement that says how a transaction is isolated comes before any
/// query, those of the runtime included.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_first_statement_of_a_list_may_say_its_isolation() {
    let db = Db::new("isolated");
    for (name, mode, reads) in [
        ("repeatable read", "isolation level repeatable read", true),
        ("serializable", "isolation level serializable, read only, deferrable", true),
        ("serializable", "isolation level serializable", false),
    ] {
        db.declare(
            "level",
            None,
            &format!("SQL = [\"set transaction {mode}\", \"select current_setting('transaction_isolation') as level\"]\nREADS = {reads}"),
        );
        let answer = call("live_level", &db.config("level"), &Map::new(), false).unwrap_or_else(|e| panic!("{mode}: {}", e.error));
        assert_eq!(answer["results"][1]["rows"], json!([{"level": name}]), "{mode}");
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_server_stops_a_statement_at_the_calls_time() {
    let mut db = Db::new("slow");
    db.declare("slow", None, "SQL = \"insert into $s.t select 1, pg_sleep(20)::text\"\nTIMEOUT_MS = 500");
    let began = Instant::now();
    let stopped = call("live_slow", &db.config("slow"), &Map::new(), false).unwrap_err();
    assert!(stopped.error.starts_with("timeout after 500 ms: Postgres 57014"), "{}", stopped.error);
    assert_eq!((stopped.timed_out, stopped.retry, stopped.left), (true, true, false));
    assert!(began.elapsed() < Duration::from_millis(1500), "{:?}", began.elapsed());
    assert_eq!(db.count(), "0");
}

/// A statement of the declaration does not take back what `READS` says.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_service_that_reads_cannot_make_itself_write() {
    let mut db = Db::new("stays_reading");
    let write = "insert into $s.t values (1, 'x')";
    for (name, first) in [
        ("switch", "set local transaction_read_only = off"),
        ("mode", "set transaction read write"),
        ("config", "select set_config('transaction_read_only', 'off', true)"),
    ] {
        db.declare(name, None, &format!("SQL = [\"{first}\", \"{write}\"]\nREADS = true"));
        let refused = call("live_reads", &db.config(name), &Map::new(), false).unwrap_err();
        assert_eq!(refused.code.as_deref(), Some("25001"), "{name}: {}", refused.error);
        assert!(!refused.left, "{name}");
    }
    db.declare("alone", None, &format!("SQL = \"{write}\"\nREADS = true"));
    let refused = call("live_reads", &db.config("alone"), &Map::new(), false).unwrap_err();
    assert_eq!(refused.code.as_deref(), Some("25006"), "{}", refused.error);
    assert_eq!(db.count(), "0");
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_test_of_a_declaration_says_what_it_takes_and_gives_and_runs_nothing() {
    let mut db = Db::new("probe");
    db.declare("add", None, "SQL = \"insert into $s.t values ({id}, {v}) returning id, now() as at\"");
    let said = probe("add", &db.config("add")).unwrap();
    assert!(said.starts_with("PostgreSQL 1"), "{said}");
    assert!(said.ends_with(", without TLS; takes id (int4), v (text); gives id (int4), at (timestamptz)"), "{said}");
    assert_eq!(db.count(), "0");
    db.declare("gone", None, "SQL = \"select nope from $s.t\"");
    assert!(probe("gone", &db.config("gone")).unwrap_err().starts_with("Postgres 42703"));
}

/// What is done to one connection with the server.
pub(in super::super) enum Way {
    /// It is closed as soon as it is open.
    Closed,
    /// It is closed when the client sends this text, which the server gets.
    /// Nothing of its answer passes.
    After(&'static str),
    /// The same, and the server does not get it.
    Before(&'static str),
}

/// Passes bytes between a client and the server, until it is stopped: then
/// nothing listens, and every connection is closed.
pub(in super::super) struct Proxy {
    pub(in super::super) port: u16,
    /// What is done to the next connections, in their order.
    pub(in super::super) ways: Arc<Mutex<VecDeque<Way>>>,
    stopped: Arc<AtomicBool>,
    sockets: Arc<Mutex<Vec<TcpStream>>>,
}

/// Passes the bytes of one side to the other. `over` is of both: it is set
/// before the last of them leave, and nothing passes back then.
fn pass(mut from: TcpStream, mut to: TcpStream, way: Option<Way>, over: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let mut bytes = [0; 4096];
        while let Ok(n @ 1..) = from.read(&mut bytes) {
            let sends = |text: &str| bytes[..n].windows(text.len()).any(|part| part == text.as_bytes());
            let last = matches!(way, Some(Way::After(text)) if sends(text));
            if over.fetch_or(last, Ordering::SeqCst) || matches!(way, Some(Way::Before(text)) if sends(text)) {
                break;
            }
            if to.write_all(&bytes[..n]).is_err() || last {
                break;
            }
        }
        for socket in [from, to] {
            let _ = socket.shutdown(Shutdown::Both);
        }
    });
}

impl Proxy {
    pub(in super::super) fn new() -> Proxy {
        let at = server();
        let to = format!("{}:{}", at.host_str().unwrap(), at.port().unwrap_or(5432));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let proxy = Proxy { port, ways: Arc::default(), stopped: Arc::default(), sockets: Arc::default() };
        let (ways, stopped, sockets) = (proxy.ways.clone(), proxy.stopped.clone(), proxy.sockets.clone());
        std::thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let Ok((client, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                client.set_nonblocking(false).unwrap();
                let way = ways.lock().unwrap().pop_front();
                if matches!(way, Some(Way::Closed)) {
                    continue;
                }
                let server = TcpStream::connect(&to).unwrap();
                let mut all = sockets.lock().unwrap();
                all.push(client.try_clone().unwrap());
                all.push(server.try_clone().unwrap());
                let over = Arc::new(AtomicBool::new(false));
                pass(client.try_clone().unwrap(), server.try_clone().unwrap(), way, over.clone());
                pass(server, client, None, over);
            }
        });
        proxy
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.cut();
        std::thread::sleep(Duration::from_millis(50));
    }

    /// Ends the connections that are open.
    pub(in super::super) fn cut(&self) {
        for socket in self.sockets.lock().unwrap().drain(..) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_flow_holds_on_a_server_that_stopped() {
    let mut db = Db::new("stopped");
    let proxy = Proxy::new();
    db.declare("add", Some(proxy.port), "SQL = \"insert into $s.t values ({id}, 'x')\"\nTIMEOUT_MS = 2000");
    let flow = "try:\n    o = invoke add(id: event.id)\n    emit \"vx.ok\", {n: o.count}\ncatch e:\n    emit \"vx.no\", {why: e.error}\nend\n";
    let mut engine = db.engine();
    engine.delivered(Some(1));
    assert_eq!(emitted(&mut engine, flow, json!({"id": 1})), [("vx.ok".into(), json!({"n": 1}))]);
    proxy.stop();
    // twice: on the connection that was kept, then with none to be had
    for id in [2, 3] {
        let why = run(&parse(flow).unwrap(), &json!({"id": id}), &mut engine).err().expect("the run fails");
        assert!(why.starts_with("add: Postgres at 127.0.0.1:"), "{why}");
        let failure = engine.take_failure().unwrap();
        assert!(failure.holds() && failure.code.is_none(), "{why}");
    }
    assert_eq!(db.count(), "1");
}
