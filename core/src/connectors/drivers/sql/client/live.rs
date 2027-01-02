//! The client against a real Postgres. The tests are ignored: they need
//! `VEJAS_TEST_POSTGRES`, the address of a database whose user may create
//! schemas and roles (`postgres://user:password@host:port/database`), and are
//! run with `--ignored`. Each works in a schema of its own, which it drops.

use std::time::{Duration, Instant};

use super::*;

const INT4: u32 = 23;
const TEXT: u32 = 25;

/// A database's address, as the variables give it.
#[derive(Clone)]
struct At {
    host: String,
    port: u16,
    user: String,
    password: String,
    database: String,
}

fn at(url: &str) -> At {
    let url = url::Url::parse(url).expect("an address postgres://user:password@host:port/database");
    At {
        host: url.host_str().unwrap().to_string(),
        port: url.port().unwrap_or(5432),
        user: url.username().to_string(),
        password: url.password().unwrap_or_default().to_string(),
        database: url.path().trim_start_matches('/').to_string(),
    }
}

fn server() -> At {
    at(&std::env::var("VEJAS_TEST_POSTGRES").expect("VEJAS_TEST_POSTGRES"))
}

fn place(at: &At, name: &str) -> Place {
    Place {
        host: at.host.clone(),
        port: at.port,
        database: at.database.clone(),
        user: at.user.clone(),
        password: at.password.clone(),
        tls: None,
        name: name.to_string(),
    }
}

fn within(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn soon() -> Instant {
    within(60_000)
}

fn open(at: &At, name: &str) -> Connection {
    Connection::open(&place(at, name), soon()).unwrap_or_else(|e| panic!("{e}"))
}

fn refused(place: &Place) -> Error {
    match Connection::open(place, soon()) {
        Ok(_) => panic!("it connected"),
        Err(e) => e,
    }
}

/// A statement, which `run` describes.
fn w(text: &str) -> Work {
    let described = Described { parameters: vec![], columns: vec![] };
    Work { text: text.into(), isolates: false, described, values: vec![], rows_max: Some(1000), least: 0 }
}

/// A statement that gives so many rows at most.
fn r(text: &str, rows_max: u32) -> Work {
    Work { rows_max: Some(rows_max), ..w(text) }
}

fn with(work: Work, values: &[Option<&str>]) -> Work {
    Work { values: values.iter().map(|v| v.map(str::to_string)).collect(), ..work }
}

/// Each statement described, then all of them run as one transaction.
fn run(c: &mut Connection, reads: bool, stop_ms: u64, work: &[Work], until: Instant) -> Result<Vec<Done>, Error> {
    let mut works = Vec::new();
    for one in work {
        let described = c.describe(&one.text, until)?;
        works.push(Work { text: one.text.clone(), isolates: false, described, values: one.values.clone(), rows_max: one.rows_max, least: 0 });
    }
    c.transaction(reads, stop_ms, &works, until).map(|done| done.expect("what was described"))
}

fn write(c: &mut Connection, work: &[Work]) -> Result<Vec<Done>, Error> {
    run(c, false, 0, work, soon())
}

fn read(c: &mut Connection, work: &[Work]) -> Result<Vec<Done>, Error> {
    run(c, true, 0, work, soon())
}

/// The rows of one query.
fn rows(c: &mut Connection, text: &str) -> Vec<Vec<Option<String>>> {
    read(c, &[r(text, 10_000)]).unwrap_or_else(|e| panic!("{text}: {e}")).remove(0).rows
}

/// The one value of one query.
fn one(c: &mut Connection, text: &str) -> String {
    rows(c, text)[0][0].clone().unwrap()
}

fn code(result: Result<Vec<Done>, Error>) -> (String, Kind, bool) {
    let error = result.expect_err("an error");
    (error.code.clone().unwrap_or_else(|| error.why.clone()), error.kind, error.left)
}

/// Waits until the session named `name` runs `pg_sleep`.
fn asleep(admin: &mut Connection, name: &str) -> String {
    let text = format!("select pid from pg_stat_activity where application_name = '{name}' and wait_event = 'PgSleep'");
    for _ in 0..500 {
        if let Some(row) = rows(admin, &text).first() {
            return row[0].clone().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("{name} never slept");
}

/// Waits until no session has the name `name`: what it was to do is done.
fn gone(admin: &mut Connection, name: &str) {
    let text = format!("select count(*) from pg_stat_activity where application_name = '{name}'");
    for _ in 0..1000 {
        if one(admin, &text) == "0" {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the session of {name} stays");
}

/// A schema of one test, with a table `t (id int primary key, v text)`.
struct Db {
    at: At,
    /// The schema's name, and what the test's sessions are named after.
    s: String,
    c: Connection,
}

impl Db {
    fn new(test: &str) -> Db {
        Db::on(server(), test)
    }

    fn on(at: At, test: &str) -> Db {
        let s = format!("sqlc_{test}_{}", std::process::id());
        let mut c = open(&at, &s);
        let make = [format!("create schema {s}"), format!("create table {s}.t (id int primary key, v text)")];
        write(&mut c, &make.map(|text| w(&text))).unwrap();
        Db { at, s, c }
    }

    fn run(&mut self, text: &str) {
        let text = text.replace("$s", &self.s);
        write(&mut self.c, &[w(&text)]).unwrap_or_else(|e| panic!("{text}: {e}"));
    }

    /// The rows of the table `t`.
    fn count(&mut self) -> u64 {
        one(&mut self.c, &format!("select count(*) from {}.t", self.s)).parse().unwrap()
    }

    /// A commit of a row of `t` takes `seconds` more.
    fn slow_commit(&mut self, seconds: &str) {
        self.run(&format!(
            "create function $s.nap() returns trigger language plpgsql as 'begin perform pg_sleep({seconds}); return null; end'"
        ));
        self.run("create constraint trigger nap after insert on $s.t deferrable initially deferred for each row execute function $s.nap()");
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let mut c = open(&self.at, "sqlc_drop");
        let _ = write(&mut c, &[w(&format!("drop schema {} cascade", self.s))]);
    }
}

/// To describe a statement that writes, the server waits for the lock of its
/// table. Its own limit ends that wait, and no process is left behind.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_description_that_waits_for_a_lock_is_ended_by_the_server() {
    let mut db = Db::new("locked");
    let (at, s) = (server(), db.s.clone());
    let mut holder = open(&at, &format!("{s}_holder"));
    let lock = format!("lock table {s}.t in share mode");
    let described = holder.describe(&lock, soon()).unwrap();
    holder.begin(60_000, &[Work { described, ..w(&lock) }], soon()).unwrap().expect("locked");
    let name = format!("{s}_asks");
    let writes = [format!("insert into {s}.t values ($1, $2)"), format!("update {s}.t set v = $1")];
    for statement in &writes {
        let mut c = open(&at, &name);
        let error = c.describe(statement, within(2_000)).expect_err("the table is locked");
        assert_eq!((error.code.as_deref(), error.kind), (Some("57014"), Kind::Down), "{error}");
        assert!(c.at_rest(), "the session serves again");
        drop(c);
        gone(&mut db.c, &name);
    }
    assert!(holder.undo(soon()));
    let mut c = open(&at, &name);
    for statement in &writes {
        c.describe(statement, within(2_000)).unwrap();
    }
    assert_eq!(db.count(), 0);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_statement_is_described_and_not_run() {
    let mut db = Db::new("describe");
    let s = db.s.clone();
    assert!(db.c.server().starts_with(char::is_numeric), "{}", db.c.server());
    let described = db.c.describe(&format!("insert into {s}.t values ($1, $2) returning id, v as text"), soon()).unwrap();
    assert_eq!(described.parameters, [INT4, TEXT]);
    assert_eq!(described.columns.iter().map(|c| (c.name.as_str(), c.oid)).collect::<Vec<_>>(), [("id", INT4), ("text", TEXT)]);
    assert_eq!(db.count(), 0);
    let none = db.c.describe(&format!("delete from {s}.t"), soon()).unwrap();
    assert_eq!((none.parameters.len(), none.columns.len()), (0, 0));
    let empty = db.c.describe("", soon()).unwrap();
    assert_eq!((empty.parameters.len(), empty.columns.len()), (0, 0));
    for (text, code) in [
        (format!("select nothing from {s}.t"), "42703"),
        (format!("select * from {s}.nothing"), "42P01"),
        ("select 1; select 2".to_string(), "42601"),
        ("select $2::int".to_string(), "42P18"),
    ] {
        let error = db.c.describe(&text, soon()).expect_err(&text);
        assert_eq!((error.code.as_deref(), error.kind, error.left), (Some(code), Kind::Down, false), "{text}");
        assert!(db.c.at_rest(), "{text}");
    }
}

/// One value of each type goes to the server as its text and comes back as
/// the server writes it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn values_go_and_come_as_their_texts() {
    let mut db = Db::new("types");
    let cases = [
        ("bool", "t"),
        ("int2", "-32768"),
        ("int4", "2147483647"),
        ("int8", "9007199254740993"),
        ("float4", "1.5"),
        ("float8", "-Infinity"),
        ("numeric", "123456789012345678901234567890.50"),
        ("json", r#"{"a": [1, null]}"#),
        ("jsonb", r#"{"a": "é\"\\"}"#),
        ("timestamptz", "2026-11-27 09:15:00.5+00"),
        ("timestamp", "2026-11-27 10:15:00.123456"),
        ("date", "0044-03-15 BC"),
        ("bytea", r"\x00ff"),
        ("int4[]", "{1,2,NULL}"),
        ("text[]", r#"{"a,b","c\"d",NULL,""}"#),
        ("text", " two\nlines, é 漢 🙂 \\ '\" "),
        ("text", ""),
        ("interval", "1 day 02:00:00"),
        ("uuid", "00000000-0000-0000-0000-000000000001"),
    ];
    for (kind, value) in cases {
        let text = format!("select $1::{kind} as one, null::{kind} as none");
        let described = db.c.describe(&text, soon()).unwrap();
        let work = with(r(&text, 1), &[Some(value)]);
        let done = read(&mut db.c, &[work]).unwrap_or_else(|e| panic!("{kind} {value}: {e}")).remove(0);
        assert_eq!(done.rows, [[Some(value.to_string()), None]], "{kind}");
        assert_eq!((done.columns[0].oid, done.count, done.more), (described.parameters[0], Some(1), false), "{kind}");
    }
    let said = read(&mut db.c, &[with(r("select $1::text is null", 1), &[None])]).unwrap();
    assert_eq!(said[0].rows[0][0].as_deref(), Some("t"));
    // a zero byte in a value is the server's to refuse
    let refused = read(&mut db.c, &[with(r("select $1::text", 1), &[Some("a\0b")])]);
    assert_eq!(code(refused), ("22021".into(), Kind::Fixed, false));
    let refused = read(&mut db.c, &[with(r("select $1::int4", 1), &[Some("one")])]);
    assert_eq!(code(refused), ("22P02".into(), Kind::Fixed, false));
    assert!(db.c.at_rest());
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn notices_an_empty_statement_and_rows_of_no_column() {
    let mut db = Db::new("odd");
    // more than a setting or two, among the answers
    let notices = "do $$ begin for i in 1..200 loop raise notice 'note %', i; end loop; end $$";
    let done = write(&mut db.c, &[w(notices), w("set application_name = 'sqlc_renamed'"), w("listen sqlc"), w("notify sqlc")]);
    assert_eq!(done.unwrap().len(), 4);
    assert!(db.c.at_rest());
    let mut c = open(&db.at, &db.s);
    let done = write(&mut c, &[w(""), w("-- nothing")]).unwrap();
    assert_eq!(done.iter().map(|d| (d.rows.len(), d.count)).collect::<Vec<_>>(), [(0, None), (0, None)]);
    let done = read(&mut c, &[r("select from generate_series(1, 3)", 10)]).unwrap();
    assert_eq!((done[0].rows.len(), done[0].count, done[0].more), (3, Some(3), false));
    assert!(done[0].rows.iter().all(Vec::is_empty));
    // rows of no column are counted too: more than it may, and nothing is written
    let insert = format!("insert into {}.t values (1, 'a')", db.s);
    let done = write(&mut c, &[w(&insert), r("select from generate_series(1, 5)", 2)]).unwrap();
    assert!(done[1].more);
    assert_eq!(db.count(), 0);
    assert!(c.at_rest());
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_count_of_each_command() {
    let mut db = Db::new("counts");
    let s = db.s.clone();
    db.run("create procedure $s.p(inout n int) language plpgsql as 'begin n := n + 1; end'");
    for (text, count) in [
        (format!("insert into {s}.t values (1, 'a'), (2, 'b')"), Some(2)),
        (format!("update {s}.t set v = 'c' returning id"), Some(2)),
        (format!("select id from {s}.t"), Some(2)),
        (format!("call {s}.p(4)"), None),
        ("show server_version".into(), None),
        ("explain select 1".into(), None),
        (format!("delete from {s}.t where id > 9"), Some(0)),
        (format!("create table {s}.u (id int)"), None),
    ] {
        let done = write(&mut db.c, &[r(&text, 10)]).unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(done[0].count, count, "{text}");
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn nothing_is_written_after_an_error() {
    let mut db = Db::new("errors");
    let s = db.s.clone();
    db.run("create table $s.u (id int unique deferrable initially deferred)");
    let first = w(&format!("insert into {s}.t values (1, 'a')"));
    let again = w(&format!("insert into {s}.t values (1, 'b')"));
    // at a statement, then at the commit
    let two = [first, again];
    assert_eq!(code(write(&mut db.c, &two)), ("23505".into(), Kind::Fixed, false));
    assert!(db.c.at_rest());
    let twice = w(&format!("insert into {s}.u values (1), (1)"));
    let insert = w(&format!("insert into {s}.t values (2, 'a')"));
    assert_eq!(code(write(&mut db.c, &[insert, twice])), ("23505".into(), Kind::Fixed, false));
    assert!(db.c.at_rest());
    assert_eq!(db.count(), 0);
    // the same after a statement that gives rows
    let returning = r(&format!("insert into {s}.t values (3, 'a') returning id"), 10);
    let again = w(&format!("insert into {s}.t values (3, 'b')"));
    assert_eq!(code(write(&mut db.c, &[returning, again])), ("23505".into(), Kind::Fixed, false));
    assert!(db.c.at_rest());
    let returning = r(&format!("insert into {s}.t values (4, 'a') returning id"), 10);
    let twice = w(&format!("insert into {s}.u values (2), (2)"));
    assert_eq!(code(write(&mut db.c, &[returning, twice])), ("23505".into(), Kind::Fixed, false));
    assert!(db.c.at_rest());
    assert_eq!(db.count(), 0);
    assert_eq!(one(&mut db.c, &format!("select count(*) from {s}.u")), "0");
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_read_writes_nothing() {
    let mut db = Db::new("readonly");
    let s = db.s.clone();
    db.run("create sequence $s.n");
    let insert = w(&format!("insert into {s}.t values (1, 'a')"));
    assert_eq!(code(read(&mut db.c, &[insert])), ("25006".into(), Kind::Down, false));
    let next = r(&format!("select nextval('{s}.n')"), 1);
    assert_eq!(code(read(&mut db.c, &[next])), ("25006".into(), Kind::Down, false));
    assert!(db.c.at_rest());
    assert_eq!(db.count(), 0);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn past_rows_max_nothing_is_written() {
    let mut db = Db::new("rows");
    let s = db.s.clone();
    let returning = format!("insert into {s}.t select g, 'a' from generate_series(1, 3) g returning id");
    let with_insert = format!("with x as ({returning}) select * from x");
    for text in [&returning, &with_insert] {
        let done = write(&mut db.c, &[r(text, 2)]).unwrap();
        assert_eq!((done[0].rows.len(), done[0].more), (2, true), "{text}");
        assert!(db.c.at_rest());
        assert_eq!(db.count(), 0, "{text}");
        // as many as it may
        let done = write(&mut db.c, &[r(text, 3)]).unwrap();
        assert_eq!((done[0].rows.len(), done[0].more, done[0].count), (3, false, Some(3)), "{text}");
        assert_eq!(db.count(), 3);
        let done = read(&mut db.c, &[r(&format!("select id from {s}.t order by id"), 2)]).unwrap();
        assert_eq!((done[0].rows.len(), done[0].more), (2, true));
        db.run("delete from $s.t");
    }
    // the second of two statements
    let one = r(&format!("insert into {s}.t values (9, 'a') returning id"), 1);
    let done = write(&mut db.c, &[one, r("select generate_series(1, 2)", 1)]).unwrap();
    assert!(!done[0].more && done[1].more);
    assert_eq!(db.count(), 0);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_server_stops_a_statement_that_takes_too_long() {
    let mut db = Db::new("stop");
    let s = db.s.clone();
    let stopped = ("57014".to_string(), Kind::Again, false);
    let nap = |seconds: &str| r(&format!("select pg_sleep({seconds})"), 1);
    // a statement, its rows
    assert_eq!(code(run(&mut db.c, true, 200, &[nap("3")], soon())), stopped);
    let slow_rows = r("select g, pg_sleep(0.05) from generate_series(1, 100) g", 1000);
    assert_eq!(code(run(&mut db.c, true, 300, &[slow_rows], soon())), stopped);
    // Postgres does not time the commit: the client leaves at its own limit,
    // and the server goes on
    db.slow_commit("1");
    let name = format!("{s}_commit");
    let works = [w(&format!("insert into {s}.t values (1, 'a')")), r(&format!("insert into {s}.t values (2, 'a') returning id"), 1)];
    for (i, work) in works.into_iter().enumerate() {
        let mut c = open(&db.at, &name);
        let error = run(&mut c, false, 200, &[work], within(500)).unwrap_err();
        assert!(error.left && error.code.is_none(), "{error}");
        gone(&mut db.c, &name);
        assert_eq!(db.count(), i as u64 + 1);
    }
    // each statement has its own time
    let three = [nap("0.3"), nap("0.3"), nap("0.3")];
    run(&mut db.c, true, 600, &three, soon()).unwrap();
    // what the session says does not hold inside
    db.run("set statement_timeout = '100ms'");
    run(&mut db.c, true, 2000, &[nap("0.3")], soon()).unwrap();
    run(&mut db.c, true, 0, &[nap("0.3")], soon()).unwrap();
    db.run("set statement_timeout = 0");
    assert_eq!(code(run(&mut db.c, true, 100, &[nap("1")], soon())), stopped);
    // the time of a whole transaction, which Postgres has from 17 on
    if db.c.server().split('.').next().unwrap().parse::<u32>().unwrap() >= 17 {
        db.run("set transaction_timeout = '100ms'");
        assert_eq!(code(run(&mut db.c, true, 0, &[nap("1")], soon())), ("25P04".into(), Kind::Again, false));
        assert!(!db.c.at_rest());
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_client_leaves_at_its_time_limit() {
    let mut db = Db::new("deadline");
    let s = db.s.clone();
    // the commit has not left, and nothing is written
    for reads in [true, false] {
        let name = format!("{s}_{reads}");
        let mut c = open(&db.at, &name);
        let mut work = vec![w("do $$ begin perform pg_sleep(2); end $$")];
        if !reads {
            work.insert(0, w(&format!("insert into {s}.t values (1, 'a')")));
        }
        let began = Instant::now();
        let error = run(&mut c, reads, 0, &work, within(300)).unwrap_err();
        assert!(began.elapsed() < Duration::from_millis(1500), "{:?}", began.elapsed());
        assert_eq!((error.kind, error.code.clone(), error.left), (Kind::Down, None, false), "{error}");
        assert!(!c.at_rest());
        gone(&mut db.c, &name);
        assert_eq!(db.count(), 0);
    }
}

/// A transaction that stays open until its caller ends it, by a commit, by a
/// rollback, or with its session; and what another session is told of it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_transaction_that_stays_open_and_how_it_ended() {
    let mut db = Db::new("opened");
    let s = db.s.clone();
    let name = format!("{s}_open");
    let mut c = open(&db.at, &name);
    let begin = |c: &mut Connection, text: &str| {
        let text = text.replace("$s", &s);
        let described = c.describe(&text, soon()).unwrap();
        c.begin(30_000, &[Work { described, ..w(&text) }], soon()).unwrap().unwrap()
    };
    let opened = begin(&mut c, "insert into $s.t values (1, 'a') returning id");
    assert_eq!(opened.done[0].rows, [[Some("1".to_string())]]);
    let number = opened.number.expect("it wrote");
    assert_eq!(db.count(), 0);
    let wrote = format!("select n_tup_ins from pg_stat_xact_all_tables where relid = '{s}.t'::regclass");
    assert_eq!(c.ask(&wrote, soon()).unwrap(), [Some("1".to_string())]);
    c.commit(soon()).unwrap();
    assert_eq!(db.c.how_ended(number, soon()).unwrap(), Ended::Done);
    assert_eq!(db.count(), 1);

    let number = begin(&mut c, "delete from $s.t returning id").number.expect("it wrote");
    assert!(c.undo(soon()));
    assert_eq!((db.c.how_ended(number, soon()).unwrap(), db.count()), (Ended::Undone, 1));

    // its time is written as the values that it gives to rows
    let opened = begin(&mut c, "insert into $s.t values (2, 'b') returning now(), now()::timestamp, clock_timestamp()");
    let row: Vec<String> = opened.done[0].rows[0].iter().flatten().cloned().collect();
    assert_eq!((&row[..2], opened.times.contains(&row[2])), (&opened.times[..], false));
    assert!(c.undo(soon()));

    // one that reads has no number, and one that locks a row has one
    assert_eq!(begin(&mut c, "select id from $s.t").number, None);
    assert!(c.undo(soon()));
    assert!(begin(&mut c, "select id from $s.t for update").number.is_some());
    c.commit(soon()).unwrap();

    // a question that the server refuses leaves nothing to commit
    begin(&mut c, "delete from $s.t returning id");
    assert!(c.ask("select nobody", soon()).is_err());
    let error = c.commit(soon()).unwrap_err();
    assert!(!error.left, "{error}");
    assert_eq!(db.count(), 1);

    drop(c);
    gone(&mut db.c, &name);
    let mut c = open(&db.at, &name);
    let number = begin(&mut c, "delete from $s.t returning id").number.expect("it wrote");
    drop(c);
    gone(&mut db.c, &name);
    assert_eq!((db.c.how_ended(number, soon()).unwrap(), db.count()), (Ended::Undone, 1));
    // one that the server has not reached, and what is open stays so
    let mut c = open(&db.at, &name);
    begin(&mut c, "insert into $s.t values (3, 'c') returning id");
    assert_eq!(c.how_ended(number + 1_000_000_000, soon()).unwrap(), Ended::Undone);
    // and one of when the server was made
    assert_eq!(c.how_ended(100, soon()).unwrap(), Ended::Unknown);
    c.commit(soon()).unwrap();
    assert_eq!(db.count(), 2);
}

/// Whatever isolation the role has, the second statement of a transaction that
/// stays open sees what was committed while the first one waited.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_transaction_that_stays_open_sees_what_it_waited_for() {
    let mut db = Db::new("waited");
    let s = db.s.clone();
    db.c.ask(&format!("insert into {s}.t values (1, 'a') returning 1"), soon()).unwrap();
    let (mut one, mut two) = (open(&db.at, "one"), open(&db.at, "two"));
    two.ask("select set_config('default_transaction_isolation', 'repeatable read', false)", soon()).unwrap();
    let begin = |c: &mut Connection, texts: [&str; 2]| {
        let work = texts.map(|text| {
            let text = text.replace("$s", &s);
            Work { described: c.describe(&text, soon()).unwrap(), ..w(&text) }
        });
        c.begin(30_000, &work, soon()).unwrap().unwrap()
    };
    let waits = "select 1 from pg_advisory_xact_lock(hashtext('$s'))";
    let first = begin(&mut one, [waits, "delete from $s.t returning id"]);
    let ends = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        one.commit(soon()).unwrap();
    });
    let second = begin(&mut two, [waits, "delete from $s.t returning id"]);
    ends.join().unwrap();
    assert_eq!((second.done[1].rows.len(), two.how_ended(first.number.unwrap(), soon()).unwrap()), (0, Ended::Done));
    assert!(two.undo(soon()));
}

/// A table that changes between the description of a statement and its run:
/// what it takes, what it gives, and that it gives anything.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_statement_that_is_not_what_was_described() {
    let mut db = Db::new("changed");
    let s = db.s.clone();
    db.run("create table $s.u (id int, v text)");
    let texts = [
        format!("insert into {s}.u values (1, $1)"),
        format!("insert into {s}.u (id) values (1) returning v"),
        format!("insert into {s}.u values (1, $1) returning *"),
    ];
    // (the change, whether each statement is seen to differ; the server itself
    // refuses the one that names a column which is gone)
    for (change, differs) in [
        ("alter table $s.u alter column v type varchar(1)", [Ok(true), Ok(true), Ok(true)]),
        ("alter table $s.u alter column v type bytea using v::bytea", [Ok(true), Ok(true), Ok(true)]),
        ("alter table $s.u add column more int", [Ok(false), Ok(false), Ok(true)]),
        ("alter table $s.u rename column v to w", [Ok(false), Err("42703"), Ok(true)]),
        ("alter table $s.u alter column v set default 'x'", [Ok(false), Ok(false), Ok(false)]),
        // another table under the name of the first one, which is no other
        ("drop table $s.u; create table $s.u (id int, v text)", [Ok(false), Ok(false), Ok(false)]),
    ] {
        for (text, differs) in texts.iter().zip(differs) {
            let described = db.c.describe(text, soon()).unwrap();
            let values = described.parameters.iter().map(|_| Some("a".to_string())).collect();
            change.split("; ").for_each(|sql| db.run(sql));
            let work = [Work { text: text.clone(), isolates: false, described, values, rows_max: Some(1), least: 0 }];
            let done = db.c.transaction(false, 0, &work, soon());
            let seen = done.map(|done| done.is_none()).map_err(|error| error.code.clone().unwrap_or_else(|| error.to_string()));
            assert_eq!(seen, differs.map_err(str::to_string), "{change}: {text}");
            assert!(db.c.at_rest(), "{change}: {text}");
            assert_eq!(one(&mut db.c, &format!("select count(*) from {s}.u")), if differs == Ok(false) { "1" } else { "0" }, "{change}: {text}");
            db.run("drop table $s.u");
            db.run("create table $s.u (id int, v text)");
        }
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_session_that_the_server_ends() {
    let mut db = Db::new("terminate");
    let s = db.s.clone();
    let name = format!("{s}_ended");
    let insert = format!("insert into {s}.t values (1, 'a')");
    let end = |admin: &mut Connection, pid: &str| {
        assert_eq!(one(admin, &format!("select pg_terminate_backend({pid}, 5000)")), "t");
    };
    // while it is idle
    let mut c = open(&db.at, &name);
    let pid = one(&mut c, "select pg_backend_pid()");
    assert!(c.at_rest());
    end(&mut db.c, &pid);
    assert!(!c.at_rest());
    let (said, kind, left) = code(write(&mut c, &[w(&insert)]));
    assert_eq!((kind, left), (Kind::Down, false), "{said}");
    assert!(!c.at_rest());
    // during a statement, then during the commit
    db.slow_commit("10");
    for (work, left) in [
        (vec![w("do $$ begin perform pg_sleep(10); end $$"), w(&insert)], false),
        (vec![w(&insert)], true),
        (vec![r(&format!("{insert} returning id"), 1)], true),
    ] {
        let mut c = open(&db.at, &name);
        let (result, ()) = std::thread::scope(|scope| {
            let running = scope.spawn(|| write(&mut c, &work));
            let pid = asleep(&mut db.c, &name);
            end(&mut db.c, &pid);
            (running.join().unwrap(), ())
        });
        assert_eq!(code(result), ("57P01".into(), Kind::Down, left));
        assert!(!c.at_rest());
        gone(&mut db.c, &name);
        assert_eq!(db.count(), 0);
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn transactions_that_conflict() {
    let mut db = Db::new("conflict");
    let s = db.s.clone();
    db.run("insert into $s.t values (1, 'a'), (2, 'b')");
    let update = |id: u32, v: &str| w(&format!("update {s}.t set v = '{v}' where id = {id}"));
    // each has a row, and goes for the other's once both have one
    let meet = |id: u32| {
        let here = "select count(*) from pg_locks where locktype = 'advisory' and granted and classid = key::oid";
        w(&format!(
            "do $$ declare key int := hashtext('{s}'); begin perform pg_advisory_xact_lock(key, {id}); \
             for i in 1..1000 loop exit when ({here}) = 2; perform pg_sleep(0.01); end loop; end $$"
        ))
    };
    let both = [[update(1, "x"), meet(1), update(2, "x")], [update(2, "y"), meet(2), update(1, "y")]];
    let results: Vec<_> = std::thread::scope(|scope| {
        let running: Vec<_> = both.iter().map(|work| {
            let at = db.at.clone();
            scope.spawn(move || {
                let mut c = open(&at, "sqlc_deadlock");
                let result = write(&mut c, work);
                assert!(c.at_rest());
                result
            })
        }).collect();
        running.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let mut errors: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert_eq!(errors.len(), 1);
    let error = errors.remove(0);
    assert_eq!((error.code.as_deref(), error.kind, error.left), (Some("40P01"), Kind::Again, false));
    let values = rows(&mut db.c, &format!("select distinct v from {s}.t"));
    assert_eq!(values.len(), 1, "one transaction whole: {values:?}");
    // a row that another holds
    let name = format!("{s}_holds");
    let mut holder = open(&db.at, &name);
    std::thread::scope(|scope| {
        let work = [update(1, "z"), w("do $$ begin perform pg_sleep(20); end $$")];
        let holding = scope.spawn(move || write(&mut holder, &work));
        let pid = asleep(&mut db.c, &name);
        let nowait = r(&format!("select id from {s}.t where id = 1 for update nowait"), 1);
        assert_eq!(code(write(&mut db.c, &[nowait])), ("55P03".into(), Kind::Again, false));
        rows(&mut db.c, &format!("select pg_cancel_backend({pid})"));
        assert_eq!(code(holding.join().unwrap()).0, "57014");
    });
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn who_may_not() {
    let mut db = Db::new("who");
    let s = db.s.clone();
    let good = db.at.clone();
    let mut wrong = place(&good, "sqlc");
    wrong.password = "not-the-password".into();
    let error = refused(&wrong);
    assert_eq!((error.code.as_deref(), error.kind, error.left), (Some("28P01"), Kind::Down, false), "{error}");
    let mut missing = place(&good, "sqlc");
    missing.database = "sqlc_no_such_database".into();
    let error = refused(&missing);
    assert_eq!((error.code.as_deref(), error.kind), (Some("3D000"), Kind::Down), "{error}");
    let role = format!("{s}_role");
    db.run(&format!("create role {role} login password 'Pass word é 漢'"));
    let mut other = place(&good, "sqlc");
    other.user = role.clone();
    other.password = "Pass word é 漢".into();
    {
        let mut c = Connection::open(&other, soon()).unwrap();
        let text = format!("select * from {s}.t");
        assert_eq!(code(read(&mut c, &[r(&text, 1)])), ("42501".into(), Kind::Down, false));
        assert_eq!(c.describe(&text, soon()).unwrap_err().code.as_deref(), Some("42501"));
        assert!(c.at_rest());
    }
    gone(&mut db.c, "sqlc");
    db.run(&format!("drop role {role}"));
}

/// The server hashes a password once it has prepared it, and a login holds the
/// same one: what each way of writing it comes to is the server's to say.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_password_of_any_characters_opens_a_session() {
    let mut db = Db::new("passwords");
    let role = format!("{}_role", db.s);
    db.run(&format!("create role {role} login"));
    let mut it = place(&db.at, "sqlc_passwords");
    it.user = role.clone();
    let of = |codes: &[u32]| codes.iter().map(|&c| char::from_u32(c).unwrap()).collect::<String>();
    let mut wrong = Vec::new();
    for password in [
        "plain \\ ' \" \t~".into(),
        "²µ½ ﬁ Ⅳ ｆｕｌｌ １２".into(),
        // an accent apart, and one character
        format!("e{}", of(&[0x301])),
        "é".into(),
        // spaces, and what shows nothing
        format!("a{}b{}c{}", of(&[0xa0]), of(&[0x200b]), of(&[0x3000])),
        format!("a{}b{}c", of(&[0xad]), of(&[0xfeff])),
        // nothing would be left
        of(&[0xad]),
        // refused by the preparation: as it is written
        format!("²{}", of(&[0x7])),
        format!("²{}", of(&[0xe000])),
        "漢字 한글 🙂".into(),
        of(&[0x1112, 0x1161, 0x11ab]),
        of(&[0x627, 0x628, 0x661]),
        "x".repeat(300),
        "²".repeat(300),
    ] {
        db.run(&format!("alter role {role} password '{}'", password.replace('\'', "''")));
        it.password = password.clone();
        if let Err(error) = Connection::open(&it, soon()) {
            wrong.push(format!("{}: {error}", password.escape_unicode()));
        }
    }
    gone(&mut db.c, "sqlc_passwords");
    db.run(&format!("drop role {role}"));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A database that keeps bytes and no characters.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_value_that_is_not_utf_8() {
    let mut db = Db::new("ascii");
    let name = format!("{}_db", db.s);
    let mut c = open(&db.at, "sqlc_ascii_admin");
    // a database is made outside a transaction: a simple query does it
    let made = simple(&db.at, &format!("create database {name} template template0 encoding 'SQL_ASCII' locale 'C'"));
    assert!(made, "the database is made");
    let at = At { database: name.clone(), ..db.at.clone() };
    {
        let mut ascii = open(&at, "sqlc_ascii");
        // the server looks itself at what it turns into UTF-8
        assert_eq!(code(read(&mut ascii, &[r("select chr(255)", 1)])), ("22021".into(), Kind::Fixed, false));
        assert!(ascii.at_rest());
        write(&mut ascii, &[w("create table t (v text)")]).unwrap();
        let held = write(&mut ascii, &[r("insert into t values ('a') returning chr(255)", 1)]).unwrap_err();
        assert!(held.code.as_deref() == Some("22021") && !held.left, "{held}");
        assert_eq!(one(&mut ascii, "select count(*) from t"), "0");
        let error = ascii.describe("select 1 as \"é\"", soon());
        assert_eq!(error.unwrap().columns[0].name, "é");
    }
    gone(&mut c, "sqlc_ascii");
    assert!(simple(&db.at, &format!("drop database {name}")));
    assert_eq!(db.count(), 0);
}

/// Runs a statement that takes no transaction around it.
fn simple(at: &At, text: &str) -> bool {
    let mut c = open(at, "sqlc_simple");
    let mut out = Vec::new();
    put(&mut out, b'Q', |out| super::text(out, text));
    c.wire.until = soon();
    c.wire.send(&out).unwrap();
    let mut done = true;
    loop {
        match c.wire.message().unwrap().0 {
            b'E' => done = false,
            b'Z' => return done,
            _ => {}
        }
    }
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_thousand_uses_of_two_connections_at_once() {
    let db = Db::new("many");
    let s = &db.s;
    std::thread::scope(|scope| {
        for half in [0, 1] {
            let at = db.at.clone();
            scope.spawn(move || {
                let mut c = open(&at, s);
                let add = format!("insert into {s}.t values ($1, $2)");
                let find = format!("select v from {s}.t where id = $1");
                for i in 0..500 {
                    let id = (i * 2 + half).to_string();
                    let values = [Some(id.as_str()), Some("v")];
                    let work = with(w(&add), &values);
                    match i % 5 {
                        0 | 1 => assert_eq!(write(&mut c, &[work]).unwrap()[0].count, Some(1)),
                        2 => {
                            let work = with(r(&format!("{add} returning id"), 1), &values);
                            assert_eq!(write(&mut c, &[work]).unwrap()[0].rows[0][0].as_deref(), Some(id.as_str()));
                        }
                        3 => {
                            let work = [with(w(&add), &values), with(w(&add), &values)];
                            assert_eq!(code(write(&mut c, &work)).0, "23505");
                        }
                        _ => {
                            let last = (i * 2 + half - 8).to_string();
                            let work = with(r(&find, 1), &[Some(last.as_str())]);
                            assert_eq!(read(&mut c, &[work]).unwrap()[0].rows.len(), 1);
                        }
                    }
                    assert!(c.at_rest(), "{i}");
                }
            });
        }
    });
    let mut c = open(&db.at, s);
    assert_eq!(one(&mut c, &format!("select count(*) from {s}.t")), "600");
}

/// A long value out, and as much coming back: neither side waits for the
/// other to read.
fn a_long_request_and_a_long_answer(db: &mut Db, mut c: Connection) {
    let s = db.s.clone();
    // more than a service may be answered with
    c.bytes_max = u64::MAX;
    let long = "x".repeat(30 << 20);
    let first = r("select repeat('y', 1048576) from generate_series(1, 30)", 100);
    let back = with(r("select $1::text", 1), &[Some(&long)]);
    let done = read(&mut c, &[first, back]).unwrap();
    assert_eq!((done[0].rows.len(), done[1].rows[0][0].as_deref()), (30, Some(long.as_str())));
    let first = r("select repeat('y', 1048576) from generate_series(1, 30)", 100);
    let add = with(r(&format!("insert into {s}.t values (1, $1) returning v"), 1), &[Some(&long)]);
    let done = write(&mut c, &[first, add]).unwrap();
    assert_eq!(done[1].rows[0][0].as_deref(), Some(long.as_str()));
    assert!(c.at_rest());
    assert_eq!(db.count(), 1);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn long_values_both_ways() {
    let mut db = Db::new("long");
    let c = open(&db.at, &db.s);
    a_long_request_and_a_long_answer(&mut db, c);
}

/// A COPY is found by its answer, before the commit: nothing is written.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn copy_is_refused() {
    let mut db = Db::new("copy");
    let s = db.s.clone();
    db.run("insert into $s.t values (1, 'a')");
    let out = format!("copy {s}.t to stdout");
    let from = format!("copy {s}.t from stdin");
    for text in [&from, &out] {
        for more in [None, Some(r("select 1", 1))] {
            let mut c = open(&db.at, "sqlc_copy");
            let mut work = vec![w(&format!("delete from {s}.t")), w(text)];
            work.extend(more);
            let error = write(&mut c, &work).unwrap_err();
            assert_eq!((error.kind, error.left), (Kind::Fixed, false), "{error}");
            assert!(error.why.contains("cannot COPY") && !c.at_rest(), "{error}");
            gone(&mut db.c, "sqlc_copy");
            assert_eq!(db.count(), 1, "{text}");
        }
    }
}

/// The client cannot take back what a statement of the list committed: it
/// says so.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_commit_among_the_statements_is_not_passed_off_as_done() {
    let mut db = Db::new("commit");
    let s = db.s.clone();
    let insert = w(&format!("insert into {s}.t values (1, 'a')"));
    let error = write(&mut db.c, &[insert, w("commit"), r("select 1", 1)]).unwrap_err();
    assert!(error.left && error.why.contains("ended the transaction"), "{error}");
    assert!(!db.c.at_rest());
    db.c = open(&db.at, &db.s);
    assert_eq!(db.count(), 1);
}

/// TLS and the ways to log in, on a server of the test certificates
/// (`tests/tls`), also published on `127.0.0.2`, whose `pg_hba.conf` starts:
///
/// ```text
/// host all sqlc_reject all reject
/// host all sqlc_md5    all md5
/// host all sqlc_clear  all password
/// host all all         all scram-sha-256
/// ```
///
/// `VEJAS_TEST_POSTGRES_TLS` is its address.
mod tls {
    use std::sync::Arc;

    use rustls::{ClientConfig, RootCertStore};

    use super::*;
    use crate::connectors::trust::testing::{certificates, CLIENT_CA, ROOT};

    fn tls_server() -> At {
        at(&std::env::var("VEJAS_TEST_POSTGRES_TLS").expect("VEJAS_TEST_POSTGRES_TLS"))
    }

    fn trusting(authority: &str) -> Option<Arc<ClientConfig>> {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(certificates(authority));
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap();
        Some(Arc::new(builder.with_root_certificates(roots).with_no_client_auth()))
    }

    fn secure(at: &At, name: &str) -> Place {
        Place { tls: trusting(ROOT), ..place(at, name) }
    }

    fn over_tls(at: &At, name: &str) -> Connection {
        Connection::open(&secure(at, name), soon()).unwrap_or_else(|e| panic!("{e}"))
    }

    /// Whether the server says that the session is under TLS.
    fn encrypted(c: &mut Connection) -> String {
        one(c, "select ssl from pg_stat_ssl where pid = pg_backend_pid()")
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TLS"]
    fn over_tls_with_scram_and_long_values() {
        let mut db = Db::on(tls_server(), "tls");
        let mut c = over_tls(&db.at, "sqlc_tls");
        assert_eq!(encrypted(&mut c), "t");
        assert_eq!(encrypted(&mut db.c), "f");
        a_long_request_and_a_long_answer(&mut db, c);
        let mut c = over_tls(&db.at, "sqlc_tls_late");
        let error = run(&mut c, false, 0, &[w("do $$ begin perform pg_sleep(1); end $$")], within(300)).unwrap_err();
        assert!(!error.left && !c.at_rest(), "{error}");
        gone(&mut db.c, "sqlc_tls_late");
    }

    /// A session that the server ends while its transaction is open commits
    /// nothing, and that is known: its end is read before the commit leaves.
    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TLS"]
    fn an_end_over_tls_is_heard_before_a_commit() {
        let mut db = Db::on(tls_server(), "tls_end");
        for (id, ended) in [(1, false), (2, true)] {
            let text = format!("insert into {}.t values ({id}, 'a') returning pg_backend_pid()", db.s);
            let mut c = over_tls(&db.at, "sqlc_tls_end");
            let described = c.describe(&text, soon()).unwrap();
            let opened = c.begin(30_000, &[Work { described, ..w(&text) }], soon()).unwrap().unwrap();
            let pid = opened.done[0].rows[0][0].clone().unwrap();
            if ended {
                assert_eq!(one(&mut db.c, &format!("select pg_terminate_backend({pid}, 5000)")), "t");
            }
            let said = c.commit(soon()).map_err(|error| (error.code, error.left));
            assert_eq!(said, if ended { Err((Some("57P01".to_string()), false)) } else { Ok(()) });
            assert_eq!(db.count(), 1);
        }
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TLS"]
    fn the_ways_to_log_in() {
        let mut db = Db::on(tls_server(), "ways");
        db.run("select pg_advisory_xact_lock(1)");
        for (role, encryption) in [("sqlc_clear", "scram-sha-256"), ("sqlc_md5", "md5"), ("sqlc_reject", "scram-sha-256")] {
            if one(&mut db.c, &format!("select count(*) from pg_roles where rolname = '{role}'")) == "0" {
                db.run(&format!("set password_encryption = '{encryption}'"));
                db.run(&format!("create role {role} login password 'play-only'"));
            }
        }
        let good = db.at.clone();
        let of = |user: &str, tls: bool| {
            let mut place = if tls { secure(&good, "sqlc_ways") } else { place(&good, "sqlc_ways") };
            place.user = user.to_string();
            place
        };
        // a password in clear goes over TLS only
        let mut c = Connection::open(&of("sqlc_clear", true), soon()).unwrap();
        assert_eq!((one(&mut c, "select current_user"), encrypted(&mut c).as_str()), ("sqlc_clear".to_string(), "t"));
        let error = refused(&of("sqlc_clear", false));
        assert!(error.code.is_none() && error.why.contains("over TLS only"), "{error}");
        for tls in [false, true] {
            let error = refused(&of("sqlc_md5", tls));
            assert!(error.code.is_none() && error.why.contains("md5"), "{error}");
            let error = refused(&of("sqlc_reject", tls));
            assert_eq!((error.code.as_deref(), error.kind), (Some("28000"), Kind::Down), "{error}");
            assert!(error.why.contains("rejects"), "{error}");
        }
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TLS"]
    fn a_certificate_that_does_not_hold() {
        let good = tls_server();
        let mut unknown = place(&good, "sqlc");
        unknown.tls = trusting(CLIENT_CA);
        let error = refused(&unknown);
        assert!(error.why.contains("no authority this runtime knows") && !error.left, "{error}");
        // the certificate is for localhost and 127.0.0.1
        let other = At { host: "127.0.0.2".into(), ..good.clone() };
        let error = refused(&secure(&other, "sqlc"));
        assert!(error.why.contains("another name") && !error.left, "{error}");
        let named = At { host: "localhost".into(), ..good };
        over_tls(&named, "sqlc");
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TLS"]
    fn a_server_without_tls() {
        let error = refused(&secure(&server(), "sqlc"));
        assert!(error.why.contains("speaks no TLS") && !error.left, "{error}");
    }
}

/// What is known after a failure: a request or an answer lost on the way, by a
/// proxy between the client and the server.
mod lost {
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use super::*;

    /// The message at which the connection is lost, counted from the login's
    /// end: the client's, which the server does not get, or the server's,
    /// which the client does not get once the server has answered in full.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Lose {
        Request(usize),
        Answer(usize),
        /// The client falls silent at its commit, as when its machine stops:
        /// nobody ends the connection.
        Commit,
    }

    #[derive(Default)]
    struct Seen {
        /// The loss has happened.
        lost: AtomicBool,
        /// The client has sent `commit`.
        asked: AtomicBool,
        /// Its execution went to the server.
        committed: AtomicBool,
    }

    /// A message with its type, as it came.
    fn message(from: &mut TcpStream) -> Option<Vec<u8>> {
        let mut head = vec![0; 5];
        from.read_exact(&mut head).ok()?;
        let length = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        head.resize(1 + length, 0);
        from.read_exact(&mut head[5..]).ok()?;
        Some(head)
    }

    fn requests(mut client: TcpStream, mut server: TcpStream, lose: Lose, seen: Arc<Seen>) {
        let mut head = [0; 4];
        client.read_exact(&mut head).unwrap();
        let mut startup = head.to_vec();
        startup.resize(u32::from_be_bytes(head) as usize, 0);
        client.read_exact(&mut startup[4..]).unwrap();
        server.write_all(&startup).unwrap();
        let (mut n, mut commit) = (0, false);
        while let Some(message) = message(&mut client) {
            let kind = message[0];
            // 'p' is a part of the login
            if kind != b'p' {
                n += 1;
                if kind == b'P' {
                    commit = message[5..].starts_with(b"\0commit\0");
                    seen.asked.fetch_or(commit, Ordering::SeqCst);
                }
                if commit && lose == Lose::Commit {
                    let _ = client.read_to_end(&mut Vec::new());
                    return;
                }
                if lose == Lose::Request(n) {
                    seen.lost.store(true, Ordering::SeqCst);
                    let _ = client.shutdown(Shutdown::Both);
                    break;
                }
            }
            if kind == b'E' && commit {
                seen.committed.store(true, Ordering::SeqCst);
            }
            if server.write_all(&message).is_err() {
                break;
            }
        }
        let _ = server.shutdown(Shutdown::Write);
    }

    fn answers(mut server: TcpStream, mut client: TcpStream, lose: Lose, seen: Arc<Seen>) {
        let (mut n, mut logged_in) = (0, false);
        while let Some(mut said) = message(&mut server) {
            if logged_in {
                n += 1;
                if lose == Lose::Answer(n) {
                    seen.lost.store(true, Ordering::SeqCst);
                    // all that the request asked for is done by then
                    while said[0] != b'Z' {
                        match message(&mut server) {
                            Some(next) => said = next,
                            None => break,
                        }
                    }
                    let _ = client.shutdown(Shutdown::Both);
                    let _ = server.shutdown(Shutdown::Write);
                    return;
                }
            }
            logged_in |= said[0] == b'Z';
            // the client may have left; what the server says is still taken
            let _ = client.write_all(&said);
        }
        let _ = client.shutdown(Shutdown::Both);
    }

    /// A proxy to `to` for one connection, and what it saw.
    fn proxy(to: &At, lose: Lose) -> (At, Arc<Seen>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Seen::default());
        let (to_host, to_port, saw) = (to.host.clone(), to.port, seen.clone());
        std::thread::spawn(move || {
            let (client, _) = listener.accept().unwrap();
            let server = TcpStream::connect((to_host.as_str(), to_port)).unwrap();
            let (back, there, saw_back) = (client.try_clone().unwrap(), server.try_clone().unwrap(), saw.clone());
            std::thread::spawn(move || requests(back, there, lose, saw_back));
            answers(server, client, lose, saw);
        });
        (At { host: "127.0.0.1".into(), port, ..to.clone() }, seen)
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub(super) enum Shape {
        Write,
        /// A write that gives rows.
        Returning,
        Read,
    }

    impl Shape {
        /// Runs a transaction of this shape, which is to add the row `id`.
        pub(super) fn run(self, c: &mut Connection, s: &str, first: Option<&str>, v: &str, until: Instant) -> Result<Vec<Done>, Error> {
            let add = format!("insert into {s}.t values (1, '{v}')");
            let work = match self {
                Shape::Write => w(&add),
                Shape::Returning => r(&format!("{add} returning id"), 1),
                Shape::Read => r(&format!("select id from {s}.t"), 10),
            };
            let works: Vec<Work> = first.map(w).into_iter().chain([work]).collect();
            super::run(c, self == Shape::Read, 0, &works, until)
        }
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES"]
    fn a_request_or_an_answer_lost_at_each_message() {
        let mut db = Db::new("lost");
        let s = db.s.clone();
        let name = format!("{s}_lost");
        for shape in [Shape::Write, Shape::Returning, Shape::Read] {
            for request in [true, false] {
                let (mut places, mut unsure, mut written_unsaid) = (0, 0, 0);
                for n in 1.. {
                    db.run("delete from $s.t");
                    let lose = if request { Lose::Request(n) } else { Lose::Answer(n) };
                    let (at, seen) = proxy(&db.at, lose);
                    let mut c = open(&at, &name);
                    let result = shape.run(&mut c, &s, None, "a", soon());
                    drop(c);
                    gone(&mut db.c, &name);
                    let written = db.count();
                    let case = format!("{shape:?} {lose:?}: {result:?}, {written} written");
                    let (lost, committed, asked) =
                        (seen.lost.load(Ordering::SeqCst), seen.committed.load(Ordering::SeqCst), seen.asked.load(Ordering::SeqCst));
                    match &result {
                        // done, and the commit's answer had come
                        Ok(_) => assert_eq!(written, u64::from(shape != Shape::Read), "{case}"),
                        Err(error) => {
                            assert!(lost, "{case}");
                            // nobody knows, once the commit has left
                            let left = shape != Shape::Read && asked;
                            assert_eq!((error.left, error.kind), (left, Kind::Down), "{case}");
                            assert_eq!(written, u64::from(shape != Shape::Read && committed), "{case}");
                            places += 1;
                            unsure += u64::from(error.left);
                            written_unsaid += written;
                        }
                    }
                    if !lost {
                        assert!(result.is_ok(), "{case}");
                        break;
                    }
                }
                let what = if request { "requests" } else { "answers" };
                println!("{shape:?}, {what}: {places} errors, {unsure} with left, {written_unsaid} of them written");
                assert!(places >= 9, "{places}");
            }
        }
    }

    /// The server ends the transaction that nobody commits, and its row is
    /// free.
    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES"]
    fn a_client_that_falls_silent_before_its_commit_keeps_no_lock() {
        let mut db = Db::new("silent");
        let s = db.s.clone();
        db.run("insert into $s.t values (1, 'a')");
        let name = format!("{s}_silent");
        let (at, _) = proxy(&db.at, Lose::Commit);
        let mut c = open(&at, &name);
        let change = |v: &str| w(&format!("update {s}.t set v = v || '{v}' where id = 1"));
        let error = super::run(&mut c, false, 300, &[change("b")], within(500)).unwrap_err();
        assert!(error.left, "{error}");
        drop(c);
        let from = Instant::now();
        run(&mut db.c, false, 5000, &[change("c")], within(10_000)).unwrap();
        assert!(from.elapsed() < Duration::from_secs(3), "{:?}", from.elapsed());
        assert_eq!(one(&mut db.c, &format!("select v from {s}.t")), "ac");
        gone(&mut db.c, &name);
    }
}

/// The server frozen, then killed, around a request. The variable
/// `VEJAS_TEST_POSTGRES_TO_STOP` is the name of a container of these tests'
/// own and its address, with a space between; `docker start` must be able to
/// bring it back.
mod stopped {
    use std::process::Command;

    use super::lost::Shape;
    use super::*;

    fn tried(arguments: &[&str]) -> Result<(), String> {
        let done = Command::new("docker").args(arguments).output().expect("docker");
        let said = || format!("docker {arguments:?}: {}", String::from_utf8_lossy(&done.stderr));
        done.status.success().then_some(()).ok_or_else(said)
    }

    fn docker(arguments: &[&str]) {
        tried(arguments).unwrap();
    }

    /// Sends a signal to every process of the container but its first. One of
    /// the health check that is being started can refuse it: the others have
    /// it, the command fails, and it is sent again.
    fn signal_all(container: &str, signal: &str) {
        let (kill, mut tries) = (format!("kill -{signal} -1"), 0);
        while let Err(why) = tried(&["exec", container, "sh", "-c", &kill]) {
            tries += 1;
            assert!(tries < 10, "{why}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Stops every process of the container. A signal from outside reaches its
    /// first process alone, whose children would go on serving.
    fn freeze_all(container: &str) {
        docker(&["kill", "-s", "STOP", container]);
        signal_all(container, "STOP");
    }

    fn thaw(container: &str) {
        signal_all(container, "CONT");
        docker(&["kill", "-s", "CONT", container]);
    }

    fn back(at: &At) -> Connection {
        for _ in 0..200 {
            if let Ok(c) = Connection::open(&place(at, "sqlc_back"), within(1000)) {
                return c;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("the server does not come back");
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Moment {
        Idle,
        Statement,
        Commit,
    }

    #[test]
    #[ignore = "needs VEJAS_TEST_POSTGRES_TO_STOP"]
    fn a_server_that_freezes_or_dies() {
        let given = std::env::var("VEJAS_TEST_POSTGRES_TO_STOP").expect("VEJAS_TEST_POSTGRES_TO_STOP");
        let (container, url) = given.split_once(' ').expect("a container and an address");
        let mut db = Db::on(at(url), "stopped");
        let s = db.s.clone();
        db.run("create function $s.nap() returns trigger language plpgsql as \
                'begin if new.v = ''slow'' then perform pg_sleep(1); end if; return null; end'");
        db.run("create constraint trigger nap after insert on $s.t deferrable initially deferred for each row execute function $s.nap()");
        let name = format!("{s}_stopped");
        for freeze in [true, false] {
            for shape in [Shape::Write, Shape::Returning, Shape::Read] {
                for moment in [Moment::Idle, Moment::Statement, Moment::Commit] {
                    if shape == Shape::Read && moment == Moment::Commit {
                        continue;
                    }
                    db.run("delete from $s.t");
                    let mut c = open(&db.at, &name);
                    let stop = || match freeze {
                        true => freeze_all(container),
                        false => docker(&["kill", container]),
                    };
                    let first = (moment == Moment::Statement).then_some("do $$ begin perform pg_sleep(1); end $$");
                    let v = if moment == Moment::Commit { "slow" } else { "a" };
                    let until = within(if freeze { 2000 } else { 20_000 });
                    let began = Instant::now();
                    let result = if moment == Moment::Idle {
                        stop();
                        shape.run(&mut c, &s, first, v, until)
                    } else {
                        std::thread::scope(|scope| {
                            let running = scope.spawn(|| shape.run(&mut c, &s, first, v, until));
                            asleep(&mut db.c, &name);
                            stop();
                            running.join().unwrap()
                        })
                    };
                    let took = began.elapsed();
                    match freeze {
                        true => {
                            // nor is a new connection waited for past its limit
                            let began = Instant::now();
                            assert!(Connection::open(&place(&db.at, "sqlc_frozen"), within(300)).is_err());
                            assert!(began.elapsed() < Duration::from_secs(2));
                            thaw(container);
                        }
                        false => {
                            docker(&["start", container]);
                            db.c = back(&db.at);
                        }
                    }
                    assert!(!c.at_rest());
                    drop(c);
                    gone(&mut db.c, &name);
                    let written = db.count();
                    let how = if freeze { "frozen" } else { "killed" };
                    let error = result.expect_err("an error");
                    println!("{how} {shape:?} {moment:?}: left {}, {written} written, after {took:?}: {error}", error.left);
                    let left = moment == Moment::Commit;
                    assert!(error.code.is_none() || !freeze, "{error}");
                    assert_eq!((error.left, error.kind), (left, Kind::Down), "{how} {shape:?} {moment:?}: {error}");
                    // a server that thaws does what had reached it
                    assert_eq!(written, u64::from(freeze && left), "{how} {shape:?} {moment:?}: {error}");
                }
            }
        }
    }
}
