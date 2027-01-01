//! The sink against a real Postgres. Ignored: they need `VEJAS_TEST_POSTGRES`,
//! as the service's do, and are run with `--ignored`.

use serde_json::json;

use super::super::rpc::live_tests::{server, Db};
use super::tests::{ctx, passed, write};
use super::*;

/// How the unit `name` is run on the server, `$s` being the schema.
fn unit(db: &Db, name: &str, sql: Value, more: Value) -> Ctx {
    let at = server();
    let sql: Value = serde_json::from_str(&sql.to_string().replace("$s", &db.schema)).unwrap();
    let mut given = json!({
        "SUBJECT": "orders", "SQL": sql, "TLS": false,
        "URL": format!("postgres://{}:{}{}", at.host_str().unwrap(), at.port().unwrap_or(5432), at.path()),
        "USERNAME": at.username(), "PASSWORD": at.password().unwrap_or_default(),
    });
    given.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    ctx(&format!("{}_{name}", db.schema), given)
}

/// Gives the sink what it has in hand until nothing is left: the messages that
/// are dead letters, and why.
fn all(sink: &Sink, bodies: &[&str]) -> Vec<(String, String)> {
    let (mut at, mut letters) = (0, Vec::new());
    while at < bodies.len() {
        let hand = &bodies[at..bodies.len().min(at + MOST)];
        match write(sink, hand) {
            Ok(Passed { behind, .. }) => at += 1 + behind.len(),
            Err(Failed::Lasting(why)) => {
                letters.push((bodies[at].to_string(), why));
                at += 1;
            }
            Err(other) => panic!("{}: {other:?}", bodies[at]),
        }
    }
    letters
}

fn column(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter().map(|mut row| row.remove(0).unwrap_or_default()).collect()
}

const ORDERS: [&str; 2] = [
    "insert into $s.orders values ({id}, {customer}, {total})",
    "insert into $s.log (id, body) values ({id}, {@body})",
];

/// Bad ones of every kind stand among good ones.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_good_messages_are_written_in_order_and_nothing_of_the_bad_ones() {
    let mut db = Db::new("out_good");
    db.sql("create table $s.customers (name text primary key)");
    db.sql("insert into $s.customers values ('a'), ('b')");
    db.sql("create table $s.orders (id int primary key, customer text references $s.customers deferrable initially deferred, total numeric check (total >= 0))");
    db.sql("create table $s.log (at bigserial, id int, body json)");
    let ctx = unit(&db, "good", json!(ORDERS), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    sink.start().unwrap();
    let order = |id: usize, customer: &str, total: &str| format!(r#"{{"id": {id},  "customer": "{customer}", "total": {total}}}"#);
    let mut bodies: Vec<String> = (0..300).map(|id| order(id, "a", "1.50")).collect();
    // why, as the letter says it
    let bad = [
        (3, "no document".to_string(), "no JSON document"),
        (40, order(40, "nobody", "1"), "Postgres 23503"),
        (41, order(41, "a", "-1"), "statement 1: Postgres 23514"),
        (42, order(7, "a", "1"), "statement 1: Postgres 23505"),
        (64, r#"{"id": 64, "customer": "a"}"#.into(), "{total} is not there"),
        (128, r#"{"id": "x", "customer": "a", "total": 1}"#.into(), "statement 1: Postgres 22P02"),
        (299, order(299, "nobody", "1"), "Postgres 23503"),
    ];
    for (at, body, _) in &bad {
        bodies[*at] = body.clone();
    }
    let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
    let letters = all(&sink, &bodies);
    assert_eq!(letters.len(), bad.len(), "{letters:?}");
    for ((body, why), (at, _, says)) in letters.iter().zip(&bad) {
        assert!(body == bodies[*at] && why.contains(says), "{at}: {why}");
    }
    let good: Vec<String> = (0..300).filter(|id| !bad.iter().any(|(at, ..)| at == id)).map(|id| id.to_string()).collect();
    assert_eq!(column(db.sql("select id from $s.orders order by id")), good);
    assert_eq!(column(db.sql("select id from $s.log order by at")), good, "in the order of the stream");
    assert_eq!(column(db.sql("select body from $s.log where id = 5")), [bodies[5]], "the message as it came");
    // those before a message that is refused at the commit are written alone
    let transactions: usize = db.sql("select count(distinct xmin::text) from $s.orders")[0][0].as_ref().unwrap().parse().unwrap();
    assert!((5..150).contains(&transactions), "{transactions}");
}

/// A table that is not as the statement wants it is the system's fault.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_table_that_is_away_or_changed_makes_no_dead_letter() {
    let mut db = Db::new("out_away");
    let ctx = unit(&db, "away", json!("insert into $s.t values ({id}, {v})"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let hand = [r#"{"id": 1, "v": "a"}"#, r#"{"id": 2, "v": "b"}"#];
    db.sql("alter table $s.t rename to away");
    let Err(Failed::Down { why, .. }) = write(&sink, &hand) else { panic!("not down") };
    assert!(why.contains("Postgres 42P01"), "{why}");
    assert!(sink.start().unwrap_err().contains("42P01"));
    db.sql("alter table $s.away rename to t");
    assert_eq!(passed(write(&sink, &hand[..1])), 1);
    // described before, and another type since
    db.sql("alter table $s.t alter column v type varchar(1), add column w int default 5");
    assert_eq!(passed(write(&sink, &hand[1..])), 1);
    assert_eq!(db.sql("select count(*), sum(w) from $s.t")[0], [Some("2".into()), Some("10".into())]);
}

/// Another session holds a row that the second message writes.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_message_that_waits_for_a_lock_holds_none_of_those_before_it() {
    let mut db = Db::new("out_lock");
    db.sql("insert into $s.t values (2, 'old')");
    let held = json!(["update $s.t set v = 'held' where id = 2", "select pg_sleep(5), '$s'"]);
    let other = unit(&db, "other", held, json!({}));
    let more = json!({"TIMEOUT_MS": 1_000});
    let sql = "insert into $s.t values ({id}, 'new') on conflict (id) do update set v = excluded.v";
    let ctx = unit(&db, "lock", json!(sql), more);
    let sink = Sink::of(&ctx).unwrap();
    std::thread::scope(|scope| {
        let holds = scope.spawn(|| passed(write(&Sink::of(&other).unwrap(), &["{}"])));
        let asleep = "select count(*) from pg_stat_activity where wait_event = 'PgSleep' and query like '%$s%'";
        let held = (0..250).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            column(db.sql(asleep)) == ["1"]
        });
        assert!(held, "no session holds the row");
        assert_eq!(passed(write(&sink, &[r#"{"id": 1}"#, r#"{"id": 2}"#, r#"{"id": 3}"#])), 1);
        let Err(Failed::Answered { why, .. }) = write(&sink, &[r#"{"id": 2}"#, r#"{"id": 3}"#]) else { panic!("not answered") };
        assert!(why.starts_with("timeout after 1000 ms: Postgres 57014"), "{why}");
        assert_eq!(holds.join().unwrap(), 1);
    });
    assert!(all(&sink, &[r#"{"id": 2}"#, r#"{"id": 3}"#]).is_empty());
    assert_eq!(column(db.sql("select v from $s.t order by id")), ["new"; 3]);
}

/// A kept connection whose session the server ended.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_session_that_the_server_ends_writes_nothing_and_the_next_one_does() {
    let mut db = Db::new("out_ended");
    let ends = "select pg_terminate_backend(pg_backend_pid()) where {id} = 2 and not exists (select from $s.t where id = 9)";
    let ctx = unit(&db, "ended", json!(["insert into $s.t values ({id}::int, 'a')", ends]), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let hand = [r#"{"id": 1}"#, r#"{"id": 2}"#, r#"{"id": 3}"#];
    assert!(matches!(write(&sink, &hand), Err(Failed::Down { .. })));
    assert_eq!(column(db.sql("select count(*) from $s.t")), ["0"]);
    db.sql("insert into $s.t values (9, 'it goes on')");
    assert_eq!(passed(write(&sink, &hand)), 3);
    assert_eq!(column(db.sql("select count(*) from $s.t")), ["4"]);
}

/// Each row that a statement gives is made, whatever their number.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_statement_that_gives_rows_is_run_to_its_end() {
    let mut db = Db::new("out_rows");
    db.sql("create sequence $s.made");
    let sql = "select nextval('$s.made'), nextval('$s.made') * 0 as nextval, repeat('x', 1000) from generate_series(1, {n}::int)";
    let ctx = unit(&db, "rows", json!(sql), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let done = write(&sink, &[r#"{"n": 50000}"#, r#"{"n": 0}"#, r#"{"n": 7}"#]).unwrap();
    let said = |one: &str| Some(one.to_string());
    assert_eq!(done, Passed { first: said("50000 rows"), behind: vec![said("0 rows"), said("7 rows")] });
    assert_eq!(column(db.sql("select last_value from $s.made")), ["100014"]);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_message_as_it_came_is_what_a_column_of_each_kind_holds() {
    let mut db = Db::new("out_body");
    db.sql("create domain $s.doc as jsonb");
    db.sql("create table $s.bodies (j json, b jsonb, d $s.doc, t text, v varchar, x bytea)");
    let sql = ["j", "b", "d", "t", "v", "x"].map(|column| format!("insert into $s.bodies ({column}) values ({{@body}})"));
    let ctx = unit(&db, "body", json!(sql), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let body = r#"{"b": 1.10,   "é": 12345678901234567890.123}"#;
    assert!(all(&sink, &[body]).is_empty());
    let held = "select coalesce(j::text, t, v, convert_from(x, 'UTF8')), coalesce(b, d) ->> 'é' from $s.bodies order by 2, 1";
    let (text, digits) = ([Some(body.to_string()), None], [None, Some("12345678901234567890.123".to_string())]);
    assert_eq!(db.sql(held), [digits.clone(), digits, text.clone(), text.clone(), text.clone(), text]);
    let why = &all(&sink, &["no document"])[0].1;
    assert!(why.contains("statement 1: Postgres 22P02"), "{why}");
    let said = SqlOut.probe(&ctx).unwrap();
    let takes = "@body (json), @body (jsonb), @body (sqlrpc_out_body_";
    assert!(said.contains(takes) && said.ends_with(".doc, read as jsonb), @body (text), @body (varchar), @body (bytea)"), "{said}");
}

/// What a double rounds, and what a document written again would lose.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_number_and_a_document_are_held_as_the_message_writes_them() {
    let mut db = Db::new("out_digits");
    db.sql("create domain $s.amount as numeric check (value > 0)");
    db.sql("create table $s.sums (total numeric, net $s.amount, lines jsonb, raw json, whole int8, said text)");
    let sql = "insert into $s.sums values ({total}, {o.net}, {lines}, {raw}, {whole}, {said})";
    let ctx = unit(&db, "digits", json!(sql), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let (total, net, raw) = ("12345678901234567.89", "0.10", r#"{"b": 1.10,  "a": "c\/d"}"#);
    let lines = r#"[{"price": 12345678901234567.89}]"#;
    let body = |whole: &str| {
        format!(r#"{{"total": {total}, "o": {{"net": {net}}}, "lines": {lines}, "raw": {raw}, "whole": {whole}, "said": 1.50}}"#)
    };
    let (good, bad) = (body("2.0"), body("9007199254740993.0"));
    let letters = all(&sink, &[&good, &bad]);
    assert!(letters.len() == 1 && letters[0].1.starts_with("Postgres 22P02"), "a whole number that a double changes: {letters:?}");
    let held = db.sql("select total, net, lines, raw, whole, said from $s.sums");
    assert_eq!(held, [[total, net, lines, raw, "2", "1.50"].map(|one| Some(one.to_string()))]);
}

/// A procedure says no number of rows.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_procedure_is_called_and_done() {
    let mut db = Db::new("out_call");
    db.sql("create procedure $s.p(n int) language sql as 'insert into $s.t values (n, null)'");
    let ctx = unit(&db, "call", json!(["call $s.p({id})", "delete from $s.t where id = 0"]), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let said = Some("done, 0 rows".to_string());
    assert_eq!(write(&sink, &[r#"{"id": 7}"#]), Ok(Passed { first: said, behind: vec![] }));
    assert_eq!(column(db.sql("select id from $s.t")), ["7"]);
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_transaction_is_isolated_as_its_first_statement_says() {
    let mut db = Db::new("out_level");
    db.sql("create table $s.levels (level text)");
    let sql = json!(["set transaction isolation level serializable", "insert into $s.levels values (current_setting('transaction_isolation'))"]);
    let ctx = unit(&db, "level", sql, json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(write(&sink, &["{}"]), Ok(Passed { first: Some("1 row".into()), behind: vec![] }));
    assert_eq!(column(db.sql("select level from $s.levels")), ["serializable"]);
}
