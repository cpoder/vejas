//! The sink against a real Postgres. Ignored: they need `VEJAS_TEST_POSTGRES`,
//! as the service's do, and are run with `--ignored`.

use serde_json::json;

use super::super::rpc::live_tests::{server, Db, Proxy, Way};
use super::tests::{ctx, named, passed, write};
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
    let (mut at, mut tries, mut letters) = (0, 0, Vec::new());
    while at < bodies.len() {
        let hand = &bodies[at..bodies.len().min(at + MOST)];
        tries += 1;
        match write(sink, hand) {
            Ok(Passed { behind, .. }) => (at, tries) = (at + 1 + behind.len(), 0),
            Err(Failed::Lasting(why)) => {
                letters.push((bodies[at].to_string(), why));
                (at, tries) = (at + 1, 0);
            }
            // a machine with much to do may be late once
            Err(_) if tries < 3 => std::thread::sleep(Duration::from_millis(200)),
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
    assert_eq!(passed(write(&sink, &hand)), 1, "the first one, alone");
    let answer = write(&sink, &hand[1..]);
    assert!(matches!(&answer, Err(Failed::Answered { why, .. }) if why.starts_with("Postgres 57P01")), "{answer:?}");
    assert_eq!(column(db.sql("select count(*) from $s.t")), ["1"]);
    db.sql("insert into $s.t values (9, 'it goes on')");
    assert_eq!(all(&sink, &hand[1..]), []);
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
    // a `select` has a transaction for each message
    for (n, said) in [(50000, "50000 rows"), (0, "0 rows"), (7, "7 rows")] {
        let done = write(&sink, &[&format!(r#"{{"n": {n}}}"#), r#"{"n": 1}"#]).unwrap();
        assert_eq!(done, Passed { first: Some(said.to_string()), behind: vec![], already: false });
    }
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
    let (good, bad) = (body("9007199254740993.0"), body("9007199254740993.5"));
    let letters = all(&sink, &[&good, &bad]);
    assert!(letters.len() == 1 && letters[0].1.starts_with("Postgres 22P02"), "a number that a double would round to a whole one: {letters:?}");
    let held = db.sql("select total, net, lines, raw, whole, said from $s.sums");
    assert_eq!(held, [[total, net, lines, raw, "9007199254740993", "1.50"].map(|one| Some(one.to_string()))]);
}

/// A number of a list is held as a number alone is.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_number_of_a_list_is_held_as_the_message_writes_it() {
    let mut db = Db::new("out_lists");
    db.sql("create table $s.held (how text, n numeric, s text)");
    let sql = "insert into $s.held select 'list', n, t from unnest({n}::numeric[], {n}::text[]) u(n, t)";
    let ctx = unit(&db, "lists", json!(sql), json!({}));
    let (a, b) = ("12345678901234567.89", "1234567890123456789012");
    assert_eq!(all(&Sink::of(&ctx).unwrap(), &[&format!(r#"{{"n": [{a}, {b}]}}"#)]), []);
    let alone = "insert into $s.held values ('alone', {a}::numeric, {a}::numeric::text), ('alone', {b}::numeric, {b}::numeric::text)";
    let ctx = unit(&db, "alone", json!(alone), json!({}));
    assert_eq!(all(&Sink::of(&ctx).unwrap(), &[&format!(r#"{{"a": {a}, "b": {b}}}"#)]), []);
    let ctx = unit(&db, "whole", json!("insert into $s.held select 'int8', n from unnest({n}::int8[]) n"), json!({}));
    let letters = all(&Sink::of(&ctx).unwrap(), &[&format!(r#"{{"n": [9223372036854775807, {b}]}}"#)]);
    assert!(letters.len() == 1 && letters[0].1.starts_with("Postgres 22003"), "the server refuses the longer one: {letters:?}");
    let held = db.sql("select how, n, s from $s.held order by how, n");
    let row = |how: &str, n: &str| [how, n, n].map(|one| Some(one.to_string()));
    assert_eq!(held, [row("alone", a), row("alone", b), row("list", a), row("list", b)]);
}

/// A table that a function makes for its transaction holds the rows of one
/// message: messages that wait are each called in a transaction of their own.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn what_a_called_function_makes_for_its_transaction_is_of_one_message() {
    let mut db = Db::new("out_calls");
    db.sql("create table $s.order_lines (id text, line int)");
    db.sql(
        "create function $s.load_order(jsonb) returns void language plpgsql as $f$ begin \
         create temp table if not exists l (line int) on commit drop; \
         insert into l select line from jsonb_to_recordset($1 -> 'lines') as x(line int); \
         insert into $s.order_lines select $1 ->> 'id', l.line from l; end $f$",
    );
    let ctx = unit(&db, "calls", json!("select $s.load_order({@body}::jsonb)"), json!({}));
    let bodies = ["a", "b", "c"].map(|id| format!(r#"{{"id": "{id}", "lines": [{{"line": 1}}, {{"line": 2}}]}}"#));
    assert_eq!(all(&Sink::of(&ctx).unwrap(), &bodies.each_ref().map(String::as_str)), []);
    let held = db.sql("select id || ' ' || count(*) from $s.order_lines group by id order by id");
    assert_eq!(column(held), ["a 2", "b 2", "c 2"]);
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
    assert_eq!(write(&sink, &[r#"{"id": 7}"#]), Ok(Passed { first: said, ..Passed::default() }));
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
    assert_eq!(write(&sink, &["{}"]), Ok(Passed { first: Some("1 row".into()), ..Passed::default() }));
    assert_eq!(column(db.sql("select level from $s.levels")), ["serializable"]);
}

/// How the unit `name` is run when it writes each message once.
fn onced(db: &Db, name: &str, sql: &Value) -> Ctx {
    unit(db, name, sql.clone(), json!({"ONCE": format!("{}.done", db.schema)}))
}

/// The same as another instance, with a connection of its own in this process.
fn other(db: &Db, name: &str, sql: &Value) -> Ctx {
    let ctx = onced(db, name, sql);
    Ctx { name: ctx.service().to_string(), ..ctx }
}

/// The first of them, once it has its table, which its own error says how to
/// make.
fn once(db: &mut Db, name: &str, sql: &Value) -> Ctx {
    let ctx = onced(db, name, sql);
    let why = Sink::of(&ctx).unwrap().start().unwrap_err();
    let (said, table) = why.split_once(": create table ").unwrap_or_else(|| panic!("{why}"));
    assert!(said.starts_with("ONCE: Postgres 42P01"), "{said}");
    db.sql(&format!("create table {table}"));
    ctx
}

/// Whatever its statements would do a second time: one would be refused, and
/// the other would write a second row.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_what_comes_again_is_not_written_again() {
    let mut db = Db::new("out_once");
    db.sql("create table $s.log (at bigserial, id int)");
    let ctx = once(&mut db, "once", &json!(["insert into $s.t values ({id}, {v})", "insert into $s.log (id) values ({id})"]));
    let sink = Sink::of(&ctx).unwrap();
    sink.start().unwrap();
    assert!(db.sql("select * from $s.done").is_empty(), "the test of the table keeps nothing");
    let bodies: Vec<String> = (0..300).map(|id| json!({"id": id, "v": "a"}).to_string()).collect();
    let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
    // what comes again is the whole, its end, and a part with what is new
    for group in [&bodies[..200], &bodies[..200], &bodies[130..200], &bodies[190..]] {
        assert_eq!(all(&sink, group), []);
    }
    assert_eq!(column(db.sql("select id from $s.log order by at")), (0..300).map(|id| id.to_string()).collect::<Vec<_>>());
    assert_eq!(db.sql("select count(*) from $s.t")[0][0].as_deref(), Some("300"));
    let kept = db.sql("select unit, count(distinct message) from $s.done group by unit");
    assert_eq!(kept, [[Some(ctx.service().to_string()), Some("300".into())]]);
}

/// The one that is slow, and the one to which the bus gave the message again.
/// The second waits for what the first one does. Where the first one's session
/// ends, its message is written by the other, and is accused of nothing.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_two_instances_that_hold_a_message_write_it_once() {
    let mut db = Db::new("out_twice");
    db.sql("create table $s.log (at bigserial, id int)");
    let sql = json!(["insert into $s.log (id) values ({id})", "select pg_sleep({s}) as \"$s\""]);
    once(&mut db, "twice", &sql);
    let written = Ok(Passed { first: Some("1 row, 1 row".into()), ..Passed::default() });
    let already = Ok(Passed { first: Some(format!("already written ({}.done)", db.schema)), behind: vec![], already: true });
    let waits = "select pid from pg_stat_activity where datname = current_database() and query like '%$s%' and wait_event";
    for dies in [false, true] {
        let message = json!({"id": i32::from(dies), "s": 1}).to_string();
        std::thread::scope(|scope| {
            let run = |ctx: Ctx| {
                let message = &message;
                scope.spawn(move || write(&Sink::of(&ctx).unwrap(), &[message]))
            };
            let one = run(onced(&db, "twice", &sql));
            let writes = until(&mut db, &format!("{waits} = 'PgSleep'"));
            let two = run(other(&db, "twice", &sql));
            until(&mut db, &format!("{waits}_type = 'Lock'"));
            if dies {
                db.sql(&format!("select pg_terminate_backend({writes})"));
                assert_eq!(one.join().unwrap(), already);
                assert_eq!(two.join().unwrap(), written);
            } else {
                assert_eq!(one.join().unwrap(), written);
                assert_eq!(two.join().unwrap(), already);
            }
        });
    }
    assert_eq!(column(db.sql("select id from $s.log order by at")), ["0", "1"]);
}

/// Both read the whole backlog at once, as after a cut of the bus.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_two_instances_that_hold_a_backlog_write_it_once() {
    let mut db = Db::new("out_race");
    db.sql("create table $s.log (at bigserial, id int)");
    let sql = json!("insert into $s.log (id) values ({id})");
    once(&mut db, "race", &sql);
    let bodies: Vec<String> = (0..2000).map(|id| json!({"id": id}).to_string()).collect();
    let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
    let together = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for ctx in [onced(&db, "race", &sql), other(&db, "race", &sql)] {
            let (bodies, together) = (&bodies, &together);
            scope.spawn(move || {
                let sink = Sink::of(&ctx).unwrap();
                sink.start().unwrap();
                together.wait();
                assert_eq!(all(&sink, bodies), []);
            });
        }
    });
    let ids = column(db.sql("select count(*) || ' ' || count(distinct id) from $s.log"));
    assert_eq!(ids, ["2000 2000"]);
}

/// The first value that `sql` gives, once it gives a row.
fn until(db: &mut Db, sql: &str) -> String {
    let end = Instant::now() + Duration::from_secs(20);
    while Instant::now() < end {
        if let Some(row) = db.sql(sql).into_iter().next() {
            return row[0].clone().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("no row: {sql}")
}

/// Whoever publishes may choose the id that a message has.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_a_message_of_any_name_is_written_once() {
    let mut db = Db::new("out_names");
    let ctx = once(&mut db, "names", &json!("insert into $s.t values ({id}, 'a')"));
    let sink = Sink::of(&ctx).unwrap();
    // text that no compression makes short enough for the key of an index
    let long: String = (0..200).map(|n| crate::review::sha256_hex(&n.to_string())).collect();
    let names = [format!("a{}b", char::from(0)), long.clone(), format!("{long}b"), "漢 é".into(), String::new(), "it's".into()];
    let bodies: Vec<String> = (0..names.len()).map(|id| json!({"id": id}).to_string()).collect();
    let messages: Vec<(Option<&str>, &str)> = names.iter().map(|name| Some(name.as_str())).zip(bodies.iter().map(String::as_str)).collect();
    for (said, already) in [("1 row".to_string(), false), (format!("already written ({}.done)", db.schema), true)] {
        assert_eq!(named(&sink, &messages), Ok(Passed { first: Some(said.clone()), behind: vec![Some(said); names.len() - 1], already }));
    }
}

/// The table keeps no name any more, and the sink runs: no message is said to be
/// written, nor lost.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_a_trigger_that_comes_while_the_sink_runs_holds_it() {
    let mut db = Db::new("out_kept_out");
    let ctx = once(&mut db, "kept_out", &json!("insert into $s.t values ({id}, 'a')"));
    let sink = Sink::of(&ctx).unwrap();
    sink.start().unwrap();
    let bodies: Vec<String> = (1..=6).map(|id| json!({"id": id}).to_string()).collect();
    let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
    assert_eq!(passed(write(&sink, &bodies[..2])), 2);
    db.sql("create function $s.none() returns trigger language plpgsql as 'begin return null; end'");
    db.sql("create trigger none before insert on $s.done for each row execute function $s.none()");
    let why = format!("ONCE: {}.done: a rule or a trigger keeps a name out of it", db.schema);
    let answer = write(&sink, &bodies[2..]);
    assert!(matches!(&answer, Err(Failed::Down { why: said, .. }) if said.starts_with(&why)), "{answer:?}");
    // those whose rows are there are settled, and nothing is written
    assert_eq!(passed(write(&sink, &bodies)), 2);
    assert_eq!(db.sql("select count(*) from $s.t")[0][0].as_deref(), Some("2"));
    db.sql("drop trigger none on $s.done");
    assert_eq!(passed(write(&sink, &bodies[2..])), 4);
    assert_eq!(db.sql("select count(*), count(distinct message) from $s.done"), [[Some("6".to_string()), Some("6".into())]]);
}

/// The connection is cut while the server commits, which it goes on to do: the
/// message is found written, and not before that transaction has ended.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_a_commit_that_goes_on_without_its_client_is_waited_for() {
    let mut db = Db::new("out_unheard");
    db.sql("create function $s.slow() returns trigger language plpgsql as 'begin perform pg_sleep(1.5); return null; end'");
    db.sql("create constraint trigger slow after insert on $s.t deferrable initially deferred for each row when (new.id > 1) execute function $s.slow()");
    let proxy = Proxy::new();
    let sql = json!("insert into $s.t values ({id}, 'a')");
    db.sql("create table $s.done (unit text, message text, at timestamptz not null default now(), primary key (unit, message))");
    let at = json!({"ONCE": format!("{}.done", db.schema), "URL": format!("postgres://127.0.0.1:{}{}", proxy.port, server().path()), "TIMEOUT_MS": 15_000});
    let ctx = unit(&db, "unheard", sql, at);
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(write(&sink, &[r#"{"id": 1}"#])), 1);
    let commits = "select pid from pg_stat_activity where wait_event = 'PgSleep' and query = 'commit' and application_name like '%$s%'";
    let said = Some(format!("already written ({}.done)", db.schema));
    let (two, one) = ([r#"{"id": 2}"#, r#"{"id": 3}"#], [r#"{"id": 4}"#]);
    for hand in [&two[..], &one[..]] {
        let given = std::thread::scope(|scope| {
            let given = scope.spawn(|| write(&Sink::of(&ctx).unwrap(), hand));
            until(&mut db, commits);
            proxy.cut();
            given.join().unwrap()
        });
        assert_eq!(given, Ok(Passed { first: said.clone(), behind: vec![said.clone(); hand.len() - 1], already: false }));
    }
    assert_eq!(column(db.sql("select id from $s.t order by id")), ["1", "2", "3", "4"]);
}

/// The server does not time a commit, and goes on with one that outlasts its
/// try: it is done in the end, or it is not, and then the next message says.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_a_commit_that_outlasts_its_try_is_waited_for() {
    let mut db = Db::new("out_late");
    db.sql("create function $s.late() returns trigger language plpgsql as 'begin perform pg_sleep(3); if new.id = 3 then raise ''not that one''; end if; return null; end'");
    db.sql("create constraint trigger late after insert on $s.t deferrable initially deferred for each row execute function $s.late()");
    db.sql("create table $s.done (unit text, message text, at timestamptz not null default now(), primary key (unit, message))");
    let at = json!({"ONCE": format!("{}.done", db.schema), "TIMEOUT_MS": 2_000});
    let ctx = unit(&db, "late", json!("insert into $s.t values ({id}, 'a')"), at);
    let sink = Sink::of(&ctx).unwrap();
    let said = Some(format!("already written ({}.done)", db.schema));
    assert_eq!(write(&sink, &[r#"{"id": 2}"#]), Ok(Passed { first: said, behind: vec![], already: false }));
    let answer = write(&sink, &[r#"{"id": 3}"#]);
    assert!(matches!(&answer, Err(Failed::Answered { why, .. }) if why.ends_with("no answer in time")), "{answer:?}");
    assert_eq!(column(db.sql("select id from $s.t order by id")), ["2"]);
}

/// Nobody hears whether a commit was done, and nobody can ask; then the session
/// of the next try ends before the server has said a word of the name. The
/// message is accused of that only where it is not written.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_the_table_is_asked_before_a_message_is_accused() {
    let mut db = Db::new("out_accused");
    db.sql("create table $s.done (unit text, message text, at timestamptz not null default now(), primary key (unit, message))");
    let proxy = Proxy::new();
    let at = json!({"ONCE": format!("{}.done", db.schema), "URL": format!("postgres://127.0.0.1:{}{}", proxy.port, server().path())});
    for (id, commit) in [(1, Way::After("commit")), (2, Way::Before("commit"))] {
        let ctx = unit(&db, &format!("accused_{id}"), json!("insert into $s.t values ({id}, 'a')"), at.clone());
        // each try is that of another run
        let tries = |id: usize| write(&Sink::of(&ctx).unwrap(), &[&json!({"id": id}).to_string()]);
        proxy.ways.lock().unwrap().extend([commit, Way::Closed, Way::Before("idle_in_transaction")]);
        let answer = tries(id);
        assert!(matches!(&answer, Err(Failed::Down { why, .. }) if why.contains("; whether the message is written is not known: ")), "{answer:?}");
        let answer = tries(id);
        match id {
            1 => assert_eq!(answer, Ok(Passed { first: Some(format!("already written ({}.done)", db.schema)), behind: vec![], already: true })),
            _ => assert!(matches!(answer, Err(Failed::Answered { .. })), "{answer:?}"),
        }
        assert!(proxy.ways.lock().unwrap().is_empty());
        assert_eq!(passed(tries(id + 10)), 1, "the one behind it");
    }
    assert_eq!(column(db.sql("select id from $s.t order by id")), ["1", "11", "12"]);
}

/// Alone in its transaction, or behind others.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn what_a_message_sets_is_not_seen_by_the_next_one() {
    let mut db = Db::new("out_sets");
    db.sql("create table $s.log (at bigserial, id int, tenant text)");
    for (n, sets) in ["select set_config('play.tenant', 'x', true)", "set local play.tenant = 'x'"].into_iter().enumerate() {
        let insert = "insert into $s.log (id, tenant) values ({id}, coalesce(current_setting('play.tenant', true), ''))";
        let ctx = unit(&db, &format!("sets_{n}"), json!([insert, sets]), json!({}));
        assert_eq!(all(&Sink::of(&ctx).unwrap(), &[r#"{"id": 1}"#, r#"{"id": 2}"#, r#"{"id": 3}"#]), []);
        assert_eq!(column(db.sql("select tenant from $s.log where tenant <> ''")), Vec::<String>::new(), "{sets}");
    }
    // nor the rows of a table that is of the transaction, which functions fill and read
    db.sql("create function $s.fill(id int) returns void language plpgsql as 'begin insert into lines values (id); end'");
    db.sql("create function $s.pour() returns void language plpgsql as 'begin insert into $s.log (id, tenant) select l.id, ''line'' from lines l; end'");
    let lines = json!(["create temp table if not exists lines (id int) on commit drop", "select $s.fill({id})", "select $s.pour()"]);
    let ctx = unit(&db, "temporary", lines, json!({}));
    assert_eq!(all(&Sink::of(&ctx).unwrap(), &[r#"{"id": 1}"#, r#"{"id": 2}"#, r#"{"id": 3}"#]), []);
    assert_eq!(column(db.sql("select id from $s.log where tenant = 'line' order by at")), ["1", "2", "3"]);
}

/// The schema of a function, or the database itself, is away for a while: the
/// server says so with codes that it has for values too.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn what_is_away_for_every_message_is_the_fault_of_none() {
    let mut db = Db::new("out_away");
    db.sql("drop schema if exists $s_g cascade");
    db.sql("create schema $s_f");
    db.sql("create function $s_f.add(n int) returns void language sql as 'insert into $s.t values (n)'");
    let ctx = unit(&db, "function", json!("select $s_f.add({id})"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(write(&sink, &[r#"{"id": 1}"#])), 1);
    db.sql("alter schema $s_f rename to $s_g");
    for _ in 0..2 {
        let answer = write(&sink, &[r#"{"id": 2}"#, r#"{"id": 3}"#]);
        assert!(matches!(&answer, Err(Failed::Down { why, .. }) if why.contains("3F000")), "{answer:?}");
    }
    db.sql("alter schema $s_g rename to $s_f");
    assert_eq!(all(&sink, &[r#"{"id": 2}"#, r#"{"id": 3}"#]), []);
    db.sql("drop schema $s_f cascade");
    // a database that lets nobody in
    let at = server();
    let url = json!({"URL": format!("postgres://{}:{}/template0", at.host_str().unwrap(), at.port().unwrap_or(5432))});
    let ctx = unit(&db, "closed", json!("select {id}::int"), url);
    let answer = write(&Sink::of(&ctx).unwrap(), &[r#"{"id": 1}"#]);
    assert!(matches!(&answer, Err(Failed::Down { why, .. }) if why.contains("55000")), "{answer:?}");
}

/// The database is well and its session goes on, but a partition is missing, a
/// sequence is at its end, a view was never filled: what it says has the code
/// of a wrong value, or of a rule that somebody wrote.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn what_the_database_is_not_ready_for_is_the_fault_of_no_message() {
    let mut db = Db::new("out_unready");
    db.sql("create table $s.parts (id int, at date) partition by range (at)");
    db.sql("create table $s.p26 partition of $s.parts for values from ('2026-01-01') to ('2027-01-01')");
    let ctx = unit(&db, "parts", json!("insert into $s.parts values ({id}, {at})"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let hand = [r#"{"id": 1, "at": "2026-12-31"}"#, r#"{"id": 2, "at": "2027-01-01"}"#, r#"{"id": 3, "at": "2026-12-31"}"#];
    assert_eq!(passed(write(&sink, &hand)), 1);
    // the month that begins, or a date that nobody meant: the next one says
    let answer = write(&sink, &hand[1..]);
    assert!(matches!(&answer, Err(Failed::Answered { why, .. }) if why.contains("no partition")), "{answer:?}");
    db.sql("create table $s.p27 partition of $s.parts for values from ('2027-01-01') to ('2028-01-01')");
    assert_eq!(all(&sink, &hand[1..]), []);

    db.sql("create sequence $s.numbers start 2 maxvalue 2");
    let ctx = unit(&db, "numbers", json!("insert into $s.t values ({id}, nextval('$s.numbers'))"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    assert_eq!(passed(write(&sink, &[r#"{"id": 1}"#])), 1);
    let answer = write(&sink, &[r#"{"id": 2}"#]);
    assert!(matches!(&answer, Err(Failed::Down { why, .. }) if why.contains("2200H")), "{answer:?}");
    db.sql("alter sequence $s.numbers maxvalue 9");
    assert_eq!(all(&sink, &[r#"{"id": 2}"#]), []);

    db.sql("create materialized view $s.rates as select 1 as rate with no data");
    let ctx = unit(&db, "rates", json!("insert into $s.t select {id}::int, rate::text from $s.rates"), json!({}));
    let sink = Sink::of(&ctx).unwrap();
    let answer = write(&sink, &[r#"{"id": 3}"#]);
    assert!(matches!(&answer, Err(Failed::Down { why, .. }) if why.contains("55000")), "{answer:?}");
    db.sql("refresh materialized view $s.rates");
    assert_eq!(all(&sink, &[r#"{"id": 3}"#]), []);
    // the same code, which a rule of this database gives of a row
    db.sql("create function $s.closed() returns trigger language plpgsql as 'begin raise exception ''closed'' using errcode = ''55000''; end'");
    db.sql("create trigger closed before insert on $s.t for each row when (new.id = 4) execute function $s.closed()");
    assert_eq!(all(&sink, &[r#"{"id": 4}"#, r#"{"id": 5}"#]), [(r#"{"id": 4}"#.to_string(), "Postgres 55000: closed".to_string())]);
}

/// Before the first message, and in the test of the unit.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn with_once_a_table_that_cannot_keep_a_name_is_refused() {
    let mut db = Db::new("out_no_once");
    let schema = db.schema.clone();
    let role = format!("{schema}_role");
    db.sql(&format!("create role {role} login password 'role-only'"));
    db.sql(&format!("grant usage on schema $s to {role}"));
    db.sql(&format!("grant insert on $s.t to {role}"));
    db.sql("create function $s.none() returns trigger language plpgsql as 'begin return null; end'");
    let (good, asks) = ("(unit text, message text, at timestamptz not null default now(), primary key (unit, message))", "create table");
    let as_role = json!({"USERNAME": role, "PASSWORD": "role-only"});
    for (n, (made, more, why)) in [
        ("create table $s.o (unit text, message text)", json!({}), "ONCE: Postgres 42P10"),
        ("create table $s.o (unit text, message text primary key)", json!({}), "ONCE: Postgres 42P10"),
        ("create table $s.o (message text primary key)", json!({}), "ONCE: Postgres 42703"),
        ("create table $s.o (unit text, message text, n int not null, primary key (unit, message))", json!({}), "ONCE: Postgres 23502"),
        (&format!("create table $s.o {good}"), as_role.clone(), "ONCE: Postgres 42501"),
        (&format!("create table $s.o {good}"), json!({}), ""),
    ]
    .into_iter()
    .enumerate()
    {
        let (mut config, sql) = (json!({"ONCE": format!("{schema}.o")}), json!("insert into $s.t values ({id}, 'a')"));
        config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let ctx = unit(&db, &format!("no_once_{n}"), sql, config);
        db.sql("drop table if exists $s.o");
        db.sql(made);
        let said = SqlOut.probe(&ctx);
        if why.is_empty() {
            assert!(said.unwrap().ends_with(&format!("; writes each message once, by {schema}.o")));
            db.sql("create trigger none before insert on $s.o for each row execute function $s.none()");
            assert!(SqlOut.probe(&ctx).unwrap_err().starts_with(&format!("ONCE: {schema}.o: a rule or a trigger keeps a name out of it")));
            continue;
        }
        let said = said.unwrap_err();
        assert!(said.starts_with(why) && Sink::of(&ctx).unwrap().start().unwrap_err() == said, "{made}: {said}");
        assert_eq!(said.contains(asks), why.contains(" 42P10") || why.contains(" 42703"), "{said}");
        if why.contains("42501") {
            db.sql(&format!("grant select, insert on $s.o to {role}"));
            assert!(SqlOut.probe(&ctx).is_ok());
        }
    }
    db.sql("drop schema $s cascade");
    db.sql(&format!("drop role {role}"));
    db.sql("create schema $s");
}
