//! The source between a real Postgres and a bus of its own. The tests are
//! ignored: they need `VEJAS_TEST_POSTGRES`, as the service's do, and a
//! `nats-server` on the path. Each works in a schema of its own.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use serde_json::json;
use vejas_connector::Host;

use super::super::client::{Connection, Work};
use super::super::rpc::live_tests::{server, Db, Proxy, Way};
use super::*;
use crate::flows::hold::tests::Server;

/// Takes the first rows of an outbox, past those that another session locks.
const TAKE: &str = "with taken as (delete from $s.outbox where id in \
    (select id from $s.outbox order by id limit 100 for update skip locked) returning id, kind, body) \
    select * from taken order by id";

/// The same, and a row is its kind alone.
const KINDS: &str = "with taken as (delete from $s.outbox where id in \
    (select id from $s.outbox order by id limit 100 for update skip locked) returning id, kind) \
    select kind from taken order by id";

/// What commits a transaction, and not what begins one.
const COMMIT: &str = "commit\0";

type Then = (usize, Box<dyn Fn() + Send>);

/// What a unit says, and what is done as soon as it has published so many
/// rows.
#[derive(Default)]
struct Said {
    published: AtomicUsize,
    failed: Mutex<Vec<String>>,
    troubles: Mutex<Vec<Option<String>>>,
    then: Mutex<Option<Then>>,
}

impl Said {
    fn failed(&self) -> Vec<String> {
        std::mem::take(&mut *self.failed.lock().unwrap())
    }
}

impl Host for Said {
    fn observing(&self) -> bool {
        false
    }
    fn hop(&self, hop: HopEvent<'_>) {
        if let Some(why) = hop.error {
            return self.failed.lock().unwrap().push(why);
        }
        let published = self.published.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((_, then)) = self.then.lock().unwrap().take_if(|(at, _)| *at == published) {
            then();
        }
    }
    fn trouble(&self, _: &str, _: &str, why: Option<&str>) {
        self.troubles.lock().unwrap().push(why.map(str::to_string));
    }
}

/// An outbox, a bus, and where a unit that stands between them finds the
/// database.
struct Bench {
    db: Db,
    bus: Server,
    port: u16,
    said: Arc<Said>,
}

impl Bench {
    fn new(name: &str) -> Bench {
        let mut db = Db::new(&format!("poll_{name}"));
        db.sql("create table $s.outbox (id bigserial primary key, kind text, body jsonb)");
        Bench { db, bus: Server::start(), port: server().port().unwrap_or(5432), said: Arc::default() }
    }

    /// Puts a row of each of these kinds in the outbox.
    fn put(&mut self, kinds: &[&str]) {
        for kind in kinds {
            self.db.sql(&format!("insert into $s.outbox (kind, body) values ('{kind}', '{{\"of\": \"{kind}\"}}')"));
        }
    }

    /// How many rows are in the outbox.
    fn left(&mut self) -> usize {
        self.db.sql("select count(*) from $s.outbox")[0][0].as_ref().unwrap().parse().unwrap()
    }

    /// The unit's place: one for each test, since the units of one place take
    /// turns.
    fn place(&self) -> String {
        format!("connector:orders_{}", self.db.schema)
    }

    /// The unit of a manifest with these settings, beside those that say where
    /// things are. `$s` of its `SQL` is the schema.
    fn ctx(&self, given: Value) -> Ctx {
        let at = server();
        let mut all = json!({
            "URL": format!("postgres://{}:{}{}", at.host_str().unwrap(), self.port, at.path()),
            "USERNAME": at.username(), "PASSWORD": at.password().unwrap_or_default(), "TLS": false,
            "SQL": TAKE, "SUBJECT": "orders", "TIMEOUT_MS": 20_000,
        });
        all.as_object_mut().unwrap().extend(given.as_object().unwrap().clone());
        all["SQL"] = all["SQL"].as_str().unwrap().replace("$s", &self.db.schema).into();
        Ctx {
            name: format!("connector:{}", self.db.schema),
            place: self.place(),
            nats_url: format!("nats://{}", self.bus.at),
            stream: "T".into(),
            subj_root: "vx".into(),
            config: vejas_connector::settings::read("sql-poll", &SQL_POLL, all.as_object().unwrap().clone(), &Default::default()).unwrap(),
            running: Arc::new(AtomicBool::new(true)),
            host: self.said.clone(),
            acts: Arc::default(),
            health: None,
            durable_as: None,
            load: vejas_connector::durable::Load::now(),
        }
    }

    /// What the bus has: the headers and the row of each message.
    fn messages(&self) -> Vec<(String, Value)> {
        let (mut from, mut all) = (1, Vec::new());
        while let Some(held) = self.bus.js.next_message("T", "vx.orders", from).unwrap() {
            from = held.sequence + 1;
            let bytes = |text: &str| B64.decode(text).unwrap();
            let headers = String::from_utf8(bytes(&held.headers.unwrap())).unwrap();
            all.push((headers, serde_json::from_slice(&bytes(&held.payload)).unwrap()));
        }
        all
    }

    fn ids(&self) -> Vec<String> {
        let id = |headers: &str| headers.lines().find_map(|line| line.strip_prefix("Nats-Msg-Id: ")).unwrap().to_string();
        self.messages().iter().map(|(headers, _)| id(headers)).collect()
    }

    /// The kinds of the messages, in the order that the bus has them.
    fn kinds(&self) -> Vec<String> {
        self.messages().iter().map(|(_, row)| row["kind"].as_str().unwrap().to_string()).collect()
    }

    /// The bus stores messages of so many bytes at most, or of any size (-1).
    fn stores_at_most(&self, bytes: i64) {
        let ask = |verb: &str, body: String| -> Value {
            let said = self.bus.nc.request(&format!("$JS.API.STREAM.{verb}.T"), body, Duration::from_secs(5)).unwrap();
            let said: Value = serde_json::from_slice(&said.data).unwrap();
            assert!(said["error"].is_null(), "{said}");
            said
        };
        let mut config = ask("INFO", String::new())["config"].clone();
        config["max_msg_size"] = bytes.into();
        ask("UPDATE", config.to_string());
    }

    /// A take that goes on, as a session that is lost leaves it.
    fn taken(&self, sql: &str) -> (Connection, Opened) {
        self.goes_on(&[&alone("vx", &self.place()).text, sql])
    }

    /// A transaction that has run these and goes on.
    fn goes_on(&self, texts: &[&str]) -> (Connection, Opened) {
        let (ctx, until) = (self.ctx(json!({})), soon());
        let mut connection = Source::of(&ctx).unwrap().session(until).unwrap().connection;
        let mut work = Vec::new();
        for text in texts {
            let text = text.replace("$s", &self.db.schema);
            let described = connection.describe(&text, until).unwrap();
            work.push(Work { text, isolates: false, described, values: vec![], rows_max: Some(1000), least: 0 });
        }
        let opened = connection.begin(60_000, &work, until).unwrap().unwrap();
        (connection, opened)
    }

    /// Ends a take that goes on, once the unit has said that it waits for it
    /// and for longer than a take of it may last.
    fn ends_it(&self, mut session: Connection, done: bool) -> std::thread::JoinHandle<()> {
        let said = self.said.clone();
        std::thread::spawn(move || {
            let published = said.published.load(Ordering::SeqCst);
            comes(|| said.troubles.lock().unwrap().iter().any(|why| why.as_deref() == Some(HELD)));
            std::thread::sleep(Duration::from_millis(2500));
            assert_eq!(said.published.load(Ordering::SeqCst), published);
            match done {
                true => session.commit(soon()).unwrap(),
                false => assert!(session.undo(soon())),
            }
        })
    }

    /// How often the unit has said that it waits for another take.
    fn held(&self) -> usize {
        self.said.troubles.lock().unwrap().iter().filter(|why| why.as_deref() == Some(HELD)).count()
    }

    /// Keeps on the bus, as the unit does before it publishes, a take of the
    /// rows of `opened` in the transaction `number`: their ids.
    fn keeps(&self, opened: &Opened, number: u64) -> Vec<String> {
        let ctx = self.ctx(json!({}));
        let (source, done) = (Source::of(&ctx).unwrap(), opened.done.last().unwrap());
        let rows: Vec<Message> = done.rows.iter().map(|row| source.message(&done.columns, row.clone(), &opened.times, &[])).collect();
        let mut record = Record::default().next(1, Some(number), rows.iter().map(|row| (&row.known_by[..], row.which)));
        let mut kept = Kept::of(&self.bus.js, &ctx.place);
        kept.read(|why| panic!("{why}")).unwrap();
        kept.write(&record.written(1 << 20).unwrap().0, Duration::from_secs(5)).unwrap();
        record.rows.iter().map(|row| row.id(&ctx.place)).collect()
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

/// The unit of `ctx`, as it is when it starts.
fn started(ctx: &Ctx) -> Poll<'_> {
    let poll = Poll::of(ctx).unwrap();
    poll.start().unwrap();
    poll
}

fn comes(mut what: impl FnMut() -> bool) {
    let until = soon();
    while !what() {
        assert!(Instant::now() < until, "it does not come");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Turns until one goes through: with little time for a take, a machine that
/// does other things may end one.
fn goes_through(bench: &Bench, poll: &mut Poll) {
    comes(|| {
        poll.turn();
        bench.said.failed().is_empty()
    });
}

/// How many of these there are, each counted once.
fn distinct(ids: impl IntoIterator<Item = String>) -> usize {
    ids.into_iter().collect::<std::collections::BTreeSet<_>>().len()
}

/// Two takes, of which the first one is more than what leaves at once.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn rows_are_published_in_their_order_and_once() {
    let mut bench = Bench::new("order");
    bench.db.sql("insert into $s.outbox (kind, body) select 'k' || n, jsonb_build_object('n', n, 'none', null) from generate_series(1, 2300) n");
    let sql = TAKE.replace("limit 100", "limit 1500").replace("kind, body)", "kind, body, timestamptz '2027-01-01 11:00+01' as at)");
    let ctx = bench.ctx(json!({"SQL": sql, "ROWS_MAX": 1500, "KEY_FIELD": "kind", "TIME_FIELD": "at"}));
    let mut poll = started(&ctx);
    poll.turn();
    assert_eq!(bench.said.failed(), Vec::<String>::new());
    let messages = bench.messages();
    assert_eq!((messages.len(), bench.left()), (2300, 0));
    for (n, (headers, row)) in (1..).zip(&messages) {
        assert_eq!(*row, json!({"id": n, "kind": format!("k{n}"), "body": {"n": n, "none": null}, "at": "2027-01-01T10:00:00.000Z"}));
        for header in [&format!("Vejas-Key: k{n}"), "Vejas-Time: 1798797600000", "Vejas-Time-Source: field"] {
            assert!(headers.lines().any(|line| line == header), "{header}: {headers}");
        }
    }
    let (ids, own) = (bench.ids(), format!("sql:{}:", ctx.place));
    let well = |id: &String| id.strip_prefix(&own).is_some_and(|hex| hex.len() == 32 && hex.bytes().all(|c| c.is_ascii_hexdigit()));
    assert!(ids.iter().all(well), "{}", ids[0]);
    assert_eq!(distinct(ids), 2300);
    poll.turn();
    assert_eq!((bench.messages().len(), bench.said.published.load(Ordering::SeqCst)), (2300, 2300));
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn equal_rows_are_as_many_messages() {
    let mut bench = Bench::new("equal");
    bench.put(&["a", "a", "b", "a"]);
    let ctx = bench.ctx(json!({"SQL": KINDS}));
    let mut poll = started(&ctx);
    poll.turn();
    assert_eq!((bench.kinds(), distinct(bench.ids())), (["a", "a", "b", "a"].map(String::from).into(), 4));
    // and more of them than a take gives, in one turn
    bench.put(&["c"; 7]);
    let ctx = bench.ctx(json!({"SQL": KINDS.replace("limit 100", "limit 2")}));
    poll = started(&ctx);
    poll.turn();
    assert_eq!((bench.left(), bench.kinds().len(), distinct(bench.ids()), poll.again), (0, 11, 11, false));
}

/// The third row is larger than what the stream stores. Those around it are on
/// the bus, and are there once when the take has gone through.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_the_bus_refuses_undoes_its_take() {
    let mut bench = Bench::new("refused");
    bench.put(&["a", "b", "c", "d", "e"]);
    bench.db.sql("update $s.outbox set body = to_jsonb(repeat('x', 3000)) where kind = 'c'");
    bench.stores_at_most(2000);
    let ctx = bench.ctx(json!({"KEY_FIELD": "kind"}));
    let mut poll = started(&ctx);
    for _ in 0..2 {
        poll.turn();
        let failed = bench.said.failed();
        assert!(failed.len() == 1 && failed[0].starts_with("row 3 of the take (kind \"c\") is refused by the bus"), "{failed:?}");
        assert_eq!((bench.left(), bench.kinds()), (5, ["a", "b", "d", "e"].map(String::from).into()));
    }
    // once, however many turns it lasts
    assert_eq!(bench.said.troubles.lock().unwrap().len(), 1);
    bench.stores_at_most(-1);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.left()), (0, 0));
    assert_eq!(bench.kinds(), ["a", "b", "d", "e", "c"]);
    assert_eq!(bench.said.troubles.lock().unwrap().last(), Some(&None));
}

/// The connection ends as the commit leaves: it was done, or it was not. At
/// the next turn nobody can ask, and nothing is taken.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_commit_whose_answer_is_lost_is_asked_about() {
    for (name, way) in [("done", Way::After(COMMIT)), ("undone", Way::Before(COMMIT))] {
        let proxy = Proxy::new();
        let mut bench = Bench::new(name);
        bench.port = proxy.port;
        bench.put(&["a", "b"]);
        let ctx = bench.ctx(json!({"SQL": KINDS}));
        proxy.ways.lock().unwrap().extend([way, Way::Closed]);
        let mut poll = started(&ctx);
        poll.turn();
        let failed = bench.said.failed();
        assert!(failed.len() == 1 && failed[0].starts_with("its rows are published, and not committed"), "{failed:?}");
        // an equal row, sent on purpose
        bench.put(&["a"]);
        poll.turn();
        let failed = bench.said.failed();
        assert!(failed.len() == 1 && failed[0].starts_with("Postgres at 127.0.0.1"), "{failed:?}");
        assert!(poll.unsure && bench.kinds() == ["a", "b"]);
        poll.turn();
        assert_eq!((bench.said.failed().len(), bench.left()), (0, 0), "{name}");
        assert_eq!((bench.kinds(), distinct(bench.ids())), (["a", "b", "a"].map(String::from).into(), 3), "{name}");
    }
}

/// A column more, while the unit has the statement as it was described before.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_table_that_changes_between_two_takes() {
    let mut bench = Bench::new("changes");
    bench.put(&["a"]);
    let ctx = bench.ctx(json!({"SQL": "delete from $s.outbox returning *"}));
    let mut poll = started(&ctx);
    poll.turn();
    bench.db.sql("alter table $s.outbox add column more int default 7");
    bench.put(&["b"]);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.left()), (0, 0));
    let rows: Vec<Value> = bench.messages().into_iter().map(|(_, row)| row).collect();
    assert_eq!(rows, [json!({"id": 1, "kind": "a", "body": {"of": "a"}}), json!({"id": 2, "kind": "b", "body": {"of": "b"}, "more": 7})]);
}

/// A session that was left holds the first rows, and the statement steps over
/// them. Its transaction is undone in the end, or committed, and the take that
/// waits for it gives each row the id that it is to have. So it is for a role
/// that gives up a lock early, and whose transactions see what was there when
/// they began.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn nothing_is_taken_before_the_last_take_has_ended() {
    for done in [false, true] {
        let mut bench = Bench::new("goes_on");
        let role = format!("{}_role", bench.db.schema);
        bench.db.sql(&format!("create role {role} superuser login password 'play-only'"));
        bench.db.sql(&format!("alter role {role} set lock_timeout = 50"));
        bench.db.sql(&format!("alter role {role} set default_transaction_isolation = 'repeatable read'"));
        bench.put(&["a", "b", "c", "d"]);
        let (session, opened) = bench.taken(&TAKE.replace("limit 100", "limit 2"));
        let ids = bench.keeps(&opened, opened.number.unwrap());
        let ctx = bench.ctx(json!({"TIMEOUT_MS": 1000, "USERNAME": role, "PASSWORD": "play-only"}));
        let ends = bench.ends_it(session, done);
        goes_through(&bench, &mut started(&ctx));
        ends.join().unwrap();
        // however often it has tried
        assert_eq!((bench.held(), bench.left()), (1, 0));
        let (kinds, given) = (bench.kinds(), bench.ids());
        match done {
            true => assert!(kinds == ["c", "d"] && given.iter().all(|id| !ids.contains(id)), "{kinds:?}"),
            false => assert!(kinds == ["a", "b", "c", "d"] && given[..2] == ids[..] && distinct(given) == 4, "{kinds:?}"),
        }
        bench.db.sql(&format!("drop role {role}"));
    }
}

/// Transactions that commit late put rows before those that were undone, and
/// each take is of three rows at most.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn rows_that_come_before_those_that_are_owed_leave_them_their_ids() {
    let proxy = Proxy::new();
    let mut bench = Bench::new("before");
    bench.port = proxy.port;
    bench.db.sql("insert into $s.outbox select n, 'k' || n, null from generate_series(10, 14) n");
    let ctx = bench.ctx(json!({"SQL": TAKE.replace("limit 100", "limit 3")}));
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    let mut poll = started(&ctx);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.left()), (1, 5));
    bench.db.sql("insert into $s.outbox select n, 'k' || n, null from generate_series(1, 2) n");
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.left()), (0, 0));
    assert_eq!(bench.kinds(), ["k10", "k11", "k12", "k1", "k2", "k13", "k14"]);
    assert_eq!(distinct(bench.ids()), 7);
}

/// The server lost the last take when it crashed: its number is one that the
/// server has not reached, or another transaction has it, the take of a unit
/// of another name, which none waits for. The rows are where they were, and
/// have the ids that they had. Or the number is too old: nobody can say, and
/// the take is taken for done.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_server_that_does_not_have_the_last_take() {
    for case in ["ahead", "another", "old"] {
        let mut bench = Bench::new("unknown");
        bench.put(&["a", "b"]);
        let (mut session, opened) = bench.taken(TAKE);
        let (_other, goes_on) = bench.goes_on(&[&alone("vx", "connector:others").text, "select pg_current_xact_id()::text"]);
        let number = match case {
            "ahead" => opened.number.unwrap() + 1_000_000_000,
            "another" => goes_on.number.unwrap(),
            _ => 100,
        };
        let ids = bench.keeps(&opened, number);
        assert!(session.undo(soon()));
        let ctx = bench.ctx(json!({}));
        started(&ctx).turn();
        assert_eq!((bench.said.failed().len(), bench.held(), bench.left()), (0, 0, 0));
        assert_eq!(bench.kinds(), ["a", "b"]);
        let given = bench.ids();
        assert!(if case == "old" { given.iter().all(|id| !ids.contains(id)) } else { given == ids }, "{case}: {given:?}");
    }
}

/// A table with a mark: the same row, with the same contents, as often as
/// somebody wants it sent, and by a unit that was started again too.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_is_sent_again_is_another_message() {
    let mut bench = Bench::new("again");
    bench.db.sql("create table $s.orders (id int primary key, kind text, sent_at timestamptz)");
    bench.db.sql("insert into $s.orders values (1, 'a')");
    let ctx = bench.ctx(json!({"SQL": "update $s.orders set sent_at = now() where sent_at is null returning id, kind"}));
    let mut poll = started(&ctx);
    for times in 1..5 {
        poll.turn();
        assert_eq!((bench.kinds().len(), distinct(bench.ids())), (times, times));
        bench.db.sql("update $s.orders set sent_at = null");
        if times == 2 {
            assert!(!poll.again, "a take between the two gave no row");
            poll = started(&ctx);
        }
    }
    assert!(bench.said.failed().is_empty());
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_statement_that_takes_nothing_is_refused() {
    let mut bench = Bench::new("nothing");
    bench.put(&["a", "b"]);
    let shows_the_forms = |failed: Vec<String>, begins: &str| {
        assert!(failed.len() == 1 && failed[0].starts_with(begins), "{failed:?}");
        assert!(failed[0].contains("`delete from ... returning ...`") && failed[0].contains("where sent_at is null returning"), "{failed:?}");
    };
    let select = "select id, kind from $s.outbox order by id";
    let ctx = bench.ctx(json!({"SQL": select}));
    started(&ctx).turn();
    shows_the_forms(bench.said.failed(), "SQL gives rows and writes nothing");
    assert_eq!(bench.kinds(), Vec::<String>::new());

    // what only locks them gives them once, and a restart knows it too
    let locks = bench.ctx(json!({"SQL": format!("{select} for update")}));
    let mut poll = started(&locks);
    for _ in 0..3 {
        poll.turn();
        shows_the_forms(bench.said.failed(), "SQL gives rows of this turn again, and writes nothing");
        assert_eq!(bench.kinds(), ["a", "b"]);
        poll = started(&locks);
    }
    assert_eq!(bench.left(), 2);
}

/// A statement that returns the mark that it sets: its time is another one at
/// each try, and the row is the same.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn rows_that_come_again_with_another_time_have_the_ids_that_they_had() {
    let proxy = Proxy::new();
    let mut bench = Bench::new("marks");
    bench.port = proxy.port;
    bench.db.sql("create table $s.orders (id int primary key, kind text, sent_at timestamptz, day timestamp)");
    bench.db.sql("insert into $s.orders values (1, 'a'), (2, 'b')");
    let ctx = bench.ctx(json!({"SQL": "update $s.orders set sent_at = now(), day = now() where sent_at is null returning *"}));
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    let mut poll = started(&ctx);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.messages().len()), (1, 2));
    poll.turn();
    // the bus knows the ids, and has each row once
    assert_eq!((bench.said.failed().len(), bench.said.published.load(Ordering::SeqCst), bench.messages().len()), (0, 4, 2));
}

/// What writes its rows and leaves them where they are gives them at each
/// turn, and not without a pause, whether or not it returns the mark that it
/// sets. So does one that only locks them, where the server does not count
/// what is written.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn rows_that_stay_are_published_once_a_turn() {
    let mut bench = Bench::new("stay");
    let (at, role) = (server(), format!("{}_uncounted", bench.db.schema));
    bench.db.sql(&format!("create role {role} superuser login password 'play-only'"));
    bench.db.sql(&format!("alter role {role} set track_counts = off"));
    bench.db.sql("alter table $s.outbox add column sent_at timestamptz");
    bench.put(&["a", "b"]);
    for (sql, user, password) in [
        ("update $s.outbox set kind = kind returning id, kind", at.username(), at.password().unwrap_or_default()),
        ("update $s.outbox set sent_at = now() returning *", at.username(), at.password().unwrap_or_default()),
        ("select id + 10 as id, kind from $s.outbox for update", &role, "play-only"),
    ] {
        let before = bench.messages().len();
        let ctx = bench.ctx(json!({"SQL": sql, "USERNAME": user, "PASSWORD": password}));
        // a turn that goes on for ever is cut
        let (running, published) = (ctx.running.clone(), bench.said.published.load(Ordering::SeqCst));
        *bench.said.then.lock().unwrap() = Some((published + 500, Box::new(move || running.store(false, Ordering::SeqCst))));
        let mut poll = started(&ctx);
        // the first turn has a take to compare the second one with
        for takes in [2, 3, 4] {
            poll.turn();
            assert_eq!((bench.said.failed().len(), bench.messages().len() - before), (0, 2 * takes), "{sql}");
        }
        assert!(poll.again && distinct(bench.ids()) == bench.messages().len());
    }
    bench.db.sql(&format!("drop role {role}"));
}

/// An `update` that leaves out no row that it has marked goes round its table:
/// the turn ends where rows that it has given come back, those of its first
/// take or others.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_turn_ends_where_its_table_begins_again() {
    for (name, rows, order) in [("round", 250, ""), ("round_large", 5_000, ""), ("round_ordered", 250, "order by sent_at nulls first")] {
        let mut bench = Bench::new(name);
        bench.db.sql("alter table $s.outbox add column sent_at timestamptz");
        bench.db.sql(&format!("insert into $s.outbox (kind) select 'k' || n from generate_series(1, {rows}) n"));
        let sql = format!(
            "update $s.outbox set sent_at = now() where id in (select id from $s.outbox {order} limit 100 for update skip locked) returning id, kind"
        );
        let ctx = bench.ctx(json!({"SQL": sql}));
        // a turn that goes on for ever is cut
        let running = ctx.running.clone();
        *bench.said.then.lock().unwrap() = Some((20_000, Box::new(move || running.store(false, Ordering::SeqCst))));
        let mut poll = started(&ctx);
        poll.turn();
        let messages = bench.messages().len();
        // with no order the rows are taken as they lie, and it is not always
        // those of the first take that come back first
        let most = if order.is_empty() { 3 * rows + 150 } else { 300 };
        assert!((200..=most).contains(&messages), "{name}: {messages}");
        assert!(poll.again && bench.said.failed().is_empty(), "{name}");
    }
}

/// A row that is changed while its turn goes on is a new state of it: it
/// leaves again, and the turn goes on to its end.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_changes_during_a_turn_leaves_again_in_it() {
    let mut bench = Bench::new("changes");
    bench.db.sql("alter table $s.outbox add column sent_at timestamptz");
    bench.db.sql("insert into $s.outbox (kind) select 'k' || n from generate_series(1, 250) n");
    let sql = "update $s.outbox set sent_at = now() where id in \
        (select id from $s.outbox where sent_at is null order by id limit 100 for update skip locked) returning id, kind";
    let ctx = bench.ctx(json!({"SQL": sql}));
    let other = Db::new("poll_changes_other");
    let change = format!(
        "update {0}.outbox set kind = 'changed', sent_at = null where id = 1; insert into {0}.outbox (kind) values ('late')",
        bench.db.schema
    );
    let change: Vec<String> = change.split(';').map(str::to_string).collect();
    let other = Mutex::new((other, change));
    *bench.said.then.lock().unwrap() = Some((150, Box::new(move || {
        let (db, change) = &mut *other.lock().unwrap();
        change.iter().for_each(|one| drop(db.sql(one)));
    })));
    let mut poll = started(&ctx);
    poll.turn();
    let kinds = bench.kinds();
    assert_eq!(kinds.len(), 252);
    assert!(kinds[250..].contains(&"changed".to_string()) && kinds[250..].contains(&"late".to_string()), "{:?}", &kinds[250..]);
    assert!(!poll.again && bench.said.failed().is_empty());
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_take_of_more_rows_than_it_may_give_is_undone() {
    let mut bench = Bench::new("many");
    bench.put(&["a", "b", "c"]);
    let ctx = bench.ctx(json!({"ROWS_MAX": 2}));
    started(&ctx).turn();
    assert_eq!(bench.said.failed(), ["SQL gives more than 2 rows: put a `limit` in it, or raise ROWS_MAX"]);
    assert_eq!((bench.messages().len(), bench.left()), (0, 3));
    let ctx = bench.ctx(json!({"ROWS_MAX": 2, "SQL": TAKE.replace("limit 100", "limit 2")}));
    started(&ctx).turn();
    assert_eq!((bench.said.failed().len(), bench.kinds()), (0, ["a", "b", "c"].map(String::from).into()));
    // and one of more bytes than are read
    bench.db.sql("insert into $s.outbox (kind) select repeat('x', 900000) from generate_series(1, 10)");
    let ctx = bench.ctx(json!({}));
    started(&ctx).turn();
    let failed = bench.said.failed();
    assert!(failed.len() == 1 && failed[0].starts_with("the answer is more than 8388608 bytes"), "{failed:?}");
    assert_eq!((bench.kinds().len(), bench.left()), (3, 10));
}

/// Nothing passes, those before it neither, until somebody makes it shorter.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_larger_than_a_message_is_named() {
    let mut bench = Bench::new("large");
    bench.put(&["a", "b", "c"]);
    bench.db.sql("update $s.outbox set body = to_jsonb(repeat('x', 1100000)) where kind = 'b'");
    let ctx = bench.ctx(json!({"KEY_FIELD": "kind"}));
    let mut poll = started(&ctx);
    poll.turn();
    let failed = bench.said.failed();
    assert!(failed.len() == 1 && failed[0].starts_with("row 2 of the take (kind \"b\") is 1100029 bytes, and a message of the bus takes 1048"), "{failed:?}");
    assert_eq!((bench.messages().len(), bench.left()), (0, 3));
    bench.db.sql("update $s.outbox set body = null where kind = 'b'");
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.kinds()), (0, ["a", "b", "c"].map(String::from).into()));
}

/// The unit is told to stop once the first thousand rows are on the bus. The
/// next one, which has only what the bus keeps, publishes each row once.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_stop_in_the_middle_of_a_take() {
    let mut bench = Bench::new("stop");
    bench.db.sql("insert into $s.outbox (kind) select 'k' || n from generate_series(1, 1500) n");
    let sql = TAKE.replace("limit 100", "limit 1500");
    let ctx = bench.ctx(json!({"SQL": sql, "ROWS_MAX": 1500}));
    let running = ctx.running.clone();
    *bench.said.then.lock().unwrap() = Some((1000, Box::new(move || running.store(false, Ordering::SeqCst))));
    started(&ctx).turn();
    assert_eq!((bench.messages().len(), bench.left(), bench.said.failed().len()), (1000, 1500, 0));
    let ctx = bench.ctx(json!({"SQL": sql, "ROWS_MAX": 1500}));
    started(&ctx).turn();
    let kinds: Vec<String> = (1..=1500).map(|n| format!("k{n}")).collect();
    assert_eq!((bench.kinds() == kinds, bench.left()), (true, 0));
}

/// Sends a signal to the bus. After one that stops it, comes back once none
/// of its threads runs: on a busy machine they answer for a while.
fn signals(bus: &Server, name: &'static str) -> impl Fn() + Send + 'static {
    let pid = bus.pid().to_string();
    move || {
        assert!(std::process::Command::new("kill").args([name, &pid]).status().unwrap().success());
        let stopped = |stat: String| stat.rsplit(") ").next().is_some_and(|state| state.starts_with('T'));
        let threads = || std::fs::read_dir(format!("/proc/{pid}/task")).unwrap().map(|one| one.unwrap().path().join("stat"));
        comes(|| name != "-STOP" || threads().all(|stat| std::fs::read_to_string(stat).is_ok_and(stopped)));
    }
}

/// The bus stops in the middle of a take, and goes on.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_bus_that_stops_in_the_middle_of_a_take() {
    let mut bench = Bench::new("silent");
    bench.db.sql("insert into $s.outbox (kind) select 'k' || n from generate_series(1, 1500) n");
    let ctx = bench.ctx(json!({"SQL": TAKE.replace("limit 100", "limit 1500"), "ROWS_MAX": 1500, "TIMEOUT_MS": 4000}));
    *bench.said.then.lock().unwrap() = Some((1000, Box::new(signals(&bench.bus, "-STOP"))));
    let mut poll = started(&ctx);
    comes(|| {
        poll.turn();
        bench.said.then.lock().unwrap().is_none()
    });
    let failed = bench.said.failed().pop();
    assert!(failed.as_ref().is_some_and(|why| why.starts_with("the bus ")), "{failed:?}");
    assert_eq!(bench.left(), 1500);
    signals(&bench.bus, "-CONT")();
    goes_through(&bench, &mut poll);
    let kinds: Vec<String> = (1..=1500).map(|n| format!("k{n}")).collect();
    assert_eq!((bench.kinds() == kinds, bench.left()), (true, 0));
}

/// The rows stay locked meanwhile: it is waited for as long as the take may
/// last, and no longer.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_bus_that_does_not_answer_is_waited_for_as_long_as_a_take_lasts() {
    let bench = Bench::new("waits");
    let ctx = bench.ctx(json!({"TIMEOUT_MS": 1500}));
    let poll = Poll::of(&ctx).unwrap();
    signals(&bench.bus, "-STOP")();
    let row = poll.source.message(&[Column { name: "id".into(), oid: 20, of: (0, 0) }], vec![Some("1".into())], &[], &[]);
    let began = Instant::now();
    let why = poll.publish_each(&[row], 0..1, false, false, poll.source.time()).unwrap_err();
    assert!(why.starts_with("the bus has not confirmed its rows"), "{why}");
    let lasted = began.elapsed();
    // by itself, a publish waits for five seconds
    assert!(lasted > Duration::from_secs(1) && lasted < Duration::from_secs(4), "{lasted:?}");
    // and the bus is not blamed for what came before
    let row = poll.source.message(&[Column { name: "id".into(), oid: 20, of: (0, 0) }], vec![Some("1".into())], &[], &[]);
    let why = poll.publish_each(&[row], 0..1, false, false, Time { stop: Instant::now(), ..poll.source.time() }).unwrap_err();
    assert!(why.starts_with("TIMEOUT_MS has passed before") && !why.contains("the bus"), "{why}");
}

/// A row was published by a take that was undone. Somebody takes it out of the
/// table, and puts an equal one there later. A take that finds nothing says
/// that it is gone.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_is_gone_is_owed_no_more() {
    let proxy = Proxy::new();
    let mut bench = Bench::new("gone");
    bench.port = proxy.port;
    bench.put(&["a"]);
    let ctx = bench.ctx(json!({"SQL": KINDS}));
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    let mut poll = started(&ctx);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.kinds().len()), (1, 1));
    bench.db.sql("delete from $s.outbox");
    poll.turn();
    assert!(!poll.record.owes());
    // as the bus keeps it too
    poll = started(&ctx);
    bench.put(&["a"]);
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.kinds().len(), distinct(bench.ids())), (0, 2, 2));
}

/// A row was published by a take that was undone. It changes, and is published
/// as it is then, by a take that is committed or not. Then it changes back:
/// its last message is no copy of the first one. The other row of the first
/// take did not change, and has one id throughout.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_changed_back_is_another_message() {
    for undone in [false, true] {
        let proxy = Proxy::new();
        let mut bench = Bench::new("back");
        bench.port = proxy.port;
        bench.db.sql("create table $s.orders (id int primary key, kind text, sent_at timestamptz)");
        bench.db.sql("insert into $s.orders values (1, 'a'), (2, 'x')");
        let ctx = bench.ctx(json!({"SQL": "update $s.orders set sent_at = now() where sent_at is null returning id, kind"}));
        // the first connection, and perhaps the second one
        proxy.ways.lock().unwrap().extend([true, undone].into_iter().filter(|cut| *cut).map(|_| Way::Before(COMMIT)));
        let mut poll = started(&ctx);
        // one take and no more: others could come all the time
        let mut take = |undone: bool| assert_eq!(poll.take().is_err(), undone);
        take(true);
        bench.db.sql("update $s.orders set kind = 'b' where id = 1");
        take(undone);
        bench.db.sql("update $s.orders set kind = 'a', sent_at = null where id = 1");
        take(false);
        assert_eq!((bench.kinds(), distinct(bench.ids())), (["a", "x", "b", "a"].map(String::from).into(), 4), "{undone}");
    }
}

/// Takes the orders that are to be sent, in the order of their ids.
const MARK: &str = "with taken as (update $s.orders set sent_at = now() where sent_at is null returning id, kind) \
    select * from taken order by id";

/// A table of orders, each of the kind "a", and the unit that marks them.
fn orders(name: &str, rows: usize) -> (Bench, Proxy, Ctx) {
    let proxy = Proxy::new();
    let mut bench = Bench::new(name);
    bench.port = proxy.port;
    bench.db.sql("create table $s.orders (id int primary key, kind text, sent_at timestamptz)");
    bench.db.sql(&format!("insert into $s.orders select n, 'a' from generate_series(1, {rows}) n"));
    let ctx = bench.ctx(json!({"SQL": MARK, "ROWS_MAX": rows}));
    (bench, proxy, ctx)
}

/// The ids that the record has for the rows of the take that was not
/// committed, in their order.
fn had(bench: &Bench, poll: &Poll) -> Vec<String> {
    poll.record.rows.iter().chain(&poll.record.owed).map(|row| row.id(&bench.place())).collect()
}

/// Messages that were on their way come to the bus: each is the order of a
/// number and a kind, under an id. How many the bus drops.
fn late(poll: &Poll, messages: impl IntoIterator<Item = (String, usize, &'static str)>) -> usize {
    let mut batch = poll.bus.batch_of_a_source();
    for (id, order, kind) in messages {
        let payload = Bytes::from(json!({"id": order, "kind": kind}).to_string());
        let envelope = Envelope { id: Some(id), ..Envelope::default() };
        batch.publish_with(&poll.subject, payload, &trace::Hop::begin(None).context(), &envelope).unwrap();
    }
    let answered = batch.confirm_answered().unwrap();
    assert!(answered.refused.is_empty());
    answered.duplicates.len()
}

/// A take is undone before the bus has any of its rows, the row changes, and
/// what was sent of it comes once the next take has published it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_message_that_comes_late_is_dropped_for_the_next_state_of_its_row() {
    let (mut bench, _proxy, ctx) = orders("late", 1);
    let mut poll = started(&ctx);
    bench.stores_at_most(10);
    assert!(poll.take().is_err());
    let had = had(&bench, &poll);
    bench.stores_at_most(-1);
    bench.db.sql("update $s.orders set kind = 'b'");
    assert!(poll.take().is_ok());
    assert_eq!(late(&poll, [(had[0].clone(), 1, "a")]), 1);
    assert_eq!((bench.kinds(), bench.ids(), bench.said.published.load(Ordering::SeqCst)), (vec!["b".to_string()], had, 1));
}

/// The same, and the bus has the former state: the last one follows it under an
/// id of its own.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_next_state_of_a_row_follows_a_former_one_that_the_bus_has() {
    let (mut bench, proxy, ctx) = orders("follows", 1);
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    let mut poll = started(&ctx);
    assert!(poll.take().is_err());
    let had = had(&bench, &poll);
    bench.db.sql("update $s.orders set kind = 'b'");
    assert!(poll.take().is_ok());
    assert_eq!(late(&poll, [(had[0].clone(), 1, "a")]), 1);
    assert_eq!((bench.kinds(), distinct(bench.ids()), bench.said.published.load(Ordering::SeqCst)), (["a", "b"].map(String::from).into(), 2, 2));
}

/// Two takes are undone, with or without their rows on the bus, and the row
/// changes between them, and before the third one or not.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_last_state_of_a_row_comes_last_after_two_takes_that_were_undone() {
    for (stored, third) in [(false, "c"), (false, "b"), (true, "c"), (true, "b")] {
        let (mut bench, proxy, ctx) = orders("twice", 1);
        if stored {
            proxy.ways.lock().unwrap().extend([Way::Before(COMMIT), Way::Before(COMMIT)]);
        } else {
            bench.stores_at_most(10);
        }
        let mut poll = started(&ctx);
        assert!(poll.take().is_err());
        let first = had(&bench, &poll)[0].clone();
        bench.db.sql("update $s.orders set kind = 'b'");
        assert!(poll.take().is_err());
        let second = had(&bench, &poll)[0].clone();
        bench.stores_at_most(-1);
        bench.db.sql(&format!("update $s.orders set kind = '{third}'"));
        assert!(poll.take().is_ok(), "{stored} {third}");
        // what has left: nothing under the second id before the bus had the
        // first one
        let mut sent = vec![(first.clone(), 1, "a"), (first, 1, "b")];
        if stored {
            sent = vec![sent.swap_remove(0), (second, 1, "b")];
        }
        late(&poll, sent);
        assert_eq!(bench.kinds().last().unwrap(), third, "{stored} {third}: {:?}", bench.kinds());
    }
}

/// A row is published by a committed take under the id of its former state,
/// and changes again: what may be on its way under the id that the take had
/// given it is dropped.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_id_that_a_committed_row_was_given_is_a_former_one() {
    let (mut bench, _proxy, ctx) = orders("own", 1);
    let mut poll = started(&ctx);
    bench.stores_at_most(10);
    assert!(poll.take().is_err());
    bench.db.sql("update $s.orders set kind = 'b'");
    assert!(poll.take().is_err());
    bench.stores_at_most(-1);
    assert!(poll.take().is_ok());
    let own = had(&bench, &poll)[0].clone();
    bench.db.sql("update $s.orders set kind = 'c', sent_at = null");
    assert!(poll.take().is_ok());
    assert_eq!(late(&poll, [(own, 1, "b")]), 1);
    assert_eq!(bench.kinds(), ["b", "c"]);
}

/// A take that gives no row ends what is owed, and not what a message that is
/// on its way may still do.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_row_that_left_its_table_for_a_while_keeps_its_former_ids() {
    let (mut bench, _proxy, ctx) = orders("while", 1);
    let mut poll = started(&ctx);
    bench.stores_at_most(10);
    assert!(poll.take().is_err());
    let had = had(&bench, &poll);
    bench.stores_at_most(-1);
    bench.db.sql("update $s.orders set sent_at = now()");
    assert!(poll.take().is_ok() && !poll.record.owes());
    bench.db.sql("update $s.orders set kind = 'b', sent_at = null");
    // as the bus keeps it
    let mut poll = started(&ctx);
    assert!(poll.take().is_ok());
    assert_eq!(late(&poll, [(had[0].clone(), 1, "a")]), 1);
    assert_eq!(bench.kinds(), ["b"]);
}

/// More rows than leave at once, some of which change after a take that was
/// undone. Of their former states, some have come before the next take, and
/// the others come after it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn of_many_rows_each_has_its_last_state_last() {
    let (mut bench, _proxy, ctx) = orders("many", 2_500);
    let mut poll = started(&ctx);
    bench.stores_at_most(10);
    assert!(poll.take().is_err());
    let had = had(&bench, &poll);
    assert_eq!(had.len(), 2_500);
    bench.stores_at_most(-1);
    // 1,200 of them: every second one of the first 2,400
    bench.db.sql("update $s.orders set kind = 'b' where id % 2 = 0 and id <= 2400");
    let former = |orders: std::ops::Range<usize>| orders.map(|n| (had[2 * n + 1].clone(), 2 * n + 2, "a")).collect::<Vec<_>>();
    assert_eq!(late(&poll, former(0..600)), 0);
    assert!(poll.take().is_ok());
    assert_eq!(late(&poll, former(600..1_200)), 600);
    let (mut last, mut unchanged) = (std::collections::BTreeMap::new(), Vec::new());
    for (_, row) in bench.messages() {
        let (id, kind) = (row["id"].as_u64().unwrap(), row["kind"].as_str().unwrap().to_string());
        if id % 2 == 1 || id > 2400 {
            unchanged.push(id);
        }
        last.insert(id, kind);
    }
    for id in 1..=2_500u64 {
        let kind = if id % 2 == 0 && id <= 2400 { "b" } else { "a" };
        assert_eq!(last.get(&id).map(String::as_str), Some(kind), "order {id}");
    }
    assert!(unchanged.len() == 1_300 && unchanged.is_sorted());
    // a hop for each row that the bus has of the take, and none for an id that
    // it had
    assert_eq!(bench.said.published.load(Ordering::SeqCst), 2_500);
}

/// What tells a row from the others is the primary key of each table that has
/// a column in the statement, when all of it is there as it stands in the
/// table, under any name.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_columns_that_tell_a_row_from_the_others() {
    let mut bench = Bench::new("keys");
    for table in [
        "lines (kind text, n int, of_order int, primary key (of_order, n) include (kind))",
        "orders (id int primary key, kind text, sent_at timestamptz)",
        "plain (id int unique not null, kind text)",
        "parted (day int, id int, kind text, primary key (id, day)) partition by list (day)",
        "parted_1 partition of $s.parted for values in (1)",
    ] {
        bench.db.sql(&format!("create table $s.{table}"));
    }
    bench.db.sql("create view $s.seen as select * from $s.orders");
    let ctx = bench.ctx(json!({}));
    let mut poll = Poll::of(&ctx).unwrap();
    let mut session = poll.source.session(soon()).unwrap();
    for (sql, key) in [
        ("with taken as (delete from $s.outbox returning id, kind, body) select * from taken order by id", &[0][..]),
        ("update $s.orders set sent_at = now() where sent_at is null returning kind, id as number", &[1]),
        ("delete from $s.lines returning n, kind, of_order, n + 1 as next", &[0, 2]),
        ("delete from $s.parted returning id, kind, day", &[0, 2]),
        ("with taken as (delete from $s.outbox returning id, kind) select o.*, t.id as of from taken t join $s.orders o on o.kind = t.kind", &[0, 3]),
        ("with taken as (delete from $s.orders returning *) select a.id, b.id as other, b.kind from taken a join taken b on a.kind = b.kind", &[0, 1]),
        // one of its columns is missing, or computed, or a table has none
        ("delete from $s.outbox returning kind, body", &[]),
        ("delete from $s.outbox returning id + 0 as id, kind", &[]),
        ("delete from $s.lines returning n, kind", &[]),
        ("delete from $s.plain returning id, kind", &[]),
        ("delete from $s.seen returning id, kind", &[]),
        ("with taken as (delete from $s.outbox returning id, kind) select t.id, o.kind from taken t join $s.orders o on o.kind = t.kind", &[]),
        ("with taken as (delete from $s.outbox returning id, kind) select t.id, p.id as of from taken t join $s.plain p on p.kind = t.kind", &[]),
        ("with taken as (delete from $s.outbox returning id) select count(*) as n from taken", &[]),
    ] {
        let described = session.connection.describe(&sql.replace("$s", &bench.db.schema), soon()).unwrap();
        assert_eq!(poll.key(&mut session, &described.columns, poll.source.time()).unwrap(), key, "{sql}");
    }
    // a turn asks again: a table may have been given one
    let columns = session.connection.describe(&format!("select id from {}.plain", bench.db.schema), soon()).unwrap().columns;
    bench.db.sql("alter table $s.plain add primary key (id)");
    assert_eq!(poll.key(&mut session, &columns, poll.source.time()).unwrap(), [0; 0]);
    drop(session);
    poll.turn();
    let mut session = poll.source.session(soon()).unwrap();
    assert_eq!(poll.key(&mut session, &columns, poll.source.time()).unwrap(), [0]);
}

/// The server ends the session of a take while its rows are published: no
/// commit leaves, and the take is undone, whatever the server would say of its
/// number once it has started again.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_session_that_ends_while_its_rows_are_published() {
    let mut bench = Bench::new("ends");
    bench.put(&["a", "b"]);
    let ctx = bench.ctx(json!({}));
    let (session, _) = bench.goes_on(&["select 1"]);
    let (session, name) = (Mutex::new(session), format!("vejas:{}", ctx.service()));
    *bench.said.then.lock().unwrap() = Some((2, Box::new(move || {
        let mut session = session.lock().unwrap();
        session.ask(&format!("select count(pg_terminate_backend(pid))::text from pg_stat_activity where application_name = '{name}' and pid <> pg_backend_pid()"), soon()).unwrap();
        std::thread::sleep(Duration::from_millis(200));
    })));
    let mut poll = started(&ctx);
    poll.turn();
    let failed = bench.said.failed();
    assert!(failed.len() == 1 && failed[0].starts_with("its rows are published, and not committed: Postgres 57P01"), "{failed:?}");
    assert!(!poll.unsure && poll.record.owes(), "nobody has to ask");
    poll.turn();
    assert_eq!((bench.said.failed().len(), bench.left(), bench.kinds()), (0, 0, ["a", "b"].map(String::from).into()));
}

/// A take is published and not committed, and the session of the next one is
/// lost before its statement is answered, with the rows that are owed. They
/// come under the ids that they had once its server has ended it.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn rows_that_a_lost_session_holds_are_still_owed() {
    let proxy = Proxy::new();
    let mut bench = Bench::new("held");
    bench.port = proxy.port;
    bench.put(&["a"]);
    let ctx = bench.ctx(json!({"SQL": KINDS, "TIMEOUT_MS": 1000}));
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    let mut poll = started(&ctx);
    comes(|| {
        poll.turn();
        !bench.said.failed().is_empty() && bench.messages().len() == 1
    });
    // as the server would still have it
    let (session, _) = bench.taken("select id from $s.outbox for update");
    let ends = bench.ends_it(session, false);
    goes_through(&bench, &mut poll);
    ends.join().unwrap();
    assert_eq!((bench.held(), bench.left(), bench.messages().len()), (1, 0, 1));
}

/// Another instance took over, and wrote its take over the one that this
/// instance knows.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn an_instance_that_was_replaced_publishes_nothing() {
    let mut bench = Bench::new("replaced");
    let ctx = bench.ctx(json!({}));
    let mut former = started(&ctx);
    former.turn();
    bench.put(&["a", "b"]);
    started(&ctx).turn();
    bench.put(&["c"]);
    former.turn();
    let failed = bench.said.failed();
    assert!(failed.len() == 1 && failed[0].starts_with("the bus does not keep what the take is"), "{failed:?}");
    assert_eq!((bench.kinds(), bench.left()), (["a", "b"].map(String::from).into(), 1));
    former.turn();
    assert_eq!((bench.said.failed().len(), bench.kinds()), (0, ["a", "b", "c"].map(String::from).into()));
}

/// Its file has another name, and its place is the one that it had.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn a_unit_that_is_renamed_knows_what_it_owes() {
    let proxy = Proxy::new();
    let mut bench = Bench::new("renamed");
    bench.port = proxy.port;
    bench.put(&["a", "b"]);
    let ctx = bench.ctx(json!({}));
    proxy.ways.lock().unwrap().push_back(Way::Before(COMMIT));
    started(&ctx).turn();
    assert_eq!((bench.said.failed().len(), bench.left()), (1, 2));
    let renamed = Ctx { name: format!("{}_renamed", ctx.name), ..bench.ctx(json!({})) };
    started(&renamed).turn();
    assert_eq!((bench.left(), bench.kinds()), (0, ["a", "b"].map(String::from).into()));
}

#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_unit_runs_until_it_is_told_to_stop() {
    let mut bench = Bench::new("runs");
    bench.put(&["a", "b"]);
    let ctx = bench.ctx(json!({"INTERVAL_SECS": 1}));
    let running = ctx.running.clone();
    let unit = std::thread::spawn(move || SqlPoll.run(&ctx));
    comes(|| bench.kinds().len() == 2);
    bench.put(&["c"]);
    comes(|| bench.kinds().len() == 3);
    running.store(false, Ordering::SeqCst);
    comes(|| unit.is_finished());
    unit.join().unwrap().unwrap();
    assert_eq!((bench.said.failed().len(), bench.left()), (0, 0));
}

/// It says what it found and runs nothing. What it refuses, the start refuses.
#[test]
#[ignore = "needs VEJAS_TEST_POSTGRES"]
fn the_test_button_takes_nothing() {
    let mut bench = Bench::new("button");
    bench.put(&["a"]);
    let said = SqlPoll.probe(&bench.ctx(json!({}))).unwrap();
    assert!(said.starts_with("PostgreSQL ") && said.ends_with("; gives id (int8), kind (text), body (jsonb); it was not run, as it takes the rows"), "{said}");
    for (given, why) in [
        (json!({"SQL": "delete from $s.outbox"}), "SQL gives no column, and there is nothing to publish"),
        (json!({"KEY_FIELD": "Kind"}), "KEY_FIELD: SQL gives no column \"Kind\", it gives id, kind, body"),
        (json!({"TIME_FIELD": "at"}), "TIME_FIELD: SQL gives no column \"at\""),
        (json!({"SQL": "delete from $s.nobody returning id"}), "Postgres 42P01"),
        (json!({"SQL": "delete from $s.outbox returning id, id"}), "two columns are named \"id\""),
    ] {
        let ctx = bench.ctx(given);
        for refused in [SqlPoll.probe(&ctx).unwrap_err(), SqlPoll.run(&ctx).unwrap_err()] {
            assert!(refused.starts_with(why), "{refused}");
        }
    }
    assert_eq!(bench.left(), 1);
}
