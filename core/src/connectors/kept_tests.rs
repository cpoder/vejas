//! What keeps an answer and who is given it, on tables made small.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;

use serde_json::json;

use super::*;

const LONG: Duration = Duration::from_secs(3600);
/// The longest a call of these tests is held, so that one that is wrong ends.
const AT_MOST: Duration = Duration::from_secs(5);

fn object(v: Value) -> Map<String, Value> {
    v.as_object().cloned().expect("an object")
}

/// A service of `URL`, with `more` settings.
fn declared(more: Value) -> Config {
    let mut config = object(json!({"URL": "http://rates/{of}"}));
    config.extend(object(more));
    Config(config)
}

/// A system that counts its calls, and answers which one each is.
#[derive(Default)]
struct System(AtomicUsize);

impl System {
    fn answer(&self, more: &str) -> Result<Map<String, Value>, Failure> {
        Ok(object(json!({"n": self.0.fetch_add(1, Ordering::SeqCst) + 1, "more": more})))
    }
    fn calls(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

struct Asking<'a> {
    table: &'a Table,
    service: &'a str,
    name: &'a str,
    config: Config,
    keeps: Duration,
}

impl<'a> Asking<'a> {
    fn of(table: &'a Table) -> Self {
        Asking { table, service: "default:rate", name: "rate", config: declared(json!({})), keeps: LONG }
    }

    fn ask(&self, of: &str, call: impl FnOnce() -> Result<Map<String, Value>, Failure>) -> Result<Given, Failure> {
        let args = object(json!({ "of": of }));
        self.table.answer(&Arc::from(self.service), self.name, "http-rpc", &self.config, self.keeps, &args, call)
    }

    /// Which call of `system` the answer for `of` came from.
    fn from(&self, system: &System, of: &str) -> u64 {
        self.ask(of, || system.answer("")).expect("an answer").answer["n"].as_u64().expect("its number")
    }
}

fn refusal(name: &str) -> Failure {
    let mut failure = Failure::unanswered(format!("{name}: HTTP 503"));
    failure.service = name.to_string();
    failure.status = Some(503);
    failure
}

/// How many wait for a call in hand.
fn waiting(table: &Table) -> usize {
    let held = table.held();
    let waiters = |entry: &Entry| match entry {
        // beside the entry's own and the caller's
        Entry::Asked(asked) => Arc::strong_count(asked).saturating_sub(2),
        Entry::Kept(_) => 0,
    };
    held.entries.values().map(waiters).sum()
}

fn until(what: impl Fn() -> bool) {
    for _ in 0..1000 {
        if what() {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("it did not come");
}

/// Ask for `of` while `others` more ask it too: the one call ends as `ends`
/// says, once they all wait and `then` is done. What each was given.
fn together(
    asking: &[Asking],
    then: impl FnOnce(),
    ends: impl FnOnce() -> Result<Map<String, Value>, Failure> + Send,
) -> (thread::Result<Result<Given, Failure>>, Vec<Result<Given, Failure>>) {
    let table = asking[0].table;
    let (release, released) = mpsc::channel::<()>();
    let (first, others) = asking.split_first().expect("one who calls");
    thread::scope(|scope| {
        let leader = scope.spawn(move || {
            first.ask("EUR", move || {
                let _ = released.recv_timeout(AT_MOST);
                ends()
            })
        });
        until(|| !table.held().entries.is_empty());
        let waiters: Vec<_> = others.iter().map(|one| scope.spawn(|| one.ask("EUR", || panic!("a second call")))).collect();
        until(|| waiting(table) == waiters.len());
        then();
        release.send(()).expect("the leader waits");
        let leader = leader.join();
        (leader, waiters.into_iter().map(|w| w.join().expect("a waiter ends")).collect())
    })
}

#[test]
fn an_answer_is_asked_once_and_given_again() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let asking = Asking::of(&table);
    let first = asking.ask("EUR", || system.answer("")).unwrap();
    assert_eq!((first.answer["n"].clone(), first.kept), (json!(1), None));
    thread::sleep(Duration::from_millis(20));
    let again = asking.ask("EUR", || system.answer("")).unwrap();
    assert_eq!(again.answer, first.answer);
    assert!(again.kept.is_some_and(|age| age >= Duration::from_millis(20)), "{:?}", again.kept);
    assert_eq!(system.calls(), 1);
    let counts = table.counts();
    assert_eq!(counts.len(), 1);
    assert_eq!((&*counts[0].0, counts[0].1.made, counts[0].1.given), ("default:rate", 1, 1));
    assert!(counts[0].1.bytes > 0);
}

#[test]
fn an_old_answer_is_asked_again() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let asking = Asking { keeps: Duration::from_millis(40), ..Asking::of(&table) };
    assert_eq!(asking.from(&system, "EUR"), 1);
    thread::sleep(Duration::from_millis(60));
    assert_eq!(asking.from(&system, "EUR"), 2);
    assert_eq!(table.held().used.len(), 1);
}

#[test]
fn the_one_unused_for_longest_goes_first_past_the_number() {
    let (table, system) = (Table::of(2, 1 << 20, 1 << 20), System::default());
    let asking = Asking::of(&table);
    let other = Asking { service: "default:label", ..Asking::of(&table) };
    assert_eq!(asking.from(&system, "EUR"), 1);
    assert_eq!(other.from(&system, "USD"), 2);
    // used again, so the other one is the longest unused, whatever its service
    assert_eq!(asking.from(&system, "EUR"), 1);
    assert_eq!(asking.from(&system, "CHF"), 3);
    assert_eq!(table.held().entries.len(), 2);
    assert_eq!(asking.from(&system, "EUR"), 1);
    assert_eq!(other.from(&system, "USD"), 4);
}

#[test]
fn the_bytes_are_bounded_and_a_large_answer_is_not_kept() {
    let (table, system) = (Table::of(100, 1200, 800), System::default());
    let asking = Asking::of(&table);
    let text = "x".repeat(400);
    let sized = |of: &str| asking.ask(of, || system.answer(&text)).unwrap().answer["n"].as_u64().unwrap();
    assert_eq!((sized("a"), sized("b"), sized("a")), (1, 2, 1));
    // a third goes past 1200 bytes: b, unused for longest, goes
    assert_eq!((sized("c"), sized("a"), sized("c")), (3, 1, 3));
    assert_eq!(sized("b"), 4);
    assert!(table.held().bytes <= 1200);
    let total = table.held().bytes;
    assert_eq!(table.counts()[0].1.bytes, total);
    let large = "x".repeat(900);
    let given = asking.ask("large", || system.answer(&large)).unwrap();
    assert_eq!(given.answer["more"].as_str().map(str::len), Some(900));
    assert_eq!(table.held().used.len(), 2);
    assert_eq!(asking.ask("large", || system.answer(&large)).unwrap().answer["n"], json!(6));
}

#[test]
fn fifty_who_ask_at_once_make_one_call() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let asking: Vec<Asking> = (0..50).map(|_| Asking::of(&table)).collect();
    let (leader, others) = together(&asking, || {}, || system.answer(""));
    assert_eq!(leader.unwrap().unwrap().kept, None);
    assert_eq!(others.len(), 49);
    for given in others {
        let given = given.unwrap();
        assert_eq!((given.answer["n"].clone(), given.kept), (json!(1), Some(Duration::ZERO)));
    }
    assert_eq!(system.calls(), 1);
    assert_eq!((table.counts()[0].1.made, table.counts()[0].1.given), (1, 49));
}

#[test]
fn a_failure_goes_to_each_who_waited_and_is_not_kept() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let mut asking: Vec<Asking> = (0..11).map(|_| Asking { name: "currency", ..Asking::of(&table) }).collect();
    asking[0].name = "rate";
    let (leader, others) = together(&asking, || {}, || Err(refusal("rate")));
    assert_eq!(leader.unwrap().err().map(|f| f.error), Some("rate: HTTP 503".into()));
    for given in others {
        let failure = given.err().expect("the failure of the one call");
        assert_eq!((failure.error.as_str(), failure.service.as_str()), ("currency: HTTP 503", "currency"));
        assert_eq!((failure.status, failure.retry), (Some(503), true));
    }
    assert!(table.held().entries.is_empty());
    assert_eq!(asking[1].from(&system, "EUR"), 1);
    assert_eq!((table.counts()[0].1.made, table.counts()[0].1.given), (2, 0));
}

#[test]
fn those_who_wait_for_one_who_panics_are_told() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let asking: Vec<Asking> = (0..4).map(|_| Asking::of(&table)).collect();
    let (leader, others) = together(&asking, || {}, || panic!("the call panics"));
    assert!(leader.is_err());
    for given in others {
        let failure = given.err().expect("no answer");
        assert_eq!(failure.error, "rate: the call it waited for ended without an answer");
        assert!(failure.retry && !failure.timed_out);
    }
    assert_eq!(asking[1].from(&system, "EUR"), 1);
}

#[test]
fn one_waits_for_its_timeout_and_no_longer() {
    let table = Table::of(10, 1 << 20, 1 << 20);
    let patient = Asking::of(&table);
    let hurried = Asking { config: declared(json!({"TIMEOUT_MS": 30, "ATTEMPTS": 7})), ..Asking::of(&table) };
    // the two ask under one key: the settings of the hurried one
    let first = Asking { config: declared(json!({"TIMEOUT_MS": 30, "ATTEMPTS": 7})), ..patient };
    let (release, released) = mpsc::channel::<()>();
    thread::scope(|scope| {
        let leader = scope.spawn(|| {
            first.ask("EUR", move || {
                let _ = released.recv_timeout(AT_MOST);
                Ok(Map::new())
            })
        });
        until(|| !table.held().entries.is_empty());
        let failure = hurried.ask("EUR", || panic!("a second call")).err().expect("no answer in time");
        assert_eq!(failure.error, "rate: timeout after 30 ms");
        assert!(failure.timed_out && failure.retry);
        assert_eq!(failure.attempts, 7);
        release.send(()).unwrap();
        assert!(leader.join().unwrap().is_ok());
    });
}

#[test]
fn an_answer_in_hand_when_the_table_is_emptied_is_given_and_not_kept() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let asking: Vec<Asking> = (0..3).map(|_| Asking::of(&table)).collect();
    let later = System::default();
    let then = || {
        table.empty();
        // who asks from now on calls anew
        assert_eq!(asking[0].from(&later, "USD"), 1);
        table.empty();
    };
    let (leader, others) = together(&asking, then, || system.answer(""));
    assert_eq!(leader.unwrap().unwrap().answer["n"], json!(1));
    assert!(others.iter().all(|given| given.as_ref().is_ok_and(|g| g.answer["n"] == json!(1))));
    assert!(table.held().entries.is_empty());
    assert_eq!(asking[0].from(&system, "EUR"), 2);
    table.empty();
    // one lock at a time: `counts` takes the table's
    let total = table.held().bytes;
    let of_the_service = table.counts()[0].1.bytes;
    assert_eq!((total, of_the_service), (0, 0));
    assert_eq!(asking[0].from(&system, "EUR"), 3);
}

#[test]
fn another_request_is_another_answer() {
    let (table, system) = (Table::of(10, 1 << 20, 1 << 20), System::default());
    let with = |key: &str| Asking { config: declared(json!({"HEADERS": {"Authorization": key}})), ..Asking::of(&table) };
    assert_eq!(with("one").from(&system, "EUR"), 1);
    assert_eq!(with("one").from(&system, "USD"), 2);
    // a renewed secret
    assert_eq!(with("two").from(&system, "EUR"), 3);
    // another service with the same settings
    assert_eq!(Asking { service: "billing:rate", ..with("one") }.from(&system, "EUR"), 4);
    assert_eq!(with("one").from(&system, "EUR"), 1);
}
