use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::{status, EnvStore, FileStore, VaultStore};
use super::*;

/// A Vault that answers each request with what it holds then: a status and a
/// body. `delay` holds each answer back, `asked` counts the requests, and the
/// path `refuses` names is answered 403.
struct Vault {
    port: u16,
    refuses: Arc<Mutex<&'static str>>,
    holds: Arc<Mutex<(u16, String)>>,
    asked: Arc<AtomicUsize>,
}

fn vault(delay: Duration) -> Vault {
    use std::io::{Read as _, Write as _};
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = server.local_addr().unwrap().port();
    let (holds, asked) = (Arc::new(Mutex::new((200, String::new()))), Arc::new(AtomicUsize::new(0)));
    let refuses = Arc::new(Mutex::new(""));
    let (held, count, refused) = (holds.clone(), asked.clone(), refuses.clone());
    std::thread::spawn(move || {
        for conn in server.incoming() {
            let Ok(mut conn) = conn else { continue };
            let mut request = [0u8; 4096];
            let length = conn.read(&mut request).unwrap_or(0);
            count.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(delay);
            let at = format!("/data/{} ", refused.lock().unwrap());
            let (code, body) = if String::from_utf8_lossy(&request[..length]).contains(&at) {
                (403, r#"{"errors":["permission denied"]}"#.to_string())
            } else {
                held.lock().unwrap().clone()
            };
            let _ = write!(conn, "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        }
    });
    Vault { port, refuses, holds, asked }
}

impl Vault {
    fn table(&self) -> Table {
        let store = VaultStore { addr: format!("http://127.0.0.1:{}", self.port), token: "t".into(), mount: "secret".into() };
        Table::new(Arc::new(store))
    }
    fn refuses(&self, path: &'static str) {
        *self.refuses.lock().unwrap() = path;
    }
    fn answers(&self, code: u16, body: &str) {
        *self.holds.lock().unwrap() = (code, body.to_string());
    }
    fn holds(&self, data: &str) {
        self.answers(200, &format!(r#"{{"data":{{"data":{data}}}}}"#));
    }
    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

/// A turn of the thread, once every entry is due.
fn later(table: &Table) -> Vec<String> {
    table.turn(Instant::now() + EVERY, true)
}

fn says(table: &Table, reference: &str) -> String {
    match table.read(reference) {
        Ok(value) => value,
        Err(missing) if missing.later => format!("later: {}", missing.error),
        Err(missing) => format!("missing: {}", missing.error),
    }
}

#[test]
fn a_value_is_asked_for_once_and_again_each_period_one_request_for_each_path() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"key":"value-one","port":5432,"tls":true,"empty":"","doc":{},"list":[],"none":null}"#);
    let table = vault.table();
    for _ in 0..100 {
        assert_eq!(says(&table, "app/key"), "value-one");
    }
    assert_eq!(vault.asked(), 1);
    assert_eq!(says(&table, "app/port"), "5432");
    assert_eq!(says(&table, "app/tls"), "true");
    assert_eq!(says(&table, "app/empty"), r#"missing: secret key "empty" not found at "app""#);
    assert_eq!(says(&table, "app/doc"), r#"missing: secret key "doc" at "app" is an object, not a text"#);
    assert_eq!(says(&table, "app/list"), r#"missing: secret key "list" at "app" is a list, not a text"#);
    assert_eq!(says(&table, "app/none"), r#"missing: secret key "none" at "app" is null, not a text"#);
    assert_eq!(says(&table, "app/absent"), r#"missing: secret key "absent" not found at "app""#);
    let before = vault.asked();
    assert_eq!(table.turn(Instant::now(), true), Vec::<String>::new());
    assert_eq!(vault.asked(), before, "nothing is due");
    assert_eq!(later(&table), Vec::<String>::new(), "the same values change nothing");
    assert_eq!(vault.asked(), before + 1, "one request for the path");
    assert_eq!(status(&table, "app/key"), ("ok", None));
    assert_eq!(status(&table, "app/absent").0, "missing");
}

#[test]
fn a_value_changed_or_removed_is_taken_and_told_once() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"a":"first-value","b":"other-value"}"#);
    let table = vault.table();
    assert_eq!((says(&table, "app/a"), says(&table, "app/b")), ("first-value".into(), "other-value".into()));
    vault.holds(r#"{"a":"second-value","b":"other-value"}"#);
    assert_eq!(says(&table, "app/a"), "first-value", "until the period ends");
    assert_eq!(later(&table), ["app/a"]);
    assert_eq!(says(&table, "app/a"), "second-value");
    assert_eq!(later(&table), Vec::<String>::new());
    vault.answers(404, r#"{"errors":[]}"#);
    assert_eq!(later(&table), ["app/a", "app/b"]);
    assert_eq!(says(&table, "app/a"), r#"missing: secret key "a" not found at "app""#);
    vault.holds(r#"{"a":"third-value"}"#);
    assert_eq!(later(&table), ["app/a"]);
    assert_eq!(says(&table, "app/a"), "third-value");
}

#[test]
fn a_turn_asked_for_reads_the_store_at_once_and_no_sooner_again() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"a":"first-value","b":"other-value"}"#);
    let table = vault.table();
    let start = Instant::now();
    table.soon(start);
    assert_eq!(table.turn(start, true), Vec::<String>::new());
    assert_eq!(vault.asked(), 0, "no secret in use: nothing to read");
    says(&table, "app/a");
    says(&table, "app/b");
    let before = vault.asked();
    vault.holds(r#"{"a":"second-value","b":"other-value"}"#);
    table.soon(start);
    table.soon(start);
    assert_eq!(table.turn(start, true), ["app/a"]);
    assert_eq!(vault.asked(), before + 1, "one request for the path");
    table.soon(start + SOONEST - Duration::from_millis(1));
    assert_eq!(table.turn(start, true), Vec::<String>::new());
    assert_eq!(vault.asked(), before + 1, "too soon after the last");
    table.soon(start + SOONEST);
    table.turn(start + SOONEST, true);
    assert_eq!(vault.asked(), before + 2);
}

#[test]
fn a_turn_asked_for_wakes_the_thread() {
    let table = Arc::new(vault(Duration::ZERO).table());
    let asked = table.clone();
    let ring = std::thread::spawn(move || asked.soon(Instant::now()));
    let began = Instant::now();
    table.nap(Duration::from_secs(20));
    assert!(began.elapsed() < Duration::from_secs(10));
    ring.join().unwrap();
}

#[test]
fn a_store_that_gives_no_answer_changes_nothing() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"key":"value-one"}"#);
    let table = vault.table();
    assert_eq!(says(&table, "app/key"), "value-one");
    for (code, body) in [
        (503, r#"{"errors":["Vault is sealed"]}"#),
        (429, "{}"),
        (500, "{}"),
        (403, r#"{"errors":["permission denied"]}"#),
        (401, "{}"),
        (200, "<html>"),
        (404, "404 page not found"),
    ] {
        vault.answers(code, body);
        assert_eq!(later(&table), Vec::<String>::new(), "{code}");
        assert_eq!(says(&table, "app/key"), "value-one", "{code}");
        let (state, why) = status(&table, "app/key");
        assert_eq!(state, "unreadable", "{code}");
        assert!(!why.unwrap().contains("value-one"));
        // a reference never read fails, and may be read later
        assert!(says(&table, "other/key").starts_with("later: "), "{code}");
        assert_eq!(status(&table, "other/key").0, "unreadable");
    }
    vault.holds(r#"{"key":"value-one"}"#);
    assert_eq!(later(&table), Vec::<String>::new(), "the same value once it answers again");
    assert_eq!(status(&table, "app/key"), ("ok", None));
    assert_eq!(says(&table, "other/key"), "value-one");
}

#[test]
fn a_hundred_readers_of_a_reference_never_read_ask_once() {
    for (code, body) in [(200, r#"{"data":{"data":{"key":"value-one"}}}"#), (503, "{}")] {
        // long enough for all of them to ask on a machine with much to do
        let vault = vault(Duration::from_secs(2));
        vault.answers(code, body);
        let table = vault.table();
        let gate = std::sync::Barrier::new(100);
        std::thread::scope(|scope| {
            for _ in 0..100 {
                scope.spawn(|| {
                    gate.wait();
                    let got = says(&table, "app/key");
                    assert!(got == "value-one" || got.starts_with("later: vault: HTTP 503"), "{got}");
                });
            }
        });
        assert_eq!(vault.asked(), 1, "{code}");
    }
}

#[test]
fn a_set_is_in_the_table_at_once_and_is_not_told_as_a_change() {
    let dir = std::env::temp_dir().join(format!("vejas-table-set-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let table = Table::new(Arc::new(FileStore::new(dir.join("secrets.json"))));
    assert!(says(&table, "app/key").starts_with("missing: "));
    table.set("app/key", "set-value").unwrap();
    assert_eq!(says(&table, "app/key"), "set-value");
    assert_eq!(later(&table), Vec::<String>::new());
    table.set("app/key", "").unwrap();
    assert!(says(&table, "app/key").starts_with("missing: "));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_file_changed_by_another_hand_is_read_at_the_next_read() {
    let dir = std::env::temp_dir().join(format!("vejas-table-file-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("secrets.json");
    let write = |text: &str| std::fs::write(&path, text).unwrap();
    write(r#"{"app/key":"value-one","app/port":5432,"app/tls":false,"app/empty":"","app/doc":{},"app/none":null}"#);
    let table = Table::new(Arc::new(FileStore::new(path.clone())));
    assert_eq!(says(&table, "app/key"), "value-one");
    assert_eq!(says(&table, "app/port"), "5432");
    assert_eq!(says(&table, "app/tls"), "false");
    assert!(says(&table, "app/empty").contains("not set"));
    assert!(says(&table, "app/doc").ends_with("is an object, not a text"));
    assert!(says(&table, "app/none").ends_with("is null, not a text"));
    write(r#"{"app/key":"value-number-two"}"#);
    assert_eq!(says(&table, "app/key"), "value-number-two");
    write("{ cut");
    assert_eq!(says(&table, "app/key"), "value-number-two", "the last value stands");
    assert_eq!(status(&table, "app/key").0, "unreadable");
    write(r#"{"app/key":"value-three"}"#);
    assert_eq!(says(&table, "app/key"), "value-three");
    assert_eq!(status(&table, "app/key"), ("ok", None));
    // every change since the first read, once; the thread sees a file that
    // moved without waiting for the period
    assert_eq!(table.turn(Instant::now(), true), ["app/key", "app/port", "app/tls"]);
    write("{}");
    assert_eq!(table.turn(Instant::now(), true), ["app/key"]);
    assert!(says(&table, "app/key").starts_with("missing: "));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_entry_no_unit_names_goes_after_an_hour_unused_and_one_named_stays() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"a":"value-a-1","b":"value-b-1"}"#);
    let table = vault.table();
    table.declare(["app/a".to_string()].into());
    (says(&table, "app/a"), says(&table, "app/b"));
    table.turn(Instant::now() + IDLE * 2, true);
    let mut held: Vec<String> = table.state().entries.keys().cloned().collect();
    held.sort();
    assert_eq!(held, ["app/a"]);
}

#[test]
fn two_references_that_read_one_variable_are_both_an_error() {
    let table = Table::new(Arc::new(EnvStore));
    std::env::set_var("VEJAS_SECRET_TABLE_A_KEY", "value-of-the-variable");
    std::env::set_var("VEJAS_SECRET_TABLE_EMPTY", "");
    let declare = |names: &[&str]| table.declare(names.iter().map(|n| n.to_string()).collect());
    declare(&["table-a/key", "table_a/key", "table/empty"]);
    for (reference, other) in [("table-a/key", "table_a/key"), ("table_a/key", "table-a/key")] {
        let why = format!(
            "secret {reference:?} and {other:?} read one environment variable, VEJAS_SECRET_TABLE_A_KEY, and must be written the same way"
        );
        assert_eq!(table.read(reference).err().map(|m| (m.error, m.later)), Some((why.clone(), false)));
        assert_eq!(status(&table, reference), ("missing", Some(why)));
    }
    assert!(says(&table, "table/empty").starts_with("missing: "), "an empty variable is missing");
    declare(&["table-a/key"]);
    assert_eq!(says(&table, "table-a/key"), "value-of-the-variable");
    // a store that reads no variable has no clash
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"key":"value-one"}"#);
    let table = vault.table();
    table.declare(["table-a/key".to_string(), "table_a/key".to_string()].into());
    assert_eq!(says(&table, "table-a/key"), "value-one");
}

/// A store that panics at its first read, then answers.
struct PanicsOnce(std::sync::atomic::AtomicBool);

impl SecretStore for PanicsOnce {
    fn kind(&self) -> &'static str {
        "panics"
    }
    fn get(&self, _reference: &str) -> Result<String, String> {
        assert!(self.0.swap(true, Ordering::SeqCst), "the first read fails");
        Ok("value-after-the-panic".into())
    }
}

#[test]
fn a_read_that_panics_leaves_the_entry_to_be_read_again() {
    let table = Table::new(Arc::new(PanicsOnce(Default::default())));
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| says(&table, "app/key"))).is_err());
    assert_eq!(says(&table, "app/key"), "value-after-the-panic");
    // the same in a turn of the thread
    let table = Table::new(Arc::new(PanicsOnce(Default::default())));
    entry(&mut table.state(), "app/key");
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| later(&table))).is_err());
    assert!(!table.state().entries["app/key"].asking);
    later(&table);
    assert_eq!(says(&table, "app/key"), "value-after-the-panic");
}

#[test]
fn the_log_says_one_line_for_a_cause_whatever_the_references() {
    let vault = vault(Duration::ZERO);
    let table = vault.table();
    let names: Vec<String> = (0..12).map(|n| format!("app{n:02}/key")).collect();
    vault.holds(r#"{"key":"value-one"}"#);
    for name in &names {
        says(&table, name);
    }
    let said = |table: &Table| {
        // the lines a turn would print, taken before it prints them
        let due: Vec<(String, u64)> = table.state().entries.iter().map(|(r, e)| (r.clone(), e.sets)).collect();
        for (reference, sets) in due {
            let got = table.store.read(&reference);
            land(&mut table.state(), &reference, sets, None, got);
        }
        lines(std::mem::take(&mut table.state().unsaid))
    };
    vault.answers(503, "{}");
    assert!(says(&table, "never/read").starts_with("later: "));
    assert_eq!(
        said(&table),
        [
            r#"[vejas] 1 secret is unreadable: vault: HTTP 503 ("never/read")"#,
            r#"[vejas] 12 secrets are unreadable, the values read last stand: vault: HTTP 503 ("app00/key", "app01/key", "app02/key", "app03/key", "app04/key", … and 7 others)"#,
        ]
    );
    assert_eq!(said(&table), Vec::<String>::new(), "said when it begins");
    vault.holds(r#"{"key":"value-one"}"#);
    assert_eq!(
        said(&table),
        [r#"[vejas] 13 secrets are read again ("app00/key", "app01/key", "app02/key", "app03/key", "app04/key", … and 8 others)"#]
    );
    // a run's first read fails and the next read finds the value, within one
    // turn: the line that it is read again is the last
    vault.answers(503, "{}");
    assert!(says(&table, "late/key").starts_with("later: "));
    vault.holds(r#"{"key":"value-one"}"#);
    assert_eq!(says(&table, "late/key"), "value-one");
    assert_eq!(
        lines(std::mem::take(&mut table.state().unsaid)),
        [r#"[vejas] 1 secret is unreadable: vault: HTTP 503 ("late/key")"#, r#"[vejas] 1 secret is read again ("late/key")"#]
    );
}

/// What `secret()` costs on a value in the table, printed for the reader:
/// `cargo test --release what_a_read_costs -- --ignored --nocapture`.
#[test]
#[ignore = "a measure, meaningful in a release build"]
fn what_a_read_costs() {
    let dir = std::env::temp_dir().join(format!("vejas-table-cost-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("secrets.json"), r#"{"app/key":"a-value-of-thirty-two-characters"}"#).unwrap();
    std::env::set_var("VEJAS_SECRET_APP_KEY", "a-value-of-thirty-two-characters");
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"key":"a-value-of-thirty-two-characters"}"#);
    let file = Table::new(Arc::new(FileStore::new(dir.join("secrets.json"))));
    for (store, table) in [("env", Table::new(Arc::new(EnvStore))), ("vault", vault.table()), ("file", file)] {
        table.read("app/key").ok().unwrap();
        let began = Instant::now();
        for _ in 0..1_000_000 {
            std::hint::black_box(table.read(std::hint::black_box("app/key")).ok());
        }
        println!("{store}: {} ns a read", began.elapsed().as_nanos() / 1_000_000);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

fn named(references: &[&str]) -> BTreeSet<String> {
    references.iter().map(|reference| reference.to_string()).collect()
}

#[test]
fn the_first_round_reads_what_is_declared_and_each_answer_counts_once() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"a":"first-value"}"#);
    let table = Arc::new(vault.table());
    assert_eq!(table.unanswered(), None, "nothing declared");
    table.declare(named(&["app/a", "app/absent", "other/a"]));
    assert_eq!(table.unanswered(), Some(String::new()), "not asked yet");
    table.first_round(Duration::from_secs(5));
    assert_eq!(table.unanswered(), None, "a value, or that there is none");
    assert_eq!(vault.asked(), 2, "one request for each path");
    table.first_round(Duration::from_secs(5));
    assert_eq!(vault.asked(), 2);
}

#[test]
fn a_store_that_does_not_answer_is_waited_for_no_longer_than_asked() {
    let vault = vault(Duration::from_millis(600));
    vault.holds(r#"{"a":"first-value"}"#);
    let table = Arc::new(vault.table());
    table.declare(named(&["app/a"]));
    let start = Instant::now();
    table.first_round(Duration::from_millis(100));
    assert!(start.elapsed() < Duration::from_millis(500));
    assert_eq!(table.unanswered(), Some(String::new()));
    assert_eq!(says(&table, "app/a"), "first-value", "a run waits for the read under way");
    assert_eq!(table.unanswered(), None);
}

#[test]
fn a_refusal_is_no_answer() {
    let vault = vault(Duration::ZERO);
    vault.answers(503, "");
    let table = Arc::new(vault.table());
    table.declare(named(&["app/a"]));
    table.first_round(Duration::from_secs(5));
    assert!(table.unanswered().is_some_and(|why| why.contains("503") && !why.contains("app")));
    vault.holds(r#"{"a":"first-value"}"#);
    later(&table);
    assert_eq!(table.unanswered(), None);
}

#[test]
fn a_path_refused_while_another_is_answered_holds_nothing_up() {
    let vault = vault(Duration::ZERO);
    vault.holds(r#"{"a":"first-value"}"#);
    vault.refuses("other");
    let table = Arc::new(vault.table());
    table.declare(named(&["app/a", "other/a"]));
    table.first_round(Duration::from_secs(5));
    assert_eq!(table.unanswered(), None);
    assert!(says(&table, "other/a").starts_with("later: ") && says(&table, "other/a").contains("403"));
    assert_eq!(status(&*table, "other/a").0, "unreadable");
    // allowed since: the turns read its value
    vault.refuses("");
    later(&table);
    let asked = vault.asked();
    assert_eq!(says(&table, "other/a"), "first-value");
    assert_eq!(vault.asked(), asked);
    assert_eq!(table.unanswered(), None);
}

#[test]
fn every_path_refused_is_no_answer() {
    let vault = vault(Duration::ZERO);
    vault.answers(403, r#"{"errors":["permission denied"]}"#);
    let table = Arc::new(vault.table());
    // a reference that names no path is no answer of the store's
    table.declare(named(&["app/a", "other/a", "no-path"]));
    table.first_round(Duration::from_secs(5));
    assert!(table.unanswered().is_some_and(|why| why.contains("403")));
}

#[test]
fn a_round_under_way_is_waited_for_by_whoever_asks_next() {
    let vault = vault(Duration::from_millis(300));
    vault.holds(r#"{"a":"first-value"}"#);
    let table = Arc::new(vault.table());
    table.declare(named(&["app/a"]));
    table.first_round(Duration::ZERO);
    table.first_round(Duration::from_secs(5));
    assert_eq!(table.unanswered(), None);
    assert_eq!(vault.asked(), 1);
}
