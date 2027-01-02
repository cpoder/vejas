//! The places of this instance's connectors ([`super::place`]): the record as
//! the bus keeps it, and who has a place now.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use vejas_connector::dlq::dlq_unit_token;
use vejas_connector::durable;
use vejas_connector::names;
use vejas_connector::offsets::open_offset_store;

use super::place::{places, Ran};
use crate::bus::JetStream;

/// The record's key, beside the offsets.
const KEY: &str = "places";

/// The record that a value of the key holds, None when it holds none.
fn read(value: &[u8]) -> Option<Vec<Ran>> {
    let all: Vec<Value> = serde_json::from_slice(value).ok()?;
    let text = |ran: &Value, field: &str| ran[field].as_str().map(String::from);
    let ran = |ran: &Value| Some(Ran { name: text(ran, "name")?, text: text(ran, "text")?, place: text(ran, "place")?, gone: ran["gone"].as_u64() });
    all.iter().map(ran).collect()
}

fn written(record: &[Ran]) -> String {
    let all = record.iter().map(|ran| json!({"name": ran.name, "text": ran.text, "place": ran.place, "gone": ran.gone}));
    Value::from_iter(all).to_string()
}

/// The digest of the text of a connector's or a rule's file, empty where it is comments
/// alone: two files that say nothing are not one that was renamed.
pub(crate) fn digest(text: &str) -> String {
    let says = |line: &str| !line.is_empty() && !line.starts_with('#');
    match text.lines().any(|line| says(line.trim())) {
        true => durable::Load::of(Instant::now(), text).text,
        false => String::new(),
    }
}

/// The place of a unit, and the name that ran there before this load, when it
/// was another one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Place {
    pub(crate) name: String,
    pub(crate) after: Option<String>,
}

/// The connector and rule files of the last load, and their places.
pub(crate) struct Files {
    load: Mutex<Load>,
    /// Held by the unit that asks the bus, for all of them.
    asks: Mutex<()>,
}

struct Load {
    /// Of each file, its unit's name and the digest of its text.
    given: BTreeMap<String, String>,
    /// Those of them with a name that is shorter than their place.
    alone: BTreeSet<String>,
    /// Whether `record` holds the places of `given`.
    is_known: bool,
    /// The bus held no record, or refused it, when a rule without state asked.
    none_held: bool,
    /// The record as this process last knew it.
    record: Vec<Ran>,
    /// [`Place::after`] of each unit that was not told yet.
    after: BTreeMap<String, String>,
}

/// Those of this process.
pub(crate) static FILES: Files = Files::new();

impl Files {
    const fn new() -> Files {
        let load = Load { given: BTreeMap::new(), alone: BTreeSet::new(), is_known: false, none_held: false, record: Vec::new(), after: BTreeMap::new() };
        Files { load: Mutex::new(load), asks: Mutex::new(()) }
    }

    fn load(&self) -> MutexGuard<'_, Load> {
        self.load.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A load gives these files, sinks and files that do not run too. Nothing
    /// is asked of the bus: the first unit that needs its place does it.
    pub(crate) fn given(&self, given: BTreeMap<String, String>, alone: BTreeSet<String>) {
        let mut load = self.load();
        if load.given != given || load.alone != alone {
            (load.given, load.alone, load.is_known, load.none_held) = (given, alone, false, false);
        }
    }

    /// The place of the unit `name`, an error while the bus does not say the
    /// record, None once `goes_on` says that the unit is to stop. A unit that
    /// no load gave has the place of its name.
    pub(crate) fn place(&self, js: &JetStream, name: &str, goes_on: impl Fn() -> bool) -> Result<Option<Place>, String> {
        let Some(_one) = self.turn(&goes_on) else { return Ok(None) };
        let mut load = self.load();
        if !load.is_known && load.given.contains_key(name) {
            drop(load);
            load = self.ask(js)?;
        }
        let place = Place { name: load.place_of(name), after: load.after.remove(name) };
        // a load told those that it replaces to stop before it gave its files
        Ok(goes_on().then_some(place))
    }

    /// The place of the rule without state `name`, which keeps nothing under
    /// it: it names its alerts and letters, and says what a version with state
    /// left it to read. The record is not made for it, nor its bucket: where the
    /// bus holds none, or refuses the read, it is its name, asked once a load.
    pub(crate) fn place_to_read(&self, js: &JetStream, name: &str, goes_on: impl Fn() -> bool) -> Result<Option<String>, String> {
        let Some(_one) = self.turn(&goes_on) else { return Ok(None) };
        let load = self.load();
        if !load.is_known && !load.none_held && load.given.contains_key(name) {
            drop(load);
            if holds_record(js)? {
                drop(self.ask(js)?);
            } else {
                self.load().none_held = true;
            }
        } else {
            drop(load);
        }
        Ok(goes_on().then(|| self.known(name)))
    }

    /// One unit at a time asks the bus, for all of them; None once `goes_on`
    /// says that this one is to stop.
    fn turn(&self, goes_on: &impl Fn() -> bool) -> Option<MutexGuard<'_, ()>> {
        while goes_on() {
            match self.asks.try_lock() {
                Ok(one) => return Some(one),
                Err(TryLockError::Poisoned(one)) => return Some(one.into_inner()),
                Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(20)),
            }
        }
        None
    }

    /// The record of this load, asked of the bus and written where it changes.
    fn ask(&self, js: &JetStream) -> Result<MutexGuard<'_, Load>, String> {
        let load = self.load();
        let (given, alone, last) = (load.given.clone(), load.alone.clone(), load.record.clone());
        drop(load);
        let (before, record) = recorded(js, &given, &alone, &last)?;
        let mut load = self.load();
        load.is_known = load.given == given && load.alone == alone;
        if load.is_known {
            alike(&record, &alone).iter().for_each(|line| eprintln!("{line}"));
        }
        load.after = renamed(&before, &record);
        load.record = record;
        Ok(load)
    }

    /// The place of the unit `name` as this process knows it.
    pub(crate) fn known(&self, name: &str) -> String {
        self.load().place_of(name)
    }

    /// The bus came back without what it held: the record is written again.
    /// One that another instance wrote since stays.
    pub(crate) fn again(&self, js: &JetStream) {
        let record = written(&self.load().record);
        let _ = open_offset_store(js).and_then(|store| store.create(KEY, record));
    }
}

impl Load {
    fn place_of(&self, name: &str) -> String {
        let ran = self.record.iter().find(|ran| ran.gone.is_none() && ran.name == name);
        ran.map_or(name, |ran| &ran.place).to_string()
    }
}

/// What the log says of each two files of `alone` whose places read alike: a
/// lease and an MQTT session fold `:`, `.`, `-` and `_`.
fn alike(record: &[Ran], alone: &BTreeSet<String>) -> Vec<String> {
    let mut of: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    let mut said = Vec::new();
    for ran in record.iter().filter(|ran| ran.gone.is_none() && alone.contains(&ran.name)) {
        let before = of.entry(dlq_unit_token(&ran.place)).or_default();
        let line = |one: &&str| format!("[{one}] its name reads like {} where a unit has a shorter one (its lease, its MQTT session): one of the two waits, or its broker closes it. Give one another name.", ran.name);
        said.extend(before.iter().map(line));
        before.push(&ran.name);
    }
    said
}

/// Of the files that `after` gives, those at a place where another name ran
/// last in `before`, with that name.
fn renamed(before: &[Ran], after: &[Ran]) -> BTreeMap<String, String> {
    let last = |place: &str| before.iter().filter(|ran| ran.place == place).max_by_key(|ran| ran.gone.unwrap_or(u64::MAX));
    let given = after.iter().filter(|ran| ran.gone.is_none());
    given.filter_map(|ran| Some((ran.name.clone(), last(&ran.place)?.name.clone()))).filter(|(name, last)| name != last).collect()
}

/// The record before the load of `given` and after it, which the bus is given
/// by a compare-and-set where the load changes it. `last` is what it was when
/// the bus holds none.
///
/// A bus that refuses the bucket holds no record: each file has the place of
/// its name. One that refuses the write has given the places all the same.
fn recorded(js: &JetStream, given: &BTreeMap<String, String>, alone: &BTreeSet<String>, last: &[Ran]) -> Result<(Vec<Ran>, Vec<Ran>), String> {
    let bucket = &names::here().offsets;
    let began = Instant::now();
    let may_not = || js.refuses(bucket, KEY, began);
    let mut refused: Option<(u64, String)> = None;
    loop {
        let there = open_offset_store(js).and_then(|store| Ok((store.entry(KEY)?, store)));
        let (entry, store) = match there {
            Ok(there) => there,
            Err(why) => {
                let has_none = matches!(js.stream_state_if_any(&format!("KV_{bucket}")), Ok(None));
                let Some(no) = may_not().or(has_none.then(|| why.clone())) else { return Err(why) };
                unkept(&no);
                return Ok((Vec::new(), places(&[], given, alone)));
            }
        };
        let revision = entry.as_ref().map(|entry| entry.revision);
        let before = match entry {
            Some(entry) => read(&entry.value).ok_or_else(|| {
                format!("{KEY} in {bucket} is not the record of the places of the connectors and rules: once it is deleted, each has the place of its name")
            })?,
            None => last.to_vec(),
        };
        let after = places(&before, given, alone);
        if revision.is_some() && after == before {
            return Ok((before, after));
        }
        // nobody wrote since the refusal: it was not another instance's doing
        if let Some((_, why)) = refused.take().filter(|(at, _)| *at == revision.unwrap_or(0)) {
            unkept(&why);
            return Ok((before, after));
        }
        let write = match revision {
            Some(revision) => store.update_answered(KEY, written(&after), revision),
            None => store.create_answered(KEY, written(&after)),
        };
        match write {
            Ok(_) => return Ok((before, after)),
            Err(e) if e.answered || may_not().is_some() => refused = Some((revision.unwrap_or(0), e.error)),
            Err(e) => return Err(format!("the places of the connectors and rules cannot be written to {bucket}: {}", e.error)),
        }
    }
}

/// Whether the bus holds a record: not when it has no bucket, or refuses the
/// read. Nothing is made.
fn holds_record(js: &JetStream) -> Result<bool, String> {
    let bucket = &names::here().offsets;
    let began = Instant::now();
    match js.open_key_value(bucket).and_then(|store| store.entry(KEY)) {
        Ok(entry) => Ok(entry.is_some()),
        Err(_) if js.refuses(bucket, KEY, began).is_some() => Ok(false),
        Err(why) => match js.stream_state_if_any(&format!("KV_{bucket}")) {
            Ok(None) => Ok(false),
            _ => Err(format!("the places of the connectors and rules cannot be read from {bucket}: {why}")),
        },
    }
}

/// Said once: the bus keeps no record.
fn unkept(why: &str) {
    static SAID: AtomicBool = AtomicBool::new(false);
    if !SAID.swap(true, Ordering::SeqCst) {
        eprintln!(
            "[vejas] {} does not take the places of the connectors and rules: a source or a rule with state whose file is renamed can start anew ({why})",
            names::here().offsets
        );
    }
}

/// The places in use in this process, each with its unit.
static HELD: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());

fn held() -> MutexGuard<'static, BTreeMap<String, String>> {
    HELD.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A place in use, until it is dropped: two runs at one would share its
/// offsets, its lease and its session.
pub(crate) struct Hold(String);

impl Hold {
    /// `place` for `unit`, or the name of the unit that has it.
    pub(crate) fn take(place: &str, unit: &str) -> Result<Hold, String> {
        match held().entry(place.to_string()) {
            Entry::Vacant(free) => {
                free.insert(unit.to_string());
                Ok(Hold(place.to_string()))
            }
            Entry::Occupied(taken) => Err(taken.get().clone()),
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        held().remove(&self.0);
    }
}

/// `cargo test places::tests -- --ignored --test-threads=1`.
#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::sync::Barrier;

    use super::*;
    use crate::bus;
    use crate::connectors::{dlq_unit_token, Ctx, Driver};
    use crate::flows::hold::tests::Server;
    use crate::units::{reload_now, Registry};
    use vejas_connector::settings::{needed, Setting};

    fn files(of: &[(&str, &str)]) -> BTreeMap<String, String> {
        of.iter().map(|(name, text)| (name.to_string(), text.to_string())).collect()
    }

    #[test]
    fn a_file_of_comments_alone_has_no_text_of_its_own() {
        for nothing in ["", "\n  \n", "# driver \"timer\"\n\n  # off for now\n"] {
            assert_eq!(digest(nothing), "", "{nothing:?}");
        }
        assert_eq!(digest("# on\ndriver \"timer\"\n").len(), 16);
    }

    fn names(of: &[(&str, &str)]) -> BTreeSet<String> {
        of.iter().map(|(name, _)| name.to_string()).collect()
    }

    /// As where each file has a name shorter than its place.
    fn places(record: &[Ran], given: &BTreeMap<String, String>) -> Vec<Ran> {
        super::places(record, given, &given.keys().cloned().collect())
    }

    #[test]
    fn two_places_that_read_alike_are_said_once() {
        let of = |all: &[(&str, &str)], alone: &[(&str, &str)]| alike(&places(&[], &files(all)), &names(alone));
        let all = [("connector:shop-in", "1"), ("connector:shop:in", "2"), ("detect:shop-in", "3")];
        assert_eq!(of(&all, &all), ["[connector:shop-in] its name reads like connector:shop:in where a unit has a shorter one (its lease, its MQTT session): one of the two waits, or its broker closes it. Give one another name."]);
        let three = [("connector:a-b", "1"), ("connector:a_b", "2"), ("connector:a.b", "3")];
        assert_eq!(of(&three, &three).len(), 3, "each pair");
        // both have to have such a name
        assert_eq!(of(&three, &three[..1]), [""; 0]);
    }

    /// The place of each of `given`, which an instance loads: `name place`, and
    /// ` after x` where it is told.
    fn loads(instance: &Files, js: &JetStream, given: &[(&str, &str)]) -> Vec<String> {
        instance.given(files(given), names(given));
        let said = |name: &str| {
            let place = instance.place(js, name, || true).unwrap().unwrap();
            format!("{name} {}{}", place.name, place.after.map_or(String::new(), |after| format!(" after {after}")))
        };
        given.iter().map(|(name, _)| said(name)).collect()
    }

    fn record(js: &JetStream) -> (u64, Vec<Ran>) {
        let entry = open_offset_store(js).unwrap().entry(KEY).unwrap();
        entry.map_or((0, Vec::new()), |entry| (entry.revision, read(&entry.value).unwrap()))
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_load_that_changes_the_files_writes_the_record_once() {
        let server = Server::start();
        let js = &server.js;
        let (one, two) = (Files::new(), Files::new());
        assert_eq!(loads(&one, js, &[("a", "1"), ("b", "2")]), ["a a", "b b"]);
        assert_eq!(record(js).0, 1);
        assert_eq!(loads(&two, js, &[("a", "1"), ("b", "2")]), ["a a", "b b"]);
        assert_eq!(record(js).0, 1, "nothing changed");
        assert_eq!(loads(&one, js, &[("b", "2"), ("c", "1")]), ["b b", "c a after a"]);
        assert_eq!(record(js).0, 2);
        // the unit starts again; another instance has the files later
        assert_eq!(loads(&one, js, &[("b", "2"), ("c", "1")]), ["b b", "c a"]);
        assert_eq!(loads(&two, js, &[("b", "2"), ("c", "1")]), ["b b", "c a"]);
        assert_eq!((record(js).0, one.known("c"), one.known("d")), (2, "a".into(), "d".into()));
        assert_eq!(loads(&one, js, &[("a", "1"), ("b", "2")]), ["a a after c", "b b"]);
        assert_eq!(loads(&one, js, &[("a", "3"), ("d", "1")]), ["a a-2", "d a after a"]);
        let (revision, kept) = record(js);
        // the bus came back without what it held; where it did not, nothing is written
        one.again(js);
        assert_eq!(record(js), (revision, kept.clone()));
        open_offset_store(js).unwrap().delete(KEY).unwrap();
        one.again(js);
        assert_eq!(record(js).1, kept);
        // a unit that is to stop is told nothing, and one that no load gave has its name
        assert_eq!(one.place(js, "d", || false), Ok(None));
        assert_eq!(one.place(js, "e", || true), Ok(Some(Place { name: "e".into(), after: None })));
        // a value that is no record
        open_offset_store(js).unwrap().put(KEY, "{}").unwrap();
        assert!(Files::new().place(js, "e", || true).is_ok(), "nothing asked");
        two.given(files(&[("a", "9")]), names(&[("a", "9")]));
        assert!(two.place(js, "a", || true).unwrap_err().contains("not the record"));
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_rename_brings_no_file_to_share_a_turn() {
        let server = Server::start();
        let (js, one) = (&server.js, Files::new());
        assert_eq!(loads(&one, js, &[("connector:a-b", "1"), ("connector:a_b", "2")]), ["connector:a-b connector:a-b", "connector:a_b connector:a_b"]);
        assert_eq!(loads(&one, js, &[("connector:a-b", "1"), ("connector:c", "2")]), ["connector:a-b connector:a-b", "connector:c connector:c"]);
    }

    /// Two instances with other files load at once: the record is that of one
    /// load after the other, and each has the places that it had there.
    #[test]
    #[ignore = "starts a nats-server"]
    fn loads_that_race_are_one_after_the_other() {
        let server = Server::start();
        let js = &server.js;
        let sides = [&[("a", "1"), ("b", "2"), ("c", "3")][..], &[("a", "2"), ("b", "4"), ("c", "1")][..]];
        let mut firsts = BTreeSet::new();
        for round in 0..40 {
            let _ = open_offset_store(js).unwrap().delete(KEY);
            if round % 2 == 0 {
                loads(&Files::new(), js, &[("a", "1"), ("b", "2")]);
            }
            let base = record(js).1;
            let together = Barrier::new(2);
            let said: Vec<Vec<String>> = thread::scope(|s| {
                let ask = |given: &'static [(&'static str, &'static str)]| {
                    let together = &together;
                    s.spawn(move || {
                        together.wait();
                        let places = loads(&Files::new(), js, given);
                        places.into_iter().map(|said| said.split(" after ").next().unwrap().to_string()).collect()
                    })
                };
                sides.map(ask).map(|asked| asked.join().unwrap()).into()
            });
            let places_of = |record: &[Ran]| -> Vec<String> {
                record.iter().filter(|ran| ran.gone.is_none()).map(|ran| format!("{} {}", ran.name, ran.place)).collect()
            };
            let first = (0..2).find(|first| {
                let one = places(&base, &files(sides[*first]));
                let two = places(&one, &files(sides[1 - first]));
                record(js).1 == two && said[*first] == places_of(&one) && said[1 - first] == places_of(&two)
            });
            firsts.insert(first.unwrap_or_else(|| panic!("round {round}: {said:?}, {:?}", record(js))));
        }
        assert_eq!(firsts.len(), 2, "each was first at times");
    }

    #[test]
    #[ignore = "starts a nats-server"]
    fn a_rule_without_state_reads_the_record_and_makes_none() {
        let server = Server::start();
        let js = &server.js;
        let is_there = || js.stream_state_if_any("KV_VEJAS_OFFSETS").unwrap().is_some();
        let asks = |instance: &Files, name: &str| instance.place_to_read(js, name, || true).unwrap().unwrap();
        let given = |instance: &Files, of: &[(&str, &str)]| instance.given(files(of), names(of));
        let one = Files::new();
        given(&one, &[("a", "1"), ("b", "2")]);
        // no bucket, and then no record in it: the name, and nothing is made
        assert_eq!(asks(&one, "a"), "a");
        assert!(!is_there());
        open_offset_store(js).unwrap();
        given(&one, &[("a", "1"), ("b", "3")]);
        assert_eq!(asks(&one, "a"), "a");
        assert_eq!(record(js).0, 0);
        // a rule with state that asks later writes it
        assert_eq!(one.place(js, "b", || true).unwrap().unwrap().name, "b");
        assert_eq!(record(js).0, 1);
        // `a` renamed `c`, and a new `a`: its former name's place is taken
        let two = Files::new();
        given(&two, &[("c", "1"), ("a", "9")]);
        assert_eq!((asks(&two, "a"), asks(&two, "c")), ("a-2".into(), "a".into()));
        assert_eq!(two.place_to_read(js, "a", || false), Ok(None));
    }

    /// A bus that refuses the bucket gives each file its name, one that refuses
    /// the write the places all the same, and one that is away none.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_bus_that_refuses_is_not_one_that_is_away() {
        let conf = std::env::temp_dir().join(format!("vejas-places-{}.conf", std::process::id()));
        let may_not = |what: &str| format!("permissions: {{ publish: {{ deny: [{what}] }} }}");
        let api = r#""$JS.API.STREAM.*.KV_VEJAS_OFFSETS", "$JS.API.STREAM.MSG.GET.KV_VEJAS_OFFSETS", "$JS.API.DIRECT.GET.KV_VEJAS_OFFSETS.>""#;
        let users = format!(
            "accounts {{\n  A {{ jetstream: enabled, users: [\n    {{ user: all, password: p }}\n    {{ user: none, password: p, {} }}\n    {{ user: reads, password: p, {} }} ] }}\n  B {{ jetstream: {{ max_streams: 1 }}, users: [ {{ user: full, password: p }} ] }}\n}}\n",
            may_not(api),
            may_not(r#""$KV.VEJAS_OFFSETS.>""#)
        );
        std::fs::write(&conf, users).unwrap();
        let server = Server::start_with(&["-c", conf.to_str().unwrap()], "all:p@");
        let _ = std::fs::remove_file(&conf);
        let user = |name: &str| bus::connect(&format!("nats://{name}:p@{}", server.at)).unwrap().jetstream();
        assert_eq!(loads(&Files::new(), &server.js, &[("a", "1")]), ["a a"]);
        loads(&Files::new(), &server.js, &[("b", "1")]);
        let kept = record(&server.js);
        assert_eq!(loads(&Files::new(), &user("none"), &[("b", "1")]), ["b b"]);
        // a rule without state that may not read it has its name, not `a`
        let refused = Files::new();
        refused.given(files(&[("c", "1")]), names(&[("c", "1")]));
        assert_eq!(refused.place_to_read(&user("none"), "c", || true), Ok(Some("c".into())));
        assert_eq!(loads(&Files::new(), &user("reads"), &[("c", "1")]), ["c a after b"]);
        assert_eq!(record(&server.js), kept);
        let full = user("full");
        full.add_stream(&bus::StreamConfig::bus("T", "vx")).unwrap();
        assert_eq!(loads(&Files::new(), &full, &[("b", "1")]), ["b b"]);
        let (away, one) = (user("all"), Files::new());
        drop(server);
        one.given(files(&[("b", "1")]), names(&[("b", "1")]));
        assert!(one.place_to_read(&away, "b", || true).is_err());
        assert!(one.place(&away, "b", || true).is_err());
    }

    /// Who is at each place, by [`Late`]: the unit and its `KEY`, and how often
    /// two were at one.
    static AT: Mutex<(BTreeMap<String, (String, String)>, usize)> = Mutex::new((BTreeMap::new(), 0));

    /// A source that takes some time to end after its stop.
    pub(crate) struct Late {
        pub(crate) alone: bool,
    }

    impl Driver for Late {
        fn kind(&self) -> &'static str {
            if self.alone { "source:interval" } else { "source:late" }
        }
        fn about(&self) -> &'static str {
            ""
        }
        fn settings(&self) -> &'static [Setting] {
            static LATE: &[Setting] = &[needed("KEY", "")];
            LATE
        }
        fn keeps(&self) -> bool {
            true
        }
        fn run(&self, ctx: &Ctx) -> Result<(), String> {
            let me = (ctx.name.clone(), ctx.config.need("KEY")?);
            let was = AT.lock().unwrap().0.insert(ctx.place.clone(), me);
            AT.lock().unwrap().1 += usize::from(was.is_some());
            while ctx.pause(Duration::from_secs(1)) {}
            thread::sleep(Duration::from_millis(ctx.load.at.elapsed().subsec_nanos() as u64 % 400));
            AT.lock().unwrap().0.remove(&ctx.place);
            Ok(())
        }
    }

    fn renames(root: &Path, from: &str, to: &str) {
        let file = |name: &str| root.join("connectors").join(format!("{name}.vjs"));
        std::fs::rename(file(from), file(to)).unwrap();
    }

    /// Files renamed there and back, two that swap their names, a timer among
    /// them, and a reload each time, while the runs before end late: no place
    /// has two runs at once, each source stays at its own, under its lease, and
    /// the timer has one turn a second.
    #[test]
    #[ignore = "starts a nats-server"]
    fn a_reload_that_renames_leaves_each_source_at_its_place() {
        let _url = crate::flows::hold::tests::NATS_URL_SET.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = Server::start();
        std::env::set_var("NATS_URL", format!("nats://{}", server.at));
        let root = std::env::temp_dir().join(format!("vejas-places-{}", std::process::id()));
        std::fs::create_dir_all(root.join("connectors")).unwrap();
        let late = |name: &str, driver: &str| {
            std::fs::write(root.join("connectors").join(format!("{name}.vjs")), format!("driver \"{driver}\"\nKEY = \"{name}\"\n")).unwrap();
            // a reload knows a file that changed by its time
            thread::sleep(Duration::from_millis(20));
        };
        late("one", "late");
        late("two", "late-shared");
        late("three", "late-shared");
        std::fs::write(root.join("connectors/t.vjs"), "driver \"timer\"\nSUBJECT = \"tick\"\nINTERVAL_SECS = 1\n").unwrap();
        let registry: Registry = Default::default();
        reload_now(&registry, &root);
        let runs = |want: &[(&str, &str)]| {
            let until = Instant::now() + Duration::from_secs(20);
            let at = |key: &str| format!("connector:{key}");
            let want: BTreeMap<_, _> = want.iter().map(|(key, name)| (at(key), (at(name), key.to_string()))).collect();
            while AT.lock().unwrap().0 != want {
                assert!(Instant::now() < until, "{want:?}: {:?}", AT.lock().unwrap());
                thread::sleep(Duration::from_millis(20));
            }
        };
        runs(&[("one", "one"), ("two", "two"), ("three", "three")]);
        for round in 0..12u64 {
            // there, some also as another is; then back
            renames(&root, "one", "uno");
            renames(&root, "t", "u");
            renames(&root, "two", "x");
            renames(&root, "three", "two");
            renames(&root, "x", "three");
            reload_now(&registry, &root);
            if round % 3 == 0 {
                runs(&[("one", "uno"), ("two", "three"), ("three", "two")]);
            }
            thread::sleep(Duration::from_millis(round * 97 % 700));
            renames(&root, "uno", "one");
            renames(&root, "u", "t");
            renames(&root, "three", "x");
            renames(&root, "two", "three");
            renames(&root, "x", "two");
            reload_now(&registry, &root);
            thread::sleep(Duration::from_millis(round * 61 % 500));
        }
        runs(&[("one", "one"), ("two", "two"), ("three", "three")]);
        assert_eq!(AT.lock().unwrap().1, 0, "two runs at one place");
        renames(&root, "one", "uno");
        renames(&root, "t", "u");
        reload_now(&registry, &root);
        runs(&[("one", "uno"), ("two", "two"), ("three", "three")]);
        thread::sleep(Duration::from_millis(1500));
        // what a source that was never renamed has, and this one too
        let keys = |bucket: &str| server.js.open_key_value(bucket).unwrap().keys().unwrap().into_iter().collect::<BTreeSet<_>>();
        assert_eq!(keys(&names::here().offsets), ["places", "schedule.connector=3At"].map(String::from).into());
        assert_eq!(keys(&names::here().leases), ["connector:one", "connector:t"].map(dlq_unit_token).into());
        let ticks = ["vx.tick".to_string()];
        server.js.create_pull_consumer_with("T", "ticks", &ticks, Duration::from_secs(30), None, None).unwrap();
        let ticks = server.js.pull_durable("T", "ticks", Some("vx.tick")).unwrap();
        let due = |id: &str| id.strip_prefix("timer:connector:t:").unwrap().parse().unwrap();
        let dues: Vec<u64> = ticks.round_of(500).unwrap().map(|tick| due(tick.header("Nats-Msg-Id").unwrap())).collect();
        assert!(dues.len() > 5 && dues.windows(2).all(|two| (two[1] - two[0]) % 1000 == 0 && two[1] > two[0]), "{dues:?}");
        // its sources end by themselves: the other tests of this process go on
        for file in std::fs::read_dir(root.join("connectors")).unwrap() {
            std::fs::remove_file(file.unwrap().path()).unwrap();
        }
        reload_now(&registry, &root);
        runs(&[]);
        let _ = std::fs::remove_dir_all(&root);
    }
}
