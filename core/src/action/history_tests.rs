//! What may come between two steps of an approval, in any order, on a queue
//! in memory: another approval, a sweep on what it read some time before,
//! time that passes, a write that the bus refuses, that lands without an
//! answer, or that lands later. Each history is drawn from its seed, and
//! judged by what holds in all of them.

use std::cell::{Cell, RefCell};

use super::super::action_tests::{Fake, System, CLOSE};
use super::*;
use crate::proposals::tests::Memory;
use crate::proposals::Entry;

const ID: &str = "p-1-a";
/// How many tries `SEND_FOR` leaves room for.
const TRIES: u32 = 6;

struct History<'a> {
    seed: u64,
    rng: Cell<u64>,
    /// How many steps in a hundred meet a fault.
    faults: Cell<u64>,
    system: &'a System,
    /// The card of the action, as a page is shown it.
    card: &'a Value,
    bounds: Bounds,
    queue: Memory,
    /// The writes whose answer never came and that did not land: they may.
    late: RefCell<Vec<(Vec<u8>, u64)>>,
    /// Each write that landed, in order.
    landed: RefCell<Vec<Value>>,
    /// The audit's stream, which stores a record under an id it holds once,
    /// and the ids of the records it did not take.
    audited: RefCell<Vec<(String, Value)>>,
    unaudited: RefCell<Vec<String>>,
    said: RefCell<Vec<(String, Value)>>,
    /// The record as it was read at some time.
    reads: RefCell<Vec<Stored>>,
    /// The answers of the approvals that ran the action.
    ran: RefCell<Vec<Value>>,
    /// The faults met since the outcome was audited.
    met: Cell<u32>,
    depth: Cell<u32>,
}

impl Queue for History<'_> {
    fn entry(&self, id: &str) -> Result<Option<Entry>, String> {
        if self.fault() && self.below(3) == 0 {
            return Err("no answer".into());
        }
        self.queue.entry(id)
    }
    fn create(&self, id: &str, value: &[u8]) -> Result<u64, String> {
        self.queue.create(id, value)
    }
    fn update(&self, _: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        self.send(value, revision)
    }
    fn only(&self, _: &str, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        self.send(value, revision)
    }
    fn keys(&self) -> Result<Vec<String>, String> {
        self.queue.keys()
    }
    fn size(&self) -> Result<bus::KvSize, String> {
        self.queue.size()
    }
}

impl<'a> Desk for History<'a> {
    type Records = History<'a>;
    type World = Fake;
    fn bucket(&self) -> &bus::Kv {
        unreachable!("no bus here")
    }
    fn records(&self) -> &History<'a> {
        self
    }
    fn js(&self) -> &bus::JetStream {
        unreachable!("no bus here")
    }
    fn world(&self) -> &Fake {
        &self.system.world
    }
    fn audit(&self, record: &Value) -> Result<(), String> {
        self.meanwhile();
        if record.get("outcome").is_some() && record.get("again").is_none() {
            self.met.set(0);
        }
        if record.get("outcome").is_some() {
            // in some, the bus is lost once the action is made
            if self.seed % 8 == 0 {
                self.faults.set(95);
            }
        }
        let id = audited_as(record);
        let (fault, stored) = (self.fault(), self.below(2) == 0);
        if fault && !stored {
            self.unaudited.borrow_mut().push(id);
            return Err("the audit is full".into());
        }
        let mut audited = self.audited.borrow_mut();
        if !audited.iter().any(|(held, _)| *held == id) {
            audited.push((id, record.clone()));
        }
        if fault { Err("no answer".into()) } else { Ok(()) }
    }
    fn announce(&self, transition: &str, record: &Value) {
        self.said.borrow_mut().push((transition.to_string(), record.clone()));
    }
    fn may_run(&self) -> Result<(), String> {
        Ok(())
    }
}

impl History<'_> {
    fn below(&self, n: u64) -> u64 {
        let mut x = self.rng.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng.set(x);
        (x.wrapping_mul(0x2545F4914F6CDD1D) >> 33) % n
    }

    fn fault(&self) -> bool {
        let fault = self.below(100) < self.faults.get();
        self.met.set(self.met.get() + u32::from(fault));
        fault
    }

    /// The bus takes a write when the revision it was made on is the last.
    fn land(&self, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        let at = self.queue.update(ID, value, revision)?;
        self.landed.borrow_mut().push(serde_json::from_slice(value).unwrap());
        Ok(at)
    }

    fn send(&self, value: &[u8], revision: u64) -> Result<u64, bus::KvUnwritten> {
        self.meanwhile();
        let not = |error: &str, answered| Err(bus::KvUnwritten { error: error.into(), answered });
        let answer = match self.fault() {
            false => self.land(value, revision),
            true => match self.below(4) {
                0 => not("no space left", true),
                1 => self.land(value, revision).and_then(|_| not("no answer", false)),
                2 => {
                    self.late.borrow_mut().push((value.to_vec(), revision));
                    not("no answer", false)
                }
                _ => not("no answer", false),
            },
        };
        self.meanwhile();
        answer
    }

    fn read(&self) -> Stored {
        proposals::read(&self.queue, ID).unwrap().unwrap()
    }

    /// `secs` go by.
    fn pass(&self, secs: u64) {
        self.queue.keys.borrow_mut().values_mut().for_each(|entry| entry.stored -= secs);
        self.reads.borrow_mut().iter_mut().for_each(|read| read.stamped -= secs);
    }

    /// One of the writes on their way gets there.
    fn arrives(&self) {
        let left = self.late.borrow().len() as u64;
        if left > 0 {
            let (value, revision) = self.late.borrow_mut().remove(self.below(left) as usize);
            let _ = self.land(&value, revision);
        }
    }

    /// An instance sweeps, on what it reads now or read before.
    fn sweep(&self) {
        let known = self.reads.borrow().len() as u64;
        let read = match self.below(known + 1) {
            0 => self.read(),
            n => self.reads.borrow()[n as usize - 1].clone(),
        };
        swept_at(self, &self.bounds, &read);
    }

    fn approve(&self, by: &str) {
        let sha = self.card["sha256"].as_str();
        let Ok(answer) = decide_at(self, &self.system.root, &self.bounds, ID, true, by, sha) else { return };
        let outcome = &answer["proposal"]["outcome"];
        let written = self.landed.borrow().iter().any(|record| record["outcome"] == *outcome);
        match answer["recorded"].as_str() {
            None => assert!(written, "seed {}: {answer}", self.seed),
            // every try met a fault, and one that landed was not read again
            Some(why) => {
                let unheard = why.contains("did not say") || why.contains("could not be read again");
                assert!(self.met.get() >= TRIES && (!written || unheard), "seed {}: {answer}", self.seed);
            }
        }
        self.ran.borrow_mut().push(answer);
    }

    /// What the others do between two steps of one.
    fn meanwhile(&self) {
        if self.depth.get() >= 3 {
            return;
        }
        self.depth.set(self.depth.get() + 1);
        while self.below(100) < 40 {
            match self.below(10) {
                0 => self.arrives(),
                1 | 2 => self.pass([250, 601][self.below(2) as usize]),
                3 | 4 => self.sweep(),
                5 => self.approve("bob"),
                6 => {
                    let read = self.read();
                    self.reads.borrow_mut().push(read);
                }
                // the bus gets worse, or better
                7 | 8 => self.faults.set([0, 15, 50, 95][self.below(4) as usize]),
                _ => {
                    let read = self.read();
                    if read.status() == "pending" && self.below(4) == 0 {
                        let _ = proposals::transition_as(self, &read, "rejected", Default::default(), &proposals::write_id());
                    }
                }
            }
        }
        self.depth.set(self.depth.get() - 1);
    }

    fn play(&self) {
        for _ in 0..1 + self.below(3) {
            self.approve("ana");
            self.meanwhile();
        }
        // then the faults end, what is on its way lands or is lost, and the
        // sweep passes after the claim's life
        self.faults.set(0);
        self.depth.set(3);
        if self.below(2) == 0 {
            self.late.borrow_mut().clear();
        }
        while !self.late.borrow().is_empty() {
            self.arrives();
        }
        self.pass(601);
        swept_at(self, &self.bounds, &self.read());
    }

    /// What the record became, and whether an approval said that its outcome
    /// was not recorded.
    fn judged(&self, made: usize) -> (String, bool) {
        let (landed, ran) = (self.landed.borrow(), self.ran.borrow());
        let of = |field: &'static str| landed.iter().map(move |record| record[field].as_str().unwrap_or_default());
        let path: Vec<&str> = of("status").collect();
        let told = format!("seed {}: {path:?}, made {made}, answers {ran:?}", self.seed);
        // claimed once, and run once under that claim
        let claims: Vec<&Value> = landed.iter().filter(|record| record["status"] == "running").collect();
        assert!(claims.len() <= 1 && made <= claims.len() && ran.len() == made, "{told}");
        // after an end, only the outcome of the run that holds the claim, over
        // what the sweep said
        for two in landed.windows(2) {
            let (before, after) = (&two[0], &two[1]);
            let replaces = before["status"] == "unknown" && before.get("outcome").is_none() && after.get("outcome").is_some();
            let waits = before["status"] == "running";
            assert!(waits || replaces && after["claim"] == claims[0]["write_id"], "{told}");
        }
        assert!(claims.iter().all(|claim| claim["claim"] == claim["write_id"]), "{told}");
        let last = self.read().record;
        assert!(last["status"] != "running" && landed.iter().skip(1).all(|r| r["claim"] == claims[0]["claim"]), "{told}");
        // the outcome is there when the approval says so, and nothing of the
        // sweep's word stays beside it
        for answer in ran.iter().filter(|answer| answer.get("recorded").is_none()) {
            assert_eq!(last["outcome"], answer["proposal"]["outcome"], "{told}");
        }
        assert!(last.get("outcome").is_none() || last["reason"].is_null(), "{told}");
        // with the card that was read, and nothing that the preview read
        for ended in landed.iter().filter(|record| record["status"] != "running") {
            assert!(ended.get("raw").is_none() && ended.get("shown").is_none() && ended["card"] == *self.card, "{told}");
        }
        // each move is said once, by the one that knows its write
        let said = self.said.borrow();
        for (n, (transition, record)) in said.iter().enumerate() {
            let write = &record["write_id"];
            assert!(landed.iter().any(|r| r["write_id"] == *write && r["status"] == transition.as_str()), "{told}");
            assert!(said[..n].iter().all(|(_, other)| other["write_id"] != *write), "{told}: {transition} twice");
        }
        // the audit holds each record once, whatever was sent; an end that an
        // `unknown` may have followed is there a second time, marked `again`
        let audited = self.audited.borrow();
        for (n, (_, record)) in audited.iter().enumerate() {
            // the sweep's, which names no write, is one for the action
            let same = |other: &Value| ["kind", "write", "again"].iter().all(|field| other[*field] == record[*field]);
            assert!(audited[..n].iter().all(|(_, other)| !same(other)), "{told}: {} twice", record["kind"]);
        }
        let held = |kind: &str, write: &Value| audited.iter().any(|(_, r)| r["kind"] == kind && r["write"] == *write);
        for (_, intent) in audited.iter().filter(|(_, record)| record["kind"] == "proposal-running") {
            let write = &intent["write"];
            let claimed = made == 1 && claims[0]["write_id"] == *write;
            let lost = self.unaudited.borrow().contains(&format!("{}:proposal-not-run", write.as_str().unwrap()));
            assert!(held("proposal-not-run", write) != claimed || lost, "{told}: {intent}");
        }
        for answer in ran.iter() {
            assert!(held("proposal-running", &claims[0]["write_id"]), "{told}");
            let outcome = audited.iter().any(|(_, record)| record["outcome"] == answer["proposal"]["outcome"]);
            assert!(outcome || answer["proposal"]["audit"].is_string(), "{told}");
        }
        (path.join(" "), ran.iter().any(|answer| answer.get("recorded").is_some()))
    }
}

#[test]
fn whatever_comes_in_between_an_action_is_made_once_and_said_as_it_was() {
    // VEJAS_TEST_HISTORIES=20000 for a longer run
    let histories: u64 = std::env::var("VEJAS_TEST_HISTORIES").ok().and_then(|n| n.parse().ok()).unwrap_or(400);
    let system = System::new("queue-histories", CLOSE);
    let asked = system.waits(json!({"ticket": "T1"}));
    let mut kept = asked.json();
    kept["id"] = json!(ID);
    let asked = Asked::read(&kept).unwrap();
    let card = card(&asked.shown).json("action", "t");
    let mut met = std::collections::BTreeMap::<(String, bool), u32>::new();
    for seed in 1..=histories {
        let history = History {
            seed,
            rng: Cell::new(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1),
            faults: Cell::new([0, 15, 50, 90][seed as usize % 4]),
            system: &system,
            card: &card,
            bounds: Bounds { max_age_secs: 1200, action_ttl_secs: u64::MAX / 2, ..Bounds::default() },
            queue: Memory::default(),
            late: Default::default(),
            landed: Default::default(),
            audited: Default::default(),
            unaudited: Default::default(),
            said: Default::default(),
            reads: Default::default(),
            ran: Default::default(),
            met: Default::default(),
            depth: Default::default(),
        };
        system.world.keys.0.lock().unwrap().clear();
        history.queue.clock.set(now_secs());
        submit_at(&history, &history.bounds, &asked, "mcp").unwrap();
        history.said.borrow_mut().clear();
        let before = system.asked("POST");
        history.play();
        *met.entry(history.judged(system.asked("POST") - before)).or_default() += 1;
    }
    // these are what the histories are for: each was drawn
    for (path, unsaid) in [
        ("running done", false),
        ("running unknown done", false),
        ("running unknown", false),
        ("running unknown", true),
        ("running done", true),
        ("rejected", false),
    ] {
        assert!(met.contains_key(&(path.to_string(), unsaid)), "no history went {path}, unsaid {unsaid}: {met:?}");
    }
    println!("{met:?}");
}
