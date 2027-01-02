//! The answers of the services that say `CACHE_SECS`: kept in the memory of
//! the process, and given again to a call that asks the same without one.
//!
//! An answer is kept under a digest of the whole request as it is made: the
//! service, its driver, its resolved settings and the arguments. An edit of
//! the declaration or a renewed secret therefore asks under another key, and
//! neither a value nor a secret is held beside the answer. Who asks for what is
//! being asked waits for that one call. The age is read on the monotonic clock,
//! which may stand still while the machine sleeps: an answer is then kept that
//! much longer.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::answer::{self, Failure};
use super::manifest::Rule;
use super::Config;
use crate::budget;

/// The most answers kept by a process.
const MOST: usize = 20_000;
/// The most they take together, as a run's budget counts a value.
const BYTES: usize = 64 << 20;
/// An answer over this is given, and not kept.
const LARGEST: usize = 1 << 20;

/// What a declaration is refused for, whatever its driver.
pub(super) const RULES: &[Rule] = &[Rule {
    reads: &["CACHE_SECS", "READS"],
    of: |config| match config.0.contains_key("CACHE_SECS") && !config.switch("READS") {
        true => Err("CACHE_SECS needs READS = true: an answer that is kept is a call that is not made".into()),
        false => Ok(()),
    },
}];

static TABLE: LazyLock<Table> = LazyLock::new(|| Table::of(MOST, BYTES, LARGEST));

/// The table of the process.
pub(crate) fn table() -> &'static Table {
    &TABLE
}

type Key = [u8; 32];
type Answer = Arc<Map<String, Value>>;

/// An answer, and its age when it was given without a call: zero for one who
/// waited for the call of another. None: this one called.
pub(crate) struct Given {
    pub(crate) answer: Answer,
    pub(crate) kept: Option<Duration>,
}

/// What a service that keeps its answers was asked since the start, and what
/// it holds now.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Counts {
    /// Calls made.
    pub(crate) made: u64,
    /// Answers given without a call.
    pub(crate) given: u64,
    /// What its kept answers take.
    pub(crate) bytes: usize,
}

pub(crate) struct Table {
    most: usize,
    bytes: usize,
    largest: usize,
    /// Never held during a call, nor while an answer is copied, measured or
    /// freed: every flow of the process that keeps answers goes through it.
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    entries: HashMap<Key, Entry>,
    /// The kept entries by their last use, the longest unused first.
    used: BTreeMap<u64, Key>,
    uses: u64,
    bytes: usize,
    services: BTreeMap<Arc<str>, Counts>,
}

enum Entry {
    /// Somebody calls.
    Asked(Arc<Asked>),
    Kept(Kept),
}

struct Kept {
    answer: Answer,
    since: Instant,
    bytes: usize,
    used: u64,
    service: Arc<str>,
}

/// A call in hand: those who ask the same wait on it.
#[derive(Default)]
struct Asked {
    /// A lock of its own, so that waiting holds nothing of the table.
    outcome: Mutex<Option<Outcome>>,
    told: Condvar,
}

enum Outcome {
    Answered(Answer),
    Failed(Failure),
    /// The one who called ended with neither.
    Gone,
}

impl Held {
    fn counts(&mut self, service: &Arc<str>) -> &mut Counts {
        self.services.entry(service.clone()).or_default()
    }

    /// Take a kept answer out. It is handed back, to be freed once the lock is
    /// let go.
    fn forget(&mut self, key: &Key) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        if let Entry::Kept(kept) = &entry {
            self.used.remove(&kept.used);
            self.bytes -= kept.bytes;
            self.counts(&kept.service).bytes -= kept.bytes;
        }
        Some(entry)
    }
}

impl Table {
    pub(crate) fn of(most: usize, bytes: usize, largest: usize) -> Table {
        Table { most, bytes, largest, held: Mutex::new(Held::default()) }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forget every answer. A call in hand is still given to those who wait for
    /// it, and is not kept; who asks from now on calls anew.
    pub(crate) fn empty(&self) {
        let forgotten = {
            let mut held = self.held();
            held.used.clear();
            held.bytes = 0;
            held.services.values_mut().for_each(|counts| counts.bytes = 0);
            std::mem::take(&mut held.entries)
        };
        drop(forgotten);
    }

    /// A service each, for those that keep their answers.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn counts(&self) -> Vec<(Arc<str>, Counts)> {
        self.held().services.iter().map(|(service, counts)| (service.clone(), *counts)).collect()
    }

    /// The answer under `key`: the one kept, if it is younger than `keeps`,
    /// else that of the call in hand, waited for `waits` at most, else that of
    /// `call`. `without` makes the failure of one who waited and got nothing:
    /// why, and whether its time ran out.
    fn ask(
        &self,
        key: Key,
        service: &Arc<str>,
        keeps: Duration,
        waits: Duration,
        without: impl FnOnce(String, bool) -> Failure,
        call: impl FnOnce() -> Result<Map<String, Value>, Failure>,
    ) -> Result<Given, Failure> {
        let (asked, old) = {
            let mut held = self.held();
            let held = &mut *held;
            match held.entries.get_mut(&key) {
                Some(Entry::Kept(kept)) if kept.since.elapsed() < keeps => {
                    held.used.remove(&kept.used);
                    held.uses += 1;
                    kept.used = held.uses;
                    held.used.insert(kept.used, key);
                    let given = Given { answer: kept.answer.clone(), kept: Some(kept.since.elapsed()) };
                    held.counts(service).given += 1;
                    return Ok(given);
                }
                Some(Entry::Asked(asked)) => (Err(asked.clone()), None),
                _ => {
                    let old = held.forget(&key);
                    let asked = Arc::new(Asked::default());
                    held.entries.insert(key, Entry::Asked(asked.clone()));
                    held.counts(service).made += 1;
                    (Ok(asked), old)
                }
            }
        };
        drop(old);
        let asked = match asked {
            Ok(asked) => asked,
            Err(asked) => return self.wait(&asked, service, waits, without),
        };
        let mut calling = Calling { table: self, key, asked, told: false };
        match call() {
            Ok(answer) => {
                let answer = Value::Object(answer);
                let (bytes, depth) = budget::measure(&answer, self.largest);
                let Value::Object(answer) = answer else { unreachable!("made an object above") };
                let answer = Arc::new(answer);
                let keep = (bytes <= self.largest && depth <= budget::VALUE_DEPTH).then_some((service, bytes));
                calling.tell(Outcome::Answered(answer.clone()), keep);
                Ok(Given { answer, kept: None })
            }
            Err(failure) => {
                calling.tell(Outcome::Failed(failure.clone()), None);
                Err(failure)
            }
        }
    }

    fn wait(
        &self,
        asked: &Asked,
        service: &Arc<str>,
        waits: Duration,
        without: impl FnOnce(String, bool) -> Failure,
    ) -> Result<Given, Failure> {
        let outcome = asked.outcome.lock().unwrap_or_else(PoisonError::into_inner);
        let (outcome, _) = asked
            .told
            .wait_timeout_while(outcome, waits, |outcome| outcome.is_none())
            .unwrap_or_else(PoisonError::into_inner);
        let answer = match &*outcome {
            Some(Outcome::Answered(answer)) => answer.clone(),
            Some(Outcome::Failed(failure)) => return Err(failure.clone()),
            Some(Outcome::Gone) => return Err(without("the call it waited for ended without an answer".into(), false)),
            None => return Err(without(format!("timeout after {} ms", waits.as_millis()), true)),
        };
        drop(outcome);
        self.held().counts(service).given += 1;
        Ok(Given { answer, kept: Some(Duration::ZERO) })
    }
}

/// The one who calls: whatever ends it, those who wait are told.
struct Calling<'a> {
    table: &'a Table,
    key: Key,
    asked: Arc<Asked>,
    told: bool,
}

impl Calling<'_> {
    /// `keep`: whose answer it is and what it takes, when it is to be kept.
    fn tell(&mut self, outcome: Outcome, keep: Option<(&Arc<str>, usize)>) {
        let mut forgotten = Vec::new();
        {
            let mut held = self.table.held();
            // the entry is another's, or none, once the table was emptied
            if matches!(held.entries.get(&self.key), Some(Entry::Asked(asked)) if Arc::ptr_eq(asked, &self.asked)) {
                held.entries.remove(&self.key);
                if let (Outcome::Answered(answer), Some((service, bytes))) = (&outcome, keep) {
                    held.uses += 1;
                    let used = held.uses;
                    let kept = Kept { answer: answer.clone(), since: Instant::now(), bytes, used, service: service.clone() };
                    held.entries.insert(self.key, Entry::Kept(kept));
                    held.used.insert(used, self.key);
                    held.bytes += bytes;
                    held.counts(service).bytes += bytes;
                    while held.used.len() > self.table.most || held.bytes > self.table.bytes {
                        let Some(oldest) = held.used.values().next().copied() else { break };
                        forgotten.extend(held.forget(&oldest));
                    }
                }
            }
        }
        drop(forgotten);
        *self.asked.outcome.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
        self.asked.told.notify_all();
        self.told = true;
    }
}

impl Drop for Calling<'_> {
    fn drop(&mut self) {
        if !self.told {
            self.tell(Outcome::Gone, None);
        }
    }
}

/// The digest of the request as the JSON of `[service, driver, settings,
/// arguments]`, written into it with no text in between.
fn key(service: &str, driver: &str, config: &Config, args: &Map<String, Value>) -> Key {
    struct Sink(ring::digest::Context);
    impl Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink(ring::digest::Context::new(&ring::digest::SHA256));
    serde_json::to_writer(&mut sink, &(service, driver, &config.0, args)).expect("JSON values, into a digest");
    let mut key = Key::default();
    key.copy_from_slice(sink.0.finish().as_ref());
    key
}

impl Table {
    /// The answer of the service `service` (`package:service`), which its flow
    /// calls `name`, for a declaration that keeps its answers for `keeps`.
    /// `call` is made when no answer is kept and none is being asked.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn answer(
        &self,
        service: &Arc<str>,
        name: &str,
        driver: &str,
        config: &Config,
        keeps: Duration,
        args: &Map<String, Value>,
        call: impl FnOnce() -> Result<Map<String, Value>, Failure>,
    ) -> Result<Given, Failure> {
        let waits = answer::timeout(config);
        let without = |why: String, timed_out| answer::unmade(name, driver, config, why, timed_out);
        let given = self.ask(key(service, driver, config, args), service, keeps, waits, without, call);
        // one who waited is told of a failure under its own name for the service
        given.map_err(|failure| failure.named(name))
    }
}

#[cfg(test)]
#[path = "kept_tests.rs"]
mod tests;
