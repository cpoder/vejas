//! `GET /readyz`: whether this instance can take a request now, for a load
//! balancer. It speaks of this instance alone: what every instance shares (a
//! stream's leader, a full disk) is not said, since a balancer whose instances
//! all answer 503 refuses what a short wait would have served. A stop that was
//! asked is said here at once, and may wait `VEJAS_DRAIN_SECS` before it
//! begins.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, TryLockError};
use std::time::{Duration, Instant};

use vejas_connector::{bus, RUNNING};

use crate::versions;

/// What an instance of a cluster says until it has read the published versions
/// of its flows: before that no flow runs on it, and its `/api` routes answer
/// 503.
pub(crate) const VERSIONS_UNREAD: &str = "the published versions are not read yet";

/// How long the server has to answer the round trip.
const ANSWERS_WITHIN: Duration = Duration::from_secs(1);
/// The bus is asked this often at most.
const ASKED_EVERY: Duration = Duration::from_secs(1);

static LOADED: AtomicBool = AtomicBool::new(false);
static STOP: Stop = Stop(AtomicBool::new(false));
static QUESTION: Question = Question::new();

/// The first load of the units has ended.
pub(crate) fn loaded() {
    // asked here, so that the first request has an answer to take
    bus_answers();
    LOADED.store(true, Ordering::SeqCst);
}

/// A stop was asked, by a signal. It begins once `drain` has passed, at once
/// with none, and at once when asked again.
pub(crate) fn stop_asked(drain: Duration) {
    STOP.ask(drain, &RUNNING);
}

/// Why this instance takes no request now; None when it does.
pub(crate) fn not_ready() -> Option<&'static str> {
    let versions = versions::answers().is_ok();
    why(STOP.0.load(Ordering::SeqCst), LOADED.load(Ordering::SeqCst), bus_connected(), bus_answers, versions)
}

fn why(stopping: bool, loaded: bool, connected: bool, answers: impl FnOnce() -> bool, versions: bool) -> Option<&'static str> {
    if stopping {
        Some("stopping")
    } else if !loaded {
        Some("starting")
    } else if !connected {
        Some("the bus is not reached")
    } else if !answers() {
        Some("the bus does not answer")
    } else if !versions {
        Some(VERSIONS_UNREAD)
    } else {
        None
    }
}

/// The process's connection, once a unit or a loop of the runtime has opened
/// it: nothing is dialled from here.
fn shared_bus() -> Option<&'static bus::Bus> {
    static BUS: OnceLock<bus::Bus> = OnceLock::new();
    match BUS.get() {
        Some(bus) => Some(bus),
        None => bus::opened(&vejas_connector::bus_url!()).map(|bus| BUS.get_or_init(|| bus)),
    }
}

fn bus_connected() -> bool {
    shared_bus().is_some_and(bus::Bus::connected)
}

fn bus_answers() -> bool {
    QUESTION.ask(ASKED_EVERY, || shared_bus().is_some_and(|bus| bus.answers_within(ANSWERS_WITHIN)))
}

/// A question asked once in `every` at most, by one caller at a time: the
/// others take the last answer.
struct Question {
    /// When the last answer came; held while the question is being asked.
    asked: Mutex<Option<Instant>>,
    answer: AtomicBool,
}

impl Question {
    const fn new() -> Question {
        Question { asked: Mutex::new(None), answer: AtomicBool::new(false) }
    }

    fn ask(&self, every: Duration, question: impl FnOnce() -> bool) -> bool {
        let mut asked = match self.asked.try_lock() {
            Ok(asked) => asked,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return self.answer.load(Ordering::SeqCst),
        };
        if asked.is_none_or(|at| at.elapsed() >= every) {
            self.answer.store(question(), Ordering::SeqCst);
            *asked = Some(Instant::now());
        }
        self.answer.load(Ordering::SeqCst)
    }
}

/// Whether a stop was asked.
struct Stop(AtomicBool);

impl Stop {
    fn ask(&self, drain: Duration, running: &'static AtomicBool) {
        if self.0.swap(true, Ordering::SeqCst) || drain.is_zero() {
            eprintln!("[vejas] shutdown requested");
            running.store(false, Ordering::SeqCst);
            return;
        }
        eprintln!("[vejas] shutdown requested: not ready, stops in {} s", drain.as_secs());
        let waited = std::thread::Builder::new().name("drain".into()).spawn(move || {
            std::thread::sleep(drain);
            running.store(false, Ordering::SeqCst);
        });
        if let Err(e) = waited {
            eprintln!("[vejas] no thread for the wait, stops now: {e}");
            running.store(false, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
#[path = "tests/ready.rs"]
mod tests;
