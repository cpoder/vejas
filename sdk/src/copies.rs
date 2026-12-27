//! The deliveries that are copies, of the units of this process: a look at
//! what waits ([`crate::bus::Puller::kept_for`]) takes them out of the
//! deliveries that it counts. Noted only while [`note_while`] says so.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::bus::Message;

/// Copies kept for one consumer between two looks. One past them counts as a
/// message that was given.
const KEPT: usize = 100_000;

#[derive(Default)]
struct Copies {
    /// The consumer they are of, as the last look knew it: one made again
    /// numbers its deliveries from 1.
    made: String,
    /// Their delivery numbers.
    numbers: Vec<u64>,
}

static NOTED: AtomicBool = AtomicBool::new(false);
static COPIES: Mutex<BTreeMap<String, Copies>> = Mutex::new(BTreeMap::new());

fn copies() -> MutexGuard<'static, BTreeMap<String, Copies>> {
    COPIES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Note the copies from here on, or forget them all.
pub fn note_while(wanted: bool) {
    NOTED.store(wanted, Ordering::SeqCst);
    if !wanted {
        copies().clear();
    }
}

/// A puller of a unit was brought `msg`.
pub(crate) fn brought(msg: &Message) {
    if !NOTED.load(Ordering::Relaxed) {
        return;
    }
    let Some(delivery) = msg.delivery().filter(|delivery| delivery.delivered > 1) else { return };
    if let Some(consumer) = msg.consumer() {
        note(consumer, delivery.number);
    }
}

fn note(consumer: &str, number: u64) {
    let mut all = copies();
    let of = all.entry(consumer.to_string()).or_default();
    if of.numbers.len() < KEPT {
        of.numbers.push(number);
    }
}

/// The delivery numbers noted for `consumer`, up to `number`: they are not
/// given twice. `made` says which consumer of that name it is now.
pub fn taken(consumer: &str, made: &str, number: u64) -> Vec<u64> {
    let mut all = copies();
    let of = all.entry(consumer.to_string()).or_default();
    if of.made != made {
        if !of.made.is_empty() {
            of.numbers.clear();
        }
        of.made = made.to_string();
    }
    let (taken, left) = std::mem::take(&mut of.numbers).into_iter().partition(|&copy| copy <= number);
    of.numbers = left;
    taken
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_is_taken_once_and_not_by_a_consumer_made_again() {
        let name = "copies_of_a_test";
        assert_eq!(taken(name, "first", 0), [0u64; 0]);
        for number in [3, 9, 4] {
            note(name, number);
        }
        assert_eq!(taken(name, "first", 4), [3, 4]);
        assert_eq!(taken(name, "first", 9), [9]);
        assert_eq!(taken(name, "first", 9), [0u64; 0]);
        note(name, 12);
        assert_eq!(taken(name, "again", 20), [0u64; 0]);
    }
}
