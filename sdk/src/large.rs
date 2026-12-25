//! When the last large message was taken from the bus, so that the process can
//! give the system back the memory of large messages once they have passed.
//! The allocator keeps what is freed: a process that took large messages holds
//! their memory until it is asked for it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// A message of this many bytes or more is a large one.
pub const LARGE: usize = 128 * 1024;
/// How long after the last large message its memory is given back.
const QUIET: Duration = Duration::from_secs(10);

/// The mark: when the last large message was taken, in milliseconds of the
/// caller's clock, which never gives 0; 0 for none since the last time due.
struct Mark(AtomicU64);

impl Mark {
    /// One comparison for a small message: the clock is not read.
    fn took(&self, len: usize, now: impl FnOnce() -> u64) {
        if len >= LARGE {
            self.0.store(now(), Ordering::Relaxed);
        }
    }

    /// True once for the large messages taken, when the last is [`QUIET`] old.
    fn due(&self, now: impl FnOnce() -> u64) -> bool {
        let at = self.0.load(Ordering::Relaxed);
        at != 0
            && u128::from(now().saturating_sub(at)) >= QUIET.as_millis()
            // one taken since keeps the mark
            && self.0.compare_exchange(at, 0, Ordering::Relaxed, Ordering::Relaxed).is_ok()
    }
}

static MARK: Mark = Mark(AtomicU64::new(0));

fn now() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// A message of `len` bytes was taken.
pub(crate) fn took(len: usize) {
    MARK.took(len, now);
}

/// Is it time to give the memory of large messages back? True once after they
/// stopped coming.
pub fn due() -> bool {
    MARK.due(now)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_is_given_back_once_after_the_last_large_message() {
        let mark = Mark(AtomicU64::new(0));
        assert!(!mark.due(|| 50_000));
        mark.took(LARGE - 1, || unreachable!("a small message reads no clock"));
        assert!(!mark.due(|| 50_000));
        mark.took(LARGE, || 1_000);
        assert!(!mark.due(|| 10_999));
        // another keeps it for ten seconds more
        mark.took(LARGE, || 8_000);
        assert!(!mark.due(|| 17_999));
        assert!(mark.due(|| 18_000));
        assert!(!mark.due(|| 90_000));
    }
}
