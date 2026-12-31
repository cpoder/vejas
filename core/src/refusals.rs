//! What a door has refused and no line of the log has said yet: one line a
//! minute at most, with the count. The certificates of TLS and the tokens of
//! the API are said this way.

use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Refusals<Last> {
    pub(crate) said: Option<Instant>,
    pub(crate) count: u64,
    /// What a line says of the last one.
    pub(crate) last: Last,
}

impl<Last> Refusals<Last> {
    /// The count that a line is due to say.
    pub(crate) fn due(&mut self, now: Instant) -> Option<u64> {
        if self.count == 0 || self.said.is_some_and(|at| now.duration_since(at) < Duration::from_secs(60)) {
            return None;
        }
        self.said = Some(now);
        Some(std::mem::take(&mut self.count))
    }
}
