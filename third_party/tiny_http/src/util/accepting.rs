//! Vejas patch (see README.md at the crate root): what the accept loop keeps
//! besides its listener.
//!
//! - `ByAddress`: the connections served at once from each client address,
//!   so that one client cannot hold every connection the server serves.
//! - `Quiet`: a line in the log at most every `QUIET_EVERY` for what comes in
//!   bursts, with how many were not logged since the last line.
//! - `Backoff`: how long the loop waits after a failure before it accepts
//!   again: short at first, longer while failures go on.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// What is held at once from each client address, held to `max` (0: no
/// bound): the server counts its connections with it, and the runtime its
/// requests in flight.
pub struct ByAddress {
    max: usize,
    open: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

/// One connection, or one request, counted for its address until it drops.
pub struct AddressSlot(Option<(Arc<Mutex<HashMap<IpAddr, usize>>>, IpAddr)>);

impl ByAddress {
    pub fn new(max: usize) -> Self {
        ByAddress {
            max,
            open: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// A slot for what comes from `addr`, or `None` when its address holds
    /// `max` already. What has no address (a Unix socket) is not counted,
    /// and with no bound nothing is.
    pub fn take(&self, addr: Option<SocketAddr>) -> Option<AddressSlot> {
        let addr = match addr {
            Some(addr) if self.max > 0 => addr,
            _ => return Some(AddressSlot(None)),
        };
        let client = client_of(addr.ip());
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let n = open.entry(client).or_insert(0);
        if *n >= self.max {
            return None;
        }
        *n += 1;
        Some(AddressSlot(Some((self.open.clone(), client))))
    }

    /// The bound, 0 for none.
    pub fn max(&self) -> usize {
        self.max
    }

    #[cfg(test)]
    fn counted(&self) -> usize {
        self.open.lock().unwrap_or_else(PoisonError::into_inner).len()
    }
}

impl Drop for AddressSlot {
    fn drop(&mut self) {
        if let Some((open, client)) = self.0.take() {
            let mut open = open.lock().unwrap_or_else(PoisonError::into_inner);
            let gone = match open.get_mut(&client) {
                Some(n) => {
                    *n = n.saturating_sub(1);
                    *n == 0
                }
                None => false,
            };
            if gone {
                open.remove(&client);
            }
        }
    }
}

/// The client an address stands for: an IPv4 address (an IPv4-mapped IPv6
/// one included), or the /64 network of an IPv6 address, since one client
/// usually holds a whole /64.
fn client_of(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => {
                let s = v6.segments();
                IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
            }
        },
    }
}

/// How often a burst of the same kind of line is logged, at most.
pub(crate) const QUIET_EVERY: Duration = Duration::from_secs(10);

/// A line at most every `QUIET_EVERY`: the first at once, then one with how
/// many were not logged since the last.
pub(crate) struct Quiet {
    last: Option<Instant>,
    since: u64,
}

impl Quiet {
    pub(crate) const fn new() -> Self {
        Quiet { last: None, since: 0 }
    }

    /// `Some(n)` when a line is due now, `n` being how many were not logged
    /// since the last one; `None` when this one is only counted.
    pub(crate) fn due(&mut self) -> Option<u64> {
        self.due_at(Instant::now())
    }

    fn due_at(&mut self, now: Instant) -> Option<u64> {
        match self.last {
            Some(last) if now.saturating_duration_since(last) < QUIET_EVERY => {
                self.since = self.since.saturating_add(1);
                None
            }
            _ => {
                self.last = Some(now);
                Some(std::mem::take(&mut self.since))
            }
        }
    }
}

/// The end of a line `Quiet` lets through: how many it held back before it.
pub(crate) fn quiet_more(n: u64) -> String {
    match n {
        0 => String::new(),
        n => format!(" ({} more since the last line)", n),
    }
}

/// The wait after a failure: 10 ms, then twice as long at each failure in a
/// row, up to 1 s; back to 10 ms once a connection is accepted.
pub(crate) struct Backoff(Duration);

const BACKOFF_FIRST: Duration = Duration::from_millis(10);
const BACKOFF_MOST: Duration = Duration::from_secs(1);

impl Backoff {
    pub(crate) fn new() -> Self {
        Backoff(BACKOFF_FIRST)
    }

    pub(crate) fn next(&mut self) -> Duration {
        let wait = self.0;
        self.0 = (self.0 * 2).min(BACKOFF_MOST);
        wait
    }

    pub(crate) fn reset(&mut self) {
        self.0 = BACKOFF_FIRST;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ip: &str) -> Option<SocketAddr> {
        Some(SocketAddr::new(ip.parse().unwrap(), 40000))
    }

    #[test]
    fn an_address_holds_at_most_its_share_and_gets_it_back() {
        let by = ByAddress::new(2);
        let a = by.take(at("10.0.0.1")).unwrap();
        let b = by.take(at("10.0.0.1")).unwrap();
        assert!(by.take(at("10.0.0.1")).is_none(), "a third from the same address");
        let other = by.take(at("10.0.0.2")).expect("another address has its own share");
        drop(a);
        let c = by.take(at("10.0.0.1")).expect("a slot given back is free again");
        drop((b, c, other));
        assert_eq!(by.counted(), 0, "an address with no connection is forgotten");
    }

    #[test]
    fn an_ipv6_client_counts_for_its_64_and_a_mapped_one_for_its_ipv4() {
        let by = ByAddress::new(1);
        let _a = by.take(at("2001:db8:1:2::1")).unwrap();
        assert!(by.take(at("2001:db8:1:2:ffff::9")).is_none(), "the same /64");
        assert!(by.take(at("2001:db8:1:3::1")).is_some(), "another /64");
        let _v4 = by.take(at("192.0.2.7")).unwrap();
        assert!(by.take(at("::ffff:192.0.2.7")).is_none(), "the same IPv4 client");
    }

    #[test]
    fn no_bound_and_no_address_count_nothing() {
        let by = ByAddress::new(0);
        let held: Vec<_> = (0..100).map(|_| by.take(at("10.0.0.1")).unwrap()).collect();
        assert_eq!(by.counted(), 0);
        drop(held);
        let by = ByAddress::new(1);
        let _a = by.take(None).unwrap();
        let _b = by.take(None).unwrap();
        assert_eq!(by.counted(), 0);
    }

    #[test]
    fn a_burst_gives_one_line_then_one_with_the_count() {
        let mut q = Quiet::new();
        let t0 = Instant::now();
        assert_eq!(q.due_at(t0), Some(0), "the first, at once");
        for i in 1..=500 {
            assert_eq!(q.due_at(t0 + Duration::from_millis(i)), None);
        }
        assert_eq!(q.due_at(t0 + QUIET_EVERY), Some(500), "the next line counts the others");
        assert_eq!(quiet_more(500), " (500 more since the last line)");
        assert_eq!(quiet_more(0), "");
    }

    #[test]
    fn the_wait_grows_while_failures_go_on_and_starts_again_after() {
        let mut b = Backoff::new();
        let waits: Vec<u128> = (0..9).map(|_| b.next().as_millis()).collect();
        assert_eq!(waits, [10, 20, 40, 80, 160, 320, 640, 1000, 1000]);
        b.reset();
        assert_eq!(b.next().as_millis(), 10);
    }
}
