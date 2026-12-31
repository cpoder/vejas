//! How many parts of objects a connection has on their way at once, read or
//! written: one window for all of them, however many rules snapshot or restore
//! together ([`crate::bus::Objects`]).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit};

use crate::bus::in_flight;

/// The places of a window. A part takes one before it is asked for or sent,
/// and gives it back once it came or was answered; a place that is dropped
/// comes back too. Who waits for one is served in turn.
pub(crate) struct Window {
    places: Semaphore,
    state: Mutex<State>,
    /// The buckets whose objects the NATS client reads: the bus did not give
    /// their parts one request at a time.
    pub(crate) plain: Mutex<HashMap<String, u32>>,
}

struct State {
    /// How many parts may be on their way.
    most: usize,
    /// How many places there are, taken or not: more than `most` until
    /// enough of them came back.
    places: usize,
    /// The quickest whole part of this connection, the `epoch`th of the client.
    quickest: Duration,
    epoch: u64,
}

pub(crate) struct Place<'a> {
    window: &'a Window,
    permit: SemaphorePermit<'a>,
}

impl Default for Window {
    fn default() -> Window {
        let state = State { most: 1, places: 1, quickest: Duration::MAX, epoch: 0 };
        Window { places: Semaphore::new(1), state: Mutex::new(state), plain: Mutex::default() }
    }
}

impl Window {
    pub(crate) async fn place(&self) -> Place<'_> {
        let permit = self.places.acquire().await.expect("the places are never closed");
        Place { window: self, permit }
    }

    /// A place if one is free and nobody waits for it: what a holder of places
    /// takes, so that it never waits while others wait for one of its own.
    pub(crate) fn try_place(&self) -> Option<Place<'_>> {
        let permit = self.places.try_acquire().ok()?;
        Some(Place { window: self, permit })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Place<'_> {
    /// Give the place of a part back, with the time the part `took`, on the
    /// `epoch`th connection of the client: another one is another road, and
    /// what was quick on the last says nothing of it. A part that is not
    /// `whole` is quick on any link, so it counts only when it held nothing up.
    pub(crate) fn back(self, took: Duration, whole: bool, epoch: u64) {
        let mut state = self.window.state();
        if state.epoch != epoch {
            (state.epoch, state.quickest) = (epoch, Duration::MAX);
        }
        if whole || took <= Duration::from_millis(100) {
            if whole {
                state.quickest = state.quickest.min(took);
            }
            state.most = in_flight(state.most, took, state.quickest);
        }
        if state.places > state.most {
            self.permit.forget();
            state.places -= 1;
        } else {
            drop(self.permit);
        }
        if state.places < state.most {
            self.window.places.add_permits(state.most - state.places);
            state.places = state.most;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PART: usize = 128 * 1024;

    /// A number below `below`, the same ones at each run.
    fn draw(seed: &mut u64, below: usize) -> usize {
        *seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (*seed >> 33) as usize % below
    }

    /// `users` objects of `parts` parts each over one link of `rate` bytes a
    /// second and a round trip of `round`, which their parts cross one after
    /// the other: the most that were on their way after the first 100 were in.
    fn over_a_link(window: &Window, users: usize, parts: usize, rate: u64, round: Duration) -> usize {
        let crossing = Duration::from_secs_f64(PART as f64 / rate as f64);
        let (mut now, mut free) = (Duration::ZERO, Duration::ZERO);
        let mut left = vec![parts; users];
        let mut on_their_way = std::collections::VecDeque::new();
        let (mut next, mut answered, mut most) = (0, 0, 0);
        loop {
            // one place each in turn, for who has a part left to send
            while let Some(user) = (0..users).map(|i| (next + i) % users).find(|&user| left[user] > 0) {
                let Some(place) = window.try_place() else { break };
                (left[user], next) = (left[user] - 1, user + 1);
                free = free.max(now) + crossing;
                on_their_way.push_back((now, free + round, place));
            }
            if answered > 100 {
                most = most.max(on_their_way.len());
            }
            let Some((sent, answer, place)) = on_their_way.pop_front() else {
                assert!(left.iter().all(|&left| left == 0), "none on its way, and parts left: {left:?}");
                return most;
            };
            now = now.max(answer);
            place.back(now - sent, true, 1);
            answered += 1;
        }
    }

    #[test]
    fn one_window_for_all_that_read_and_write_follows_the_link() {
        for users in [1, 5, 50] {
            // 200 kB/s carries two parts and a bit in 1.5 s
            let thin = over_a_link(&Window::default(), users, 600 / users, 200_000, Duration::from_millis(30));
            assert!((1..=3).contains(&thin), "{users}: {thin}");
            let near = over_a_link(&Window::default(), users, 600 / users, 100_000_000, Duration::from_millis(100));
            assert_eq!(near, 16, "{users}");
        }
    }

    #[test]
    fn a_place_that_is_dropped_comes_back() {
        let mut seed = 7;
        let window = Window::default();
        let mut held = Vec::new();
        for _ in 0..20_000 {
            match draw(&mut seed, 4) {
                0 | 1 => held.extend(window.try_place()),
                2 if !held.is_empty() => drop(held.swap_remove(draw(&mut seed, held.len()))),
                3 if !held.is_empty() => {
                    let took = Duration::from_millis(draw(&mut seed, 3_000) as u64);
                    held.swap_remove(draw(&mut seed, held.len())).back(took, draw(&mut seed, 4) > 0, 1 + draw(&mut seed, 2) as u64);
                }
                _ => {}
            }
            let state = window.state();
            assert!(state.most >= 1 && state.places >= state.most);
            assert_eq!(window.places.available_permits() + held.len(), state.places);
        }
        drop(held);
        assert!(window.try_place().is_some());
    }
}
