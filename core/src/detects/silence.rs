//! What silence closes: the time a unit gives its engine, on the bus's clock
//! alone, and the alerts that raises.
//!
//! The engine closes an absence, or a window whose sources went quiet, once a
//! source has sent nothing for the grace (`VEJAS_IDLE_CLOSE_SECS`). It is told
//! how long that is: by each message, with the time the bus stored it, and
//! while nothing comes by the bus's clock, once the unit has read all that the
//! bus stored for it. So what silence closes depends on what the bus stored,
//! and when: neither on how fast the unit reads it, nor on how long the unit
//! or the bus was away.

use super::*;
use varpulis_engine::{DateTime, Utc};

/// When the bus stored a message, which is when it came: the same each time it
/// is read. One whose delivery does not say it came now.
pub(super) fn arrival(mark: MessageMark) -> DateTime<Utc> {
    mark.stored.map_or_else(Utc::now, DateTime::from_timestamp_nanos)
}

/// What a server of a cluster answers counts once it is this old
/// ([`Quiet::all_read_by`]). A server that stood still can make the stream
/// elect a leader as it goes on, and catches up once there is one: 0.4 to
/// 0.9 s after it went on, measured on three servers (NATS 2.10.24).
const CAUGHT_UP: Duration = Duration::from_secs(5);

/// How often a unit that has nothing to read asks the bus whether that is so,
/// and what time it is: a quarter of the grace, between half a second and five.
fn ask_every(grace: Duration) -> Duration {
    (grace / 4).clamp(Duration::from_millis(500), Duration::from_secs(5))
}

/// The bus's clock as it described a consumer. None from a server that gives
/// no time, before NATS 2.10.
fn bus_clock(consumer: &Value) -> Option<DateTime<Utc>> {
    consumer["ts"].as_str().and_then(vejas_connector::envelope::rfc3339_nanos).map(DateTime::from_timestamp_nanos)
}

/// The server that described a consumer is one of a cluster, which it then
/// names, whatever copies the consumer has.
fn in_a_cluster(consumer: &Value) -> bool {
    consumer["cluster"]["name"].as_str().is_some_and(|name| !name.is_empty())
}

/// What a unit keeps of the silence since the last message it took.
pub(super) struct Quiet {
    /// How many of the alerts it raised had each hash: the number in their ids
    /// goes on from one tick to the next (`AlertIds::after`).
    alike: std::collections::HashMap<u64, usize>,
    /// When the unit last asked the bus.
    asked: Instant,
    /// The answers of a cluster that nothing more is left to read, when each
    /// came and the bus's time in it: the latest that is as old as
    /// [`CAUGHT_UP`], then those after it.
    all_read: std::collections::VecDeque<(Instant, DateTime<Utc>)>,
    /// It said that the bus gives no time.
    no_clock: bool,
}

impl Quiet {
    pub(super) fn new() -> Self {
        Quiet { alike: Default::default(), asked: Instant::now(), all_read: Default::default(), no_clock: false }
    }

    /// The bus says at `at`, in an answer that came at `came`, that nothing
    /// more is left to read: up to when that holds. A server of a cluster that
    /// stood still says so before it has caught up with what the others stored
    /// meanwhile, and [`CAUGHT_UP`] later says that something is left: there,
    /// an answer stands for the time of the latest one that is as old.
    fn all_read_by(&mut self, at: DateTime<Utc>, came: Instant, in_a_cluster: bool) -> Option<DateTime<Utc>> {
        if !in_a_cluster {
            return Some(at);
        }
        self.all_read.push_back((came, at));
        let is_old = |said: &(Instant, DateTime<Utc>)| came.duration_since(said.0) >= CAUGHT_UP;
        while self.all_read.get(1).is_some_and(is_old) {
            self.all_read.pop_front();
        }
        self.all_read.front().filter(|said| is_old(said)).map(|said| said.1)
    }

    /// A message was taken: the silence after it is another one.
    pub(super) fn ends(&mut self) {
        self.alike.clear();
    }

    /// Give `hold` the ids of what silence raises now after `last`, the last
    /// message fed: their numbers go on from the last time.
    fn named<R>(&mut self, stream: &str, last: MessageMark, unit: &str, hold: impl FnOnce(&mut AlertIds) -> R) -> R {
        let mut ids = AlertIds::after(stream, last.seq, last.stored, unit, std::mem::take(&mut self.alike));
        let held = hold(&mut ids);
        self.alike = ids.alike;
        held
    }
}

impl Books {
    /// Tell the engine of a unit with state that nothing more came by `now`,
    /// and hold in the batch the alerts that this raises, under ids that name
    /// the last message it was fed. None when it raises none.
    pub(super) fn silence_until(
        &mut self,
        now: DateTime<Utc>,
        unit: &Attempt,
        program: &mut varpulis_engine::Program,
        outbox: &mut bus::Batch,
    ) -> Result<Option<Unprompted>, String> {
        let Attempt { handle, stream, consumes, stateful, .. } = *unit;
        if !stateful || unit.settings.idle_grace.is_none() {
            return Ok(None);
        }
        let name = &handle.spec.name;
        self.stand = self.stand.told_by(now.timestamp_nanos_opt());
        let emits = program.tick_at(now).unwrap_or_else(|e| {
            eprintln!("[vejas] {name}: tick: {e}");
            Vec::new()
        });
        if emits.is_empty() {
            return Ok(None);
        }
        // A program of timers alone takes no message to name them after.
        let raised = if consumes && emit_ids_on() {
            self.quiet.named(stream, self.stand.fed, unit.place, |ids| Unprompted::hold(outbox, unit, &emits, Some(ids), false))
        } else {
            Unprompted::hold(outbox, unit, &emits, None, false)
        };
        raised.map(Some)
    }

    /// Nothing came: close what the bus's clock has closed on quiet sources,
    /// once the unit has read all that the bus stored for it. Until the bus
    /// says so, nobody knows that a source is silent: its messages may be
    /// stored, and not read yet. A program of timers alone reads nothing, and
    /// goes by the machine's clock as they do.
    ///
    /// The alerts stand for no message, so there is nothing to ack; a start
    /// from before them raises them again, under the same ids.
    pub(super) fn nothing_came(
        &mut self,
        unit: &Attempt,
        begun: &Begun,
        program: &mut varpulis_engine::Program,
        outbox: &mut bus::Batch,
    ) -> Result<(), String> {
        let Some(grace) = unit.settings.idle_grace.filter(|_| unit.stateful) else { return Ok(()) };
        if self.quiet.asked.elapsed() < ask_every(grace) {
            return Ok(());
        }
        // Before the question: what is stored after it can be missing from the
        // answer.
        let mut now = Utc::now();
        let consumer = if unit.consumes { self.all_is_read(unit, begun) } else { None };
        // After the answer: one that never comes is waited for 10 s.
        self.quiet.asked = Instant::now();
        if unit.consumes {
            let Some(consumer) = consumer else { return Ok(()) };
            let at = bus_clock(&consumer).unwrap_or_else(|| {
                if !std::mem::replace(&mut self.quiet.no_clock, true) {
                    eprintln!(
                        "[vejas] {}: the bus gives no time with what it says of its consumer (NATS before 2.10): what \
                         silence closes goes by this machine's clock",
                        unit.handle.spec.name
                    );
                }
                now
            });
            let Some(by) = self.quiet.all_read_by(at, self.quiet.asked, in_a_cluster(&consumer)) else { return Ok(()) };
            now = by;
        }
        if let Some(raised) = self.silence_until(now, unit, program, outbox)? {
            raised.publish(outbox, unit)?;
            self.moved = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quiet_unit_asks_the_bus_each_quarter_of_the_grace() {
        let every: Vec<u128> =
            [1, 2, 4, 8, 20, 60, 86_400].iter().map(|&secs| ask_every(Duration::from_secs(secs)).as_millis()).collect();
        assert_eq!(every, [500, 500, 1000, 2000, 5000, 5000, 5000], "between half a second and five");
    }

    #[test]
    fn a_message_came_when_the_bus_stored_it() {
        let stored = 1_793_984_542_123_456_789;
        assert_eq!(arrival(MessageMark { seq: 7, stored: Some(stored) }).timestamp_nanos_opt(), Some(stored));
        let before = Utc::now();
        assert!(arrival(MessageMark { seq: 7, stored: None }) >= before, "a delivery that says no time came now");
    }

    #[test]
    fn what_silence_raises_is_numbered_from_one_message_to_the_next() {
        let (alert, other) = (br#"{"order":"o1"}"#.as_slice(), br#"{"order":"o2"}"#.as_slice());
        let id = |quiet: &mut Quiet, stand: &Stand, payload: &[u8]| {
            quiet.named("VEJAS", stand.fed, "detect:x", |ids| ids.next("vx.unpaid", payload)).0
        };
        let stand = Stand::at(0, 41, Some(1_793_984_542_000_000_000));
        // as it runs: two alerts alike in every byte, raised by two ticks
        let mut live = Quiet::new();
        let first = id(&mut live, &stand, alert);
        assert!(first.starts_with("VEJAS:41:t:0:detect:x:"), "{first}");
        let second = id(&mut live, &stand, alert);
        assert!(second.starts_with("VEJAS:41:t:1:detect:x:"), "both are kept: {second}");
        assert!(id(&mut live, &stand, other).starts_with("VEJAS:41:t:0:"), "another alert has a number of its own");
        // read again: one tick raises both, before the message that follows
        let again = Quiet::new().named("VEJAS", stand.fed, "detect:x", |ids| [ids.next("vx.unpaid", alert).0, ids.next("vx.unpaid", alert).0]);
        assert_eq!(again, [first.clone(), second], "the same ids");
        // past a dead letter that the engine never took, and past what the
        // stream let go: the same silence, and so the same id, from a snapshot
        // taken there too
        let mut past = stand;
        past.pass(MessageMark { seq: 42, stored: Some(1_793_984_542_500_000_000) });
        let there = Stand::at(0, past.seq, past.stored).with_fed(past.fed_before());
        for stand in [past, there, stand.moved_to(60, None)] {
            assert_eq!(id(&mut Quiet::new(), &stand, alert), first, "{stand:?}");
        }
        // the next message starts another silence
        live.ends();
        let next = Stand::at(0, 42, Some(1_793_984_543_000_000_000));
        let after = id(&mut live, &next, alert);
        assert!(after.starts_with("VEJAS:42:t:0:detect:x:"), "{after}");
        // a message raises under its own name, silence after it under another
        let by_message = AlertIds::at("VEJAS", 41, stand.stored, "detect:x").next("vx.unpaid", alert).0;
        assert_ne!(by_message, first);
        // a server back without its last writes gives 41 to another message
        let other_41 = Stand::at(1, 41, Some(1_793_984_999_000_000_000));
        assert_ne!(id(&mut Quiet::new(), &other_41, alert), first, "whose alerts are no copies");
    }

    #[test]
    fn the_bus_says_its_time_with_what_it_says_of_a_consumer() {
        let told = bus_clock(&json!({ "num_pending": 0, "ts": "2026-12-24T15:04:05.123456789Z" }));
        assert_eq!(told.map(|at| at.to_rfc3339()).as_deref(), Some("2026-12-24T15:04:05.123456789+00:00"));
        assert_eq!(bus_clock(&json!({ "num_pending": 0 })), None, "a server before 2.10");
        assert_eq!(bus_clock(&json!({ "ts": "yesterday" })), None);
    }

    #[test]
    fn in_a_cluster_an_answer_stands_for_the_time_of_one_that_is_old_enough() {
        // the bus's clock and the unit's go at the same pace, from other hours
        let started = Instant::now();
        let at = |ms: i64| DateTime::from_timestamp_nanos(ms * 1_000_000);
        let told = |quiet: &mut Quiet, ms: i64, in_a_cluster: bool| {
            quiet.all_read_by(at(ms), started + Duration::from_millis(ms as u64), in_a_cluster)
        };
        let mut alone = Quiet::new();
        assert_eq!([500, 1000, 9000].map(|ms| told(&mut alone, ms, false)), [500, 1000, 9000].map(|ms| Some(at(ms))));
        // asked every half second, under a short grace: nothing for 5 s, then
        // the time of the answer that is 5 s old
        let mut short = Quiet::new();
        for ms in (500..5500).step_by(500) {
            assert_eq!(told(&mut short, ms, true), None, "{ms} ms");
        }
        assert_eq!([5500, 6000, 6400].map(|ms| told(&mut short, ms, true)), [Some(at(500)), Some(at(1000)), Some(at(1000))]);
        // a message in between, or an answer that something is left, takes
        // nothing back: what was stored by then is read once the next one comes
        short.ends();
        assert_eq!(told(&mut short, 60_000, true), Some(at(6400)));
        assert_eq!(short.all_read.len(), 2, "the one that counts, and the one after it");
        // asked every 5 s, under a grace of 20 s or more: the one before
        let mut long = Quiet::new();
        assert_eq!([0, 5000, 10_200].map(|ms| told(&mut long, ms, true)), [None, Some(at(0)), Some(at(5000))]);
    }

    /// What nats-server 2.10.24 answers, alone, then in a cluster for a
    /// consumer with one copy and with three.
    #[test]
    fn a_server_of_a_cluster_names_it() {
        assert!(!in_a_cluster(&json!({ "num_pending": 0 })));
        assert!(!in_a_cluster(&json!({ "cluster": { "leader": "n0" } })), "a server alone that says who it is");
        assert!(!in_a_cluster(&json!({ "cluster": { "name": "", "leader": "n0" } })));
        assert!(in_a_cluster(&json!({ "cluster": { "name": "c", "leader": "n0" } })));
        assert!(in_a_cluster(&json!({ "cluster": { "name": "c", "leader": "n0", "replicas": [{ "name": "n1", "current": true }] } })));
    }
}
