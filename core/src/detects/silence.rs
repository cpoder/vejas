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

/// What a unit keeps of the silence since the last message it took.
pub(super) struct Quiet {
    /// How many of the alerts it raised had each hash: the number in their ids
    /// goes on from one tick to the next (`AlertIds::after`).
    alike: std::collections::HashMap<u64, usize>,
    /// When the unit last asked the bus.
    asked: Instant,
    /// It said that the bus gives no time.
    no_clock: bool,
}

impl Quiet {
    pub(super) fn new() -> Self {
        Quiet { alike: Default::default(), asked: Instant::now(), no_clock: false }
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
        let emits = program.tick_at(now).unwrap_or_else(|e| {
            eprintln!("[vejas] {name}: tick: {e}");
            Vec::new()
        });
        if emits.is_empty() {
            return Ok(None);
        }
        // A program of timers alone takes no message to name them after.
        let raised = if consumes && emit_ids_on() {
            self.quiet.named(stream, self.stand.fed, name, |ids| Unprompted::hold(outbox, unit, &emits, Some(ids), false))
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
        let consumer = if unit.consumes { self.all_is_read(unit, begun) } else { None };
        // After the answer: one that never comes is waited for 10 s.
        self.quiet.asked = Instant::now();
        let now = match unit.consumes {
            true => {
                let Some(consumer) = consumer else { return Ok(()) };
                bus_clock(&consumer).unwrap_or_else(|| {
                    if !std::mem::replace(&mut self.quiet.no_clock, true) {
                        eprintln!(
                            "[vejas] {}: the bus gives no time with what it says of its consumer (NATS before 2.10): what \
                             silence closes goes by this machine's clock",
                            unit.handle.spec.name
                        );
                    }
                    Utc::now()
                })
            }
            false => Utc::now(),
        };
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
}
