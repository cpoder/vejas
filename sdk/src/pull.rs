//! Pull rounds: how long a consumer waits and fetches, and subject matching for
//! pull consumers over several subjects.

use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use crate::bus;

/// Consumer ack-wait (redelivery latency): a message not acked within this window
/// redelivers (at-least-once, ADR-0002). `VEJAS_ACK_WAIT_SECS` tunes it; unset (or
/// ≤0) keeps `Duration::ZERO`, which JetStream reads as its 30s default — the
/// historical behaviour. Lower it to make transient failures retry sooner (and to
/// let the transport tests exercise redelivery + the poison→DLQ cap at CI speed).
/// A positive value is floored at 1s: JetStream rejects a sub-second ack-wait
/// (the consumer would silently fail to create), so we never pass one through.
pub fn ack_wait() -> Duration {
    std::env::var("VEJAS_ACK_WAIT_SECS")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|&s| s > 0.0)
        .map(|s| Duration::from_secs_f64(s.max(1.0)))
        .unwrap_or_default()
}

/// A message as a loop tells one from another: its stream sequence, and when
/// the stream stored it, as its delivery says. A stream deleted and made
/// again under the same name gives its sequences to other messages, stored at
/// other times (ADR-0015, Amendment E).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageMark {
    pub seq: u64,
    pub stored: Option<i64>,
}

impl MessageMark {
    pub fn of(msg: &bus::Message) -> Self {
        MessageMark::in_delivery(msg.delivery().as_ref())
    }

    pub fn in_delivery(delivery: Option<&bus::Delivery>) -> Self {
        delivery.map_or_else(MessageMark::default, |d| MessageMark { seq: d.stream_seq, stored: d.stored })
    }
}

/// The messages a flow's or a sink's loop settled last, acked after a run, a
/// delivery or a dead letter, by stream sequence and the time the stream
/// stored them ([`MessageMark`]). A message whose `ack_wait` ran out before
/// its ack was taken is delivered again although it is done; the loop acks
/// that copy instead of working on it a second time. The copy comes in the
/// next round or the one after: the last [`Settled::KEPT`] are remembered.
///
/// The stored time tells those copies from the messages of a stream deleted
/// and made again under the same name, with the unit's durable, which take
/// the same sequences. The attempt hears of the deletion only from a pull
/// that waits as the consumer goes, and a unit whose work takes long has none
/// waiting then: it reads the new stream in the same attempt.
#[derive(Default)]
pub struct Settled {
    marks: HashSet<MessageMark>,
    order: VecDeque<MessageMark>,
}

impl Settled {
    pub const KEPT: usize = 4 * bus::PULL_BATCH;

    pub fn add(&mut self, msg: &bus::Message) {
        if msg.delivery().is_some() {
            self.keep(MessageMark::of(msg));
        }
    }

    pub fn keep(&mut self, mark: MessageMark) {
        if self.marks.insert(mark) {
            self.order.push_back(mark);
        }
        if self.order.len() > Self::KEPT {
            if let Some(oldest) = self.order.pop_front() {
                self.marks.remove(&oldest);
            }
        }
    }

    pub fn holds(&self, mark: MessageMark) -> bool {
        self.marks.contains(&mark)
    }
}

/// One whole pull round, collected: for one-off scans (replay hydration, the
/// audit list, the shadow watch). A hot loop iterates `Puller::round` instead,
/// so that it works on messages as they arrive.
pub fn fetch_round(sub: &bus::Puller) -> Result<Vec<bus::Message>, String> {
    Ok(sub.round()?.collect())
}

/// Hydrate up to `n` recent REAL events for `subject` from the persisted stream,
/// for shadow-replay (ADR-0018). Read-only: an **ephemeral** pull consumer (no
/// durable name → a server-assigned name, wholly separate from the flow's own
/// durable) reads history and is never acked — so the live flow's delivery state
/// is untouched and the bus is not consumed. Returns (subject, event) newest
/// last, at most `n`.
///
/// They are found however many messages of other subjects came after them:
/// the server says how many of `subject` there are from a start ([`Back`]),
/// and those are read.
pub fn hydrate_recent(
    js: &bus::JetStream,
    stream: &str,
    subject: &str,
    n: usize,
) -> Result<Vec<(u64, String, serde_json::Value)>, String> {
    hydrate_recent_with(js, stream, subject, n, |data, _| serde_json::from_slice(data).ok())
}

/// [`hydrate_recent`], each message read by `read`, from its payload and what
/// it carried beside it (ADR-0042): one it gives nothing for is left out, as a
/// message that is not JSON is there.
pub fn hydrate_recent_with<T>(
    js: &bus::JetStream,
    stream: &str,
    subject: &str,
    n: usize,
    read: impl Fn(&[u8], &crate::envelope::Envelope) -> Option<T>,
) -> Result<Vec<(u64, String, T)>, String> {
    let n = n.clamp(1, 5000);
    // a stream that is not there holds nothing; a bus that does not answer is
    // an error, not nothing
    let Some(state) = js.stream_state_if_any(stream)? else { return Ok(Vec::new()) };
    if state.last_seq == 0 {
        return Ok(Vec::new()); // empty stream: nothing persisted yet
    }
    let mut back = Back::new(n as u64, state.first_seq, state.last_seq);
    let mut start = back.start();
    let sub = loop {
        // A cursor that takes no acks: the consumer is ephemeral and discarded,
        // so nothing redelivers to the flow and nothing is consumed off the stream.
        let cfg = bus::EphemeralConfig {
            filter: subject,
            start_seq: Some(start),
            // auto-reap the ephemeral consumer shortly after we stop pulling
            inactive_threshold: Duration::from_secs(30),
        };
        let sub = js.pull_ephemeral(stream, &cfg)?;
        match back.next(start, sub.pending()) {
            Some(other) => start = other,
            None => break sub,
        }
    };
    let mut ring: std::collections::VecDeque<(u64, String, T)> = std::collections::VecDeque::with_capacity(n);
    let mut left = sub.pending();
    while left > 0 {
        let mut got = 0;
        for m in sub.round_of(left.min(bus::PULL_BATCH as u64) as usize)? {
            got += 1;
            // a dead letter's replay: a copy of an event the stream holds already
            if m.replay_for().is_some() {
                continue;
            }
            if let Some(v) = read(&m.data, &m.envelope()) {
                // the stream sequence is the intrinsic join key for time-travel /
                // canary diffs (ADR-0021) — no per-flow key to invent.
                let seq = m.delivery().map(|i| i.stream_seq).unwrap_or(0);
                ring.push_back((seq, m.subject.clone(), v));
                while ring.len() > n {
                    ring.pop_front();
                }
            }
        }
        if got == 0 {
            break; // the stream no longer holds what it counted
        }
        left = left.saturating_sub(got);
    }
    Ok(ring.into_iter().collect())
}

/// The messages of `subject` at the sequences `seqs`, which are in the order
/// of the stream, given to `read` one by one until it answers false or fails:
/// a few at a time are held, however many there are. One the stream no longer
/// holds is not given.
pub fn read_each(
    js: &bus::JetStream,
    stream: &str,
    subject: &str,
    seqs: &[u64],
    mut read: impl FnMut(u64, String, &[u8], crate::envelope::Envelope) -> Result<bool, String>,
) -> Result<(), String> {
    let (Some(&first), Some(&last)) = (seqs.first(), seqs.last()) else { return Ok(()) };
    let cfg = bus::EphemeralConfig {
        filter: subject,
        start_seq: Some(first),
        inactive_threshold: Duration::from_secs(300),
    };
    let sub = js.pull_ephemeral(stream, &cfg)?;
    let mut left = sub.pending();
    while left > 0 {
        let mut got = 0;
        for m in sub.round_of(left.min(8) as usize)? {
            got += 1;
            let seq = m.delivery().map(|i| i.stream_seq).unwrap_or(0);
            if seq > last {
                return Ok(());
            }
            if seqs.binary_search(&seq).is_ok() && !read(seq, m.subject.clone(), &m.data, m.envelope())? {
                return Ok(());
            }
        }
        if got == 0 {
            break;
        }
        left = left.saturating_sub(got);
    }
    Ok(())
}

/// The search for the sequence from which the last `n` messages of a filter
/// are read. It starts a short way before the stream's end, goes back eight
/// times as far while fewer than `n` are counted from there, then halves the
/// way while more than `4 n` are, so that what is read stays small.
struct Back {
    n: u64,
    first: u64,
    last: u64,
    /// The nearest start tried that had too few, and that had too many.
    short: Option<u64>,
    long: Option<u64>,
    halved: u8,
}

impl Back {
    const HALVINGS: u8 = 20;

    fn new(n: u64, first: u64, last: u64) -> Self {
        Back { n, first: first.max(1), last, short: None, long: None, halved: 0 }
    }

    fn start(&self) -> u64 {
        self.last.saturating_sub((self.n * 8).max(256)).max(self.first)
    }

    /// The start to count from after `start`, where `count` messages were;
    /// None to read from `start`.
    fn next(&mut self, start: u64, count: u64) -> Option<u64> {
        if count < self.n {
            if start <= self.first {
                return None;
            }
            self.short = Some(start);
            match self.long {
                None => Some(self.last.saturating_sub((self.last - start).max(1).saturating_mul(8)).max(self.first)),
                // back to the one with too many when nothing is between
                Some(long) => self.halfway(long, start).or((long != start).then_some(long)),
            }
        } else {
            let short = self.short.filter(|_| count > 4 * self.n)?;
            self.long = Some(start);
            self.halfway(start, short)
        }
    }

    fn halfway(&mut self, long: u64, short: u64) -> Option<u64> {
        (self.halved < Self::HALVINGS && short.saturating_sub(long) > 1).then(|| {
            self.halved += 1;
            long + (short - long) / 2
        })
    }
}

/// NATS subject matching: `*` stands for one token, `>` for the rest (at least one).
pub fn subject_matches(pattern: &str, subject: &str) -> bool {
    // most often the very subject a unit reads: one comparison
    if pattern == subject {
        return true;
    }
    let mut p = pattern.split('.');
    let mut s = subject.split('.');
    loop {
        match (p.next(), s.next()) {
            (None, None) => return true,
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// Verifies a confirmed publish keeps the at-least-once contract: messages
    /// actually persist, and a subject with no stream errors (never a false Ok).
    /// Needs a live NATS on 127.0.0.1:4222; excluded from CI. Run:
    /// `cargo test confirmed_publish -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn confirmed_publish_persists_or_errors() {
        let url = std::env::var("NATS_URL").unwrap_or_else(|_| "127.0.0.1:4222".into());
        let js = bus::connect(&url).expect("connect").jetstream();
        let pid = std::process::id();
        let stream = format!("PBFAST_{pid}");
        let subject = format!("pbfast.{pid}.in");
        let _ = js.delete_stream(&stream);
        js.add_stream(&bus::StreamConfig {
            name: stream.clone(),
            subjects: vec![format!("pbfast.{pid}.>")],
            ..Default::default()
        })
        .expect("add_stream");

        const N: usize = 400;
        let t = Instant::now();
        for _ in 0..N {
            js.publish(&subject, b"x").expect("js.publish");
        }
        eprintln!("[pbfast] js.publish={:.0}/s", N as f64 / t.elapsed().as_secs_f64());

        // durability: all N messages actually landed on the stream
        let msgs = js.stream_state(&stream).expect("info").messages;
        assert!(msgs >= N as u64, "every confirmed publish persisted (have {msgs})");

        // no-responders guard: a subject with no stream must ERROR, not false-Ok
        let orphan = format!("orphan.{pid}.no.stream");
        let r = js.publish(&orphan, b"x");
        assert!(r.is_err(), "publish to a stream-less subject must error, got {r:?}");

        let _ = js.delete_stream(&stream);
    }

    /// Latency probe for `fetch_round` — the shared pull loop every sink/flow runs.
    /// Measures (A) idle empty-round wall time and (B) publish→receipt latency when
    /// a message lands mid-idle. Needs a live NATS on 127.0.0.1:4222; excluded from
    /// CI. Run: `cargo test fetch_round_latency_probe -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn fetch_round_latency_probe() {
        let url = std::env::var("NATS_URL").unwrap_or_else(|_| "127.0.0.1:4222".into());
        let nc = bus::connect(&url).expect("connect nats");
        let js = nc.jetstream();
        let pid = std::process::id();
        let stream = format!("PROBE_{pid}");
        let subject = format!("probe.{pid}.in");
        let _ = js.delete_stream(&stream);
        js.add_stream(&bus::StreamConfig {
            name: stream.clone(),
            subjects: vec![format!("probe.{pid}.>")],
            ..Default::default()
        })
        .expect("add_stream");
        let durable = format!("probe_dur_{pid}");
        let filter = [subject.clone()];
        js.create_pull_consumer(&stream, &durable, &filter, Duration::ZERO, None).expect("consumer");
        let sub = js.pull_durable(&stream, &durable, Some(&subject)).expect("pull_subscribe");

        // (A) idle: how long does an empty round block?
        let mut empties = Vec::new();
        for _ in 0..5 {
            let t = Instant::now();
            let msgs = fetch_round(&sub).expect("fetch");
            assert!(msgs.is_empty(), "probe subject should be idle");
            empties.push(t.elapsed().as_millis());
        }
        eprintln!("[probe] empty-round ms: {empties:?}");

        // (B) publish->receipt: a message lands at a SWEPT offset into an idle
        // stretch (20..~300ms) so samples hit every phase of the poll cycle.
        // Detection latency = receipt - the publish offset.
        let mut lat = Vec::new();
        for i in 0..30u32 {
            let delay_ms = 20 + (i as u64 * 23) % 280; // sweep across the ~252ms cycle
            let (ncp, subj, payload) = (nc.clone(), subject.clone(), format!("m{i}"));
            let t0 = Instant::now();
            let pubber = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(delay_ms));
                ncp.publish(&subj, payload).expect("publish");
            });
            let detected = loop {
                let msgs = fetch_round(&sub).expect("fetch");
                if !msgs.is_empty() {
                    for m in &msgs {
                        let _ = m.ack();
                    }
                    break t0.elapsed().as_millis() as i64 - delay_ms as i64;
                }
            };
            pubber.join().unwrap();
            lat.push(detected.max(0));
        }
        lat.sort_unstable();
        eprintln!(
            "[probe] publish->receipt detection ms: min={} p50={} p90={} max={} all={:?}",
            lat[0],
            lat[lat.len() / 2],
            lat[(lat.len() * 9) / 10],
            lat[lat.len() - 1],
            lat
        );
        let _ = js.delete_stream(&stream);
    }

    /// Where the search ends over a stream that holds the filter's messages
    /// at `at`, and how many starts it counted from.
    fn read_from(n: u64, first: u64, last: u64, at: &dyn Fn(u64) -> bool) -> (u64, u64, usize) {
        let mut back = Back::new(n, first, last);
        let mut start = back.start();
        for tried in 1..100 {
            let count = (start..=last).filter(|seq| at(*seq)).count() as u64;
            match back.next(start, count) {
                Some(other) => start = other,
                None => return (start, count, tried),
            }
        }
        panic!("the search does not end");
    }

    #[test]
    fn the_start_of_the_last_messages_of_a_filter() {
        // all of them near the end: the first start
        assert_eq!(read_from(5, 1, 10_000, &|_| true), (9_744, 257, 1));
        // three at the start, behind 20,000 of another: back to the first
        assert_eq!(read_from(500, 1, 20_003, &|seq| seq <= 3), (1, 3, 2));
        // none at all
        assert_eq!(read_from(5, 1, 100_000, &|_| false).1, 0);
        // far behind, and many: halved until no more than 4 n are read
        let (start, count, tried) = read_from(5, 1, 100_000, &|seq| seq <= 3_000);
        assert!((5..=20).contains(&count) && start > 2_900 && tried < 25, "{start} {count} {tried}");
        // the whole of them in a few sequences: one with too many, one with none
        let (_, count, _) = read_from(5, 1, 100_000, &|seq| (3_000..3_100).contains(&seq));
        assert!((5..=20).contains(&count), "{count}");
        // what the stream dropped is not looked for
        assert_eq!(read_from(5, 90_000, 100_000, &|seq| seq == 90_001), (90_000, 1, 3));
    }

    /// Needs `nats-server`.
    #[test]
    #[ignore]
    fn the_last_records_are_found_behind_any_number_of_others() {
        let server = bus::live::Server::start();
        let js = bus::connect(&server.url()).expect("connect").jetstream();
        js.add_stream(&bus::StreamConfig {
            name: "BEHIND".into(),
            subjects: vec!["behind.>".into()],
            ..Default::default()
        })
        .expect("add_stream");
        let publish = |subject: &str, value: u32| js.publish(subject, value.to_string().as_bytes()).expect("publish");
        for value in 0..3 {
            publish("behind.few", value);
        }
        for value in 0..300 {
            publish("behind.many", value);
        }
        for value in 0..20_000 {
            publish("behind.other", value);
        }
        let values = |subject: &str, n: usize| {
            let t = Instant::now();
            let got = hydrate_recent(&js, "BEHIND", subject, n).expect("hydrate");
            assert!(t.elapsed() < Duration::from_secs(1), "{subject}: {:?}", t.elapsed());
            got.into_iter().map(|(_, _, value)| value.as_u64().unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(values("behind.few", 500), [0, 1, 2]);
        assert_eq!(values("behind.many", 5), [295, 296, 297, 298, 299]);
        assert!(values("behind.none", 5).is_empty());
    }

    #[test]
    fn literal_and_wildcards() {
        assert!(subject_matches("vx.sysmon.net", "vx.sysmon.net"));
        assert!(!subject_matches("vx.sysmon.net", "vx.sysmon.proc"));
        assert!(subject_matches("vx.sysmon.*", "vx.sysmon.net"));
        assert!(!subject_matches("vx.sysmon.*", "vx.sysmon.net.extra"));
        assert!(subject_matches("vx.>", "vx.sysmon.net"));
        assert!(!subject_matches("vx.>", "vx"));
        assert!(!subject_matches("vx.sysmon", "vx.sysmon.net"));
        assert!(!subject_matches("vx.sysmon.net", "vx.sysmon"));
    }
}
