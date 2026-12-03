//! The blocking half of a fetch (ADR-0044, point 3): its batches decoded,
//! its records published in chunks, what the stream answered settled, one
//! hop per record. It runs in `spawn_blocking`, under a permit of the
//! decodes semaphore: the bus waits on a runtime of its own.

use bytes::Bytes;
use rskafka::client::error::{BatchRefusal, Error as KafkaError};
use rskafka::client::partition::RawFetch;
use vejas_connector::envelope::Envelope;
use vejas_connector::span::{now_nanos, Kind, Span};
use vejas_connector::{bus, dlq, trace, trace_preview, HopEvent, Host};

use super::mapping::{Mapped, Mapping};

/// A chunk is confirmed at this many records, or at `CHUNK_BYTES` of
/// payloads, keys and headers: what the bus client copies of a chunk while
/// it sends it, and what the chunk's records hold, stays within it.
pub(super) const CHUNK_RECORDS: usize = 1024;
pub(super) const CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Where the records of a fetch go: the bus, or a test's stand-in.
pub(super) trait Out {
    /// Hold one publish (`Batch::publish_with`). An error is a refusal for
    /// good: this record can never leave as it is.
    fn hold(&mut self, payload: Bytes, trace: &trace::Context, envelope: &Envelope) -> Result<(), String>;
    /// Send what is held and wait for the stream's answers
    /// (`Batch::confirm_answered`). An error: the chunk as a whole is not
    /// confirmed.
    fn confirm(&mut self) -> Result<bus::Answered, String>;
    /// Park what is known of a record or a batch the bus cannot take:
    /// where it is in Kafka, its size and why, without its bytes.
    fn dead_letter(&mut self, reason: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String>;
}

/// The bus.
pub(super) struct BusOut {
    pub batch: bus::Batch,
    pub js: bus::JetStream,
    pub unit: String,
    pub subject: String,
}

impl Out for BusOut {
    fn hold(&mut self, payload: Bytes, trace: &trace::Context, envelope: &Envelope) -> Result<(), String> {
        self.batch.publish_with(&self.subject, payload, trace, envelope)
    }
    fn confirm(&mut self) -> Result<bus::Answered, String> {
        self.batch.confirm_answered()
    }
    fn dead_letter(&mut self, reason: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String> {
        dlq::unkept_to_dlq(&self.js, &self.unit, &self.subject, reason, size, from)
    }
}

/// What the records of a fetch came to, for the metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Tally {
    pub records: u64,
    pub bytes: u64,
    /// Refused by the bus for good, dead-lettered.
    pub refused: u64,
    /// Dropped by the stream as copies of records it holds.
    pub duplicates: u64,
    pub batches_refused: u64,
    /// Stored after a record the stream held back: out of their order.
    pub out_of_order: u64,
}

/// Where the partition goes on after a fetch.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    /// Every record before `next` is stored, or dead-lettered.
    Done { next: i64 },
    /// The record at `next` met a refusal that may clear (a full stream, no
    /// leader), or its dead letter could not be parked: the partition holds
    /// there, without a commit past it.
    Held { next: i64, reason: String },
    /// The first batch could not be read: dead-lettered, and skipped to `next`.
    Skipped { next: i64, first: i64 },
    /// Nothing moved: the response could not be read.
    Failed { reason: String },
}

/// One fetch of one partition, and where its records go.
pub(super) struct Fetch<'a> {
    pub mapping: Mapping<'a>,
    pub subject: &'a str,
    pub host: &'a dyn Host,
    /// The decode budget, named in the dead letter of a batch past it.
    pub decode_bytes: usize,
    /// The first offset of the batch the last fetch refused: met again, the
    /// fetch steps one offset further and parks no second letter.
    pub refused_before: Option<i64>,
}

/// A record on its way, until the stream answers for it.
struct Entry {
    mapped: Mapped,
    hop: trace::Hop,
    start: u128,
    /// Its place in the chunk's batch, or why it could not be held.
    held: Result<usize, String>,
}

enum Verdict {
    Stored,
    Duplicate,
    /// Refused for good: dead-lettered.
    Refused(String),
    /// Refused, and it may clear: held.
    Held(String),
}

impl Fetch<'_> {
    pub fn run(&self, raw: RawFetch, out: &mut dyn Out, tally: &mut Tally) -> Outcome {
        let fetched = raw.offset();
        let decoded = match raw.decode() {
            Ok(decoded) => decoded,
            Err(KafkaError::BatchRefused {
                first_offset,
                last_offset,
                unverified_last_offset,
                high_watermark,
                batch_size,
                reason,
                ..
            }) => {
                let again = self.refused_before == Some(first_offset);
                let next = super::partition::skip_to(
                    fetched,
                    first_offset,
                    last_offset,
                    unverified_last_offset,
                    high_watermark,
                    again,
                );
                if !again {
                    let why = self.refusal(&reason);
                    let (partition, first) = (self.mapping.partition.to_string(), first_offset.to_string());
                    let last = last_offset.map_or_else(|| "unknown: its CRC fails".to_string(), |l| l.to_string());
                    let from = [
                        ("topic", self.mapping.topic),
                        ("partition", partition.as_str()),
                        ("first_offset", first.as_str()),
                        ("last_offset", last.as_str()),
                    ];
                    if let Err(e) = out.dead_letter(&why, batch_size, &from) {
                        // the bus, not Kafka: the partition holds, and tries again
                        return Outcome::Held {
                            next: fetched,
                            reason: format!("the batch at offset {first_offset} cannot be read, and its dead letter could not be parked: {e}"),
                        };
                    }
                    tally.batches_refused += 1;
                    self.host.hop(HopEvent {
                        unit: self.mapping.unit,
                        subject: self.subject,
                        error: Some(format!(
                            "{}/{}: the batch at offset {first_offset} ({batch_size} bytes) cannot be read: {why}. Dead-lettered with its offsets; the partition goes on at {next}",
                            self.mapping.topic, self.mapping.partition
                        )),
                        dead_lettered: true,
                        ..HopEvent::default()
                    });
                }
                return Outcome::Skipped { next, first: first_offset };
            }
            Err(e) => return Outcome::Failed { reason: e.to_string() },
        };
        let next = decoded.next_offset();
        let mut chunk: Vec<Entry> = Vec::new();
        let (mut bytes, mut index) = (0usize, 0usize);
        for record in decoded {
            let start = now_nanos();
            let mut mapped = self.mapping.map(record);
            tally.records += 1;
            tally.bytes += mapped.size as u64;
            let hop = trace::Hop::begin(mapped.incoming.take());
            bytes += mapped.payload.len() + mapped.envelope.key.as_ref().map_or(0, String::len)
                + mapped.envelope.headers.iter().map(|(n, v)| n.len() + v.len()).sum::<usize>();
            let held = match out.hold(mapped.payload.clone(), &hop.context(), &mapped.envelope) {
                Ok(()) => {
                    index += 1;
                    Ok(index - 1)
                }
                Err(e) => Err(e),
            };
            chunk.push(Entry { mapped, hop, start, held });
            if chunk.len() >= CHUNK_RECORDS || bytes >= CHUNK_BYTES {
                if let Some(held) = self.settle(&mut chunk, out, tally) {
                    return held;
                }
                (bytes, index) = (0, 0);
            }
        }
        match self.settle(&mut chunk, out, tally) {
            Some(held) => held,
            None => Outcome::Done { next },
        }
    }

    /// The dead letter's reason for a batch it cannot read.
    fn refusal(&self, reason: &BatchRefusal) -> String {
        match reason {
            BatchRefusal::DecodeLimit { limit } => format!(
                "its records would take more than {limit} bytes once decoded, the bound VEJAS_KAFKA_DECODE_BYTES sets (now {})",
                self.decode_bytes
            ),
            other => other.to_string(),
        }
    }

    /// Confirm the chunk, and settle each record in order: a hop for each,
    /// a dead letter for each the bus refused for good. At the first refusal
    /// that may clear the partition holds: what follows is published again
    /// from there, and the stream drops what it stored of it.
    fn settle(&self, chunk: &mut Vec<Entry>, out: &mut dyn Out, tally: &mut Tally) -> Option<Outcome> {
        if chunk.is_empty() {
            return None;
        }
        let mut answered = match out.confirm() {
            Ok(answered) => answered,
            Err(e) => {
                let next = chunk[0].mapped.offset;
                chunk.clear();
                return Some(Outcome::Held { next, reason: format!("the bus did not confirm: {e}") });
            }
        };
        let mut held_at: Option<(i64, String)> = None;
        for entry in chunk.drain(..) {
            let verdict = match &entry.held {
                Err(e) => Verdict::Refused(e.clone()),
                Ok(index) => match answered.refused.iter().position(|r| r.index == *index) {
                    Some(at) => {
                        let refused = answered.refused.swap_remove(at);
                        if refused.lasting {
                            Verdict::Refused(refused.error)
                        } else {
                            Verdict::Held(refused.error)
                        }
                    }
                    None if answered.duplicates.contains(index) => Verdict::Duplicate,
                    None => Verdict::Stored,
                },
            };
            if held_at.is_some() {
                // published after the one held: stored out of its order, and
                // dropped as a copy when the partition sends it again
                if matches!(verdict, Verdict::Stored) {
                    tally.out_of_order += 1;
                }
                continue;
            }
            match verdict {
                Verdict::Stored => self.hop(&entry, None, false),
                Verdict::Duplicate => {
                    tally.duplicates += 1;
                    self.hop(&entry, None, false);
                }
                Verdict::Refused(reason) => {
                    let (partition, offset) = (self.mapping.partition.to_string(), entry.mapped.offset.to_string());
                    let from = [("topic", self.mapping.topic), ("partition", partition.as_str()), ("offset", offset.as_str())];
                    match out.dead_letter(&reason, entry.mapped.size, &from) {
                        Ok(()) => {
                            tally.refused += 1;
                            let said = format!("refused by the bus for good: {reason}. Dead-lettered with its offset, without its payload");
                            self.hop(&entry, Some(said), true);
                        }
                        Err(e) => {
                            let said = format!("refused by the bus, and its dead letter could not be parked: {e}");
                            self.hop(&entry, Some(said.clone()), false);
                            held_at = Some((entry.mapped.offset, said));
                        }
                    }
                }
                Verdict::Held(reason) => {
                    let said = format!("held: {reason}. The partition waits and sends it again");
                    self.hop(&entry, Some(said.clone()), false);
                    held_at = Some((entry.mapped.offset, said));
                }
            }
        }
        held_at.map(|(next, reason)| Outcome::Held { next, reason })
    }

    /// The hop of one record: stored when `error` is None.
    fn hop(&self, entry: &Entry, error: Option<String>, dead_lettered: bool) {
        let m = &entry.mapped;
        let stored = error.is_none();
        let mut summary = format!("{}/{}@{}", self.mapping.topic, self.mapping.partition, m.offset);
        if m.null {
            summary.push_str(" · null value");
        }
        if let Some(note) = &m.time_note {
            summary.push_str(" · ");
            summary.push_str(note);
        }
        let span = self.host.wants(entry.hop.sampled, !stored).then(|| {
            let span = Span::hop(&entry.hop, Kind::Producer, self.mapping.unit, entry.start)
                .messaging("send", self.subject)
                .attr("messaging.kafka.topic", self.mapping.topic)
                .attr("messaging.kafka.partition", i64::from(self.mapping.partition))
                .attr("messaging.kafka.offset", m.offset)
                .attr("messaging.kafka.value_null", m.null);
            let span = match &m.envelope.id {
                Some(id) => span.attr("messaging.message.id", id.as_str()),
                None => span,
            };
            match &error {
                None => span,
                Some(e) => span.failed(e.clone()),
            }
        });
        self.host.hop(HopEvent {
            unit: self.mapping.unit,
            subject: self.subject,
            trace: Some(&entry.hop),
            error,
            emits: if stored { vec![self.subject.to_string()] } else { Vec::new() },
            preview: if stored { trace_preview(&m.payload) } else { String::new() },
            summary: Some(summary),
            span,
            input: Some(&m.payload),
            envelope: (!m.envelope.is_empty()).then_some(&m.envelope),
            not_sent: m.not_sent.clone(),
            dead_lettered,
            ..HopEvent::default()
        });
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Mutex;

    use super::*;

    /// The bus as a test sees it: each publish held as the bus client holds
    /// it, its payload and headers copied, as the client copies them into
    /// its write buffer; a refusal for chosen offsets.
    #[derive(Default)]
    pub struct Fake {
        pub held: Vec<(Vec<u8>, Envelope)>,
        pub stored: Vec<(Vec<u8>, Envelope)>,
        pub letters: Vec<(String, usize, Vec<(String, String)>)>,
        /// Offsets the stream refuses, and whether for good.
        pub refuse: Vec<(i64, bool)>,
        /// Offsets the stream already holds.
        pub copies: Vec<i64>,
        pub confirms: usize,
        pub limit: usize,
        /// The dead letters cannot be parked.
        pub unparked: bool,
    }

    fn offset_of(envelope: &Envelope) -> i64 {
        envelope.id.as_deref().and_then(|id| id.split(':').nth(5)).and_then(|o| o.parse().ok()).unwrap()
    }

    impl Out for Fake {
        fn hold(&mut self, payload: Bytes, _: &trace::Context, envelope: &Envelope) -> Result<(), String> {
            if self.limit > 0 && payload.len() > self.limit {
                return Err(format!("{} bytes is over the server's limit of {}", payload.len(), self.limit));
            }
            self.held.push((payload.to_vec(), envelope.clone()));
            Ok(())
        }
        fn confirm(&mut self) -> Result<bus::Answered, String> {
            self.confirms += 1;
            let mut answered = bus::Answered::default();
            for (index, (payload, envelope)) in self.held.drain(..).enumerate() {
                let offset = offset_of(&envelope);
                if let Some((_, lasting)) = self.refuse.iter().find(|(o, _)| *o == offset) {
                    answered.refused.push(bus::Refused {
                        index,
                        subject: "vx.k".into(),
                        error: if *lasting { "message too large".into() } else { "maximum messages exceeded".into() },
                        lasting: *lasting,
                        payload: Bytes::new(),
                    });
                } else if self.copies.contains(&offset) {
                    answered.duplicates.push(index);
                } else {
                    self.stored.push((payload, envelope));
                }
            }
            Ok(answered)
        }
        fn dead_letter(&mut self, reason: &str, size: usize, from: &[(&str, &str)]) -> Result<(), String> {
            if self.unparked {
                return Err("the dead-letter stream does not answer".into());
            }
            self.letters.push((reason.into(), size, from.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()));
            Ok(())
        }
    }

    /// The hops a fetch reports.
    #[derive(Default)]
    pub struct Hops(pub Mutex<Vec<(Option<String>, Option<String>, Vec<String>, bool, Option<Envelope>)>>);

    impl Host for Hops {
        fn observing(&self) -> bool {
            false
        }
        fn hop(&self, hop: HopEvent<'_>) {
            self.0.lock().unwrap().push((hop.error, hop.summary, hop.not_sent, hop.dead_lettered, hop.envelope.cloned()));
        }
    }

    /// The trace record a fetch's hops make, each line as the runtime's
    /// record writes it.
    #[derive(Default)]
    pub struct Recorded(pub Mutex<Vec<String>>);

    impl Host for Recorded {
        fn observing(&self) -> bool {
            true
        }
        fn hop(&self, hop: HopEvent<'_>) {
            let Some(span) = hop.span else { return };
            let mut extras = crate::record::Extras::new().envelope(hop.envelope.cloned());
            if let Some(input) = hop.input {
                extras = extras.input(input);
            }
            self.0.lock().unwrap().push(crate::record::rendered_line(&span, &extras));
        }
    }

    /// A record batch as a broker sends it: v2, uncompressed, its records
    /// written by hand.
    pub fn batch(base: i64, records: &[(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])], time: i64) -> Vec<u8> {
        sealed(base, 0, records.len(), time, &records_body(records))
    }

    /// The records of a batch as they are before its codec compresses them.
    pub fn records_body(records: &[(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])]) -> Vec<u8> {
        let mut body = Vec::new();
        for (delta, (key, value, headers)) in records.iter().enumerate() {
            let mut r = vec![0u8]; // attributes
            varint(&mut r, 0); // time delta
            varint(&mut r, delta as i64);
            bytes_field(&mut r, *key);
            bytes_field(&mut r, *value);
            varint(&mut r, headers.len() as i64);
            for (name, value) in *headers {
                bytes_field(&mut r, Some(name.as_bytes()));
                bytes_field(&mut r, Some(value));
            }
            varint(&mut body, r.len() as i64);
            body.extend(r);
        }
        body
    }

    /// A v2 batch around `body`, `attributes` saying its codec, its CRC
    /// written.
    pub fn sealed(base: i64, attributes: i16, count: usize, time: i64, body: &[u8]) -> Vec<u8> {
        let mut after_crc = Vec::new();
        after_crc.extend(attributes.to_be_bytes());
        after_crc.extend((count as i32 - 1).to_be_bytes());
        after_crc.extend(time.to_be_bytes());
        after_crc.extend(time.to_be_bytes());
        after_crc.extend((-1i64).to_be_bytes());
        after_crc.extend((-1i16).to_be_bytes());
        after_crc.extend((-1i32).to_be_bytes());
        after_crc.extend((count as i32).to_be_bytes());
        after_crc.extend(body);
        let mut b = Vec::new();
        b.extend(base.to_be_bytes());
        b.extend(((4 + 1 + 4 + after_crc.len()) as i32).to_be_bytes());
        b.extend(0i32.to_be_bytes());
        b.push(2);
        b.extend(crc32c(&after_crc).to_be_bytes());
        b.extend(after_crc);
        b
    }

    pub fn varint(out: &mut Vec<u8>, n: i64) {
        let mut z = ((n << 1) ^ (n >> 63)) as u64;
        while z >= 0x80 {
            out.push((z as u8) | 0x80);
            z >>= 7;
        }
        out.push(z as u8);
    }

    fn bytes_field(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
        match bytes {
            None => varint(out, -1),
            Some(b) => {
                varint(out, b.len() as i64);
                out.extend(b);
            }
        }
    }

    pub fn crc32c(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 { (crc >> 1) ^ 0x82F6_3B78 } else { crc >> 1 };
            }
        }
        !crc
    }

    pub fn fetch<'a>(host: &'a dyn Host) -> Fetch<'a> {
        Fetch {
            mapping: Mapping { unit: "connector:orders_in", topic: "orders", partition: 0, time_field: None },
            subject: "vx.orders.in",
            host,
            decode_bytes: 32 << 20,
            refused_before: None,
        }
    }

    fn raw(offset: i64, high_watermark: i64, set: Vec<u8>) -> RawFetch {
        RawFetch::from_record_set("orders", 0, offset, high_watermark, set, 32 << 20)
    }

    fn five() -> Vec<u8> {
        let v: Vec<Vec<u8>> = (0..5).map(|i| format!("v{i}").into_bytes()).collect();
        let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
            v.iter().map(|v| (Some(&b"k"[..]), Some(v.as_slice()), &[][..])).collect();
        batch(10, &records, 1_764_000_000_000)
    }

    #[test]
    fn a_fetch_is_published_and_moves_on_past_its_last_record() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!(out.stored.len(), 5);
        assert_eq!(out.stored[2].0, b"v2");
        assert_eq!(tally, Tally { records: 5, bytes: 5 * 3, ..Tally::default() });
        let hops = hops.0.lock().unwrap();
        assert_eq!(hops.len(), 5);
        assert_eq!(hops[0].1.as_deref(), Some("orders/0@10"));
        assert!(hops.iter().all(|h| h.0.is_none()));
    }

    #[test]
    fn a_fetch_from_inside_a_batch_publishes_from_the_offset_fetched() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let outcome = fetch(&hops).run(raw(12, 15, five()), &mut out, &mut Tally::default());
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!(out.stored.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(), vec![b"v2".to_vec(), b"v3".to_vec(), b"v4".to_vec()]);
    }

    // A record the bus refuses for good is dead-lettered with its offset and
    // without its payload, and the partition goes on (ADR-0044, point 3).
    #[test]
    fn a_record_refused_for_good_is_dead_lettered_and_the_partition_goes_on() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(12, true)], ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!(out.stored.len(), 4);
        assert_eq!(out.letters.len(), 1);
        let (reason, size, from) = &out.letters[0];
        assert_eq!(reason, "message too large");
        assert_eq!(*size, 3);
        assert_eq!(from, &[("topic".into(), "orders".into()), ("partition".into(), "0".into()), ("offset".into(), "12".into())]);
        assert_eq!(tally.refused, 1);
        let hops = hops.0.lock().unwrap();
        assert!(hops[2].0.as_deref().unwrap().starts_with("refused by the bus for good"), "{:?}", hops[2]);
        assert!(hops[2].3, "the hop says dead-lettered");
    }

    #[test]
    fn a_record_over_the_servers_limit_is_dead_lettered() {
        let hops = Hops::default();
        let mut out = Fake { limit: 1, ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!((out.stored.len(), out.letters.len(), tally.refused), (0, 5, 5));
    }

    // A refusal that may clear holds the partition at that record: no commit
    // past it, and what was stored after it is counted out of its order.
    #[test]
    fn a_refusal_that_may_clear_holds_the_partition_there() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(12, false)], ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally);
        let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
        assert_eq!(next, 12);
        assert!(reason.contains("maximum messages exceeded"), "{reason}");
        assert!(out.letters.is_empty());
        assert_eq!(tally.out_of_order, 2);
        // sent again from there: the stream holds 13 and 14, and drops them
        let mut again = Fake { copies: vec![13, 14], ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(12, 15, five()), &mut again, &mut tally);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!((again.stored.len(), tally.duplicates, tally.out_of_order), (1, 2, 0));
    }

    #[test]
    fn a_chunk_the_bus_does_not_confirm_holds_at_its_first_record() {
        struct Down(Fake);
        impl Out for Down {
            fn hold(&mut self, p: Bytes, t: &trace::Context, e: &Envelope) -> Result<(), String> {
                self.0.hold(p, t, e)
            }
            fn confirm(&mut self) -> Result<bus::Answered, String> {
                Err("the connection is down".into())
            }
            fn dead_letter(&mut self, r: &str, s: usize, f: &[(&str, &str)]) -> Result<(), String> {
                self.0.dead_letter(r, s, f)
            }
        }
        let hops = Hops::default();
        let outcome = fetch(&hops).run(raw(11, 15, five()), &mut Down(Fake::default()), &mut Tally::default());
        assert_eq!(outcome, Outcome::Held { next: 11, reason: "the bus did not confirm: the connection is down".into() });
    }

    #[test]
    fn records_go_in_chunks_of_at_most_1024() {
        let n = 2500;
        let values: Vec<Vec<u8>> = (0..n).map(|i| i.to_string().into_bytes()).collect();
        let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
            values.iter().map(|v| (None, Some(v.as_slice()), &[][..])).collect();
        let hops = Hops::default();
        let mut out = Fake::default();
        let outcome = fetch(&hops).run(raw(0, n as i64, batch(0, &records, 1)), &mut out, &mut Tally::default());
        assert_eq!(outcome, Outcome::Done { next: n as i64 });
        assert_eq!((out.stored.len(), out.confirms), (n, 3));
    }

    // A tombstone reaches the bus as an empty payload, and its hop says it
    // was null (decision 11).
    #[test]
    fn a_tombstone_reaches_the_bus_empty_and_its_hop_says_null() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let set = batch(7, &[(Some(&b"gone"[..]), None, &[][..])], 1);
        assert_eq!(fetch(&hops).run(raw(7, 8, set), &mut out, &mut Tally::default()), Outcome::Done { next: 8 });
        assert_eq!(out.stored[0].0, b"");
        assert_eq!(out.stored[0].1.key.as_deref(), Some("gone"));
        assert_eq!(hops.0.lock().unwrap()[0].1.as_deref(), Some("orders/0@7 · null value"));
    }

    // Point 6: a header's value is masked in the trace record as an HTTP
    // header's is, by its name; the others, the key and the id are kept.
    #[test]
    fn a_header_that_carries_a_secret_is_masked_in_the_trace_record() {
        let recorded = Recorded::default();
        let mut out = Fake::default();
        let headers: &[(&str, &[u8])] = &[
            ("Authorization", b"Bearer s3cr3t-kafka-token"),
            ("x-api-key", b"k-kafka-123"),
            ("X-AuthToken", b"camel-kafka-999"),
            ("eventType", b"order.accepted"),
        ];
        let set = batch(3, &[(Some(&b"order-7"[..]), Some(&br#"{"id":7}"#[..]), headers)], 1_764_000_000_000);
        assert_eq!(fetch(&recorded).run(raw(3, 4, set), &mut out, &mut Tally::default()), Outcome::Done { next: 4 });
        // the bus gets them as they are: the mask is the record's
        assert_eq!(out.stored[0].1.headers[0], ("Authorization".to_string(), "Bearer s3cr3t-kafka-token".to_string()));
        let lines = recorded.0.lock().unwrap();
        assert_eq!(lines.len(), 1);
        let line: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        let shown = &line["envelope"]["headers"];
        for name in ["Authorization", "x-api-key", "X-AuthToken"] {
            assert_eq!(shown[name], "<masked>", "{name}: {line}");
        }
        assert_eq!(shown["eventType"], "order.accepted");
        assert_eq!(line["envelope"]["key"], "order-7");
        assert_eq!(line["attributes"]["messaging.kafka.offset"], 3, "{line}");
        for secret in ["s3cr3t-kafka-token", "k-kafka-123", "camel-kafka-999"] {
            assert!(!lines[0].contains(secret), "{secret}: {}", lines[0]);
        }
    }

    fn corrupt(mut set: Vec<u8>) -> Vec<u8> {
        let end = set.len() - 1;
        set[end] ^= 0xff; // in the records: the CRC fails
        set
    }

    // Rule 4: a batch it cannot read is dead-lettered with its offsets and
    // the reason, once, and skipped.
    #[test]
    fn a_batch_it_cannot_read_is_dead_lettered_once_and_skipped() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 100, corrupt(five())), &mut out, &mut tally);
        // no last offset (the CRC fails): the hint, 14, is below the high watermark
        assert_eq!(outcome, Outcome::Skipped { next: 15, first: 10 });
        assert_eq!(out.letters.len(), 1);
        let (reason, size, from) = &out.letters[0];
        assert!(reason.contains("CRC") || reason.contains("crc"), "{reason}");
        assert_eq!(*size, five().len());
        assert_eq!(from[2], ("first_offset".into(), "10".into()));
        assert_eq!(from[3], ("last_offset".into(), "unknown: its CRC fails".into()));
        assert_eq!(tally.batches_refused, 1);
        assert!(hops.0.lock().unwrap()[0].3);
        // the same batch met again: one offset further, no second letter
        let mut again = fetch(&hops);
        again.refused_before = Some(10);
        let outcome = again.run(raw(15, 100, corrupt(five())), &mut out, &mut tally);
        assert_eq!(outcome, Outcome::Skipped { next: 16, first: 10 });
        assert_eq!((out.letters.len(), tally.batches_refused), (1, 1));
    }

    // The dead letter comes before the move past what it holds (ADR-0044,
    // point 3): when it cannot be parked, the partition holds there, and
    // nothing past it is committed.
    #[test]
    fn a_letter_that_cannot_be_parked_holds_the_partition() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(12, true)], unparked: true, ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally);
        let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
        assert_eq!(next, 12);
        assert!(reason.contains("could not be parked"), "{reason}");
        assert_eq!(tally.refused, 0);
        // a batch it cannot read: held at the offset fetched
        let mut out = Fake { unparked: true, ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 100, corrupt(five())), &mut out, &mut tally);
        assert!(matches!(outcome, Outcome::Held { next: 10, .. }), "{outcome:?}");
        assert_eq!(tally.batches_refused, 0);
    }

    #[test]
    fn a_batch_past_the_budget_names_the_setting() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let big = vec![b'a'; 4096];
        let set = batch(3, &[(None, Some(big.as_slice()), &[][..])], 1);
        let raw = RawFetch::from_record_set("orders", 0, 3, 4, set, 1024);
        let mut f = fetch(&hops);
        f.decode_bytes = 1024;
        assert_eq!(f.run(raw, &mut out, &mut Tally::default()), Outcome::Skipped { next: 4, first: 3 });
        assert!(out.letters[0].0.contains("VEJAS_KAFKA_DECODE_BYTES"), "{}", out.letters[0].0);
    }
}
