//! The blocking half of a fetch (ADR-0044, point 3): its batches decoded,
//! its records published in chunks, what the stream answered settled, one
//! hop per record. It runs in `spawn_blocking`, under a permit of the
//! decodes semaphore: the bus waits on a runtime of its own.

use std::collections::{BTreeMap, VecDeque};

use bytes::Bytes;
use rskafka::client::error::BatchRefusal;
use rskafka::client::partition::{After, Fetched, RawFetch, RefusedBatch};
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
    /// Batches it could not read, dead-lettered with the offsets they
    /// leave out, and skipped.
    pub batches_refused: u64,
    /// Stored after a record the stream held back: out of their order.
    pub out_of_order: u64,
    /// Offsets skipped that no letter gives exactly: past a batch it could
    /// not read, whose last offset is not known.
    pub lost: u64,
    /// Batches whose offsets a log cannot have, dead-lettered once: the
    /// partition holds before them.
    pub outside_log: u64,
}

/// Where the partition goes on after a fetch.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    /// Every offset before `next` is settled: stored, dead-lettered, or
    /// counted lost. `next` is the offset fetched when nothing moved.
    Done { next: i64 },
    /// A batch it cannot read, with nothing it can read after it in the
    /// response: fetched again at once from `next`, at the frame cap, for
    /// the batch after it to come whole (rule 4).
    Again { next: i64 },
    /// The record at `next` met a refusal that may clear (a full stream, no
    /// leader), or a dead letter could not be parked, or a batch gives
    /// offsets the log cannot have, or the response's first batch has a
    /// length field past the response: the partition holds there, without a
    /// commit past it.
    Held { next: i64, reason: String },
    /// Nothing moved: the response could not be read.
    Failed { reason: String },
}

/// How many letters of batches a partition keeps in mind, to park none of
/// them twice.
const LETTERS_KEPT: usize = 64;

/// What a partition keeps from one fetch to the next: of the batches it could
/// not read (rule 4), and of the records stored behind the one it holds at.
#[derive(Debug, Default)]
pub(super) struct Skips {
    /// The batches dead-lettered, by the first offset their header gives and
    /// their size: met again, they get no second letter.
    lettered: VecDeque<(i64, usize)>,
    /// The next fetch asks for the frame cap: the last one ended at a batch
    /// it could not read, with nothing it could read after it.
    pub at_cap: bool,
    /// The offsets behind the record held at that the stream has: they are not
    /// sent again, and get their hop when their turn comes. All are in one
    /// chunk behind that record.
    stored: BTreeMap<i64, Stored>,
}

/// How the stream took a record that is behind the one held at.
#[derive(Clone, Copy, Debug)]
struct Stored {
    /// It dropped it as a copy of one it holds.
    copy: bool,
    /// It fitted the bus only without its headers.
    bare: bool,
}

impl Skips {
    /// The partition reads from `next`, which is not where the fetches led:
    /// what was stored behind a held record is of no use there.
    pub fn moved(&mut self) {
        self.stored.clear();
    }

    fn lettered(&self, batch: &RefusedBatch) -> bool {
        self.lettered.contains(&(batch.first_offset, batch.size))
    }

    fn letter(&mut self, batch: &RefusedBatch) {
        if self.lettered.len() == LETTERS_KEPT {
            self.lettered.pop_front();
        }
        self.lettered.push_back((batch.first_offset, batch.size));
    }
}

/// What a text a producer's bytes may reach is cut to, in a dead letter, a
/// hop or a log line.
pub(super) const TEXT_KEPT: usize = 1024;

/// `text`, cut at `TEXT_KEPT` bytes on a character's boundary.
pub(super) fn clip(text: &str) -> String {
    if text.len() <= TEXT_KEPT {
        return text.to_string();
    }
    let mut end = TEXT_KEPT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… ({} bytes)", &text[..end], text.len())
}

/// One fetch of one partition, and where its records go.
pub(super) struct Fetch<'a> {
    pub mapping: Mapping<'a>,
    pub subject: &'a str,
    pub host: &'a dyn Host,
    /// The decode budget, named in the dead letter of a batch past it.
    pub decode_bytes: usize,
}

/// Where the fetch goes on after a batch it cannot read.
enum Step {
    /// On through the response, from this offset.
    On(i64),
    /// The response ends here.
    End(Outcome),
}

/// A record on its way, until the stream answers for it.
struct Entry {
    mapped: Mapped,
    hop: trace::Hop,
    start: u128,
    sent: Sent,
    /// Sent without its headers.
    bare: bool,
}

/// What this fetch did with a record.
enum Sent {
    /// Its place in the chunk's batch.
    At(usize),
    /// Why it could not be held.
    Unsendable(String),
    /// Nothing: the stream has it from an earlier fetch.
    Before(Stored),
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
    /// Reads the fetch, publishes its records and settles what the stream
    /// answered. The batches it cannot read follow rule 4: see
    /// [`refused`](Self::refused). `skips` is the partition's, from one
    /// fetch to the next.
    pub fn run(&self, raw: RawFetch, out: &mut dyn Out, tally: &mut Tally, skips: &mut Skips) -> Outcome {
        let fetched = raw.offset();
        let at_cap = std::mem::take(&mut skips.at_cap);
        let decoded = match raw.decode() {
            Ok(decoded) => decoded,
            Err(e) => return Outcome::Failed { reason: clip(&e.to_string()) },
        };
        let high_watermark = decoded.high_watermark();
        // the cursor: every offset before it is settled once the chunk is
        let mut at = fetched;
        let mut chunk: Vec<Entry> = Vec::new();
        let (mut bytes, mut index) = (0usize, 0usize);
        for fetched in decoded {
            let record = match fetched {
                Fetched::Batch { last_offset, .. } => {
                    if last_offset >= at {
                        at = last_offset.saturating_add(1);
                    }
                    continue;
                }
                Fetched::Refused(batch) => {
                    // what came before it is settled first
                    if let Some(held) = self.settle(&mut chunk, out, tally, skips) {
                        return held;
                    }
                    (bytes, index) = (0, 0);
                    match self.refused(batch, at, high_watermark, at_cap, out, tally, skips) {
                        Step::On(next) => at = at.max(next),
                        Step::End(outcome) => return outcome,
                    }
                    continue;
                }
                Fetched::Record(record) => record,
            };
            let start = now_nanos();
            let mut mapped = self.mapping.map(record);
            tally.records += 1;
            tally.bytes += mapped.size as u64;
            let hop = trace::Hop::begin(mapped.incoming.take());
            bytes += mapped.payload.len() + mapped.envelope.key.as_ref().map_or(0, String::len)
                + mapped.envelope.headers.iter().map(|(n, v)| n.len() + v.len()).sum::<usize>();
            let mut bare = false;
            let sent = match skips.stored.get(&mapped.offset) {
                Some(&stored) => {
                    if stored.bare {
                        mapped.without_headers();
                    }
                    Sent::Before(stored)
                }
                None => {
                    let mut held = out.hold(mapped.payload.clone(), &hop.context(), &mapped.envelope);
                    // the headers give way to the value, as the trace does
                    if held.is_err() && !mapped.envelope.headers.is_empty() {
                        let without = Envelope { headers: Vec::new(), ..mapped.envelope.clone() };
                        if out.hold(mapped.payload.clone(), &hop.context(), &without).is_ok() {
                            mapped.without_headers();
                            (held, bare) = (Ok(()), true);
                        }
                    }
                    match held {
                        Ok(()) => {
                            index += 1;
                            Sent::At(index - 1)
                        }
                        Err(e) => Sent::Unsendable(e),
                    }
                }
            };
            chunk.push(Entry { mapped, hop, start, sent, bare });
            if chunk.len() >= CHUNK_RECORDS || bytes >= CHUNK_BYTES {
                if let Some(held) = self.settle(&mut chunk, out, tally, skips) {
                    return held;
                }
                (bytes, index) = (0, 0);
            }
        }
        if let Some(held) = self.settle(&mut chunk, out, tally, skips) {
            return held;
        }
        // batches that all lie before the cursor, below the high watermark:
        // the broker answers from a batch it finds first, and the batches at
        // the cursor may come with a larger response
        if at == fetched && at < high_watermark && !at_cap {
            return Outcome::Again { next: at };
        }
        Outcome::Done { next: at }
    }

    /// A batch the fetch cannot read, met at the cursor `at` (rule 4, and
    /// the offsets of ADR-0044's amendment B):
    ///
    /// - Offsets a log cannot have: one at the high watermark that starts at
    ///   the cursor is one the log took while the broker read, after it read
    ///   its high watermark, and the next fetch reads it. Any other holds the
    ///   partition at the cursor, and is dead-lettered once.
    /// - A batch whose CRC holds and whose last offset is before the cursor,
    ///   or with a batch the fetch read after it at or before the cursor, is
    ///   behind it: passed over.
    /// - Met again, dead-lettered before (the partition keeps its last 64
    ///   letters in mind): no second letter. The offsets up to the batch
    ///   read after it are counted lost, since no letter gave them exactly;
    ///   with none, the fetch goes on at the cursor. A batch it has no letter
    ///   of gets one, even one that starts before the cursor: after a
    ///   restart, or with a cursor inside a batch it never met.
    /// - The first batch of a response whose length field goes past the
    ///   response: since fetch v3 a broker sends the first batch whole, so
    ///   the field is wrong, and where the batch ends is not known. It holds
    ///   the partition at the cursor, and is dead-lettered once.
    /// - Otherwise it is dead-lettered with the offsets it leaves out: up to
    ///   the batch read after it, or its own last offset when its CRC holds,
    ///   both exact. With neither, the response is fetched again at the frame
    ///   cap; at the cap, the fetch goes on past the hint its header gives
    ///   when the hint is below the high watermark, or else one offset on,
    ///   the letter saying its last offset is unknown, and the offsets
    ///   skipped past the first counted lost. Nothing at or past the high
    ///   watermark is ever skipped to.
    #[allow(clippy::too_many_arguments)]
    fn refused(
        &self,
        batch: RefusedBatch,
        at: i64,
        high_watermark: i64,
        at_cap: bool,
        out: &mut dyn Out,
        tally: &mut Tally,
        skips: &mut Skips,
    ) -> Step {
        let (topic, part) = (self.mapping.topic, self.mapping.partition);
        if let BatchRefusal::OffsetsOutsideLog(outside) = &batch.reason {
            if batch.appended_while_read(at, high_watermark) {
                return Step::End(Outcome::Done { next: at });
            }
            let why = outside.to_string();
            if !skips.lettered(&batch) {
                let (partition, first, last, held) =
                    (part.to_string(), outside.first_offset.to_string(), outside.last_offset.to_string(), at.to_string());
                let from = [
                    ("topic", topic),
                    ("partition", partition.as_str()),
                    ("first_offset", first.as_str()),
                    ("last_offset", last.as_str()),
                    ("held_at", held.as_str()),
                ];
                if let Err(e) = out.dead_letter(&why, batch.size, &from) {
                    return Step::End(Outcome::Held {
                        next: at,
                        reason: format!("a batch gives offsets the log cannot have, and its dead letter could not be parked: {}", clip(&e)),
                    });
                }
                skips.letter(&batch);
                tally.outside_log += 1;
                self.host.hop(HopEvent {
                    unit: self.mapping.unit,
                    subject: self.subject,
                    error: Some(format!(
                        "{topic}/{part}: a batch of {} bytes cannot be taken: {why}. Dead-lettered; the partition holds at {at}, and commits nothing past it",
                        batch.size
                    )),
                    dead_lettered: true,
                    ..HopEvent::default()
                });
            }
            return Step::End(Outcome::Held {
                next: at,
                reason: format!(
                    "a batch of {} bytes gives offsets the log cannot have: {why}. It is dead-lettered; the partition commits nothing past {at}",
                    batch.size
                ),
            });
        }
        if let BatchRefusal::LengthPastEnd(past) = &batch.reason {
            let why = past.to_string();
            if !skips.lettered(&batch) {
                let last = batch.last_offset.map_or_else(|| "unknown".to_string(), |last| last.to_string());
                let (partition, first, held) = (part.to_string(), batch.first_offset.to_string(), at.to_string());
                let from = [
                    ("topic", topic),
                    ("partition", partition.as_str()),
                    ("first_offset", first.as_str()),
                    ("last_offset", last.as_str()),
                    ("held_at", held.as_str()),
                ];
                if let Err(e) = out.dead_letter(&why, batch.size, &from) {
                    return Step::End(Outcome::Held {
                        next: at,
                        reason: format!("the batch at offset {at} cannot be read, and its dead letter could not be parked: {}", clip(&e)),
                    });
                }
                skips.letter(&batch);
                tally.batches_refused += 1;
                self.host.hop(HopEvent {
                    unit: self.mapping.unit,
                    subject: self.subject,
                    error: Some(format!(
                        "{topic}/{part}: the batch at offset {at} cannot be read: {why}. Dead-lettered; the partition holds at {at}, and commits nothing past it"
                    )),
                    dead_lettered: true,
                    ..HopEvent::default()
                });
            }
            return Step::End(Outcome::Held {
                next: at,
                reason: format!(
                    "the batch at offset {at} cannot be read: {why}, so where it ends is not known. It is dead-lettered; the partition commits nothing past {at}"
                ),
            });
        }
        let behind = match batch.after {
            After::Batch(next) => next <= at,
            After::Nothing => false,
        } || batch.last_offset.is_some_and(|last| last < at);
        if behind {
            return Step::On(at);
        }
        if skips.lettered(&batch) {
            return match batch.after {
                After::Batch(next) => {
                    tally.lost += u64::try_from(next - at).unwrap_or(0);
                    Step::On(next)
                }
                After::Nothing if !at_cap && at < high_watermark => Step::End(Outcome::Again { next: at }),
                After::Nothing => Step::On(at),
            };
        }
        if at >= high_watermark {
            // nothing at or past the high watermark is skipped to
            return Step::On(at);
        }
        // the last offset it leaves out, and whether a batch whose CRC holds
        // says so
        let (last, exact) = match (batch.after, batch.last_offset) {
            (After::Batch(next), _) => (next - 1, true),
            (After::Nothing, Some(last)) => (last, true),
            (After::Nothing, None) if !at_cap => return Step::End(Outcome::Again { next: at }),
            (After::Nothing, None) => match batch.unverified_last_offset.filter(|hint| (at..high_watermark).contains(hint)) {
                Some(hint) => (hint, false),
                None => (at, false),
            },
        };
        let why = clip(&self.refusal(&batch.reason));
        let (partition, first) = (part.to_string(), at.to_string());
        let last_said = if exact {
            last.to_string()
        } else if !batch.crc_holds && batch.size >= 61 {
            // a frame shorter than any batch, 61 bytes, has no CRC to check
            "unknown: its CRC fails".to_string()
        } else {
            "unknown".to_string()
        };
        let from = [
            ("topic", topic),
            ("partition", partition.as_str()),
            ("first_offset", first.as_str()),
            ("last_offset", last_said.as_str()),
        ];
        if let Err(e) = out.dead_letter(&why, batch.size, &from) {
            // the bus, not Kafka: the partition holds, and tries again
            return Step::End(Outcome::Held {
                next: at,
                reason: format!("the batch at offset {at} cannot be read, and its dead letter could not be parked: {}", clip(&e)),
            });
        }
        skips.letter(&batch);
        tally.batches_refused += 1;
        let next = last.saturating_add(1);
        let lost = if exact { 0 } else { u64::try_from(last - at).unwrap_or(0) };
        tally.lost += lost;
        let skipped = if exact {
            format!("offsets {at} to {last}")
        } else {
            format!("offset {at}, its last offset unknown; {lost} offsets after it counted lost")
        };
        self.host.hop(HopEvent {
            unit: self.mapping.unit,
            subject: self.subject,
            error: Some(format!(
                "{topic}/{part}: a batch of {} bytes cannot be read: {why}. Dead-lettered with {skipped}; the partition goes on at {next}",
                batch.size
            )),
            dead_lettered: true,
            ..HopEvent::default()
        });
        if exact {
            Step::On(next)
        } else {
            // a skip nothing verified ends the response
            Step::End(Outcome::Done { next })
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
    fn settle(&self, chunk: &mut Vec<Entry>, out: &mut dyn Out, tally: &mut Tally, skips: &mut Skips) -> Option<Outcome> {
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
            let verdict = match &entry.sent {
                Sent::Unsendable(e) => Verdict::Refused(e.clone()),
                Sent::Before(stored) if stored.copy => Verdict::Duplicate,
                Sent::Before(_) => Verdict::Stored,
                Sent::At(index) => match answered.refused.iter().position(|r| r.index == *index) {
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
                // published after the one held: one that the stream has is
                // stored out of its order, and is kept in mind, not to be
                // sent again
                let copy = matches!(verdict, Verdict::Duplicate);
                if matches!(entry.sent, Sent::At(_)) && matches!(verdict, Verdict::Stored | Verdict::Duplicate) {
                    if !copy {
                        tally.out_of_order += 1;
                    }
                    skips.stored.insert(entry.mapped.offset, Stored { copy, bare: entry.bare });
                }
                continue;
            }
            if !matches!(verdict, Verdict::Held(_)) {
                skips.stored.remove(&entry.mapped.offset);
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
        for said in &m.sent_empty {
            summary.push_str(" · ");
            summary.push_str(said);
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
            let size = payload.len() + envelope.headers.iter().map(|(n, v)| n.len() + v.len()).sum::<usize>();
            if self.limit > 0 && size > self.limit {
                return Err(format!("{size} bytes is over the server's limit of {}", self.limit));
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
                        of_the_bus: !lasting,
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
            mapping: Mapping { unit: "connector:orders_in", place: "connector:orders_in", topic: "orders", partition: 0, time_field: None },
            subject: "vx.orders.in",
            host,
            decode_bytes: 32 << 20,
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
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally, &mut Skips::default());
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
        let outcome = fetch(&hops).run(raw(12, 15, five()), &mut out, &mut Tally::default(), &mut Skips::default());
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
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally, &mut Skips::default());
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
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!((out.stored.len(), out.letters.len(), tally.refused), (0, 5, 5));
    }

    // A record that fits the bus only without its headers goes without them,
    // each named by its hop.
    #[test]
    fn headers_that_do_not_fit_beside_the_value_give_way_to_it() {
        let hops = Hops::default();
        let mut out = Fake { limit: 10, ..Fake::default() };
        let mut tally = Tally::default();
        let headers: &[(&str, &[u8])] = &[("x-sig", b"0123456789")];
        let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
            vec![(Some(&b"k"[..]), Some(&b"v0"[..]), headers), (None, Some(&b"a value too long"[..]), headers)];
        let set = batch(10, &records, 1_764_000_000_000);
        let outcome = fetch(&hops).run(raw(10, 12, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 12 });
        assert_eq!(out.stored.len(), 1);
        assert_eq!((out.stored[0].0.as_slice(), out.stored[0].1.headers.len()), (&b"v0"[..], 0));
        assert_eq!(out.stored[0].1.key.as_deref(), Some("k"));
        // one whose value does not fit alone is a dead letter
        assert_eq!((out.letters.len(), tally.refused), (1, 1));
        let hops = hops.0.lock().unwrap();
        assert_eq!(hops[0].2, ["header x-sig (no room on the bus beside the value)"]);
    }

    // A refusal that may clear holds the partition at that record: no commit
    // past it, and what was stored after it is counted out of its order.
    #[test]
    fn a_refusal_that_may_clear_holds_the_partition_there() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(12, false)], ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally, &mut Skips::default());
        let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
        assert_eq!(next, 12);
        assert!(reason.contains("maximum messages exceeded"), "{reason}");
        assert!(out.letters.is_empty());
        assert_eq!(tally.out_of_order, 2);
        // sent again from there: the stream holds 13 and 14, and drops them
        let mut again = Fake { copies: vec![13, 14], ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(12, 15, five()), &mut again, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!((again.stored.len(), tally.duplicates, tally.out_of_order), (1, 2, 0));
    }

    // Tried again from the record it holds at, a partition sends that record
    // and not the ones behind it that the stream has: each is sent once,
    // counted out of order once, and gets its hop in its turn.
    #[test]
    fn what_is_stored_behind_a_held_record_is_not_sent_again() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(11, false), (13, false)], copies: vec![14], ..Fake::default() };
        let (mut tally, mut skips) = (Tally::default(), Skips::default());
        let mut from = 10;
        let mut sent = |out: &mut Fake, tally: &mut Tally| {
            let sent_before = out.stored.len();
            let outcome = fetch(&hops).run(raw(from, 15, five()), out, tally, &mut skips);
            let offsets: Vec<i64> = out.stored[sent_before..].iter().map(|(_, e)| offset_of(e)).collect();
            if let Outcome::Held { next, .. } = outcome {
                from = next;
            }
            (outcome, offsets)
        };
        let (outcome, stored) = sent(&mut out, &mut tally);
        assert!(matches!(outcome, Outcome::Held { next: 11, .. }), "{outcome:?}");
        assert_eq!(stored, [10, 12]);
        let (outcome, stored) = sent(&mut out, &mut tally);
        assert!(matches!(outcome, Outcome::Held { next: 11, .. }), "{outcome:?}");
        assert_eq!(stored, [] as [i64; 0]);
        // 11 is taken, 13 is not yet
        out.refuse.remove(0);
        let (outcome, stored) = sent(&mut out, &mut tally);
        assert!(matches!(outcome, Outcome::Held { next: 13, .. }), "{outcome:?}");
        assert_eq!(stored, [11]);
        out.refuse.clear();
        let (outcome, stored) = sent(&mut out, &mut tally);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!(stored, [13]);
        assert_eq!((tally.out_of_order, tally.duplicates), (1, 1));
        // one hop for each record stored, in order; the others say what held
        let said = hops.0.lock().unwrap();
        let stored: Vec<&str> = said.iter().filter(|hop| hop.0.is_none()).filter_map(|hop| hop.1.as_deref()).collect();
        assert_eq!(stored.len(), 5, "{stored:?}");
        assert!(stored.iter().zip(10..).all(|(said, offset)| said.ends_with(&format!("@{offset}"))), "{stored:?}");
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
        let outcome = fetch(&hops).run(raw(11, 15, five()), &mut Down(Fake::default()), &mut Tally::default(), &mut Skips::default());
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
        let outcome = fetch(&hops).run(raw(0, n as i64, batch(0, &records, 1)), &mut out, &mut Tally::default(), &mut Skips::default());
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
        assert_eq!(fetch(&hops).run(raw(7, 8, set), &mut out, &mut Tally::default(), &mut Skips::default()), Outcome::Done { next: 8 });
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
        assert_eq!(fetch(&recorded).run(raw(3, 4, set), &mut out, &mut Tally::default(), &mut Skips::default()), Outcome::Done { next: 4 });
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

    /// One record a batch at each offset given, `v<offset>` its value.
    fn valid(base: i64, n: i64) -> Vec<u8> {
        let v: Vec<Vec<u8>> = (base..base + n).map(|i| format!("v{i}").into_bytes()).collect();
        let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
            v.iter().map(|v| (None, Some(v.as_slice()), &[][..])).collect();
        batch(base, &records, 1)
    }

    /// A batch of one record at `base` whose header says `delta + 1`
    /// records: the delta is under the CRC, which then fails, as a byte
    /// rewritten on a broker's disk leaves it.
    fn hinting(base: i64, delta: i32) -> Vec<u8> {
        let mut b = valid(base, 1);
        b[23..27].copy_from_slice(&delta.to_be_bytes());
        b
    }

    fn values(out: &Fake) -> Vec<String> {
        out.stored.iter().map(|(p, _)| String::from_utf8(p.clone()).unwrap()).collect()
    }

    fn letter(out: &Fake, n: usize) -> (String, String) {
        let from = &out.letters[n].2;
        let field = |name: &str| from.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone()).unwrap_or_default();
        (field("first_offset"), field("last_offset"))
    }

    fn at_cap() -> Skips {
        Skips { at_cap: true, ..Skips::default() }
    }

    // Rule 4: the batches after one it cannot read are read in the same
    // response. The skip goes up to the first of them, whose CRC holds, and
    // the letter gives the offsets exactly; the hint (40 records, under a CRC
    // that fails) is not followed. The review of #96 lost offsets 11 to 50
    // here under one letter that said "last unknown".
    #[test]
    fn the_batches_after_one_it_cannot_read_are_read() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let set = [hinting(10, 40), valid(11, 5), valid(16, 5)].concat();
        let outcome = fetch(&hops).run(raw(10, 100, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 21 });
        assert_eq!(values(&out), (11..21).map(|i| format!("v{i}")).collect::<Vec<_>>());
        assert_eq!(out.letters.len(), 1);
        assert_eq!(letter(&out, 0), ("10".into(), "10".into()));
        assert!(out.letters[0].0.contains("CRC"), "{}", out.letters[0].0);
        assert_eq!((tally.batches_refused, tally.lost), (1, 0));
        assert!(hops.0.lock().unwrap()[0].3, "the hop says dead-lettered");
    }

    // Rule 4, met again: a broker finds a batch by the last offset its header
    // gives (Kafka 3.x), so the bad batch comes first again for an offset
    // after it, with the batches it already read. It is passed over: no
    // second letter, no skip. The review of #96 lost one readable record per
    // fetch here, in silence.
    #[test]
    fn a_batch_met_again_behind_the_cursor_is_passed_over() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let mut skips = Skips::default();
        let set = [hinting(10, i32::MAX), valid(11, 5), valid(16, 2)].concat();
        let first = fetch(&hops).run(raw(10, 18, set.clone()), &mut out, &mut tally, &mut skips);
        assert_eq!(first, Outcome::Done { next: 18 });
        assert_eq!(letter(&out, 0), ("10".into(), "10".into()));
        // from 13, and from 18: the same batch first
        let again = fetch(&hops).run(raw(13, 18, set.clone()), &mut out, &mut tally, &mut skips);
        assert_eq!(again, Outcome::Done { next: 18 });
        assert_eq!(values(&out)[7..], ["v13", "v14", "v15", "v16", "v17"]);
        let caught_up = fetch(&hops).run(raw(18, 18, set), &mut out, &mut tally, &mut skips);
        assert_eq!(caught_up, Outcome::Done { next: 18 });
        assert_eq!((out.letters.len(), tally.batches_refused, tally.lost), (1, 1, 0));
        // a restart forgets the letters: behind the cursor all the same
        let set = [hinting(10, i32::MAX), valid(11, 5), valid(16, 2), valid(18, 1)].concat();
        let restarted = fetch(&hops).run(raw(18, 19, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(restarted, Outcome::Done { next: 19 });
        assert_eq!((out.letters.len(), tally.lost), (1, 0));
    }

    // Rule 4, nothing it can read after the batch: fetched again at the
    // frame cap, then the hint below the high watermark, the letter saying
    // the last offset is unknown, and every offset skipped past the first
    // counted lost. A hint at or past the high watermark: one offset on.
    #[test]
    fn with_nothing_readable_after_it_the_hint_below_the_high_watermark_is_counted() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let mut skips = Skips::default();
        let outcome = fetch(&hops).run(raw(10, 100, hinting(10, 4)), &mut out, &mut tally, &mut skips);
        assert_eq!(outcome, Outcome::Again { next: 10 });
        assert!(out.letters.is_empty(), "no letter before the cap");
        skips.at_cap = true;
        let outcome = fetch(&hops).run(raw(10, 100, hinting(10, 4)), &mut out, &mut tally, &mut skips);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!(letter(&out, 0), ("10".into(), "unknown: its CRC fails".into()));
        assert_eq!((tally.batches_refused, tally.lost), (1, 4));
        assert!(!skips.at_cap, "the cap is for one fetch");

        // met again from 15, still nothing after it, even at the cap: no
        // second letter, no further skip
        let again = fetch(&hops).run(raw(15, 100, hinting(10, 4)), &mut out, &mut tally, &mut skips);
        assert_eq!(again, Outcome::Again { next: 15 });
        skips.at_cap = true;
        let again = fetch(&hops).run(raw(15, 100, hinting(10, 4)), &mut out, &mut tally, &mut skips);
        assert_eq!(again, Outcome::Done { next: 15 });
        assert_eq!((out.letters.len(), tally.lost), (1, 4));
        // then a batch after it: the offsets up to it are counted, since no
        // letter gave them exactly
        let set = [hinting(10, 4), valid(17, 1)].concat();
        let after = fetch(&hops).run(raw(15, 100, set), &mut out, &mut tally, &mut skips);
        assert_eq!(after, Outcome::Done { next: 18 });
        assert_eq!((out.letters.len(), tally.lost), (1, 6));

        // a hint at the high watermark, and past it: one offset on
        for hint in [90, i32::MAX] {
            let mut out = Fake::default();
            let mut tally = Tally::default();
            let outcome = fetch(&hops).run(raw(10, 100, hinting(10, hint)), &mut out, &mut tally, &mut at_cap());
            assert_eq!(outcome, Outcome::Done { next: 11 }, "hint {hint}");
            assert_eq!(letter(&out, 0), ("10".into(), "unknown: its CRC fails".into()));
            assert_eq!(tally.lost, 0);
        }
        // a hint just below it: up to the high watermark, never past it
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 100, hinting(10, 89)), &mut Fake::default(), &mut tally, &mut at_cap());
        assert_eq!(outcome, Outcome::Done { next: 100 });
        assert_eq!(tally.lost, 89);
    }

    // Offsets a log cannot have (amendment B): a batch at the high watermark
    // that starts at the cursor is one the log took while the broker read,
    // after it read the high watermark, and the next fetch reads it. Nothing
    // is lettered, and nothing at or past the high watermark is stored.
    #[test]
    fn a_batch_appended_while_the_broker_read_is_left_for_the_next_fetch() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let set = [valid(3, 2), valid(5, 2)].concat();
        let outcome = fetch(&hops).run(raw(3, 5, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 5 });
        assert_eq!(values(&out), ["v3", "v4"]);
        let outcome = fetch(&hops).run(raw(5, 5, valid(5, 2)), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 5 });
        assert_eq!((out.letters.len(), out.stored.len(), tally.outside_log), (0, 2, 0));
    }

    // Any other batch whose offsets a log cannot have holds the partition at
    // the cursor, with no skip, and is dead-lettered once: the review of #96
    // stored two records under offsets 1,000,000 and 1,000,001, in a
    // partition whose high watermark was 5, and moved on to 1,000,002.
    #[test]
    fn a_batch_whose_offsets_the_log_cannot_have_holds_the_partition() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let mut skips = Skips::default();
        for _ in 0..3 {
            let outcome = fetch(&hops).run(raw(3, 5, valid(1_000_000, 2)), &mut out, &mut tally, &mut skips);
            let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
            assert_eq!(next, 3);
            assert!(reason.contains("the log does not have"), "{reason}");
        }
        assert!(out.stored.is_empty());
        assert_eq!((out.letters.len(), tally.outside_log, tally.batches_refused), (1, 1, 0));
        let (_, _, from) = &out.letters[0];
        assert!(from.contains(&("held_at".into(), "3".into())), "{from:?}");
        // at the high watermark, but past the cursor
        let outcome = fetch(&hops).run(raw(3, 5, valid(5, 1)), &mut Fake::default(), &mut Tally::default(), &mut Skips::default());
        assert!(matches!(outcome, Outcome::Held { next: 3, .. }), "{outcome:?}");
        // back: a batch that does not start past the one before it. The
        // records before it are stored, and the partition holds after them
        let mut out = Fake::default();
        let set = [valid(5, 3), valid(7, 1), valid(9, 1)].concat();
        let outcome = fetch(&hops).run(raw(5, 20, set), &mut out, &mut Tally::default(), &mut Skips::default());
        assert!(matches!(outcome, Outcome::Held { next: 8, .. }), "{outcome:?}");
        assert_eq!(values(&out), ["v5", "v6", "v7"]);
        assert!(out.letters[0].0.contains("do not come after the batch before it"), "{}", out.letters[0].0);
    }

    /// The batch with its length field, outside the CRC, set to `len`.
    fn with_len(mut b: Vec<u8>, len: i32) -> Vec<u8> {
        b[8..12].copy_from_slice(&len.to_be_bytes());
        b
    }

    // Rule 4: a batch the partition has no letter of gets one, from the
    // cursor, even when it starts before the cursor: after a restart, with a
    // cursor inside a batch the process never met, or with a first offset
    // rewritten below the cursor. The review of #96 counted those offsets
    // lost, with no letter, and the hold message said "dead-lettered".
    #[test]
    fn a_batch_never_lettered_gets_a_letter_from_the_cursor() {
        let hops = Hops::default();
        // the cursor inside a batch whose CRC fails, a batch after it
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let set = [corrupt(valid(0, 5)), valid(5, 2)].concat();
        let outcome = fetch(&hops).run(raw(2, 7, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 7 });
        assert_eq!(values(&out), ["v5", "v6"]);
        assert_eq!(letter(&out, 0), ("2".into(), "4".into()));
        assert_eq!((out.letters.len(), tally.batches_refused, tally.lost), (1, 1, 0));
        // a first offset rewritten below the cursor, outside the CRC
        for base in [3, -7] {
            let mut out = Fake::default();
            let mut tally = Tally::default();
            let set = [corrupt(valid(base, 1)), valid(15, 1)].concat();
            let outcome = fetch(&hops).run(raw(10, 16, set), &mut out, &mut tally, &mut Skips::default());
            assert_eq!(outcome, Outcome::Done { next: 16 }, "base {base}");
            assert_eq!(letter(&out, 0), ("10".into(), "14".into()), "base {base}");
            assert_eq!((out.letters.len(), tally.lost), (1, 0), "base {base}");
        }
        // with nothing after it: at the cap, a letter for the cursor, which
        // a restart into the hold of a batch that ends its segment meets
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(3, 9, hinting(2, i32::MAX)), &mut out, &mut tally, &mut at_cap());
        assert_eq!(outcome, Outcome::Done { next: 4 });
        assert_eq!(letter(&out, 0), ("3".into(), "unknown: its CRC fails".into()));
        assert_eq!(tally.lost, 0);
    }

    // The first batch of a response whose length field goes past it: since
    // fetch v3 a broker sends the first batch whole, so the field is wrong,
    // and where the batch ends is not known. The partition holds at the
    // cursor, the batch dead-lettered once, and no fetch fails. The review
    // of #96 saw every fetch fail, and the partition go from one instance to
    // the next.
    #[test]
    fn a_first_batch_whose_length_goes_past_the_response_holds_the_partition() {
        let hops = Hops::default();
        let whole = valid(10, 1);
        let longer = i32::try_from(whole.len() - 12 + 10).unwrap();
        // past the batch after it, and its bytes only, its CRC holding
        let cases = [
            ([with_len(whole.clone(), 10_000), valid(11, 2)].concat(), "unknown"),
            ([with_len(whole.clone(), i32::MAX), valid(11, 2)].concat(), "unknown"),
            (with_len(whole.clone(), longer), "10"),
        ];
        for (set, last) in cases {
            let mut out = Fake::default();
            let mut tally = Tally::default();
            let mut skips = Skips::default();
            for _ in 0..3 {
                let outcome = fetch(&hops).run(raw(10, 13, set.clone()), &mut out, &mut tally, &mut skips);
                let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
                assert_eq!(next, 10);
                assert!(reason.contains("its length field gives"), "{reason}");
            }
            assert!(out.stored.is_empty());
            assert_eq!((out.letters.len(), tally.batches_refused, tally.lost), (1, 1, 0));
            assert_eq!(letter(&out, 0), ("10".into(), last.into()));
            let (_, _, from) = &out.letters[0];
            assert!(from.contains(&("held_at".into(), "10".into())), "{from:?}");
        }
        // after a readable batch: the batch is the broker's cut, the records
        // before it stored, and the next fetch meets it first
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let mut skips = Skips::default();
        let set = [valid(9, 1), with_len(whole.clone(), 10_000), valid(11, 2)].concat();
        let outcome = fetch(&hops).run(raw(9, 13, set), &mut out, &mut tally, &mut skips);
        assert_eq!(outcome, Outcome::Done { next: 10 });
        let set = [with_len(whole, 10_000), valid(11, 2)].concat();
        let outcome = fetch(&hops).run(raw(10, 13, set), &mut out, &mut tally, &mut skips);
        assert!(matches!(outcome, Outcome::Held { next: 10, .. }), "{outcome:?}");
        assert_eq!((values(&out), out.letters.len()), (vec!["v9".to_string()], 1));
    }

    // A frame shorter than any batch, 61 bytes, has no CRC to check: its
    // letter says the last offset is unknown, and not that a CRC failed.
    #[test]
    fn a_frame_shorter_than_any_batch_names_no_crc() {
        let hops = Hops::default();
        for len in [-1, 0, 10, 48] {
            let mut out = Fake::default();
            let set = [with_len(valid(10, 1), len), valid(11, 2)].concat();
            let outcome = fetch(&hops).run(raw(10, 13, set), &mut out, &mut Tally::default(), &mut at_cap());
            assert_eq!(outcome, Outcome::Done { next: 11 }, "length {len}");
            assert_eq!(letter(&out, 0), ("10".into(), "unknown".into()), "length {len}");
        }
    }

    // A compacted topic has gaps between its batches: no reason for a letter.
    #[test]
    fn a_gap_between_batches_is_no_reason_for_a_letter() {
        let hops = Hops::default();
        let mut out = Fake::default();
        let mut tally = Tally::default();
        let set = [valid(5, 1), valid(9, 2), valid(30, 1)].concat();
        let outcome = fetch(&hops).run(raw(5, 31, set), &mut out, &mut tally, &mut Skips::default());
        assert_eq!(outcome, Outcome::Done { next: 31 });
        assert_eq!(values(&out), ["v5", "v9", "v10", "v30"]);
        assert_eq!((out.letters.len(), tally.lost), (0, 0));
    }

    // The dead letter comes before the move past what it holds (ADR-0044,
    // point 3): when it cannot be parked, the partition holds there, and
    // nothing past it is committed.
    #[test]
    fn a_letter_that_cannot_be_parked_holds_the_partition() {
        let hops = Hops::default();
        let mut out = Fake { refuse: vec![(12, true)], unparked: true, ..Fake::default() };
        let mut tally = Tally::default();
        let outcome = fetch(&hops).run(raw(10, 15, five()), &mut out, &mut tally, &mut Skips::default());
        let Outcome::Held { next, reason } = outcome else { panic!("{outcome:?}") };
        assert_eq!(next, 12);
        assert!(reason.contains("could not be parked"), "{reason}");
        assert_eq!(tally.refused, 0);
        // a batch it cannot read: held at the offset fetched
        let mut out = Fake { unparked: true, ..Fake::default() };
        let mut tally = Tally::default();
        let mut skips = at_cap();
        let outcome = fetch(&hops).run(raw(10, 100, corrupt(five())), &mut out, &mut tally, &mut skips);
        assert!(matches!(outcome, Outcome::Held { next: 10, .. }), "{outcome:?}");
        assert_eq!(tally.batches_refused, 0);
        // and parks it at the next try
        let mut out = Fake::default();
        let mut skips = at_cap();
        let outcome = fetch(&hops).run(raw(10, 100, corrupt(five())), &mut out, &mut tally, &mut skips);
        assert_eq!(outcome, Outcome::Done { next: 15 });
        assert_eq!((out.letters.len(), tally.batches_refused), (1, 1));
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
        // its CRC holds: its offsets are exact, and nothing is lost
        let mut tally = Tally::default();
        assert_eq!(f.run(raw, &mut out, &mut tally, &mut Skips::default()), Outcome::Done { next: 4 });
        assert!(out.letters[0].0.contains("VEJAS_KAFKA_DECODE_BYTES"), "{}", out.letters[0].0);
        assert_eq!(letter(&out, 0), ("3".into(), "3".into()));
        assert_eq!((tally.batches_refused, tally.lost), (1, 0));
    }
}
