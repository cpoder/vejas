//! What one fetch takes while it decodes and publishes, measured (ADR-0044,
//! rule 5): the `N·(B + S + max(P + 4 MiB, 2K + m))` term of the driver's
//! bound, one permit's share, for the inputs that reach each of its parts.
//! The heap of this thread is counted by a counting allocator, the process's
//! for every test of the runtime, which counts only while a measure runs.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::Write;

use bytes::Bytes;
use rskafka::client::partition::RawFetch;
use vejas_connector::envelope::Envelope;
use vejas_connector::{bus, trace, HopEvent, Host};

use super::mapping::Mapping;
use super::publish::tests::{records_body, sealed};
use super::publish::{Fetch, Out, Outcome, Skips, Tally, CHUNK_BYTES};

struct Counting;

thread_local! {
    /// What this thread allocated less what it freed since its measure
    /// began, and the peak of that; none when no measure runs.
    static HELD: Cell<Option<(isize, isize)>> = const { Cell::new(None) };
}

fn count(bytes: isize) {
    // a thread being torn down counts nothing
    let _ = HELD.try_with(|held| {
        if let Some((now, peak)) = held.get() {
            let now = now + bytes;
            held.set(Some((now, peak.max(now))));
        }
    });
}

fn signed(n: usize) -> isize {
    isize::try_from(n).unwrap_or(isize::MAX)
}

// SAFETY: each call is the system allocator's, with the same arguments
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            count(signed(layout.size()));
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            count(signed(layout.size()));
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
        count(-signed(layout.size()));
    }

    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, layout, new_size) };
        if !q.is_null() {
            count(signed(new_size) - signed(layout.size()));
        }
        q
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Run `f`, and give what it returned and the most the heap held, on this
/// thread, above what it held before.
fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    HELD.with(|held| held.set(Some((0, 0))));
    let out = f();
    let (_, peak) = HELD.with(|held| held.take()).expect("a measure runs");
    (out, usize::try_from(peak).unwrap_or(0))
}

const MIB: usize = 1 << 20;
/// The defaults: the decode budget, FETCH_MAX_BYTES, the bus's largest
/// message.
const B: usize = 32 * MIB;
const F: usize = MIB;
const M: usize = MIB;

/// The bus as the heap sees it: a chunk's publishes held, each payload
/// shared with its record, the headers the client builds copied; at the
/// confirm, all of it written once more into one buffer, as the client
/// writes its own, then let go.
#[derive(Default)]
struct Sending {
    held: Vec<(Bytes, Envelope)>,
    sent: usize,
}

impl Out for Sending {
    fn hold(&mut self, payload: Bytes, _: &trace::Context, envelope: &Envelope) -> Result<(), String> {
        if payload.len() > M {
            return Err(format!("{} bytes is over the server's limit of {M}", payload.len()));
        }
        self.held.push((payload, envelope.clone()));
        Ok(())
    }
    fn confirm(&mut self) -> Result<bus::Answered, String> {
        let size: usize = self
            .held
            .iter()
            .map(|(payload, e)| payload.len() + 128 + e.headers.iter().map(|(n, v)| n.len() + v.len() + 4).sum::<usize>())
            .sum();
        let mut buffer: Vec<u8> = Vec::with_capacity(size);
        for (payload, envelope) in self.held.drain(..) {
            for (name, value) in &envelope.headers {
                buffer.extend(name.as_bytes());
                buffer.extend(value.as_bytes());
            }
            buffer.extend(envelope.id.as_deref().unwrap_or_default().as_bytes());
            buffer.extend(&payload[..]);
            self.sent += 1;
        }
        drop(buffer);
        Ok(bus::Answered::default())
    }
    fn dead_letter(&mut self, _: &str, _: usize, _: &[(&str, &str)]) -> Result<(), String> {
        Ok(())
    }
}

/// A trace record that takes nothing: what it keeps is no part of a fetch.
struct Quiet;

impl Host for Quiet {
    fn observing(&self) -> bool {
        false
    }
    fn hop(&self, _: HopEvent<'_>) {}
}

/// The heap one fetch of `set` takes, from the decode to its last confirm.
fn measured(set: Vec<u8>, records: usize) -> (usize, usize) {
    let r = set.len();
    let raw = RawFetch::from_record_set("orders", 0, 0, records as i64, set, B);
    let fetch = Fetch {
        mapping: Mapping { unit: "connector:orders_in", topic: "orders", partition: 0, time_field: None },
        subject: "vx.orders.in",
        host: &Quiet,
        decode_bytes: B,
    };
    let mut out = Sending::default();
    let (outcome, peak) = peak(|| fetch.run(raw, &mut out, &mut Tally::default(), &mut Skips::default()));
    assert_eq!(outcome, Outcome::Done { next: records as i64 });
    assert_eq!(out.sent, records);
    (r, peak)
}

/// The bound of the driver's doc, one permit's share, with the defaults:
/// `B + S + max(P, 2K + m)`, where `P` is what the codec's decoder holds
/// (for zstd, its history and its 4 MiB of tables), and `S` 80 bytes a
/// batch.
fn bound(p: usize, batches: usize) -> usize {
    B + 80 * batches + p.max(2 * CHUNK_BYTES + M)
}

/// zstd: a history of the budget at most, and its tables.
const P_ZSTD: usize = B + 4 * MIB;
/// LZ4 with linked blocks of 4 MiB: a block in, and two blocks and the 64
/// KiB window out (lz4_flex's `FrameDecoder`).
const P_LZ4: usize = 3 * 4 * MIB + (64 << 10);

fn say(input: &str, r: usize, peak: usize, bound: usize) {
    let mib = |n: usize| n as f64 / MIB as f64;
    eprintln!("kafka-in memory, {input}: response {:.2} MiB, peak {:.2} MiB, bound {:.2} MiB", mib(r), mib(peak), mib(bound));
    assert!(peak <= bound, "{input}: {peak} bytes, past {bound}");
}

fn varied(n: usize, len: usize) -> Vec<u8> {
    // a value that compresses as an event does, not as a run of one byte
    (0..len).map(|i| b"0123456789abcdef{}\":,"[(i * 7 + n * 13) % 21]).collect()
}

/// A zstd frame of raw blocks that declares a window of `1 << log` bytes.
fn zstd_frame(content: &[u8], log: u8) -> Vec<u8> {
    let mut frame = vec![0x28, 0xB5, 0x2F, 0xFD, 0x00, (log - 10) << 3];
    let blocks: Vec<&[u8]> = content.chunks(128 << 10).collect();
    for (i, block) in blocks.iter().enumerate() {
        let last = u32::from(i + 1 == blocks.len());
        let header = (block.len() as u32) << 3 | last;
        frame.extend(&header.to_le_bytes()[..3]);
        frame.extend(*block);
    }
    frame
}

// A zstd batch whose records take the budget, in a frame that declares a
// window of 128 MiB, as the Java producer declares at level 22: the history
// is the P term, which the client bounds by the budget left (patch B1).
#[test]
fn a_zstd_batch_at_the_budget_stays_within_the_bound() {
    let n = 1900;
    let values: Vec<Vec<u8>> = (0..n).map(|i| varied(i, 16 << 10)).collect();
    let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
        values.iter().map(|v| (Some(&b"k"[..]), Some(v.as_slice()), &[][..])).collect();
    let set = sealed(0, 4, n, 1, &zstd_frame(&records_body(&records), 27));
    drop(records);
    drop(values);
    let (r, peak) = measured(set, n);
    say("zstd, 1,900 records of 16 KiB, a 128 MiB window", r, peak, bound(P_ZSTD, 1));
}

// Records with nothing in them, as many as the budget takes: the records'
// own structs, 7 bytes each on the wire.
#[test]
fn empty_records_filling_the_budget_stay_within_the_bound() {
    let n = 330_000;
    let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> = vec![(None, Some(&b""[..]), &[][..]); n];
    let set = sealed(0, 0, n, 1, &records_body(&records));
    drop(records);
    let (r, peak) = measured(set, n);
    say("330,000 empty records", r, peak, bound(0, 1));
}

// Records at the envelope's bound: 64 headers and 16 KiB of names and
// values each, which the bus copies into the headers it sends.
#[test]
fn records_at_the_header_bound_stay_within_the_bound() {
    let n = 1500;
    let values: Vec<Vec<u8>> = (0..64).map(|i| varied(i, 252)).collect();
    let names: Vec<String> = (0..64).map(|i| format!("h{i:02}")).collect();
    let headers: Vec<(&str, &[u8])> = names.iter().map(String::as_str).zip(values.iter().map(Vec::as_slice)).collect();
    let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
        vec![(Some(&b"k"[..]), Some(&br#"{"id":7}"#[..]), headers.as_slice()); n];
    let set = sealed(0, 0, n, 1, &records_body(&records));
    drop(records);
    let (r, peak) = measured(set, n);
    say("1,500 records of 64 headers, 16 KiB", r, peak, bound(0, 1));
}

// LZ4 with linked blocks of 4 MiB, as the Java producer can write them: the
// decoder holds a block and the history it links to.
#[test]
fn an_lz4_batch_of_linked_4_mib_blocks_stays_within_the_bound() {
    let n = 28_000;
    let values: Vec<Vec<u8>> = (0..n).map(|i| varied(i, 1024)).collect();
    let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> =
        values.iter().map(|v| (Some(&b"k"[..]), Some(v.as_slice()), &[][..])).collect();
    let info = lz4_flex::frame::FrameInfo::new()
        .block_size(lz4_flex::frame::BlockSize::Max4MB)
        .block_mode(lz4_flex::frame::BlockMode::Linked);
    let mut encoder = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
    encoder.write_all(&records_body(&records)).unwrap();
    let set = sealed(0, 3, n, 1, &encoder.finish().unwrap());
    drop(records);
    drop(values);
    let (r, peak) = measured(set, n);
    say("LZ4, 28,000 records of 1 KiB, linked 4 MiB blocks", r, peak, bound(P_LZ4, 1));
}

// FETCH_MAX_BYTES of the smallest batches: the S term, 80 bytes a batch of
// 61 bytes at least.
#[test]
fn a_response_of_small_batches_stays_within_the_bound() {
    let one = sealed(0, 0, 1, 1, &records_body(&[(None, None, &[][..])]));
    let n = F / one.len();
    let mut set = Vec::with_capacity(n * one.len());
    for i in 0..n {
        set.extend(sealed(i as i64, 0, 1, 1, &records_body(&[(None, None, &[][..])])));
    }
    let (r, peak) = measured(set, n);
    say(&format!("{n} batches of one record"), r, peak, bound(0, n));
}

/// The heap held once `f` returns, and its peak while it ran.
fn held_and_peak<T>(f: impl FnOnce() -> T) -> (T, isize, usize) {
    HELD.with(|held| held.set(Some((0, 0))));
    let out = f();
    let (now, peak) = HELD.with(|held| held.take()).expect("a measure runs");
    (out, now, usize::try_from(peak).unwrap_or(0))
}

/// One record whose only header stays in Kafka: its name `name_len` bytes
/// of `byte`, its value `value`.
fn one_header_left_in_kafka(unit: &str, byte: u8, name_len: usize, value: &[u8], host: &dyn Host) -> (Outcome, isize, usize) {
    let name = String::from_utf8(vec![byte; name_len]).unwrap();
    let headers: Vec<(&str, &[u8])> = vec![(name.as_str(), value)];
    let records: Vec<(Option<&[u8]>, Option<&[u8]>, &[(&str, &[u8])])> = vec![(None, Some(&b"{}"[..]), headers.as_slice())];
    let set = sealed(0, 0, 1, 1, &records_body(&records));
    drop(records);
    drop(headers);
    drop(name);
    let raw = RawFetch::from_record_set("orders", 0, 0, 1, set, B);
    let fetch = Fetch {
        mapping: Mapping { unit, topic: "orders", partition: 0, time_field: None },
        subject: "vx.orders.in",
        host,
        decode_bytes: B,
    };
    let mut out = Sending::default();
    held_and_peak(|| fetch.run(raw, &mut out, &mut Tally::default(), &mut Skips::default()))
}

// The review of #96: a header name of 30 MiB that stays in Kafka took 556
// MiB to say so (control bytes, escaped), 90 MiB as a plain name, and the
// events ring kept 150 MiB. The hop names it cut at 64 bytes.
#[test]
fn a_header_name_of_30_mib_left_in_kafka_stays_within_the_bound() {
    let bound = bound(0, 1);
    let (outcome, _, peak) = one_header_left_in_kafka("connector:orders_in", 1, 30 << 20, b"v", &Quiet);
    assert_eq!(outcome, Outcome::Done { next: 1 });
    say("a header name of 30 MiB of control bytes", 30 << 20, peak, bound);
    let (outcome, _, peak) = one_header_left_in_kafka("connector:orders_in", b'a', 30 << 20, &[0xff], &Quiet);
    assert_eq!(outcome, Outcome::Done { next: 1 });
    say("a header name of 30 MiB, a binary value", 30 << 20, peak, bound);
    // through the runtime's host: the events ring keeps the hop
    let unit = "connector:memory_name_in";
    let host = crate::connectors::host();
    let (outcome, _, peak) = one_header_left_in_kafka(unit, 1, 30 << 20, b"v", host.as_ref());
    assert_eq!(outcome, Outcome::Done { next: 1 });
    say("a header name of 30 MiB, the runtime's host", 30 << 20, peak, bound);
    let ring = crate::events_json(Some(unit));
    assert!(ring.len() < 2048, "the ring keeps {} bytes: {}", ring.len(), &ring[..ring.len().min(600)]);
    assert!(ring.contains("(31457280 bytes) (not a header the bus takes)"), "{ring}");
}

// A header name that is not UTF-8 fails with the name inside its error.
// Kept with each batch set aside after the budget took the batch's bytes
// back, eight such batches held eight names at once; a batch set aside keeps
// the error's text.
#[test]
fn batches_set_aside_hold_none_of_their_records() {
    let (n, name_len) = (8, 8 * MIB);
    let mut set = Vec::new();
    for i in 0..n {
        let name = "x".repeat(name_len);
        let headers: Vec<(&str, &[u8])> = vec![(name.as_str(), &b"v"[..])];
        let mut body = records_body(&[(None, Some(&b"{}"[..]), headers.as_slice())]);
        // the name, before its value's length and its value
        let end = body.len() - 2;
        body[end - name_len..end].fill(0xff);
        let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
        encoder.write_all(&body).unwrap();
        set.extend(sealed(i, 3, 1, 1, &encoder.finish().unwrap()));
    }
    let r = set.len();
    let raw = RawFetch::from_record_set("orders", 0, 0, n, set, B);
    let fetch = Fetch {
        mapping: Mapping { unit: "connector:orders_in", topic: "orders", partition: 0, time_field: None },
        subject: "vx.orders.in",
        host: &Quiet,
        decode_bytes: B,
    };
    let mut out = Sending::default();
    let mut tally = Tally::default();
    let (outcome, peak) = peak(|| fetch.run(raw, &mut out, &mut tally, &mut Skips::default()));
    assert_eq!(outcome, Outcome::Done { next: n });
    assert_eq!((tally.batches_refused, tally.lost, out.sent), (n as u64, 0, 0));
    say("8 LZ4 batches set aside, a header name of 8 MiB each, not UTF-8", r, peak, bound(P_LZ4, n as usize));
}
