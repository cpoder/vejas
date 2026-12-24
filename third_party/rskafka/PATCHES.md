# rskafka, patched for Vejas

This is rskafka 0.6.0 as published on crates.io (2025-03-20, upstream tag
v0.6.0, commit b4800342), with the patches below. ADR-0044 explains why: the
runtime speaks Kafka itself, on a pure-Rust client that adds no C to the
build.

Every place a patch changes in the code carries a `Vejas patch` comment,
except the doc examples that patch 3 updates and the `use` lines a patch only
removes. The fork is dropped once upstream carries the patches: core/Cargo.toml
then takes rskafka from crates.io again and this directory goes.

## The patches

The numbers are those of ADR-0044, point 1.

| # | Patch | Upstream |
|---|-------|----------|
| 1 | LZ4 and zstd in pure Rust: `lz4_flex` (safe code only) and `ruzstd`, in place of the C bindings | LZ4: issue [#309], PR [#313] (both open). zstd: not offered yet |
| | LZ4 and zstd frames checked to their end, as liblz4 and libzstd checked them | goes with 1 |
| 2 | A batch the broker timed (LogAppendTime) gives its records the broker's time | not offered yet |
| 3 | Record headers as an ordered list, so a name sent twice keeps both values | not offered yet |
| | A header's name as bytes, its value null or not | not offered yet |
| | TLS to a broker given by an IPv6 address | not offered yet |
| 4 | SASL without `rsasl`: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER written in the crate, on `ring` | not offered yet |
| 5 | `Credentials` no longer prints its password | not offered yet |
| 6 | Transaction markers read, and the records of aborted transactions left out | not offered yet |
| 7 | A refused login fails at once, with the broker's reason | not offered yet |
| | Metadata up to version 12, and a topic's cluster id and topic id in `describe_topic` | not offered yet |
| | A bound on what one fetch decodes | to report privately first |
| | A fetch's request and its decode apart | not offered yet |
| | A fetch's records handed out one at a time | not offered yet |
| | A refused batch gives the high watermark and its size | goes with the bound |
| | No request asks the broker to create a topic; the partitions of one topic | not offered yet |
| | A partition added after the client was built is found | not offered yet |
| | A cached leader that no longer holds is dropped | on upstream main: [#303] |
| | The reading goes on past a batch it cannot read, which keeps no record bytes | not offered yet |
| | Offsets a log cannot have, set aside | goes with the one above |
| | A first batch whose length field goes past the response, set aside | goes with the one above |
| | A broker that never answers its handshake is passed over | not offered yet |
| | A throttled answer to a produce is read, not sent again | not offered yet |
| | A raw snappy length header read as the reference decoder reads it | not offered yet |
| | SCRAM's iterations bounded at 16384, OAUTHBEARER's keys and values checked | goes with 4 |
| | `rand` 0.10 and `thiserror` 2 | on upstream main: e4127a16 and [#265] |
| | The manifest, see below | packaging only |
| | The lockfile, made from core's | packaging only |
| | A unit test no longer reads std's wording of an overflow | test only, not offered yet |

[#309]: https://github.com/influxdata/rskafka/issues/309
[#313]: https://github.com/influxdata/rskafka/pull/313
[#265]: https://github.com/influxdata/rskafka/pull/265

**1, the codecs.** `src/protocol/record.rs` and the manifest. LZ4 uses
lz4_flex's frame format with independent blocks, the only mode Kafka takes.
zstd uses ruzstd's fastest level, close to zstd's level 1, and compresses a
batch at once. The codecs bring no C: no liblz4, no libzstd, and no C
compiler for them. The build still compiles C and assembly through `cc` for
ring, which rustls brought before these patches and SASL now uses too, so
the runtime needs a C compiler for its target, as it did before.

**The frame checks.** liblz4 and libzstd refused frames that lz4_flex and
ruzstd take, so `src/protocol/record.rs` makes those checks itself.

- LZ4. lz4_flex reads an end of input where a block header should be as the
  end of the frame. A frame cut before its EndMark read as whole, and so did
  one cut before the content checksum that follows the EndMark. A reader
  between the batch and the decoder now notes when the input runs dry, which
  a whole frame never makes the decoder do, and the batch is refused, as
  liblz4's `finish` refused it. lz4_flex itself checks the header checksum
  and, when the frame declares them, the block checksums, the content size
  and the content checksum.
- zstd. ruzstd refuses a frame cut short. It reads the XXH64 content checksum
  a frame may carry but never compares it, so the reader compares it once the
  frame is read to its end, as libzstd did. A frame header may also declare
  the content size, which libzstd compared, and the bound on what a fetch
  decodes (below) compares it too. The Java producer and this client don't
  declare it, Sarama and franz-go do. ruzstd does not check a compressed
  block's literals against the 128 KiB a block may hold either, and libzstd
  did: the bound below refuses them past it.
- Both. Once the records are read, the decoder must be at the frame's end.
  Data still there refuses the batch: the frame holds more records than the
  batch header counts. In a frame without a content checksum, as the Java
  producer writes them, nothing else sees it, and the batch would read short.
  An `UnexpectedEof` there refuses the batch too, where upstream's
  `ensure_eof`, which gzip and snappy still use, reads it as the end. Only
  lz4_flex reports that error, for frames the reader above refuses first;
  ruzstd reports all its errors as `Other`.
- One frame per batch. A second frame, or a skippable frame, refuses the
  batch in both codecs. Upstream refused them in LZ4 but read them in zstd,
  where libzstd reads frame after frame. No known producer writes them: Java,
  librdkafka, Sarama and franz-go write one frame per batch.

The batch's CRC32C covers the batch from its attributes to its end, the frame
included, so these checks only catch a broken frame under a CRC computed over
it, as a producer that means harm or a proxy with a bug would send.

**2, the broker's time.** In a LogAppendTime batch, the broker sets the batch's
max timestamp and leaves the records' deltas as the producer wrote them.
`extract_records` in `src/client/partition.rs` gave each record the producer's
time all the same. Each record takes the batch's max timestamp now.

**3, the headers.** `Record::headers` was a `BTreeMap`. Kafka allows a header
name more than once, and the map kept the last value only, in its own order.
It is a `Vec<(String, Vec<u8>)>` now, in the producer's order. This changes
the public type; the doc examples in `src/client/producer.rs` and `README.md`
follow.

**A null header, a name of any bytes.** `RecordHeader` in
`src/protocol/record.rs` and `Record::headers`. A header is kept as it is on
the wire: its name as bytes, its value as `Option<Vec<u8>>`, where the length
-1 is a null value and is written back as such. A length below -1, or a
name's length below 0, is refused. The public type is
`Vec<(Vec<u8>, Option<Vec<u8>>)>`, for the records fetched and for those to
produce. A header takes 48 bytes in memory, as before. The crate has no fuzz
targets; the proptest round trip of a header draws null values and names of
any bytes.

Test. `a_null_value_and_a_name_of_any_bytes_are_kept`: a null value, an empty
one and the name `[0xe9]`, read and written back byte for byte, and the
lengths refused.

**The server's name of an IPv6 address.** `wrap_tls` in
`src/connection/transport.rs`. The name the TLS handshake checks is the
broker's address up to its last colon, without `[` and `]`: an address given
as `[::1]:9093`, or as the metadata gives it, `::1:9093`.

Test. `the_server_name_is_the_address_without_its_port_and_brackets`.

**4, SASL.** `src/connection/transport/sasl.rs` and `do_sasl` in
`src/messenger.rs`. SCRAM follows RFC 5802 and RFC 7677: the server's nonce
must extend the client's, the iteration count must be between 4096 and 16384
(see the SASL bounds below), and the exchange ends only once the server's
signature is checked,
in constant time. OAUTHBEARER follows RFC 7628 and answers a refusal with the
lone `%x01` the RFC asks for. rsasl also brought SASLprep and its Unicode
tables; the broker and its Java client do without, and so does this. One error
variant, `SaslError::Mechanism`, replaces rsasl's three.

**5, the password.** `Credentials` derived `Debug`, so `SaslConfig`'s `Debug`
printed the password. It prints `<masked>` now.

**6, transaction markers and aborted transactions.** `src/protocol/record.rs`
and `extract_records` in `src/client/partition.rs`. A broker ends each
transaction with a marker: a control batch whose one record holds the
marker's type, ABORT or COMMIT, in its key. Upstream read that type where the
record starts, from its length and attributes, so no marker a broker wrote
ever read, and a fetch that met one failed whole. Upstream also fetched with
`read_committed` and read the list of aborted transactions the broker sends,
without using it. The marker is read from the record's key now, and written as
a broker writes it. It is read as the Java consumer reads it
(`ControlRecordType.parse`): a key version above 0 is read as version 0, so an
ABORT or a COMMIT keeps its meaning, and a marker of another type is skipped.
Each new version or type is logged once for the process. Upstream refused
both, so a broker newer than the client would have made the marker of every
transaction a batch to set aside. A negative version is still refused, as Java
refuses it. A control batch with no record reads as an empty marker
(`ControlBatchRecord::Empty`), which is no ABORT, and is skipped, as the Java
consumer skips it (`containsAbortMarker`). The log cleaner leaves one when it
drops a marker's record but keeps the batch for its producer's epoch and
sequence (`RETAIN_EMPTY`). Upstream refused it, and the fetch stopped there:
the second review of #90 found one on a compacted topic a transactional
producer had written, on Kafka 4.4.0 and 3.7.2. `extract_records` uses the
list as the Java consumer does
(`CompletedFetch`): a producer joins the aborting set at the first offset of
one of its aborted transactions, its transactional batches are left out from
there, and its ABORT marker takes it out of the set again. Markers are never
handed out.

A fetch that met only markers, or only aborted records, then handed out
nothing, and a consumer that fetches next from its last record's offset plus
one would fetch the same offset forever. `PartitionClient::fetch` returns
`FetchedRecords`: the records, the high watermark and `next_offset`, past
every batch the fetch read. `fetch_records` keeps upstream's signature on top
of it. `FetchClient::fetch` returns `FetchedRecords` as well, a change to a
public trait, and `StreamConsumer` moves on from `next_offset`.

Tests. `the_transaction_markers_a_broker_writes_are_read`,
`the_records_of_aborted_transactions_are_left_out` and
`a_fetch_of_markers_only_moves_on` read two fetch responses that Apache Kafka
3.7.2 sent, kept as hex in `partition.rs`: two transactional producers and an
idempotent one (librdkafka 2.13.0), interleaved, one of them aborting then
committing. So the unit tests need no transactional producer.
`markers_of_a_newer_broker_are_read_as_the_java_consumer_reads_them` reads
hand-built markers: an ABORT and a COMMIT with newer key versions, and markers
of an unknown type. In `record.rs`,
`test_control_batch_record_newer_version_is_read_as_version_0`,
`test_control_batch_record_unknown_type_is_read`,
`test_control_batch_record_negative_version_is_refused` and
`test_an_unknown_marker_is_logged_once` replace upstream's two tests that
wanted a refusal. `test_an_empty_control_batch_is_a_marker_with_no_effect`
reads the 61 bytes Kafka 4.4.0's log cleaner wrote, and
`an_empty_control_batch_is_skipped_as_the_java_consumer_skips_it` reads
emptied markers in a fetch, one inside an aborted transaction. No test runs
against a broker: the cleaner leaves such a batch only once a transaction left
open is fenced and two cleaner passes have run, minutes that depend on its
timing. `the_stream_moves_on_past_a_fetch_of_markers_only` is in
`consumer.rs`.
Against a broker, `aborted_transactions_of_a_java_producer_are_left_out` reads
what the broker's own transactional copier wrote with random aborts
(`e2e/kafka/broker.sh`).

**7, a refused login.** `src/messenger.rs`, `src/connection.rs` and the retry
loops of `src/client/partition.rs` and `src/client/controller.rs`. Upstream
retried a refused login like any connection error until the backoff deadline,
and `BackoffConfig` has none by default: with a wrong password, the client
tried forever. The broker's reason, SaslAuthenticate's `error_message`, only
reached a `debug!` line. It goes into the error now, as
`SaslError::Refused { error, message }`. `SaslError::is_refusal` says whether
trying again gives the same answer: the broker refused, or the exchange cannot
succeed (a wrong server signature, a mechanism the broker does not enable,
OAUTHBEARER's error challenge). Such an error ends the attempts at once, in
`connect_to_a_broker_with_retry` and in the partition and controller clients,
as the Java client does (KIP-152). A request that failed on the wire, or a
token callback that failed, is retried as before. ADR-0044's point 7 also
wants a deadline: the driver sets it, through `BackoffConfig::deadline`.

Tests. `a_refused_login_gives_the_brokers_reason` in `messenger.rs`;
`a_refused_login_is_not_retried` in `connection.rs`, where a failure on the
wire is still retried; `a_refused_login_to_the_leader_is_not_retried` and
`a_refused_login_to_the_controller_is_not_retried` for the two clients.
Against a broker, `a_wrong_password_is_refused` and
`oauthbearer_with_an_expired_token_is_refused` run under a 30 s deadline and
want the refusal within 5 s, with the broker's reason.

**The bound on what one fetch decodes.** `src/protocol/record.rs`,
`src/protocol/primitives.rs` and `src/client/partition.rs`. Upstream read each
decoder to its end. The only bounds were on compressed bytes: the fetch's
`max_bytes` and the broker's `max.message.bytes`. A zstd batch of 2 KB, which
Kafka 3.7.2 took from its own console producer with default limits, came back
as a 64 MiB record, and one fetch of 1 MiB can hold hundreds of them.

Each fetch has a budget now, `ClientBuilder::max_decoded_bytes`, 64 MiB unless
set (`DEFAULT_MAX_DECODED_BYTES`). A reader between each decoder (gzip, LZ4,
snappy, zstd) and the records charges the budget each byte the decoder hands
out. Each record and each header is charged the memory it takes, 88 and 48
bytes, before its list is allocated, in an uncompressed batch too: a header
with an empty name and value is 2 bytes on the wire. Snappy decodes a whole
batch into one buffer first, so a batch whose blocks declare more than the
budget has left is refused before that buffer is allocated. A zstd frame that
declares its content size must hold that much, as libzstd checked.

The batches of a fetch are split by their length fields now
(`read_record_set`). Upstream read batches up to the first error and took any
error for the cut the broker makes at the end of a fetch: a whole batch that
could not be read ended the fetch in silence, and the consumer fetched it
again, forever. Only a batch the record set ends inside of is the broker's
cut now. A fetch stops before the batch that would go past the budget and
hands out the records before it, and `next_offset` points at that batch. A
batch that cannot be read is set aside, and the reading goes on past it
(below, "Past a batch it cannot read"). When the first batch goes past the
budget alone, or cannot be read, `fetch` fails with `Error::BatchRefused`:
the topic, the partition, the batch's first and last offsets and the reason,
`BatchRefusal::DecodeLimit { limit }`, `BatchRefusal::Malformed`,
`BatchRefusal::OffsetsOutsideLog` or `BatchRefusal::LengthPastEnd`. The last
offset is `None` when the batch's
CRC fails, since its header cannot be trusted then; `unverified_last_offset`
then gives the header's last offset as a hint, when it is above the first,
and nothing checks it. A corrupt last offset delta of `i32::MAX` points 2^31
offsets ahead (the third review of #90). Since fetch v3 the broker sends the
first batch whole, even past `max_bytes` (KIP-74), so a first batch the
record set ends inside of has a wrong length field (below, "A length field
past the response").

The budget leaves out what a decoder holds while it decodes. Snappy's buffer
holds a batch's whole output until its records are read, at most what the
budget had left. zstd keeps a history of one window, and ruzstd hands out
nothing until it holds more than a window, or the frame ends. The frame
header declares the window, up to 128 MiB in ruzstd, and the Java producer
declares 128 MiB at level 22. So a frame that declared 128 MiB and held more
had ruzstd decode 128 MiB before the budget saw a byte: 4,216 bytes on the
wire took about 192 MiB of heap whatever the budget. The second review of
#90 found it; the first bomb test declared a window of 128 KiB, and ruzstd
handed out its bytes at each block.

The window a frame declares is now cut down to what is left of the budget as
the header passes through (`FrameStart`), to the smallest window the
descriptor can declare that holds it. A frame refers back only to what it
decoded, and one that fits the budget decodes no more than what is left of
it, so the cut window decodes every frame that fits. A single-segment frame
has no window descriptor: its window is its content size, which is checked
against the budget before anything is decoded, also when ruzstd refuses the
frame as larger than 128 MiB. A key, a value or a header's name longer than
what is left of the budget is refused before anything is allocated for it.

A frame that does not fit may fail in the decoder after a cut. Two errors come
from the cut, and only these are refused as `DecodeLimit` (`short_window`): a
block within the frame's own block limit, the smaller of its window and
128 KiB, but past the cut window's; and a back-reference within the declared
window that reaches into bytes the decoder handed out. Either way the frame
decodes to more than the budget had left. ruzstd names that reference one of
two ways, as it counted more than the window or not, and both are read with
what the decoder held. Every other error is the frame's own and stays
`Malformed`. At c867074 every decoder error after a cut read as the limit: the
third review of #90 found a frame of 86 bytes, its last block of the reserved
type, refused as past the limit at every limit up to 120 MiB, and 10 of 800
fuzzed zstd frames moved from malformed to the limit. A reference past the
declared window is the frame's own error too, though ruzstd follows one a
little past it while it still holds those bytes, so such a frame may read at
a limit that leaves its window whole.

A frame that declares a window past 128 MiB is refused at every limit, before
any cut (`ZSTD_MAX_WINDOW`), as libzstd refuses it at its defaults and as
a393699 refused it. Cut, it read under a limit of 128 MiB and was refused
above (the third review of #90).

ruzstd's buffer starts empty and doubles as the frame decodes, up to `P` and
256 KiB, where `P` is the window rounded up to a power of two, and holds the
old buffer and the new one while it doubles. It doubles for the last time
before the frame hands out a byte, and the half it then holds is within what
the budget had left. ruzstd holds a whole block's output past the window,
and does not check a compressed block's literals against the 128 KiB a block
may hold: 1 MiB of literals at the window's edge made it round its buffer up
once more, to twice the window, which no frame needs. A frame with a window
of 4 MiB took 13.5 MiB that way at a budget of 4 MiB, and one with a window
of 64 MiB took 193.5 MiB at 64 MiB. `FrameStart` walks the frame's blocks
now, and refuses literals past 128 KiB as libzstd does: the frame with a
window of 4 MiB takes 6.5 MiB, refused at that block.

Measured with a counting allocator, the bomb with a window of 128 MiB now
takes 2.0, 12.5 and 96.5 MiB of heap at budgets of 1, 8 and 64 MiB, where it
took 192.5 to 198.3 MiB. A frame that declares 128 MiB and holds a few bytes
still takes a few KiB. Every zstd batch the review of step 1 kept (Java at
levels 1, 3 and 22, librdkafka, franz-go and sarama: 42 batches in 9
segments) reads the same at the least budget it fits in, its window cut in
34 of them, and is refused one byte below. These 42 and the 5 the third
review of #90 added read through the walk of the blocks.

The budget leaves out the compressed bytes too, which `max_bytes` bounds:
reading the response copies them two or three times for a moment, before
anything decodes. Upstream then copied each batch to check its CRC, and read
a value, a key, a list of records and a list of headers in blocks of 10 MiB,
which it copied into one vector once read: a fetch held its records twice for
a moment, and an uncompressed one its batch once more (the second review of
#90). A batch is read where it lies in the response now (`read_record_set`),
and each of those is allocated whole once the budget lets it through.

So while a fetch decodes, it holds the response's bytes, its records, within
`max_decoded_bytes`, its batches' own structs (see the notes for kafka-in),
and the buffer of the decoder at work. Snappy decodes a batch whole, within
what the budget had left. Java-framed snappy, as the Java producer writes
it, now decodes into one buffer of the length its chunks declare: upstream
appended each chunk to a buffer that doubled as it grew. Snappy also holds
one more copy of its batch, two while it decodes one that is not
Java-framed. An LZ4 frame holds two of its blocks, three and 64 KiB when they
are linked, whatever the budget: 0.13 MiB for the 64 KB blocks the Java
producer writes, 12 MiB for the largest, 4 MiB blocks linked. gzip holds
74 KiB. zstd holds its buffer, `P` and 256 KiB, and the decoder's tables for
a block, its sequences, its literals and its compressed bytes, 4 MiB at most.

The window is cut to what the budget had left, rounded up to a size the
descriptor can declare, an eighth more at most. So a fetch of zstd batches
takes at most `max_decoded_bytes` plus `P` plus 4 MiB, and 512 KiB in place
of 4 MiB in every frame measured. `P` is at most the budget when the budget
is a power of two, and twice the power of two below it otherwise. A fetch
then takes at most twice the budget at a power of two, and close to three
times just above one. A record of 60 MiB takes 124.3 MiB at the default
budget. A record of 65 MiB takes 193.3 MiB at a budget of 65 MiB, in process
and through the 4.4.0 broker, where the formula gives 193.5. A
single-segment frame of 66 MiB takes 194.3 MiB at 66.5 MiB, and the bomb
96.5 MiB at 33 MiB. A power of two is the budget to choose.

Measured with a counting allocator, in process, at the default budget, one
value of 60 MiB takes 60.0 MiB uncompressed (upstream 180.0), 60.1 in LZ4
(120.4), 60.1 in gzip (120.1), 60.3 in zstd as the client writes it (120.3),
124.3 in a zstd frame that declares a window of 128 MiB, and 122.8 in snappy,
Java-framed or not. Upstream took 185.6 in raw snappy, 126.8 in Java-framed
chunks of 32 KiB, and 180.8 in a chunk of 59 MiB then one of 1 MiB. 660,000
empty records in LZ4 take 55.5 MiB (113.4).

Tests, in `record.rs`: `test_the_zstd_bomb_is_refused`, the review's batch
built again (a zstd frame of repeated blocks, about 4 bytes on the wire for
each 128 KiB of value); `test_a_zstd_window_past_the_budget_is_cut_to_it`,
the second review's, with a window of 128 MiB, and two single-segment frames,
each read at three budgets with the heap counted (`test_utils::heap`);
`test_a_decoder_error_in_a_cut_window_is_the_budgets`;
`test_the_errors_a_cut_window_causes_are_the_budgets`, each error the cut
causes in frames made by hand, and the same errors past the frame's own
window, `Malformed`;
`test_a_decoder_error_the_cut_does_not_cause_is_malformed`, the third
review's frame of 86 bytes;
`test_a_window_past_128_mib_is_refused_at_every_limit`;
`test_a_zstd_frame_takes_at_most_its_limit_and_its_ring_buffer`, the formula
above against the heap;
`test_a_zstd_block_whose_literals_pass_128_kib_is_refused`;
`test_a_fetch_holds_its_records_once`, a value, a list of records and a list
of headers, with the heap counted;
`test_java_framed_snappy_decodes_into_one_buffer`;
`test_the_window_descriptor_is_cut_to_what_is_left`;
`test_java_level_22_reads_with_its_window_cut`, a batch Kafka 4.4.0's Java
producer wrote at level 22;
`test_a_batch_past_the_decode_limit_is_refused_in_each_codec`;
`test_zstd_declared_content_size_is_compared`;
`test_a_snappy_block_declaring_past_the_budget_is_refused_before_decoding`;
`test_records_and_headers_are_charged_their_size_in_memory`;
`test_the_budget_is_shared_by_the_batches_of_a_record_set`;
`test_a_whole_batch_whose_records_end_early_is_refused`;
`test_a_batch_whose_crc_fails_gives_no_last_offset`, and the hint. In
`partition.rs`: `a_batch_past_the_decode_limit_is_refused_with_its_offsets`,
`a_malformed_first_batch_is_refused_with_its_offsets` and
`a_first_batch_whose_crc_fails_is_refused_with_a_hint`.

**A fetch's request and its decode apart.** `src/client/partition.rs`.
`PartitionClient::fetch` sent the request and read the records in one call,
on the task that awaited it. `fetch_raw` sends the request now and returns a
`RawFetch`: what the broker sent, its records not read, with the offset
fetched, the high watermark and the size of the record set. `RawFetch::decode`
reads the records, within the budget, and fails as `fetch` fails for them.
The request waits on the network and the decode takes the CPU and the memory,
so kafka-in awaits the first on its partition's task and runs the second on a
thread of its own, under a bound on how many fetches decode at once. A fetch
that got no batch says so (`is_empty`) before anything decodes. `fetch` is
`fetch_raw`, then `decode`, then the list below. `RawFetch::from_record_set`
makes one from a record set a fetch did not get, for kafka-in's tests of what
a decode takes.

Tests. `a_raw_fetch_decodes_off_any_runtime_as_the_fetch_reads` decodes the
Kafka 3.7.2 transactional fetch above on a thread with no runtime, record for
record as `fetch` reads it. Against a broker,
`a_raw_fetch_decodes_on_a_thread_of_its_own`: three LZ4 records, a header
name twice among them, decoded on a thread of its own, then a fetch at the end
that waits its time and gets no batch.

**A fetch's records handed out one at a time.** `src/client/partition.rs` and
`read_record_set` in `src/protocol/record.rs`. `extract_records` moved every
record of a fetch into one list, which doubled as it grew, beside the batches
the records came from, and `read_record_set` gathered the batches in a list
that doubled too. `RawFetch::decode` gives a `DecodedFetch` now, an iterator:
each record leaves its batch as it is handed out, as a `FetchedRecord`, and a
batch's list goes once its last record is out. The aborted transactions and
the markers are left out as before (patch 6). `FetchedRecord` gives its time
in milliseconds as the protocol has it, `None` when the batch's first time and
the record's delta overflow: upstream failed the whole fetch on such a time,
and on one past what a date holds, so a consumer never got past it. `fetch`
still fails there: it builds upstream's list from the iterator, allocated
once, for the most the batches can hand out. The batches' list is allocated
once too, at the count their length fields give. The count stops at a length
below 49 bytes, the least a batch takes after its length field, as the reading
stops there: a response of short entries would otherwise reserve a batch of 80
bytes for each 12 of them, 7 MiB for 1 MiB of entries.

Measured with the counting allocator, a fetch of 4,097 batches of 16 empty
records takes 5.8 MiB handed out one at a time, the batches alone. In one
list it takes 11.1 MiB, where upstream's two lists took 12.0. A record of a
large value takes the same either way: its bytes move, and are not copied.

Tests. `a_decoded_fetch_hands_out_its_records_without_a_list`, those counts:
a list that doubles, or a batches' list that doubles, fails it.
`a_time_that_overflows_is_handed_out_as_none`.
`test_short_entries_reserve_no_batch`: a count that takes any length, or one
that skips a batch of 49 bytes, fails it.

**What a refused batch gives.** `Error::BatchRefused` in
`src/client/error.rs`, `UnreadBatch` in `src/protocol/record.rs`. It gives the
partition's high watermark, as the fetch that met the batch saw it, and the
batch's size on the wire. kafka-in follows a hint only below the first, and
dead-letters the batch's coordinates with the second.
The batch's length field is outside the CRC, and is what split the record set,
so the size holds when the CRC fails. Tests: the three refusal tests above
check both.

**Past a batch it cannot read.** `read_record_set` in
`src/protocol/record.rs`, `DecodedFetch` and `Fetched` in
`src/client/partition.rs`. A batch that cannot be read is set aside, its
length field framing it, and the reading goes on with the batch after it, up
to 64 set aside a fetch. Each one set aside says what follows it
(`After::Batch(first offset)` for the next batch read whole, whose CRC holds
and checks the framing, or `After::Nothing`). `DecodedFetch` hands out
`Fetched` items now, in order: a batch's first and last offsets, then its
records, or a refused batch where it lay. Upstream, and the bound above until
this patch, ended the fetch at that batch: the readable batches after it in
the same response were never handed out, and a consumer that skipped past it
by its header's last offset, the one hint it had, skipped them too. The
review of #96 lost four readable batches so on a real broker. kafka-in now
skips up to the next batch read, whose first offset the broker's CRC checks,
and dead-letters those offsets exactly (ADR-0044, amendment B, rule 4).

A batch set aside keeps its error as its text, cut at 1 KiB, but for the two
kinds a reader tells apart (`DecodeLimitExceeded`, `OffsetsOutsideLog`). A
header key that is not UTF-8 fails with the key inside its error, as many
bytes as the budget had left, and the budget takes a batch's bytes back when
it is set aside: kept, eight such batches of 8 MiB names held 72 MiB against
a bound of 44.

Tests. `test_the_reading_goes_on_past_a_batch_that_cannot_be_read`,
`test_a_batch_set_aside_keeps_no_record_bytes_in_its_error`,
`a_decoded_fetch_reads_on_past_a_batch_it_cannot_read`, and in kafka-in,
`batches_set_aside_hold_none_of_their_records` (the 72 MiB above, 16 MiB
now).

**Offsets a log cannot have.** `in_log` in `src/protocol/record.rs`. A batch's
first offset is outside its CRC, and a record's offset is the batch's first
plus its delta, so a broker's error or a byte rewritten on its disk could
hand out records under offsets the log does not have. With the high
watermark of the fetch, a batch whose CRC holds is set aside as
`OffsetsOutsideLog` when its offsets go below 0, run backwards, reach the
high watermark, or do not come after the batch before it. A gap between two
batches is no reason: a compacted topic has them. `RefusedBatch::
appended_while_read` tells one case apart, a batch at the high watermark that
starts where the batch before it ended: Kafka reads the high watermark
before the log, so a batch the log took meanwhile comes past it. kafka-in
leaves it for its next fetch, and holds its partition at any other such
batch. `read_record_set(bytes, budget, None)` checks no offset, for a record
set no fetch got.

Tests. `test_a_batch_whose_offsets_the_log_cannot_have_is_set_aside`,
`a_batch_past_the_high_watermark_is_not_handed_out`.

**A length field past the response.** `read_record_set` in
`src/protocol/record.rs`. A first batch whose length field goes past the end
of the record set was an `InvalidResponse`, which no consumer could set
aside: kafka-in failed every fetch there, and its partition went from one
instance to the next, each failing the same way (the review of #96, L4). A
high bit flipped in the field gives that case, and a broker that bounds its
read by a high watermark or a last stable offset sends the batch's real bytes
only. The batch is set aside now, as `LengthPastEnd` (`BatchRefusal::
LengthPastEnd` in a `RefusedBatch`), with what the record set has of it:
its size is those bytes, its CRC is checked over them, and nothing after it
is read. A record set that ends inside its first length field is an error
still. kafka-in holds the partition there, the batch dead-lettered once.

Tests. `a_first_batch_whose_length_field_goes_past_the_end_is_set_aside`,
`a_first_batch_whose_length_goes_past_the_response_is_refused`.

**A broker that never answers.** `src/connection.rs` and
`ClientBuilder::connect_timeout` in `src/client/mod.rs`. A broker that took
the connection and never answered its handshake held the client for good:
the bootstrap brokers are tried one after the other, and the ones after it
were never tried. `connect_timeout` bounds a broker's connection, handshake
and login; past it, `Error::NoAnswer` names the broker, and the next one is
tried. None by default, as upstream. kafka-in sets 10 s.

Tests. `a_broker_that_never_answers_is_passed_over_and_named`.

**No topic made up.** `src/protocol/messages/metadata.rs` and
`Client::describe_topic` in `src/client/mod.rs`. A metadata request may let
the broker create the topics it names (`allow_auto_topic_creation`, version
4), and upstream let it whenever the caller left the field unset, which every
caller in the crate does. A partition client for a topic that is missing, or
was deleted, then had a broker with `auto.create.topics.enable`, its default,
create it with its defaults. The field unset is written as false now. Before
version 4 a request has no such field, and a broker creates each topic it
names: such a request is refused. A broker that reads record batches takes
version 4 (Kafka 0.11). `Client::describe_topic` gives the partitions of one
topic from a request that names it alone, or `None` when the broker does not
know it, where `list_topics` asks for every topic of the cluster. kafka-in
reads its topic's partitions every 30 s with it, and stops when the topic is
gone.

Tests. `a_request_never_asks_for_a_topic_to_be_created`, the bytes written.
Against a broker, `a_missing_topic_is_never_created`: broker.sh enables the
broker's topic creation now, and a description, a partition client, a fetch
and an offset request for a missing topic leave it missing. With true written
again, the test fails: the broker creates the topic.

**A partition added later.** `get_leader` in `src/client/partition.rs`. The
client caches the metadata of every topic when it is built, and only a
request for every topic fills the cache again. A partition client looks its
leader up in that cache first, so for a partition the topic gained since, it
failed with "Could not find metadata for partition", from the cache, on
every try. kafka-in starts such a partition when the topic's metadata says
it grew (step 3b, e2e/kafka.sh), and never read it. A cached entry that lacks
the partition is invalidated now, and the topic asked of a broker.

Tests. `a_partition_missing_from_metadata_is_seen_missing`, the check. Against
a broker, `a_partition_added_after_the_client_was_built_is_found`: a client
caches a topic of one partition, the topic is made again with two, and the
client reads and writes its partition 1. Without the patch, the test fails
with the error above.

**A cached leader that no longer holds.** `get_leader` and the partition
client's `get` in `src/client/partition.rs`, taken from upstream main on
2026-12-24: [#303], and the part of #282 that it completes. A partition client
reads its leader from the cached metadata first. A cached entry that names no
leader for the partition (an error for the topic or for the partition, or
leader -1) is dropped, and so is one whose leader, once asked, names another
broker. The next try asks a broker.

Tests. `a_cached_answer_with_no_leader_is_dropped` and
`a_cached_answer_with_another_leader_is_dropped`, against a broker on a
socket that holds one partition and answers as told. Without the patch, the
cached entry answers every try and both run out of time.

**A raw snappy length header.** `carefully_decompress_snappy` in
`src/protocol/record.rs`. A raw snappy block starts with its length as a
varint, and the reference decoder, as snap, takes redundant continuation
bytes in it: `0x9d 0x00` is 29 on two bytes. The block's data is read from
after the bytes the varint takes in the input, as snap and the reference
decoder read it, whatever its length up to the five bytes a 32-bit length may
take. The Java framing reads each chunk with snap's own decoder, which reads
its header so.

Tests. `test_snappy_length_header_read_as_the_reference_decoder_reads_it`
reads streams whose header takes from the bytes it needs to five, against
snap, and `test_snappy_any_header_length_reads_as_snap` does so on random
data. `test_snappy_batch_with_a_longer_length_header_reads_alike` reads a
batch of three records with its header on one byte and on two, and
`test_snappy_record_value_is_the_one_snap_reads` a record whose stream has
its header on two bytes.

**The SASL bounds.** `src/connection/transport/sasl.rs`. SCRAM derives its key
with PBKDF2 on the task that connects, and patch 4 allowed up to 1,000,000
iterations. The bound is the broker's own now, 16384, the most Kafka stores a
credential with (KIP-554). 16384 rounds of SHA-512 take about 10 ms in a
release build, so the derivation stays on the task. `spawn_blocking` would add
a thread hop to every connection and still let a server that asks for
1,000,000 spend over half a second of CPU each time. A credential stored with
more than 16384 iterations, which Kafka's tools refuse to write, would no
longer log in. OAUTHBEARER's extra keys must be letters only (RFC 7628,
`1*ALPHA`) and not `auth`, and their values printable ASCII, space, tab, CR or
LF, as the broker's Java client checks them
(`OAuthBearerClientInitialResponse`). Upstream checked them for `^A` only.
The error prints neither: a value may be a secret. For the same reason, the
`Debug` of `OauthBearerCredentials` prints the keys of `bearer_kvs` and not
their values, which upstream printed. Tests:
`an_iteration_count_above_the_maximum_or_not_a_number_is_refused`, where 16385
and 1,000,000 are refused now, `oauthbearer_keys_and_values_are_checked` and
`oauthbearer_credentials_print_no_extension_value`.

**rand and thiserror.** Upstream moved to both after 0.6.0. Taking them early
means the runtime links one version of each. The backoff test's constant RNG
is upstream's, from e4127a16. This patch goes at the next rebase.

**The manifest.** The published `Cargo.toml` was cargo's normalized one. It is
written out again with the same features and dependencies and the package
fields a build reads, plus `publish = false`, the dev-dependencies the unit
tests use and the `tests/broker.rs` target. The fields for crates.io and
docs.rs go: `documentation`, `readme`, `keywords`, `categories` and the docs.rs
metadata. ruzstd is required at 0.9.1 at least, for RUSTSEC-2026-0344, with
its `hash` feature, which the zstd frame check needs. `dead_code` is allowed:
the protocol reads fields the client never uses, and rustc warned of each in
every build of the runtime. Upstream's own tests, benches and CI files are not
vendored.

**The lockfile.** `Cargo.lock` here is tracked, made from `core/Cargo.lock`:

```sh
cp core/Cargo.lock third_party/rskafka/Cargo.lock
cargo update --manifest-path third_party/rskafka/Cargo.toml --workspace
```

cargo drops what the crate does not use, adds what only its tests and its
unused features bring (proptest, async-socks5 and theirs), and leaves the rest
at core's versions. The `kafka-client` job runs `scripts/vendored-lock.py`
first, which fails when a package both lockfiles hold, in one semver line, has
a different version in each, and prints the two commands above to make the
lockfile again. The job then runs cargo with `--locked`. So a change to
`core/Cargo.lock` that moves a package the crate uses fails the job until this
lockfile is made again. `scripts/audit.sh` audits it with every tracked
lockfile.

**A test of std's words.** `test_varint_read_downcast_overflow` in
`src/protocol/primitives.rs` compared the whole message of an integer
overflow. Its end comes from std, which words it differently in recent Rust
releases, and the test failed in CI. It checks the error's kind and the
crate's own prefix now.

## Left for later

Patches 6 and 7 and the fixes the review of step 1 found are above. Open:

- **A TLS handshake the client refuses** (a certificate it does not trust, a
  wrong CA) is retried until the backoff deadline, as any connection error.
  The Java client stops at once there too (`SslAuthenticationException`).
- **kafka-in (step 3b)** bounds how many batches decode at once in one
  instance: the memory one fetch may take, above, counts that many times at
  most. It skips a batch refused with no last offset by
  `unverified_last_offset`, as above. Two notes from the third review of #90:
  - The batches' own structs are not charged against the budget: a million
    batches of 68 bytes, one empty record each, took 139.3 MiB at a budget of
    64 MiB. Their list is allocated once now, at 80 bytes a batch, and
    kafka-in bounds the fetch's size, so the batches it holds.
  - The hint follows a corrupt header: a last offset delta of `i32::MAX`
    points 2^31 offsets ahead. kafka-in checks a hint against the high
    watermark `BatchRefused` gives before it trusts it, and otherwise skips
    to the first offset plus one.
- **A control batch of more than one record** is still refused, as upstream
  refused it. The Java consumer reads the first record and skips the batch.
  Brokers write markers of one record, and the log cleaner leaves them with
  none.

## Tests

- Unit tests: `cargo test --manifest-path third_party/rskafka/Cargo.toml
  --features transport-tls`. Upstream's, and for the patches:
  - SCRAM against the RFC 5802 and RFC 7677 vectors and a SHA-512 vector
    computed apart. Then the refusals: a wrong or missing server signature, a
    server-final before the client-final, a nonce that does not extend the
    client's, an iteration count out of bounds or not a number, a missing or
    broken salt, a server error, a mandatory extension. Then the user name
    escaped, a nonce for each exchange, PLAIN's and OAUTHBEARER's messages,
    `Credentials` printed without its password, and OAUTHBEARER's credentials
    without the values of their extensions;
  - batches the Java producer wrote in LZ4 and zstd, read, written again and
    read back;
  - broken frames, each batch's CRC32C computed again so that the decoder sees
    them: a byte flipped at the magic number, in the first block and in the
    last bytes, the LZ4 EndMark among them; an LZ4 frame cut before its
    EndMark; a wrong or missing content checksum, in LZ4 and in zstd; a
    frame holding more records than its batch header counts, in both;
  - the broker's time, and ordered headers;
  - the decode budget, transaction markers and aborted transactions, a
    refused login at each place that retries, SCRAM's bound and OAUTHBEARER's
    keys and values, the fetch apart, the records one at a time, what a
    refused batch gives, the topic never made up, a partition added later,
    the reading past a batch it cannot read, offsets a log cannot have, a
    broker that never answers and a raw snappy length header on more bytes
    than it needs: each under its patch above. The tests that bound what a
    decode takes count the heap of their own thread with a test allocator
    (`src/protocol/test_utils.rs`).
- Against a real broker: `tests/broker.rs`, with `e2e/kafka/broker.sh`. CI runs
  them on Apache Kafka 3.7.2 and 4.4.0 (the `kafka-client` job), then has the
  Java consumer read what the client wrote, in each codec. They include the
  aborted transactions of the broker's transactional copier, which broker.sh
  runs again, 5 times at most, until its log holds aborted records, and
  refused logins, which must fail within 5 s with the broker's reason.
- The lockfile: `scripts/vendored-lock.py third_party/rskafka/Cargo.lock`, and
  cargo with `--locked`.
- Advisories: `cargo audit` skips a crate a lockfile takes from a path, so
  `scripts/audit.sh` checks rskafka 0.6.0 by name and version as well.

## Reading the patches

The whole difference with the published crate:

```sh
mkdir /tmp/rskafka-0.6.0
curl -sL https://static.crates.io/crates/rskafka/rskafka-0.6.0.crate \
  | tar xz -C /tmp/rskafka-0.6.0 --strip-components=1
diff -ru /tmp/rskafka-0.6.0/src third_party/rskafka/src
diff -u /tmp/rskafka-0.6.0/README.md third_party/rskafka/README.md
```

## Upstream since 0.6.0

Upstream main has changes to take at the next rebase:

- chrono to jiff ([#312]). chrono is flagged unmaintained (RUSTSEC-2026-0543,
  informational). It changes the type of `Record::timestamp`.
- The request timeout covers the send too ([#300]).
- `ClientBuilder::tcp_nodelay` ([#306]), a choice of rustls crypto provider
  ([#298]), parking_lot 0.13 ([#307]).

One open issue to watch: over TLS 1.2 with AES-GCM, requests hang once rustls
has used up its traffic keys ([#304]).

[#312]: https://github.com/influxdata/rskafka/pull/312
[#303]: https://github.com/influxdata/rskafka/pull/303
[#300]: https://github.com/influxdata/rskafka/pull/300
[#306]: https://github.com/influxdata/rskafka/pull/306
[#298]: https://github.com/influxdata/rskafka/pull/298
[#307]: https://github.com/influxdata/rskafka/pull/307
[#304]: https://github.com/influxdata/rskafka/issues/304

## Drafts for upstream

Not filed yet. Each could go as an issue as it stands.

- **zstd in pure Rust.** Like #309 for LZ4: `ruzstd` 0.9 reads the frames the
  Java producer writes, and the Java consumer reads the frames it writes
  (checked on Apache Kafka 3.7.2 and 4.4.0). Its encoder has a fast level
  only, which suits a producer.
- **LogAppendTime records get the producer's time.** For a batch with the
  LogAppendTime type, each record's time should be the batch's max timestamp,
  as the Java consumer does.
- **Headers lose repeated names.** `Record::headers` is a `BTreeMap`, so a
  record with a header name twice comes back with one value, and headers come
  back sorted. A `Vec` keeps them as sent.
- **SASL without rsasl.** PLAIN, SCRAM-SHA-256/512 and OAUTHBEARER take about
  300 lines on `ring`, which rustls brings already. rsasl and its SASLprep
  tables go, about 0.4 MB of binary in our build.
- **Credentials' Debug prints the password.** `SaslConfig`'s derived `Debug`
  shows it, and OAUTHBEARER's the values of its extensions; a manual `Debug`
  that masks them is enough.
- **Transaction markers fail a fetch.** The control record is read where the
  record starts, though a marker keeps it in the record's key, so a fetch that
  meets a marker fails. Read from the key, a newer key version or an unknown
  type would fail it too, where the Java consumer reads the first as version 0
  and skips the second, and so does a control batch the log cleaner emptied.
  With `read_committed`, the list of aborted
  transactions is read and never used, and their records are handed out.
- **A refused login is retried forever.** With the default backoff, which has
  no deadline, a wrong password is retried like a broken connection, and the
  broker's reason only reaches a debug line.
- **Nothing bounds what a batch decompresses to.** This one goes to upstream
  privately first, as a GitHub security advisory.
- **A metadata request lets the broker create the topic.** The field unset is
  written as `allow_auto_topic_creation = true`, so a partition client for a
  missing topic creates it on a broker with its default settings.
- **A partition added to a topic is never found** by a client built before
  it: the partition client reads its leader from the cached metadata, which
  lacks it, and the error never invalidates the cache.
- **A broker that never answers holds the client.** Connecting has no time
  bound, and the brokers after the one that hangs are never tried.
- **A record's time can stop a partition.** A time that overflows, or that no
  `DateTime` holds, fails the whole fetch, and every fetch from there meets
  it again.
- **A throttled produce writes its records again.** `PartitionClient::produce`
  treats an answer that carries a throttle time like an error, and sends the
  request again once the time is over. The broker throttles after the
  records are in the log, so each throttled answer writes them once more,
  for as long as the broker throttles. Under a quota of 4 kB/s on Apache
  Kafka 4.4.0, 200 messages sent in requests of 50 became 636 records
  (`e2e/kafka.sh`, phase 10, before the patch). The answer is read now, and
  the client waits out the throttle before it returns.

**Metadata up to version 12.** `src/protocol/messages/metadata.rs`,
`describe_topic` in `src/client/mod.rs` and `Topic` in `src/topic.rs`.
Upstream stops at version 4, which names the cluster but not the topic. The
request and the answer are read and written up to version 12: the flexible
form from 9 (compact arrays and strings, tagged fields read and let go), the
topic's id from 10 (all zeros: none), and the topic's name that may be null
from 12. No version asks for a topic to be created, and a request that names
a topic is still refused below version 4. `Topic` gains `cluster_id` and
`topic_id`. Version 13 is not offered.

Tests. `a_request_is_written_in_the_form_of_its_version`,
`a_literal_answer_is_read_in_each_form` (versions 4, 8, 9, 10 and 12),
`a_topic_id_of_zeros_and_a_null_name_are_none`,
`a_length_that_lies_is_an_error`, and two proptests that read any bytes and
changed answers.
