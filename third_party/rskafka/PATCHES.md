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
| 4 | SASL without `rsasl`: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER written in the crate, on `ring` | not offered yet |
| 5 | `Credentials` no longer prints its password | not offered yet |
| | `rand` 0.10 and `thiserror` 2 | on upstream main: e4127a16 and [#265] |
| | The manifest, see below | packaging only |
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
  the content size, which libzstd compared and nothing compares here. The
  Java producer and this client don't declare it, Sarama and franz-go do. The
  bound on decompressed size (below) is the place for that check.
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

The batch's CRC32C covers every byte on the wire, so these checks only catch
a broken frame under a CRC computed over it, as a producer that means harm or
a proxy with a bug would send.

**2, the broker's time.** In a LogAppendTime batch, the broker sets the batch's
max timestamp and leaves the records' deltas as the producer wrote them.
`extract_records` in `src/client/partition.rs` gave each record the producer's
time all the same. Each record takes the batch's max timestamp now.

**3, the headers.** `Record::headers` was a `BTreeMap`. Kafka allows a header
name more than once, and the map kept the last value only, in its own order.
It is a `Vec<(String, Vec<u8>)>` now, in the producer's order. This changes
the public type; the doc examples in `src/client/producer.rs` and `README.md`
follow.

**4, SASL.** `src/connection/transport/sasl.rs` and `do_sasl` in
`src/messenger.rs`. SCRAM follows RFC 5802 and RFC 7677: the server's nonce
must extend the client's, the iteration count must be between 4096 and
1,000,000, and the exchange ends only once the server's signature is checked,
in constant time. OAUTHBEARER follows RFC 7628 and answers a refusal with the
lone `%x01` the RFC asks for. rsasl also brought SASLprep and its Unicode
tables; the broker and its Java client do without, and so does this. One error
variant, `SaslError::Mechanism`, replaces rsasl's three.

**5, the password.** `Credentials` derived `Debug`, so `SaslConfig`'s `Debug`
printed the password. It prints `<masked>` now.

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

**A test of std's words.** `test_varint_read_downcast_overflow` in
`src/protocol/primitives.rs` compared the whole message of an integer
overflow. Its end comes from std, which words it differently in recent Rust
releases, and the test failed in CI. It checks the error's kind and the
crate's own prefix now.

## With the drivers

Patches 6 and 7 come with the drivers (ADR-0044, point 1), and so do the
fixes below, which the review of step 1 found. The first blocks kafka-in
(step 3).

- **A bound on decompressed size. Blocks kafka-in.** Each decoder is read to
  its end, and the only bounds are on compressed bytes: the fetch's
  `max_bytes` and the broker's `max.message.bytes`. A zstd batch of 2 KB, which
  Kafka 3.7.2 took from its own console producer with default limits, came
  back as a 64 MiB record, and a hand-made one of 4 KB as 128 MiB. One fetch of
  1 MiB can hold hundreds of them. The fix: a `Read` adapter around each
  decoder (gzip, LZ4, snappy, zstd) that counts what it hands out and fails
  past a cap with `ReadError::Malformed`, the cap a client setting, around
  64 MiB by default. kafka-in then dead-letters the batch's coordinates, as
  ADR-0044's point 3 does for a record the bus refuses. The count also lets
  the zstd branch compare the content size a frame declares. The hand-made
  frame becomes a unit test. RUSTSEC-2026-0344, fixed in ruzstd 0.9.1, bounds
  one block, not the frame.
- **6, records of aborted transactions dropped.** Upstream fetches with
  `read_committed` and reads the list of aborted transactions without using
  it.
- **7, bounded retries.** The tests here show why it matters: a refused login
  is retried like any connection error until the backoff deadline, and
  rskafka has none by default. ADR-0044's point 7 also wants the broker's
  reason in the error. Today the `error_message` of SaslAuthenticate only
  reaches a `debug!` line (`sasl_authentication` in `src/messenger.rs`), and
  the error says `SaslAuthenticationFailed` alone.
- **PBKDF2 off the async task.** SCRAM derives its key on the task that
  connects, for up to the 1,000,000 iterations `MAX_ITERATIONS` allows: about
  a second of CPU with SHA-512, on the unit's current-thread runtime. Kafka's
  own maximum is 16384. The bound comes down to 16384, or the derivation
  moves to `spawn_blocking`.
- **OAUTHBEARER's keys.** `oauthbearer_message` refuses a `^A` in a token, a
  key or a value, and checks nothing else of `bearer_kvs`. RFC 7628 wants a
  key of letters only (`1*ALPHA`), and Kafka refuses `auth` as a key. No
  configuration sets them yet.
- **CI on the runtime's versions.** `third_party/rskafka/Cargo.lock` is
  gitignored, so the `kafka-client` job resolves the crate's dependencies
  afresh on each run: it tests what crates.io has that day, where the runtime
  ships the versions `core/Cargo.lock` pins. The fix: commit a lockfile for the
  crate made from core's versions, and run the job with `--locked`.

## Tests

- Unit tests: `cargo test --manifest-path third_party/rskafka/Cargo.toml
  --features transport-tls`. Upstream's, and for the patches:
  - SCRAM against the RFC 5802 and RFC 7677 vectors and a SHA-512 vector
    computed apart. Then the refusals: a wrong or missing server signature, a
    server-final before the client-final, a nonce that does not extend the
    client's, an iteration count out of bounds or not a number, a missing or
    broken salt, a server error, a mandatory extension. Then the user name
    escaped, a nonce for each exchange, PLAIN's and OAUTHBEARER's messages,
    and `Credentials` printed without its password;
  - batches the Java producer wrote in LZ4 and zstd, read, written again and
    read back;
  - broken frames, each batch's CRC32C computed again so that the decoder sees
    them: a byte flipped at the magic number, in the first block and in the
    last bytes, the LZ4 EndMark among them; an LZ4 frame cut before its
    EndMark; a wrong or missing content checksum, in LZ4 and in zstd; a
    frame holding more records than its batch header counts, in both;
  - the broker's time, and ordered headers.
- Against a real broker: `tests/broker.rs`, with `e2e/kafka/broker.sh`. CI runs
  them on Apache Kafka 3.7.2 and 4.4.0 (the `kafka-client` job), then has the
  Java consumer read what the client wrote, in each codec.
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
- No leader in cached metadata invalidates it ([#303], after the stuck leader
  detection of #282).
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
  shows it; a manual `Debug` that masks it is enough.
