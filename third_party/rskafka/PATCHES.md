# rskafka, patched for Vejas

This is rskafka 0.6.0 as published on crates.io (2025-03-20, upstream tag
v0.6.0, commit b4800342), with the patches below. ADR-0044 explains why: the
runtime speaks Kafka itself, on a pure-Rust client, with no C toolchain.

Every place a patch changes in the code carries a `Vejas patch` comment; the
doc examples that patch 3 updates do not. The fork is dropped once upstream
carries the patches: core/Cargo.toml then takes rskafka from crates.io again
and this directory goes.

## The patches

The numbers are those of ADR-0044, point 1.

| # | Patch | Upstream |
|---|-------|----------|
| 1 | LZ4 and zstd in pure Rust: `lz4_flex` (safe code only) and `ruzstd`, in place of the C bindings | LZ4: issue [#309], PR [#313] (both open). zstd: not offered yet |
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
batch at once. Without C, the runtime builds with cargo alone, for any target.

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
written out again with the same package fields, features and dependencies,
plus `publish = false`, the dev-dependencies the unit tests use and the
`tests/broker.rs` target. `dead_code` is allowed: the protocol reads fields the
client never uses, and rustc warned of each in every build of the runtime.
Upstream's own tests, benches and CI files are not vendored.

**A test of std's words.** `test_varint_read_downcast_overflow` in
`src/protocol/primitives.rs` compared the whole message of an integer
overflow. Its end comes from std, which words it differently in recent Rust
releases, and the test failed in CI. It checks the error's kind and the
crate's own prefix now.

**Two more come with the drivers** (ADR-0044, point 1): records of aborted
transactions dropped (6), and bounded retries (7). The tests here show why 7
matters: a refused login is retried like any connection error until the
backoff deadline, and rskafka has none by default.

## Tests

- Unit tests: `cargo test --manifest-path third_party/rskafka/Cargo.toml
  --features transport-tls`. Upstream's, and for the patches: SCRAM against the
  RFC 5802 and RFC 7677 vectors and a SHA-512 vector computed apart, then the
  refusals (a wrong server signature, a nonce that does not extend the client's,
  an iteration count out of bounds, a server error, a mandatory extension);
  batches the Java producer wrote in LZ4 and zstd; corrupt frames; the broker's
  time; ordered headers.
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
