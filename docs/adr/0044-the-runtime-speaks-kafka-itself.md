# 0044 — The runtime speaks Kafka itself, on a pure-Rust client

- Status: Accepted. Steps 1 to 6 are built: the vendored client, the lease
  module in the connector crate, `kafka-in` (Amendment B), `kafka-out`
  (Amendment C), the two recipes certified on them, and detect units taking
  the time in the order of point 4 (step 6, 2026-12-09). Step 5 also moved
  the `kcat` sink to the Kerberos route, behind `kcat-sink.sh`.
  Supersedes ADR-0022, except for Kerberos, which keeps the `kcat` route.
  Amends ADR-0031 on event time (point 4).
- Date: 2026-11-29

## Context

**Kafka is now the main way in and out.** The use case put first is
correlation beside an existing SIEM. In most large deployments, security
events reach the SIEM through Kafka: collectors and log shippers produce to
topics, and the SIEM consumes them. A detection that runs beside it reads the
same topics and writes its alerts to a topic the SIEM reads.

**ADR-0022 bridged Kafka through `kcat`**, on `exec-stream-source` and
`exec-sink`, with offsets in our KV. It turned rskafka down because the crate
had no SCRAM and would have brought tokio into a binary that had none, and
rdkafka because it puts C in the core. Both reasons for rskafka are gone. The
runtime has carried tokio since the bus moved to async-nats (ADR-0035), and
rskafka 0.6.0 speaks SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER.

**What the bridge costs**, read in the code and measured in the spike below:

- **The sink starts one `kcat` per message.** `exec-sink` pipes each body
  into a new child, so each message pays a process, a connection, a TLS
  handshake and a SASL exchange. The spike timed that path with a lean Rust
  client: 12 ms a record in plaintext, 58 ms over TLS with SCRAM-SHA-512,
  so about 17 records a second over TLS.
- **The source publishes kcat's JSON wrapper.** The record's value is a
  string inside it, so the event's fields are not fields of the message, and
  a detection does not see them. The key, the headers and the timestamp
  are fields of the wrapper, where ADR-0042 now gives them a place on the
  bus.
- **The source keeps one offset per manifest.** `kcat -o $OFFSET` with no
  partition starts every partition of the topic at that one offset. The
  recipe is exact for a topic of one partition. On more, a restart skips
  records on some partitions and reads others twice. ADR-0022 scales with one
  manifest per partition, written by hand, and a partition added later has
  none.
- **`kcat` is a C program on librdkafka**, in neither the image nor the
  release archive: the operator installs it, at the version their system
  has. Its strength is coverage: every SASL mechanism, Kerberos included.
- **Neither recipe is certified against a broker.** Both carry a stated
  exception (ADR-0017).

ADR-0042 and ADR-0043 have since given an emit a key, headers, a time and an
id, and require a sink to carry them or to say it did not. Kafka has a native
place for each.

## The spike

A minimal consumer and producer on rskafka 0.6.0, run against Apache Kafka
4.4.0 and 3.7.2 in KRaft mode, in a local container: the latest release and
the oldest official image. WSL2 on 8 CPUs. Records of 1 KB of JSON shaped like
security events, each with a key and two headers.

**What works**, on both broker versions:

- key, headers (one name twice, a binary value), timestamp, a null key and a
  null value round-trip in the five codecs: none, gzip, snappy, LZ4, zstd;
- records written by the broker's own Java tools decode in the five codecs,
  with the repeated header name kept;
- SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 in plaintext and over TLS with
  a private CA, and OAUTHBEARER with the broker's validator for unsigned
  test tokens (the spike tried it on 3.7.2, step 1's tests on both);
- a wrong password fails with the broker's `SaslAuthenticationFailed`, and an
  expired token with its `invalid_token`;
- on a topic where the broker sets the time (`LogAppendTime`), a record
  gives the broker's time.

Some of this needed patches to the client (point 1).

**Throughput and memory.** One process on a current-thread tokio runtime,
500 records a produce request, fetches of 1 MiB. The CPU is the process's own
time per record.

| Run | Records/s | CPU per record | Peak RSS |
|-----|----------:|---------------:|---------:|
| Produce, 6 partitions, no compression | 192,700 | 4.9 µs | 12.0 MB |
| Produce, 6 partitions, LZ4 | 173,000 | 5.7 µs | 12.7 MB |
| Produce, 6 partitions, zstd | 26,400 | 38 µs | 16.0 MB |
| Consume, 6 partitions, no compression | 297,900 | 3.3 µs | 12.1 MB |
| Consume, 6 partitions, LZ4 | 385,900 | 2.5 µs | 12.8 MB |
| Consume, 6 partitions, zstd | 106,600 | 9.4 µs | 12.8 MB |
| Produce, 1 partition, no compression | 126,100 | 3.7 µs | 8.5 MB |
| Consume, 1 partition, no compression | 204,100 | 2.6 µs | 8.5 MB |
| Produce, LZ4, SCRAM-SHA-512 over TLS | 148,900 | 5.7 µs | not measured |
| Consume, LZ4, SCRAM-SHA-512 over TLS | 194,700 | 4.5 µs | 14.3 MB |

Idle and connected, the process holds 4.5 MB in plaintext and 5.7 MB over TLS,
on one thread. Connecting adds tokio's blocking threads for DNS lookups, which
exit once idle. A record costs the client 2.5 to 5.7 µs of CPU; a flow hop
costs the runtime 72.5 µs before tracing (ADR-0034).

**Size**, stripped release builds:

| Build | Bytes |
|-------|------:|
| tokio and rustls with a TLS handshake: what the runtime has already | 1,985,728 |
| The spike on rskafka as published (LZ4 and zstd through C) | 4,762,616 |
| The spike, codecs in pure Rust | 3,902,912 |
| The spike, codecs in pure Rust, SASL on `ring` | 3,470,696 |
| The runtime from `master` | 12,665,256 |
| The runtime calling the patched client (one produce, one fetch) | 13,842,952 |

The runtime grows by 1.18 MB, 9 %. Of the symbols added, rskafka is 355 KB,
generic code compiled into the caller 270 KB, and ruzstd 105 KB. The lockfile
gains 27 entries, among them a second `rand` (0.8) and a second `thiserror`
(1.0).

## Decision

### 1. The client is rskafka, carried as a patched copy

|  | rskafka 0.6.0 | rdkafka 0.40.0 | krafka 0.32.1 |
|--|---------------|----------------|---------------|
| Code | Rust | Rust bindings to librdkafka 2.16, in C | Rust |
| The build needs | cargo, no C of its own | a C compiler and its build tools, OpenSSL | cargo, and C for zstd compression |
| TLS | rustls | OpenSSL | rustls |
| SASL | PLAIN, SCRAM, OAUTHBEARER | all, Kerberos included | all but Kerberos |
| Consumer groups | no | yes | yes |
| Idempotent and transactional produce | no | yes | yes |
| Brokers | tested here: 3.7, 4.4 | every version in use | 3.9 and later |
| Licence | MIT or Apache-2.0 | MIT, librdkafka BSD-2 | MIT or Apache-2.0 |
| Upkeep | 17 contributors, last release 2025-03, 10 commits in six months | 100 contributors, release 2026-11 | first release 2026-02, one author made 117 of 128 commits in six months, breaking changes in minor releases |

rskafka is the smallest, adds no C of its own once patched, and runs on the
runtime's rustls and tokio. It lacks consumer groups and transactions, which
this record does without (points 2 and 8). Five patches, made and measured in
the spike:

1. **LZ4 and zstd in pure Rust** (lz4_flex, ruzstd) in place of the C
   bindings: the codecs bring no C to the build, and 860 KB less.
2. **The broker's time.** On a topic with `LogAppendTime`, a record takes its
   batch's time, which the broker set. Upstream gives the producer's.
3. **Headers as an ordered list.** Kafka allows a name twice; upstream keeps a
   map and loses the repeats.
4. **SASL on `ring`**, which the runtime links for rustls already, in place of
   rsasl: SCRAM (RFC 5802, RFC 7677) with the server's signature checked,
   PLAIN and OAUTHBEARER, in about 230 lines. Like the broker and its Java
   client, names and passwords go as UTF-8 without SASLprep. It saves 376 KB
   in the runtime: rsasl, its own SHA-2 and its Unicode tables.
5. **Credentials never printed.** Upstream derives `Debug` on the password.

Two more come with the driver:

6. **Records of aborted transactions dropped.** Upstream fetches with
   `read_committed` and reads the list of aborted transactions without using
   it, so a consumer sees records a producer aborted.
7. **Bounded retries.** By default upstream retries without a deadline (up to
   500 s between tries), an authentication failure included. The driver sets
   a deadline and stops on an authentication failure, with the broker's
   reason.

The copy lives in `third_party/rskafka`, and the runtime takes it through
`[patch.crates-io]`, as it takes `tiny_http`. It also moves to the runtime's
`rand` and `thiserror`.

- `third_party/rskafka/PATCHES.md` lists each patch with its upstream pull
  request or issue, and the copy shrinks as they land.
- `cargo audit` skips a path dependency, so `scripts/audit.sh` also looks the
  vendored crates up by name in the RustSec advisory database.
- The fork is dropped once upstream carries the patches.

### 2. Offsets stay in our KV, and partitions are leased

- **Offsets.** One key per unit, topic and partition in `VEJAS_OFFSETS`, as
  ADR-0022 decided for the bridge. The driver writes the next offset once the
  stream has confirmed the publishes of a fetch: one write per fetch and
  partition.
- **No consumer group.** A group is a second membership protocol beside the
  leases the runtime already runs, and the client has none. With offsets in
  our KV, the runtime only reads the topic, and there is no ACL on a group to
  ask of the cluster's owners. The cost is that Kafka's own tools show no lag
  for the runtime, so the runtime exports it (point 6).
- **One lease per partition** in `VEJAS_LEASES` (ADR-0020). Each instance
  that runs the unit keeps a member key there, renewed with its leases, and
  counts the live members `M`. With `P` partitions, an instance takes free
  partitions up to `ceil(P / M)`, and an instance that holds more releases
  the excess at its next renewal: it stops fetching, commits, then deletes the
  lease. A handoff at a start or a stop is clean, since the next holder starts
  at the commit. After a crash, the lease expires (10 s by default) and the
  next holder reads again from the last commit (point 3).
- **Fencing.** The holder renews its lease, a compare-and-set on its
  revision, before each commit. An instance that stalls longer than the TTL
  between the two commits an offset whose records it did publish: a duplicate
  is possible, a gap is not.
- **A partition whose fetches keep failing** is released after three TTLs, so
  another instance can try it. An instance that is alone keeps it (amendment
  of 2027-01-02).
- **A new partition.** Each instance reads the topic's metadata every 30 s. A
  partition the unit has no offset for starts at its earliest offset. Only at
  the unit's first start does `START` decide (`earliest` or `latest`), since a
  partition that appears later may hold records written before the unit saw
  it.
- **An offset the broker no longer has** (retention passed it, or the topic
  was recreated): the broker answers `OFFSET_OUT_OF_RANGE`. The driver starts
  the partition again at its earliest offset, and the unit's events and a
  counter say how many records were lost.
- **One lease module.** The lease code is in three copies today
  (`core/src/cluster.rs`, the AMQP and IBM MQ connectors). It moves into the
  connector crate with the share above, and the three use it. Detect units
  take the same leases for their slices when they run on several instances
  (ADR-0031 point 6).

**Amendment (2026-12-24), an offset names the log it belongs to:**

- **A unit's offsets belong to one log**, one topic of one cluster, named by
  the cluster's id and the topic's id as the broker says them. Two names are
  of two logs when both say a cluster's id and they differ, or both say a
  topic's id and they differ; what one of them does not say is not compared
  (a broker before Kafka 2.8 gives no topic id). The client asks for metadata
  up to version 12 (point 1).
- **A commit carries the name** in the header `Vejas-Log: <cluster
  id>/<topic id in hexadecimal>` of its write. The value stays the bare
  number, and a value written without the header, by hand or by an earlier
  build, is read on from and gets the name at once.
- **At a partition's start** the broker is asked for the name. A commit of a
  topic made again since starts at the earliest record, whatever `START`
  says. One of another cluster is a first start on it, by `START`. A value
  that is no offset holds the partition, which says the key and the value,
  and reads it again until it is one. The unit never starts from the
  beginning for a value it cannot read.
- **The first start's key holds the name too.** When it is of another log it
  is replaced by compare-and-set, once for all the instances: no offsets for
  a topic made again, the offsets of that moment for another cluster under
  `START=latest`. The instance whose write wins says the event
  `log_changed`.
- **Offsets lost under a unit that runs.** A run knows the record of its own
  first start, by the time of its write. When that record is gone, or is
  another write of it, what the unit kept on the bus is gone, whether the
  bucket is there or not: others may have made it again. The unit looks every
  30 s, and once more when its run ends by an error. Under `START=latest` the
  run writes where each partition was, where no commit is, before it ends, and
  the next run goes on there; of a partition that it does not hold, it knows
  the commit as of the last look. A partition that the run takes again before
  that and that has no commit starts at the same place. Under `earliest` it
  writes nothing, and the topic is read again. Either is the event
  `offsets_lost`. A record of the first start that only lacks the name stands
  as it is while the bucket takes no write.
- **While a unit runs**, its reading of the metadata every 30 s compares the
  name, and a partition asks for it again when the broker says its offset is
  out of range or that it does not know the topic. Another name ends the
  unit's run, and the next one follows the rules above. Its commits carry the
  name read at its start: what was read in between comes twice, and nothing
  is skipped.
- **Only what a stream stored is committed.** A record whose subject no
  stream stores holds its partition, and the unit makes the runtime's stream
  when it is gone.
- **Not seen:** a log an election outside the in-sync replicas cut back, and
  that has grown past the commit again, keeps its name.

**Amendment A (2026-12-02), after the two reviews of step 2:**

- **A part given up for failing moves, and stays moved.** The instance that
  gives a part up because its work kept failing marks it with a key,
  `u.failing.<p>.<instance>`, for three TTLs: its cool-down, during which it
  does not take the part again. It renews the mark with its member key, and
  deletes it when the cool-down ends; it may then take the part again within
  its share. Every instance ignores a mark older than three TTLs, by its age
  in its watch, so that a mark left behind counts for nobody. Another
  instance may take a marked part above its share when no live member
  without a mark on that part is below its share: such a member takes it
  within its own share, and no healthy part moves. The instance that takes a
  part above its share counts it in its share once the part's work succeeds
  there. Until then it gives up none of its other parts for it, and gives
  the marked part up when a live member without a mark on it has room, which
  takes it within its share. Once the part works there, the taker gives up
  its excess among its other parts. The two rules so combine: a part that
  fails on one instance moves and stays, and with `P = M = 2` the two
  instances swap it once for a healthy part; a part that fails everywhere is
  tried by each instance in turn, each once per cool-down, and moves no
  healthy part. Without the mark, with every member at its share, no other
  instance could take the part, and the one that gave it up took it back.
- **`ceil(P / M)` can leave a member idle.** With `P = 4` and `M = 3` the
  share is 2, and two members can hold all four parts while the third holds
  none until one of them leaves. Every part runs; an even spread is not
  promised.
- **In a cluster (`VEJAS_CLUSTER=1`), a singleton never runs without its
  lease.** When the bucket cannot be opened, it stands by and tries again
  every second. It runs unleased only where no cluster is declared.

**Amendment (2027-01-02), an instance that is alone keeps a failing part:**

- **While no other member of the unit is alive**, a part whose work keeps
  failing stays with its instance, which tries on and writes no mark. As soon
  as another member is there, what has failed for three TTLs is given up and
  marked, before the excess over the share is looked at, so that no healthy
  part moves in its place.

### 3. At least once, with duplicates dropped within the stream's window

- **The source** fetches, publishes the fetch as one batch, waits for the
  stream to confirm each publish, then commits. A crash between the two reads
  again from the last commit.
- **The id** of each record on the bus is made of its topic, partition and
  offset and of the unit, in the form ADR-0043 gives ids, as amended, and is
  sent as `Nats-Msg-Id`. The unit is part of it because the stream drops
  duplicates across all its subjects: two units that read one topic into two
  subjects would otherwise drop each other's records. A header of the record
  never gives the id: a producer that reuses one would lose records in
  silence.
- **The window.** A record read again within the stream's duplicate window,
  two minutes by default, is not stored twice. A quick restart and a lease
  takeover (the TTL and one second) fall within it. After a longer outage,
  the records read again are stored again: at most one fetch per partition
  (1 MiB of batches by default), each record with the id it had the first
  time. A flow that must never see a duplicate keeps `envelope.id` with
  `remember` (ADR-0039). A wider window is the stream's setting, paid in
  server memory for the ids it holds. The stream's answer says when it
  dropped a record as a duplicate, and the driver counts those, as ADR-0043
  counts the emits it drops.
- **A record the bus refuses for good**, larger than the server's limit on a
  message, becomes a dead letter that carries its coordinates (topic,
  partition, offset, size) and the reason, without the payload, so that an
  operator can fetch it from Kafka. It is counted (`records_refused`), the
  unit's events show it, and the partition goes on. A refusal that may
  clear, a full stream or no leader, holds the partition without a commit,
  and the driver tries again.
- **The sink** consumes its subject as every sink does (a durable pull
  consumer that instances share, ADR-0020), produces with `acks=all`, and
  acks the bus messages once the broker has answered. A crash between the two
  produces the records again on redelivery. Each record carries the emit's id
  in a header (point 5), for a consumer to drop the copy.
- **Order.** One produce request at a time per partition. A failed produce is
  tried again, with backoff, before the sink takes more messages, its messages
  kept in progress: a key's records keep their order within an instance.
- **No idempotent producer at first.** It drops the copies made by the
  client's own retries within one session. A copy made by a redelivery after
  a crash would take a transaction tied to the bus's ack (point 8).

### 4. From a Kafka record to a bus message

| Kafka record | Bus message (ADR-0042) |
|--------------|------------------------|
| value | payload, byte for byte |
| key, UTF-8 text | key (`Vejas-Key`) |
| key, binary | not carried; the hop says so |
| a key or a header value with a line break, or with white space at an end | not carried, or stays in Kafka; the hop says so (ADR-0042) |
| headers whose name and value the bus accepts | headers, in order, a repeated name kept (a flow reads it joined, ADR-0042) |
| a header with a null value | a header with an empty value; the hop names it |
| a header with a reserved name (`Nats-*`, `Vejas-*`), a binary value or a name that is not UTF-8 text | stays in Kafka; the hop names it |
| `traceparent`, `tracestate` | the trace continues from them (ADR-0034) |
| timestamp, the producer's or the broker's | time (`Vejas-Time`), in ms, unless `TIME_FIELD` gives it |
| topic, partition, offset | the id (point 3) and the hop |

**Event time.** The record's timestamp is the message's time. `TIME_FIELD`
names a field of a JSON value to take it from instead (RFC 3339 or epoch
milliseconds), for producers whose record time is the time they shipped. It
costs a parse of each value; a record without the field keeps its timestamp.
A time taken from the field is marked on the message with
`Vejas-Time-Source: field`, a name of the runtime's that a flow cannot set.

A detect unit takes an event's time in this order, which amends ADR-0031:

1. the message's `Vejas-Time` when `Vejas-Time-Source` is `field`. The
   operator named that field, and the choice wins over the names a payload
   happens to use: an event can carry a `timestamp` that is its collector's
   time;
2. the payload's `@timestamp`, then `ts`, then `timestamp`, as ADR-0031 says;
3. the message's `Vejas-Time`, the record's time;
4. the arrival time: when the bus stored the message (since 2026-12-24).

The record's time comes before the arrival time because a backlog, read after
an outage or from `earliest`, would otherwise put a day of events into a few
seconds. The record's time keeps their order and spacing.

### 5. From a bus message to a Kafka record

| Bus message | Kafka record |
|-------------|--------------|
| payload | value |
| key | key. The partition is murmur2 of the key, as the Java client's default partitioner computes it, so a key lands where the topic's other producers put it |
| no key | no key. One partition per batch, in turn |
| headers | headers, in order |
| time | timestamp |
| no time | the time of the produce, and the hop says so |
| emit id | header `Vejas-Emit-Id`, the id ADR-0043 gives the emit, as amended |
| trace | headers `traceparent` and `tracestate` |

The sink carries all four parts of ADR-0043's table, so no flow is refused at
load for it. A record needs a time: the broker would store a missing one as
`-1`, which Kafka Streams rejects by default. The time of the produce is what
Kafka's Java producer writes when it is given none, so this sink departs
there from ADR-0043 point 4 and says it in the hop.

### 6. A driver in the runtime

- **Packaging.** `kafka-in` and `kafka-out` are drivers in the runtime. The
  client is pure Rust and adds 1.18 MB, which is ADR-0038's "about 1 MB". A
  standalone binary would carry its own tokio, rustls and NATS client, 3 to
  5 MB as the IBM MQ and AMQP connectors show (ADR-0038), and would wait for
  ADR-0038 step 3 before its hops reach the trace record and it gets a probe
  and a place in the topology.
- **Threads.** A unit runs a current-thread tokio runtime on its own thread,
  driven by `block_on`, with one task per partition it holds. The bus island
  (ADR-0035) stays apart.
- **Manifest.**

  ```
  driver "kafka-in"
  BROKERS = "broker-1.example.com:9093,broker-2.example.com:9093"
  TOPIC = "security.events"
  SUBJECT = "vx.kafka.security.in"
  SECURITY = "SASL_SSL"          # PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
  SASL_MECHANISM = "SCRAM-SHA-512"
  USERNAME = secret("kafka/username")
  PASSWORD = secret("kafka/password")
  START = "earliest"             # the unit's first start only
  # CA = "/etc/vejas/kafka-ca.pem"   a private CA; public roots otherwise
  # TIME_FIELD = "@timestamp"
  # FETCH_MAX_BYTES = 1048576
  ```

  `kafka-out` takes the same connection settings, with `COMPRESSION` (`lz4`
  by default) and `BATCH` (500 messages). OAUTHBEARER takes `TOKEN_URL`,
  `CLIENT_ID` and `CLIENT_SECRET` (a secret) for an OIDC client-credentials
  token, fetched again before it expires. A client certificate and its key,
  a secret, give mutual TLS.
- **Secrets.** Resolved at load, held in memory, never in argv, the
  environment or a log line (patch 5). The vault scrub masks their values in
  the trace record (ADR-0034), and record headers go through the same masks
  as HTTP headers.
- **Trace.** Each record is one trace, or continues the one its
  `traceparent` names. Its hop records the topic, partition, offset, time,
  key, header names and id. A produced record carries the trace on.
- **Metrics.** Lag per partition (the high watermark minus the commit),
  records and bytes in and out, fetch, produce and authentication errors,
  partitions held per instance, records lost to retention, records refused
  by the bus, and records the stream dropped as duplicates.
- **Probe.** Connect, authenticate, read the topic's metadata, and for a
  source compare each committed offset with the partition's range. It writes
  nothing.
- **Topology.** The unit shows its topic, and per partition the instance that
  holds it and its lag.

### 7. Tests and migration

- **A real broker in CI.** A job starts the official `apache/kafka` image in
  KRaft mode with `docker run` once the code is checked out, with plaintext,
  SASL SCRAM and SASL over TLS listeners, the CA made by the job and the SCRAM
  users set when the storage is formatted, as the spike did. A service
  container starts before the checkout and could not mount them. The broker
  is up in about 10 s from an image of 625 to 705 MB. The job runs the oldest
  and the newest official image, 3.7.x and 4.x.
- **`e2e/kafka.sh`**: a round trip through `kafka-in` and `kafka-out` that
  checks the key, repeated headers, the time, the bytes and the trace; a
  `kill -9` mid-stream with no gap and no duplicate within the window; two
  instances sharing partitions, then one killed; a partition added while
  running; a `LogAppendTime` topic; an offset that retention removed; a wrong
  password that stops without a storm of retries; records written by the
  broker's Java tools in each codec.
- **What stays**: `e2e/offset-resume.sh` and the other mechanism tests of the
  exec drivers.
- **Admission.** The `kafka_source` and `kafka_sink` recipes become manifests
  on `kafka-in` and `kafka-out`, with a `broker.sh` that runs the image and a
  `dataflow.sh` that sends one record each way. They are certified as the MQ
  and AMQP recipes are, and their `EXCEPTION.md` goes.
- **The `kcat` recipes leave the catalog.** The exec drivers do not change,
  so a manifest written on them keeps working. The `kcat` source example
  moves to the exec drivers' documentation, as the way to reach a cluster
  that requires Kerberos. It refuses to start, with a message that says why,
  when the topic has more than one partition (it reads the count with
  `kcat -L`) and its command pins none with `-p`. One offset for several
  partitions would skip or repeat records in silence.

### 8. What this does not do

- **Transactions and exactly-once to Kafka.** The bus and Kafka share no
  transaction. A transactional producer could commit with the bus's ack only
  through a protocol of our own between the two. The id header lets a
  consumer drop the copies instead.
- **Consumer groups**, for the reasons of point 2. A later option for teams
  whose monitoring reads group lag: write each committed offset to a group as
  well, with `OffsetCommit`, without joining it.
- **A schema registry.** A value framed for a registry, Avro or Protobuf with
  a schema id in front, reaches a flow as bytes (`unreadable`, ADR-0039).
  Decoding it would bring a registry client and the codecs. The logs this use
  case reads are mostly JSON.
- **Kerberos (SASL GSSAPI).** It needs a Kerberos library, in C. The `kcat`
  route stays for it, one partition per manifest: its example refuses a topic
  of several partitions unless `-p` pins one (point 7).
- **Tokens from a cloud's own identity service.** Some managed Kafka services
  take OAUTHBEARER tokens signed that way. Each needs a token source of its
  own, added when a deployment asks for it.
- **Kafka 2.x is not claimed.** There is no official image to test it. The
  request versions the client uses date from Kafka 1.0, so brokers from 1.0
  to 3.6 are likely to work.
- **zstd on produce is slow** in pure Rust: 26,400 records a second, against
  173,000 with LZ4, which is the default. zstd reads at 106,600.
- **One partition per request.** A topic of many partitions on one broker
  costs one fetch request per partition. Measured fine on six; a topic of a
  hundred partitions per unit is measured before it is claimed.
- **No re-authentication (KIP-368).** A broker that sets a session lifetime
  closes the connection at its end, and the client connects again.
- **Order across instances.** Two instances of a sink share its messages, so
  a key's records may interleave between them.
- **One topic per manifest** at first.

**Amendment B (2026-12-03), the decisions of step 3, `kafka-in`:**

- **No topic is created.** No request of the client asks the broker to
  create a topic it names (the client's patch). A missing or deleted topic
  stops the unit with the reason, and its supervisor starts it again, after
  1 s, then 2, up to 30.
- **The id** is `kafka:<unit>:<topic>:<partition>:<offset>:<hash>`, the hash
  ADR-0043's FNV-1a over the record's key, value, headers and timestamp. A
  topic recreated, or a log an unclean election truncated, gives offsets
  again: without the hash, the stream would drop its new records as copies
  within the window.
- **Commits.** A fetch waits 500 ms at most for one record or more
  (`min_bytes` 1), as Java's consumer does. The commit is not tied to the
  fetch: a partition fences and commits at most once a second, and only when
  its next offset moved; it fences and commits as well when it is given up,
  and when the unit stops. This replaces point 2's write per fetch, and
  bounds the writes under load. After an outage longer than the window, at
  most about a second of records per partition is stored twice (point 3).
- **The first start.** A key `kafka.<unit>.<topic>.start` in
  `VEJAS_OFFSETS`, made with `create` by the first instance to start the
  unit, holds the topic's partition count `P0` and, for `START = "latest"`,
  the offsets resolved for those partitions then. A partition below `P0`
  without a commit starts at the offset `START` gave it; one from `P0` on, at
  its earliest. A crash between a first lease and its first commit then does
  not move `latest` to a later moment, which would skip records in silence.
- **Repeated headers** go to the bus as repeated headers, in order for each
  name: NATS keeps no order across names.
- **`Vejas-Time-Source: field`** comes from the envelope's `time_from_field`.
  A flow cannot set it, in a literal or in a computed emit.
- **The fence, in the end-to-end test.** Phase 4 watches every offset the
  store takes while an instance that stalled past its lease comes back, and
  checks that none moves back. It read a log line only, which a commit made
  without the fence would not have failed. A stall between the renewal and
  the write still lets a late write through, a known window the lease module
  documents.
- **No unleased mode.** Without `VEJAS_LEASES` or `VEJAS_OFFSETS`, the unit
  fails with the reason, and its supervisor tries again.
- **What tells the share a part is failing**: Kafka's errors, a fetch, a
  connection to the leader or an offset, never the bus's. Every instance
  shares the bus, so moving the part would not help. A fetch with no answer
  in 30 s opens a new connection: the client has no timeout of its own.
- **A batch it cannot read (rule 4, after the review of #96).** Its
  length field frames it, so the client reads on past it, and the batches
  after it in the same response are handed out. Then:
  - the skip never goes past the first batch read after it, whose CRC holds
    and checks its first offset. The letter gives the offsets skipped
    exactly, and nothing is counted lost. The header's last offset is a hint
    only, under a CRC that failed: following it, the review lost four
    readable batches under one letter saying "last unknown";
  - a known limit: the length field is outside the CRC, so one rewritten on
    the broker's disk, which a producer cannot do, puts the readable batches
    its frame covers in one letter that says it is exact when the frame
    ends where a later batch starts, and hands out as records the bytes a
    producer shaped as a batch, its CRC holding, when the frame ends on them
    inside a record's value;
  - a batch already dead-lettered, met again before the offset fetched, is
    passed over: no second letter, no further skip, and the offset fetched
    does not move. A broker that finds a batch by the last offset its header
    claims (Kafka 3.x) sends it first for every later offset its claim
    covers. This replaces "one offset further", which dropped one readable
    record a fetch there, with no letter. "Already dead-lettered" is what the
    partition remembers, its last 64 letters: a batch it has no letter of
    gets one from the offset fetched, even one that starts before it, after
    a restart or with an offset inside a batch it never met. It counted
    those offsets lost, with no letter (the review of #96, L2);
  - with nothing readable after it in the response, the partition fetches
    again at once with the most a response may bring, the frame cap. With
    nothing after it even then, it skips by the hint when the hint is below
    the high watermark, or else by one offset. The letter then says the last
    offset is unknown, and every offset skipped past the first is counted in
    `vejas_kafka_records_lost_total`. So is any offset no letter gives
    exactly;
  - a known limit: a broker answers from one segment. A batch that claims
    offsets past its segment, met again with nothing readable after it in
    that segment, stops the partition: it is passed over, and the fetch
    comes back the same. The partition does not step past it by itself.
    Once a minute it says it stopped, with its key in `VEJAS_OFFSETS` and
    the way on: stop the unit on every instance that runs it, set the key
    to the first offset after the batch, the first offset of the partition's
    next segment on the broker, and start the unit again. Each try fetches
    at the frame cap, so the pause between tries doubles, up to 5 s. Since
    a batch with no letter gets one, a restart without the key moved
    dead-letters the offset it stopped at and goes one offset on;
  - the first batch of a response whose length field goes past the
    response: since fetch v3 a broker sends the first batch whole, so the
    field is wrong, and where the batch ends is not known. The client sets
    it aside (`LengthPastEnd`), and the partition holds at the offset
    fetched, the batch dead-lettered once, as for offsets a log cannot have
    below. Its fetches failed before, so the share moved the partition from
    instance to instance, each failing the same way. A broker bounds a
    read by the last stable offset, so a batch whose field reaches past it
    comes with its real bytes only.
- **Offsets a log cannot have.** A batch's first offset is outside its CRC,
  so a broker's error or a byte rewritten on its disk could hand out records
  under offsets the log does not have (the review stored two at 1,000,000 in
  a partition of five). With the fetch's high watermark, the client sets
  aside a batch whose CRC holds and whose offsets go below 0, run backwards,
  reach the high watermark, or do not come after the batch before it.
  1. Nothing at or past the response's high watermark is stored or committed
     in that round.
  2. A batch past the high watermark that starts at the cursor, the offset
     after the last batch handed out, is one the log took while the broker
     read: Kafka reads the high watermark before the log. It is left for the
     next fetch, in silence.
  3. Any other such batch is dead-lettered once per partition (the last 64
     are remembered, so a broker that sends it again does not flood the dead
     letters), and the partition holds at the cursor: no skip, no commit
     past it. A line says so at most once a minute, and
     `vejas_kafka_batches_outside_log_total` counts it. The share is not
     told: another instance would read the same broker.
  4. A gap between batches below the high watermark is no reason: a
     compacted topic has them.
- **What a producer's bytes put on a hop, an event or a log line** is
  bounded. A header name that stays in Kafka is shown cut at 64 bytes once
  escaped, the cut giving its length; 16 are listed, then "and N more". An
  error that quotes a record, or the client's reason for refusing a batch, is
  cut at 1 KiB, and a batch set aside keeps no record bytes. The review sent
  one record with a 30 MiB header name: 556 MiB at the peak, against a bound
  of 41, and 150 MiB kept by the events. Now 30 MiB, and one short line.
- **The start.** Each of its steps (the cluster's connection and metadata,
  the topic's metadata, a partition's latest offset) has 30 s, its error
  naming the brokers, and gives way to a stop within 200 ms. The client
  passes over a broker that does not finish its connection, handshake and
  login within 10 s, by its address, and tries the next. A broker that took
  the connection and never answered held the start for good, a stop
  unheard.
- **The metadata's partitions** must be 0 to n-1, 10,000 at most. Any other
  list is refused at the start, with a message, and ignored after: the
  share walked every index up to the largest one named.
- **Order after a refusal that may clear**, a known limit. The partition
  holds at the refused record and sends it again with the records after it.
  Those of its chunk may be stored already: they reach the bus before it,
  and are dropped as copies when sent again. The driver counts them
  (`vejas_kafka_out_of_order_total`); a chunk the bus did not confirm as a
  whole may hold stored records that no answer names, and those are not
  counted.
- **A wrong password** stops the unit at once with the broker's reason (the
  client's patch 7). The supervisor's backoff makes about seven tries in the
  first minute.
- **A null value** is an empty payload with the header
  `Kafka-Tombstone: true`, which a flow reads in `envelope.headers` to tell a
  deleted key from an empty value, and the hop says it was null. The header
  is the driver's: a producer's header of that name stays in Kafka.
- **A producer's `traceparent`** continues its trace, with its trace id. Its
  sampled flag is not followed: the runtime records as its own setting says.
  Traceability is not the producer's to switch off.
  **Kafka's timestamp -1** is no time: the message gets no `Vejas-Time`, and
  the hop says so.
- **Lag** is the high watermark less the commit, as point 6 says, though a
  `read_committed` fetch stops at the last stable offset.
- **A partition added while the unit runs** is read from its earliest
  offset once the topic's metadata shows it, 30 s at most. The client looked
  a partition's leader up in metadata it cached when it was built, and
  failed on a partition added since until the unit restarted. A patch of
  the client asks a broker when the cache lacks the partition
  (`third_party/rskafka/PATCHES.md`).
- **An offset past the end** (`OFFSET_OUT_OF_RANGE` above the high
  watermark: the topic was recreated, or its log truncated) restarts at the
  earliest offset, counts no loss, and an event says the offset was past the
  end. Below the log start, the records in between are counted lost, and an
  event says how many.
- **Memory.** A semaphore of the process bounds the fetches that decode at
  once, `VEJAS_KAFKA_DECODES` (2). `VEJAS_KAFKA_DECODE_BYTES` (32 MiB) is the
  decode budget of one fetch; the runtime refuses to start when it is not a
  power of two of 1 MiB or more. The client reads no response past
  `FETCH_MAX_BYTES` plus the budget plus 1 MiB. The worst case per instance,
  its terms in the driver's doc, is
  `C + (H + U)·R + N·(B + S + max(P + 4 MiB, 2K + m))`: with the defaults,
  `C + (H + U) MiB + 139 MiB` when each response is `FETCH_MAX_BYTES`.
- **Left for step 3c**: the probe, the topology, the certified
  `kafka_source` recipe, and the `kcat` source recipe leaving the catalog.
- **GSSAPI** is refused when the manifest loads, with a reason that points
  to the `kcat` route.

**Amendment C (2026-12-05), the decisions of step 4, `kafka-out`:**

- **The batch loop is in the sdk.** `Ctx::consume_batches` takes a subject's
  messages in rounds of the shared durable consumer, up to `BATCH` messages
  or 16 MiB of payloads, and hands the batch to the driver. A keeper thread
  sends `+WPI` for each message in hand every third of the ack wait, so a
  batch held for minutes is not delivered again. Each message is then
  settled as the driver says: acked once its record is written, a dead
  letter when the broker refused it for good, or given back with a nak when
  the unit stops or fails. A pull round that fails once messages are in
  hand ends the batch: they are delivered and settled, then the unit fails.
- **Requests.** One request at a time per partition, of 1 MB of records at
  most, counted by their key, value and header bytes. A record larger than
  that goes alone. The partitions' requests run at once, on one connection
  and one login per partition.
- **A request refused for good** (`MessageTooLarge`, `RecordListTooLarge`,
  `InvalidRecord`, `InvalidTimestamp`, `CorruptMessage`) is split in half, in
  order, until the record it is about stands alone. That record is a dead
  letter with the broker's reason, and the others are written.
- **A refusal that may clear** holds the partition: the same request goes
  again after 200 ms, then after a pause that doubles up to 5 s, before any
  other message is taken. Every error the driver does not name is such a
  refusal, with no ceiling on tries, and the hold is said once a minute.
- **A produce with no answer within 45 s** is given up, its connection
  dropped, and the request goes again on a new one.
- **Copies.** Each retry of a held request can write it again when the
  broker had appended it: a timeout, `RequestTimedOut`,
  `NotEnoughReplicasAfterAppend`, or a leader that changed while the
  replicas acked. There is no fixed count. A try given up at 45 s can still
  be appended after the next request, so a log can hold R1, R2 and R1
  again, and a compacted topic can keep R1's older value. Each copy carries
  its message's `Vejas-Emit-Id`. The idempotent producer would remove them,
  and stays deferred (point 3).
- **Order.** A key's records keep their order within an instance while it
  runs. After a crash, what was not written comes back after the ack wait,
  behind newer records. Two instances do not order their records between
  them.
- **Partitions.** The metadata is read again before a batch once 30 s have
  passed, and when the broker does not know a partition. More partitions
  are written to from the next batch. Fewer means the topic was deleted and
  made again: the unit stops, gives back what it holds, and starts again on
  the new count, as it does when the topic is gone.
- **No tombstones.** An empty payload is written as an empty value. The
  sink writes no null value.
- **A record with no time** takes the time of each try, so a hold does not
  age it.
- **Repeated headers.** Each value of a name set twice is its own header,
  in the order it came (`Message::header_values`). A flow reads them
  joined.
- **Known limits**, left as they are:
  - The throttle wait of the client's patch runs inside the 45 s bound and
    the stop check. A bound or a stop that falls in it treats a written
    request as unanswered, and a copy follows. A broker bounds a throttle
    by its quota window, so this needs a long window.
  - The keeper sends `+WPI` while the bus link is down, under its lock.
    During an outage each can wait 5 s, and a stop waits for the pass.
  - The keeper's cadence comes from its own instance's
    `VEJAS_ACK_WAIT_SECS`. Two instances set differently overwrite the
    durable's ack wait, and one can let a batch it holds go to the other.
  - An error the driver does not name holds with no ceiling. A broker whose
    answer the client cannot read holds the sink for good.
  - `CorruptMessage` is refused for good, where Java's client tries again.
  - The 1 MB cap counts no framing. A request of many small records with
    many headers can pass the broker's limit, and is then split.
  - A batch checks its 16 MiB after each round of up to 64 messages, so it
    can reach 16 MiB and 64 of the server's largest payloads: 80 MiB at
    NATS's default of 1 MiB. Its records are copied once more for each
    request in flight while it is held.

**Amendment D (2026-12-24), a stop of `kafka-out`:** a stop or a reload of
the sink begins no produce request more, and waits for the answers to those
in flight, `VEJAS_STOP_SECS` at most, before it gives back what was not
written. A request with no answer by then is one more source of copies.

## Building it

Each step is its own pull request and leaves `master` green.

1. The patched copy in `third_party/rskafka`, wired through
   `[patch.crates-io]`, with its tests, `PATCHES.md` and the audit check. Its
   tests run in the broker job of point 7.
2. The lease module in the connector crate; the runtime, AMQP and IBM MQ on
   it.
3. `kafka-in`, with `e2e/kafka.sh` in that job.
4. `kafka-out`.
5. The two recipes certified; the `kcat` recipes leave the catalog, and the
   source example refuses a topic of several partitions; ADR-0022 marked
   superseded, except for Kerberos.
6. Detect units take the time in the order of point 4. Built 2026-12-09 on
   the engine's `Program::feed_json_with_time` (varpulis #342), which
   weighs a time the host gives with the payload's own fields in the same
   pass. A detect gives the message's `Vejas-Time` as an override when
   `Vejas-Time-Source` is `field`, and as a fallback otherwise
   (`time_hint` in `core/src/main.rs`). A value that is not an integer, a
   record's time below 0 and a time outside the years 1677 to 2262 give
   none, and never fail a message. A payload whose time fields hold no time
   in an accepted form takes the record's time, counted in the loss kind
   `times_unreadable_replaced`. A detect's own emits carry no `Vejas-Time`.
   `e2e/detect-record-time.sh` runs it on the bus.

## Consequences

- The runtime grows by about 1.2 MB, plus the driver's own code.
- No new C: the codecs and SASL are Rust, and TLS is the runtime's rustls.
  The only C compiled is ring's, which rustls brought already.
- We carry a fork until upstream carries its patches. They are rebased when
  upstream moves, and the audit script looks the fork up by name, since
  `cargo audit` does not check a path dependency.
- A topic's parallelism is its partition count, spread across instances
  without configuration.
- Kafka's tools show no group lag for the runtime; its metrics do.
- Downstream Kafka consumers may see a record twice after a crash, with the
  same `Vejas-Emit-Id`.
- A cluster that requires Kerberos still goes through `kcat`.

## Alternatives considered

- **Keep the `kcat` bridge (ADR-0022).** Its costs are measured above.
- **rdkafka.** The fullest coverage, Kerberos included. It brings a C
  compiler and OpenSSL into the build, a TLS stack beside rustls, and
  librdkafka's own threads. If Kerberos becomes a must, it goes in a
  standalone binary, as ADR-0038 says of a C library.
- **krafka.** In pure Rust and the most complete: groups, idempotence,
  transactions. It supports brokers from 3.9 only, which leaves out many
  clusters in service, has one main author, and breaks its API in minor
  releases. To look at again at 1.0.
- **A client of our own on kafka-protocol 0.18**, a codec of the protocol's
  messages. Connections, SASL, metadata and retries would be ours. It is the
  fallback if rskafka stalls.
- **kafka (kafka-rust) 0.10.** It sends every request at version 0: no record
  batches and no headers. Kafka 4.0 removed those versions (KIP-896).
- **samsa 0.1.** Pure Rust, rustls and SCRAM, with one release in the last
  sixteen months.
- **Consumer groups for assignment.** Point 2.
- **A standalone binary.** Point 6.
- **The producer's id from a record header.** Point 3.
