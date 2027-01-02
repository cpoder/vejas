# Brokers: Kafka, MQTT, AMQP, IBM MQ

Each broker got the integration its protocol deserves — a deliberate
spike-then-decide per broker (ADRs 0022, 0023, 0025, 0026, 0027):

| Broker | Shape | Why |
|---|---|---|
| **MQTT** | Hand-rolled 3.1.1 client, in-binary | The protocol is small; QoS 1 maps our at-least-once natively (source holds PUBACK until the bus confirms; sink acks the bus after PUBACK). Measured: 2 285 rt/s through a real mosquitto, QoS 1 both ways. |
| **Kafka** | Source: `kafka-in`, in-binary. Sink: `kafka-out`, in-binary | The source is the runtime's own client (ADR-0044): no consumer group, the topic's partitions shared among the instances under leases, offsets in `<stream>_OFFSETS` committed once the bus confirms. Certified against a real Apache Kafka in CI. `kafka-out` writes with the same client, and the `kafka_sink` recipe stands on it, certified the same way. A cluster that requires Kerberos is read and written with kcat through the [exec drivers](exec.md). |
| **AMQP / RabbitMQ** | First-class binary, pure Rust | amiquip (sync) + TLS via rustls over its mio loop — no OpenSSL anywhere. Consume→pub-ack→ack; a batch of publishes, persistent → confirms → acks. Certified against a real RabbitMQ in CI. |
| **IBM MQ** | First-class transactional binary | The no-loss guarantee is an *ordering*: MQGET under syncpoint → bus pub-ack → MQCMIT, in one process. Hand-declared MQI FFI, `dlopen` at runtime — builds with no MQ installed. MQCSP user/password auth. Verified live against a real queue manager: ordered drain, sink, and a bus-outage backout with zero loss. |
| **Pulsar** | Deferred, documented | The client crate imposes tokio + OpenSSL as hard deps and ~233 crates — the highest cost of the wave for the least established demand. The build path is written down for when a real user asks (ADR-0027). |

## MQTT: the session and its id

- **The session.** `mqtt-in` connects with a session the broker keeps under
  its client id, `CLIENT_ID` or `vejas-<unit>`. What is published at QoS 1
  while the source is away waits there, up to the broker's own bounds
  (mosquitto: `max_queued_messages`, 1000 by default), and comes when it is
  back. A session also keeps the subscriptions of an earlier `TOPIC`: their
  messages are acknowledged and not published, and the log says so once. A
  new `CLIENT_ID` makes a new session, and leaves the old one to the broker's
  expiry. When the broker has no session under the id, the log says `a new
  session at the broker (client id vejas-connector-x): what was published
  before it does not come`.
- **A renamed file.** The source goes on with its session: without a
  `CLIENT_ID`, the id is that of its place, the name of the file it was made
  for, which `GET /topology` gives as `place`.
- **Retained messages.** A message the broker keeps for new subscribers comes
  again each time the source connects. It has the header
  `mqtt-retained: true`, so a flow can tell it from a new one.
- **Headers.** Each message has `mqtt-topic`, the topic it came on: with
  `TOPIC = "sensors/+/temp"`, a flow reads which sensor spoke in
  `envelope.headers`. A sink sends these headers on only when a flow sets
  them. A topic with white space at an end is in no header: the bus would
  trim it.
- **Large messages.** One larger than the bus takes (`max_payload`) is a dead
  letter with its topic, its size and its beginning. It cannot be replayed.
- **A broker that is gone.** The source connects again when a ping, sent after
  half of `KEEPALIVE_SECS` with nothing else to send, has no answer for 10 s.
  After 10 s without a session, `/topology` shows why as the unit's last
  error, until the broker answers its subscription.
- **Cluster.** `mqtt-in` runs on one instance at a time. `mqtt-out` runs on
  every instance, each with the client id `<client id>-<instance>`: a broker
  closes a connection when another takes its id. Two deployments that share a
  broker need ids of their own.

Operational notes that matter:

- **Singleton because order** (MQ and AMQP sources): instances contend
  on a KV lease; exactly one consumes. A `kafka-in` unit takes one lease
  per partition instead, so its instances share the topic and each
  partition keeps its order. `*_COMPETING=1` opts into competing
  consumers when throughput outranks global order — destructive reads make
  competing duplicate-safe.
- **The lease of an MQ or AMQP source** is its own: the key names the queue,
  the bridge's name on the bus (`connector:<subject>`, or `VEJAS_AMQP_UNIT`
  for AMQP) and the queue manager or the vhost, not the broker's address, so
  that instances may reach different nodes of one cluster. Two bridges that
  read queues of one name from two brokers, on the same vhost and into the
  same subject, need a `VEJAS_AMQP_UNIT` each. A bridge stands by while an
  instance of 0.8.0 or earlier holds its queue, under a key that names the
  queue alone: upgrade or stop every one of those. To go back to them, stop
  every newer instance first.
- **IBM MQ packaging**: the redistributable client needs its full directory
  structure; `lib64` alone segfaults inside `libmqic`. Point `VEJAS_MQ_LIB`
  at `<extract>/lib64/libmqic_r.so`.
- **Key, headers, time** (ADR-0042, ADR-0043): AMQP maps them both ways
  (application headers, the `timestamp` property in seconds, `message_id` as
  the emit id; the key as routing key with `VEJAS_AMQP_KEY_ROUTES=1`, which
  needs `VEJAS_AMQP_EXCHANGE`). The source gives each delivery an id of its
  own on the bus, `amqp:<unit>:<queue>:<digits>`, the same at every try to
  store it, so that the stream holds it once; a delivery that the broker makes
  again has another. `VEJAS_AMQP_DEDUPE_MESSAGE_ID=1` asks for
  `amqp:<unit>:<queue>:<message_id>` instead. A sink that reads the source's
  subject sends the id as `message_id`,
  and a sink sends on the headers it let in only when a flow sets them. A
  value past AMQP's 255 bytes never closes the connection, and both ends open
  theirs again after a loss. The IBM MQ bridge maps a message's descriptor,
  as [IBM MQ](#ibm-mq) below says. MQTT 3.1.1 has no headers. `kafka-out` writes the key, each header in
  order and the time, and the emit's id as `Vejas-Emit-Id`.
- **The AMQP sink** runs on the loop of the other sinks. It publishes up to 64
  messages or 1 MiB, each persistent (`delivery_mode` 2), and acks each on the
  bus once the broker confirms it: for a durable queue, once it is on disk. A
  queue that is not durable keeps nothing across a restart of the broker,
  whatever is written to it. Until then the messages stay in progress; a stop
  gives back, first to last, those with no answer within `VEJAS_STOP_SECS`.
  - `VEJAS_AMQP_DURABLE` is required: the name of the sink's place on the bus,
    one for each sink.
  - While the connection is away the sink holds, opens it again after half a
    second, then twice as long each time up to 30 s, and sends again what has
    no answer.
  - After 30 s without a confirm the sink asks the broker, on the connection it
    publishes on, whether it is there, and again each 30 s. A broker that
    answers within 10 s, such as one whose quorum queue has no majority, gets
    nothing again: the sink holds, the log and `/topology` say `the broker
    answers, and has confirmed none of <n> messages for <s> s`, and a person
    can release a message, which leaves the others waited for. A confirm ends
    the hold. With no answer within 10 s, the connection is lost.
  - While the broker blocks its publishers (a memory or disk alarm) the sink
    says `the broker is blocked: <reason>` and waits with its messages in hand.
  - A message the broker returns (312 NO_ROUTE), refuses (`basic.nack`) or
    closes the channel on (406 for a body over its limit, 403 for a key the
    user may not write to) goes again 1, 5, 15 and 30 s later, and is a dead
    letter at its fifth failure, with the broker's words. When the broker
    closes the channel with several messages unanswered, they go again one at
    a time, and the one that closes it alone is the one that fails. One
    published before it that had no confirm yet may be queued twice, and the
    copies are told by their `message_id`, which is the same.
  - The headers `CC` and `BCC` are lists of routing keys for RabbitMQ: the
    sink does not send them, and says so once.
- **The AMQP URL** is `amqp[s]://user:password@host:port/vhost`, user,
  password and vhost percent-decoded (`%2F` for a `/`), the host a name or an
  address, the vhost `/` when the URL has no path. Its parameters are
  `heartbeat`, `connection_timeout` and `channel_max`; another one stops the
  start. Opening a connection has 10 s, closing it 5 s, and no line of the
  bridge shows a password. Each address of the host's name has its share of
  the 10 s, 3 s at least, and one that says nothing or fails its opening leaves its place to
  the next.
- **A connection cut without a word**, by a firewall or a balancer that
  forgets it, is seen after two heartbeats. With `heartbeat=0`, or a broker
  whose heartbeat is 0 (the smaller of the two counts), it is seen after about
  twelve minutes: 60 s, then the system's nine probes, 75 s apart.
- **At its start** a bridge, IBM MQ or AMQP, needs the bus and its broker: with
  one of them away it ends with status 1 and a line that says `fatal`. Run it
  under something that starts it again, `restart: unless-stopped` in a compose
  file for instance. Once it has read or sent, it waits for both.
- A holder of an AMQP source's lease that is cut from its broker keeps the
  lease, so a stand-by that could reach the broker does not read meanwhile.
- **The AMQP source** reads `VEJAS_AMQP_QUEUE`, required, as its owner made
  it: a classic or a quorum queue, with any arguments. It declares it
  passively, so it makes no queue and changes none, and one that is not there
  stops the start. It takes 64 messages at most before it acks them
  (`basic.qos`), and each is acked once the stream stored it. Those 64 are in
  its memory whatever their size.
  - A refusal that may clear (a full stream, no leader) keeps the message in
    hand: it is tried again after a pause that doubles up to 30 s, and nothing
    behind it goes before it. At a stop, or when the lease is lost, the
    connection closes and the broker puts back what was not acked, where it
    was. An instance that is frozen for longer than its lease closes it only
    when it runs again: what it had taken then comes after later messages.
    The same holds when the broker does not answer the close within 5 s: the
    source reads on through a new connection, and what it had taken on the
    former one comes after later messages.
    RabbitMQ closes a channel that holds a message unacked for its
    `consumer_timeout` (30 minutes by default): the source then opens it again,
    and a message stored meanwhile may be stored twice.
  - A message the bus can never store (over `max_payload` or a stream's own
    size limit, a sealed stream) goes back to RabbitMQ with `basic.reject` and
    no requeue, and is a dead letter without the body: queue, `message_id`,
    size and reason. A message that fits only without its headers goes without
    them, and the log says so once.
  - A source that takes over a lease while the broker is down tries again, as
    a source that ran does. After five connections lost in a row without one
    message stored, the line says which queue, and that its first message may
    be one that the client cannot read.
- **What an AMQP message says** goes on the bus as headers: its application
  headers, and `content-type`, `content-encoding`, `amqp-correlation-id`,
  `amqp-reply-to`, `amqp-type`, `amqp-app-id`, `amqp-expiration`,
  `amqp-priority` and `amqp-user-id` for the properties of those names. A sink
  sends each of them as the property when a flow sets it, except
  `amqp-user-id`: the broker takes a message's user from nobody but the user
  that is connected. A number in an application header goes as its digits, a
  list or a table as JSON, bytes as `hex:` and their hexadecimal, and so does
  any string or property that is not UTF-8. A header the bus cannot hold (a
  name of the bus's or the runtime's, a line break or a space at an end of its
  value, no value, or the name of a property the message has) stays in AMQP,
  and the log names it once.
- **Give the queues Vejas reads a dead-letter exchange**, so that RabbitMQ
  keeps the body of a message the source rejects, with a policy
  (`rabbitmqctl set_policy vejas-dlx '^orders$' '{"dead-letter-exchange":"orders.dlx"}' --apply-to queues`)
  or with the queue's `x-dead-letter-exchange` argument. Bind the exchange to
  another queue than the one the source reads.
- **A record's headers in `kafka-in`** (ADR-0044, point 4) go on the bus in
  order. A header with a null value goes with an empty value, and the hop
  says `header trace (null: sent empty)`. A header whose name is not UTF-8
  text stays in Kafka, the record goes on without it, and the hop names it.
  A null `traceparent` or `tracestate` gives no trace context. A reserved
  name (`Nats-*`, `Vejas-*`) and a binary value stay in Kafka too, named by
  the hop.
- **White space at an end.** The bus's headers are trimmed when they are
  read, so a key or a header value that begins or ends with a space, a tab
  or other white space does not go on them. `kafka-in` leaves it out and the
  hop names it (`key (a space at one of its ends)`); the record goes on
  without it. The AMQP bridge leaves such a header in AMQP.
- **A renamed `kafka-in` file** goes on from its offsets. They are kept under
  the source's place, the name of the file it was made for, which `GET
  /topology` gives as `place`: read it there before you put an offset back by
  hand. At a first start of a topic the log says `first start on topic orders:
  from now on (START = "latest"), 12340 earlier records are not read`, or
  `from the earliest record`.
- **The log a `kafka-in` offset belongs to** (ADR-0044, point 2). A commit
  in `<stream>_OFFSETS` is the next offset to read, a whole number, and the
  header `Vejas-Log` of its write names the cluster's id and the topic's id.
  - A topic deleted and made again is read from its earliest record,
    whatever `START` says, and the unit says the event `log_changed`. While
    the unit runs it sees that within 30 s, and starts again: records read
    in between may be read twice, and none is skipped.
  - When `BROKERS` names another cluster, the unit takes a first start on
    it: `START=latest` begins at the offsets of that moment, `earliest` at
    the first records. It says `log_changed` too.
  - To go on from an offset you choose, stop the unit on every instance that
    runs it, then `nats kv put VEJAS_OFFSETS
    'kafka.connector=3Aorders_in.orders.0' 5`, and start it again (the key
    holds the unit's `place`). A value
    written so names no log: it is taken for the topic in front, and gets
    its name. A value that is no whole number holds the partition, which
    says it in `last_error`, and the unit goes on once it is one.
  - A broker before Kafka 2.8 gives no topic id, so a topic made again there
    is met only when the new log is shorter than the commit.
  - A log that an election outside the in-sync replicas cut back, and that
    has grown past the commit again, is not seen: its name is the same.
- **A `kafka-in` subject must be stored by a stream.** A record whose
  subject no stream stores holds its partition, and its offset is not
  committed. The runtime's stream is made again when it is gone, and a unit
  whose buckets are gone from the bus starts again, which makes them. A bus
  that came back empty has lost the offsets. A unit that was running sees it
  within 30 s, by the record of its first start, whoever made the buckets
  again. It then goes on where it was under `START=latest`, and reads the
  topic again from its earliest record under `START=earliest`; either is the
  event `offsets_lost`. Several instances may each read a few records again:
  each knows the place of a partition that another one holds from its last
  look, 30 s old at most. A unit that starts afterwards takes a first start,
  and so does one that is stopped or reloaded before it saw the loss.
- **A record that the stream refuses for a while**, as a full one does, holds
  its partition, which tries again from that record. The records behind it
  that the stream has stored are not sent again meanwhile. After a restart or
  a hand-over of the partition they are sent once more, and the stream drops
  them as copies within its duplicate window.
- **A record that fits the bus only without its headers** goes without them,
  and its hop names each.
- **A `kafka-in` partition that cannot be read**, for want of a leader for
  one, is tried again until it can. After 10 s of that the unit's
  `last_error` in `/topology` says `partition 1 is not read:` with the
  client's words (and `(and 2 more)` with three such partitions), its status
  still `running`, since the others are read; it is cleared once they are
  read again.
- **A `kafka-in` offset that cannot be committed**, as when the bus does not
  take the write, is said in the log. After 60 s of it the unit's `last_error`
  in `/topology` says `the offset of partition 1 is not committed since` with
  the time, and the bus's words (and `(and 2 more)` with three such
  partitions). The records go on meanwhile, since the stream takes them, and
  the next start of the unit reads again from the last committed offset. It is
  cleared once the commits are written again.
- **A `kafka-in` partition that stopped** (ADR-0044, amendment B). The
  runtime's own Kafka source reads past a batch it cannot read, with a dead
  letter. One case stops the partition: a batch whose header claims offsets
  past the end of its segment, with nothing readable after it there. The
  log then says once a minute `stopped at offset N, below its high
  watermark H`, and names the partition's key in `<stream>_OFFSETS`. To go on,
  stop the unit on every instance that runs it (stop the instances, or
  rename its file so that its name starts with `_` and call `POST /reload`),
  set the key to the first offset of the partition's next segment, for
  example `nats kv put VEJAS_OFFSETS 'kafka.connector=3Aorders_in.orders.0' 5`,
  and start the unit again. A segment's file in the partition's directory
  on the broker is named after its first offset. A first batch whose
  length field goes past the fetch's response holds its partition the
  same way, with a letter, and the same steps get it going with another
  offset. That batch can sit in the middle of its segment, with readable
  batches after it, and the next segment's first offset would pass over
  them with no letter. Set the key to the offset after the `last_offset`
  its letter gives, or, when the letter says `unknown`, to the first
  offset of the batch that follows it in the segment.
- **The probe and the topology of a `kafka-in` unit** (ADR-0044, point 6).
  The connector's test, from the panel, `POST /connectors/test`, the CLI or
  the MCP tool, connects, logs in and reads the topic's metadata, then says
  for each partition where its commit in `<stream>_OFFSETS` stands: within the
  log with how far behind, below the log start with the records lost to
  retention, past the high watermark, of another log, a value
  that is no offset, or not committed yet. A wrong
  password, a missing topic and a broker that does not answer each fail
  with their own message, after one try. The probe commits nothing, joins
  no consumer group, takes no lease and makes no topic or bucket, so it
  can test a unit that runs, or one in a package that is not enabled. In
  `/topology`, the unit shows its topic, the instance that holds each
  partition's lease, and the lag of each partition the instance holds; the
  lag of the others is on the instance that holds them. A public page
  shows the topic alone.
- **`kafka-out`** (ADR-0044, point 5). The instances of the sink share its
  subject through one durable consumer. It produces with `acks=all`, one
  request at a time per partition, and acks a message once the broker has
  answered for its record, so a crash in between writes the record again
  when the bus delivers the message again. A retry can write a record again
  too: each try of a held request that the broker had appended before it
  refused or timed out is one more copy, with no fixed count, and a try
  given up after 45 s can still land after the next request. Each copy
  carries its message's `Vejas-Emit-Id`. A key picks the partition as
  the Java client's default partitioner does, so a key lands where the
  topic's other producers put it; a message with no key goes to one
  partition per batch, in turn. A key's records keep their order within an
  instance while it runs: after a crash, what was not written comes back
  after the ack wait, behind newer records. Two instances that share the
  subject do not order their records between them. A refusal that may clear, such as a timeout or no
  leader, holds the batch: the partition tries again, with a pause that
  grows to 5 s, before any other message is taken, and the bus is told the
  messages are still in progress. After two seconds the hold is seen and ended
  as any sink's ([a sink holds](../concepts/connectors.md#while-its-system-is-down-a-sink-holds)):
  `held` in `/topology`, on `vx.flow.events` and in `/metrics`, and
  `POST /hold/release` makes a dead letter of the first message held, the
  others going back to the bus to come first. A record the broker refuses for good,
  such as one too large, is a dead letter with the broker's reason, and
  the records around it are written. A message keeps its headers, a name
  set twice as two headers in the order they came, and gains
  `Vejas-Emit-Id` and the trace in `traceparent` and `tracestate`. A
  message with no time takes the time of the produce, and its hop says
  so. The sink creates no topic: a missing one is said at each start, and
  a topic deleted while it runs fails the unit, the messages it held left
  on the bus until the topic is back. Partitions added to the topic are
  found within 30 s; a topic made again with fewer partitions fails the
  unit, which starts again on them. The sink opens one connection, with its
  own login, for each partition it writes.
  Settings: kafka-in's connection settings, `TOPIC`, `SUBJECT` (wildcards
  allowed), `COMPRESSION` (`none`, `gzip`, `lz4` by default, `snappy` or
  `zstd`) and `BATCH` (500 messages, 1000 at most). The probe connects,
  logs in and reads the topic's partitions, and writes nothing; the topic
  is in `/topology`.
- Recipes: [`mqtt_source`… `mq_sink`](https://github.com/cpoder/vejas/tree/master/docs/examples/connectors) — env families in each `.env.example`.

## IBM MQ

`connectors/mq` (ADR-0023) is a source or a sink of one queue. It opens its
connection to the queue manager again when it is gone, after half a second, then
twice as long each time up to 30 s; after a refused credential (2035) it waits
10 minutes, so that a password that changed locks no account. Only a first
opening that fails ends the process, and not that of a source that takes over a
lease: it tries again, as a source that ran does. A call that the client library
does not answer is not cut short: the calls are made on the thread that
connected, since a handle belongs to its thread.

**The text a source reads.** It asks for UTF-8 (CCSID 1208) and for the message
without its properties (`MQGMO_CONVERT | MQGMO_NO_PROPERTIES`), so a message of
a mainframe or of a JMS sender arrives as its text. What the queue manager could
not convert (a message without a format, for one) goes as it is, with the
headers `mq-ccsid`, `mq-encoding` and `mq-format`, and the log says so once for
each format and CCSID. A header that stays before the body (`MQHRF2` with
folders of its own, `MQDEAD` on a dead-letter queue) stays there, and
`mq-format` says which.

**What a message says beside its body** goes as headers of the source's own:
`mq-message-id` and `mq-correlation-id` (48 hexadecimal digits, left out when
all zeros), `mq-reply-to-queue` (`QUEUE` or `QUEUE@QMGR`) and `mq-user`. The
put's date and time are the message's time.

**The id on the bus** is one that the source draws for the message,
`mq:<unit>:<queue>:<digits>`: every try to store it has the same, also when it
went back to the queue and was read again, so that the stream holds it once.
Two messages that share a message id have one each. With
`VEJAS_MQ_DEDUPE_MESSAGE_ID=1` the message id is the id on the bus, as
`mq:<unit>:<queue>:<hex>`, and the stream holds one message per message id
within its duplicate window.

**The sink** runs on the loop of the other sinks. It puts up to 64 messages or
1 MiB in one unit of work, each persistent, commits them once, and then acks
them on the bus. `VEJAS_MQ_DURABLE` is required: the name of the sink's place on
the bus, one for each sink; its dead letters are those of
`connector:<durable>`. A body that is UTF-8 goes with CCSID 1208 and format
`MQSTR`, another with no format (`MQFMT_NONE`). The emit's id goes as the
message id (the first 24 bytes of its SHA-256), so a message sent again has the
same one; without an id the queue manager makes it. A flow sets
`mq-correlation-id` (48 hexadecimal digits) and `mq-reply-to-queue`
(`QUEUE` or `QUEUE@QMGR`); with `VEJAS_MQ_DEDUP_FIELD` the CorrelId is made of
that field of the body unless the flow set it, and a body without the field is a
dead letter. Other headers, the key and the time are not put, and the log says
so once for each. To answer a request that came from MQ:

```
source "vx.mq.requests"

emit "vx.mq.replies", {status: "accepted"}, {headers: {"mq-correlation-id": envelope.headers["mq-message-id"]}}
```

| What the queue manager answers | What the sink does |
|---|---|
| The connection is gone (2009, 2018, 2059, 2161, 2162, 2202, 2203, 2279, 2537, 2538) | holds, opens it again, sends again what was not committed |
| The connection is gone at the commit, or its outcome is mixed or not known (2123, 2124) | sends the unit of work again, and says that its messages may be on the queue twice |
| The unit of work was backed out (2003) | sends it again one message at a time; one that gets it alone fails |
| The queue never takes the message (2030, 2031, 2048, 2218) | that message is a dead letter, with the reason and its length; the others go |
| The unit of work takes no more (2024) | commits what was put, and goes on in another |
| The queue takes nothing now (2051, 2053, 2056, 2102, 2192) | commits what was put, and holds until it takes messages again |
| Not authorised at the connection (2035) | holds, and tries again after 10 minutes, or at a restart |
| Any other reason, 2035 on a put included | that message fails, comes again, and is a dead letter at its fifth failure |

**What is proved where.** CI runs the program against a stand-in of the client
library (`connectors/mq/stand-in`) and a real bus (`e2e/mq.sh`): the reasons
above, the text of code pages 819 and 500, message properties, persistence, the
ids and the settings. On 2026-08-23 an earlier build was run against a real queue
manager: connection with a user and password, a drain, a sink, and an outage of
the bus. What this page says of conversion, of persistence and of the reason
codes is not yet seen on a real queue manager.

## Kafka: the settings of `kafka-in`

| Setting | Default | What it says |
|---|---|---|
| `BROKERS` | required | `host:port` of one broker or more, comma-separated. |
| `TOPIC` | required | The topic read. |
| `SUBJECT` | required | The subject its records go to on the bus, with no wildcard. |
| `SECURITY` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`. |
| `SASL_MECHANISM` | required with SASL | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER`. |
| `USERNAME`, `PASSWORD` | | The login of `PLAIN` and SCRAM; the password is a `secret()`. |
| `TOKEN_URL`, `CLIENT_ID`, `CLIENT_SECRET`, `SCOPE` | | The token of `OAUTHBEARER`; the client's secret is a `secret()`. |
| `CA` | the public roots and the machine's | A PEM file of the authorities that sign the brokers' certificates. They alone then say who signs ([Certificates](../concepts/connectors.md#certificates)). |
| `CLIENT_CERT`, `CLIENT_KEY` | | A client certificate, for mutual TLS; each a `secret()`. |
| `START` | `earliest` | `earliest` or `latest`: where the unit's first start reads from. A rule that counts over the history of several partitions: [sources that lag](../concepts/detects.md#sources-that-lag-sources-that-catch-up). |
| `TIME_FIELD` | | A top-level field of the records' JSON values that gives the message's time, an RFC 3339 text or milliseconds since 1970, in place of the record's. A number below 100000000000 is read as milliseconds too, and the hop says so. |
| `FETCH_MAX_BYTES` | `1048576` | The bytes a fetch asks for, from 1024 to 67108864. |

## Kafka: what one answer holds

A fetch reads an answer of `FETCH_MAX_BYTES`, the decode budget
(`VEJAS_KAFKA_DECODE_BYTES`) and 1 MiB at most, 34 MiB by default. A broker
answers with at least one whole batch. A batch larger than that bound on the
wire holds its partition, and the log names the two settings. A batch larger
than the decode budget once decoded is a dead letter.

## Kafka: tombstones and copies

- A tombstone that `kafka-in` reads and `kafka-out` writes arrives in the
  other topic as an empty value with the header `Kafka-Tombstone: true`.
- **A stop or a reload of `kafka-out`** begins no request more and waits for
  the answers to those in flight, 5 s at most (`VEJAS_STOP_SECS`). Each
  message is settled by its answer, and those never sent go back to the bus,
  first to last. A batch that waits between two tries stops at once.
- A record of `kafka-out` can be written twice in three cases: a crash, a try
  given up or refused after the broker appended it, and a stop whose answer
  does not come within 5 s. The log then says how many messages had no answer.
  Each copy carries its message's `Vejas-Emit-Id`.
