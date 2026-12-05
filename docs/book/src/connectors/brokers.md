# Brokers: Kafka, MQTT, AMQP, IBM MQ

Each broker got the integration its protocol deserves — a deliberate
spike-then-decide per broker (ADRs 0022, 0023, 0025, 0026, 0027):

| Broker | Shape | Why |
|---|---|---|
| **MQTT** | Hand-rolled 3.1.1 client, in-binary | The protocol is small; QoS 1 maps our at-least-once natively (source holds PUBACK until the bus confirms; sink acks the bus after PUBACK). Measured: 2 285 rt/s through a real mosquitto, QoS 1 both ways. |
| **Kafka** | Source: `kafka-in`, in-binary. Sink: exec-bridge over `kcat` | The source is the runtime's own client (ADR-0044): no consumer group, the topic's partitions shared among the instances under leases, offsets in `VEJAS_OFFSETS` committed once the bus confirms. Certified against a real Apache Kafka in CI. A cluster that requires Kerberos is read with kcat through the [exec drivers](exec.md). The sink stays an exec bridge over kcat (ADR-0022) until `kafka-out`. |
| **AMQP / RabbitMQ** | First-class binary, pure Rust | amiquip (sync) + TLS via rustls over its mio loop — no OpenSSL anywhere. Consume→pub-ack→ack; publish→confirm→ack. Certified against a real RabbitMQ in CI. |
| **IBM MQ** | First-class transactional binary | The no-loss guarantee is an *ordering*: MQGET under syncpoint → bus pub-ack → MQCMIT, in one process. Hand-declared MQI FFI, `dlopen` at runtime — builds with no MQ installed. MQCSP user/password auth. Verified live against a real queue manager: ordered drain, sink, and a bus-outage backout with zero loss. |
| **Pulsar** | Deferred, documented | The client crate imposes tokio + OpenSSL as hard deps and ~233 crates — the highest cost of the wave for the least established demand. The build path is written down for when a real user asks (ADR-0027). |

Operational notes that matter:

- **Singleton because order** (MQ and AMQP sources): instances contend
  on a KV lease; exactly one consumes. A `kafka-in` unit takes one lease
  per partition instead, so its instances share the topic and each
  partition keeps its order. `*_COMPETING=1` opts into competing
  consumers when throughput outranks global order — destructive reads make
  competing duplicate-safe.
- **IBM MQ packaging**: the redistributable client needs its full directory
  structure; `lib64` alone segfaults inside `libmqic`. Point `VEJAS_MQ_LIB`
  at `<extract>/lib64/libmqic_r.so`.
- **Key, headers, time** (ADR-0042, ADR-0043): AMQP maps them both ways
  (application headers, the `timestamp` property in seconds, `message_id` as
  the emit id; the key as routing key with `VEJAS_AMQP_KEY_ROUTES=1`, which
  needs `VEJAS_AMQP_EXCHANGE`). The source puts no id on the bus unless
  `VEJAS_AMQP_DEDUPE_MESSAGE_ID=1` asks for `amqp:<unit>:<queue>:<message_id>`,
  and a sink sends on the headers it let in only when a flow sets them. A
  value past AMQP's 255 bytes never closes the connection, and both ends open
  theirs again after a loss. The IBM MQ bridge puts the body alone for now and says once which parts it did
  not put. MQTT 3.1.1 has no headers. The `kafka_sink` recipe says
  `OPTIONS = "key,headers"` and passes the key as `kcat -k` and each header
  as `-H name=value`, quoted by `jq`. The headers are on kcat's command
  line, which `ps` shows on the host. `kcat` has no option for a record's
  time: a flow that sets one on the recipe's subject does not start.
- **AMQP refusals**: a sink publishes every message mandatory, so one that
  no queue takes comes back with 312 NO_ROUTE, goes again a second later,
  and is a dead letter after 5 deliveries. A broker `basic.nack` comes again
  when the ack wait runs out, and the log counts it. A source gives a
  message the bus can never store (over `max_payload` or a stream's own
  size limit, a sealed stream) back to RabbitMQ with `basic.reject` and no
  requeue, and writes a dead letter without the body: queue, `message_id`,
  size and reason. A message that fits only without its headers goes
  without them, and the log says so once. A refusal that may clear (a full
  stream, no leader) sends the message back to its queue after a pause that
  doubles up to 30 s.
- **Give the queues Vejas reads a dead-letter exchange**, so that RabbitMQ
  keeps the body of a message the source rejects. Set it with a policy:
  `rabbitmqctl set_policy vejas-dlx '^orders$' '{"dead-letter-exchange":"orders.dlx"}' --apply-to queues`.
  The `x-dead-letter-exchange` queue argument stops the source at start: it
  declares its queue without arguments, and RabbitMQ refuses a declare
  whose arguments differ (406 PRECONDITION_FAILED). Bind the exchange to
  another queue than the one the source reads.
- **A `kafka-in` partition that stopped** (ADR-0044, amendment B). The
  runtime's own Kafka source reads past a batch it cannot read, with a dead
  letter. One case stops the partition: a batch whose header claims offsets
  past the end of its segment, with nothing readable after it there. The
  log then says once a minute `stopped at offset N, below its high
  watermark H`, and names the partition's key in `VEJAS_OFFSETS`. To go on,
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
  for each partition where its commit in `VEJAS_OFFSETS` stands: within the
  log with how far behind, below the log start with the records lost to
  retention, past the high watermark, or not committed yet. A wrong
  password, a missing topic and a broker that does not answer each fail
  with their own message, after one try. The probe commits nothing, joins
  no consumer group, takes no lease and makes no topic or bucket, so it
  can test a unit that runs, or one in a package that is not enabled. In
  `/topology`, the unit shows its topic, the instance that holds each
  partition's lease, and the lag of each partition the instance holds; the
  lag of the others is on the instance that holds them. A public page
  shows the topic alone.
- Recipes: [`mqtt_source`… `mq_sink`](https://github.com/cpoder/vejas/tree/master/docs/examples/connectors) — env families in each `.env.example`.
