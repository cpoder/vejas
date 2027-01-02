# Observability

Four windows into a running runtime, all built in — no sidecar, no agent
to install (ADR-0016): a **metrics** endpoint to scrape, **traces** to a
collector, the **trace record** that keeps each event's path in NATS for the
panel and your agent, and a live **event ring** to see what each flow just did.

## Metrics — Prometheus

`GET /metrics` is always on, plain Prometheus exposition:

```
vejas_up 1
vejas_units{kind="flow"} 4
vejas_units{kind="connector"} 3
vejas_flow_restarts{unit="order_sync"} 0
```

Gauges (up, supervised units by kind, restarts per unit) come live from the
supervision registry; the flow hot path adds counters and latency
histograms. Point your Prometheus at the panel port and you have unit
health, throughput, and error rate with no other setting on the runtime.
`vejas_runs_held_bytes` is what the runs hold together, counted a MiB at a
time, against `VEJAS_RUNS_MAX_BYTES`, and `vejas_runs_refused_total` counts
the runs refused because of it, shown runs included.

With `VEJAS_READ_TOKEN` set, `/metrics` asks for a credential (ADR-0048). Give
Prometheus the read token, from a file that holds it alone:

```yaml
scrape_configs:
  - job_name: vejas
    static_configs:
      - targets: ["vejas.example:8686"]
    authorization:
      credentials_file: /etc/prometheus/vejas-read-token
```

The agent's calls (`VEJAS_AGENT_TOKEN`) are counted by what became of them,
refusals included, and each leaves a line in the log
([governed mode](governed-mode.md)):

```
vejas_agent_calls_total{outcome="served"} 112
vejas_agent_calls_total{outcome="door"} 3
vejas_agent_calls_total{outcome="rate"} 0
```

`/topology` and `vejas_topology` give `dead_letters`: `letters`, `limit` and `oldest`, when the stream stored its first (epoch seconds); null before there is a queue.

### Every family

All that `/metrics` writes. Some families by unit have series at 0 from the
start, also for units that never count them; the others have none before a unit
has something to count.

The runtime:

- `vejas_up`: 1 while the runtime serves.
- `vejas_units{kind}`: supervised units, by kind.
- `vejas_bus_connected`: 0 while the connection to the bus is down.
- `vejas_environment_info{name,digest}`: 1, for a project with an `environments/` folder or a runtime with `VEJAS_ENVIRONMENT`: the environment, and eight characters that two machines with the same values share.
- `vejas_runs_held_bytes`: what the runs hold together.
- `vejas_runs_refused_total`: runs refused for what the runs hold together.
- `vejas_stream_bytes`: what the runtime's stream holds.
- `vejas_stream_max_bytes`: what it holds at most; absent with no limit in bytes.
- `vejas_http_requests_failed_total`: requests of the panel and API server that stopped on an error of the runtime.
- `vejas_agent_calls_total{outcome}`: calls on the agent's credential, by what became of them.
- `vejas_tls_certificate_end_timestamp_seconds`: when the certificate the runtime serves ends, in seconds since 1970; absent when it speaks in clear.
- `vejas_api_token_keys_read_timestamp_seconds`: when the keys of the identity provider whose tokens open the API were last read, in seconds since 1970; absent without `@tokens` in the file of clients, or before they are read once.

Units:

- `vejas_unit_up{unit,kind}`: 0 while the unit is stopped.
- `vejas_unit_failing{unit,kind}`: 1 while the unit is failing, held or waiting.
- `vejas_flow_restarts{unit}`: restarts by the supervisor since the unit was loaded.
- `vejas_events_processed_total{unit,result}`: events processed, `ok` or `error`.
- `vejas_event_duration_seconds{unit}`: time to process an event, a histogram (`_bucket`, `_sum`, `_count`).
- `vejas_emits_published_total{unit}`: messages the unit published to the bus.
- `vejas_emit_duplicates_total{flow}`: those the stream dropped as copies, for a rule too (`flow="detect:…"`).
- `vejas_dead_letters_total{unit}`: messages it dead-lettered.
- `vejas_flow_held{unit,service}`: 1 while it holds its message; `service="the bus"`
  while it waits for a stream to store what it emits.
- `vejas_hold_probes_total{unit}`: probes made while it held.
- `vejas_breaker_trips_total{unit}`: times it stopped after dead letters in a row.
- `vejas_flow_panics_total{unit}`: panics a flow caught.
- `vejas_fetch_rounds_total{unit}`: pull rounds of its consumer loop.
- `vejas_fetch_messages_total{unit}`: messages those rounds returned.
- `vejas_round_seconds_sum{unit,phase}`: time of the loop, by phase: `fetch`, `process`, `barrier`.
- `vejas_unit_oldest_waiting_seconds{unit}`: how long the oldest message that waits for it has been in the stream.
- `vejas_unit_waiting_messages{unit}`: how many wait for it.
- `vejas_unit_unread_let_go_total{unit}`: looks that saw the stream let go of messages it was not given.
- `vejas_stream_unseen_total`: messages the stream let go of while the bus was not reached, at most.

Rules (`detect` units):

- `vejas_snapshots_total{unit}`: snapshots taken.
- `vejas_snapshot_seq{unit}`: the stream sequence the latest snapshot stands for.
- `vejas_snapshot_bytes{unit}`: its size.
- `vejas_snapshot_seconds_sum{unit}`: time spent taking and storing snapshots.
- `vejas_restores_total{unit}`: restarts that restored a snapshot.
- `vejas_restore_seq{unit}`: the sequence the last restore resumed at.
- `vejas_detect_losses_total{unit,kind}`: what the engine lost without an error.
- `vejas_detect_timer_emits_total{unit}`: messages its timers published.
- `vejas_detect_aged_out_total{unit}`: sequences that went from the stream before it read up to them.
- `vejas_detect_rebuilt_total{unit}`: times its state was read back from the stream.
- `vejas_detect_panics_total{unit}`: panics it caught.

`http-in`:

- `vejas_http_rejected_total{unit}`: connections or requests refused past a bound, or for want of a thread.
- `vejas_requests_refused_total{unit,status}`: requests refused, by the status answered.
- `vejas_signature_failures_total{unit,reason}`: requests refused for their signature.

Services that [keep their answers](../concepts/composition.md#an-answer-that-is-kept),
once one was asked; each instance counts its own:

- `vejas_service_answers_total{service,from}`: answers of the service `package:service`, those that a call asked of its system (`from="system"`, failed calls too) and those given without one (`from="kept"`).
- `vejas_service_kept_bytes`: what the kept answers of all services take; 0 when none is kept.

The dead-letter queue, looked at every 30 s:

- `vejas_dead_letter_queue_letters`: letters it holds.
- `vejas_dead_letter_queue_limit`: letters it holds at most.
- `vejas_dead_letter_queue_dropped_total`: letters it dropped, being full, as this runtime saw it.
- `vejas_dead_letters_refused_total{unit}`: writes of a letter that it refused, by a flow, a rule, a sink or `kafka-in`; a letter tried again counts again.

The Kafka units:

- `vejas_kafka_records_in_total{unit}`: records `kafka-in` read.
- `vejas_kafka_bytes_in_total{unit}`: bytes of key, value and headers it read.
- `vejas_kafka_fetch_errors_total{unit}`: its fetches that failed.
- `vejas_kafka_records_out_total{unit}`: records `kafka-out` wrote, acked with `acks=all`.
- `vejas_kafka_bytes_out_total{unit}`: bytes of key, value and headers it wrote.
- `vejas_kafka_produce_errors_total{unit}`: its produce requests that failed.
- `vejas_kafka_auth_errors_total{unit}`: logins the brokers refused.
- `vejas_kafka_partitions_held{unit}`: partitions `kafka-in` holds on this instance.
- `vejas_kafka_lag{unit,partition}`: records past its commit, for each partition held here.
- `vejas_kafka_records_lost_total{unit}`: offsets `kafka-in` skipped with no letter that gives them exactly. After a start it counts from the commit, so a record that was stored and not committed yet is in it.
- `vejas_kafka_records_refused_total{unit}`: records refused for good and dead-lettered.
- `vejas_kafka_duplicates_total{unit}`: records the stream dropped as copies.
- `vejas_kafka_batches_refused_total{unit}`: batches `kafka-in` could not read, dead-lettered and skipped.
- `vejas_kafka_out_of_order_total{unit}`: records stored out of their order.
- `vejas_kafka_batches_outside_log_total{unit}`: batches whose offsets a log cannot have, where the partition holds.

The trace record and the span exporter:

- `vejas_trace_records_total`: hop records the record's stream acknowledged.
- `vejas_trace_records_dropped_total{reason}`: hop records dropped ([below](#the-trace-record--one-event-hop-by-hop)).
- `vejas_spans_exported_total`: spans the OTLP exporter delivered.
- `vejas_spans_dropped_total{reason}`: spans dropped before the collector had them.

## A unit that is behind

On every stream, with a limit or without, the runtime looks at the units'
durable consumers, every 30 s at most. A unit is behind when the oldest message
that waits for it has waited more than ten minutes (`VEJAS_BEHIND_SECS`), and
longer than at the look before. It is said once, and again only after the unit
has caught up: its oldest message has waited less than a tenth of that time.
The line:

```text
[vejas] connector:pay: its oldest message waits since 2026-12-18T08:01:00Z, 170000 wait
```

The event on [`vx.dlq.events`](dlq-replay.md#being-told) is
`{"transition": "behind", "unit": …, "ts": …, "since": …, "messages": 170000}`.
A unit that holds a message for a system that is down says the hold, and not
this line.

In `/topology`, each unit that reads the bus has `waits_since`, null when
nothing waits, and `waiting_messages`, how many wait: not delivered yet, or
delivered and not acked. The panel shows on a unit's page since when its oldest
message waits, once that is more than ten minutes. In `/metrics`:

- `vejas_unit_oldest_waiting_seconds{unit}`: how long the oldest message that
  waits for the unit has been in the stream, 0 when nothing waits.
- `vejas_unit_waiting_messages{unit}`: how many wait for it.

With no limit on the stream, a look comes every 30 s: one listing of the
consumers, and one question for each unit that waits.

## A folder that does not answer

A folder of this machine can stop answering, as a network share whose server is
gone: what is asked of it does not return, and fails neither. The runtime times
each operation of `file-poll` and `file-out` on such a folder. One that began
`VEJAS_BEHIND_SECS` ago or longer, and has not returned, is said once, by a
line, with the time at which it began:

```text
[vejas] connector:orders_in: the folder /mnt/in has not answered since 2027-01-02T11:05:10Z
```

While it lasts, `last_error` of the unit has the same words, and its `health` is
`failing`, or `waiting` after a change of its file. The
event on [`vx.dlq.events`](dlq-replay.md#being-told) is
`{"transition": "silent", "unit": …, "ts": …, "since": …, "folder": "/mnt/in"}`;
with the bus away, it is published once the bus is back. The unit goes on by
itself when the folder answers, and a line says so:

```text
[vejas] connector:orders_in: the folder /mnt/in answers again
```

The runtime looks every 30 s at the latest, so a `VEJAS_BEHIND_SECS` shorter
than that may be said later than it. Nothing can end an operation that waits on
such a folder: a change of the unit's file does not free its thread, and the new
run waits for the former one.

The [test of the connector](../concepts/connectors.md) waits 30 s for the
folder, then answers `the folder /mnt/in has not answered within 30 s`. While
that test still waits, the next one of the unit answers `the folder /mnt/in has
not answered a test that began at 2027-01-02T11:05:10Z`.

A folder on an SFTP server has time limits of its own
([when the server is away](files.md#when-the-server-is-away)).

## A consumer that the bus gives nothing

In a cluster, the server that leads a consumer can stop following the stream,
one that has reached its storage limit for instance, and go on leading it: the
consumer says that it has nothing to give, and it is given nothing. So, for
each consumer of a unit that has more than one copy and nothing to give, a look
also asks the stream whether it holds a message after those that the consumer
was given. A message that the stream held at the look before and that was not
given at two looks in a row, 5 s apart, is said, and another leader is asked
for: the stream's leader, which holds all that is stored, or a copy that is up
to date. It is asked at the same look for the other consumers of the stream that
the server leads, with one line for all of them.

```text
[vejas] flow:orders: the bus gives its consumer flow_orders, which m2 leads, nothing, though a message has waited for it since 2026-12-18T08:01:00Z: m1 is asked to lead it
```

Until the consumer is given a message, or the stream has none for it, the
unit's health says so, `waits_since` and
`vejas_unit_oldest_waiting_seconds` count from that message, and the request is
made again every five minutes. A user of the bus who may not make it is told
the command to run: `nats consumer cluster step-down <stream> <consumer>`. The
[event](dlq-replay.md#being-told) on `vx.dlq.events` is `starved`. Then look at
the server that led the consumer.

## A stream that fills

A stream with a limit in bytes or in messages that refuses what comes past it
(`VEJAS_STREAM_MAX_BYTES`, `discard: new`) lets go of nothing to stay under it,
and takes nothing once it is full. From 80 % of the nearer limit on, the runtime
says it once, and again after the stream has been under 70 %:

```text
[vejas] stream VEJAS is filling: it holds 24 GB of the 30 GB it may. From 90 % on, webhooks get 503 and sources wait. Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or raise VEJAS_STREAM_MAX_BYTES
```

From 90 % on the stream is full for sources, and what is left is for what flows
send:

```text
[vejas] stream VEJAS is full: it holds 27 GB of the 30 GB it may, and keeps the rest for what flows send. Webhooks get 503 and sources wait. Set an age limit (VEJAS_STREAM_MAX_AGE_SECS), purge what is not needed, or raise VEJAS_STREAM_MAX_BYTES
```

Meanwhile the runtime publishes nothing that a source brings to its stream: a
webhook gets 503, an `api` flow that emits on a request too, and timers, polls,
MQTT, Kafka, files and SQL try again later, with `the stream VEJAS is full for
sources: what is left of it is for what flows send`. The emits of flows, rules
and approved actions, dead letters, replays and events pass. A program that
publishes on the bus by itself, the IBM MQ and AMQP connectors included, is not
held back. Sources go on once the stream is under 90 %.

A look at the stream comes 30 s after the last one at the latest, and 5 s after it
from 85 % on. While the stream fills, it comes sooner: after half the time that
the stream would take to reach 90 % at that pace. Once sources may go on again,
the next one comes after a second. A fast source can take the stream past 90 %
between two looks.
A unit whose emit the stream refuses
[holds on the bus](../concepts/composition.md#an-emit-the-bus-has-no-room-for)
until there is room.

Both lines are also events on `vx.dlq.events` (`stream_filling`,
`stream_full`), with `messages` and `max_msgs` when the limit in messages is the
nearer one. These are messages of the stream too: one that does not fit is not
published, and the log says so. `vejas_stream_bytes` and
`vejas_stream_max_bytes` are the figures in bytes.

## What waits near the stream's limits

The limits of this section let go of messages. A limit with `discard: new`, as
`VEJAS_STREAM_MAX_BYTES` sets it, lets go of none: see
[A stream that fills](#a-stream-that-fills).

A limit of the stream, `VEJAS_STREAM_MAX_AGE_SECS`, a number of messages or of
bytes, counts whether a unit read a message or not: what waits longer for a
sink that holds, or for a flow that is switched off, is gone. With a limit set,
the runtime looks at the units' durable consumers every 30 s, or a tenth of the
time that the stream keeps when that is less, one second at least. It keeps the
age limit, or, with a limit in messages or bytes, what came since its oldest
message. With such a limit it also looks, a second after its last look at the
earliest, when a tenth of what the stream holds has come since. What comes and
is let go of between two looks, a second apart at the closest and up to five
when the runtime or the bus stands still, is said by nothing; so is what went
before the first look after a start.

Before, when the oldest message that waits for a unit has waited more than half
of the age limit, once until nothing waits that long:

```text
[vejas] flow:orders: its oldest message waits since 2026-12-18T08:01:00Z; the stream, which keeps a message for 604800 s, lets go of it at 2026-12-25T08:01:00Z
```

After, when the stream let go of messages that the unit was not given:

```text
[vejas] flow:orders: the stream let go of messages that waited for it, stored from 2026-12-18T08:01:00Z to 2026-12-18T09:30:00Z: they are lost to it, 1200 of them at least
```

- at once, at the first look that sees a loss;
- every ten minutes while it goes on;
- once it is over, when no look has seen it for 30 s;
- as the runtime stops.

Each line after the first counts what no line said before it, so the numbers add
up. A stop waits a second at most for its last look: when the bus does not
answer in time, the lines are written and their events are not sent.

A unit that is slower than what comes, and goes on with later messages, is said
too: `vejas_unit_unread_let_go_total` grows at the looks that see it.

The number is what waited for the unit at a look and, at the next, was neither
given to it nor waiting still. It is a lower bound: a copy that another instance
took counts as a message given, and 1 is said when all that is known is that the
unit was given a later message than one that waited. What came and was let go of
between two looks is seen by none: the looks are a second apart at least, and
later on a loaded machine.

Both are [events on `vx.dlq.events`](dlq-replay.md#being-told) too.

A look can also come late: the bus did not answer, or the runtime was frozen.
When it comes more than twice the planned pause, and 5 s at least, after the one
before it, and the stream has let go of messages that it stored in between,
which unit they were for cannot be known any more. It is said of the stream:

```text
[vejas] the bus was not reached from 2026-12-18T08:01:00Z to 2026-12-18T09:30:00Z: up to 1200 messages came to the stream VEJAS and were let go of meanwhile: the units that read them may not have been given them
```

In a cluster the line ends with `, unless another instance ran them`. The event
on `vx.dlq.events` is
`{"transition": "unseen", "ts": …, "from": …, "to": …, "messages": 1200}`.

In `/metrics`, beside [the two of every unit](#a-unit-that-is-behind):

- Alert on `vejas_unit_oldest_waiting_seconds` at half of the age limit: with a
  limit of a week, `vejas_unit_oldest_waiting_seconds > 302400`.
- `vejas_unit_unread_let_go_total{unit}`: looks that saw a loss. It counts
  losses at least, not messages.
- `vejas_stream_unseen_total`: messages that came to the stream and were let go
  of while the bus was not reached, at most.

In `/topology`, each unit has also `let_go`, the last loss seen since the start
as `{"from", "to", "messages"}`, or null. With no limit on the stream, nothing
is said of a loss.

What to know when you read them:

- A message that a unit has in hand is not lost when the stream lets go of it:
  the unit has it. Only what it was not given counts. What it was given and
  does not ack is kept until the bus gives it again, and is a [dead
  letter](dlq-replay.md#when-the-stream-lets-go-first) if the stream lets go of
  it first. It is in the runtime's memory, so it is lost if the runtime is
  killed: the line said at half of the age limit is the warning for it.
- A consumer that no declared unit has, one of a unit that was removed or
  switched off, goes by its own name (`flow_orders` for `flow:orders`). So does
  one that a unit keeps for a subject that it reads no more, so that a version
  put back reads on from there. `nats consumer rm` forgets it. With no limit on
  the stream, nothing is said of either.
- A detect unit with state says what it lost itself
  (`vejas_detect_aged_out_total`), so only its `waiting` is said here.
- A loss is seen from one look to the next: what goes while no runtime runs is
  not said. For a unit that is renamed, what the stream lets go of between the
  last look at its former name and the first at the new one is not counted. A purge of the stream counts as letting go.

## Traces — OTLP

Every event the runtime lets in gets one trace, and every hop it crosses adds
a span to that trace: the source or webhook that received it, each flow that
processed it, each `invoke` a flow made, and the sink that delivered it. The
context is the W3C `traceparent`. It travels in a NATS header on every
message the runtime publishes, so the payload is untouched and a consumer
outside Vejas can ignore it. The headers count toward the server's
`max_payload`: a message so close to the limit that they would push it over
goes without them, and its next hop starts a new trace. A trace is never the
reason a message fails.

A message that comes on the bus without a `traceparent`, from another
producer, takes its trace id from its stream and its sequence there: every
unit that reads it, at every delivery, records its hops in that one trace, and
the sampler decides the same for all of them.

The context also crosses the edges of the cell:

- `http-in` and `api` flows honour a `traceparent` sent by the caller, and
  the event's trace continues the caller's. `http-in` answers with the trace
  id: `{"published":"vx.orders","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736"}`.
  A webhook whose `traceparent` says it was not sampled is sampled by
  `http-in` as this runtime's sampler says, its ids kept: what is recorded of
  it is not the sender's to choose.
- `http-out` and `slack-out` send `traceparent` with their HTTP calls, and an
  `exec` sink hands it to its program as `TRACEPARENT` in the environment. A
  downstream system that traces hangs its spans under the sink's.
- A dead letter keeps the trace it died in, and a [DLQ replay](dlq-replay.md)
  continues it. The `dead-lettered` event on `vx.dlq.events` carries it too,
  so the flow that pages someone appears in the failing event's trace.
- MQTT has no headers before version 5: the trace stops at an `mqtt-out`
  sink and starts again at an `mqtt-in` source.

Each entry of the event ring carries its `trace_id`, so a row of **Recent
events** leads to its trace: in the panel's **Trace** card (see
[the trace record](#the-trace-record--one-event-hop-by-hop) below), or in your
tracing backend.

### Exporting spans

Set one variable and spans go to any OpenTelemetry collector or backend that
accepts OTLP over HTTP with JSON:

```
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318   # spans go to /v1/traces
OTEL_SERVICE_NAME=vejas                              # optional, the default
```

To see a trace within minutes, Jaeger alone is enough:

```
docker run --rm -p 127.0.0.1:16686:16686 -p 127.0.0.1:4318:4318 jaegertracing/jaeger:2.23.0
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 vejas-runtime
```

then open `http://localhost:16686` and pick the service `vejas`.

The exporter reads the other variables the OpenTelemetry specification
defines for it:

| Variable | Effect |
|---|---|
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The full URL for spans, used as given; it wins over the generic endpoint |
| `OTEL_EXPORTER_OTLP_HEADERS` | `key=value,key2=value2` (values percent-encoded), for a backend that wants a token; `OTEL_EXPORTER_OTLP_TRACES_HEADERS` wins over it |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | Milliseconds per export request, 10000 by default; `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` wins over it |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, such as `deployment.environment=prod` |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Sampling, see below |
| `OTEL_BSP_SCHEDULE_DELAY` | Milliseconds a span may wait for its batch, 1000 by default (the specification says 5000; a second shows a test event at once) |
| `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | Spans per export request, 512 by default |
| `OTEL_BSP_MAX_QUEUE_SIZE` | Spans waiting for export, 4096 by default |

Header values are credentials, and the runtime never writes them to its log;
an entry that HTTP cannot carry is skipped at start, with a warning that gives
its position only. The endpoint is logged without its user info and query.
On a graceful stop the runtime gives the exporter up to 3 seconds to send
what is still queued, so the spans of the last events before a restart reach
the backend.

**Sampling.** The default sampler is `parentbased_always_on`: every trace is
exported. Under load, `OTEL_TRACES_SAMPLER=parentbased_traceidratio` with
`OTEL_TRACES_SAMPLER_ARG=0.1` keeps one trace in ten. The hop that starts a
trace decides, and the decision travels in the `sampled` flag, so every hop
of a trace agrees with it; a hop that is sampled out builds no span. A failed
hop or a dead letter is exported whatever the sampler says; its ancestors may
then be missing from the backend, which is the known limit of deciding at
the head. With a parent-based sampler, a caller that sends `traceparent`
decides for its own requests to an `api` flow. On `http-in` it decides only
when it says sampled, and `kafka-in` follows no producer's flag. `traceidratio`, `always_on` and `always_off`
ignore the caller's flag, which suits an edge exposed to callers you do not
control.

**What a span holds.** A hop's span is named after its unit
(`flow:order_sync`, `connector:erp_out`). Its kind says what the hop was:
`SERVER` for `http-in` and an `api` flow, `PRODUCER` for a source, `CONSUMER`
for a flow, `CLIENT` for a sink. It carries the OpenTelemetry messaging
attributes (`messaging.system=nats`, `messaging.destination.name`,
`messaging.message.id`, the JetStream sequence) and the Vejas ones:
`vejas.unit`, `vejas.flow.version` (the content hash of the version that ran,
see [change safely](change-safely.md)), `vejas.flow.baseline` when a
promoted version overrides git, `vejas.delivery.attempt`, `vejas.emits`,
`vejas.dlq=true` on a dead-lettered run, `vejas.received` on a run that
called `received()` (the instant it got), and `code.file.path`, the unit's file
under the project root. An `invoke` span is named
`invoke package:service`. A failure sets the span status to error, with
`error.message`.

**Loss is counted.** The export queue is bounded and the hot path never waits
for the collector. Connection errors and the answers 429, 502, 503 and 504
are retried with backoff, honouring `Retry-After`. When the queue is full, or
an export still fails after its retries, the spans are dropped and counted
on `/metrics`, and the log says so at most once a minute:

```
vejas_spans_exported_total 18342
vejas_spans_dropped_total{reason="queue_full"} 0
vejas_spans_dropped_total{reason="export_failed"} 0
vejas_spans_dropped_total{reason="render_failed"} 0
```

**Cost.** Without an exporter no span is built; the context still travels,
since it is what puts the trace id in the event ring and in downstream calls.
On the isolated flow hop (`bench/trace-cost.sh`: 20 000 events, median of
five runs, the runtime's own CPU time per event), the hop took 72.5 µs
before tracing. The context alone adds about 3 µs (1.5 to 4.5 over four
series of runs). Exporting every span adds 10.5 µs (+14 %), and exporting one
trace in ten adds 4 µs (+5.5 %). Throughput stays within 2.5 % of the runtime
from before tracing. Resident memory grows by 0.7 MB,
and by 2.6 MB with the exporter and its queue. The details are on the
[benchmarks](../reference/benchmarks.md) page.

## The trace record — one event, hop by hop

The runtime also keeps the traces itself, with no backend to run. Each hop the
sampler keeps, and every hop that fails, is written to the JetStream stream
`<stream>_TRACES` under the subject `vxtrace.<trace id>`, so one read returns a
whole trace. NATS stays the only infrastructure (ADR-0002).

- Panel: the **Trace** card. Open it from a row of **Recent events**
  (`⇢ trace`), or type a trace id, or anything the event carried: an order
  number, a customer id.
- API: `GET /traces/{trace id}` returns the hops in the order they started,
  500 and 8 MB of them at most (`vejas_trace`: 200 and 1 MB): those that
  failed, then the first and the last ones. `hops_in_record` and `failed`
  count them all, and `not_shown` those left out. A view reads 50 000 hops and
  five seconds at most; past that, `read` says how many it read, and `failed`
  counts among those.
  `GET /traces?search=4711` returns the latest traces with a hop that
  mentions the text, newest first; it looks through the last 50 000 hops.
  A hop is masked again as it is read, with the values the runtime knows by
  then, and a search matches what is shown. Both answer `503` until every
  secret of the workspace has had an answer (see
  [Secrets](../concepts/secrets.md)).
- Agent: `vejas_trace`, with `trace_id` or `search`. Asked "what happened to
  order 4711", an agent answers from the record.

A hop's record is its span, the one the exporter sends, plus what a span has
no room for:

```json
{
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "5e1c0c3a77b4e2d1",
  "parent_id": "00f067aa0ba902b7",
  "unit": "flow:order_sync",
  "kind": "consumer",
  "start_us": 1764118847112345,
  "duration_us": 412,
  "ok": true,
  "error": null,
  "subject": "vx.orders.in",
  "emits": ["vx.orders.validated"],
  "input": {"order": "4711", "amount": "812.50", "customer_id": "C-17", "card_token": "<masked>"},
  "answer": null,
  "attributes": {"vejas.flow.version": "d5768a2de6e8cbb0", "vejas.delivery.attempt": 1,
                 "code.file.path": "flows/order_sync.vjs"},
  "steps": [
    {"line": 4, "code": "total = num(amount)"},
    {"line": 5, "code": "if total > LIMIT:"},
    {"line": 6, "code": "customer = invoke crm:lookup(id: customer_id)"},
    {"service": "crm:lookup", "version": "9c1d02b7e4a5f3c8"},
    {"service": "crm:lookup", "line": 2, "code": "tier = \"gold\""},
    {"line": 8, "emit": "vx.orders.validated", "code": "emit \"vx.orders.validated\", {order: order, tier: customer.tier}"}
  ],
  "services": {"crm:lookup": "9c1d02b7e4a5f3c8"}
}
```

- `parent_id` is the hop that published what this one consumed, or the
  caller's span for the first hop. The panel indents a hop under its parent.
- `duration_us` is the hop's own: a flow's or a rule's run, or the request of
  a sink that sends in batches. A flow or a detect unit confirms its emits a
  round at a time, and `vejas.confirmed_after_ms` says how long the hop then
  waited for that. `vejas_event_duration_seconds` of a batching sink counts
  each message's request the same way.
- A message held while a system is down has a hop from the start of its hold,
  with `"ok": false`, the error and `vejas.hold: true`, beside the one its run
  ends with. Its trace id is in the event ring and in the `hold` of
  `/topology`.
- A message that was tried more than once has in its attributes
  `vejas.hold.tries`, `vejas.hold.probes`, `vejas.hold.ms`, the time it was in
  hand, and `vejas.hold.last_error`, why the last try that failed did: a write
  made again after an outage shows it there, although its hop is `"ok": true`.
- A hop of more than 256 KB is cut: the options of its emits first, then the
  list of its emits, and more if it must. `cut` names what was left out.
- `input` is the payload the hop received; for a source, what it let in. A
  payload over 16 KB keeps its size and the start of its text, and the
  runtime copies no more of it than that.
- `answer` is what a sink's downstream or an `api` flow answered. It is
  scrubbed whole, then cut to 2 KB, so a JSON answer keeps its shape.
- Each failed delivery is a hop of its own, with `vejas.delivery.attempt` in
  its attributes, and the one that went to the DLQ has `vejas.dlq: true`.
- `steps` are the statements a flow ran, in order: a line of the flow, a line
  of an invoked service with its `service`, the subject an `emit` sent to, the
  status a `respond` set, and where an invoked service started, the version of
  its source. `services` gives each service the run invoked, with that
  version. A service that answered from what it
  [keeps](../concepts/composition.md#an-answer-that-is-kept) says how old that
  answer was where it started, as `"kept": {"age_ms": 3200}`. A business-surface constant (`LIMIT = 500`) is left out, since
  every run assigns it the same way. A run keeps its first 192 steps and its
  last 64, and `{"skipped": n}` stands for the ones between.
- A run that fails ends on the statement it failed on, which says
  `"failed": true` and shows in red in the panel. When that statement had
  invoked a service before it failed, it comes again after the service's
  steps.
- A `respond` in a service answers no one and shows as a plain line. The
  status the caller got is the hop's `http.response.status_code`: that of the
  run's `respond`, or 202 when it reached none, and 500, 502, 503 or 504 when
  it failed.
- Steps carry no payload, only line numbers, names, subjects (scrubbed, like
  `emits`) and status codes: they stay when payloads are off. Every hop
  records them while the record is on, so a run that fails has them whatever
  the sampler said.
- When a trace is read, each step gets the `code` of its line, from the file
  that ran it, if that file still has the version that ran. A flow promoted
  over its file in a cluster gets its code from the version store, while the
  store still holds that version. A step whose code is in neither keeps its
  line number, and the panel says so. The record itself holds no code, and a
  read drops any a record carries. One read takes at most 64 files, 257 steps
  a hop and 1 MB of code.

**What a record does not carry.** Every field is scrubbed before it is
written, on the record's own thread, except what the runtime computes itself
and no event reaches: the attributes `code.file.path`, `vejas.flow.version`
and `vejas.flow.baseline`, and a step's service name and version. A subject
is cut to 256 bytes once scrubbed.

- The values of credential-named keys, with the panel's own pattern, become
  `<masked>`: in JSON at any depth, JSON held in a string included, and in
  text that names a key and gives its value. That covers a query, a form or a
  connection string (`api_key=…`, `Password=my pass;`, a percent-encoded key
  too), JSON escaped in a string (`"password": "…`), a header
  or a YAML line or block (`Authorization: …`, `password: |`), a Python, Ruby
  or PHP dump (`'password': '…'`, `"password" => "…"`, `[password] => …`,
  var_dump's `["password"]=>`), HCL (`"password" = "…"`), a command line
  (`--password …`), an XML element up to its end tag
  (`<Password>…</Password>`, CDATA included) and the userinfo of a URL. A
  text's escapes are read before its keys are looked for: XML sent as
  entities inside SOAP, a query percent-encoded inside a query, a
  `password=\"…\"` inside a JSON log line.
- A value whose sibling names a credential is masked too:
  `{"name": "Authorization", "value": "…"}` in a header list,
  `{"name": "DB_PASSWORD", "value": "…"}` in an environment list. JSON that
  was cut is read as JSON as far as it goes, so a pair is masked in it as in
  the whole.
- Under a key `headers` (an object, or a list of pairs), a name is also read as
  a header's: the value of `Set-Cookie`, `Cookie` or `X-Session-Id` is masked in
  what is shown, recorded and told to an agent. A flow reads it as it is.
- Every value a secret store handed out in this process, the runtime's own
  credentials included, becomes `<secret>`,
  wherever it appears: in a string, an object key or a number, as it is or
  once a text's escapes are read (JSON's and `\'`, a URL's `%XX`, XML's
  entities, one inside the other too; a text with `%XX` and another kind of
  escape is also read without its `%XX`). A flow that forwards a vault value
  does not leave it in the record, a value that is a JSON document (a
  service account's key file) included, and an error that quotes the start
  of one, where a connector cut a downstream's answer, loses that start. The
  runtime remembers the last 4 096 values, dropping first the one read least
  recently, and skips values shorter than four characters.
- A plain word or number, fewer than 12 characters of letters of one case (a
  capital first or not) or of digits alone, such as `user` or `5432`, is
  taken out where it stands alone, with no letter or digit of any alphabet
  beside it. A terminal's colour code and an option of one letter (`-p`)
  right before it are no part of its word. In a number of JSON it goes only
  when the number is that value, and it stays in an object key, a subject and
  a unit's name. Every other value is taken out wherever it appears.
- A value the store gives with white space at its ends is also looked for
  without it.
- A bare `<secret>` is the masks' own mark, and what follows it is shown,
  when nothing closes it, the text was not cut, no element stands in the
  text, and what follows the tag does not read as the rest of a value: a
  letter, a digit or one of `+ - _ <` with no white space before the text
  ends. Any other one is masked as an element's.
- An `api` request's path is kept as sent, but for a parameter whose name
  reads as a credential's (`{token}`), or that the masks take out of
  `request.params`, which is `<masked>`.
- A payload nested more than 100 levels deep is kept as scrubbed text, so
  every record reads as JSON. Past 64 credentials in one text, the rest of
  it is masked.

Masking works on key names and on exact values. A secret that a flow
transforms (encodes, splits, parses and rebuilds) before emitting it is not
recognised, and neither is a credential under a key the pattern does not
name: a key worded for people (`Invalid API key: …`), a SQL statement
(`WITH PASSWORD '…'`), a multipart form field. Keep secrets in
credential-named fields.

The runtime's log is masked the same way, line by line, and so are the
`last_error` a dead letter keeps (4 KB at most; its payload stays whole, for
the replay) and an answer that says an error. What an `api` flow answers with
`respond` is the flow's and is left as it is. One thing on the log is not the
runtime's line: what the command of an `exec-rpc` writes on its standard error
goes there as the command writes it.

The runtime's other answers about the bus are masked the same way before
they leave it: the events of Activity and `/events`, dead letters, a unit's
last error in `/topology`, the events a shadow replay, a time travel or a
canary replays, a proposal's evidence, a connector test's detail. Units,
sequence numbers, times and trace ids are given as they are.

**What is kept.** The exporter's sampler decides: by default every trace the
runtime starts is kept. A caller of an `api` flow that sends `traceparent`
with the sampled flag off is followed; `http-in` samples such a request as the
sampler says, and `kafka-in` every record. A run that fails is kept whatever the sampler
says. One gap: a hop the sampler left out, whose run succeeded but whose batch
then failed to flush before the ack, is not recorded; its message is
delivered again.
The stream keeps the last 100 000 hops, 256 MB and seven days at most,
whichever limit comes first, oldest out first.

| Variable | Default | |
|---|---|---|
| `VEJAS_TRACES` | `on` | `off` records nothing and creates no stream. |
| `VEJAS_TRACES_PAYLOADS` | `on` | `off` keeps what each hop did without the data it did it to: no `input`, no `answer`. The `error` stays, scrubbed the same way, and an error can quote the data that caused it. |
| `VEJAS_TRACES_MAX_HOPS` | `100000` | Hops kept. |
| `VEJAS_TRACES_MAX_BYTES` | `268435456` | Bytes kept (256 MB). |
| `VEJAS_TRACES_MAX_AGE_SECS` | `604800` | Seconds a hop is kept (seven days). |

The limits are applied to the stream at each start, so a change holds from
the next restart; in a cluster, give every instance the same values. The
stream is made with `VEJAS_REPLICAS` copies. Raise one that exists with fewer
with `nats stream edit`: the runtime changes only the three limits and keeps
everything else you set.

**What it costs NATS.** One subject per trace kept, which the server indexes
in memory. Measured on NATS 2.10 and 2.15 with 100 000 hops kept, that is
200 to 450 bytes per trace: 20 to 45 MB when every trace is a single hop, 7
to 15 MB when traces have three hops. Raising `VEJAS_TRACES_MAX_HOPS` raises
it in proportion.

**What it costs the runtime.** On the isolated flow hop of the benchmarks
page, recording every hop took 17.5 to 20 µs of CPU per event over two
series, against 74 to 75.5 for the hop with the record off; 12 to 13.5 µs
with payloads kept out, about 4 µs when the sampler keeps one trace in ten.
About 13 µs of it runs on the record's own thread, which the flow does not
wait for. The steps came after those series: they add 3.5 to 5.5 µs on that
flow, which runs eleven statements per event, about 2 of them on the
record's thread. The NATS server spends a few µs more per event storing the
hops. `bench/trace-cost.sh` and `bench/pairs.sh` measure it.

**Who can read it.** The record holds payloads, masked but otherwise as they
came. `GET /traces` is a read, open like `GET /events` and `GET /dlq`: keep
the panel on loopback (the default) or behind your proxy's authentication.
`vejas_trace` takes the credential every MCP call takes: `VEJAS_TOKEN` or
the agent's own, and in governed mode the agent's alone. When your
events carry personal data, so does the record: its limits are your
retention policy for it, and `VEJAS_TRACES_PAYLOADS=off` keeps the data out.

The record writes on a NATS connection of its own, so its traffic never
queues in front of a unit's emits and acks. A record is lost rather than
ever holding up a message. The queue holds 4 096 hops and 32 MB at most, and
a record the stream did not take is dropped and counted. Under
`reason="publish_failed"` are the records that the bus did not confirm in time:
the stream may hold them. A runtime that is killed (`kill -9`, a machine that
stops) loses the hops that waited to be written, and nothing counts them. The stream
acknowledges the last record of each batch, which confirms the ones before
it and that the stream is there; when that answer alone does not come, the
others count as kept. A stream removed by hand, or lost with a NATS store, is
created again on the next batch. When the stream cannot be made, a server
with less to give than `VEJAS_TRACES_MAX_BYTES` asks for instance, the log
says so and `GET /traces` answers
`503 {"error": "the trace record is not kept: …"}`.

```
vejas_trace_records_total 18342
vejas_trace_records_dropped_total{reason="queue_full"} 0
vejas_trace_records_dropped_total{reason="publish_failed"} 0
vejas_trace_records_dropped_total{reason="render_failed"} 0
```

Not built yet (ADR-0034, lot B): a flow's variables at each `invoke`, `emit`
and `respond`, the code of a version that is neither on disk nor in the
version store, and the provenance of each flow version (who wrote it, who
approved it, the replay diff before it was promoted).

## The log

The runtime writes its log on its standard error, as text. With
`VEJAS_LOG_FORMAT=json`, each line is one JSON object, which a log collector
takes with no parsing rule to write:

```json
{"time":"2027-01-01T00:49:10.874Z","message":"panel + monitoring on http://127.0.0.1:32591"}
{"time":"2027-01-01T00:49:13.822Z","unit":"flow:orders","message":"cannot read field \"value\" of 5"}
{"time":"2027-01-01T00:49:11.100Z","unit":"connector:mq","message":"[vejas-mq] source started"}
{"time":"2027-01-01T00:49:13.846Z","message":"thread 'flow:boom' panicked at src/faults.rs:29:9: test fault: the payload holds kaboom"}
```

- `time` is when the line is written, in UTC, to the millisecond.
- `unit` is the unit whose name the line begins with, as `/topology` names it:
  written `[connector:mq] …`, or `[vejas] flow:orders: …` in the text log. It
  is also the connector whose `exec-stream-source` command wrote the line on
  its standard error. Other lines have no `unit`, some that name a unit further
  on among them (`flow:orders (vjs, native) consuming vx.in.orders`).
- `message` is the rest of the line, masked [as the trace record is](#the-trace-record--one-event-hop-by-hop)
  before it is written as JSON. A message of several lines, as a panic's trace (`RUST_BACKTRACE=1`),
  stays one object.

There is no level: the runtime gives none to its lines. To be alerted, read the
[metrics](#metrics--prometheus), [`/readyz` and the `health` of each unit in
`/topology`](#health-and-failures).

What the command of an `exec-rpc` writes on its standard error is not the
runtime's line and goes to the log as it is: a collector takes a line that is
no JSON as a text. So does it with what a command of the runtime (`check`,
`vjs-run` and the others) writes, which is always text, and with the lines of
an MQ or AMQP bridge that runs alone. What a bridge writes when the runtime
starts it with `exec-stream-source` is written by the runtime, in its format.

A panic is one line of the log in both formats: the thread, the place, the
message and, when `RUST_BACKTRACE` asks for it, the trace. Where the message
cannot be masked, the line has the place alone.

## The event ring — what just happened

For the everyday "did that message go through?" question there is a live
in-memory ring of recent events:

- Panel: the **Recent events** card (refreshes every 4 s).
- API: `GET /events`; agent: `vejas_events`.

Each entry carries the subject, ok/error, the emitted subjects, a payload
preview, the `trace_id`, and — for sinks — **what the downstream answered** (a rejected
fact, a skip), so you see not just that a message was sent but how it
landed.

The ring is bounded: 50 events a unit, 4 MiB a unit and 32 MiB in all
(`VEJAS_EVENTS_MAX_BYTES` sets the total, a unit has an eighth). It keeps each
event's bytes. One of more than 256 KiB is not kept: `/events` shows its
beginning, and what runs it again (a literal's replay, a golden case) reads it
on the stream, or says `event 1234 is no longer on the stream`, `1234` being its
`stream_seq`. A hop that sent very many events lists the first of them, then how
many more.

On Linux with glibc, ten seconds after the last message of 128 KB or more, the
runtime gives the system back the memory it has freed, so it does not keep the
memory of large messages once they have passed.

## Health and failures

- `GET /healthz`: liveness, the process is there.
- `GET /readyz`: whether this instance takes a request, for a load balancer or
  a readiness probe ([behind a load balancer](clustering.md#behind-a-load-balancer)).
  `vejas_bus_connected` in `/metrics` says the bus part of it over time.
- `GET /topology` gives each unit its `health`:

  | `health` | The unit |
  |---|---|
  | `ok` | does its work: an `mqtt-in` once it is subscribed again, a sink once its consumer answers, an `exec-stream-source` once its command has run for a minute, with or without a message |
  | `failing` | its last event or turn failed, it has a trouble, or it is a connector whose last run ended with an error and no run has worked since |
  | `held` | holds its message while a system is down |
  | `waiting` | waits for the bus, or for what stands before its next message. While the bus is away, every unit that runs, starts, restarts or stands by says so; an `api` flow does not, its callers are told by the answer they get |
  | `standby` | another instance holds its lease, or, of two sources that run on one instance, one whose name reads alike does. A unit whose lease the bus does not write is `failing` instead, and `last_error` says why |
  | `stopped` | was refused, is restarting or has ended |

  Beside it: `failures` in a row, `failing_since`, `last_error_at`,
  `last_ok_at`, and `last_error`, which is null once the unit works again.
  `failing_since` is the oldest of what keeps the unit from `ok` now: its
  failures in a row, its troubles, its failed run, or the bus that is away.
  `last_error_at` is the time of the text in `last_error`, and with none, of the
  last one. `status` says what the unit is doing.

  A detect unit that [reads its state again from the
  stream](../concepts/detects.md#when-a-snapshot-cannot-be-put-back) has the
  status `rebuilding`, and `rebuilding` beside it: the messages `read`, the
  sequence it is `at` and the one it goes `to`. Its `health` is `ok`, or
  `waiting` while the bus is away. `vejas_detect_rebuilt_total{unit}` on
  `/metrics` counts how often it did.

  A trouble of one message or record (a `remember` mark that is not written, a
  record with no offset, a rule's timers that fail) is over once it was not
  said again for a minute, or as soon as what it could not do is done. A
  connector's failed run is over at the first event or turn that goes well,
  when the driver reaches its system, or once a run has lasted a minute without
  an error. A run that ends while the bus is away is not kept, and the unit
  starts again as soon as the bus is back.

  A unit whose file is gone, or whose package is switched off, is listed until
  its run has ended, then nowhere. Put back under the same name, it starts with
  no past.

- `/topology` also says `bus`: `{"connected": true, "since": null, "error": null}`,
  or `false` with the time the connection was lost, in seconds since the epoch,
  and why the last try to connect failed (`authorization violation`, say). Of a
  certificate that is refused, the words come within a minute of the loss; with
  several servers, the address of the one that was tried follows them.
  `vejas_bus_connected` is 1 or 0. A server that stands still without closing
  its connections is seen away once the client's pings get no answer.
- `vejas_unit_failing{unit,kind}` is 1 while a unit is `failing`, `held` or
  `waiting`, and `vejas_unit_up{unit,kind}` 0 while it is `stopped`. `kind` is `flow`,
  `connector` or `detect`. These two rules cover every unit:

  ```yaml
  groups:
    - name: vejas
      rules:
        - alert: VejasUnitFailing
          expr: vejas_unit_failing == 1
          for: 5m
          annotations:
            summary: "{{ $labels.unit }} does not get on with its messages"
        - alert: VejasUnitStopped
          expr: vejas_unit_up == 0
          for: 2m
          annotations:
            summary: "{{ $labels.unit }} is stopped"
  ```

- With [TLS](protected-deployment.md#without-a-proxy), a rule on the
  certificate's end, here ten days ahead:

  ```yaml
  - alert: VejasCertificateEnding
    expr: vejas_tls_certificate_end_timestamp_seconds - time() < 10 * 86400
    annotations:
      summary: "the certificate Vejas serves ends within ten days"
  ```

- A source's events count in `vejas_events_processed_total{unit,result}`,
  with no duration. A request that `http-in` refuses with a 4xx is the
  caller's fault: it is counted in
  `vejas_requests_refused_total{unit,status}`, and the unit does not fail.
- Anything that *failed* past its retries is not lost — it is parked with a
  verdict in the [DLQ](dlq-replay.md), which is its own inspectable surface.

Everything here is a read; none of it changes what runs. The
[benchmarks](../reference/benchmarks.md) are taken with metrics and the event
ring on, since neither can be switched off, so their numbers include that
cost. What tracing adds is measured on its own, above.
