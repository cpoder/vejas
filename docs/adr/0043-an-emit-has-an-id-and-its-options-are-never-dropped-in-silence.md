# 0043 — An emit has an id that drops its duplicates, and its options are never dropped in silence

- Status: Accepted (partial). Amends ADR-0042: it decides its point 6's id, and replaces the line that let three sinks send the body alone in silence. Built: the emit id, the bounds, the check at load and the run-time note. Not built: IBM MQ message properties; the IBM MQ bridge puts the body alone and says so.
- Date: 2026-11-29

## Context

ADR-0042 gives an emit a key, headers and a time, and lets a bus flow read
those of its message in `envelope`. It left three things open or loose.

- **Duplicates.** The runtime is at least once (ADR-0002). A run's emits are
  stored, then its message is acked. If the runtime stops between the two, or
  the ack is lost, or a run outlives `ack_wait` and another instance takes the
  message, the message runs again and its emits are stored a second time.
  ADR-0042 point 6 left "an id on an emit, for the bus to drop a duplicate"
  undecided. Each consumer downstream has to dedupe on its own, and most
  cannot.
- **Size.** ADR-0042 counts the options toward the server's limit on a
  message, and sets no bound of its own. A flow that copies every header it
  was given onto every emit can grow a message hop after hop.
- **What a sink cannot carry.** ADR-0042 lets `exec-sink`, `mqtt-out` and
  `slack-out` send the body alone. A flow that sets a key for a sink that has
  no place for one loses it without a word: the flow says one thing, the
  system behind the sink gets another, and nothing in the trace says so.

A JetStream stream drops a message whose `Nats-Msg-Id` it has stored within
its duplicate window. The runtime's emits to its own subjects go through
JetStream already. What is missing is an id that comes out the same each time
the same message runs.

## Decision

### 1. Each emit of a bus flow has an id, the same at every run of its message

- The id is `<stream>:<sequence>:<position>:<unit>`:
  - `stream` and `sequence` name the message the run is of. A dead letter's
    replay names the message that died (ADR-0015), so the replay of a letter
    and the run that killed it share their ids.
  - `position` is the emit's place among the run's emits, from 0, in the
    order the run made them. The emits of an invoked service count where
    they were made.
  - `unit` is the flow, so that two flows that read the same message do not
    share an id.
- The runtime sends it as `Nats-Msg-Id`. A stream that stores the subject
  drops the second copy of an emit within its duplicate window: two minutes
  unless the stream says otherwise. A redelivery after `ack_wait`, a restart,
  another instance that took the message: the emits that were stored are not
  stored again, and the ones that were not are.
- The language has no clock and no chance (ADR-0001), so a run of the same
  message makes the same emits in the same order. Where it does not, because
  `seen` answers otherwise the second time (ADR-0039), the first run's emits
  stand: an emit at a position already stored is dropped as its duplicate.
- A flow does not set the id. `Nats-` names are the bus's (ADR-0042 point 1).
- A flow reads the id of its own message as `envelope.id`: null when the
  message has none. A flow downstream can `remember` it to dedupe past the
  window (ADR-0039).
- What has no source message has no id: an `api` flow's emits, a detect
  unit's, a timer's. A source connector whose protocol gives a message an id
  passes it on as the id of what it publishes: AMQP's `message_id`.
- The trace record shows each emit's id beside its key and headers.

### 2. Bounds on what an emit carries

- At most 64 headers on one emit.
- A header name is at most 128 bytes.
- The key, the header names and their values together are at most 16 KiB.
- `vjs-check` refuses a literal options doc past a bound. Computed options
  past one fail the run, as any statement that cannot run does (ADR-0042
  point 1).
- A message that comes in from outside is read as it came: `envelope`
  bounds nothing, the server's limit on a message does.

### 3. A sink states what it carries, and a part it cannot carry is never dropped in silence

- Each sink driver states which of key, headers and time it has a place for:

  | Sink | Key | Headers | Time | Emit id |
  |------|-----|---------|------|---------|
  | `http-out` | no | request headers | no | no |
  | `exec-sink` | `VEJAS_KEY` | `VEJAS_HEADERS`, a JSON doc | `VEJAS_TIME`, ms | `VEJAS_EMIT_ID` |
  | `mqtt-out` | no | no | no | no |
  | `slack-out` | no | no | no | no |
  | AMQP | routing key, when asked | application headers | `timestamp`, seconds | `message_id` |
  | IBM MQ | no | message properties | no | no |

  `exec-sink` hands them to the child's environment, beside `TRACEPARENT`, so
  that a recipe that bridges to Kafka can pass the key and the time on.
- **At load.** The runtime refuses to start a flow when one of its emits sets
  a part on a subject that a sink of the same runtime reads, and that sink
  has no place for it. The error names the flow's line, the sink and the
  part. Literal options name the parts they set; computed options count as
  setting all three. `vjs-check` over a directory does the same.
- A sink whose manifest says `OPTIONS = "body"` takes the body alone
  knowingly, and no flow is refused for it.
- **At run.** A subject computed at run time, or a sink added after the flow
  started, escapes the check at load. A sink that gets a part it has no place
  for sends the body, as it does today, and its hop in the trace record and
  the events say which parts it did not send. Nothing is dropped without a
  line that says so.
- The standalone connectors (AMQP, IBM MQ) are configured by their
  environment, outside the runtime's manifests: they take the run-time rule.

### 4. What does not change from ADR-0042

- Nothing is forwarded on its own. A flow that wants a correlation id to go
  on names it. The trace (ADR-0034) is the one thing that always follows.
- An emit without a time has no time. The runtime does not put the
  processing time in its place: a replay would change it.

## Building it

With ADR-0042's first step: the language, the bus, the trace record, the
dead letters, the connector crate, `http-out`, `http-in` and `exec-sink`.
Then AMQP and IBM MQ.

## Consequences

- A restart or a redelivery does not duplicate what went downstream, within
  the stream's duplicate window. Past the window, the runtime is at least
  once, as before, and a consumer that must never see a duplicate keeps
  `envelope.id`.
- A flow cannot ask a sink for something it cannot do without being told at
  load, or seeing it in the trace.
- `exec-sink` gains four variables in the child's environment.
- The bounds may refuse a flow that copies a large set of headers. It has to
  pick the ones it means.

## Alternatives considered

- **An id the flow sets** (`emit …, {id: …}`). The flow would have to build
  something unique from its event, which is what the runtime knows best:
  which message this is and which emit. A business key the flow knows goes in
  `key` or a header.
- **A hash of the payload as the id.** Two runs that emit the same body on
  purpose, two lines of an order with the same content, would drop one.
- **Dedupe in the runtime**, by a store of the ids it sent. It would cost a
  write per emit and cover only this runtime's emits. The stream already does
  it for every publisher.
- **Refuse at run instead of at load.** A message would wait until its
  deliveries are spent to say what the flow's author could have read before it
  ran.
- **Drop in silence, as ADR-0042 lets three sinks do.** The trace is the
  trust surface (ADR-0034): what a sink did not send belongs in it.
