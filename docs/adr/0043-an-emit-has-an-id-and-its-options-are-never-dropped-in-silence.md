# 0043 — An emit has an id that drops its duplicates, and its options are never dropped in silence

- Status: Accepted (partial). Amended on 2026-12-24: an alert that a message, or silence, raises in a detect unit has an id too (point 1). Amends ADR-0042: it decides its point 6's id, and replaces the line that let three sinks send the body alone in silence. Built: the emit id, the bounds, the check at load and the run-time note. Not built: IBM MQ message properties; the IBM MQ bridge puts the body alone and says so. Revised the same day after review: the id ends with a hash of what the emit publishes, a dropped duplicate is counted and recorded, a message from outside is read within the bounds, `exec-sink` sends what its manifest names, and the AMQP source keeps `message_id` out of the bus's dedupe unless asked.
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

- The id is `<stream>:<sequence>:<position>:<unit>:<hash>`:
  - `stream` and `sequence` name the message the run is of. A dead letter's
    replay names the message that died (ADR-0015), so the replay of a letter
    and the run that killed it share their ids.
  - `position` is the emit's place among the run's emits, from 0, in the
    order the run made them. The emits of an invoked service count where
    they were made.
  - `unit` is the flow, so that two flows that read the same message do not
    share an id.
  - `hash` is 16 hex digits: FNV-1a, 64 bits, over what the emit publishes,
    its subject, its payload's bytes, its key, headers and time, each with
    its length. The algorithm is fixed and has no seed, so the hash is the
    same after a restart and in the next version.
- The runtime sends it as `Nats-Msg-Id`. A stream that stores the subject
  drops the second copy of an emit within its duplicate window: two minutes
  unless the stream says otherwise. A redelivery after `ack_wait`, a restart,
  another instance that took the message: the emits that were stored are not
  stored again, and the ones that were not are.
- The language has no clock and no chance (ADR-0001), so a run of the same
  message makes the same emits in the same order. Where it does not, because
  a service answered otherwise the second time or `seen` did (ADR-0039),
  the second run's emits differ from the first's and their ids too: they
  are stored, as they would be with no id. Only a true copy is dropped. The
  runtime stays at least once, and never drops an emit that was not stored.
- The stream says when it dropped a copy. The runtime counts each one in
  `vejas_emit_duplicates_total{flow}` and records the run's hop, sampled or
  not, with `duplicate: true` on that emit: the trace shows that the emit
  was stored by an earlier run, not by this one.
- A flow does not set the id. `Nats-` names are the bus's (ADR-0042 point 1).
- A flow reads the id of its own message as `envelope.id`: null when the
  message has none. A flow downstream can `remember` it to dedupe past the
  window (ADR-0039).
- An alert that a message raises in a detect unit has an id of the same form
  (amendment of 2026-12-24). `position` is its place among the alerts of
  that message that say the same, those with its hash: 0 for the first, so
  two alerts alike have two ids. The engine may raise the alerts of one
  message in another order after a restart, and no id says that order.
  `unit` is the detect unit. The hash also covers
  when the stream stored the message: a server that comes back without its
  last writes gives their sequences to other messages, and an alert of one
  of those is no copy. A unit with state that starts again from its last
  snapshot reads the messages since again: the alerts come out the same,
  under the same ids, and the stream drops the copies. An alert whose content
  differs at the replay has another id and is stored: a copy is dropped,
  never an alert. A copy counts and shows as an emit's does.
- An alert that silence raises in a detect unit, for an absence or a window
  that no message closed, has the id `<stream>:<sequence>:t:<position>:<unit>:
  <hash>`. The sequence is that of the last message fed to the engine, and the
  hash covers when that one was stored: a dead letter that the engine never
  took, or messages that the stream let go, change no id. Silence is counted
  by the bus's clock (ADR-0020, amendment of 2026-12-24): what it closes
  between two messages is the same at each reading, raised while nothing comes
  the first time, and as the second message comes the next. `position` counts
  the alerts alike from one message to the next, so two that say the same are
  both kept.
- What has no source message has no id: an `api` flow's emits, a timer's, and
  an alert that a detect unit raises by a timer. A source
  connector does not pass a protocol's message
  id on as the bus's by default: a producer may reuse one, and a message
  that goes out and comes back through the same stream would be dropped.
  The AMQP source does so only when its settings ask for it, under its own
  name: `amqp:<unit>:<queue>:<message_id>`, so that two units that read
  copies of a message into two subjects do not drop each other's. It logs
  and counts what the stream drops.
- The trace record shows each emit's id beside its key and headers.

### 2. Bounds on what an emit carries

- At most 64 headers on one emit.
- A header name is at most 128 bytes.
- The key, the header names and their values together are at most 16 KiB.
- `vjs-check` refuses a literal options doc past a bound. Computed options
  past one fail the run, as any statement that cannot run does (ADR-0042
  point 1).
- A message that comes in from outside is read within the same bounds:
  past them, `envelope` leaves the rest out and the log says so once. At
  most 1 024 header values of one message are read at all.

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

  `exec-sink` hands them to the child's environment, beside `TRACEPARENT`.
  The command is the operator's, and only its recipe knows what it reads: a
  manifest names the parts in `OPTIONS` (`"key,headers"`), and without it the
  sink sends the body alone. The Kafka recipe over `kcat` reads the key and
  the headers; `kcat` has no option for a record's time.
- `http-out` takes a header whose name reads as a credential (`Authorization`,
  `Cookie`, ADR-0039) from a message only when its manifest names it in
  `FORWARD_HEADERS`, and a URL with a user and a password counts as an
  `Authorization` the manifest set. A header value that is not ASCII cannot
  go in an HTTP request: a literal one is refused at load, a computed one
  sends the message to the dead letters at once, with the reason. A header
  a flow sets that `http-out` leaves out, a credential it does not forward,
  one its manifest sets or one that frames the request, is not left out in
  silence either: a flow that names it in its text does not start, and one
  named at run time is named on the hop and once on the log.
- The AMQP sink routes by the key only toward an exchange its settings
  name. It publishes every message as mandatory: one that routes nowhere
  comes back, and is tried again, then a dead letter with the reason. A
  value past AMQP's 255-byte limit on a short string never closes the
  connection: a `message_id` that long is replaced by its hash, a routing key
  that long is a dead letter at once, a header name that long is left out
  with a note.
- `http-in`'s request headers are the request's, not a flow's. A flow reads
  them in `envelope`, and no sink sends them on unless a flow sets them on
  its emit: a relay from `http-in` to a sink sends what it sent before the
  headers went on the bus. When they do not fit on the bus with the body,
  they give way; a body that does not fit alone is answered 413. The AMQP
  source gives way the same. A message the bus can never store is a dead
  letter without its body, and goes back to its broker without requeue, so
  that a dead-letter exchange of its queue keeps it.
- **At load.** The runtime refuses to start a flow when one of its emits sets
  a part on a subject that a sink of the same runtime reads, and that sink
  does not send it. The error names the flow's line, the sink and the part.
  Literal options name the parts they set; computed options count as
  setting all three. The emits of the services the flow invokes by name
  count as its own, and a sink that names no subject reads its driver's.
  `vjs-check` over a directory does the same. An `api` flow refused so does
  not run: its route answers 503 with the reason.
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
- `exec-sink` gains four variables in the child's environment, set only for
  the parts its manifest names. A manifest's `ENV` may not set them.
- An id costs a hash of what the emit publishes, on the hot path: the cost
  is measured in the benchmarks page.
- The bounds may refuse a flow that copies a large set of headers. It has to
  pick the ones it means.

## Alternatives considered

- **An id the flow sets** (`emit …, {id: …}`). The flow would have to build
  something unique from its event, which is what the runtime knows best:
  which message this is and which emit. A business key the flow knows goes in
  `key` or a header.
- **A hash of the payload alone as the id.** Two runs that emit the same
  body on purpose, two lines of an order with the same content, would drop
  one. The hash is the end of the id, after the message and the position.
- **The position alone, without a hash.** A run that takes another branch the
  second time, because a service answered otherwise, would have its emits
  dropped as the first run's duplicates: a confirmation lost, a charge kept.
- **Dedupe in the runtime**, by a store of the ids it sent. It would cost a
  write per emit and cover only this runtime's emits. The stream already does
  it for every publisher.
- **Refuse at run instead of at load.** A message would wait until its
  deliveries are spent to say what the flow's author could have read before it
  ran.
- **Drop in silence, as ADR-0042 lets three sinks do.** The trace is the
  trust surface (ADR-0034): what a sink did not send belongs in it.
