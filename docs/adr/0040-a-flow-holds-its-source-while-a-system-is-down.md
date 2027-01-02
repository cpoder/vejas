# 0040 — A flow holds its source while a system it calls is down

- Status: Accepted (partial). Point 6: the founder chose hold as the default,
  2026-11-27. Built: `WHEN_DOWN`, `HEALTH_URL` and `PROBE_MAX_MS` on a
  declared service; the runs in hand with the in-progress ack; the hold with
  doubling probes; the held message first on resume; release and probe-now
  (`POST /hold/release`, `POST /hold/probe`, write-gated, human acts in
  governed mode, audited); one message at a time on the consumer of a flow
  that holds; the state in `/topology` and `vejas_topology`; `held`,
  `resumed` and `released` (and `failed`, `stopped`) on `vx.flow.events`;
  the trace record and the metrics; e2e/flow-holds.sh. Not built: the panel's badge and buttons, MCP
  tools for the two acts. A release runs the message once more with the
  held service answering its failure, not called: the calls before it in
  the flow are made again. A sink holds too: amendment of 2026-12-24, built,
  with the panel's line on a held unit; e2e/sink-holds.sh.
- Date: 2026-11-27

## Context

A flow that calls a system takes its messages one by one (ADR-0032). When a
call fails in a way a later try may change (429, a 5xx, a timeout, the
network), the run fails and the message comes back after the service's
`DELAY_MS`, up to `ATTEMPTS` deliveries, five at most. Then it is a dead
letter, or its `catch` runs (ADR-0039).

That is right for one bad message. It is wrong when the system itself is
down. A private bench of integration scenarios put a payment system down for
90 seconds while three payments came in. It measured three faults:

- **Every message behind the first one is called during the outage.** The
  first message waits for its next delivery, so the flow takes the next one,
  which fails too. Each of the three was called three times, and each spent
  its attempts.
- **Nothing resumes.** After their attempts the three were dead letters. When
  the system came back, nothing ran until a person replayed them. The replay
  then ran them in reverse, a defect fixed apart (#66).
- **Order is lost.** The second payment passed before the first while the
  first waited. With two instances, two messages run at once even when the
  system is up.

Integration servers usually answer this by suspending the consumer on such a
failure and probing the resource until it answers. Their common limits: one
probe interval for the whole server, no backoff, and a suspended consumer
that looks like one a person disabled.

## Decision

### 1. A service says what its system's outage does

A declared service (`driver "http-rpc"`, ADR-0032) gets one setting:

- `WHEN_DOWN = "hold"`: a flow that reads a source holds it while this
  system is down (point 2).
- `WHEN_DOWN = "dead-letter"`: today's behaviour. The message comes back
  after `DELAY_MS` until `ATTEMPTS`, then it is a dead letter or its catch
  runs.

Two optional settings shape the hold:

- `HEALTH_URL = "{BASE_URL}/health"`: a GET that answers 2xx when the system
  is up. Without it, the probe is the held message's run itself.
- `PROBE_MAX_MS` (60000 by default): the longest wait between two probes.

### 2. Holding

When a run fails on a call to a holding service, with a failure a later try
may change:

1. The message stays in hand. It is not sent back and it is not a dead
   letter. The flow takes no other message. While it waits, the runtime
   tells the bus the message is still in progress, often enough that its
   `ack_wait` never runs out.
2. The run is tried again in hand, `DELAY_MS` apart, up to `ATTEMPTS` runs.
   Nothing is announced yet: a blip costs a delay and nothing else.
3. After that the flow is **held**. It says so (point 4) and probes, first
   after `DELAY_MS`, then twice as long each time, up to `PROBE_MAX_MS`.
4. When the probe answers, the held message runs, and the flow settles it as
   any other: emits confirmed, then acked. It says it resumed, and takes the
   next message.
5. A failure no later try may change ends the hold for that message: a 4xx
   outside `ANSWERS`, an error in the code. Its catch runs or it becomes a
   dead letter, as today, and the flow goes on.

Probes are not deliveries: neither the five-delivery cap nor a catch's last
delivery fires during a hold. As a delivery does today, a probe that reruns
the run calls again what the run called before the failing call;
`HEALTH_URL` avoids that.

A stop during a hold gives the message back to the bus at once, without a
delay, so it is the first one the next holder takes. A crash gives it back
after `ack_wait`.

*Amendment (2026-12-24):* a flow that takes its messages one by one keeps each
in progress from before its first call, not from its first failure, so that a
call may last longer than `ack_wait`; a stop gives it back once its run has
ended.

### 3. Order across instances

A flow that calls a holding service takes one message at a time across all
instances: its durable consumer allows one message waiting for its ack
(`max_ack_pending = 1`). While one instance holds a message, the others wait.
Without this, two instances would each hold a message during an outage, and
the first to probe after it would run first.

### 4. What is seen

A hold is a state that people and agents see, never a silent wait:

- **The flow's state.** It carries the service, since when, the last error,
  the number of probes, the next probe and the number of messages behind.
  `GET /topology` and `vejas_topology` give it. The panel says it on the
  flow: held, which system, since when, when it tries next.
- **Events.** `held`, `resumed` and `released` transitions are published on
  `vx.flow.events`, an ordinary subject like `vx.dlq.events`. A flow or a
  sink can page someone.
- **The trace.** The held message's hop keeps its tries, each probe and its
  outcome. The run that finally passes continues the same trace, and the
  trace record says how long the message was held.
- **Metrics.** A gauge per held flow and service, and a count of probes.

### 5. What a person can do

On a held flow a person can:

- **release** the message: its catch runs, or it becomes a dead letter, now.
  The flow goes on, and holds again if the next message fails the same way;
- **probe now**.

Both are recorded in `VEJAS_AUDIT` with the actor. In governed mode
(ADR-0024) they are human acts, like a DLQ replay.

### 6. The default: hold (decided 2026-11-27)

Two possible defaults for a declared service that does not say:

- **`hold`**. A short outage no longer turns messages into dead letters that
  a person must replay. A dead letter then means "this message cannot pass",
  never "the system was down". The cost: a flow that calls this system for
  only some of its messages holds the others too, during the outage. Such a
  service says `WHEN_DOWN = "dead-letter"`.
- **`dead-letter`**, which keeps today's behaviour, and `hold` is opted in.

The recommendation was `hold`, and the founder chose hold as the default,
2026-11-27. A service that wants today's path says `WHEN_DOWN = "dead-letter"`.

### What does not change

- An `api` flow answers at once: 503 for a failure a later try may change, or
  its catch runs. A request cannot be held.
- A shown run (preview, replay, canary) makes no call.
- A failure no later try may change goes to the catch or the DLQ at once.
- A `secret()` or a `seen()` whose store does not answer keeps the
  delivery's pace (ADR-0039).

A unit also holds, on the bus in place of a service, while a stream has no room
for what it emits (ADR-0015, amendment of 2027-01-02).

## Consequences

- An outage no longer fills the DLQ, and the flow resumes alone, in order.
  The DLQ keeps the messages that cannot pass.
- A held flow blocks every message behind it, including those that would not
  have called the system. That is the price of order.
- A flow that calls a holding service runs one message at a time across
  instances. Order per key (partitions) would lift that; it is not decided.
- A hold that lasts shows where people look: the panel, `vx.flow.events`,
  the metrics.
- To build: an in-progress answer on a message, `max_ack_pending` on a
  durable, the three settings, the hold in the flow's loop, the state and
  its events, the panel's badge, and the two actions. An end-to-end suite
  checks it: a system down for a few seconds, three messages, a single call
  during the outage, no dead letter, all three in order after, the
  transitions announced, a stop during a hold, and two instances in order.

## Alternatives considered

- **Send the message back with a delay, or pause the consumer on the
  server.** The message leaves the flow's hand, so the next one is delivered
  while it waits: order is lost. That is the behaviour the bench measured.
- **One probe interval for the whole runtime.** Each system has its own pace.
  The setting lives on the service.
- **A wait in the language.** A run that sleeps holds its message while the
  runtime cannot tell why: nothing could show it or release it. ADR-0001
  keeps the clock out of the language.
- **One state per service, shared by every flow that calls it.** It would
  probe less, at the price of a state shared across flows, with failure
  modes of its own. Each flow holds on its own message for now.

## Amendment (2026-12-24): a sink holds as a flow does

*2026-12-25:* a 401 or a 407 is `Down` for a sink (point 7): it refuses the
sink's own credential. A sink whose manifest has `FORWARD_HEADERS` keeps them
`Answered`, as a 403.

A sink delivers to a system as a flow calls one, and the same reasons hold
for it: an outage is not the messages' fault, the ones behind the first gain
nothing by being sent meanwhile, and order matters. So one rule, one set of
words and one piece of code (`hold.rs`, in the connector crate of ADR-0038)
serve both. A sink's manifest takes `WHEN_DOWN`, `ATTEMPTS`, `DELAY_MS`,
`PROBE_MAX_MS` and `HEALTH_URL`, which mean what they mean on a declared
service. Its hold is in the same state, on the same events, in the same
metrics, and ends by the same two acts, which take a unit's name.

### 7. What a driver says of a message

The driver knows its protocol, the loop knows the hold. For each message a
driver says one of four things:

- **sent**. The system took it: for HTTP a 2xx, whatever comes of the rest of
  the answer. The message is acked.
- **`Lasting`**. This message cannot pass, however often it is sent: another
  4xx, a 3xx (no redirect is followed), a header HTTP cannot carry, a key
  with a NUL byte, which no command starts with. It is a dead letter at once.
- **`Down`**, with the time the system asked for, if it did. It takes no
  message now: no connection (a name that does not resolve, a refusal, a TLS
  handshake that fails), 408, 425, 429, 503, a status the manifest lists in
  `RETRY_ON`. The sink tries again in hand, then holds (point 2). A driver
  that gives its error as a text means this one: a failure nobody classified
  never costs a message.
- **`Answered`**. The system was there, and nothing says whose fault the
  failure is: another 5xx, a connection it closed once it was made, no answer
  within `TIMEOUT_MS`, a broker that took the session and does not
  acknowledge the message, a command that exits with a status. One message
  can be what a system chokes on in each of these ways: it is too large for a
  gateway that hangs up, or takes a system longer to work through than anyone
  waits. A 504 is a gateway's word for that. Point 8 decides.

Changed 2026-12-24: a 401, 403 or 407 answered to a sink is `Answered`, not
`Lasting`, since it speaks first of the sink's credential. A 401 or 407
answered to a flow's service is a failure a later try may change, so the flow
holds; a 403 is not, since a flow has no message behind to ask. `RETRY_ON`,
`ANSWERS` and `WHEN_DOWN = "dead-letter"` decide first. The secret store is
read again on each of the three (ADR-0008).

### 8. Whose fault an error is: the next message says

An API that answers 500 may be broken for everyone, or choke on this one
message. Held for ever, that message would stop every other; made a dead
letter, an outage that answers 500 would fill the DLQ. The next message
tells, so the sink asks it:

- The last try in hand of the message is followed at once by the first try of
  the message behind it. That one passes: the system is well, and the first
  message, which it refused a moment before, is a dead letter that says so. It
  fails too: the sink holds, the first message first.
- While it holds on such an answer, each probe tries one message more than
  the last, in order, among those in hand, ten at most, and stops at the first
  that passes. Those before it were each refused in this same probe: they are
  dead letters. So up to nine bad messages in a row do not hold the sink for
  ever. Ten or more do: nothing tells them from an outage any more, and a
  person decides. A release lets the probes reach one message further, and
  `WHEN_DOWN = "dead-letter"` sees to them all (point 10).
- A probe goes past its second message for one second at most. A system that
  takes three seconds to answer an error would keep a probe of ten for half a
  minute, and would often come back in the middle of one. One probe in ten
  tries ten messages however long that takes: it finds several bad ones in a
  row that the system is slow to refuse, the first time five minutes into the
  hold.
- Where the error of the first message took ten seconds or more to come, that
  one probe in ten alone asks the messages behind it, and the last try in
  hand asks none. The time the error took is the time in which a system that
  hung can have come back: it would take the second message, and the first
  would be a dead letter for the outage.
- As soon as one of a probe finds the system down, the probe ends and nobody
  is a dead letter: nothing says any more what the first answer meant.
- With no message behind it, the message is held until one comes: both are
  tried at once, first to last. The sink asks the bus for that one as a sink
  with nothing in hand does, so that it is given one beside the instances that
  have none, and hears when its consumer is gone. Behind an error that took
  ten seconds or more, the one that comes waits for the probe that asks it.

A message is never sent after one that was behind it and passed. That is why
a dead letter is written then, and not after a last try. There is one
exception: a bus that refuses this letter until the sink stops. The message
then comes again, after the one that passed.

This can be wrong about a message. A system that answers 500 to everything
while it is down, and comes back in the middle of a probe, takes a message a
moment after it refused the ones before: they are dead letters, and nothing is
wrong with them. The window is the time a probe takes. In a model of the
default settings and of outages of five seconds to an hour, the outages that
leave such a dead letter are the more numerous the longer an error takes to
come: four in a hundred at a fifth of a second, nine at one second, fifteen at
three, twenty-one just short of ten. The rule of the ten seconds brings that
down to six in a hundred at ten seconds, and eight when no answer comes within
thirty. Its price is the wait behind a message that the system itself refuses
that slowly: seven minutes at ten seconds an error, twelve at thirty, half a
minute at most below ten. The order rules out sending the dead letters after
the message that passed, so a person replays them. `RETRY_ON` settles it for a
system whose status always means that it is down: the sink then asks no
message behind the first.

### 9. What a sink has in hand

A sink takes its messages 64 at a time and sends them one by one. It keeps
them all in progress on the bus until each is settled, through tries, probes
and slow answers, so that no other instance is given one: one thread for a
sink tells the bus, not one for a message. A stop, a reload or a failure
gives back what is not settled, at once and first to last. A stop waits for
no system: when the runtime stops with a request under way, the message goes
back all the same, and may be sent again (at least once).

What a sink has in hand is its own as long as the bus takes its word for it,
and no longer: past an ack wait with no word, the bus gives the messages to
another instance. So the bus is asked to answer. A word counts from when it
was said, once the consumer has answered it, and that of a message just
taken from when the sink asked for messages, since it may have waited on its
way. When the last word is as old as two thirds of the ack wait, by the
longer of the wall clock and the monotonic one, which stands still while a
machine sleeps, the sink drops what it has in hand: it sends none of it,
makes no dead letter of it and says nothing more of it to the bus. It then
waits until the bus has surely taken the messages back, and asks for some:
those that no other instance took come first. A bus that stalls reads what it
was told once it goes on, and waits an ack wait more: the sink has it answer
first, and counts from there. The bus gives the messages in the order in
which it took them back, and the sink sends what it has in hand in the order
of the stream. A flow that holds drops its message the same way, for as long
as it holds it.

A sink sends nothing while its connection to the bus is down, and its state
says so (`waiting`): what it would deliver then could not be acked, and would
be delivered again. A flow that holds makes no probe then. The message under
way as the connection goes may be sent twice (at least once).

A dead letter that the bus does not take is tried again, 1 s to 30 s apart,
with the message in hand and the others behind it. The sink is `waiting`
meanwhile, its last error says why, and one event says it at the first
refusal.

A hold is in the state before the bus is told of it, and the bus is asked for
the number of messages behind for a second at most: what a person sees does
not wait for a bus that stalls.

Unlike a flow's (point 3), a sink's consumer is not cut to one message
across instances: that would make every sink wait for the slowest answer of
the whole cluster. Each instance holds what it has in hand and says so. The
order of a subject holds within an instance; a sink that needs it across
instances runs on one. A crash gives back what was in hand after `ack_wait`,
as it does for a flow; for a sink, the messages that follow go out first.

### 10. The default is to hold

As for a flow (point 6), and for the same reason. With `WHEN_DOWN =
"dead-letter"`, no message waits for another: one that failed goes back to
the bus, comes again `DELAY_MS`, 5, 15 and 30 s apart, and is a dead letter at
its fifth delivery. The spacing is there so that a short outage does not
spend the five at once.

### 11. The other sinks

`kafka-out` holds by partition already, and its loop stays (ADR-0044, point
5). It gains the state, the events and the two acts; a release makes a dead
letter of the first message held and gives the others of its batch back to
the bus. It takes no `WHEN_DOWN`. The standalone AMQP and IBM MQ connectors
have loops of their own.

### Alternatives considered

- **Every 5xx is an outage.** One message an API chokes on would hold its
  sink until a person released it.
- **Every 5xx is the message's fault, after a few tries.** An outage behind a
  gateway answers 500 or 502: it would fill the DLQ.
- **A time limit on the hold of an answered error.** No value is right for
  both cases, and past it the message would be a dead letter for an outage.
- **Ask a health URL who is at fault.** Few systems have one that tells. It
  stays an option (`HEALTH_URL`), asked before a probe.

## Amendment (02/01/2027): the pace of a hold on the bus

A probe of a hold on the bus is one small publish. It comes after 1 s, then twice
as long each time, up to 5 s, and after 1 s again once a probe had something
stored. A stream that is removed during the hold keeps it: what is sent again
waits for a stream's answer, and that no stream stores its subject is a state of
the bus.
