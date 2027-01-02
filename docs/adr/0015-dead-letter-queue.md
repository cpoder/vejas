# 0015 — Persistent dead-letter queue with operator replay

- Status: Accepted
- Date: 2026-08-22

## Context

The bus is at-least-once (ADR-0002): a flow or sink that fails a message naks it,
and it redelivers. A message that fails *every* time (a poison message — bad
JSON, a genuine bug, a mapping that can't cope with a shape) must not redeliver
forever, so today the runtime **drops** it after `MAX_DELIVERIES` (acks it, writes
one line to the in-memory trace ring). This happens at three points:

1. a flow's source event is not JSON (`supervise_vjs`),
2. a flow's `vjs::run` errors past the delivery cap (`supervise_vjs`),
3. a sink handler errors past the cap (`run_sink`).

For an operator this is the wrong outcome twice over: the failed work is **lost**
(the trace ring holds 50 entries per unit and evaporates on restart), and there
is **no way to reprocess it** after fixing the cause. "It silently drops my
messages" disqualifies a runtime in a serious evaluation. This is the gap the
audit flagged (R2) — the operator-credibility half of the platform.

## Decision

Poison messages are **parked, not dropped**, in a persistent dead-letter queue,
and an operator **replays** them after correcting the cause.

**A dedicated JetStream stream.** Dead letters go to a **separate** stream
(`VEJAS_DLQ`) over a **sibling subject root** `vxdlq.<unit>`, *not* under `vx.>`.
Two reasons: JetStream forbids two streams with overlapping subjects, so a
dead-letter stream cannot live under the hot stream's `vx.>`; and the DLQ's
retention must be **independent** of the hot path (a `max_age` on the hot stream
must never evict dead letters). This mirrors the control plane's own root
(`vxc.`, ADR-0013): infrastructure that must not be captured by `vx.>` gets its
own root. `VEJAS_DLQ` uses Limits retention, no `max_age`, and a bounded
`max_msgs` safety cap (discard oldest when full, logged — a full DLQ is itself an
operator signal, never a silent truncation).

**A death envelope.** Each dead letter is published as
`{original_subject, unit, attempts, first_seen, last_error, dead_at, payload}` —
so the panel shows *why* it died and the replay knows *where* to re-inject it.
`payload` is the original message (parsed JSON when possible, else the raw
string). `first_seen` comes from the JetStream message timestamp when available;
`dead_at` from the runtime clock (the DLQ is Rust infrastructure — the no-clock
rule is about VejasScript, ADR-0001, not the runtime).

**Publish-before-ack.** At each of the three drop points, the runtime publishes
the envelope to `vxdlq.<unit>` and only **then** acks the original. If the DLQ
publish fails, the original is **not** acked — it redelivers, and we retry rather
than lose it. This keeps the at-least-once guarantee end to end (ADR-0002).

**Explicit operator replay — never auto-consume.** Nothing subscribes to
`vxdlq.>` to reprocess automatically: a message that is still poison would loop.
Replay is an operator action — surfaced as MCP tools (`vejas_dlq` to list,
`vejas_dlq_replay` to re-inject, `vejas_dlq_purge` to discard) and a panel "Dead
letters" card. Replaying a dead letter **re-publishes its `payload` to its
`original_subject`**, where the *current* (corrected) flow reprocesses it, then
removes it from the DLQ.

**The sibling of shadow-replay.** ADR-0005 shadow-replay previews a literal change
against the last *real* events (read-only, the ring); the DLQ replay recovers the
actually-dead work *after* the fix lands. Same doctrine — "correct the literal,
then rerun" — two corpora: the ring (preview) and the dead letters (recovery).
The operator loop is: a dead letter shows the failure → correct the literal
(`set_literal`, previewed by shadow-replay) → replay the dead letters.

## Consequences

- Poison messages are durable and inspectable, and recoverable after a fix — the
  operator story the audit demanded.
- **Cost:** a second JetStream stream; the DLQ must be bounded (the `max_msgs`
  cap) or a permanently-broken flow fills disk — a capped, logged DLQ is the
  safe default.
- **At-least-once, out of order:** replay re-injects to the original subject, so
  it inherits the bus's at-least-once semantics (a downstream must dedupe — the
  existing contract) and replays in DLQ order, not original order. Fine for
  idempotent flows; order-sensitive consumers must be aware. Documented, not
  hidden.
- The three drop points converge on one `to_dlq()` path, so the behaviour is
  uniform across flow-poison and sink-poison.
- A separate latent issue is now visible: a flow whose `emit` target is
  permanently unpublishable loops without a delivery cap. Out of scope here
  (it is a bus/config fault, not a poison payload), noted for a later pass.

**Amendment A (2026-11-06, normative):** a dead letter announces itself. Nothing
told anyone a message had died, so the self-healing loop of ADR-0024 waited for
someone to open a session. `to_dlq` now publishes on `<root>.dlq.events`, an
ordinary subject: waking a person or an agent is a flow or a sink, following
ADR-0024's "notifications are flows". The event carries metadata the runtime
wrote itself, never the payload or the error text, because a dead letter is
untrusted content and this event is what wakes things up. One event per unit per
`VEJAS_DLQ_EVENT_SECS` (default 60), with `count` for the letters it stands for,
so that a burst wakes a reader once and loses nothing. A letter whose subject is
the event subject is not announced, so a failing reader cannot feed itself. An
agent started from an `exec-*` connector would run as the runtime's user, on the
same bus, so the documented route out is `http-out`.

**Amendment B (2026-11-26, normative):** a replay names the message that died.
A replay is a new JetStream message, so a trace showed the letter as failed
after its replay went through. The envelope now keeps the stream sequence of the
message that died (`original_seq`), and the replay carries it in a
`Vejas-Replay-Of` header. The events ring records it as `replay_of`, spans as
`vejas.replay_of`, and the panel reads the letter and its replays as one
message. A letter that dies again keeps the first message's sequence. The header
is left out when it would push the message past the server's limit, as the
trace headers are, and a letter written before this amendment replays without
it.

**Amendment C (2026-11-26, normative):** a replay runs again only in the unit
whose letter it is. It goes back on the subject the letter came from, where
every consumer of that subject read it: a flow that had handled the event the
first time ran it again and sent it on again. The replay now names its unit in
a `Vejas-Replay-For` header, and every other consumer acks it unread: the
runtime's flows and sinks, and the MQ and AMQP bridges, which write no dead
letter, and the `rpc:exec` responders. Shadow-replay (ADR-0018) leaves
replays out, as copies of events the stream already holds. A letter now keeps
the durable consumer its unit read it with (`consumer`). A replay that no one
would take is not sent and its letter stays, with the reason: its unit is no
longer declared, or its consumer no longer takes the letter's subject (a fix
that moved the unit), or the replay cannot carry its unit within the server's
limit.

**Amendment D (2026-12-09, normative):** a message a detect unit's engine
fails on twice is a dead letter. When the engine failed on a message without
returning an error, the unit started again and was fed the same message
again, with no end, and the messages behind it waited: a detect unit has no
delivery cap, and a unit with state makes its consumer again at each start,
so the count of deliveries starts again too. The unit's supervisor now
keeps, across the unit's restarts, the stream sequence of the message the
engine was taking in. After a first failure, the unit feeds that message
once more, alone, once the messages before it are acked and, for a unit with
state, a snapshot stands for them. A unit with state never feeds the message
a second time without that snapshot. When it cannot be taken (the store
refuses it, or the queue refuses the letter of an earlier message), the
unit waits at the message, with its engine as the messages before it left
it: status `waiting`, the reason in `last_error`. On its backoff it tries
again the letters, from the payloads it holds, then the snapshot. It reads,
replays and feeds nothing while it waits, so no alert is raised again, and
its timers wait too. Ending the attempt instead, as the first version of
this amendment did, restored the older snapshot and replayed every round,
and each round raised the replayed alerts again. After
a second failure on it, in the same version of the program, the message is
not fed again: it is a dead letter, with `attempts: 2`, then a unit with
state takes a snapshot that stands for it, then it is acked. A new version
gets two tries of its own. A snapshot the engine fails on twice as the unit
restores it is left aside, and the unit reads its state again from the stream
(ADR-0020, amendment of 2026-12-25). A failure with neither a message nor a
snapshot in hand keeps the unit's backoff. `vejas_detect_panics_total`
counts them all.

Each dead letter a detect unit writes for a message carries a fixed
`Nats-Msg-Id`: the unit, the version, and the message's stream, stream
sequence and stored time. JetStream drops a second letter with the same id
only inside the duplicate window of `VEJAS_DLQ`, 2 minutes by default.
After a second failure, what keeps a restart from feeding the message again
and writing a second letter is the snapshot taken right after the letter,
for a unit with state, or the ack, for a unit without; the id covers only a
runtime that stops between the letter and that snapshot or ack and starts
again inside the window. A unit without state writes the letter again at
the message's third delivery after the start, so the restart and three ack
waits must fit in the window. A letter for a payload that is not an event,
or for an engine error, takes no snapshot of its own and waits for the
cadence, as before this amendment: a snapshot after each such letter made a
source with 1 % of them several times slower, each snapshot holding every
open run.

Until a snapshot stands for a letter, the supervisor of a unit with state
also keeps its stream sequence and stored time in memory, for the version
that wrote it. A restart of the unit from an earlier snapshot, after
another message failed, then acks a message the engine failed on twice
without feeding it, feeds again one the engine took in before an error and,
since 2026-12-24, a payload that is not an event, as either moved the
engine's clocks as it came, so that the state is rebuilt as it was, and
writes none of the letters again. A letter's ack
counts among the acks the next snapshot stands for. Without that memory,
when the snapshot after a letter was refused and a second message then
failed, the restart restored a snapshot from before the letter, and the
lettered message was fed, failed and was written again. A runtime that
stops before that snapshot and starts again after the window can still
write a letter a second time, which adds noise to the queue and loses
nothing.

**Amendment E (2026-12-10, normative):** a message a flow fails on twice is
a dead letter. When a flow's run failed on a message without returning an
error, the flow started again and the message came back after its ack wait,
with no end. The runs of its round went with it each time, their emits
unsent and their messages unacked, and the messages behind it waited. A
flow's delivery cap (`MAX_DELIVERIES`) counts the errors a run returns, and
this failure returned none. The flow's supervisor now keeps, across the
flow's restarts, the message in hand, from when the flow takes it until its
run is settled. After a first failure on a message, the flow runs it once
more, alone: the runs before it in its round are settled first, their emits
stored and their messages acked, and its own run is settled as soon as it
ends, before the next message is taken. A flow has no snapshot: the ack of
the messages before it stands for them, and comes only once their emits are
stored, as for any run (ADR-0002). After a second failure on it, in the
same version of the flow, the message is not run again: it is a dead
letter, with `attempts: 2`, then it is acked, and the flow goes on with the
next message. A new version gets two tries of its own, and so does a flow a
reload starts again: the supervisor keeps the message in memory only. Each
instance of a cluster keeps its own, so a message can fail twice on each
before one of them writes its letter. A failure with no message in hand
keeps the flow's backoff: the pull of a round, the confirmation of a
round's emits and its acks, and the waits and probes of a hold (ADR-0040)
have none in hand. `vejas_flow_panics_total` counts them all. A flow that
ran a minute or more since its last start starts again after a second, as
a detect unit does.

The supervisor knows a message by its stream sequence and the time the
stream stored it, which each delivery carries. A stream made again gives
its sequences to other messages, stored at other times, and a failure on a
message of the stream that was is never put on one of the new stream. The
messages a flow settled last, whose copies it acks without running them
when they come back after their ack wait, are known the same way: a flow
hears that its stream was made again only from a pull waiting as its
consumer goes, a long run has none waiting, and the same attempt then reads
the new stream. The supervisor keeps up to 16 messages that failed, each
counted on its own, so that two messages that fail in turn each become a
dead letter at their second failure. When it keeps 16, a failure on a
message later in the stream than all of them is not counted, and the flow
starts again after its backoff; a failure on an earlier one takes the place
of the latest kept. At each start, once its consumer is bound, the flow
forgets the messages at or below the consumer's ack floor, which never come
back. A detect unit's guard does the same (Amendment D), and the rest of
this amendment holds for both unless it names flows.

After a failure on a message, the flow starts again a second later, with no
backoff: the supervisor already bounds these restarts to two a message. It
gives the message back to the bus then, behind the runs of its round it had
not settled, and they come back at once, in that order. The messages after
it in its round come back after their ack wait, as before. The second lets
the pull asked ahead expire first, which would take them in for no one.
Before, each failure cost the backoff, which doubled up to 30 s, and the
message's ack wait, and a source with one failing message a minute fell
behind for good. A detect unit starts again the same way, and gives back
the message in hand. A restart on the backoff, after a failure with nothing
in hand or one that is not counted, also gives back what the attempt took a
second after the failure, then waits the rest of the backoff. Given back
after the whole backoff, the messages came back at or past their ack wait,
and the server takes the answer to an earlier delivery: a message another
instance had taken meanwhile was delivered a third time while that instance
ran it. A message whose ack wait ran out during its run may have gone to
another instance already; given back, it may run twice, which the delivery
allows (ADR-0002). The server ignores what it is told of a message acked
since.

Each such letter carries a fixed `Nats-Msg-Id`, as a detect unit's does
(Amendment D): the flow, the version, and the message's stream, stream
sequence and stored time. The ack after the letter keeps a restart from
running the message again or writing a second letter; the id covers a
runtime that stops between the letter and the ack, or an ack lost on its
way, inside the duplicate window of `VEJAS_DLQ`. A letter the queue drops as
a duplicate is then this message's own, and the message is acked. A letter
the queue refuses leaves the message unacked: it comes back a second later,
then twice as late each time up to 30 s, and its letter is tried again. Its
run counts as failed once, and its record holds the first refusal and the
letter. A detect unit whose letter is refused ends its attempt and starts
again after its backoff, and counts the run once too.

*2026-12-25:* a sink's letter carries such an id too, with no version. When
the queue drops a letter as a duplicate and no longer holds the copy it names,
replayed or discarded, the letter is stored again, with no id. This holds for
the letters of flows, rules and sinks.

Three messages written as dead letters in a row for such failures, with no
run passing since the first of them, stop the unit before a fourth. A fault
outside the messages, such as a service edited while the flow runs, a
system's answer or a secret, would otherwise move the stream into the queue
message after message, to be replayed out of order. The fourth message is
not written as a dead letter and is not acked. A flow holds it, as it holds
a message while a system is down (ADR-0040): its status is `held`, and its
`hold` and `last_error` say that the last three messages failed in a row
and that the fault may be the flow's or a service's. The messages after it
go back to the bus. A reload starts the flow again with a supervisor of its
own, which gives the message two tries. A release (`POST /hold/release`)
makes it a dead letter, and the flow goes on; a probe asked for has nothing
to probe. A detect unit waits at it, status `waiting` with the same
`last_error`, its reader fetching nothing, until a reload. The count starts
again at each run that passes, at a new version and at a reload. The stop
is announced as an ADR-0040 hold is (point 4): `held` on
`<root>.flow.events` as it starts, then `released` or `stopped` as it ends,
with `service` null, the message's `stream_seq` and `in_a_row`, and
`vejas_flow_held` is 1 for the unit, with `service=""`, while it lasts. A
detect unit's wait is announced the same way, `held` then `stopped`. A flow
settles the runs before the fourth message in its round before it judges
it, so that a run that passed there counts. `vejas_breaker_trips_total`
counts the units stopped so.

Each instance of a cluster counts its own letters: up to three per instance
are written before each stops, and the messages behind a held one, given
back to the bus, can run on another instance. When the instance that holds
a message stops during the hold, another instance gets the message, at once
after a clean stop, after its ack wait otherwise, gives it two tries of its
own and writes it as a dead letter if both fail, with no release.

A message run again after such a failure is a redelivery like any other,
and so are the runs of its round that were not settled. What a run did
before the failure may be done again: its calls (`invoke`) and what they
wrote, and its emits when the failure came after they were stored, as its
run was settled. An emit sent again as it was carries the same id
(ADR-0043). The delivery stays at least once (ADR-0002).

**Amendment F (2026-12-24, normative):** a letter is the message. A payload
that is not UTF-8 is held whole in `payload_base64` while it fits, and the
replay sends those bytes. A replay is published under
`Nats-Msg-Id` `dlq:<stream>:<sequence>:<stored at, ms>` of the letter, so the
stream keeps one of two replays within its duplicate window; the message's
own id goes in `Vejas-Id`, which is read first. A refused emit keeps its id.
A request on letters names them: `seq`, `unit` or `all: true`. The audit of
a replay holds `died_under`, the letters for each version.

**Amendment G (2026-12-25, normative):** a letter the queue refuses waits with
its message. A flow keeps the message in hand, in progress, goes on behind it,
and keeps 64 messages or 16 MB at most; at that bound it asks for no more. The
letters that wait are tried again after 1, 2, 4 … 30 s, in the stream's order,
and one refused alone stops none behind it. A letter is made to fit the
server's limit, or the queue's own when smaller: the end of its error goes
first, then it is `cut`, and loses large headers before any of its payload. One
thread looks at the queue every 30 s: its letters and bound are in `/metrics`
and the topology, and `<root>.dlq.events` carries `filling` (80 % of the bound,
said again after 70 %) and `dropped` (a full queue whose first sequence moved).

## Alternatives considered

- **Keep dropping after the cap** — rejected: the failed work is lost and
  unrecoverable; the exact operator objection.
- **`vx.dlq.<unit>` inside the hot stream** — rejected: JetStream forbids
  overlapping stream subjects, and even a same-stream DLQ subject couples the
  dead-letter retention to the hot path's. A dedicated stream on a sibling root
  is the correct isolation.
- **Auto-replay from the DLQ** — rejected: a still-poison message would loop
  forever; recovery must be gated on a human having addressed the cause.
- **Drop straight to an external store (file/S3)** — rejected for v1: JetStream
  is already the one dependency (ADR-0002) and gives durability, consumers, and
  replay for free; an external sink is a future option, not a need.

## Amendment (2027-01-02): an emit the bus has no room for is waited for

A run whose emit the stream refused failed as a run that errs. That is right
when the refusal is about the message. When it is about the bus (a stream
full that discards new messages, no storage or resources left, no leader), a
later run changes nothing until the bus has room: every message waiting would
run five times, call its systems five times and become a dead letter.

So a refusal that says how the bus is (`Refused::of_the_bus`, from the
server's error code) fails no run. The run is done and its emits are kept: the
unit holds on the bus (ADR-0040), sends the refused publishes again as they
were, and acks the message once they are stored. A refusal about the message or
about one subject stays as above. A person can release a flow's hold, which
makes dead letters of the messages that wait. A stop gives a flow's messages
back without counting a run, and makes dead letters of a detect unit's alerts,
since its engine has taken their messages in.

A message larger than its stream's `max_bytes` is refused as a full stream
refuses, and waits until it is released or the limit is raised.
