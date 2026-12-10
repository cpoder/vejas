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
restores it is dropped, as a snapshot of another version is, and the streams
it held count in `streams_reset`. A failure with neither a message nor a
snapshot in hand keeps the unit's backoff. `vejas_detect_panics_total`
counts them all.

Each dead letter a detect unit writes for a message carries a fixed
`Nats-Msg-Id`: the unit, the version, and the message's stream and stream
sequence. JetStream drops a second letter with the same id only inside the
duplicate window of `VEJAS_DLQ`, 2 minutes by default. After a second
failure, what keeps a restart from feeding the message again and writing a
second letter is the snapshot taken right after the letter, for a unit with
state, or the ack, for a unit without; the id covers only a runtime that
stops between the letter and that snapshot or ack and starts again inside
the window. A unit without state writes the letter again at the message's
third delivery after the start, so the restart and three ack waits must fit
in the window. A letter for a payload that is not an event, or for an
engine error, takes no snapshot of its own and waits for the cadence, as
before this amendment: a snapshot after each such letter made a source with
1 % of them several times slower, each snapshot holding every open run.

Until a snapshot stands for a letter, the supervisor of a unit with state
also keeps its stream sequence in memory, for the version that wrote it. A
restart of the unit from an earlier snapshot, after another message failed,
then acks a message the engine never took in (one it failed on twice, or a
payload that is not an event) without feeding it, feeds again one the
engine took in before an error, so that the state is rebuilt as it was,
and writes none of the letters again. A letter's ack counts among the acks
the next snapshot stands for. Without that memory, when the snapshot after
a letter was refused and a second message then failed, the restart restored
a snapshot from before the letter, and the lettered message was fed, failed
and was written again. A runtime that stops before that
snapshot and starts again after the window can still write a letter a
second time, which adds noise to the queue and loses nothing.

**Amendment E (2026-12-10, normative):** a message a flow fails on twice is
a dead letter. When a flow's run failed on a message without returning an
error, the flow started again and the message came back after its ack wait,
with no end. The runs of its round went with it each time, their emits
unsent and their messages unacked, and the messages behind it waited. A
flow's delivery cap (`MAX_DELIVERIES`) counts the errors a run returns, and
this failure returned none. The flow's supervisor now keeps, across the
flow's restarts, the stream sequence of the message in hand, from when the
flow takes it until its run is settled. After a first failure on a message,
the flow runs it once more, alone: the runs before it in its round are
settled first, their emits stored and their messages acked, and its own run
is settled as soon as it ends, before the next message is taken. A flow has
no snapshot: the ack of the messages before it stands for them, and comes
only once their emits are stored, as for any run (ADR-0002). After a
second failure on it, in the same version of the flow, the message is not
run again: it is a dead letter, with `attempts: 2`, then it is acked, and
the flow goes on with the next message. A new version gets two tries of
its own, and so does a flow a reload starts again: the supervisor keeps the
message in memory only. Each instance of a cluster keeps its own, so a
message can fail twice on each before one of them writes its letter. A
failure with no message in hand (the pull of a round, the confirmation of
a round's emits, its acks) keeps the flow's backoff.
`vejas_flow_panics_total` counts them all. A flow that ran a minute or
more since its last start starts again after a second, as a detect unit
does.

Each such letter carries a fixed `Nats-Msg-Id`, as a detect unit's does
(Amendment D): the flow, the version, and the message's stream and stream
sequence. The ack after the letter keeps a restart from running the message
again or writing a second letter; the id covers a runtime that stops
between the letter and the ack, or an ack lost on its way, inside the
duplicate window of `VEJAS_DLQ`. A letter the queue refuses leaves the
message unacked: it comes back a second later, and its letter is tried
again.

A message run again after such a failure is a redelivery like any other,
and so are the runs of its round that were not settled. What a run did
before the failure may be done again: its calls (`invoke`) and what they
wrote, and its emits when the failure came after they were stored, as its
run was settled. An emit sent again as it was carries the same id
(ADR-0043). The delivery stays at least once (ADR-0002).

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
