# The bus

NATS with JetStream is the **only** infrastructure (ADR-0002). Not "the
message broker among other services" — the entire platform substrate. It runs
on nats-server 2.10.25 or newer, and the repository's `docker-compose.yml` takes
2.14. An older one than 2.10.25 can pass over dead letters that it holds. One
before 2.11.11, and 2.12.0, can forget how far a unit has read when it is killed
as it writes it: the unit then reads the stream from its first message. The
runtime says either in its log as it starts. `bus.server` of `/topology` gives
the version of the server.

- **Transport & persistence.** Every event between units crosses a
  JetStream stream (`VEJAS`, subjects `vx.>`). A hop is acknowledged only
  after the stream that stores each of the hop's emits has said it stored
  it — *publish-before-ack*, so a crash anywhere redelivers instead of losing
  (at-least-once, end to end).
- **State.** Offsets, versions, leases, proposals: JetStream KV buckets.
  There is no database.
- **Scaling.** Flows and sinks are competing consumers on durables — add an
  instance, throughput distributes; kill -9 one, nothing is lost (measured:
  20 000/20 000 through an instance kill under load). Sources that must be
  singletons take a KV lease ([clustering](../guides/clustering.md)).
- **Audit.** Mutations append to an audit stream; the DLQ is a subject
  hierarchy (`vxdlq.>`) with death envelopes.

## Subjects

Everything speaks `vx.<domain>.<name>` (root configurable via
`VEJAS_SUBJECT_ROOT`). A connector publishes *into* the taxonomy or
consumes *from* it; a flow declares `source "vx…"` and `emit`s to other
subjects. An **external connector in any language** is a first-class
citizen by following the same rules on the same bus — publish JSON on
`vx.<domain>.<name>`, consume with a durable, ack after your side effect.
The full contract: [Subjects reference](../reference/subjects.md).

## What the bus keeps

The messages, the offsets, the dead letters, the versions, the proposals and the
audit are files of `nats-server`, in the directory it is given: `-sd /data`, or
`store_dir` in its configuration. Given none, it writes under `/tmp`, and warns in
its log that a reboot could lose them. In a container that directory is a
volume, as in the repository's `docker-compose.yml`.

| What happens | What the bus has afterwards |
|---|---|
| The runtime is killed | everything |
| `nats-server` is killed, or starts again | everything it acknowledged |
| Its container is made again | everything when the directory is on a volume, nothing otherwise |
| The machine loses its power, or its system stops dead | everything but the last two minutes at most, messages answered `202` among them; a message settled in that time can come again |
| The disk is lost | what you copied elsewhere: `nats stream backup`, or the directory while the server is stopped |

The two minutes are how often `nats-server` asks the disk to keep what it wrote,
its `sync_interval`. `always` asks it for each message before it is acknowledged:

```text
jetstream {
  store_dir: "/data"
  sync_interval: "always"
}
```

[NATS's documentation](https://docs.nats.io/running-a-nats-service/configuration#jetstream-server-settings)
puts one server at a few hundred messages a second then. A shorter interval,
`"10s"`, is between the two.

## Delivery contract

At-least-once, per-subject FIFO, redelivery after `VEJAS_ACK_WAIT_SECS`
(default 30s; floor 1s), 5 attempts (for a flow, 5 runs) then the dead-letter queue with an
explicit envelope — never a silent drop
([DLQ & replay](../guides/dlq-replay.md)). While the system a flow calls or a
sink delivers to is down, the message counts no attempt: it is
[held](composition.md#while-a-system-is-down-the-hold), and the ones behind
it wait.

A message is acked once the stream has stored what it emits. When the bus has
no room for an emit now (a stream that is full and discards new messages, no
storage or resources left, no leader in a cluster, a stream no server answers
for), the unit waits: it sends the same emit again, under the same id, until
the stream stores it. The run is not run again and its calls are not made
again. The flow or detect unit [holds](composition.md#an-emit-the-bus-has-no-room-for)
on the bus, and the messages behind wait their turn. A refusal about the emit
itself, or about one subject (a stream with `discard_new_per_subject`), is
different: it fails the run like an error, so the message comes back, then
becomes a dead letter that names the refusal, at the first delivery when no
later try could change it. A detect unit's alert refused that way is a dead
letter of its own, since its engine has taken the message in.
Consumers must be idempotent or
carry a dedup key; the transport invariants are CI-tested on a live bus
(FIFO, redelivery→cap→DLQ, kill -9 no-loss, reconnection).

The bus gives a message again only while the stream holds it. What a unit was
given and did not ack, and the stream lets go of first, is a dead letter, so
that it can be replayed
([when the stream lets go first](../guides/dlq-replay.md#when-the-stream-lets-go-first)).

A flow that calls a system, a sink and a unit that holds keep what they have
in hand in progress, so `VEJAS_ACK_WAIT_SECS` bounds none of their calls. It
is how long the bus takes to give a message again when the one that had it
died or lost the bus.

A flow that stops, for an edit, a promote, a reload or the end of the runtime,
settles what it ran and gives the other messages it took back to the bus at
once, first to last. The flow as it starts again, or another instance, takes
them without waiting for their ack wait.
